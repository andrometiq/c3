package telegram

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PaulSonOfLars/gotgbot/v2"

	"github.com/Andrometiq/c3/internal/c3types"
)

// newWiredChannel builds a Channel with the inbound machine and the combiner
// (which OWNS the outbound machine) all wired on one deterministic shared clock,
// plus a fakeHost to capture NotifyHealth edges — the production wiring.
// The combiner constructs its own outbound-health machine (reach.out) sharing clk.now.
func newWiredChannel() (*Channel, *fakeHost) {
	h := &fakeHost{}
	clk := &fakeClock{t: time.Date(2026, 7, 7, 12, 0, 0, 0, time.UTC)}
	c := &Channel{
		host:   h,
		cfg:    Config{},
		ctx:    context.Background(),
		health: newFetchHealthWithClock(clk.now),
		reach:  newReachabilityWithClock(clk.now),
	}
	return c, h
}

// snapshot exposes outboundHealth's state to tests.
func (o *outboundHealth) snapshot() (down bool, consec int, since time.Time, reason string, downFor time.Duration) {
	df := time.Duration(0)
	if o.down {
		df = o.now().Sub(o.since)
	}
	return o.down, o.consecFails, o.since, o.lastReason, df
}

// setupErr is the racing dialer's typed error as a Bot API call returns it
// (gotgbot wraps the transport's *url.Error with %w).
func setupErr() error {
	return fmt.Errorf("unable to getMe: %w", &url.Error{Op: "Post", URL: "https://api.example/bot<redacted>/getMe",
		Err: &setupError{msg: "connection setup to api.example:443 failed: ipv6 [2001:db8::1]: tls: timed out after 2s"}})
}

// --- outboundHealth machine ---------------------------------------------------

// downAfter=2 distinct failure EVENTS: the first is a no-op edge, the second
// flips DOWN, further failures while DOWN are de-spammed, and the first success
// recovers.
func TestOutboundHealth_TwoEventsToDown(t *testing.T) {
	clk := &fakeClock{t: time.Date(2026, 7, 7, 12, 0, 0, 0, time.UTC)}
	o := newOutboundHealthWithClock(clk.now)
	if tr := o.RecordFailure("a", false); tr != healthNoChange {
		t.Fatalf("fail #1 = %v, want healthNoChange (downAfter=2)", tr)
	}
	if tr := o.RecordFailure("a", false); tr != healthWentDown {
		t.Fatalf("fail #2 = %v, want healthWentDown", tr)
	}
	for i := 0; i < 3; i++ {
		if tr := o.RecordFailure("a", false); tr != healthNoChange {
			t.Fatalf("fail while DOWN #%d = %v, want healthNoChange (de-spam)", i, tr)
		}
	}
	if tr := o.RecordSuccess(); tr != healthRecovered {
		t.Fatalf("first success after DOWN = %v, want healthRecovered", tr)
	}
	if tr := o.RecordSuccess(); tr != healthNoChange {
		t.Fatalf("success while UP = %v, want healthNoChange", tr)
	}
}

// Setup-only evidence: a probe success clears a DOWN machine and really resets
// the counter (a fresh run of 2 failures is needed to re-trip).
func TestOutboundHealth_ClearSetupEvidenceClearsSetupOnly(t *testing.T) {
	clk := &fakeClock{t: time.Date(2026, 7, 7, 12, 0, 0, 0, time.UTC)}
	o := newOutboundHealthWithClock(clk.now)
	o.RecordFailure("a", true)
	o.RecordFailure("a", true) // DOWN
	if tr := o.ClearSetupEvidence(); tr != healthRecovered {
		t.Fatalf("probe success on setup-only DOWN = %v, want healthRecovered", tr)
	}
	if down, consec, _, _, _ := o.snapshot(); down || consec != 0 {
		t.Fatalf("after ClearSetupEvidence: down=%v consec=%d, want down=false consec=0", down, consec)
	}
	if tr := o.RecordFailure("b", true); tr != healthNoChange {
		t.Fatalf("post-clear fail #1 = %v, want healthNoChange", tr)
	}
	if tr := o.RecordFailure("b", true); tr != healthWentDown {
		t.Fatalf("post-clear fail #2 = %v, want healthWentDown", tr)
	}
}

// Any send evidence pins the machine until a real outbound success, whichever
// order the kinds arrived in.
func TestOutboundHealth_SendEvidenceSurvivesProbe(t *testing.T) {
	for _, kinds := range [][2]bool{{false, false}, {true, false}, {false, true}} {
		clk := &fakeClock{t: time.Date(2026, 7, 7, 12, 0, 0, 0, time.UTC)}
		o := newOutboundHealthWithClock(clk.now)
		o.RecordFailure("a", kinds[0])
		o.RecordFailure("a", kinds[1]) // DOWN
		if tr := o.ClearSetupEvidence(); tr != healthNoChange {
			t.Fatalf("kinds %v: probe success = %v, want healthNoChange", kinds, tr)
		}
		if down, consec, _, _, _ := o.snapshot(); !down || consec != 2 {
			t.Fatalf("kinds %v: after probe down=%v consec=%d, want DOWN consec=2", kinds, down, consec)
		}
		if tr := o.RecordSuccess(); tr != healthRecovered {
			t.Fatalf("kinds %v: real success = %v, want healthRecovered", kinds, tr)
		}
		// The success cleared the send evidence too: setup-only failures are
		// probe-clearable again.
		o.RecordFailure("b", true)
		o.RecordFailure("b", true)
		if tr := o.ClearSetupEvidence(); tr != healthRecovered {
			t.Fatalf("kinds %v: send evidence outlived a real success", kinds)
		}
	}
}

// --- reachReason --------------------------------------------------------------

func TestReachReason(t *testing.T) {
	cases := []struct {
		in, out bool
		want    string
	}{
		{true, false, "inbound unreachable"},
		{false, true, "outbound send failing"},
		{true, true, "unreachable (inbound + outbound)"},
		{false, false, ""},
	}
	for _, tc := range cases {
		if got := reachReason(tc.in, tc.out); got != tc.want {
			t.Errorf("reachReason(%v,%v) = %q, want %q", tc.in, tc.out, got, tc.want)
		}
	}
}

// --- combiner edges (direct) --------------------------------------------------

// The combined edge fires on the FIRST sub going down and stays silent while a
// second sub flips down under it; inbound recovery never touches outbound, so
// the UP edge fires only when the last sub clears.
func TestReachability_CombinedEdges(t *testing.T) {
	clk := &fakeClock{t: time.Date(2026, 7, 7, 12, 0, 0, 0, time.UTC)}
	r := newReachabilityWithClock(clk.now)

	fire, ev := r.recordInbound(true, 3)
	if !fire || ev.State != c3types.HealthStateDown || ev.Reason != "inbound unreachable" || ev.Consec != 3 || ev.Channel != Name {
		t.Fatalf("first inbound-down edge = (%v, %+v), want fire DOWN reason='inbound unreachable' consec=3 channel=telegram", fire, ev)
	}
	// Outbound now goes down (2 failure events, downAfter=2) while combined is
	// already DOWN → the machine flips down but no combined edge fires.
	if fire, _ := r.outboundFailure("x", false); fire {
		t.Fatal("outbound failure while already combined-DOWN must NOT fire")
	}
	if fire, _ := r.outboundFailure("x", false); fire {
		t.Fatal("outbound going down while already combined-DOWN must NOT fire")
	}
	if fire, _ := r.recordInbound(false, 0); fire {
		t.Fatal("inbound recovery fired UP while outbound is still DOWN")
	}
	fire, ev = r.outboundSuccess()
	if !fire || ev.State != c3types.HealthStateUp {
		t.Fatalf("outbound recovery edge = (%v, %+v), want fire UP", fire, ev)
	}
}

// Outbound-only down then recover fires exactly one DOWN and one UP on the
// combined state (the "last sub clears" recovery, no wire-proof involved).
func TestReachability_OutboundOnlyDownRecovers(t *testing.T) {
	clk := &fakeClock{t: time.Date(2026, 7, 7, 12, 0, 0, 0, time.UTC)}
	r := newReachabilityWithClock(clk.now)
	// First failure event: machine still up (downAfter=2), no combined edge.
	if fire, _ := r.outboundFailure("x", false); fire {
		t.Fatal("first outbound failure must not fire (downAfter=2)")
	}
	// Second failure event: machine flips down → combined DOWN edge, consec=2.
	fire, ev := r.outboundFailure("x", false)
	if !fire || ev.State != c3types.HealthStateDown || ev.Reason != "outbound send failing" || ev.Consec != 2 {
		t.Fatalf("outbound-down edge = (%v, %+v), want fire DOWN reason='outbound send failing' consec=2", fire, ev)
	}
	// Success recovers → combined UP edge (last sub clears).
	fire, ev = r.outboundSuccess()
	if !fire || ev.State != c3types.HealthStateUp {
		t.Fatalf("outbound-recovery edge = (%v, %+v), want fire UP", fire, ev)
	}
}

// --- spec §2e behaviors (wired channel) --------------------------------------

// (i) Wire drops → inbound ×3 → combined DOWN fires ONCE; outbound then fails ×2
// while combined already down → NO second NotifyHealth (the core anti-spam case).
func TestReach_WireDrop_InboundDownThenOutbound_SingleNotify(t *testing.T) {
	c, h := newWiredChannel()
	for i := 0; i < 3; i++ {
		c.reportHealth(c.health.RecordFailure("transient (network/timeout/5xx)"))
	}
	evs := h.healthEvents()
	if len(evs) != 1 || evs[0].State != c3types.HealthStateDown {
		t.Fatalf("after inbound ×3, events = %+v, want exactly one DOWN", evs)
	}
	if evs[0].Reason != "inbound unreachable" || evs[0].Channel != Name || evs[0].Consec != 3 {
		t.Fatalf("DOWN event = %+v, want reason='inbound unreachable' channel=telegram consec=3", evs[0])
	}
	// Outbound now fails ×2 while combined already down → no new notification.
	c.feedOutboundFailure(rbTGErr(500), "SendReply transient send error")
	c.feedOutboundFailure(rbTGErr(500), "SendReply transient send error")
	if n := len(h.healthEvents()); n != 1 {
		t.Fatalf("outbound failing while already combined-DOWN must not re-notify; calls=%d, want 1", n)
	}
}

// (ii) Sends failing while polls OK → outbound ×2 → combined DOWN fires once.
func TestReach_OutboundOnly_SingleNotify(t *testing.T) {
	c, h := newWiredChannel()
	c.feedOutboundFailure(rbTGErr(500), "SendReply transient send error")
	if n := len(h.healthEvents()); n != 0 {
		t.Fatalf("first outbound failure must not fire (downAfter=2); calls=%d, want 0", n)
	}
	c.feedOutboundFailure(rbTGErr(500), "SendReply transient send error")
	evs := h.healthEvents()
	if len(evs) != 1 || evs[0].State != c3types.HealthStateDown {
		t.Fatalf("after outbound ×2, events = %+v, want exactly one DOWN", evs)
	}
	if evs[0].Reason != "outbound send failing" || evs[0].Consec != 2 || evs[0].Channel != Name {
		t.Fatalf("DOWN event = %+v, want reason='outbound send failing' consec=2 channel=telegram", evs[0])
	}
}

// (iii) / plan test (d): outbound DOWN on setup evidence, then a warm-poll
// inbound recovery while fresh connections keep failing ⇒ outbound and combined
// stay DOWN; only a later successful probe clears.
func TestReach_WarmPollRecoveryDoesNotClearOutbound(t *testing.T) {
	c, h := newWiredChannel()
	for i := 0; i < 3; i++ {
		c.reportHealth(c.health.RecordFailure("transient (network/timeout/5xx)"))
	}
	c.feedOutboundFailure(setupErr(), "x")
	c.feedOutboundFailure(setupErr(), "x")
	if n := len(h.healthEvents()); n != 1 {
		t.Fatalf("precondition: exactly one combined DOWN, got %d", n)
	}
	c.reportHealth(c.health.RecordSuccess()) // warm poll recovers inbound
	c.feedOutboundFailure(setupErr(), "x")   // fresh connections still failing
	if n := len(h.healthEvents()); n != 1 {
		t.Fatalf("warm-poll inbound recovery changed combined state: events=%+v", h.healthEvents())
	}
	if down, _, _, _, _ := c.reach.out.snapshot(); !down || !c.reach.isDown() {
		t.Fatalf("outbound down=%v combined down=%v after warm-poll recovery, want both DOWN", down, c.reach.isDown())
	}
	c.recordProbeSuccess()
	evs := h.healthEvents()
	if len(evs) != 2 || evs[1].State != c3types.HealthStateUp {
		t.Fatalf("after probe success, events = %+v, want [DOWN, UP]", evs)
	}
}

// Plan test (a): setup-only DOWN + probe success ⇒ exactly one RECOVERED edge.
func TestReach_SetupOnlyDownProbeRecovers(t *testing.T) {
	c, h := newWiredChannel()
	c.feedOutboundFailure(setupErr(), "SendReply transient send error")
	c.feedOutboundFailure(setupErr(), "SendReply transient send error")
	c.recordProbeSuccess()
	c.recordProbeSuccess()
	evs := h.healthEvents()
	if len(evs) != 2 || evs[0].State != c3types.HealthStateDown || evs[1].State != c3types.HealthStateUp {
		t.Fatalf("events = %+v, want exactly [DOWN, UP]", evs)
	}
}

// Plan tests (b) and (c): send-kind or mixed DOWN + probe success ⇒ stays DOWN;
// a real send success ⇒ RECOVERED.
func TestReach_SendEvidenceDownNeedsRealSuccess(t *testing.T) {
	cases := map[string][2]error{
		"send":         {rbTGErr(500), rbTGErr(500)},
		"setup, send":  {setupErr(), rbTGErr(500)},
		"send, setup":  {rbTGErr(500), setupErr()},
		"held timeout": {context.DeadlineExceeded, context.DeadlineExceeded},
	}
	for name, errs := range cases {
		t.Run(name, func(t *testing.T) {
			c, h := newWiredChannel()
			c.feedOutboundFailure(errs[0], "x")
			c.feedOutboundFailure(errs[1], "x")
			c.recordProbeSuccess()
			if evs := h.healthEvents(); len(evs) != 1 || evs[0].State != c3types.HealthStateDown {
				t.Fatalf("after probe success, events = %+v, want only DOWN", evs)
			}
			c.recordOutboundSuccess()
			evs := h.healthEvents()
			if len(evs) != 2 || evs[1].State != c3types.HealthStateUp {
				t.Fatalf("after real send success, events = %+v, want [DOWN, UP]", evs)
			}
		})
	}
}

// Plan test (e): a probe success during an active 409 clears outbound, but
// inbound (conflict-dead) stays DOWN.
func TestReach_ProbeSuccessDuringConflictClearsOutboundOnly(t *testing.T) {
	c, h := newWiredChannel()
	for i := 0; i < 3; i++ {
		c.reportHealth(c.health.RecordFailure("409 conflict"))
	}
	c.conflictActive.Store(true)
	c.feedOutboundFailure(setupErr(), "x")
	c.feedOutboundFailure(setupErr(), "x")
	c.recordHeartbeatSuccess()
	c.recordProbeSuccess()
	if down, _, _, _, _ := c.reach.out.snapshot(); down {
		t.Fatal("probe success during a 409 left outbound DOWN")
	}
	if inDown, _, _, _, _, _ := c.health.snapshot(); !inDown || !c.reach.isDown() {
		t.Fatalf("inbound down=%v combined down=%v, want both DOWN during the conflict", inDown, c.reach.isDown())
	}
	if evs := h.healthEvents(); len(evs) != 1 {
		t.Fatalf("events = %+v, want only the DOWN edge", evs)
	}
}

// (iv) A 429 (rate-limited) send — and a permanent 4xx — never drive outbound
// DOWN (429 = a reachable server pushing back; permanent = the token breaker's
// job).
func TestReach_429AndPermanentDoNotDriveOutboundDown(t *testing.T) {
	c, h := newWiredChannel()
	for i := 0; i < 5; i++ {
		c.feedOutboundFailure(rbTGErr(429), "x") // rate-limited
		c.feedOutboundFailure(rbTGErr(400), "x") // permanent
	}
	if n := len(h.healthEvents()); n != 0 {
		t.Fatalf("429/permanent sends must never drive outbound DOWN; calls=%d, want 0", n)
	}
	if down, consec, _, _, _ := c.reach.out.snapshot(); down || consec != 0 {
		t.Fatalf("429/permanent must not touch the outbound machine; down=%v consec=%d", down, consec)
	}
}

// (v) A ctx-cancel readback give-up does NOT drive outbound DOWN: retryReadbackSend
// returns ctx.Err() at the first backoff (readback.go:419-420), BEFORE the
// give-up feed at :424 is ever reached.
func TestReach_CtxCancelReadbackGiveUp_NoOutboundDown(t *testing.T) {
	c, h := newWiredChannel()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c.ctx = ctx
	_, err := c.retryReadbackSend(func() (int64, error) { return 0, setupErr() })
	if err == nil {
		t.Fatal("want ctx error on cancelled readback")
	}
	if n := len(h.healthEvents()); n != 0 {
		t.Fatalf("ctx-cancel give-up must not drive outbound DOWN; calls=%d, want 0", n)
	}
	if down, consec, _, _, _ := c.reach.out.snapshot(); down || consec != 0 {
		t.Fatalf("ctx-cancel must not touch the outbound machine; down=%v consec=%d", down, consec)
	}
}

// (vi) Every combined event carries Channel="telegram" so the broker collapses
// them onto ONE status-line entry, and the state reflects the combined
// reachability across a full down→recover cycle.
func TestReach_SingleTelegramEntryCombinedState(t *testing.T) {
	c, h := newWiredChannel()
	for i := 0; i < 3; i++ {
		c.reportHealth(c.health.RecordFailure("t"))
	}
	c.feedOutboundFailure(rbTGErr(500), "x")
	c.feedOutboundFailure(rbTGErr(500), "x")
	c.reportHealth(c.health.RecordSuccess())
	c.recordOutboundSuccess()
	evs := h.healthEvents()
	if len(evs) != 2 || evs[0].State != c3types.HealthStateDown || evs[1].State != c3types.HealthStateUp {
		t.Fatalf("want exactly [DOWN, UP] on the combined state, got %+v", evs)
	}
	for i, ev := range evs {
		if ev.Channel != Name {
			t.Fatalf("event %d channel=%q, want %q (broker keys ONE entry per channel name)", i, ev.Channel, Name)
		}
	}
}

// --- concurrency (run under -race) -------------------------------------------

// The single combiner mutex must serialize concurrent recordInbound /
// outboundFailure / outboundSuccess with no data race and no deadlock, and leave
// BOTH the combined invariant AND the single-source-of-truth invariant intact:
// combinedDown == inboundDown||outboundDown AND outboundDown == out.down.
func TestReachability_ConcurrentRecords_NoRace(t *testing.T) {
	r := newReachability()
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(2)
		go func(n int) { defer wg.Done(); r.recordInbound(n%2 == 0, n) }(i)
		go func(n int) {
			defer wg.Done()
			switch n % 4 {
			case 0:
				r.outboundFailure("x", false)
			case 1:
				r.outboundFailure("x", true)
			case 2:
				r.probeSuccess()
			default:
				r.outboundSuccess()
			}
		}(i)
	}
	wg.Wait()
	r.mu.Lock()
	combinedOK := r.combinedDown == (r.inboundDown || r.outboundDown)
	sotOK := r.outboundDown == r.out.down
	r.mu.Unlock()
	if !combinedOK {
		t.Fatal("combinedDown inconsistent with inboundDown||outboundDown after concurrent records")
	}
	if !sotOK {
		t.Fatal("outboundDown diverged from out.down after concurrent records (single-source-of-truth violated)")
	}
}

// The real call shapes — inbound edges (fetchHealth-lock → combiner-lock) and
// outbound feeds (combiner-lock, machine owned) — driven concurrently as
// production does, must be race- and deadlock-free (the inbound sub-machine lock
// is taken/released BEFORE r.mu; the outbound machine has no lock of its own and
// is only ever touched under r.mu; never nested).
func TestReach_ChannelConcurrentFeeds_NoRace(t *testing.T) {
	c := &Channel{
		host:   &fakeHost{},
		ctx:    context.Background(),
		health: newFetchHealth(),
		reach:  newReachability(),
	}
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(3)
		go func() { defer wg.Done(); c.reportHealth(c.health.RecordFailure("t")) }()
		go func() { defer wg.Done(); c.feedOutboundFailure(rbTGErr(500), "x") }()
		go func() { defer wg.Done(); c.recordOutboundSuccess() }()
	}
	wg.Wait()
}

// REST-STATE-CONSISTENCY (mandatory regression, run under -race -count high):
// hammer, from many goroutines on a WIRED channel, the three real production
// drivers — transient outbound failures (feedOutboundFailure), outbound successes
// (recordOutboundSuccess), and inbound recovery/failure edges (reportHealth) —
// then, after quiescence, assert under r.mu that the two authoritative invariants
// HOLD: combinedDown == inboundDown||outboundDown AND outboundDown == out.down.
//
// This is the direct regression for the two-lock divergence bugs: on the pre-fix
// code (outboundHealth.down under its own mutex + reachability.outboundDown under
// r.mu, combiner derived from the transition) an interleaving leaves the two
// booleans diverged AT REST (F1 wedge) and this assertion FAILS. On the single-
// lock fix every outbound op sets outboundDown = out.down under r.mu, so they can
// never diverge and this PASSES.
func TestReach_RestStateConsistency_NoDivergence(t *testing.T) {
	c, _ := newWiredChannel()
	// Deterministic clock in newWiredChannel keeps timing out of it; the point is
	// the interleaving of state writes, not wall-clock timing.
	var wg sync.WaitGroup
	const workers = 24
	const iters = 400
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				switch (id + i) % 6 {
				case 0:
					c.feedOutboundFailure(rbTGErr(500), "stress transient")
				case 1:
					c.recordOutboundSuccess()
				case 2:
					c.reportHealth(c.health.RecordFailure("stress inbound"))
				case 3:
					c.reportHealth(c.health.RecordSuccess())
				case 4:
					c.feedOutboundFailure(setupErr(), "stress setup")
				case 5:
					c.recordProbeSuccess()
				}
			}
		}(w)
	}
	wg.Wait()
	// Assert the invariants at rest, under the single lock that owns ALL of this
	// state (r.mu covers inboundDown, outboundDown, combinedDown, AND r.out).
	c.reach.mu.Lock()
	combinedOK := c.reach.combinedDown == (c.reach.inboundDown || c.reach.outboundDown)
	sotOK := c.reach.outboundDown == c.reach.out.down
	inDown, outDown, comb, machDown := c.reach.inboundDown, c.reach.outboundDown, c.reach.combinedDown, c.reach.out.down
	c.reach.mu.Unlock()
	if !combinedOK {
		t.Fatalf("combined invariant violated at rest: combinedDown=%v want inboundDown(%v)||outboundDown(%v)", comb, inDown, outDown)
	}
	if !sotOK {
		t.Fatalf("single-source-of-truth violated at rest: outboundDown=%v but out.down=%v (the two-lock divergence bug)", outDown, machDown)
	}
}

// Whatever C3 sends, two failures in a row mean that Telegram can't be reached.
func TestReach_EverySendCounts(t *testing.T) {
	ctx := context.Background()
	for name, send := range map[string]func(*Channel) error{
		"reply": func(c *Channel) error { _, err := c.SendReply(c3types.ReplyArgs{ChatID: 42, Text: "x"}); return err },
		"rich reply": func(c *Channel) error {
			_, err := c.SendReply(c3types.ReplyArgs{ChatID: 42, Text: richTableText})
			return err
		},
		"file": func(c *Channel) error {
			_, err := c.SendReply(c3types.ReplyArgs{ChatID: 42, Media: []c3types.MediaItem{{Kind: c3types.MediaFile, URL: "https://example.com/a"}}})
			return err
		},
		"poll": func(c *Channel) error {
			_, err := c.SendReply(c3types.ReplyArgs{ChatID: 42, Poll: &c3types.PollSpec{Question: "Q", Options: []string{"a", "b"}}})
			return err
		},
		"stop poll": func(c *Channel) error { _, err := c.StopPoll(42, 7); return err },
		"edit": func(c *Channel) error {
			_, err := c.EditMessage(c3types.EditArgs{ChatID: 42, MessageID: 7, Text: "x"})
			return err
		},
		"rich edit": func(c *Channel) error {
			_, err := c.EditMessage(c3types.EditArgs{ChatID: 42, MessageID: 7, Text: richTableText})
			return err
		},
		"reaction": func(c *Channel) error { return c.React(c3types.ReactArgs{ChatID: 42, MessageID: 7, Emoji: "👍"}) },
		"topic":    func(c *Channel) error { _, err := c.CreateTopic(42, "x"); return err },
		"approval card": func(c *Channel) error {
			_, err := c.SendApprovalCard(ctx, c3types.ReplyArgs{ChatID: 42, Text: "x"})
			return err
		},
		"approval file": func(c *Channel) error {
			_, err := c.SendApprovalDocument(ctx, c3types.ReplyArgs{ChatID: 42, Text: "x"}, "a.txt", []byte("x"))
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			code := http.StatusInternalServerError
			c, _, _ := newSendChannel(t, func(w http.ResponseWriter, _ *http.Request, _ string, _ int) { replyTyped(w, code, "no") })
			fails := func(wantFails int) {
				t.Helper()
				if err := send(c); err == nil {
					t.Fatal("the send didn't fail")
				}
				if got := c.reach.out.consecFails; got != wantFails {
					t.Fatalf("failures counted = %d, want %d", got, wantFails)
				}
			}
			fails(1)
			if c.reach.isDown() {
				t.Fatal("DOWN after one failure")
			}
			fails(2)
			if got := c.host.(*fakeHost).healthEvents(); !c.reach.isDown() || len(got) != 1 {
				t.Fatalf("down=%v, notices=%d; want one notice of DOWN", c.reach.isDown(), len(got))
			}
			code = http.StatusForbidden // Telegram answered: the network is fine
			fails(2)
		})
	}
}

// impatientClient ends a request after 50 ms, not 20 s.
type impatientClient struct{ gotgbot.BotClient }

func (c impatientClient) RequestWithContext(ctx context.Context, token, method string, params map[string]any, opts *gotgbot.RequestOpts) (json.RawMessage, error) {
	short := *opts
	short.Timeout = 50 * time.Millisecond
	return c.BotClient.RequestWithContext(ctx, token, method, params, &short)
}

// A big file on a slow line runs into the time limit while Telegram is fine.
func TestReach_ASlowUploadIsNoOutage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "big.bin")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		item      c3types.MediaItem
		wantFails int
	}{
		"local file": {c3types.MediaItem{Kind: c3types.MediaFile, Path: path}, 0},
		"link":       {c3types.MediaItem{Kind: c3types.MediaFile, URL: "https://example.com/a"}, 2},
	} {
		c, _, _ := newSendChannel(t, func(_ http.ResponseWriter, r *http.Request, _ string, _ int) { <-r.Context().Done() })
		c.bot.BotClient = impatientClient{c.bot.BotClient}
		var err error
		for range 2 {
			if _, err = c.SendReply(c3types.ReplyArgs{ChatID: 42, Media: []c3types.MediaItem{tc.item}}); err == nil {
				t.Fatal("the send didn't fail")
			}
		}
		if got := c.reach.out.consecFails; got != tc.wantFails {
			t.Errorf("%s: failures counted = %d, want %d", name, got, tc.wantFails)
		}
		if tc.wantFails == 0 && !strings.Contains(err.Error(), "upload was not finished") {
			t.Errorf("%s: error = %q, want it to say what happened", name, err)
		}
	}
}

// An approval that ends while its card is being sent, or that has too little
// time left for the queue, says nothing about the network. Nor does a typing
// signal, which comes every few seconds: two of them are one short hiccup.
func TestReach_WhatDoesNotCount(t *testing.T) {
	asked := make(chan struct{}, 1)
	c, ss, _ := newSendChannel(t, func(w http.ResponseWriter, r *http.Request, method string, _ int) {
		if method == "sendChatAction" {
			replyTyped(w, 500, "no")
			return
		}
		asked <- struct{}{}
		<-r.Context().Done()
	})
	for range 2 {
		ctx, cancel := context.WithCancel(context.Background())
		go func() { <-asked; cancel() }()
		if _, err := c.SendApprovalCard(ctx, c3types.ReplyArgs{ChatID: 42, Text: "x"}); err == nil {
			t.Fatal("a cancelled card was sent")
		}
		if err := c.SendTyping(44, nil); err == nil { // a chat with slots left, or typing isn't sent at all
			t.Fatal("typing didn't fail")
		}
	}
	for range 5 { // use up the chat's burst, so the next one would have to wait
		c.rate.perChatLimiter(43).Allow()
	}
	before := len(ss.methods())
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if _, err := c.SendApprovalCard(ctx, c3types.ReplyArgs{ChatID: 43, Text: "x"}); err == nil || len(ss.methods()) != before {
		t.Fatalf("err = %v, want a refusal by the rate wait", err)
	}
	if got := c.reach.out.consecFails; got != 0 {
		t.Fatalf("failures counted = %d, want 0", got)
	}
}
