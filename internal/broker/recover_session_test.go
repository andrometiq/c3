package broker

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/queue"
)

// recoverViaPeer runs hello then a RecoverSessionReq over a peer pair and
// returns the decoded response. The peer conn is left open for further reads.
func recoverViaPeer(t *testing.T, b *Broker, cwd, stableID string) (*ipc.Conn, func(), ipc.RecoverSessionResp) {
	t.Helper()
	peer, done := peerPair(t, b)
	if err := peer.WriteJSON(ipc.HelloMsg{Build: "test", Op: ipc.OpHello, CLI: "claude", PID: 1, CWD: cwd}); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.ReadFrame(); err != nil { // hello ack
		t.Fatal(err)
	}
	if err := peer.WriteJSON(ipc.RecoverSessionReq{Op: ipc.OpRecoverSession, StableSessionID: stableID, CWD: cwd}); err != nil {
		t.Fatal(err)
	}
	// A waiting message may be delivered before the answer to the resume.
	var resp ipc.RecoverSessionResp
	if err := json.Unmarshal(readOp(t, peer, ipc.OpRecoverSessionResult), &resp); err != nil {
		t.Fatal(err)
	}
	return peer, done, resp
}

// boolPtr returns a *bool for the auto_attach_on_resume gate (nil ⇒ default ON).
func boolPtr(b bool) *bool { return &b }

func TestHandleRecoverSession_NoRouteRecovers(t *testing.T) {
	mf := mfWithTelegram()
	mf.AutoAttachOnResume = boolPtr(true)                        // gate ON: recovery fires as it does in production when opted in
	seedSessionAttachment(mf, "sess-1", time.Now().UTC(), false) // → c3 / 281
	b := brokerWithChannel(t, mf, &fakeChannel{})
	defer b.Shutdown()

	_, done, resp := recoverViaPeer(t, b, "/anywhere", "sess-1")
	defer done()

	if !resp.Recovered {
		t.Fatalf("expected Recovered=true, got %+v", resp)
	}
	if resp.Name != "c3" || resp.Channel != "telegram" || resp.TopicID == nil || *resp.TopicID != 281 {
		t.Fatalf("recover response fields wrong: %+v", resp)
	}
	// The route must be claimed by the recovering stub.
	tid := int64(281)
	key := MakeRouteKey("telegram", -100, &tid)
	if _, ok := b.Routes.Holder(key); !ok {
		t.Fatal("route should be claimed after a successful recover")
	}
}

// TestHandleRecoverSession_CarriesBacklogPreview covers BUG #2: a recovered
// resume must carry a compact backlog PREVIEW (QueuedSummary), not just a count,
// so the adapter can surface the actual held messages into the resumed session.
func TestHandleRecoverSession_CarriesBacklogPreview(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	mf := mfWithTelegram()
	mf.AutoAttachOnResume = boolPtr(true)                        // gate ON: recovery fires
	seedSessionAttachment(mf, "sess-1", time.Now().UTC(), false) // → c3 / 281
	b := brokerWithChannel(t, mf, &fakeChannel{})
	defer b.Shutdown()

	tid := int64(281)
	qrk := queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &tid}
	for i := int64(1); i <= 4; i++ {
		if err := b.Queue.Append(qrk, &c3types.Inbound{
			Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: i,
			Sender: c3types.Sender{Username: "k"}, Text: "held msg", Timestamp: time.Now(),
		}); err != nil {
			t.Fatal(err)
		}
	}

	_, done, resp := recoverViaPeer(t, b, "/anywhere", "sess-1")
	defer done()

	if !resp.Recovered || resp.QueuedCount != 4 {
		t.Fatalf("expected recovered with 4 queued, got %+v", resp)
	}
	if len(resp.QueuedSummary) == 0 {
		t.Fatal("BUG #2: recover response must carry a backlog preview, not just a count")
	}
	if resp.QueuedSummary[0].MessageID != 1 || resp.QueuedSummary[0].Preview == "" {
		t.Fatalf("first preview item malformed: %+v", resp.QueuedSummary[0])
	}
}

// TestHandleRecoverSession_GateDisabledNoAutoAttach covers the opt-out: with
// auto_attach_on_resume explicitly false, a recoverable attachment is NOT auto-
// re-claimed on resume. The stable id is still recorded (so a later SIGHUP-
// enable works), but the route stays free. (Post-redesign the default is ON, so
// disabling now requires an explicit false — an absent field means enabled.)
func TestHandleRecoverSession_GateDisabledNoAutoAttach(t *testing.T) {
	mf := mfWithTelegram()
	mf.AutoAttachOnResume = boolPtr(false)                       // gate explicitly OFF (default is now ON)
	seedSessionAttachment(mf, "sess-1", time.Now().UTC(), false) // → c3 / 281
	b := brokerWithChannel(t, mf, &fakeChannel{})
	defer b.Shutdown()

	_, done, resp := recoverViaPeer(t, b, "/anywhere", "sess-1")
	defer done()

	if resp.Recovered {
		t.Fatalf("gate OFF: resume must NOT auto-attach, got %+v", resp)
	}
	tid := int64(281)
	if _, ok := b.Routes.Holder(MakeRouteKey("telegram", -100, &tid)); ok {
		t.Fatal("gate OFF: no route must be claimed on resume")
	}
	// TestHandleRecoverSession_GateReloadFlips proves the stable id is still
	// learned under the OFF gate (a later enable recovers the same session).
}

// TestHandleRecoverSession_GateReloadFlips proves the gate is read LIVE from the
// current mappings snapshot: a SIGHUP-style SetMappings that turns the gate on
// makes the very next resume auto-attach, with no broker restart.
func TestHandleRecoverSession_GateReloadFlips(t *testing.T) {
	mfOff := mfWithTelegram()
	mfOff.AutoAttachOnResume = boolPtr(false)                       // gate explicitly OFF (default is now ON)
	seedSessionAttachment(mfOff, "sess-1", time.Now().UTC(), false) // → c3 / 281
	b := brokerWithChannel(t, mfOff, &fakeChannel{})
	defer b.Shutdown()

	// First resume under the OFF config: no auto-attach.
	_, done1, resp1 := recoverViaPeer(t, b, "/a", "sess-1")
	if resp1.Recovered {
		t.Fatalf("pre-reload (gate OFF): must not recover, got %+v", resp1)
	}
	done1() // drop the first session's conn before the second attaches

	// SIGHUP reload analogue: swap in a config with the gate ON (same route data).
	mfOn := mfWithTelegram()
	mfOn.AutoAttachOnResume = boolPtr(true)
	seedSessionAttachment(mfOn, "sess-1", time.Now().UTC(), false)
	b.SetMappings(mfOn)

	// Second resume of the same session now recovers.
	_, done2, resp2 := recoverViaPeer(t, b, "/b", "sess-1")
	defer done2()
	if !resp2.Recovered || resp2.Name != "c3" {
		t.Fatalf("post-reload (gate ON): must recover to c3, got %+v", resp2)
	}
	tid := int64(281)
	if _, ok := b.Routes.Holder(MakeRouteKey("telegram", -100, &tid)); !ok {
		t.Fatal("post-reload: the route must be claimed after recovery")
	}
}

func TestHandleRecoverSession_TombstonedNoRecovery(t *testing.T) {
	mf := mfWithTelegram()
	seedSessionAttachment(mf, "sess-1", time.Now().UTC(), true) // tombstoned
	b := brokerWithChannel(t, mf, &fakeChannel{})
	defer b.Shutdown()

	_, done, resp := recoverViaPeer(t, b, "/x", "sess-1")
	defer done()
	if resp.Recovered {
		t.Fatal("tombstoned attachment must not recover")
	}
	tid := int64(281)
	if _, ok := b.Routes.Holder(MakeRouteKey("telegram", -100, &tid)); ok {
		t.Fatal("no route should be claimed for a tombstoned attachment")
	}
}

func TestHandleRecoverSession_ExpiredNoRecovery(t *testing.T) {
	mf := mfWithTelegram()
	seedSessionAttachment(mf, "sess-1", time.Now().UTC().Add(-40*24*time.Hour), false)
	b := brokerWithChannel(t, mf, &fakeChannel{})
	defer b.Shutdown()

	_, done, resp := recoverViaPeer(t, b, "/x", "sess-1")
	defer done()
	if resp.Recovered {
		t.Fatal("expired attachment must not recover")
	}
}

func TestHandleRecoverSession_MissingNoRecovery(t *testing.T) {
	mf := mfWithTelegram() // no attachment seeded
	b := brokerWithChannel(t, mf, &fakeChannel{})
	defer b.Shutdown()

	_, done, resp := recoverViaPeer(t, b, "/x", "unknown-sess")
	defer done()
	if resp.Recovered {
		t.Fatal("missing attachment must not recover")
	}
}

func TestHandleRecoverSession_HeldByAnotherLiveSession(t *testing.T) {
	mf := mfWithTelegram()
	seedSessionAttachment(mf, "sess-1", time.Now().UTC(), false) // → c3 / 281
	b := brokerWithChannel(t, mf, &fakeChannel{})
	defer b.Shutdown()

	// Another LIVE session already holds c3 (topic 281). conn non-nil → alive.
	tid := int64(281)
	key := MakeRouteKey("telegram", -100, &tid)
	holder := b.Stubs.Register("claude", 9999, "/other", struct{}{})
	if _, ok := b.Routes.Claim(key, holder); !ok {
		t.Fatal("precondition: holder should claim the route")
	}

	_, done, resp := recoverViaPeer(t, b, "/anywhere", "sess-1")
	defer done()

	if resp.Recovered {
		t.Fatal("recovery must be skipped when the topic is held by another live session")
	}
	if h, ok := b.Routes.Holder(key); !ok || h.ConnID != holder.ConnID {
		t.Fatal("the original live holder must keep the claim")
	}
}

func TestHandleRecoverSession_DualPathRecordsCurrentRoutes(t *testing.T) {
	// Attach-first: the stub already holds a route (claimed by cwd) BEFORE the
	// recover op arrives. The recover op must NOT re-claim, but must RECORD the
	// current route under the stable id (dual-path recording). Uses the DEFAULT
	// config, proving the record-only branch runs regardless of the gate — the
	// cur!=nil path is gate-independent, only the auto-re-claim is gated.
	mf := mfWithTelegram()
	b := brokerWithChannel(t, mf, &fakeChannel{})
	defer b.Shutdown()

	peer, done := peerPair(t, b)
	defer done()
	if err := peer.WriteJSON(ipc.HelloMsg{Build: "test", Op: ipc.OpHello, CLI: "claude", PID: 1, CWD: "/x"}); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.ReadFrame(); err != nil { // hello ack
		t.Fatal(err)
	}
	// Attach by topic id 412 (feature-x) first.
	if err := peer.WriteJSON(ipc.AttachReq{Op: ipc.OpAttach, TopicID: func() *int64 { t := int64(412); return &t }(), Group: "work"}); err != nil {
		t.Fatal(err)
	}
	raw, err := peer.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var ack ipc.AttachedMsg
	if err := json.Unmarshal(raw, &ack); err != nil || !ack.OK {
		t.Fatalf("attach failed: ack=%+v err=%v", ack, err)
	}

	// Now the recover op arrives — already attached.
	if err := peer.WriteJSON(ipc.RecoverSessionReq{Op: ipc.OpRecoverSession, StableSessionID: "late-sess", CWD: "/x"}); err != nil {
		t.Fatal(err)
	}
	raw, err = peer.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var resp ipc.RecoverSessionResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Recovered {
		t.Fatal("attach-first must NOT report Recovered (no re-claim)")
	}
	// The current route (feature-x / 412) must be recorded under the stable id.
	sa, ok := b.Mappings().LookupSessionAttachment("claude", "late-sess")
	if !ok {
		t.Fatal("dual-path: the current route must be recorded under the stable id")
	}
	if sa.Name != "feature-x" || sa.TopicID == nil || *sa.TopicID != 412 || sa.Group != "work" {
		t.Fatalf("recorded attachment = %+v (want feature-x / 412 / work)", sa)
	}
}

func TestHandleRecoverSession_BadRequest(t *testing.T) {
	mf := mfWithTelegram()
	b := brokerWithChannel(t, mf, &fakeChannel{})
	defer b.Shutdown()

	peer, done := peerPair(t, b)
	defer done()
	if err := peer.WriteJSON(ipc.HelloMsg{Build: "test", Op: ipc.OpHello, CLI: "claude", PID: 1, CWD: "/x"}); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.ReadFrame(); err != nil {
		t.Fatal(err)
	}
	// Empty stable id → fail-closed error response, no recovery.
	if err := peer.WriteJSON(ipc.RecoverSessionReq{Op: ipc.OpRecoverSession, StableSessionID: ""}); err != nil {
		t.Fatal(err)
	}
	raw, err := peer.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var resp ipc.RecoverSessionResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Recovered || resp.Err == "" {
		t.Fatalf("empty stable id must produce an error response, got %+v", resp)
	}
}

// The newest record of a chat tells who had it last, so each recovery counts, however soon it comes.
func TestRecoverSession_DatesTheRecord(t *testing.T) {
	topic := int64(281)
	record := func(ago time.Duration) mappings.SessionAttachment {
		return mappings.SessionAttachment{Channel: "telegram", ChatID: -100, TopicID: &topic, Name: "c3", LastAttachedAt: time.Now().UTC().Add(-ago)}
	}
	for name, test := range map[string]struct {
		ago, other time.Duration // since it was dated, and since another session of that chat was; 0 for none
		isDated    bool
	}{
		"another had it since":  {ago: 2 * time.Minute, other: time.Minute, isDated: true},
		"another had it before": {ago: time.Minute, other: 2 * time.Minute},
		"a reconnect":           {ago: time.Minute},
		"an old date":           {ago: 2 * time.Hour, isDated: true}, // or a session that is in use would be forgotten
	} {
		t.Run(name, func(t *testing.T) {
			mf := mfWithTelegram()
			mine := record(test.ago)
			mf.UpsertSessionAttachment("claude", "sess-1", mine)
			if test.other != 0 {
				mf.UpsertSessionAttachment("codex", "sess-2", record(test.other))
			}
			b := brokerWithChannel(t, mf, &fakeChannel{})
			defer b.Shutdown()

			stub := b.Stubs.Register("claude", 1, "/x", nil)
			stub.SetStableSessionID("sess-1")
			if _, _, _, ok := b.recoverSession(stub); !ok {
				t.Fatal("expected recoverSession to succeed")
			}
			if got, _ := b.Mappings().LookupSessionAttachment("claude", "sess-1"); got.LastAttachedAt.After(mine.LastAttachedAt) != test.isDated {
				t.Fatalf("dated %v, was %v", got.LastAttachedAt, mine.LastAttachedAt)
			}
		})
	}
}

// The other session that had the topic is gone by now, but this one doesn't have it either.
func TestNoteRecovery_NeedsTheChatItself(t *testing.T) {
	mf, topic := mfWithTelegram(), int64(281)
	t0 := time.Now().UTC().Add(-2 * time.Hour)
	mf.UpsertSessionAttachment("claude", "sess-1", mappings.SessionAttachment{Channel: "telegram", ChatID: -100, TopicID: &topic, Name: "c3", LastAttachedAt: t0})
	b := brokerWithChannel(t, mf, &fakeChannel{})
	defer b.Shutdown()
	stub := b.Stubs.Register("claude", 1, "/x", nil)
	stub.SetStableSessionID("sess-1")
	b.noteRecovery(stub)
	if got, _ := b.Mappings().LookupSessionAttachment("claude", "sess-1"); !got.LastAttachedAt.Equal(t0) {
		t.Fatalf("dated %v, was %v", got.LastAttachedAt, t0)
	}
}

// A session that gets its web chat back while another has its topic wasn't the last one in that topic.
func TestRecoverSession_KeepsTheDateWhileAnotherHasAChat(t *testing.T) {
	mf := mfWithTelegram()
	t0, topic := time.Now().UTC().Add(-2*time.Hour), int64(281)
	mf.UpsertSessionAttachment("claude", "sess-1", mappings.SessionAttachment{
		Channel: "telegram", ChatID: -100, TopicID: &topic, Name: "c3", LastAttachedAt: t0,
		Routes: []mappings.RouteRef{{Channel: "telegram", ChatID: -100, TopicID: &topic, Name: "c3"}, {Channel: "web", ChatID: 1, Name: "web"}},
	})
	b := brokerWithChannel(t, mf, &fakeChannel{})
	defer b.Shutdown()
	registerTestChannel(b, &webFakeChannel{fakeChannel: &fakeChannel{}})
	b.Routes.Claim(MakeRouteKey("telegram", -100, &topic), b.Stubs.Register("claude", os.Getpid(), "/y", nil))

	stub := b.Stubs.Register("claude", 1, "/x", nil)
	stub.SetStableSessionID("sess-1")
	if key, _, _, ok := b.recoverSession(stub); !ok || key.Channel != "web" {
		t.Fatalf("expected the web chat only, got %+v, %v", key, ok)
	}
	if sa, _ := b.Mappings().LookupSessionAttachment("claude", "sess-1"); !sa.LastAttachedAt.Equal(t0) {
		t.Fatalf("dated %v, was %v", sa.LastAttachedAt, t0)
	}
}

func TestRecoverSession_DMRoute(t *testing.T) {
	mf := mfWithTelegram()
	mf.AutoAttachOnResume = boolPtr(true) // gate ON: recovery fires
	mf.UpsertSessionAttachment("claude", "dm-sess", mappings.SessionAttachment{
		Channel: "telegram", ChatID: 42, TopicID: nil, Name: "dm",
		LastAttachedAt: time.Now().UTC(),
	})
	b := brokerWithChannel(t, mf, &fakeChannel{})
	defer b.Shutdown()

	_, done, resp := recoverViaPeer(t, b, "/anywhere", "dm-sess")
	defer done()
	if !resp.Recovered || resp.Name != "dm" || resp.TopicID != nil {
		t.Fatalf("expected DM recovery (name=dm, no topic), got %+v", resp)
	}
}

func TestRecoverSession_EmptyStableIDNoOp(t *testing.T) {
	mf := mfWithTelegram()
	b := brokerWithChannel(t, mf, &fakeChannel{})
	defer b.Shutdown()
	stub := b.Stubs.Register("claude", 1, "/x", nil) // no stable id
	if _, _, _, ok := b.recoverSession(stub); ok {
		t.Fatal("recoverSession must be a no-op without a stable id")
	}
}

// TestRecoverSession_SinglePeekCountPreviewConsistent pins §3c: recoverSession
// returns the count AND the preview from ONE backlogSummary peek, so they always
// describe the same queue snapshot. With a queue at the preview cap the count
// and the preview length are exactly equal — a regression that peeked twice
// (the old stale-double-peek TOCTOU) could return a count and a preview drawn
// from two different snapshots.
func TestRecoverSession_SinglePeekCountPreviewConsistent(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	mf := mfWithTelegram()
	seedSessionAttachment(mf, "sess-1", time.Now().UTC(), false) // → c3 / 281
	b := brokerWithChannel(t, mf, &fakeChannel{})
	defer b.Shutdown()

	tid := int64(281)
	qrk := queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &tid}
	for i := int64(1); i <= backlogSummaryMax; i++ {
		if err := b.Queue.Append(qrk, &c3types.Inbound{
			Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: i,
			Sender: c3types.Sender{Username: "k"}, Text: "held msg", Timestamp: time.Now(),
		}); err != nil {
			t.Fatal(err)
		}
	}

	stub := b.Stubs.Register("claude", 1, "/x", nil)
	stub.SetStableSessionID("sess-1")

	key, cnt, preview, ok := b.recoverSession(stub)
	if !ok {
		t.Fatal("expected recoverSession to succeed")
	}
	if cnt != backlogSummaryMax {
		t.Fatalf("count = %d, want %d", cnt, backlogSummaryMax)
	}
	if len(preview) != cnt {
		t.Fatalf("preview length %d disagrees with count %d — a single peek must keep them consistent", len(preview), cnt)
	}
	if preview[0].MessageID != 1 || preview[0].Preview == "" {
		t.Fatalf("first preview item malformed: %+v", preview[0])
	}
	if !key.HasTopic || key.TopicID != 281 {
		t.Fatalf("recovered key = %+v, want own topic 281", key)
	}
}

func TestRecoverWelcomeText_LiveVsQueueOnly(t *testing.T) {
	if got := recoverWelcomeText("my-topic", 0, true); got != "🔄 Resumed — re-attached to **my-topic**. Listening here again." {
		t.Fatalf("live queued=0: got %q", got)
	}
	if got := recoverWelcomeText("my-topic", 2, true); got != "🔄 Resumed — re-attached to **my-topic**. 2 held messages waiting." {
		t.Fatalf("live queued=2: got %q", got)
	}
	if got := recoverWelcomeText("my-topic", 0, false); strings.Contains(got, "Listening here again") || !strings.Contains(got, "queue-only") {
		t.Fatalf("queue-only queued=0 must not claim listening: got %q", got)
	}
	if got := recoverWelcomeText("my-topic", 1, false); !strings.Contains(got, "queue-only") || !strings.Contains(got, "1 held message waiting") {
		t.Fatalf("queue-only queued=1: got %q", got)
	}
}

func TestSendRecoverWelcome_HonestForPullOnlyStub(t *testing.T) {
	mf := mfWithTelegram()
	ch := &fakeChannel{}
	b := brokerWithChannel(t, mf, ch)
	defer b.Shutdown()

	tid := int64(281)
	key := MakeRouteKey("telegram", -100, &tid)

	// Negotiated stub with Channel.Eligible=false (e.g. reopened agy before register).
	pullStub := b.Stubs.Register("agy", 10, "/work", nil)
	pullStub.delivery = &negotiatedSession{
		offer: ipc.DeliveryOffer{Version: 1, Receipts: "transcript", Fetch: "consume"},
		live: ipc.DeliveryLive{
			Channel: ipc.DeliveryEligibility{Eligible: false, Reason: "awaiting c3-agy-adapter register"},
		},
		routes: map[RouteKey]*negotiatedRoute{},
	}
	pullStub.deliveryModes.Store(&ipc.DeliveryAcceptance{Version: 1, Modes: []string{"channel"}})
	pullStub.deliveryReady.Store(true)
	b.sendRecoverWelcome(pullStub, key, "my-topic", 0)

	// Legacy queue-only stub.
	legacyQueueStub := b.Stubs.Register("desktop", 11, "/work", nil)
	legacyQueueStub.SetRenderRoute(ipc.RenderQueueOnly, "poll-only", true)
	b.sendRecoverWelcome(legacyQueueStub, key, "my-topic", 0)

	// Live-capable stub (e.g. Claude or armed agy).
	liveStub := b.Stubs.Register("agy", 12, "/work", nil)
	liveStub.delivery = &negotiatedSession{
		offer: ipc.DeliveryOffer{Version: 1, Receipts: "transcript", Fetch: "consume"},
		live: ipc.DeliveryLive{
			Channel: ipc.DeliveryEligibility{Eligible: true},
		},
		routes: map[RouteKey]*negotiatedRoute{},
	}
	liveStub.deliveryModes.Store(&ipc.DeliveryAcceptance{Version: 1, Modes: []string{"channel"}})
	liveStub.deliveryReady.Store(true)
	b.sendRecoverWelcome(liveStub, key, "my-topic", 0)

	ch.mu.Lock()
	replies := append([]c3types.ReplyArgs(nil), ch.replyCalls...)
	ch.mu.Unlock()
	if len(replies) != 3 {
		t.Fatalf("got %d recover-welcome replies, want 3", len(replies))
	}
	if strings.Contains(replies[0].Text, "Listening here again") || !strings.Contains(replies[0].Text, "arming live push") {
		t.Fatalf("negotiated pull-only agy welcome = %q, want arming live push", replies[0].Text)
	}
	if strings.Contains(replies[1].Text, "Listening here again") || !strings.Contains(replies[1].Text, "queue-only") {
		t.Fatalf("legacy queue-only welcome = %q", replies[1].Text)
	}
	if !strings.Contains(replies[2].Text, "Listening here again") {
		t.Fatalf("live-capable welcome = %q", replies[2].Text)
	}
}

func TestSendRecoverWelcome_EditsInPlaceWhenLivePushArms(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	mf := mfWithTelegram()
	ch := &fakeChannel{editMessages: true, replyReturnID: 4242}
	b := brokerWithChannel(t, mf, ch)
	defer b.Shutdown()

	tid := int64(281)
	key := MakeRouteKey("telegram", -100, &tid)

	stub := b.Stubs.Register("agy", 10, "/work", nil)
	if _, ok := b.Routes.Claim(key, stub); !ok {
		t.Fatal("claim failed")
	}
	stub.AddRoute(key)
	stub.delivery = &negotiatedSession{
		offer: ipc.DeliveryOffer{Version: 1, Receipts: "transcript", Fetch: "consume"},
		live: ipc.DeliveryLive{
			Channel: ipc.DeliveryEligibility{Eligible: false, Reason: "awaiting c3-agy-adapter register"},
		},
		routes: map[RouteKey]*negotiatedRoute{},
	}
	stub.deliveryModes.Store(&ipc.DeliveryAcceptance{Version: 1, Modes: []string{"channel"}})
	stub.deliveryReady.Store(true)

	b.sendRecoverWelcome(stub, key, "my-topic", 0)
	replies := ch.sendRepliesSnapshot()
	if len(replies) != 1 || !strings.Contains(replies[0].Text, "arming live push") {
		t.Fatalf("initial recover welcome = %+v, want arming live push", replies)
	}

	// Simulate `c3-agy-adapter register` reporting Channel.Eligible=true.
	report, _ := json.Marshal(ipc.DeliveryReportMsg{
		Op: ipc.OpDeliveryReport,
		Live: ipc.DeliveryLive{
			Channel: ipc.DeliveryEligibility{Eligible: true},
		},
	})
	b.handleDeliveryReport(stub, report)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		edits := ch.editSnapshot()
		if len(edits) == 1 {
			if edits[0].MessageID != 4242 || edits[0].ChatID != -100 || !strings.Contains(edits[0].Text, "Listening here again.") {
				t.Fatalf("unexpected recover welcome edit: %+v", edits[0])
			}
			// A duplicate delivery report must not trigger a second edit.
			b.handleDeliveryReport(stub, report)
			time.Sleep(20 * time.Millisecond)
			if len(ch.editSnapshot()) != 1 {
				t.Fatalf("expected single edit, got %d", len(ch.editSnapshot()))
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for in-place recover welcome edit")
}

func TestSendRecoverWelcome_LiveEditUsesFreshQueueDepth(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	mf := mfWithTelegram()
	ch := &fakeChannel{editMessages: true, replyReturnID: 4343}
	b := brokerWithChannel(t, mf, ch)
	defer b.Shutdown()

	tid := int64(281)
	key := MakeRouteKey("telegram", -100, &tid)
	qrk := queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &tid}
	if err := b.Queue.Append(qrk, &c3types.Inbound{
		Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 99,
		Sender: c3types.Sender{Username: "k"}, Text: "held msg", Timestamp: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	stub := b.Stubs.Register("agy", 10, "/work", nil)
	if _, ok := b.Routes.Claim(key, stub); !ok {
		t.Fatal("claim failed")
	}
	stub.AddRoute(key)
	stub.delivery = &negotiatedSession{
		offer: ipc.DeliveryOffer{Version: 1, Receipts: "transcript", Fetch: "consume"},
		live: ipc.DeliveryLive{
			Channel: ipc.DeliveryEligibility{Eligible: false, Reason: "awaiting c3-agy-adapter register"},
		},
		routes: map[RouteKey]*negotiatedRoute{},
	}
	stub.deliveryModes.Store(&ipc.DeliveryAcceptance{Version: 1, Modes: []string{"channel"}})
	stub.deliveryReady.Store(true)

	b.sendRecoverWelcome(stub, key, "my-topic", 1)
	replies := ch.sendRepliesSnapshot()
	if len(replies) != 1 || !strings.Contains(replies[0].Text, "arming live push") || !strings.Contains(replies[0].Text, "1 held message waiting") {
		t.Fatalf("initial recover welcome = %+v, want arming live push with 1 held message", replies)
	}

	// Drain the held message before live push arms (e.g. fetch_queue ran first).
	if _, err := b.Queue.Consume(qrk, -1); err != nil {
		t.Fatal(err)
	}

	report, _ := json.Marshal(ipc.DeliveryReportMsg{
		Op: ipc.OpDeliveryReport,
		Live: ipc.DeliveryLive{
			Channel: ipc.DeliveryEligibility{Eligible: true},
		},
	})
	b.handleDeliveryReport(stub, report)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		edits := ch.editSnapshot()
		if len(edits) == 1 {
			if edits[0].MessageID != 4343 || !strings.Contains(edits[0].Text, "Listening here again.") || strings.Contains(edits[0].Text, "held message") {
				t.Fatalf("live edit used stale queue depth: %+v", edits[0])
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for fresh-queue recover welcome edit")
}

func TestHandleRecoverSession_WebOutputCarriesWebCapabilities(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	b, _, _ := brokerWithWeb(t, nil)
	defer b.Shutdown()
	b.Mappings().UpsertSessionAttachment("claude", "web-resume", recoverableMultiAttachment())

	_, done, resp := recoverViaPeer(t, b, "/proj", "web-resume")
	defer done()

	if !resp.Recovered || resp.Channel != "web" {
		t.Fatalf("resp = %+v, want recovered web output", resp)
	}
	if want := b.capsForChannel("web"); want == nil || !reflect.DeepEqual(resp.ChannelCaps["web"], want) {
		t.Fatalf("resp.ChannelCaps = %+v, want web: %+v", resp.ChannelCaps, want)
	}
}

func TestHandleRecoverSession_ReportsKnownSkipReasonsWithoutTelegramNotice(t *testing.T) {
	t.Run("held by another live session", func(t *testing.T) {
		mf := mfWithTelegram()
		seedSessionAttachment(mf, "sess-1", time.Now().UTC(), false)
		ch := &fakeChannel{}
		b := brokerWithChannel(t, mf, ch)
		defer b.Shutdown()

		tid := int64(281)
		holder := b.Stubs.Register("claude", 9999, "/other", struct{}{})
		if _, ok := b.Routes.Claim(MakeRouteKey("telegram", -100, &tid), holder); !ok {
			t.Fatal("precondition: claim failed")
		}

		_, done, resp := recoverViaPeer(t, b, "/work", "sess-1")
		defer done()
		if resp.Recovered || !strings.Contains(resp.Notice, "another live session") || !strings.Contains(resp.Notice, "claude pid 9999") {
			t.Fatalf("resp = %+v, want non-recovered with live-holder reason", resp)
		}
		if got := ch.sendRepliesSnapshot(); len(got) != 0 {
			t.Fatalf("expected no Telegram message, got %+v", got)
		}
	})

	t.Run("a topic that C3 doesn't list is still taken", func(t *testing.T) {
		mf := mfWithTelegram()
		missing := int64(99999)
		mf.UpsertSessionAttachment("claude", "sess-gone", mappings.SessionAttachment{
			Channel: "telegram", ChatID: -100, TopicID: &missing, Name: "unlisted-topic", Group: "main",
			LastAttachedAt: time.Now().UTC(),
		})
		ch := &fakeChannel{}
		b := brokerWithChannel(t, mf, ch)
		defer b.Shutdown()

		_, done, resp := recoverViaPeer(t, b, "/work", "sess-gone")
		defer done()
		if !resp.Recovered || resp.Notice != "" {
			t.Fatalf("resp = %+v, want it recovered without a notice", resp)
		}
	})

	t.Run("record is too old", func(t *testing.T) {
		mf := mfWithTelegram()
		seedSessionAttachment(mf, "sess-old", time.Now().UTC().Add(-40*24*time.Hour), false)
		ch := &fakeChannel{}
		b := brokerWithChannel(t, mf, ch)
		defer b.Shutdown()

		_, done, resp := recoverViaPeer(t, b, "/work", "sess-old")
		defer done()
		if resp.Recovered || !strings.Contains(resp.Notice, "too old") {
			t.Fatalf("resp = %+v, want non-recovered with expired-record reason", resp)
		}
		if got := ch.sendRepliesSnapshot(); len(got) != 0 {
			t.Fatalf("expected no Telegram message, got %+v", got)
		}
	})

	t.Run("auto-attach is off", func(t *testing.T) {
		mf := mfWithTelegram()
		mf.AutoAttachOnResume = boolPtr(false)
		seedSessionAttachment(mf, "sess-off", time.Now().UTC(), false)
		ch := &fakeChannel{}
		b := brokerWithChannel(t, mf, ch)
		defer b.Shutdown()

		_, done, resp := recoverViaPeer(t, b, "/work", "sess-off")
		defer done()
		if resp.Recovered || !strings.Contains(resp.Notice, "auto-attach on resume is off") {
			t.Fatalf("resp = %+v, want non-recovered with auto-attach-off reason", resp)
		}
		if got := ch.sendRepliesSnapshot(); len(got) != 0 {
			t.Fatalf("expected no Telegram message, got %+v", got)
		}
	})

	t.Run("missing or tombstoned stays quiet", func(t *testing.T) {
		mf := mfWithTelegram()
		mf.AutoAttachOnResume = boolPtr(false)
		seedSessionAttachment(mf, "sess-detached", time.Now().UTC(), true)
		b := brokerWithChannel(t, mf, &fakeChannel{})
		defer b.Shutdown()

		_, done1, resp1 := recoverViaPeer(t, b, "/work", "brand-new")
		done1()
		if resp1.Recovered || resp1.Notice != "" {
			t.Fatalf("brand-new session should stay quiet, got %+v", resp1)
		}
		_, done2, resp2 := recoverViaPeer(t, b, "/work", "sess-detached")
		defer done2()
		if resp2.Recovered || resp2.Notice != "" {
			t.Fatalf("tombstoned session should stay quiet, got %+v", resp2)
		}
	})
}
