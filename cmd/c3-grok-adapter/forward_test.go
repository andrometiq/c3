// Tests for the grokForwardLoop consume/ack state machine — the safety-critical
// path behind the 2026-07-10 double-delivery incident (task #43). Hermetic: the
// fake Grok leader is a temporary unix socket speaking the register/ACP
// protocol, and the "broker" is the far side of a net.Pipe — no network, no
// real broker, no Telegram. Patterns mirror cmd/c3-codex-adapter's
// inbound_ack_test.go / forward_blocked_test.go and this package's
// leader_test.go fake leader.
package main

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

// fakeGrokLeader is a multi-connection fake leader: unlike leader_test.go's
// single-accept helper, it keeps accepting so a client that drops its conn
// after a failed session/prompt (leaderClient.Inject does dropConnLocked on any
// prompt error) can reconnect and be served again. failFirst session/prompt
// requests are answered with a JSON-RPC error carrying failMsg; later prompts
// succeed (user_message_chunk, then the terminal result). served receives the
// text of every SUCCESSFUL prompt, so tests can wait until a specific message
// was actually delivered live before asserting on the (absence of an) ack.
type fakeGrokLeader struct {
	sock string

	mu       sync.Mutex
	prompts  []string // successful prompt texts, in order
	attempts int      // ALL session/prompt requests seen (failed + succeeded)

	failFirst int
	failMsg   string
	served    chan string
}

func (l *fakeGrokLeader) promptAttempts() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.attempts
}

func startFakeGrokLeader(t *testing.T, failFirst int, failMsg string) *fakeGrokLeader {
	t.Helper()
	// Unix socket paths have a small OS limit. Omit the long test name while
	// honoring TMPDIR, which may itself be a long path on a disk-backed volume.
	dir, err := os.MkdirTemp("", "c3-grok-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	l := &fakeGrokLeader{
		sock:      filepath.Join(dir, "leader.sock"),
		failFirst: failFirst,
		failMsg:   failMsg,
		served:    make(chan string, 16),
	}
	ln, err := net.Listen("unix", l.sock)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go l.serveConn(conn)
		}
	}()
	return l
}

func (l *fakeGrokLeader) serveConn(conn net.Conn) {
	defer conn.Close()
	buf := []byte{}
	readMsg := func() (map[string]any, error) {
		for {
			if len(buf) >= 4 {
				n := int(buf[0])<<24 | int(buf[1])<<16 | int(buf[2])<<8 | int(buf[3])
				if len(buf) >= 4+n {
					body := buf[4 : 4+n]
					buf = buf[4+n:]
					var m map[string]any
					if err := json.Unmarshal(body, &m); err != nil {
						return nil, err
					}
					return m, nil
				}
			}
			tmp := make([]byte, 4096)
			// Generous idle deadline: the unlatch test parks the conn between
			// messages while it asserts no-ack windows; a short deadline here
			// would kill the conn and turn the next inject into a failure.
			_ = conn.SetReadDeadline(time.Now().Add(30 * time.Second))
			k, err := conn.Read(tmp)
			if err != nil {
				return nil, err
			}
			buf = append(buf, tmp[:k]...)
		}
	}
	writeMsg := func(v any) {
		raw, _ := json.Marshal(v)
		hdr := []byte{byte(len(raw) >> 24), byte(len(raw) >> 16), byte(len(raw) >> 8), byte(len(raw))}
		_, _ = conn.Write(hdr)
		_, _ = conn.Write(raw)
	}

	m, err := readMsg()
	if err != nil || m["type"] != "register" {
		return
	}
	writeMsg(map[string]any{"type": "registered", "client_id": 1, "ready": true,
		"leader_protocol_version": 1, "leader_binary_version": "test",
		"leader_capabilities": map[string]any{}})
	writeMsg(map[string]any{"type": "leader_ready"})

	for {
		m, err := readMsg()
		if err != nil {
			return
		}
		if m["type"] != "acp" {
			continue
		}
		payload, _ := m["payload"].(string)
		var acp map[string]any
		if err := json.Unmarshal([]byte(payload), &acp); err != nil {
			continue
		}
		id := acp["id"]
		method, _ := acp["method"].(string)
		switch method {
		case "initialize":
			writeMsg(map[string]any{"type": "acp", "payload": mustJSON(map[string]any{
				"jsonrpc": "2.0", "id": id, "result": map[string]any{"protocolVersion": 1},
			})})
		case "notifications/initialized":
			// no response
		case "session/load":
			writeMsg(map[string]any{"type": "acp", "payload": mustJSON(map[string]any{
				"jsonrpc": "2.0", "id": id, "result": map[string]any{"sessionId": "sess-test"},
			})})
		case "session/prompt":
			l.mu.Lock()
			l.attempts++
			fail := l.attempts <= l.failFirst
			l.mu.Unlock()
			if fail {
				writeMsg(map[string]any{"type": "acp", "payload": mustJSON(map[string]any{
					"jsonrpc": "2.0", "id": id,
					"error": map[string]any{"code": -32000, "message": l.failMsg},
				})})
				continue // client drops the conn on a prompt error; readMsg will EOF
			}
			text := ""
			if params, ok := acp["params"].(map[string]any); ok {
				if prompt, ok := params["prompt"].([]any); ok && len(prompt) > 0 {
					if block, ok := prompt[0].(map[string]any); ok {
						text, _ = block["text"].(string)
					}
				}
			}
			l.mu.Lock()
			l.prompts = append(l.prompts, text)
			l.mu.Unlock()
			// Land the user message first (the adapter treats this as the ack
			// point), then finish the turn (exercises the pendingDrain path).
			writeMsg(map[string]any{"type": "acp", "payload": mustJSON(map[string]any{
				"jsonrpc": "2.0", "method": "session/update",
				"params": map[string]any{
					"sessionId": "sess-test",
					"update": map[string]any{
						"sessionUpdate": "user_message_chunk",
						"content":       map[string]any{"type": "text", "text": "x"},
					},
				},
			})})
			time.Sleep(10 * time.Millisecond)
			writeMsg(map[string]any{"type": "acp", "payload": mustJSON(map[string]any{
				"jsonrpc": "2.0", "id": id, "result": map[string]any{"stopReason": "end_turn"},
			})})
			select {
			case l.served <- text:
			default:
			}
		default:
			writeMsg(map[string]any{"type": "acp", "payload": mustJSON(map[string]any{
				"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": -32601, "message": "nope"},
			})})
		}
	}
}

// newForwardTestAdapter builds an adapter bound to the given leader socket with
// a net.Pipe broker conn whose far side the test reads (the broker's view of
// the adapter's delivered-ack writes). Constructed directly (not via
// newAdapter) so the session id / cwd don't depend on env or
// active_sessions.json. transport stays nil — noteForwardFailure notes it but
// skips the nudge, exactly like the codex adapter's tests.
func newForwardTestAdapter(t *testing.T, sock string) (*adapter, *ipc.Conn) {
	t.Helper()
	a := &adapter{
		Session:   adaptercore.NewSession("grok"),
		forwardCh: make(chan grokForwardReq, 256),
		leader: &leaderClient{
			sessionID: "sess-test",
			cwd:       t.TempDir(),
			sockPath:  sock,
		},
	}
	a.OnTaken = a.onTaken
	// The loop ends with its test: left running, it reads the time limits that the next test changes.
	ctx, cancel := context.WithCancel(context.Background())
	a.runCtx = ctx
	done := make(chan struct{})
	go func() { defer close(done); a.grokForwardLoop() }()
	peerSide, brokerSide := net.Pipe()
	t.Cleanup(func() {
		cancel()
		_ = peerSide.Close()
		_ = brokerSide.Close()
		close(a.forwardCh)
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("the forward loop still runs")
		}
	})
	a.ConnMu.Lock()
	a.Conn = ipc.NewConn(brokerSide)
	a.ConnMu.Unlock()
	return a, ipc.NewConn(peerSide)
}

// startAckReader starts the SINGLE reader goroutine for a broker-side conn and
// streams every parsed InboundDeliveredMsg into the returned channel. Use this
// (not repeated readDeliveredAck calls) when a test asserts a NO-ack window and
// then a real ack on the same conn: each readDeliveredAck timeout leaves an
// orphaned ReadFrame goroutine that would race the next reader for — and
// swallow — the later frame. The goroutine exits when the pipe closes
// (t.Cleanup).
func startAckReader(c *ipc.Conn) <-chan ipc.InboundDeliveredMsg {
	ch := make(chan ipc.InboundDeliveredMsg, 16)
	go func() {
		defer close(ch)
		for {
			raw, err := c.ReadFrame()
			if err != nil {
				return
			}
			var m ipc.InboundDeliveredMsg
			if json.Unmarshal(raw, &m) == nil {
				ch <- m
			}
		}
	}()
	return ch
}

// readDeliveredAck reads one frame off the broker-side conn within a deadline
// and returns the parsed InboundDeliveredMsg + whether a frame arrived. A
// nil/closed read or timeout means "no ack was sent". Mirrors the codex
// adapter's helper of the same name. Safe only when it is the LAST read a test
// performs on the conn (see startAckReader for the mixed case).
func readDeliveredAck(t *testing.T, c *ipc.Conn, within time.Duration) (ipc.InboundDeliveredMsg, bool) {
	t.Helper()
	type res struct {
		raw []byte
		err error
	}
	ch := make(chan res, 1)
	go func() {
		raw, err := c.ReadFrame()
		ch <- res{raw, err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			return ipc.InboundDeliveredMsg{}, false
		}
		var m ipc.InboundDeliveredMsg
		if err := json.Unmarshal(r.raw, &m); err != nil {
			t.Fatalf("unmarshal delivered ack: %v", err)
		}
		return m, true
	case <-time.After(within):
		return ipc.InboundDeliveredMsg{}, false
	}
}

func inboundRaw(t *testing.T, msg ipc.InboundMsg) []byte {
	t.Helper()
	raw, err := json.Marshal(msg)
	if err != nil {
		t.Fatalf("marshal inbound: %v", err)
	}
	return raw
}

func waitServed(t *testing.T, l *fakeGrokLeader, within time.Duration) string {
	t.Helper()
	select {
	case text := <-l.served:
		return text
	case <-time.After(within):
		t.Fatal("fake leader never served the prompt")
		return ""
	}
}

// (a) Ack confirmation: a successful live inject must send an
// OpInboundDelivered ack echoing Covered VERBATIM as Count, so the broker
// Consumes exactly the lines this (possibly merged) push covered. The 2026-07-10
// incident showed zero inbound_delivered lines all day — this pins the confirm.
func TestGrokForward_InjectSuccess_AcksCovered(t *testing.T) {
	l := startFakeGrokLeader(t, 0, "")
	a, peer := newForwardTestAdapter(t, l.sock)

	a.handleInbound(inboundRaw(t, ipc.InboundMsg{
		Op: ipc.OpInbound, Covered: 2, DeliveryToken: "broker-a-7",
		Inbound: c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: 7, Text: "hi from phone"},
	}))

	ack, got := readDeliveredAck(t, peer, 3*time.Second)
	if !got {
		t.Fatal("a successful live inject must send an OpInboundDelivered ack so the broker consumes the queued copy")
	}
	if !ack.OK || ack.UpdateID != 7 || ack.Count != 2 || ack.DeliveryToken != "broker-a-7" {
		t.Fatalf("ack = %+v, want {OK:true UpdateID:7 Count:2 DeliveryToken:broker-a-7}", ack)
	}
	if text := waitServed(t, l, time.Second); !strings.HasPrefix(text, "hi from phone") {
		t.Fatalf("injected turn should lead with the body, got %q", text)
	}
}

func TestGrokForward_OriginRouteTagsReachTurnText(t *testing.T) {
	topicID := int64(281)
	telegram := ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &topicID, Name: "c3"}
	web := ipc.RouteRef{Channel: "web", ChatID: 42, Name: "web"}

	for _, tc := range []struct {
		name   string
		routes []ipc.RouteRef
		output ipc.RouteRef
		in     c3types.Inbound
		prefix string
	}{
		{name: "single-route", routes: []ipc.RouteRef{telegram}, output: telegram, in: c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: &topicID, MessageID: 11, Text: "hello"}},
		{name: "multi-telegram", routes: []ipc.RouteRef{telegram, web}, output: web, in: c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: &topicID, MessageID: 12, Text: "hello"}, prefix: "[telegram · c3] "},
		{name: "multi-web", routes: []ipc.RouteRef{telegram, web}, output: web, in: c3types.Inbound{Channel: "web", ChatID: 42, MessageID: 13, Text: "hello"}, prefix: "[web] "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leader := startFakeGrokLeader(t, 0, "")
			a, _ := newForwardTestAdapter(t, leader.sock)
			a.SetRouteState(tc.routes, &tc.output)
			a.handleInbound(inboundRaw(t, ipc.InboundMsg{Op: ipc.OpInbound, Inbound: tc.in}))
			if got, want := waitServed(t, leader, 3*time.Second), tc.prefix+formatInboundTurnText(&tc.in); got != want {
				t.Fatalf("leader turn text=%q, want %q", got, want)
			}
		})
	}
}

// Verbatim-Count contract (C1): a zero-covered push covers no stored lines, so
// the adapter must NOT fabricate a Count=1 ack — the broker forwards Count
// verbatim and a 0→1 bump would Consume a real backlog line the push never
// delivered. Nothing-to-consume ⇒ no ack at all (claude/codex parity).
func TestGrokForward_ZeroCovered_NoAck(t *testing.T) {
	l := startFakeGrokLeader(t, 0, "")
	a, peer := newForwardTestAdapter(t, l.sock)

	a.handleInbound(inboundRaw(t, ipc.InboundMsg{
		Op: ipc.OpInbound, Covered: 0,
		Inbound: c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: 8, Text: "zero covered"},
	}))

	waitServed(t, l, 3*time.Second) // delivered live — absence of ack below isn't slowness
	if ack, got := readDeliveredAck(t, peer, 500*time.Millisecond); got {
		t.Fatalf("zero-covered push must not ack (got %+v): a bumped Count=1 would over-consume real backlog", ack)
	}
}

// (b) A failed inject must NOT ack — the durable queue keeps the message for
// fetch_queue recovery. A later one that is shown must be acked all the same: the
// broker removes exactly what that push covered, and unacked it would come twice.
func TestGrokForward_AcksWhatIsShownAfterAFailedInject(t *testing.T) {
	l := startFakeGrokLeader(t, 1, "forced inject failure") // non-transient → fails fast
	a, peer := newForwardTestAdapter(t, l.sock)

	for id, text := range []string{"older", "newer"} {
		a.handleInbound(inboundRaw(t, ipc.InboundMsg{
			Op: ipc.OpInbound, Covered: 1,
			Inbound: c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: int64(id + 1), Text: text},
		}))
	}
	if ack, got := readDeliveredAck(t, peer, 5*time.Second); !got || !ack.OK || ack.UpdateID != 2 || ack.Count != 1 {
		t.Fatalf("first ack = %+v (%v), want one for the newer message and none for the older", ack, got)
	}
	if !a.recoveryNoticeSent.Load() {
		t.Fatal("the failed inject was not noted")
	}
}

// (c) Event rendering: an event inbound (here a button callback) must inject its
// REAL payload — actor, callback data, message id — not the literal
// "(empty Telegram message)" that formatInboundTurnText produces for
// payload-less inbounds. Events are never queued broker-side, so no ack either.
func TestGrokForward_EventInbound_RendersEventContent(t *testing.T) {
	l := startFakeGrokLeader(t, 0, "")
	a, peer := newForwardTestAdapter(t, l.sock)

	a.handleInbound(inboundRaw(t, ipc.InboundMsg{
		Op: ipc.OpInbound, Covered: 0, // broker forces Covered=0 for events
		Inbound: c3types.Inbound{
			Channel: "telegram", ChatID: -100, MessageID: 42,
			Kind: c3types.InboundCallback,
			Event: &c3types.InboundEvent{Callback: &c3types.CallbackEvent{
				CallbackID: "cb1", MessageID: 42,
				Actor: c3types.Sender{Username: "maintainer"},
				Data:  "approve",
			}},
		},
	}))

	text := waitServed(t, l, 3*time.Second)
	if strings.Contains(text, "(empty Telegram message)") {
		t.Fatalf("event injected as empty message — payload discarded: %q", text)
	}
	if !strings.Contains(text, `@maintainer pressed a button (data="approve") on message 42`) {
		t.Fatalf("event content missing actor/data/message: %q", text)
	}
	if ack, got := readDeliveredAck(t, peer, 500*time.Millisecond); got {
		t.Fatalf("events cover zero stored lines and must never ack a consume, got %+v", ack)
	}
}

// Pure formatter coverage for the remaining event kinds (poll tally, reaction
// diff, system advisory, unknown fallback) — content parity with the Claude
// adapter's buildEventFrame.
func TestFormatEventTurnText_Kinds(t *testing.T) {
	tid := int64(914)

	poll := c3types.Inbound{
		ChatID: -100, TopicID: &tid, Kind: c3types.InboundPollResult,
		Event: &c3types.InboundEvent{PollResult: &c3types.PollResult{
			PollID: "p1", Question: "lunch?", TotalVoters: 3, IsClosed: true,
			Options: []c3types.PollOptionTally{{Text: "yes", VoterCount: 2}, {Text: "no", VoterCount: 1}},
		}},
	}
	got := formatEventTurnText(&poll)
	for _, want := range []string{`Poll results: "lunch?" — 3 votes`, "yes:2 no:1", "(closed)", "poll_result event", "-100/914"} {
		if !strings.Contains(got, want) {
			t.Fatalf("poll event missing %q in %q", want, got)
		}
	}

	reaction := c3types.Inbound{
		ChatID: -100, Kind: c3types.InboundReaction,
		Event: &c3types.InboundEvent{Reaction: &c3types.ReactionEvent{
			MessageID: 5, Actor: c3types.Sender{UserID: 99}, Added: []string{"👍"}, Removed: []string{"👎"},
		}},
	}
	got = formatEventTurnText(&reaction)
	for _, want := range []string{"user 99 reacted on message 5", "added 👍", "removed 👎"} {
		if !strings.Contains(got, want) {
			t.Fatalf("reaction event missing %q in %q", want, got)
		}
	}

	system := c3types.Inbound{
		Kind: c3types.InboundSystem, // broker-originated: no ChatID
		Event: &c3types.InboundEvent{System: &c3types.SystemEvent{
			Source: "telegram", Level: "warn", Title: "down", Message: "fetch is down",
		}},
	}
	got = formatEventTurnText(&system)
	if !strings.Contains(got, "⚠️ SYSTEM: fetch is down") {
		t.Fatalf("system event missing message: %q", got)
	}
	if strings.Contains(got, "· 0") {
		t.Fatalf("ChatID-less system event must omit the channel suffix: %q", got)
	}

	unknown := c3types.Inbound{ChatID: -100, Kind: "mystery"}
	if got = formatEventTurnText(&unknown); !strings.Contains(got, "(mystery event)") {
		t.Fatalf("unknown event should fall back safely, got %q", got)
	}
}

// Only a fetch_queue that empties the queue (ack=true, Remaining==0) makes the
// waiting injects stale and the next failure worth a notice; a peek must not.
func TestToolFetchQueue_OnlyAFullDrainCounts(t *testing.T) {
	a, peer := newForwardTestAdapter(t, filepath.Join(t.TempDir(), "missing.sock"))

	serveOne := func(remaining int) {
		raw, err := peer.ReadFrame()
		if err != nil {
			return
		}
		var req ipc.FetchQueueReq
		if json.Unmarshal(raw, &req) != nil {
			return
		}
		resp, _ := json.Marshal(ipc.FetchQueueResp{Op: ipc.OpFetchQueueResult, ID: req.ID, Remaining: remaining})
		a.DispatchFetchQueueResult(resp)
	}
	call := func(args map[string]any) {
		t.Helper()
		raw, _ := json.Marshal(args)
		res, err := a.FetchTool(a.FetchText)(context.Background(), &mcp.CallToolRequest{
			Params: &mcp.CallToolParamsRaw{Arguments: raw},
		})
		if err != nil || res.IsError {
			t.Fatalf("fetch_queue: err=%v res=%+v", err, res)
		}
	}

	a.recoveryNoticeSent.Store(true)
	go serveOne(0)
	call(map[string]any{"limit": "all", "ack": false})
	go serveOne(4)
	call(map[string]any{"limit": float64(3)})
	if !a.recoveryNoticeSent.Load() || a.forwardEpoch.Load() != 0 {
		t.Fatal("a peek or a partial drain counted as a full one")
	}
	go serveOne(0)
	call(map[string]any{"limit": "all"})
	if a.recoveryNoticeSent.Load() || a.forwardEpoch.Load() != 1 {
		t.Fatal("a full drain did not count")
	}
}

// Transient-vs-fatal classification for the busy-retry loop: mid-turn phrases
// retry; anything else (including the incident's post-write failures) fails
// fast so the durable queue keeps the message.
func TestIsTransientInjectErr(t *testing.T) {
	transient := []string{
		"TurnInFlight: a turn is already running",
		"session/prompt: turn in flight",
		"agent busy, try again",
		"previous turn has not finished",
	}
	for _, s := range transient {
		if !isTransientInjectErr(errFromString(s)) {
			t.Fatalf("%q should classify transient (retry)", s)
		}
	}
	fatal := []string{
		"session/prompt: forced inject failure",
		"dial unix /tmp/leader.sock: no such file",
		"context deadline exceeded",
	}
	for _, s := range fatal {
		if isTransientInjectErr(errFromString(s)) {
			t.Fatalf("%q should classify fatal (fail fast)", s)
		}
	}
	if isTransientInjectErr(nil) {
		t.Fatal("nil error is not transient")
	}
}

func errFromString(s string) error { return &stringError{s} }

type stringError struct{ s string }

func (e *stringError) Error() string { return e.s }

// Busy-retry: a transient (mid-turn) failure followed by success must succeed
// overall — one retry, prompt delivered exactly once.
func TestInjectWithRetry_TransientThenSuccess(t *testing.T) {
	// Shorten the backoff schedule (vars exist for exactly this; production
	// never reassigns them). No other test's forward loop is mid-retry here —
	// non-transient failures in the other tests fail fast without reading these.
	oldBase, oldMax := injectRetryBaseWait, injectRetryMaxWait
	injectRetryBaseWait, injectRetryMaxWait = 10*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() { injectRetryBaseWait, injectRetryMaxWait = oldBase, oldMax })

	l := startFakeGrokLeader(t, 1, "turn in flight — try again")
	a, _ := newForwardTestAdapter(t, l.sock)

	if err := a.injectWithRetry(context.Background(), "retry me", 11); err != nil {
		t.Fatalf("transient-then-success must succeed, got %v", err)
	}
	if got := l.promptAttempts(); got != 2 {
		t.Fatalf("prompt attempts = %d, want 2 (one transient failure + one success)", got)
	}
	if text := waitServed(t, l, time.Second); text != "retry me" {
		t.Fatalf("served prompt = %q, want %q", text, "retry me")
	}
}

// readRecoverReq reads one frame off the broker-side conn and parses it as a
// RecoverSessionReq (same timeout pattern as readDeliveredAck).
func readRecoverReq(t *testing.T, c *ipc.Conn, within time.Duration) (ipc.RecoverSessionReq, bool) {
	t.Helper()
	type res struct {
		raw []byte
		err error
	}
	ch := make(chan res, 1)
	go func() {
		raw, err := c.ReadFrame()
		ch <- res{raw, err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			return ipc.RecoverSessionReq{}, false
		}
		var m ipc.RecoverSessionReq
		if err := json.Unmarshal(r.raw, &m); err != nil {
			t.Fatalf("unmarshal recover req: %v", err)
		}
		return m, true
	case <-time.After(within):
		return ipc.RecoverSessionReq{}, false
	}
}

// Broker-restart refire (§3d2): refireRecoverOnReconnect must demote the guard
// from once-per-process to once-per-connection — reset it and re-send
// RecoverSessionReq with the stable session id so a FRESH broker re-learns the
// sid and post-restart attaches are recorded for future resume.
func TestRefireRecoverOnReconnect_ResetsGuardAndRefires(t *testing.T) {
	a, peer := newForwardTestAdapter(t, filepath.Join(t.TempDir(), "missing.sock"))
	a.CurrentEpoch().Asked.Store(true) // simulate: already fired on the OLD connection
	conn := a.RawConn()
	a.PublishConn(conn)
	a.OpenConn(conn)

	a.refireRecoverOnReconnect(context.Background())

	req, got := readRecoverReq(t, peer, 3*time.Second)
	if !got {
		t.Fatal("reconnect must re-fire RecoverSessionReq — without it a fresh broker never learns the stable id and resume silently breaks")
	}
	if req.Op != ipc.OpRecoverSession || req.StableSessionID != "sess-test" {
		t.Fatalf("recover req = %+v, want OpRecoverSession with stable id %q", req, "sess-test")
	}
	// Resolve the in-flight fireRecover (as brokerReader would) so its goroutine
	// doesn't idle out on the 8s response timeout.
	resp, _ := json.Marshal(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult})
	a.DispatchRecovered(resp)

	if !a.CurrentEpoch().Asked.Load() {
		t.Fatal("the refire must re-arm the once-per-connection guard")
	}
}

// A message waits for Grok's turn to end, and in the queue. A fetch that is canceled
// before its answer comes must leave it to the live push alone.
func TestCanceledFetchDoesNotRepeatALiveMessage(t *testing.T) {
	oldBase, oldMax := injectRetryBaseWait, injectRetryMaxWait
	injectRetryBaseWait, injectRetryMaxWait = 300*time.Millisecond, 300*time.Millisecond
	t.Cleanup(func() { injectRetryBaseWait, injectRetryMaxWait = oldBase, oldMax })
	l := startFakeGrokLeader(t, 2, "turn in flight")
	a, peer := newForwardTestAdapter(t, l.sock)
	topic := ipc.RouteRef{Channel: "telegram", ChatID: -100, Name: "c3"}
	a.SetRouteState([]ipc.RouteRef{topic}, &topic)
	message := c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: 1, Text: "please deploy"}
	queue, members := []c3types.Inbound{message}, []ipc.FetchReceiptMember{{RecordID: "1"}}
	asked, answerNow, delivered := make(chan struct{}, 2), make(chan struct{}), make(chan struct{})
	go func() {
		for {
			raw, err := peer.ReadFrame()
			if err != nil {
				return
			}
			switch op, _ := ipc.PeekOp(raw); op {
			case ipc.OpInboundDelivered, ipc.OpFetchTake:
				queue, members = nil, nil
				if op == ipc.OpInboundDelivered {
					close(delivered)
				}
			case ipc.OpFetchQueue:
				var req ipc.FetchQueueReq
				_ = json.Unmarshal(raw, &req)
				answer, _ := json.Marshal(ipc.FetchQueueResp{Op: ipc.OpFetchQueueResult, ID: req.ID, Messages: queue, Members: members})
				asked <- struct{}{}
				<-answerNow
				a.DispatchFetchQueueResult(answer)
			}
		}
	}()
	fetch := func(ctx context.Context) string {
		result, err := a.FetchTool(a.FetchText)(ctx, &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Arguments: json.RawMessage(`{}`)}})
		if err != nil {
			t.Fatal(err)
		}
		return result.Content[0].(*mcp.TextContent).Text
	}

	a.handleInbound(inboundRaw(t, ipc.InboundMsg{Op: ipc.OpInbound, Covered: 1, Inbound: message}))
	ctx, cancel := context.WithCancel(context.Background())
	go func() { <-asked; cancel() }()
	if text := fetch(ctx); !strings.Contains(text, "nothing was taken") {
		t.Fatalf("canceled fetch says %q", text)
	}
	close(answerNow)
	if live := waitServed(t, l, 5*time.Second); !strings.Contains(live, message.Text) {
		t.Fatalf("shown live: %q", live)
	}
	select {
	case <-delivered:
	case <-time.After(5 * time.Second):
		t.Fatal("the live message was not confirmed")
	}
	if text := fetch(context.Background()); strings.Contains(text, message.Text) {
		t.Fatalf("the message came live and with the next fetch:\n%s", text)
	}
}
