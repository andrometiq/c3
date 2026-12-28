package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/testutil"
)

// frameSink drains every frame the adapter writes to its broker connection.
type frameSink struct {
	mu     sync.Mutex
	frames []map[string]any
}

func (s *frameSink) run(conn *ipc.Conn) {
	for {
		raw, err := conn.ReadFrame()
		if err != nil {
			return
		}
		var m map[string]any
		if json.Unmarshal(raw, &m) == nil {
			s.mu.Lock()
			s.frames = append(s.frames, m)
			s.mu.Unlock()
		}
	}
}

func (s *frameSink) find(op ipc.Op) map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, f := range s.frames {
		if f["op"] == string(op) {
			return f
		}
	}
	return nil
}

// wait returns the first frame with op, or nil when none arrives within d.
func (s *frameSink) wait(op ipc.Op, d time.Duration) map[string]any {
	deadline := time.Now().Add(d)
	for {
		if f := s.find(op); f != nil {
			return f
		}
		if time.Now().After(deadline) {
			return nil
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func waitForSocket(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if fi, err := os.Stat(path); err == nil && fi.Mode()&os.ModeSocket != 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("socket %s never appeared", path)
}

// newClaimAdapter is an armed, negotiated adapter for conversation convID with
// its push server on a private socket (C3_AGY_PUSH_SOCK) and its delivery loop
// running. Every wake/fallback text agentapi would send goes to the returned
// channel.
func newClaimAdapter(t *testing.T, convID string) (*adapter, *frameSink, chan string) {
	t.Helper()
	sockDir := testutil.ShortTempDir(t)
	if err := os.Chmod(sockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(sockDir, "push.sock")
	t.Setenv("C3_AGY_PUSH_SOCK", sock)
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("HOME", t.TempDir()) // no real agy transcript is found

	aSide, bSide := net.Pipe()
	t.Cleanup(func() { _ = aSide.Close(); _ = bSide.Close() })
	conn := ipc.NewConn(aSide)
	sink := &frameSink{}
	go sink.run(ipc.NewConn(bSide))

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	a := newAdapter()
	a.mcpReady.Store(true)
	a.runCtx = ctx
	a.PublishConn(conn)
	commitHello(a, conn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
	a.deliveryAccepted.Store(true)
	a.convID = convID
	a.push = pushEndpoint{lsAddress: "127.0.0.1:46323", csrfToken: "tok", conversationID: convID}
	a.preInvHookSeen.Store(true)
	sent := make(chan string, 16)
	a.pushFn = func(_ context.Context, _ pushEndpoint, text string) error { sent <- text; return nil }
	a.startPushServer(ctx)
	// Before anything else is torn down (cleanups run last-registered first),
	// let the connection handlers finish: they read the owner identity a test
	// may restore afterwards.
	t.Cleanup(func() {
		for end := time.Now().Add(5 * time.Second); a.pushActive.Load() > 0 && time.Now().Before(end); {
			time.Sleep(5 * time.Millisecond)
		}
	})
	waitForSocket(t, sock)
	go a.deliverLoop(ctx)
	return a, sink, sent
}

func deliverNegotiated(t *testing.T, a *adapter, token string, id int64, text string) {
	t.Helper()
	raw, _ := json.Marshal(ipc.DeliverMsg{Op: ipc.OpDeliver, Token: token, Transport: "channel", DeadlineMS: 10000,
		Inbound: c3types.Inbound{Channel: "telegram", MessageID: id, Text: text}})
	a.handleDeliver(raw)
}

func runHook(convID string) string {
	var out strings.Builder
	stdin := `{}`
	if convID != "" {
		stdin = `{"conversationId":"` + convID + `","rootConversationId":"` + convID + `"}`
	}
	runPreInvocationHook(strings.NewReader(stdin), &out)
	return out.String()
}

// A hook that names no conversation, or another one, gets nothing: an unknown
// identity never matches, and a message belongs to the conversation it was
// queued for. Only that conversation's hook receives it.
func TestPopUIGivesMessagesOnlyToTheirConversation(t *testing.T) {
	a, sink, sent := newClaimAdapter(t, "conv-A")
	deliverNegotiated(t, a, "tok-a", 901, "private to conv-A")
	<-sent // the wake

	for _, cid := range []string{"", "conv-B"} {
		if out := runHook(cid); strings.TrimSpace(out) != "{}" {
			t.Fatalf("hook for conversation %q got %q, want {}", cid, out)
		}
	}
	if f := sink.wait(ipc.OpAttemptResult, 100*time.Millisecond); f != nil {
		t.Fatalf("broker told %v before the owning conversation's hook ran", f)
	}
	if out := runHook("conv-A"); !strings.Contains(out, "private to conv-A") {
		t.Fatalf("conv-A hook got %q, want its message", out)
	}
	if f := sink.wait(ipc.OpAttemptResult, 2*time.Second); f == nil || f["outcome"] != "confirmed" {
		t.Fatalf("attempt_result = %v, want confirmed", f)
	}

	// A message queued with no conversation is never handed out.
	item := a.enqueueUIItem("", "no owner")
	resp, claim := a.handlePopUI(context.Background(), pushRegisterReq{Op: "pop_ui", ConversationID: "conv-A"})
	a.settleUIClaim(claim, true)
	if len(resp.Messages) != 0 || item.popped {
		t.Fatalf("message without a conversation popped: %v", resp.Messages)
	}
}

// The broker is told a message was delivered only once a hook has written it
// to agy and said so. A hook that sends pop_ui and dies before answering (its
// deadline, a kill, a cancelled turn) shows nothing, so the message is kept:
// the next hook gets it, and only then is it confirmed.
func TestHookThatDiesAfterPopDoesNotConfirm(t *testing.T) {
	a, sink, sent := newClaimAdapter(t, "conv-A")
	deliverNegotiated(t, a, "tok-lost", 902, "must not be lost")
	<-sent

	c, err := net.Dial("unix", os.Getenv("C3_AGY_PUSH_SOCK"))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = c.Write([]byte(`{"op":"pop_ui","conversation_id":"conv-A"}` + "\n"))
	_ = c.Close() // gone before it reads a byte of the answer

	if f := sink.wait(ipc.OpAttemptResult, 300*time.Millisecond); f != nil {
		t.Fatalf("broker told %v for a message no hook showed", f)
	}
	if out := runHook("conv-A"); !strings.Contains(out, "must not be lost") {
		t.Fatalf("the next hook got %q, want the message the dead hook dropped", out)
	}
	if f := sink.wait(ipc.OpAttemptResult, 2*time.Second); f == nil || f["outcome"] != "confirmed" {
		t.Fatalf("attempt_result = %v, want confirmed after the second hook showed it", f)
	}
	select {
	case text := <-sent:
		t.Fatalf("a direct fallback also sent %q: the message would show twice", text)
	default:
	}
}

// A hook that reads the answer but cannot write it to agy (its stdout is
// gone) does not confirm either, and with no other hook the adapter falls back
// to sending the message directly: it is never dropped.
func TestHookThatCannotWriteStdoutLeavesTheMessageToTheFallback(t *testing.T) {
	prev := uiPopWaitTimeout
	uiPopWaitTimeout = 400 * time.Millisecond
	t.Cleanup(func() { uiPopWaitTimeout = prev })
	a, sink, sent := newClaimAdapter(t, "conv-A")
	deliverNegotiated(t, a, "tok-fb", 903, "fallback body")
	<-sent

	runPreInvocationHook(strings.NewReader(`{"conversationId":"conv-A","rootConversationId":"conv-A"}`), failingWriter{})

	select {
	case text := <-sent:
		if !strings.Contains(text, "fallback body") {
			t.Fatalf("fallback sent %q, want the message", text)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no fallback after the hook failed to show the message")
	}
	if f := sink.wait(ipc.OpAttemptResult, 2*time.Second); f == nil || f["outcome"] != "confirmed" {
		t.Fatalf("attempt_result = %v, want confirmed by the direct send", f)
	}
	if a.preInvHookSeen.Load() {
		t.Fatal("hook route still trusted after it failed to show a message")
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("stdout closed") }

// A claim the hook is still answering is waited for, not raced: the adapter's
// fallback timer firing mid-claim must not send the message a second time when
// the hook then confirms it.
func TestFallbackWaitsForAClaimInFlight(t *testing.T) {
	a := newAdapter()
	item := a.enqueueUIItem("conv-A", "in flight")
	_, claim := a.handlePopUI(context.Background(), pushRegisterReq{Op: "pop_ui", ConversationID: "conv-A"})
	if len(claim.items) != 1 {
		t.Fatalf("claimed %d items, want 1", len(claim.items))
	}
	done := make(chan bool, 1)
	go func() { done <- a.removeUIItemIfUnpopped(item) }()
	select {
	case <-done:
		t.Fatal("removeUIItemIfUnpopped returned while a hook held the message")
	case <-time.After(50 * time.Millisecond):
	}
	a.settleUIClaim(claim, true)
	if shown := <-done; !shown {
		t.Fatal("a message the hook confirmed was reported unshown (the fallback would send it again)")
	}

	// Released instead: the message goes back and is withdrawn for the fallback.
	item2 := a.enqueueUIItem("conv-A", "released")
	_, claim2 := a.handlePopUI(context.Background(), pushRegisterReq{Op: "pop_ui", ConversationID: "conv-A"})
	go func() { done <- a.removeUIItemIfUnpopped(item2) }()
	a.settleUIClaim(claim2, false)
	if shown := <-done; shown {
		t.Fatal("a released message was reported shown")
	}
	a.uiMu.Lock()
	n := len(a.uiQueue)
	a.uiMu.Unlock()
	if n != 0 {
		t.Fatalf("withdrawn message still queued (%d)", n)
	}
}

// An unconfirmed pop puts display-only steps and the register nudge back too.
func TestUnconfirmedPopRestoresDisplayAndNudge(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	a := newAdapter()
	topic := int64(7)
	a.SetRouteState([]ipc.RouteRef{{Channel: "telegram", ChatID: -1, TopicID: &topic, Name: "t"}}, nil)
	a.registerNudgePending.Store(true)
	a.enqueueUIDisplay("conv-A", "shown earlier via agentapi")

	resp, claim := a.handlePopUI(context.Background(), pushRegisterReq{Op: "pop_ui", ConversationID: "conv-A"})
	if len(resp.DisplayMessages) != 1 || len(resp.SystemNotes) != 1 {
		t.Fatalf("first pop = %+v, want the display step and the nudge", resp)
	}
	a.settleUIClaim(claim, false)

	resp, claim = a.handlePopUI(context.Background(), pushRegisterReq{Op: "pop_ui", ConversationID: "conv-A"})
	a.settleUIClaim(claim, true)
	if len(resp.DisplayMessages) != 1 || len(resp.SystemNotes) != 1 {
		t.Fatalf("after an unconfirmed pop = %+v, want both offered again", resp)
	}
	resp, claim = a.handlePopUI(context.Background(), pushRegisterReq{Op: "pop_ui", ConversationID: "conv-A"})
	a.settleUIClaim(claim, true)
	if len(resp.DisplayMessages) != 0 || len(resp.SystemNotes) != 0 {
		t.Fatalf("after a confirmed pop = %+v, want nothing left", resp)
	}
}

// The hook's word that it wrote the step proves only that it wrote it. Where
// the conversation's transcript is readable, agy must also have recorded the
// step: a hook whose output agy never used (here: nothing records it) leaves
// the message with the broker instead of confirming it.
func TestHookRouteNeedsTheTranscriptRecordWhenReadable(t *testing.T) {
	prev := hookReceiptWait
	hookReceiptWait = 300 * time.Millisecond
	t.Cleanup(func() { hookReceiptWait = prev })

	for _, recorded := range []bool{false, true} {
		a, sink, sent := newClaimAdapter(t, "conv-A")
		tpath := filepath.Join(t.TempDir(), "transcript.jsonl")
		if err := os.WriteFile(tpath, []byte(`{"type":"USER_INPUT","content":"older message_id=9050"}`+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		a.transcriptPath = tpath
		deliverNegotiated(t, a, "tok-t", 905, "needs a record")
		<-sent
		if out := runHook("conv-A"); !strings.Contains(out, "needs a record") {
			t.Fatalf("hook got %q", out)
		}
		if recorded {
			rec, _ := json.Marshal(map[string]string{"type": "USER_INPUT", "content": "[C3 Telegram] needs a record\nmessage_id=905"})
			f, err := os.OpenFile(tpath, os.O_APPEND|os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = f.Write(append(rec, '\n'))
			_ = f.Close()
		}
		f := sink.wait(ipc.OpAttemptResult, 3*time.Second)
		want := "failed"
		if recorded {
			want = "confirmed"
		}
		if f == nil || f["outcome"] != want {
			t.Fatalf("recorded=%v: attempt_result = %v, want %s", recorded, f, want)
		}
	}
}

func TestContainsMarkerEndsAtTheMessageID(t *testing.T) {
	for _, tc := range []struct {
		content, marker string
		want            bool
	}{
		{"x message_id=2 y", "message_id=2", true},
		{"x message_id=2", "message_id=2", true},
		{"x message_id=20 y", "message_id=2", false},
		{"message_id=20 then message_id=2\n", "message_id=2", true},
		{"[C3 Telegram] hi there", "[C3 Telegram] hi", true},
	} {
		if got := containsMarker(tc.content, tc.marker); got != tc.want {
			t.Errorf("containsMarker(%q, %q) = %v, want %v", tc.content, tc.marker, got, tc.want)
		}
	}
}

// TestPreInvocationWaitsForLateLearnRecoveryAndEmitsRegisterNudge verifies that
// when PreInvocation is the first hook to learn a reopened conversation id
// (before presenceWatchLoop finishes its 2-poll debounce), handlePopUI waits
// briefly for the newly spawned recovery RPC to settle so registerNudgeText is
// injected on Turn 1 instead of leaving the session pull-only.
func TestPreInvocationWaitsForLateLearnRecoveryAndEmitsRegisterNudge(t *testing.T) {
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	aSide, bSide := net.Pipe()
	t.Cleanup(func() { _ = aSide.Close(); _ = bSide.Close() })
	brokerConn := ipc.NewConn(bSide)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	a := newAdapter()
	a.mcpReady.Store(true)
	a.runCtx = ctx
	a.PublishConn(ipc.NewConn(aSide))
	commitHello(a, a.RawConn(), ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
	a.learnRecoverArmed.Store(true)
	go a.brokerReader(ctx)

	// Fake broker answers OpRecoverSession with a recovered Telegram route after a short delay.
	tid := int64(101)
	go func() {
		raw, err := brokerConn.ReadFrame()
		if err != nil {
			return
		}
		var req ipc.RecoverSessionReq
		if json.Unmarshal(raw, &req) != nil || req.Op != ipc.OpRecoverSession {
			return
		}
		time.Sleep(30 * time.Millisecond)
		_ = brokerConn.WriteJSON(ipc.RecoverSessionResp{
			Op:        ipc.OpRecoverSessionResult,
			Recovered: true,
			Channel:   "telegram",
			ChatID:    -100,
			TopicID:   &tid,
			Name:      "recovered-topic",
			Group:     "main",
		})
	}()

	resp, claim := a.handlePopUI(ctx, pushRegisterReq{
		Op:             "pop_ui",
		ConversationID: "late-conv-1",
	})
	if !resp.OK {
		t.Fatalf("handlePopUI failed: %+v", resp)
	}
	if len(resp.SystemNotes) != 1 || resp.SystemNotes[0] != registerNudgeText {
		t.Fatalf("SystemNotes = %v, want registerNudgeText on Turn 1", resp.SystemNotes)
	}
	if !claim.nudge {
		t.Fatal("expected claim.nudge=true")
	}
	a.settleUIClaim(claim, true)
}

func TestRegisterNudgePending_RespectsPushArmedAndClearsOnRegisterOrRelease(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	// 1. A recovery must not latch registerNudgePending when live push is already armed.
	a := recoverAndLeave(t, "conv-1", func(a *adapter) {
		a.mcpReady.Store(true)
		a.runCtx = ctx
		a.pushFn = func(context.Context, pushEndpoint, string) error { return nil }
		a.pushMu.Lock()
		a.push = pushEndpoint{lsAddress: "127.0.0.1:1", csrfToken: "tok", conversationID: "conv-1"}
		a.pushMu.Unlock()
	})
	tid := int64(101)
	rawRec, _ := json.Marshal(ipc.RecoverSessionResp{
		Op: ipc.OpRecoverSessionResult, Recovered: true,
		Channel: "telegram", ChatID: -100, TopicID: &tid, Name: "alpha", Group: "main",
	})
	a.DispatchRecovered(rawRec)
	if !a.holdsRoute() || a.registerNudgePending.Load() {
		t.Fatal("the recovery latched registerNudgePending even though push was already armed")
	}

	// 2. applyPushRegistration clears a stale registerNudgePending.
	a.registerNudgePending.Store(true)
	resp := a.applyPushRegistration(ctx, pushRegisterReq{
		Op: "register", LSAddress: "127.0.0.1:2", CSRFToken: "tok2", ConversationID: "conv-1",
	})
	if !resp.OK {
		t.Fatalf("applyPushRegistration failed: %+v", resp)
	}
	if a.registerNudgePending.Load() {
		t.Fatal("applyPushRegistration did not clear registerNudgePending")
	}

	// 3. onReleased with empty Routes clears registerNudgePending.
	a.registerNudgePending.Store(true)
	ch := make(chan ipc.ToolResultMsg, 1)
	a.PendingMu.Lock()
	a.Pending["release_result"] = ch
	a.PendingMu.Unlock()
	rawRel, _ := json.Marshal(ipc.ReleaseResp{Op: ipc.OpReleaseResult, OK: true, Routes: nil})
	a.onReleased(rawRel)
	if a.registerNudgePending.Load() {
		t.Fatal("onReleased with empty routes did not clear registerNudgePending")
	}
}
