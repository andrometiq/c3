package main

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/ipc"
)

// These tests pin ONE rule, the one the recover path kept getting wrong:
// identity must be SETTLED before anything that depends on it is answered. An
// attach is answered FROM this session's identity, so it must not be answered
// while the recovery that establishes that identity is still in flight.

const recoveryTestSID = "conv-recovery"

// newRecoveryAdapter builds an adapter wired to a broker pipe whose frames the
// returned PipeBroker reads, with a deterministic conversation id.
func newRecoveryAdapter(t *testing.T) (*adapter, *adaptertest.PipeBroker) {
	t.Helper()
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", recoveryTestSID)
	t.Setenv("C3_AGY_CWD", t.TempDir())
	a := newAdapter()
	return a, adaptertest.NewPipeBroker(t, &a.Session)
}

// recoverAndLeave asks for a recovery and gives up on it before the answer.
func recoverAndLeave(t *testing.T, stableID string, prepare func(*adapter)) *adapter {
	t.Helper()
	a, broker := newRecoveryAdapter(t)
	prepare(a)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { a.fireRecover(ctx, stableID, "/work"); close(done) }()
	if op, ok := broker.NextOp(t, 5*time.Second); !ok || op != ipc.OpRecoverSession {
		t.Fatalf("no recovery was asked for (op=%q ok=%v)", op, ok)
	}
	cancel()
	<-done
	return a
}

func TestToolAttach_IsNotAnsweredBeforeThisSessionsIdentityIsSettled(t *testing.T) {
	a, broker := newRecoveryAdapter(t)
	adaptertest.RunAttachWaitsForIdentity(t, &a.Session, broker, a.trySessionRecover, a.toolAttach, nil)
}

// THE STUCK STATE. fireRecover can take the once-per-connection guard and then
// send nothing at all (no broker connection, or a failed write). If the guard
// stays set, the broker never learns this session's stable id and no later
// attempt can ever tell it — every attach from that point on is recorded against
// nothing and answered with no identity. That is a permanently wedged session,
// not a race.
func TestFireRecover_ASendThatNeverHappenedMustNotWedgeTheSession(t *testing.T) {
	a, broker := newRecoveryAdapter(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	a.ConnMu.Lock()
	live := a.Conn
	a.Conn = nil // the broker connection is down at the moment of the attempt
	a.ConnMu.Unlock()

	a.RecoverStarted.Store(true)
	a.fireRecover(ctx, recoveryTestSID, t.TempDir()) // returns at once: nothing sent

	if a.CurrentEpoch().Asked.Load() {
		t.Fatal("the recovery sent NOTHING (no broker connection) yet left the once-per-connection flag set: " +
			"every later attempt short-circuits on a recovery that never happened, the broker never learns this " +
			"session's stable id, and every subsequent attach is answered with no identity")
	}

	// Prove the consequence, not just the flag: a later attempt must actually
	// reach the broker once the connection is back.
	a.ConnMu.Lock()
	a.Conn = live
	a.ConnMu.Unlock()
	go a.fireRecover(ctx, recoveryTestSID, t.TempDir())
	if op, ok := broker.NextOp(t, 5*time.Second); !ok || op != ipc.OpRecoverSession {
		t.Fatalf("the retry never reached the broker (op=%q ok=%v): this session can never be registered, so "+
			"every attach from here on is answered with no identity", op, ok)
	}
	adaptertest.AnswerRecover(t, &a.Session)
}

// A recovery that fails must still ANSWER the identity question. "This session
// could not be identified" is a settled answer; leaving the question open makes
// every identity-dependent call wait out the whole settle budget, and a hung
// attach is a worse failure than an unidentified one.
func TestFireRecover_SettlesIdentityEvenWhenItCannotSend(t *testing.T) {
	a, _ := newRecoveryAdapter(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	a.ConnMu.Lock()
	a.Conn = nil
	a.ConnMu.Unlock()

	a.RecoverStarted.Store(true)
	a.fireRecover(ctx, recoveryTestSID, t.TempDir())

	settled := make(chan struct{})
	go func() {
		defer close(settled)
		_, _ = a.AwaitIdentity(ctx, false)
	}()
	select {
	case <-settled:
	case <-time.After(2 * time.Second):
		t.Fatalf("a recovery that failed without sending never settled the identity question: every attach now "+
			"blocks for the full %v settle budget before proceeding anyway", 10*time.Second)
	}
}

func TestToolAttach_BareIdentityTimeoutRefusesWithoutBrokerWrite(t *testing.T) {
	a, broker := newRecoveryAdapter(t)
	adaptertest.RunBareAttachTimeoutRefuses(t, &a.Session, broker, a.toolAttach)
}

func TestReconnectRecoveryRearmsIdentitySettlement(t *testing.T) {
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "session-reconnect")
	a := newAdapter()
	old := a.CurrentEpoch().Gate
	a.CurrentEpoch().Settle()
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	a.ConnMu.Lock()
	a.Conn = ipc.NewConn(c1)
	a.ConnMu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	requestSeen := make(chan struct{})
	go func() {
		_, _ = ipc.NewConn(c2).ReadFrame()
		close(requestSeen)
	}()
	a.refireRecoverOnReconnect(ctx, a.CurrentEpoch(), "", "")
	current := a.CurrentEpoch().Gate
	if old == current {
		t.Fatal("reconnect recovery reused the permanently closed identity gate")
	}
	select {
	case <-current:
		t.Fatal("reconnect identity epoch was already settled before re-registration")
	default:
	}
	select {
	case <-requestSeen:
	case <-time.After(time.Second):
		t.Fatal("reconnect recovery did not send registration")
	}
	cancel()
	select {
	case <-current:
	case <-time.After(time.Second):
		t.Fatal("current reconnect identity epoch did not settle")
	}
}

func TestOldRecoverySettlementCannotCloseReconnectGate(t *testing.T) {
	a := newAdapter()

	oldClient, oldPeer := net.Pipe()
	defer oldClient.Close()
	defer oldPeer.Close()
	a.PublishConn(ipc.NewConn(oldClient))
	a.OpenConn(a.RawConn())
	old := a.CurrentEpoch()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	requestSeen := make(chan error, 1)
	go func() {
		_, err := ipc.NewConn(oldPeer).ReadFrame()
		requestSeen <- err
	}()
	go a.fireRecover(ctx, recoveryTestSID, t.TempDir())
	select {
	case err := <-requestSeen:
		if err != nil {
			t.Fatalf("old recovery did not reach its broker connection: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("old recovery never reached its broker connection")
	}

	newClient, newPeer := net.Pipe()
	defer newClient.Close()
	defer newPeer.Close()
	a.PublishConn(ipc.NewConn(newClient))
	current := a.CurrentEpoch()

	// Model the old RecoverSession goroutine returning after the reconnect. Its
	// deferred settlement must answer only old, leaving current unresolved.
	cancel()
	select {
	case <-old.Gate:
	case <-time.After(time.Second):
		t.Fatal("old recovery did not settle its own identity gate after cancellation")
	}
	select {
	case <-current.Gate:
		t.Fatal("old recovery settled the new connection's identity gate")
	default:
	}
}

func TestReconnectRecoveryCannotClaimBeforeHelloAck(t *testing.T) {
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", recoveryTestSID)
	a := newAdapter()

	adapterSide, brokerSide := net.Pipe()
	defer adapterSide.Close()
	defer brokerSide.Close()
	a.PublishConn(ipc.NewConn(adapterSide))
	epoch := a.CurrentEpoch()

	broker := adaptertest.NewPipeBrokerPeer(ipc.NewConn(brokerSide))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a.RecoverStarted.Store(true)
	a.fireRecover(ctx, recoveryTestSID, t.TempDir())

	if op, ok := broker.NextOp(t, 100*time.Millisecond); ok {
		t.Fatalf("reconnect recovery wrote %q before HelloAck", op)
	}
	if epoch.Asked.Load() {
		t.Fatal("pre-Hello recovery claimed the reconnect epoch")
	}
	select {
	case <-epoch.Gate:
		t.Fatal("pre-Hello recovery settled the reconnect identity gate")
	default:
	}

	a.OpenConn(a.RawConn()) // models a validated HelloAck
	go a.fireRecover(ctx, recoveryTestSID, t.TempDir())
	if op, ok := broker.NextOp(t, time.Second); !ok || op != ipc.OpRecoverSession {
		t.Fatalf("post-Hello recovery did not register (op=%q ok=%v)", op, ok)
	}
	adaptertest.AnswerRecover(t, &a.Session)
	select {
	case <-epoch.Gate:
	case <-time.After(time.Second):
		t.Fatal("post-Hello recovery response did not settle the reconnect identity gate")
	}
}

func TestToolForwardCannotWriteBeforeHelloAck(t *testing.T) {
	a := newAdapter()
	adapterSide, brokerSide := net.Pipe()
	defer adapterSide.Close()
	defer brokerSide.Close()
	conn := ipc.NewConn(adapterSide)
	peer := ipc.NewConn(brokerSide)
	a.PublishConn(conn)

	helloDone := make(chan error, 1)
	go func() { helloDone <- a.hello() }()
	raw, err := peer.ReadFrame()
	if err != nil {
		t.Fatalf("read hello: %v", err)
	}
	if op, err := ipc.PeekOp(raw); err != nil || op != ipc.OpHello {
		t.Fatalf("first frame = %q (err=%v), want Hello", op, err)
	}

	broker := adaptertest.NewPipeBrokerPeer(peer)
	req := adaptertest.ToolRequest(t, "reply", map[string]any{"text": "hello"})
	preCtx, preCancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer preCancel()
	result, err := a.ForwardTool("reply")(preCtx, req)
	if err != nil {
		t.Fatal(err)
	}
	if !result.IsError {
		t.Fatalf("pre-Hello tool call returned success: %+v", result)
	}
	if op, ok := broker.NextOp(t, 100*time.Millisecond); ok {
		t.Fatalf("ordinary tool wrote %q before HelloAck", op)
	}

	if err := peer.WriteJSON(ipc.HelloAckMsg{
		Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion,
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-helloDone:
		if err != nil {
			t.Fatalf("hello failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("hello did not return after HelloAck")
	}

	ctx, cancel := context.WithCancel(context.Background())
	callDone := make(chan struct{})
	go func() {
		defer close(callDone)
		_, _ = a.ForwardTool("reply")(ctx, req)
	}()
	if op, ok := broker.NextOp(t, time.Second); !ok || op != ipc.OpToolCall {
		t.Fatalf("ordinary tool did not write after HelloAck (op=%q ok=%v)", op, ok)
	}
	cancel()
	select {
	case <-callDone:
	case <-time.After(time.Second):
		t.Fatal("ordinary tool did not return after cancellation")
	}
}

// download_attachment is recorded by the broker against the conversation it
// knows, so, like attach, it waits for this session's identity to settle and
// is not sent while a recovery is still in flight.
func TestDownloadAttachment_WaitsForIdentityToSettle(t *testing.T) {
	a, broker := newRecoveryAdapter(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a.trySessionRecover(ctx)
	if op, ok := broker.NextOp(t, 5*time.Second); !ok || op != ipc.OpRecoverSession {
		t.Fatalf("recovery never reached the broker (op=%q ok=%v)", op, ok)
	}

	req := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: "download_attachment", Arguments: []byte(`{"file_id":"f1"}`)}}
	download := adaptertest.Tool(t, a.buildMCPServer(), "download_attachment")
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = download(ctx, req)
	}()
	if op, ok := broker.NextOp(t, 500*time.Millisecond); ok {
		t.Fatalf("a %q frame reached the broker while the recovery was still in flight", op)
	}

	adaptertest.AnswerRecover(t, &a.Session)
	raw := <-broker.Frames
	var call ipc.ToolCallReq
	if err := json.Unmarshal(raw, &call); err != nil || call.Op != ipc.OpToolCall || call.Name != "download_attachment" {
		t.Fatalf("frame after settling = %s (%v), want the download_attachment tool_call", raw, err)
	}
	a.PendingMu.Lock()
	if ch := a.Pending[call.ID]; ch != nil {
		ch <- ipc.ToolResultMsg{Result: map[string]any{"path": "/x"}}
	}
	a.PendingMu.Unlock()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("download_attachment never returned")
	}
}
