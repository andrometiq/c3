package main

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/ipc"
)

// These tests pin ONE rule, the one the recover path kept getting wrong:
// identity must be SETTLED before anything that depends on it is answered. An
// attach is answered FROM this session's identity, so it must not be answered
// while the recovery that establishes that identity is still in flight.

// recoveryBroker drains every frame the adapter writes, so a test can assert
// both that a frame ARRIVES and — the half that matters here — that one does NOT.
type recoveryBroker struct {
	frames chan []byte
}

// observedDoneContext exposes each waitIdentityGate select without relying on
// scheduler timing. Done is called as the select arms, so tests can place a
// reconnect exactly while a waiter is blocked on a particular identity epoch.
type observedDoneContext struct {
	context.Context
	doneCalls chan struct{}
}

func (c *observedDoneContext) Done() <-chan struct{} {
	select {
	case c.doneCalls <- struct{}{}:
	default:
	}
	return c.Context.Done()
}

// newRecoveryBroker starts reading the broker side of an adapter's IPC pipe.
func newRecoveryBroker(peer *ipc.Conn) *recoveryBroker {
	b := &recoveryBroker{frames: make(chan []byte, 8)}
	go func() {
		for {
			raw, err := peer.ReadFrame()
			if err != nil {
				return
			}
			b.frames <- raw
		}
	}()
	return b
}

// nextOp returns the op of the next frame, or ("", false) if none arrives in d.
func (b *recoveryBroker) nextOp(t *testing.T, d time.Duration) (ipc.Op, bool) {
	t.Helper()
	select {
	case raw := <-b.frames:
		op, err := ipc.PeekOp(raw)
		if err != nil {
			t.Fatalf("unparseable frame %s: %v", raw, err)
		}
		return op, true
	case <-time.After(d):
		return "", false
	}
}

// newRecoveryAdapter builds an adapter with a broker pipe whose frames the
// returned recoveryBroker reads, and a deterministic session identity (env-pinned
// so the test never depends on this machine's active_sessions.json).
func newRecoveryAdapter(t *testing.T) (*adapter, *recoveryBroker) {
	t.Helper()
	t.Setenv("GROK_HOME", t.TempDir()) // no active_sessions.json to stumble over
	t.Setenv("C3_GROK_SESSION_ID", "sess-recovery")
	a, peer := newForwardTestAdapter(t, filepath.Join(t.TempDir(), "missing.sock"))
	return a, newRecoveryBroker(peer)
}

// answerRecover feeds the broker's RecoverSessionResp back the way brokerReader
// would, unblocking the in-flight fireRecover.
func answerRecover(t *testing.T, a *adapter) {
	t.Helper()
	raw, err := json.Marshal(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Recovered: false})
	if err != nil {
		t.Fatalf("marshal recover resp: %v", err)
	}
	a.DispatchRecovered(raw)
}

// newRecoveryAttachReq builds the attach tool call.
func newRecoveryAttachReq(t *testing.T, args map[string]any) *mcp.CallToolRequest {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal args: %v", err)
	}
	return &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: "attach", Arguments: raw}}
}

// driveAttached answers the adapter's pending attach so toolAttach unwinds.
func driveAttached(t *testing.T, a *adapter) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		a.PendingMu.Lock()
		ch, ok := a.Pending["attached"]
		if ok {
			delete(a.Pending, "attached")
			a.PendingMu.Unlock()
			ch <- ipc.ToolResultMsg{Result: map[string]any{
				"_attached": ipc.AttachedMsg{Op: ipc.OpAttached, OK: false, Err: "test"},
			}}
			return
		}
		a.PendingMu.Unlock()
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("pending['attached'] never registered")
}

// An attach must not be answered while this session is still finding out who it
// is. The recovery may be about to silently re-claim this session's OWN topic;
// an attach that overtakes it is answered by a broker that has not yet learned
// the stable session id.
func TestToolAttach_IsNotAnsweredBeforeThisSessionsIdentityIsSettled(t *testing.T) {
	a, broker := newRecoveryAdapter(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Drive the REAL startup path: trySessionRecover resolves this session's id
	// and fires. The recovery reaches the broker but is NOT answered, so this
	// session still does not know who it is.
	a.trySessionRecover(ctx)
	if op, ok := broker.nextOp(t, 5*time.Second); !ok || op != ipc.OpRecoverSession {
		t.Fatalf("recovery never reached the broker (op=%q ok=%v), so this test cannot prove anything", op, ok)
	}

	// Build the request on the test goroutine — the helper can call t.Fatalf.
	attachReq := newRecoveryAttachReq(t, map[string]any{"name": "some-topic"})
	attachDone := make(chan struct{})
	go func() {
		defer close(attachDone)
		_, _ = a.toolAttach(ctx, attachReq)
	}()

	if op, ok := broker.nextOp(t, 500*time.Millisecond); ok {
		t.Fatalf("a %q frame reached the broker while the session recovery was still in flight: the attach was "+
			"answered before this session knew its identity, so the broker answers it from no stable session id "+
			"(the picker) while the recovery re-claims this session's own topic behind it", op)
	}

	answerRecover(t, a) // identity settled — the attach may go out now
	op, ok := broker.nextOp(t, 5*time.Second)
	if !ok {
		t.Fatal("the attach never went out after identity settled — the identity gate is a deadlock, not an ordering")
	}
	if op != ipc.OpAttach {
		t.Fatalf("frame op = %q, want %q", op, ipc.OpAttach)
	}
	driveAttached(t, a)
	select {
	case <-attachDone:
	case <-time.After(5 * time.Second):
		t.Fatal("toolAttach never returned after its response arrived")
	}
}

// Same rule on the branch where there is no session id left to register: an
// unresolvable id is not a licence to overtake a recovery that is already in
// flight with the id it DID resolve.
func TestEnsureStableSessionRegistered_WaitsEvenWhenItHasNoIdToRegister(t *testing.T) {
	a, broker := newRecoveryAdapter(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Drive the REAL startup path: trySessionRecover resolves the id and fires.
	a.trySessionRecover(ctx)
	if op, ok := broker.nextOp(t, 5*time.Second); !ok || op != ipc.OpRecoverSession {
		t.Fatalf("recovery never reached the broker (op=%q ok=%v), so this test cannot prove anything", op, ok)
	}

	// Now make the id unresolvable: no env pin, no active_sessions.json, no
	// leader-bound id.
	t.Setenv("C3_GROK_SESSION_ID", "")
	t.Setenv("GROK_SESSION_ID", "")
	a.leader.mu.Lock()
	a.leader.sessionID = ""
	a.leader.mu.Unlock()
	if sid := a.stableSessionID(); sid != "" {
		t.Fatalf("stableSessionID() = %q, want empty — this test needs the no-id branch", sid)
	}

	released := make(chan struct{})
	go func() {
		defer close(released)
		_, _ = a.ensureStableSessionRegistered(ctx, false)
	}()
	select {
	case <-released:
		t.Fatal("the no-id branch returned into the attach write while a recovery was still in flight: the " +
			"attach is answered before this session knows its identity")
	case <-time.After(500 * time.Millisecond):
	}

	answerRecover(t, a)
	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("the no-id branch never returned after identity settled — the gate is a deadlock")
	}
}

func unresolvedIdentityAdapter(t *testing.T) (*adapter, *recoveryBroker) {
	t.Helper()
	a, broker := newRecoveryAdapter(t)
	a.RecoverStarted.Store(true)
	a.CurrentEpoch().Asked.Store(true)
	return a, broker
}

func TestToolAttach_BareIdentityTimeoutRefusesWithoutBrokerWrite(t *testing.T) {
	a, broker := unresolvedIdentityAdapter(t)
	a.RecoverTimeout = 16 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()

	result, err := a.toolAttach(ctx, newRecoveryAttachReq(t, map[string]any{}))
	if err != nil {
		t.Fatal(err)
	}
	if op, ok := broker.nextOp(t, 100*time.Millisecond); ok {
		t.Fatalf("a bare unsettled attach wrote a %q broker frame", op)
	}
	if !result.IsError || len(result.Content) == 0 {
		t.Fatalf("bare unsettled attach did not return a retryable error: %+v", result)
	}
	text, ok := result.Content[0].(*mcp.TextContent)
	if !ok || !strings.Contains(text.Text, "identity still resolving; retry attach") {
		t.Fatalf("bare unsettled attach error did not name the remedy: %+v", result.Content)
	}
}
