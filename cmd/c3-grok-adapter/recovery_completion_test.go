package main

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/ipc"
)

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

// newRecoveryAdapter builds an adapter with a broker pipe whose frames the
// returned PipeBroker reads, and a deterministic session identity (env-pinned
// so the test never depends on this machine's active_sessions.json).
func newRecoveryAdapter(t *testing.T) (*adapter, *adaptertest.PipeBroker) {
	t.Helper()
	t.Setenv("GROK_HOME", t.TempDir()) // no active_sessions.json to stumble over
	t.Setenv("C3_GROK_SESSION_ID", "sess-recovery")
	a, peer := newForwardTestAdapter(t, filepath.Join(t.TempDir(), "missing.sock"))
	return a, adaptertest.NewPipeBrokerPeer(peer)
}

func TestToolAttach_IsNotAnsweredBeforeThisSessionsIdentityIsSettled(t *testing.T) {
	a, broker := newRecoveryAdapter(t)
	adaptertest.RunAttachWaitsForIdentity(t, &a.Session, broker, a.trySessionRecover, a.toolAttach, nil)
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
	if op, ok := broker.NextOp(t, 5*time.Second); !ok || op != ipc.OpRecoverSession {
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

	adaptertest.AnswerRecover(t, &a.Session)
	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("the no-id branch never returned after identity settled — the gate is a deadlock")
	}
}

func TestToolAttach_BareIdentityTimeoutRefusesWithoutBrokerWrite(t *testing.T) {
	a, broker := newRecoveryAdapter(t)
	adaptertest.RunBareAttachTimeoutRefuses(t, &a.Session, broker, a.toolAttach)
}
