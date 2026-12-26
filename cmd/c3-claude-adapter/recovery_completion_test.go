package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/sessionhandoff"
)

func recoveryTestEntry() sessionhandoff.Entry {
	return sessionhandoff.Entry{StableSessionID: "stable-recovery", CWD: "/projects/c3"}
}

// writeRecoveryHandoff plants the SessionStart-hook handoff this adapter keys
// its recovery on, so a test can drive the REAL startup path rather than
// hand-setting the flags that path is supposed to set.
func writeRecoveryHandoff(t *testing.T) {
	t.Helper()
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("CLAUDE_CODE_SESSION_ID", "inst-recovery")
	e := recoveryTestEntry()
	e.UnixNano = time.Now().UnixNano()
	if err := sessionhandoff.Write("inst-recovery", e); err != nil {
		t.Fatalf("write handoff: %v", err)
	}
}

// An attach must not be answered while this session is still finding out who it
// is. The recovery may be about to silently re-claim this session's OWN topic;
// an attach that overtakes it is answered by a broker that has not yet learned
// the stable session id, which is how the same instant produced two opposite
// answers — the channel said "attached", the CLI showed a topic picker.
func TestToolAttach_IsNotAnsweredBeforeThisSessionsIdentityIsSettled(t *testing.T) {
	isolateAdapterTest(t)
	writeRecoveryHandoff(t)
	a := newAdapter()
	broker := adaptertest.NewPipeBroker(t, &a.Session)
	adaptertest.RunAttachWaitsForIdentity(t, &a.Session, broker, func(ctx context.Context) { go a.recoverSessionOnResume(ctx) }, a.toolAttach, a.onAttached)
}

// The first tools/call is held so the recover lands FIRST. It must be held until
// the recovery FINISHES, not until it STARTS: `recoverFired` is set on entry to
// fireRecover, so treating it as "already handled" releases the call while the
// identity question is still open.
func TestFirstToolsCall_IsHeldUntilRecoveryFinishesNotUntilItStarts(t *testing.T) {
	isolateAdapterTest(t)
	a := newAdapter()
	broker := adaptertest.NewPipeBroker(t, &a.Session)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	a.RecoverStarted.Store(true)
	go a.fireRecover(ctx, recoveryTestEntry())
	if op, ok := broker.NextOp(t, 5*time.Second); !ok || op != ipc.OpRecoverSession {
		t.Fatalf("recovery never reached the broker (op=%q ok=%v), so this test cannot prove anything", op, ok)
	}

	released := make(chan struct{})
	go func() {
		defer close(released)
		a.recheckRecoverOnFirstActivity(ctx)
	}()
	select {
	case <-released:
		t.Fatal("the first tools/call was released while the recovery it depends on was still in flight: " +
			"`recoverFired` records ENTRY into the recovery, not its completion, so reading it as 'already " +
			"handled' answers the call before this session knows its identity")
	case <-time.After(500 * time.Millisecond):
	}

	adaptertest.AnswerRecover(t, &a.Session)
	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("the first tools/call was never released after identity settled — the gate is a deadlock")
	}
}

// Same rule when the first tools/call is the one that STARTS the recovery (the
// handoff landed between watch polls). It fires the recover so the broker learns
// who this session is before the call it is holding reaches it — which is only
// true if it then waits for that recover to be answered.
func TestFirstToolsCall_HoldsTheCallForTheRecoveryItStartsItself(t *testing.T) {
	isolateAdapterTest(t)
	writeRecoveryHandoff(t)
	a := newAdapter()
	broker := adaptertest.NewPipeBroker(t, &a.Session)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	released := make(chan struct{})
	go func() {
		defer close(released)
		a.recheckRecoverOnFirstActivity(ctx)
	}()
	if op, ok := broker.NextOp(t, 5*time.Second); !ok || op != ipc.OpRecoverSession {
		t.Fatalf("the first tools/call did not fire the recovery from the handoff (op=%q ok=%v)", op, ok)
	}
	select {
	case <-released:
		t.Fatal("the first tools/call fired the recovery and then released itself without waiting for the " +
			"answer: the call it was holding can still overtake the recover, and an `attach` answered there is " +
			"answered before this session knows its identity")
	case <-time.After(500 * time.Millisecond):
	}

	adaptertest.AnswerRecover(t, &a.Session)
	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("the first tools/call was never released after identity settled — the gate is a deadlock")
	}
}

// THE STUCK STATE. fireRecover can take the once-per-connection guard and then
// send nothing at all (no broker connection, or a failed write). If the guard
// stays set, the broker never learns this session's stable id and no later
// attempt can ever tell it — every attach from that point on is recorded against
// nothing and answered with no identity. That is a permanently wedged session,
// not a race.
func TestFireRecover_ASendThatNeverHappenedMustNotWedgeTheSession(t *testing.T) {
	isolateAdapterTest(t)
	a := newAdapter() // deliberately NO broker connection
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	a.RecoverStarted.Store(true)
	a.fireRecover(ctx, recoveryTestEntry()) // returns at once: CurrentConn() == nil

	if a.recoverFired.Load() {
		t.Fatal("the recovery sent NOTHING (no broker connection) yet left the once-per-connection flag set: " +
			"every later attempt short-circuits on a recovery that never happened, the broker never learns this " +
			"session's stable id, and every subsequent attach is answered with no identity")
	}

	// Prove the consequence, not just the flag: a later attempt must actually
	// reach the broker once a connection exists.
	broker := adaptertest.NewPipeBroker(t, &a.Session)
	go a.fireRecover(ctx, recoveryTestEntry())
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
	isolateAdapterTest(t)
	a := newAdapter() // no broker connection: fireRecover fails without sending
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	a.RecoverStarted.Store(true)
	a.fireRecover(ctx, recoveryTestEntry())

	settled := make(chan struct{})
	go func() {
		defer close(settled)
		a.awaitIdentitySettled(ctx)
	}()
	select {
	case <-settled:
	case <-time.After(2 * time.Second):
		t.Fatalf("a recovery that failed without sending never settled the identity question: every attach now "+
			"blocks for the full %v settle budget before proceeding anyway", recoverSettleBudget)
	}
}

// A session that never started a recovery has nothing to wait for. Waiting
// anyway would stall the attach of every fresh (non-resumed) session for the
// full settle budget on a question nobody is going to answer.
func TestAwaitIdentitySettled_DoesNotWaitWhenNoRecoveryWasEverStarted(t *testing.T) {
	isolateAdapterTest(t)
	a := newAdapter()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		a.awaitIdentitySettled(ctx)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("a session that never started a recovery still waited on the identity gate: every attach in a "+
			"fresh session would stall for up to %v on an answer that is never coming", recoverSettleBudget)
	}
}

// While a recovery hangs, an attach is refused, on a first connection too: the
// broker would answer it as a session it doesn't know. The recovery gives up by
// itself, so the refusal is never for good.
func TestToolAttach_IsRefusedWhileARecoveryHangsAndGoesOnceItGaveUp(t *testing.T) {
	isolateAdapterTest(t)
	prev := recoverSettleBudget
	recoverSettleBudget = 50 * time.Millisecond
	t.Cleanup(func() { recoverSettleBudget = prev })

	a := newAdapter()
	a.RecoverTimeout = 2 * time.Second
	broker := adaptertest.NewPipeBroker(t, &a.Session)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a.RecoverStarted.Store(true)
	go a.fireRecover(ctx, recoveryTestEntry())
	if op, ok := broker.NextOp(t, 5*time.Second); !ok || op != ipc.OpRecoverSession {
		t.Fatalf("recovery never reached the broker (op=%q ok=%v)", op, ok)
	}

	attach := adaptertest.ToolRequest(t, "attach", map[string]any{})
	if result, err := a.toolAttach(ctx, attach); err != nil || !result.IsError ||
		!strings.Contains(adaptertest.ResultText(t, result), adaptercore.ErrIdentityUnsettled.Error()) {
		t.Fatalf("attach during a hanging recovery = %+v, %v; want a word to try again", result, err)
	}
	if op, ok := broker.NextOp(t, 50*time.Millisecond); ok {
		t.Fatalf("a refused attach wrote %q to the broker", op)
	}

	select {
	case <-a.identityGate():
	case <-time.After(10 * time.Second):
		t.Fatal("a recovery without an answer never settled: no attach can ever go")
	}
	go a.toolAttach(ctx, attach)
	if op, ok := broker.NextOp(t, 5*time.Second); !ok || op != ipc.OpAttach {
		t.Fatalf("attach after the recovery gave up wrote %q (ok=%v), want %q", op, ok, ipc.OpAttach)
	}
}
