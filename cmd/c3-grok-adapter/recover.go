package main

import (
	"context"
	"log"
	"os"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/ipc"
)

// trySessionRecover fires OpRecoverSession once after hello so a resumed Grok
// session silently re-claims its last topic (Claude parity, Grok-flavored:
// stable id is the Grok session UUID from env / active_sessions.json).
func (a *adapter) trySessionRecover(ctx context.Context) {
	sid := a.stableSessionID()
	if sid == "" {
		log.Printf("recover-session: no Grok session id yet — skip auto-attach (will register id on first attach)")
		return
	}
	// Mark the identity question OPEN before firing, so an attach arriving in the
	// same instant waits for the answer instead of racing it.
	a.RecoverStarted.Store(true)
	go a.fireRecover(ctx, sid, a.cwd())
}

// stableSessionID returns the Grok session UUID this adapter is bound to — the
// leader-bound id when set, else the env / active_sessions.json resolution.
// leader.sessionID is written under leader.mu everywhere (connectLocked,
// fireRecover, bindSessionIDForAttach), so the read takes the same mutex: an
// unlocked read of a Go string racing those writers is a torn-read data race
// (pointer/length pair). leader.mu guards field state only (I/O runs under
// leader.ioMu), so this never waits behind an in-flight Inject's socket I/O;
// every caller runs on its own goroutine (trySessionRecover, the MCP attach
// handler, refireRecoverOnReconnect's goroutine) — never on brokerReader.
func (a *adapter) stableSessionID() string {
	if a.leader != nil {
		a.leader.mu.Lock()
		sid := a.leader.sessionID
		a.leader.mu.Unlock()
		if sid != "" {
			return sid
		}
	}
	return resolveGrokSessionID()
}

// cwd returns the working directory to report on recover ops — the
// leader-bound cwd when set (read under leader.mu, same contract as
// stableSessionID), else env / process cwd.
func (a *adapter) cwd() string {
	if a.leader != nil {
		a.leader.mu.Lock()
		cwd := a.leader.cwd
		a.leader.mu.Unlock()
		if cwd != "" {
			return cwd
		}
	}
	if v := os.Getenv("C3_GROK_CWD"); v != "" {
		return v
	}
	cwd, _ := os.Getwd()
	return cwd
}

func (a *adapter) fireRecover(ctx context.Context, stableID, cwd string) {
	epoch := a.CurrentEpoch()
	if stableID == "" || !epoch.Ready.Load() || epoch.Asked.Load() {
		return
	}
	// Ensure inject targets this session.
	if a.leader != nil {
		a.leader.mu.Lock()
		a.leader.sessionID = stableID
		if cwd != "" {
			a.leader.cwd = cwd
		}
		a.leader.mu.Unlock()
	}
	if resp, ok := a.Recover(ctx, epoch, stableID, cwd); ok {
		a.transport.Show("recovery", "info", adaptercore.RenderRecoverNotice(resp, "C3: auto-attached to %q (resumed session).",
			"Live Telegram inject is active."))
	}
}

// refireRecoverOnReconnect re-registers this session's stable id on a FRESH
// broker connection (§3d2). A broker RESTART (self-update / rebuild) yields a
// fresh stub with no stable id and no reconnect-transfer, so without this the new
// broker never learns the sid: post-restart attach changes are never recorded, and
// a later Grok resume either silently re-attaches to the STALE pre-restart topic or
// finds nothing to recover. In a goroutine, because fireRecover blocks on the
// answer that the reader (whose recovery loop calls this) must be free to read.
//
// Ordering is safe: the hello has put the replayed attach on the wire before this
// fires, and the broker's same-conn serial dispatch processes that attach FIRST —
// so the recover takes the record-only branch when the replay restored the route
// (and the gated own-route recover when the replay's proposal was discarded).
func (a *adapter) refireRecoverOnReconnect(ctx context.Context) {
	sid := a.stableSessionID()
	if sid == "" {
		a.CurrentEpoch().Settle()
		return
	}
	a.RecoverStarted.Store(true)
	go a.fireRecover(ctx, sid, a.cwd())
}

// ensureStableSessionRegistered tells the broker this stub's stable session id
// (so attach records session attachment for resume) without claiming a route,
// and — because toolAttach calls it synchronously before it writes the attach —
// it is where the "identity before anything that depends on it" rule is enforced
// for Grok: every path out of here has either ANSWERED the identity question or
// waited for the answer.
func (a *adapter) ensureStableSessionRegistered(ctx context.Context, bare bool) (*ipc.Conn, error) {
	sid := a.stableSessionID()
	if sid == "" {
		// No id to register — but a recovery started earlier may still be in
		// flight, and the attach must not overtake it.
		return a.AwaitIdentity(ctx, bare)
	}
	// fireRecover is once per BROKER CONNECTION, so calling it unconditionally is
	// safe and duplicate-free.
	a.RecoverStarted.Store(true)
	a.fireRecover(ctx, sid, a.cwd())
	// A no-op return is not an answer, though: an earlier recovery may still be in
	// flight, and an attach ahead of it is answered from no identity.
	return a.AwaitIdentity(ctx, bare)
}

// bindSessionIDForAttach freezes inject + recover identity from cwd/env at
// attach time (multi-session: prefer the active_sessions entry matching cwd).
func (a *adapter) bindSessionIDForAttach(cwd string) {
	sid := resolveGrokSessionIDForCWD(cwd)
	if sid == "" {
		sid = resolveGrokSessionID()
	}
	if sid == "" {
		return
	}
	if a.leader != nil {
		a.leader.mu.Lock()
		a.leader.sessionID = sid
		a.leader.cwd = cwd
		a.leader.mu.Unlock()
	}
}
