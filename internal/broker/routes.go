package broker

import (
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
)

// Routes is the in-memory ROUTES map. Single-claim-per-route invariant
// (spec §4.2.1).
type Routes struct {
	// steady keeps every holder in place while withConfirmedHolder's work runs. It is
	// apart from mu so that the work can ask for a holder: a second read lock on mu
	// would wait for ever behind a claim that waits for the first. Taken before mu.
	steady    sync.RWMutex
	mu        sync.RWMutex
	m         map[RouteKey]*Stub
	claimedAt map[RouteKey]time.Time
	onChange  func(routePresenceChange)
}

type routePresenceChange struct {
	key   RouteKey
	stub  *Stub
	since time.Time
	dead  *Stub // the dead holder a claim displaced
}

// NewRoutes returns an empty routes table.
func NewRoutes() *Routes {
	return &Routes{
		m:         map[RouteKey]*Stub{},
		claimedAt: map[RouteKey]time.Time{},
	}
}

// SetPresenceChangeHandler installs the broker's non-blocking ownership-change
// sink. It is called only after the route map has been updated and while the
// route mutex still serializes changes, preserving claim/release order.
func (r *Routes) SetPresenceChangeHandler(handler func(routePresenceChange)) {
	r.mu.Lock()
	r.onChange = handler
	r.mu.Unlock()
}

// presenceChanged queues a route change while r.mu is held. The handler must
// not call channel code or re-enter Routes; Broker installs an in-memory queue
// operation here and invokes the optional channel notifier on another goroutine.
func (r *Routes) presenceChanged(key RouteKey, stub *Stub, since time.Time) {
	if r.onChange != nil {
		r.onChange(routePresenceChange{key: key, stub: stub, since: since})
	}
}

// Claim attempts to insert (key → stub). Returns (current_holder, false) if
// the route is held by a different LIVING stub; (stub, true) on success,
// no-op re-claim by the same stub, or successful displacement of a dead
// holder.
//
// Liveness rule (the "broker is the authority" principle, 2026-05-09):
// A claim is sacrosanct as long as the holding adapter's process is alive.
// A momentary conn drop does NOT free the claim — we wait for the holder
// to reconnect. Only if the holder's PID is confirmed dead do we release
// and grant.
//
// This prevents:
//   - codex's auto-attach from stealing claude's claim during a conn blip
//   - parallel claude/codex sessions racing for the same cwd-mapped topic
//   - the "attach succeeded but actually didn't" lying-success bug
func (r *Routes) Claim(key RouteKey, stub *Stub) (*Stub, bool) {
	r.steady.Lock()
	defer r.steady.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.m[key]; ok {
		if existing.ConnID == stub.ConnID {
			log.Printf("routes Claim IDEMPOTENT key=%s by cli=%s pid=%d conn=%d",
				routeKeyStr(key), stub.CLI, stub.PID, stub.ConnID)
			return existing, true
		}
		// Same logical session reconnecting, or the exact broker-authorized
		// self-exec target build for the same process?
		// Transfer.
		if isSameSession(existing, stub) {
			if existing.CWD != stub.CWD {
				log.Printf("routes Claim TRANSFER key=%s from conn=%d to conn=%d (upgrade cli=%s pid=%d old-cwd=%q new-cwd=%q old-build=%q new-build=%q)",
					routeKeyStr(key), existing.ConnID, stub.ConnID, stub.CLI, stub.PID, existing.CWD, stub.CWD, existing.Build, stub.Build)
			} else {
				log.Printf("routes Claim TRANSFER key=%s from conn=%d to conn=%d (same cli=%s pid=%d cwd=%q)",
					routeKeyStr(key), existing.ConnID, stub.ConnID, stub.CLI, stub.PID, stub.CWD)
			}
			since := time.Now().UTC()
			r.m[key] = stub
			r.claimedAt[key] = since
			r.presenceChanged(key, stub, since)
			return stub, true
		}
		// Different session. Is the existing holder still alive?
		if existing.IsAlive() {
			log.Printf("routes Claim COLLISION key=%s wanted-by cli=%s pid=%d conn=%d, held-by ALIVE cli=%s pid=%d conn=%d",
				routeKeyStr(key), stub.CLI, stub.PID, stub.ConnID,
				existing.CLI, existing.PID, existing.ConnID)
			return existing, false
		}
		// Stale claim — holder process is dead. Release and grant.
		log.Printf("routes Claim DISPLACE key=%s held by DEAD cli=%s pid=%d conn=%d, granting to cli=%s pid=%d conn=%d",
			routeKeyStr(key), existing.CLI, existing.PID, existing.ConnID,
			stub.CLI, stub.PID, stub.ConnID)
		existing.invalidateClaim(key)
		delete(r.m, key)
		delete(r.claimedAt, key)
		if r.onChange != nil {
			r.onChange(routePresenceChange{key: key, dead: existing})
		}
	}
	since := time.Now().UTC()
	r.m[key] = stub
	r.claimedAt[key] = since
	log.Printf("routes Claim OK key=%s by cli=%s pid=%d conn=%d cwd=%q",
		routeKeyStr(key), stub.CLI, stub.PID, stub.ConnID, stub.CWD)
	r.presenceChanged(key, stub, since)
	return stub, true
}

// completeIdentity reports whether a hello named a session at all.
//
// The broker accepts any hello it can parse — an incomplete identity is not a
// protocol error and the connection works normally. What it does NOT get is to
// be MATCHED: sessionIdentity.matches refuses it, so it never adopts, transfers,
// or is transferred to. That is the project rule stated positively — identity is
// what buys persistence, and a session that declines to name itself declines the
// persistence, rather than being punished at the door.
//
// CLI and PID are load-bearing; CWD deliberately is not. `os.Getwd()` fails when
// a session's launch directory has been deleted (cmd/c3-claude-adapter/main.go
// does `cwd, _ := os.Getwd()`), so requiring a non-empty CWD would strip a
// BUNDLED adapter of its reconnect transfer in a real scenario. Empty-CWD
// equality is safe once PID > 0 is enforced: two simultaneously live processes
// cannot share a PID, so CWD never decides between two unknowns — PID does.
//
// A CLI with a "#" could pass for the family of another one's threads
// (sessionFamily), so it names nothing.
func completeIdentity(cli string, pid int) bool {
	return cli != "" && !strings.Contains(cli, "#") && pid > 0
}

// sessionIdentity names a session: its process and, when one process serves
// several sessions, the thread. String keeps a session's own counters apart.
type sessionIdentity struct {
	cli    string
	pid    int
	thread string
}

const maxThreadBytes = 200

func (s *Stub) identity() sessionIdentity { return sessionIdentity{s.CLI, s.PID, s.Thread} }

func (id sessionIdentity) String() string {
	if id.thread == "" {
		return fmt.Sprintf("%s:%d", id.cli, id.pid)
	}
	return fmt.Sprintf("%s:%d:thread=%q", id.cli, id.pid, id.thread)
}

// matches is the ONE place that compares two identities; every "is this the
// same session" question below ends here. All fields count, so an empty thread
// never equals a named one.
//
// It FAILS CLOSED on an incomplete identity. Without that guard two adapters
// that each sent an empty CLI, PID 0 and an empty CWD compared EQUAL, and the
// caller then handed one's claims to the other — the "two unknown identities
// must never compare equal" rule, broken at the point that decides who owns a
// route.
func (id sessionIdentity) matches(other sessionIdentity) bool {
	return completeIdentity(id.cli, id.pid) && id == other
}

// sessionFamily is the namespace a stub's stable session id lives in: its
// recovery record, its boards, and the hooks that name a session by id. The ids
// of threads have their own, so a connection that named no thread never reaches
// the topic of one. Empty, which has no records, for no CLI and for one with a "#".
func (s *Stub) sessionFamily() string {
	switch {
	case s.CLI == "", strings.Contains(s.CLI, "#"):
		return ""
	case s.Thread == "":
		return s.CLI
	}
	return s.CLI + "#thread"
}

func holderOf(stub *Stub) *ipc.Holder {
	return &ipc.Holder{CLI: stub.CLI, PID: stub.PID, CWD: stub.CWD, Thread: stub.Thread}
}

// isSameSession reports whether candidate is existing's reconnect or its
// authorized upgrade.
func isSameSession(existing, candidate *Stub) bool {
	return sameLogicalSession(existing, candidate) || sameUpgradeSession(existing, candidate)
}

// sameLogicalSession returns whether two stubs represent the same session of
// the same adapter process — same identity, same CWD. Used to detect a
// reconnect of an existing session and let it transfer its claim instead of
// fighting for it.
func sameLogicalSession(a, b *Stub) bool {
	return a.identity().matches(b.identity()) && a.CWD == b.CWD
}

// sameUpgradeSession reports whether candidate is the exact broker-authorized
// self-exec upgrade successor of existing (same identity, distinct non-empty
// builds, and candidate.Build equals the upgrade target sent to existing).
// Directional by design: an older build can never displace an upgraded stub.
func sameUpgradeSession(existing, candidate *Stub) bool {
	if existing == nil || candidate == nil || !existing.identity().matches(candidate.identity()) {
		return false
	}
	if existing.Build == "" || candidate.Build == "" || existing.Build == candidate.Build {
		return false
	}
	return existing.UpgradeTargetBuild() == candidate.Build
}

// FindByLogicalSession returns the (first) route-holding stub that candidate, a
// connection saying hello, is a reconnect of, or nil. Its claims transfer
// before the connection has asked for anything, so a wrong match here hands
// over a live session's topic.
func (r *Routes) FindByLogicalSession(candidate *Stub) *Stub {
	return r.findHolder(candidate, sameLogicalSession)
}

// FindByUpgradeSession matches a route-holding stub for the same process that
// the broker explicitly instructed to self-exec into candidate's build, even
// if the upgraded binary reports a changed CWD (e.g., switching from a plugin
// directory to the host workspace directory).
func (r *Routes) FindByUpgradeSession(candidate *Stub) *Stub {
	return r.findHolder(candidate, sameUpgradeSession)
}

func (r *Routes) findHolder(candidate *Stub, isSame func(existing, candidate *Stub) bool) *Stub {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, holder := range r.m {
		if isSame(holder, candidate) {
			return holder
		}
	}
	return nil
}

// ForceReleaseKey unconditionally evicts whatever holds key, returning the
// previous holder (or nil). Used by the force_steal flow — only invoked
// after the user has explicitly confirmed via the slash command's
// AskUserQuestion prompt.
func (r *Routes) ForceReleaseKey(key RouteKey) *Stub {
	r.steady.Lock()
	defer r.steady.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	existing, ok := r.m[key]
	if !ok {
		return nil
	}
	existing.invalidateClaim(key)
	delete(r.m, key)
	delete(r.claimedAt, key)
	log.Printf("routes ForceReleaseKey key=%s evicted cli=%s pid=%d conn=%d (user-confirmed steal)",
		routeKeyStr(key), existing.CLI, existing.PID, existing.ConnID)
	r.presenceChanged(key, nil, time.Time{})
	return existing
}

// TransferAllByConnID re-points every claim from oldConnID to newStub
// in-place. Used when an adapter reconnects with a fresh ConnID — its
// existing claims should keep working without the adapter having to
// re-attach.
func (r *Routes) TransferAllByConnID(oldConnID uint64, newStub *Stub) []RouteKey {
	r.steady.Lock()
	defer r.steady.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	var transferred []RouteKey
	for k, s := range r.m {
		if s.ConnID == oldConnID {
			since := time.Now().UTC()
			r.m[k] = newStub
			r.claimedAt[k] = since
			transferred = append(transferred, k)
			log.Printf("routes Transfer key=%s from conn=%d to conn=%d (cli=%s pid=%d)",
				routeKeyStr(k), oldConnID, newStub.ConnID, newStub.CLI, newStub.PID)
			r.presenceChanged(k, newStub, since)
		}
	}
	return transferred
}

// Release drops the claim for key, but only if the holder matches connID. No-op
// if the route is held by someone else or unheld.
func (r *Routes) Release(key RouteKey, connID uint64) {
	r.steady.Lock()
	defer r.steady.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.m[key]; ok && existing.ConnID == connID {
		existing.invalidateClaim(key)
		delete(r.m, key)
		delete(r.claimedAt, key)
		log.Printf("routes Release key=%s conn=%d cli=%s pid=%d",
			routeKeyStr(key), connID, existing.CLI, existing.PID)
		r.presenceChanged(key, nil, time.Time{})
	}
}

// ReleaseAllByConnID drops every claim held by connID. Used on adapter
// disconnect (clean or unclean). Returns the released keys.
func (r *Routes) ReleaseAllByConnID(connID uint64) []RouteKey {
	r.steady.Lock()
	defer r.steady.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	var released []RouteKey
	for k, s := range r.m {
		if s.ConnID == connID {
			log.Printf("routes ReleaseAllByConnID key=%s conn=%d cli=%s pid=%d",
				routeKeyStr(k), connID, s.CLI, s.PID)
			s.invalidateClaim(k)
			delete(r.m, k)
			delete(r.claimedAt, k)
			released = append(released, k)
			r.presenceChanged(k, nil, time.Time{})
		}
	}
	return released
}

// routeKeyStr renders a RouteKey for log lines. Diagnostic only.
func routeKeyStr(k RouteKey) string {
	if !k.HasTopic {
		return formatInt64(k.ChatID) + "/dm"
	}
	return formatInt64(k.ChatID) + "/" + formatInt64(k.TopicID)
}

// Holder returns the current holder of key, or nil if unheld.
func (r *Routes) Holder(key RouteKey) (*Stub, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	s, ok := r.m[key]
	return s, ok
}

// withConfirmedHolder runs consume only while key is authoritatively held by
// stub and that exact claim is confirmed. Keeping the claims steady across consume
// prevents a release or steal from landing between the ownership check and the
// destructive queue mutation. This is the shared authorization gate for both
// fetch_queue(ack=true) and live-push acknowledgements.
func (r *Routes) withConfirmedHolder(key RouteKey, stub *Stub, consume func()) (bool, string) {
	r.steady.RLock()
	defer r.steady.RUnlock()
	holder, held := r.Holder(key)
	if !held || holder != stub {
		return false, "route is no longer held by this session"
	}
	if !stub.RouteConfirmed(key) {
		return false, "route not confirmed by an explicit claim"
	}
	consume()
	return true, ""
}

// Snapshot returns a slice of (key, stub) pairs for diagnostics.
func (r *Routes) Snapshot() []RouteEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]RouteEntry, 0, len(r.m))
	for k, s := range r.m {
		out = append(out, RouteEntry{Key: k, Stub: s, Since: r.claimedAt[k]})
	}
	return out
}

// RouteEntry is one row of Routes.Snapshot.
type RouteEntry struct {
	Key   RouteKey
	Stub  *Stub
	Since time.Time
}
