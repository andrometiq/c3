package broker

import (
	"encoding/json"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

// Permission relay (spec docs/superpowers/specs/2026-06-26-c3-permission-relay-
// design.md). A Claude Code tool-use permission prompt is relayed to the route's
// Telegram topic as an Allow/Deny inline keyboard; the operator's tap pushes an
// OpPermissionVerdict back to the holder, which emits it into CC.
//
// This mirrors `ask` (ask.go) but is SIMPLER: it is fire-and-forget into CC, not
// a blocking tool. There is no caller to unblock, so there is no answer-timeout
// and no registration ack. The reaper still expires stale pending perms and
// clears their now-dead keyboards (registry hygiene), like the ask reaper.
const (
	// permExpiryTTL bounds how long a pending perm may live before the reaper
	// removes it and best-effort clears its keyboard. There is NO adapter-side
	// answer timeout for perms (a CC permission prompt waits indefinitely in the
	// TUI), so this is pure hygiene: long enough that a still-relevant prompt is
	// not cleared out from under the operator, short enough that an abandoned
	// prompt does not leak a live keyboard forever. Clearing the keyboard does not
	// affect CC — it just removes the (now non-functional) Allow/Deny buttons.
	permExpiryTTL = 30 * time.Minute
	// maxPendingPerms caps the registry; register evicts the oldest entry (and
	// clears its keyboard when one was posted) when full, so a flood can't grow
	// the map unbounded.
	maxPendingPerms = 1000
)

// permCallbackPrefix is the opaque callback_data namespace for permission
// keyboards: "perm:<verb>:<requestID>" where verb is "allow" | "deny". Matches
// the reference Telegram plugin's `perm:more|allow|deny:<id>` shape.
//
// The VERB COMES FIRST and the id is the unsplit remainder, so the FIRST colon
// after the prefix separates them and the id may contain colons without
// ambiguity. That matters because C3 does not mint the requestID — the CLI host
// does (today: 5 letters [a-km-z]) and C3 validates nothing about it, so the
// parser must not depend on the host's alphabet. Do NOT "harden" this into the
// ask parser's LAST-colon split (askCallbackPrefix, ask.go), where the VARIABLE
// part is the suffix: applied here it would truncate any id containing a colon.
//
// Shared with the telegram channel via internal/c3types so taps in this
// namespace defer their callback ack to resolvePerm.
const permCallbackPrefix = c3types.CallbackPrefixPerm

// Per-tap outcome feedback for the refusal branches of resolvePerm, delivered
// via answerPermCallback (the channel deferred the "perm:" ack to us, so each
// branch MUST answer or the tap dies silently — the 2026-06-30 live bug).
// Short (Telegram caps answer text at 200 chars) and content-free — they never
// echo the prompt body.
const (
	permAnswerNotAuthorizedText     = "⛔ Not authorized — only a DM-paired C3 operator can answer a permission prompt. Tap ignored."
	permAnswerOwnerOnlyText         = "⛔ Only the owner of this C3 can allow for the session. Tap ignored."
	permAnswerSessionNotAllowedText = "⚠️ This prompt can only be allowed once."
	permAnswerSessionGuestText      = "⚠️ Session-wide allow isn't available in a chat with guests."
	permAnswerGoneText              = "⌛ This permission prompt is no longer active."
	permAnswerWrongRouteText        = "⚠️ This prompt belongs to a different chat/topic — tap not processed."
	permAnswerWrongMessageText      = "⚠️ This button is not the one this prompt was sent with — tap not processed."
	permAnswerSentText              = "📨 Already sent — waiting to hear what came of it."
	permAnswerOwnerChangedText      = "⚠️ The session that asked for this no longer holds this topic — verdict not delivered. Ask that session to request again."
)

// permNoOperatorHint is appended to a relayed prompt when NO user is DM-paired
// yet: with an empty operator set resolvePerm's sender-gate refuses every tap,
// so a bare Allow/Deny keyboard is a trap (the 2026-06-30 fresh-install bug).
// The keyboard still renders — the pending perm lives permExpiryTTL, so pairing
// and then re-tapping works.
const permNoOperatorHint = "⚠️ No operator is DM-paired yet — Allow/Deny taps will be refused. Run /c3:pair, DM the code to this bot, then tap again."

// pendingPerm is one relayed, not-yet-resolved permission prompt awaiting a tap.
// Registered BEFORE the keyboard is sent (the fast-tap race) and removed
// atomically on resolution (resolve-once). toolName + preview are kept so the
// resolve/expiry edit can RETAIN the original request context (what was asked)
// and append a timestamped verdict line, rather than collapsing the message.
type pendingPerm struct {
	cancelled    atomic.Bool
	requestID    string
	route        RouteKey // the chat the prompt is in
	held         RouteKey // the route the session holds; unset: route itself
	toolName     string
	preview      string
	messageID    int64
	allowSession bool
	settled      bool
	outcome      string

	// owner is the SESSION this prompt was relayed FOR — the requesting stub
	// ITSELF, stamped by handlePermissionRequest, which already holds it (it
	// routed via the stub's held route set). A verdict authorises THAT session's tool
	// call, so it must reach that session and no other — without this the
	// recipient could be re-derived from the routes table after the TAP-time
	// ownerRecipient check, and a route that changed hands in between (a confirmed
	// force_steal, or the holder exiting and a new session attaching the topic
	// inside permExpiryTTL) delivers one session's authorisation to another while
	// the chat records "✅ Allowed" for an approval the asking session never got.
	//
	// It is deliberately NOT derived at registration time either. Deriving it
	// there re-read the holder the caller had ALREADY resolved, so a force_steal
	// landing between the two reads stamped the newcomer as owner of this
	// session's request, and a route that was momentarily unclaimed stamped
	// nothing at all. nil therefore means "no session was ever bound to this
	// prompt", which the resolve gate REFUSES (ownerRecipient) — a prompt nobody
	// owns can never authorise anything.
	owner *Stub

	waiting

	// createdAt is when the perm was registered, stamped by register. The reaper
	// expires perms older than permExpiryTTL; the size cap evicts the entry with
	// the smallest createdAt.
	createdAt time.Time
}

// permRegistry holds the broker's in-flight permission prompts keyed by
// requestID. Mutex-guarded: register runs on the connection handler goroutine,
// resolvePerm on a route worker goroutine.
type permRegistry struct {
	cancelled map[string]RouteKey
	drain     *promptDrain
	mu        sync.Mutex
	m         map[string]*pendingPerm
}

type permTakeResult uint8

const (
	permTakeMiss permTakeResult = iota
	permTakeRefused
	permTakeDeferred
	permTakeTaken
)

func newPermRegistry() *permRegistry {
	return &permRegistry{m: map[string]*pendingPerm{}}
}

// register inserts p, stamping createdAt (if unset). ok=false (evicted=nil) when
// requestID is already registered, so the caller can fail fast rather than
// clobber a live perm. At maxPendingPerms it first evicts the OLDEST entry and
// returns it as `evicted` so the caller can best-effort clear its keyboard.
// A waiting prompt is never evicted and takes no room from the others; it is
// refused when its session has maxWaitingPerSession of them.
func (r *permRegistry) register(p *pendingPerm) (evicted *pendingPerm, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.drain != nil && r.drain.sealed.Load() {
		return nil, false
	}
	if _, exists := r.m[p.requestID]; exists {
		return nil, false
	}
	if p.createdAt.IsZero() {
		p.createdAt = time.Now()
	}
	if p.held == (RouteKey{}) {
		p.held = p.route
	}
	all, own := r.countWaitingLocked(p.owner)
	if p.waits && own >= maxWaitingPerSession {
		return nil, false
	}
	if !p.waits && len(r.m)-all >= maxPendingPerms {
		evicted = r.evictOldestLocked()
	}
	r.m[p.requestID] = p
	return evicted, true
}

// evictOldestLocked removes and returns the entry with the smallest createdAt.
// A settled-but-deferred entry is still eligible; the caller suppresses its
// expiry rendering because it has no posted message to edit. Caller holds r.mu.
func (r *permRegistry) evictOldestLocked() *pendingPerm {
	var oldest *pendingPerm
	for _, p := range r.m {
		if p.waits {
			continue
		}
		if oldest == nil || p.createdAt.Before(oldest.createdAt) {
			oldest = p
		}
	}
	if oldest != nil {
		delete(r.m, oldest.requestID)
	}
	return oldest
}

// sweepExpired removes every perm older than ttl and returns only unresolved
// entries whose posted keyboard needs expiry rendering. Used by the reaper.
func (r *permRegistry) sweepExpired(now time.Time, ttl time.Duration) []*pendingPerm {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.drain != nil && r.drain.sealed.Load() {
		return nil
	}
	var expired []*pendingPerm
	for id, p := range r.m {
		if !p.waits && now.Sub(p.createdAt) >= ttl {
			delete(r.m, id)
			// A settled entry has no posted message id yet; otherwise
			// publish would already have removed it for the settled edit.
			// Delete it silently rather than replacing its true outcome with
			// the cosmetic "Expired" state.
			if !p.settled {
				expired = append(expired, p)
			}
		}
	}
	return expired
}

// has reports whether requestID is currently registered (diagnostics/tests).
func (r *permRegistry) has(requestID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.m[requestID]
	return ok
}

// takeOwned resolves a settle only for the session that registered the prompt.
// A settle received before the keyboard send returns marks the entry in place;
// publish performs the eventual remove-and-edit.
func (r *permRegistry) takeOwned(msg ipc.PermissionSettledMsg, stub *Stub) (*pendingPerm, permTakeResult) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.drain != nil && r.drain.sealed.Load() {
		return nil, permTakeMiss
	}
	p, ok := r.m[msg.RequestID]
	if !ok {
		return nil, permTakeMiss
	}
	if !isOwner(p.owner, stub) {
		return p, permTakeRefused
	}
	if p.settled {
		return p, permTakeMiss
	}
	p.outcome = msg.Outcome
	p.closed = p.settledText(msg, time.Now())
	if p.messageID == 0 {
		p.settled = true
		return p, permTakeDeferred
	}
	delete(r.m, msg.RequestID)
	return p, permTakeTaken
}

// isOwner reports whether stub is the session a prompt was asked for.
func isOwner(owner, stub *Stub) bool {
	return owner != nil && stub != nil && (owner == stub || isSameSession(owner, stub))
}

func (b *Broker) handlePermissionSettled(_ *ipc.Conn, stub *Stub, raw []byte) {
	if !b.prompts.begin(false) {
		return
	}
	defer b.prompts.end()
	var msg ipc.PermissionSettledMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		log.Printf("perm settled: malformed permission_settled: %v", err)
		return
	}
	if msg.RequestID == "" {
		log.Printf("perm settled: permission_settled missing request id — dropping")
		return
	}
	switch msg.Outcome {
	case "allow", "allow_session", "deny", "answered", "not_run", "timed_out", "unknown":
	default:
		log.Printf("perm settled id=%s: invalid outcome %q; coercing to unknown", msg.RequestID, msg.Outcome)
		msg.Outcome = "unknown"
	}
	p, result := b.Perms.takeOwned(msg, stub)
	switch result {
	case permTakeMiss:
		log.Printf("perm settled MISS id=%s: no active prompt", msg.RequestID)
	case permTakeRefused:
		log.Printf("perm settled REFUSED id=%s owner=%s sender=%s: non-owner settle left pending",
			msg.RequestID, permStubIdentity(p.owner), permStubIdentity(stub))
	case permTakeDeferred:
		log.Printf("perm settled DEFERRED chan=%s chat=%d topic=%s id=%s outcome=%s: keyboard send in flight",
			p.route.Channel, p.route.ChatID, TopicKeyStr(p.route), msg.RequestID, msg.Outcome)
	case permTakeTaken:
		b.closePermCard(p)
		log.Printf("perm settled chan=%s chat=%d topic=%s id=%s tool=%s outcome=%s msg=%d",
			p.route.Channel, p.route.ChatID, TopicKeyStr(p.route), msg.RequestID, p.toolName, msg.Outcome, p.messageID)
	}
}

func permStubIdentity(stub *Stub) string {
	if stub == nil {
		return "<none>"
	}
	return fmt.Sprintf("%s/cwd=%q/conn=%d", stub.identity(), stub.CWD, stub.ConnID)
}

// permKeyboard builds the Allow/Deny inline keyboard for a relayed permission
// prompt: one row, "[✅ Allow][❌ Deny]", callback_data "perm:allow:<id>" /
// "perm:deny:<id>". With a 5-letter id the payload is well under Telegram's
// 64-byte callback_data ceiling.
func permKeyboard(requestID string) [][]c3types.Button {
	return permKeyboardFor(requestID, false)
}

// permKeyboardFor builds the permission keyboard, adding a second row with the
// owner-only "🔁 Allow for session" button when allowSession is true. Keeping it
// on its own row reduces accidental mis-taps on mobile.
func permKeyboardFor(requestID string, allowSession bool) [][]c3types.Button {
	rows := [][]c3types.Button{
		{
			{Text: "✅ Allow", Data: permAllowData(requestID)},
			{Text: "❌ Deny", Data: permDenyData(requestID)},
		},
	}
	if allowSession {
		rows = append(rows, []c3types.Button{
			{Text: "🔁 Allow for session", Data: permSessionData(requestID)},
		})
	}
	return rows
}

func permAllowData(id string) string   { return permCallbackPrefix + "allow:" + id }
func permSessionData(id string) string { return permCallbackPrefix + "session:" + id }
func permDenyData(id string) string    { return permCallbackPrefix + "deny:" + id }

// parsePermCallback parses a "perm:<verb>:<requestID>" callback payload into its
// (requestID, behavior). behavior is "allow" | "allow_session" | "deny". ok=false
// for a non-perm, malformed, or unknown-verb payload, so the generic event path
// proceeds untouched. The verb comes FIRST (the requestID has no colon), so the
// first colon after the prefix separates it.
func parsePermCallback(data string) (requestID, behavior string, ok bool) {
	if !strings.HasPrefix(data, permCallbackPrefix) {
		return "", "", false
	}
	rest := data[len(permCallbackPrefix):] // "<verb>:<id>"
	sep := strings.IndexByte(rest, ':')
	if sep <= 0 || sep == len(rest)-1 {
		return "", "", false
	}
	verb := rest[:sep]
	id := rest[sep+1:]
	switch verb {
	case "allow":
		return id, "allow", true
	case "session":
		return id, "allow_session", true
	case "deny":
		return id, "deny", true
	}
	return "", "", false
}

// resolvePerm attempts to resolve a relayed permission prompt from an
// inline-keyboard callback whose Data is "perm:<verb>:<id>". It returns true ONLY
// when the callback matched a live perm on this route AND the tapper is an
// authorized operator — in which case the caller (flushEvent) must SUPPRESS the
// generic event (the tap was the verdict, not a fresh <channel> event). It
// returns false for a non-perm payload, an unknown/already-resolved id, a route
// mismatch, a non-operator tap, a tap that did not come from the message the
// prompt was rendered on, OR a prompt whose requesting session no longer holds
// the route (the last two are the tap-binding gates below).
//
// DEFERRED ACK (2026-06-30 live-bug fix): the telegram channel does NOT auto-ack
// "perm:" callbacks — a callback query is answerable exactly once, and that one
// answer is the tap's only feedback surface, so it must carry the real outcome.
// Every branch below therefore answers the callback via answerPermCallback
// (resolved → verdict toast; refused → explicit notice). A perm tap must never
// again do visibly nothing.
//
// SENDER-GATE (Security §): inbound callbacks already pass host.GateInbound
// (allowlist) before reaching the broker, but for a permission approval — higher
// trust than a chat reply — we additionally require the tapper to be an
// allowlisted DM-cleared OPERATOR (mappings.IsUserAllowed(cb.Actor.UserID)), not
// merely a member of an allowlisted group. A non-operator tap is ignored and the
// pending perm is LEFT LIVE so the real operator can still approve.
//
// TODO(perm, 2026-06-26): "allowlisted DM operator" is the current operator set.
// A tighter model would bind a route to a single owner user_id (the session
// owner) and honor only that one. There is no per-route owner-identity concept in
// the broker today, so we gate to the DM-cleared user set; revisit if/when a
// single-operator identity lands (see the trusted-operator hook spec).
func (b *Broker) resolvePerm(route RouteKey, cb *c3types.CallbackEvent) bool {
	if b == nil || b.Perms == nil || cb == nil {
		return false
	}
	requestID, behavior, ok := parsePermCallback(cb.Data)
	if !ok {
		// Malformed payload inside the perm namespace — nothing meaningful to say,
		// but the deferred ack must still be spent (bare) or the button spins.
		b.answerPermCallback(route, cb.CallbackID, "", false)
		return false
	}
	// Sender-gate BEFORE take, so a non-operator tap leaves the pending perm live.
	if !b.Mappings().IsUserAllowed(cb.Actor.UserID) {
		log.Printf("perm GATE-DROP chan=%s chat=%d topic=%s id=%s actor=%d: non-operator tap ignored",
			route.Channel, route.ChatID, TopicKeyStr(route), requestID, cb.Actor.UserID)
		// Refused, but never silently: an alert (not a toast) — this is the branch
		// that made the 2026-06-30 fresh install look like "Allow did nothing".
		b.answerPermCallback(route, cb.CallbackID, permAnswerNotAuthorizedText, true)
		return false
	}
	// Owner-gate for session-wide approval BEFORE take, so a non-owner operator
	// tap leaves the pending perm live.
	if behavior == "allow_session" {
		if owner, isKnown := b.Mappings().Owner(); !isKnown || cb.Actor.UserID != owner {
			log.Printf("perm OWNER-DROP chan=%s chat=%d topic=%s id=%s actor=%d: non-owner allow_session tap ignored",
				route.Channel, route.ChatID, TopicKeyStr(route), requestID, cb.Actor.UserID)
			b.answerPermCallback(route, cb.CallbackID, permAnswerOwnerOnlyText, true)
			return false
		}
	}
	if !b.prompts.begin(false) {
		b.answerPermCallback(route, cb.CallbackID, b.Perms.afterRestartCallback(requestID, route), false)
		return false
	}
	defer b.prompts.end()
	p, reason, alert := b.Perms.takeCallback(requestID, behavior, route, cb.MessageID, func(p *pendingPerm) bool {
		return !b.isGuestChat(p.held) && (p.owner == nil || !slices.ContainsFunc(p.owner.Routes(), b.isGuestChat))
	})
	if p == nil {
		b.answerPermCallback(route, cb.CallbackID, reason, alert)
		return false
	}
	// OWNER-BINDING: the verdict goes to the session that ASKED for it, never to
	// whoever happens to hold the route by the time the operator taps (see the
	// pendingPerm.owner doc). Not re-registered: the asking session no longer holds
	// this route, so the prompt is dead — clear its keyboard so a live Allow button
	// authorising a stranger's tool call does not persist in the topic, and record
	// the expiry rather than a verdict nobody received.
	//
	// This check RETURNS the recipient it matched, and delivery writes to exactly
	// that stub — the routes table is read ONCE for this verdict. Checking here and
	// re-reading the holder inside delivery made the gate advisory: a steal landing
	// between the two reads passed the check against the old holder and then wrote
	// the verdict to the new one.
	recipient, ok := b.ownerRecipient(p.owner, p.held)
	if ok && p.waits {
		return b.sendWaitingVerdict(route, cb, p, recipient, behavior)
	}
	if !ok {
		log.Printf("perm STALE-OWNER chan=%s chat=%d topic=%s id=%s tool=%s actor=%d: route changed hands since the prompt was relayed — verdict NOT delivered",
			route.Channel, route.ChatID, TopicKeyStr(route), requestID, p.toolName, cb.Actor.UserID)
		b.answerPermCallback(route, cb.CallbackID, permAnswerOwnerChangedText, true)
		// A waiting prompt is still registered, unless it was settled meanwhile:
		// then its card has its last text already.
		if isOpen, _ := b.Perms.deletePending(p); p.waits && !isOpen {
			return false
		}
		b.editPermMessage(route, requestID, p.messageID, permExpiredText(p.toolName, p.preview, time.Now()), [][]c3types.Button{})
		return false
	}
	b.deliverPermVerdict(route, recipient, requestID, behavior)
	b.answerPermCallback(route, cb.CallbackID, permOutcomeText(p.toolName, behavior), false)
	b.editPermMessage(route, requestID, p.messageID, permResolvedText(p.toolName, p.preview, behavior, time.Now()), [][]c3types.Button{})
	log.Printf("perm RESOLVED chan=%s chat=%d topic=%s id=%s tool=%s behavior=%s actor=%d",
		route.Channel, route.ChatID, TopicKeyStr(route), requestID, p.toolName, behavior, cb.Actor.UserID)
	return true
}

// callbackAnswerer is the OPTIONAL channel capability behind the deferred
// perm-tap ack. The telegram channel implements it (AnswerCallback,
// internal/channel/telegram/poll.go) and skips its bare auto-ack for the
// "perm:" callback namespace so resolvePerm can spend the query's single
// answer on the tap's real outcome.
type callbackAnswerer interface {
	AnswerCallback(callbackID, text string, showAlert bool) error
}

// answerPermCallback delivers per-tap outcome feedback for a relayed permission
// prompt via the route channel's optional callbackAnswerer capability.
// Best-effort: a missing capability or a failed answer never blocks or undoes a
// verdict — worst case the operator's client clears the spinner on its own.
func (b *Broker) answerPermCallback(route RouteKey, callbackID, text string, showAlert bool) {
	if callbackID == "" {
		return
	}
	ch, err := b.Channel(route.Channel)
	if err != nil {
		return
	}
	ca, ok := ch.(callbackAnswerer)
	if !ok {
		return
	}
	if err := ca.AnswerCallback(callbackID, text, showAlert); err != nil {
		log.Printf("perm answer FAIL chan=%s chat=%d topic=%s: %v",
			route.Channel, route.ChatID, TopicKeyStr(route), err)
	}
}

// deliverPermVerdict pushes an OpPermissionVerdict to the CHECKED recipient's
// conn — the stub ownerRecipient matched, handed in by the caller, never a fresh
// Routes.Holder lookup. Re-deriving the recipient here reopened the gate the
// caller had just closed: between the check and this write a confirmed
// force_steal (or a holder exit + a new attach) could replace the holder, and
// the verdict authorising the asking session's tool call landed in the
// newcomer's session instead. route is carried for the log line only.
//
// Best-effort delivery: a disconnected recipient is logged, not fatal (CC simply
// keeps waiting in the TUI). A nil recipient is refused — there is no session
// this verdict has been shown to belong to.
func (b *Broker) deliverPermVerdict(route RouteKey, recipient *Stub, requestID, behavior string) (delivered bool) {
	if recipient == nil {
		log.Printf("perm deliver DROP chan=%s chat=%d topic=%s id=%s: no checked recipient — verdict not delivered",
			route.Channel, route.ChatID, TopicKeyStr(route), requestID)
		return false
	}
	conn, ok := recipient.ConnValue().(*ipc.Conn)
	if !ok || conn == nil {
		log.Printf("perm deliver DROP chan=%s chat=%d topic=%s id=%s: recipient cli=%s pid=%d disconnected — verdict not delivered",
			route.Channel, route.ChatID, TopicKeyStr(route), requestID, recipient.CLI, recipient.PID)
		return false
	}
	if err := conn.WriteJSON(ipc.PermissionVerdictMsg{
		Op:        ipc.OpPermissionVerdict,
		RequestID: requestID,
		Behavior:  behavior,
	}); err != nil {
		log.Printf("perm deliver FAIL chan=%s chat=%d topic=%s id=%s: %v",
			route.Channel, route.ChatID, TopicKeyStr(route), requestID, err)
		return false
	}
	return true
}

// editPermMessage edits the perm's Telegram message to text + buttons.
// Best-effort: a failed edit must not block a verdict that was already delivered.
// A non-nil EMPTY buttons slice clears the inline keyboard. Reuses the shared
// editKeyboardMessage core (see ask.go) so the channel-edit plumbing has one home.
func (b *Broker) editPermMessage(route RouteKey, requestID string, messageID int64, text string, buttons [][]c3types.Button) {
	// Same reason as the initial send: this body re-renders the command preview.
	if found, err := b.editKeyboardMessage(route, messageID, text, buttons, c3types.MarkupNone); found && err != nil {
		log.Printf("perm edit FAIL chan=%s chat=%d topic=%s id=%s msg=%d: %v",
			route.Channel, route.ChatID, TopicKeyStr(route), requestID, messageID, err)
	}
}

// registerPerm registers p and, when the size cap forces an eviction, best-effort
// clears the evicted (oldest) perm's now-orphaned keyboard. A settled-but-
// deferred entry is deleted silently because it has no keyboard message id yet.
// Returns false on a requestID collision so the caller drops the relay.
func (b *Broker) registerPerm(p *pendingPerm) bool {
	// The owner is stamped by the CALLER, from the stub it already has in hand —
	// never derived here from the routes table (see pendingPerm.owner: that read
	// is the race). An entry with no owner is a caller bug: it is still
	// registered (a keyboard may already be out, and the reaper must be able to
	// clear it) but it can never resolve, so say so once, loudly, rather than let
	// it look like a working prompt.
	if p.owner == nil {
		log.Printf("perm REGISTER-NO-OWNER chan=%s chat=%d topic=%s id=%s: no owning session was bound at registration — every verdict for this prompt will be refused",
			p.route.Channel, p.route.ChatID, TopicKeyStr(p.route), p.requestID)
	}
	evicted, ok := b.Perms.register(p)
	if evicted != nil && !evicted.settled {
		log.Printf("perm EVICTED chan=%s chat=%d topic=%s id=%s reason=cap(max=%d) — clearing keyboard",
			evicted.route.Channel, evicted.route.ChatID, TopicKeyStr(evicted.route), evicted.requestID, maxPendingPerms)
		b.editPermMessage(evicted.route, evicted.requestID, evicted.messageID, permExpiredText(evicted.toolName, evicted.preview, time.Now()), [][]c3types.Button{})
	}
	return ok
}

// ownerRecipient resolves the ONE session a relayed prompt/question may be
// answered to: it reads the route's holder, checks it against owner — the
// session the record was registered FOR — and RETURNS the stub it matched.
// Shared by the perm and ask resolve paths so "deliver only to the session that
// asked" has one definition.
//
// Returning the recipient is what makes this a gate rather than advice. It is
// the SINGLE linearization point for a verdict: the routes table is read here,
// once, and delivery writes to whatever this read matched. The callers used to
// check here and then re-derive the recipient inside delivery, so a force_steal
// that landed between the two reads passed the check against the OLD holder and
// delivered to the NEW one. With one read there are only two orderings and both
// are correct: a steal that linearizes BEFORE it fails the check (nothing is
// delivered), and one that linearizes AFTER cannot change what was already
// matched (the verdict goes to the session that was checked, never to the
// newcomer).
//
// Identity is compared by stub POINTER first: a Stub is minted once per
// connection (StubRegistry.Register) and a same-stub reattach bumps ConnID in
// place, so the pointer is the strongest session identity the broker has and it
// never compares two unknown identities equal. It falls back to the LOGICAL
// session (CLI+PID+thread+CWD, sameLogicalSession) because a routine adapter reconnect
// registers a FRESH stub and transfers the claim to it — that is the same
// session and must still be answered.
//
// That fallback used to make the sentence above FALSE for the whole function:
// sameLogicalSession compared two incomplete identities as equal, so a verdict
// could be delivered across the boundary this check exists to enforce. The
// predicate now fails closed on an incomplete identity (routes.go
// completeIdentity), which is what makes the pointer-first claim true end to
// end. This function's guarantee therefore RESTS on that one — do not relax it
// there without re-reading this.
//
// A nil owner REFUSES. Every production registration now binds the requesting
// stub itself (handlePermissionRequest / handleAskRegister), so nil means no
// session was ever bound to this prompt — there is nobody whose authorisation
// this could be. Treating it as "nothing to compare, carry on" made the whole
// gate INERT for any entry that reached the registry unowned, which is exactly
// the state a momentarily-unclaimed route used to produce. Fail closed: a
// verdict nobody can be shown to have asked for is not delivered.
func (b *Broker) ownerRecipient(owner *Stub, route RouteKey) (*Stub, bool) {
	if owner == nil {
		return nil, false
	}
	holder, claimed := b.Routes.Holder(route)
	if !claimed || holder == nil {
		return nil, false
	}
	if holder == owner || isSameSession(owner, holder) {
		// The HOLDER, not the recorded owner: after a routine adapter reconnect the
		// same logical session is a fresh stub with the live conn, and the recorded
		// owner's conn is dead. They are the same session — deliver to the live one.
		return holder, true
	}
	return nil, false
}

// sweepExpiredPerms removes perms older than permExpiryTTL and best-effort clears
// each one's live keyboard. Called by the reaper (folded into StartAskReaper).
// Logs the count + per-perm requestID/reason, never the preview body.
func (b *Broker) sweepExpiredPerms() {
	if b == nil || b.Perms == nil {
		return
	}
	if !b.prompts.begin(false) {
		return
	}
	defer b.prompts.end()
	b.closeOrphanedPerms(nil)
	expired := b.Perms.sweepExpired(time.Now(), permExpiryTTL)
	if len(expired) == 0 {
		return
	}
	log.Printf("perm sweep: expired %d perm(s) (ttl=%v) — clearing keyboards", len(expired), permExpiryTTL)
	for _, p := range expired {
		log.Printf("perm EXPIRED chan=%s chat=%d topic=%s id=%s reason=ttl",
			p.route.Channel, p.route.ChatID, TopicKeyStr(p.route), p.requestID)
		b.editPermMessage(p.route, p.requestID, p.messageID, permExpiredText(p.toolName, p.preview, time.Now()), [][]c3types.Button{})
	}
}

// visible writes out what a chat wouldn't show, so that a prompt never seems to name another command or file. The
// mark that colors a pictogram stays, right after one; + $ | ~ and the like are none.
func visible(text string) string {
	var out strings.Builder
	var last rune
	for _, r := range text {
		if c3types.IsUnseen(r) && (r != '\ufe0f' || !unicode.Is(unicode.So, last)) {
			fmt.Fprintf(&out, "⟦U+%04X⟧", r)
		} else {
			out.WriteRune(r)
		}
		last = r
	}
	return out.String()
}

// permPromptText renders the relayed prompt body: "🔐 Permission: <tool>" plus an
// optional truncated input preview on its own line. Never carries a secret body —
// the preview is the harness's already-truncated input_preview / description.
func permPromptText(tool, preview string) string {
	head := "🔐 Permission: " + visible(tool)
	if strings.TrimSpace(preview) == "" {
		return head
	}
	return head + "\n\n" + visible(preview)
}

// permOutcomeText renders the short per-tap toast answered back to the tapper's
// client (answerPermCallback): "🔐 <tool>: ✅ Allowed" / "❌ Denied". This is the
// tiny callback-answer popup, NOT the durable message body — see permResolvedText.
func permOutcomeText(tool, behavior string) string {
	verdict := "✅ Allowed"
	switch behavior {
	case "deny":
		verdict = "❌ Denied"
	case "allow_session":
		verdict = "🔁 Allowed for session"
	}
	if strings.TrimSpace(tool) == "" {
		return "🔐 " + verdict
	}
	return "🔐 " + tool + ": " + verdict
}

// permResolvedText renders the DURABLE post-verdict body edited onto the message
// after the keyboard clears. It RETAINS the original request context (tool + input
// preview, via permPromptText) and appends a timestamped verdict line, so the chat
// keeps a record of what was permitted and when. at is stamped concisely in local
// time (HH:MM) — glanceable, not a full timestamp.
func permResolvedText(tool, preview, behavior string, at time.Time) string {
	verdict := "✅ Allowed"
	switch behavior {
	case "deny":
		verdict = "❌ Denied"
	case "allow_session":
		verdict = "🔁 Allowed for session"
	}
	return permPromptText(tool, preview) + "\n\n" + verdict + " · " + at.Format("15:04")
}

const ownerUnavailable = "owner unavailable"

// timedOutLine says that a request was denied because nobody answered it in time.
func timedOutLine(reason string) string {
	if reason == "" || strings.EqualFold(reason, ownerUnavailable) {
		reason = ownerUnavailable // in the middle of a line
	}
	return "⌛ Timed out — Denied automatically (" + reason + ")"
}

func permSettledText(tool, preview, outcome string, at time.Time) string {
	verdict := "🖥 Settled in the CLI"
	switch outcome {
	case "allow":
		verdict = "✅ Allowed in the CLI"
	case "allow_session":
		verdict = "🔁 Allowed for session in the CLI"
	case "timed_out":
		verdict = timedOutLine("")
	}
	return permPromptText(tool, preview) + "\n\n" + verdict + " · " + at.Format("15:04")
}

// permExpiredText renders the DURABLE post-expiry/eviction body. It RETAINS the
// original request context (tool + input preview) and appends a timestamped expiry
// line, so an expired prompt still records what it was and when it lapsed.
func permExpiredText(tool, preview string, at time.Time) string {
	return permPromptText(tool, preview) + "\n\n⌛ Expired · " + at.Format("15:04")
}
