package broker

import (
	"cmp"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

// Prompts that wait (ipc.PermissionReq.Waits, ipc.AskRegisterReq.Waits): the
// host behind them has no time limit, so neither the reaper nor the size cap
// ends one. A session has a limit of its own instead. A tap doesn't either: the card says "Sent", and only the adapter's
// settle says what came of it. A restart of C3 ends it, and so does its session
// leaving the chat.

// maxWaitingPerSession holds for approvals and for questions, each.
const maxWaitingPerSession = 50

const (
	waitingClosedText   = "⌛ Closed. If this is still open, C3 says so again."
	ownerClosedText     = "⌛ Closed. " + ownerStillText
	waitingNotReadyText = "⏳ Not ready yet. Tap again."

	messageDeclinesText      = "If you write here instead, that counts as Deny."
	messageThereDeclinesText = "If you write in that chat instead, that counts as Deny."
)

// waiting is what a waiting prompt has beyond any other. The registry lock
// guards all but editMu.
type waiting struct {
	waits  bool
	sent   string     // the tap that was passed on, as the card names it
	closed string     // the card's last body, once it is settled or closed
	editMu sync.Mutex // orders the edits of the card; taken before the registry lock
	shown  string     // a question's card as it was last edited; under editMu
}

// body is the card's text so far.
func (w *waiting) body(prompt string) string {
	if w.sent == "" {
		return prompt
	}
	return prompt + "\n\n📨 Sent: " + w.sent
}

func waitingAwayText(owner *Stub) string {
	return "⚠️ Not sent: " + surfaceLabel(owner.CLI) + " can't be reached now. Tap again later."
}

// waitingLocked lists the waiting prompts whose card is out. The caller holds
// r.mu.
func (r *permRegistry) waitingLocked() []*pendingPerm {
	var out []*pendingPerm
	for _, p := range r.m {
		if p.waits && p.messageID != 0 {
			out = append(out, p)
		}
	}
	return out
}

func (r *askRegistry) waitingLocked() []*pendingAsk {
	var out []*pendingAsk
	for _, p := range r.m {
		if p.waits && p.messageID != 0 {
			out = append(out, p)
		}
	}
	return out
}

// countWaitingLocked counts the waiting prompts, all and the owner's. The
// caller holds r.mu.
func (r *permRegistry) countWaitingLocked(owner *Stub) (all, own int) {
	for _, p := range r.m {
		if p.waits {
			all++
			if isOwner(p.owner, owner) {
				own++
			}
		}
	}
	return all, own
}

func (r *askRegistry) countWaitingLocked(owner *Stub) (all, own int) {
	for _, p := range r.m {
		if p.waits {
			all++
			if isOwner(p.owner, owner) {
				own++
			}
		}
	}
	return all, own
}

// isOrphaned reports whether the session a prompt was asked for no longer holds
// the route, or its process is gone. A dropped connection of a live process is
// neither: that session comes back to its prompt.
func (b *Broker) isOrphaned(owner *Stub, held RouteKey) bool {
	holder, ok := b.ownerRecipient(owner, held)
	return !ok || !holder.IsAlive()
}

// closeOrphanedPerms closes the waiting prompts whose session is gone, and the
// one that next, about to be registered, asks again: an adapter posts what its
// host still has open after its process was replaced, or after its connection
// dropped with a verdict on it. hadCard is about that one.
func (b *Broker) closeOrphanedPerms(next *pendingPerm) (hadCard bool) {
	var waiting []*pendingPerm
	b.Perms.mu.Lock()
	for _, p := range b.Perms.m {
		if p.waits && !p.settled { // also one whose card is still on the way
			waiting = append(waiting, p)
		}
	}
	b.Perms.mu.Unlock()
	for _, p := range waiting {
		isAgain := next != nil && p.requestID == next.requestID && isOwner(p.owner, next.owner)
		if !isAgain && !b.isOrphaned(p.owner, p.held) {
			continue
		}
		isClosed, hasCard := b.Perms.deletePending(p)
		if isClosed {
			log.Printf("perm CLOSED route=%s id=%s again=%v", routeKeyStr(p.route), p.requestID, isAgain)
		}
		if isClosed && hasCard {
			b.closePermCard(p)
			hadCard = hadCard || isAgain
		}
	}
	return hadCard
}

// closeOrphanedAsks is closeOrphanedPerms for questions.
func (b *Broker) closeOrphanedAsks(next *pendingAsk) {
	b.Asks.mu.Lock()
	waiting := b.Asks.waitingLocked()
	b.Asks.mu.Unlock()
	for _, p := range waiting {
		isAgain := next != nil && p.askID == next.askID && isOwner(p.owner, next.owner)
		if (isAgain || b.isOrphaned(p.owner, p.route)) && b.Asks.deletePending(p) {
			log.Printf("ask CLOSED route=%s ask=%s again=%v", routeKeyStr(p.route), p.askID, isAgain)
			b.closeAskCard(p)
		}
	}
}

// sendWaitingVerdict passes a tap on. When nobody was there to take the verdict
// the card keeps its buttons, and the next tap counts.
func (b *Broker) sendWaitingVerdict(route RouteKey, cb *c3types.CallbackEvent, p *pendingPerm, recipient *Stub, behavior string) bool {
	if !b.deliverPermVerdict(route, recipient, p.requestID, behavior) {
		b.Perms.mu.Lock()
		p.sent = ""
		b.Perms.mu.Unlock()
		b.answerPermCallback(route, cb.CallbackID, waitingAwayText(p.owner), true)
		return false
	}
	b.answerPermCallback(route, cb.CallbackID, "📨 Sent", false)
	p.editMu.Lock()
	defer p.editMu.Unlock()
	b.Perms.mu.Lock()
	isOpen := b.Perms.m[p.requestID] == p // else the settle came first, and stands
	text := p.body(permPromptText(p.toolName, p.preview))
	b.Perms.mu.Unlock()
	if isOpen {
		b.editPermMessage(p.route, p.requestID, p.messageID, text, [][]c3types.Button{})
	}
	log.Printf("perm SENT route=%s id=%s tool=%s behavior=%s actor=%d", routeKeyStr(route), p.requestID, p.toolName, behavior, cb.Actor.UserID)
	return true
}

// closePermCard writes the last body of a card that left the registry.
func (b *Broker) closePermCard(p *pendingPerm) {
	p.editMu.Lock()
	defer p.editMu.Unlock()
	b.editPermMessage(p.route, p.requestID, p.messageID, p.closed, [][]c3types.Button{})
}

// settledText is the card's last body. The caller holds the registry lock.
func (p *pendingPerm) settledText(msg ipc.PermissionSettledMsg, at time.Time) string {
	if !p.waits {
		return permSettledText(p.toolName, p.preview, msg.Outcome, at)
	}
	host := surfaceLabel(p.owner.CLI)
	isOwnTap := strings.EqualFold(p.sent, msg.Outcome) ||
		(p.sent == "Allow for session" && msg.Outcome == "allow_session")
	inHost := " in " + host
	if isOwnTap {
		inHost = "" // the tap decided it
	}
	line := "🖥 Closed in " + host
	switch msg.Outcome {
	case "allow":
		line = "✅ Allowed" + inHost
	case "allow_session":
		line = "🔁 Allowed for session" + inHost
	case "deny":
		line = "❌ Denied" + inHost
	case "answered":
		line = "🖥 Answered in " + host
	case "not_run":
		line = "⏹ Not run"
		if msg.Reason != "" {
			line = "⏹ " + msg.Reason + ", not run"
		}
	case "timed_out":
		line = timedOutLine(msg.Reason)
	}
	return permPromptText(p.toolName, p.preview) + "\n\n" + line + " · " + at.Format("15:04")
}

// tapWaiting applies a tap to a waiting question. answer is what to send; nil
// when a choice of several was only switched, or nothing changed. messageID is
// where the button was: a question posted again has a new card.
func (r *askRegistry) tapWaiting(askID string, route RouteKey, messageID int64, action askAction, idx int) (p *pendingAsk, answer *ipc.AskAnswer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p = r.m[askID]
	if p == nil || !p.waits || p.route != route || r.drain != nil && r.drain.sealed.Load() {
		return nil, nil
	}
	isOldCard := messageID != 0 && messageID != p.messageID
	if isOldCard || p.sent != "" || p.messageID == 0 || action == askActionIndex && idx >= len(p.options) {
		return p, nil
	}
	switch {
	case action == askActionIndex && p.multi:
		p.selected[idx] = !p.selected[idx]
		return p, nil
	case action == askActionIndex:
		p.sent, p.accepted = p.options[idx], askAnsweredText(p.question, p.options[idx])
		return p, &ipc.AskAnswer{Selected: []string{p.options[idx]}}
	case action == askActionDone:
		selected := selectedOptions(p)
		p.sent, p.accepted = cmp.Or(strings.Join(selected, ", "), "nothing selected"), askDoneText(p.question, selected)
		return p, &ipc.AskAnswer{Selected: selected}
	default:
		p.sent, p.accepted = "⏭ Skip", askSkippedText(p.question)
		return p, &ipc.AskAnswer{Skipped: true}
	}
}

func (b *Broker) resolveWaitingAsk(route RouteKey, recipient *Stub, p *pendingAsk, answer *ipc.AskAnswer) {
	note := ""
	if answer != nil && !b.deliverAskResult(route, recipient, p.askID, *answer) { // as in sendWaitingVerdict
		b.Asks.mu.Lock()
		p.sent = ""
		b.Asks.mu.Unlock()
		// The channel has answered the tap already, so the card has to say it.
		note = "\n\n" + waitingAwayText(p.owner)
		if p.inGuestChat {
			note = "\n\n" + guestNotSentText
		}
	}
	p.editMu.Lock()
	defer p.editMu.Unlock()
	b.Asks.mu.Lock()
	isOpen := b.Asks.m[p.askID] == p && p.messageID != 0
	text, buttons := p.body(p.question)+note, askKeyboardFor(p)
	if p.sent != "" {
		buttons = [][]c3types.Button{}
	}
	b.Asks.mu.Unlock()
	// Telegram refuses an edit that changes nothing, and counts it.
	if card := fmt.Sprint(text, buttons); isOpen && card != p.shown && b.editAskMessage(p.route, p.askID, p.messageID, text, buttons) {
		p.shown = card
	}
}

func (b *Broker) closeAskCard(p *pendingAsk) {
	p.editMu.Lock()
	defer p.editMu.Unlock()
	b.editAskMessage(p.route, p.askID, p.messageID, p.closed, [][]c3types.Button{})
}

// handleAskSettled closes a question's card with what its adapter says became
// of it. Only the session that asked may.
func (b *Broker) handleAskSettled(stub *Stub, raw []byte) {
	if !b.prompts.begin(false) {
		return
	}
	defer b.prompts.end()
	var msg ipc.AskSettledMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		log.Printf("ask settled: malformed: %v", err)
		return
	}
	p, result := b.Asks.takeOwned(msg, stub)
	log.Printf("ask settled ask=%s outcome=%q sender=%s result=%d", msg.AskID, msg.Outcome, permStubIdentity(stub), result)
	if result == permTakeTaken {
		b.closeAskCard(p)
	}
}

// takeOwned is permRegistry.takeOwned for questions; publish does the edit of a
// deferred one.
func (r *askRegistry) takeOwned(msg ipc.AskSettledMsg, stub *Stub) (*pendingAsk, permTakeResult) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.m[msg.AskID]
	if p == nil || p.closed != "" || r.drain != nil && r.drain.sealed.Load() {
		return nil, permTakeMiss
	}
	if !isOwner(p.owner, stub) {
		return nil, permTakeRefused
	}
	p.closed = p.settledText(msg)
	if p.messageID == 0 {
		return nil, permTakeDeferred
	}
	delete(r.m, msg.AskID)
	return p, permTakeTaken
}

func (p *pendingAsk) settledText(msg ipc.AskSettledMsg) string {
	line := "⏹ Closed"
	switch {
	case msg.Outcome == "accepted" && p.sent != "":
		return p.accepted
	case p.inGuestChat:
		line = guestClosedText
		if msg.Outcome == "accepted" || msg.Outcome == "answered" || msg.Outcome == "chat" {
			line = guestAnsweredText
		}
	case msg.Outcome == "accepted", msg.Outcome == "answered":
		line = "🖥 Answered in " + surfaceLabel(p.owner.CLI)
	case msg.Outcome == "chat":
		line = "💬 Answered by a message here"
	case msg.Reason != "":
		line += ": " + msg.Reason
	}
	return p.question + "\n\n" + line
}

// closingText is the card's body when C3 closes it with no word of how it ended.
// The caller holds the registry lock.
func (p *pendingPerm) closingText() string {
	if p.waits {
		return p.body(permPromptText(p.toolName, p.preview)) + "\n\n" + waitingClosedText
	}
	return permPromptText(p.toolName, p.preview) + "\n\n" + restartPermCancelled
}

func (p *pendingAsk) closingText() string {
	if p.waits && p.inGuestChat {
		return p.body(p.question) + "\n\n" + guestClosedText
	}
	if p.forOwner { // an offer, which isn't made twice
		return p.body(p.question) + "\n\n" + ownerClosedText
	}
	if p.waits {
		return p.body(p.question) + "\n\n" + waitingClosedText
	}
	return p.question + "\n\n" + restartAskCancelled
}
