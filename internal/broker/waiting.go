package broker

import (
	"log"
	"slices"

	"github.com/Andrometiq/c3/internal/c3types"
)

// Prompts that wait (ipc.PermissionReq.Waits, ipc.AskRegisterReq.Waits): the
// host behind them has no time limit, so neither the reaper nor the size cap
// ends one. What ends one: a tap, a settle, a restart of C3, or its session
// leaving the chat.

const waitingOrphanedText = "⌛ Closed: its session is no longer connected here"

// waitingLocked: the caller holds r.mu.
func (r *permRegistry) waitingLocked() []*pendingPerm {
	var out []*pendingPerm
	for _, p := range r.m {
		if p.waits {
			out = append(out, p)
		}
	}
	return out
}

func (r *askRegistry) waitingLocked() []*pendingAsk {
	var out []*pendingAsk
	for _, p := range r.m {
		if p.waits {
			out = append(out, p)
		}
	}
	return out
}

// isOrphaned reports whether the session a prompt was asked for no longer holds
// the route, or its process is gone. A dropped connection of a live process is
// neither: that session comes back to its prompt.
func (b *Broker) isOrphaned(owner *Stub, held RouteKey) bool {
	holder, ok := b.ownerRecipient(owner, held)
	return !ok || !holder.IsAlive()
}

// closeOrphanedPerms closes the waiting prompts whose session is gone. It also
// runs before a waiting prompt is registered: a replaced adapter process posts
// the same request again, under the same id.
func (b *Broker) closeOrphanedPerms() {
	b.Perms.mu.Lock()
	// One whose card is still being sent has no message to edit: next time.
	waiting := slices.DeleteFunc(b.Perms.waitingLocked(), func(p *pendingPerm) bool { return p.messageID == 0 })
	b.Perms.mu.Unlock()
	for _, p := range waiting {
		if b.isOrphaned(p.owner, p.held) && b.Perms.deletePending(p) {
			log.Printf("perm ORPHANED route=%s id=%s: its session left", routeKeyStr(p.route), p.requestID)
			b.editPermMessage(p.route, p.requestID, p.messageID, permPromptText(p.toolName, p.preview)+"\n\n"+waitingOrphanedText, [][]c3types.Button{})
		}
	}
}

// closeOrphanedAsks is closeOrphanedPerms for questions.
func (b *Broker) closeOrphanedAsks() {
	b.Asks.mu.Lock()
	// One whose card is still being sent has no message to edit: next time.
	waiting := slices.DeleteFunc(b.Asks.waitingLocked(), func(p *pendingAsk) bool { return p.messageID == 0 })
	b.Asks.mu.Unlock()
	for _, p := range waiting {
		if b.isOrphaned(p.owner, p.route) && b.Asks.deletePending(p) {
			log.Printf("ask ORPHANED route=%s ask=%s: its session left", routeKeyStr(p.route), p.askID)
			b.editAskMessage(p.route, p.askID, p.messageID, p.question+"\n\n"+waitingOrphanedText, [][]c3types.Button{})
		}
	}
}

// restartText is the card's body after a controlled restart cancelled it.
func (p *pendingPerm) restartText() string {
	if p.waits {
		return permPromptText(p.toolName, p.preview) + "\n\n" + restartWaitingCancelled
	}
	return permPromptText(p.toolName, p.preview) + "\n\n" + restartPermCancelled
}

func (p *pendingAsk) restartText() string {
	if p.waits {
		return p.question + "\n\n" + restartWaitingCancelled
	}
	return p.question + "\n\n" + restartAskCancelled
}
