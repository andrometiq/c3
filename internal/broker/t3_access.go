package broker

import (
	"log"
	"strings"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// trustChat has T3 threads keep full access in a chat, or not, and returns what went wrong for the owner to read. Only
// the owner's tap on /t3's card may call it.
func (b *Broker) trustChat(chatID int64, isTrusted bool) (problem string) {
	if err := b.mutateAndSaveMappings(func(mf *mappings.MappingsFile) bool { return mf.TrustChat(chatID, isTrusted) }); err != nil {
		log.Printf("/t3: full access in %d (%v) not saved: %v", chatID, isTrusted, err)
		return "C3 couldn't save this, so it holds only until a restart."
	}
	return ""
}

// distrustChat takes a guest's chat off the list, and tells the owner. If that can't be saved, a restart or a reload
// brings the chat back, and the next thing that a guest does there takes it off again. On the list or not, the adapter
// lowers the mode before it hands T3 a guest's message.
func (b *Broker) distrustChat(in *c3types.Inbound) {
	if !b.Mappings().IsTrustedChat(in.ChatID) { // the usual case, without a lock
		return
	}
	isChanged := false
	err := b.mutateAndSaveMappings(func(mf *mappings.MappingsFile) bool {
		isChanged = mf.TrustChat(in.ChatID, false)
		return isChanged
	})
	if !isChanged { // another message of theirs came first
		return
	}
	_, name := guestOf(b.Mappings(), in.Sender)
	did := "wrote"
	if in.IsEvent() {
		did = "tapped or reacted"
	}
	text := b.groupName(in.ChatID) + " is off your list for full access: " + name + ", who is no operator, " + did + " there. C3 asks again in each thread."
	if err != nil {
		log.Printf("t3: %d not taken off the saved list for full access: %v", in.ChatID, err)
		text += " But C3 couldn't save that: after a restart or a reload the group is on the list again."
	}
	b.tellOwner(text)
}

// fullAccess answers ipc.ToolFullAccess. The list only keeps C3 from taking full access away. It never gives it, so an
// agent that attaches itself to a trusted chat gains nothing.
func (b *Broker) fullAccess(chat RouteKey) string {
	switch {
	case !b.mayKeepFullAccess(chat): // also when it is on the list
		return ipc.FullAccessNever
	case b.Mappings().IsTrustedChat(chat.ChatID):
		return ipc.FullAccessKeep
	}
	return ipc.FullAccessAsk
}

// mayKeepFullAccess says whether the owner can be asked in a chat, and may let it keep full access: a group without
// guests, or the owner's own private chat.
func (b *Broker) mayKeepFullAccess(chat RouteKey) bool {
	owner, isKnown := b.Mappings().Owner()
	return isKnown && chat.Channel == "telegram" && !b.isGuestChat(chat) && (chat.ChatID < 0 || chat.ChatID == owner)
}

// ownerAskPrefix is the callback_data namespace of questions for the owner
// alone, shared with the telegram channel via internal/c3types so taps defer
// their ack until resolveOwnerAsk checks who tapped.
const ownerAskPrefix = c3types.CallbackPrefixOwnerAsk

const (
	ownerOnlyText = "Only the owner of this C3 can do that."
	askClosedText = "⌛ This question is no longer open. " + ownerStillText

	ownerStillText = "If this chat still has the thread, /t3 can give it full access, under Permission mode."
)

// resolveOwnerAsk answers a tap on such a question.
func (b *Broker) resolveOwnerAsk(chat RouteKey, tap *c3types.CallbackEvent) {
	if owner, isKnown := b.Mappings().Owner(); !isKnown || tap.Actor.UserID != owner {
		log.Printf("ask for the owner: tap by %d in %s refused", tap.Actor.UserID, routeKeyStr(chat))
		b.answerPermCallback(chat, tap.CallbackID, ownerOnlyText, true)
		return
	}
	plain := *tap
	plain.Data = strings.TrimPrefix(tap.Data, c3InternalCallbackPrefix)
	if tap.MessageID == 0 || !b.resolveAskFor(chat, &plain, true) {
		b.answerPermCallback(chat, tap.CallbackID, askClosedText, true)
		return
	}
	b.answerPermCallback(chat, tap.CallbackID, "", false) // the card says what came of it
}
