package broker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

// Event pushes need current host rendering facts, not attempt eligibility or
// historical receipts (which may confirm inbox delivery). Missing facts fail closed.
// Legacy defaults are Capable; Probing, QueueOnly, CrossSession and unknown
// states cannot prove rendering. Reading the state leaves the probe unconsumed.
func eventPushRenders(holder *Stub) bool {
	if holder.negotiated() {
		holder.delivery.mu.Lock()
		defer holder.delivery.mu.Unlock()
		channel := holder.acceptedLive().Channel
		return channel.Eligible && channel.EventPushRenders
	}
	// An offered contract must be confirmed before direct events are safe.
	// Invalid or refused offers also convert; only absent offers are legacy.
	if holder.deliveryOffered || holder.delivery != nil || holder.deliveryRefused.Load() {
		return false
	}
	return holder.RenderRoute().State == ipc.RenderCapable
}

// eventMessage preserves channel context but uses a fresh queue identity: the
// same keyboard, poll or message may produce several distinct events.
func eventMessage(ev *c3types.Inbound) *c3types.Inbound {
	if ev.Event == nil {
		return nil
	}
	messageID, sender := ev.MessageID, ev.Sender
	var text string
	switch ev.Kind {
	case c3types.InboundCallback:
		cb := ev.Event.Callback
		if cb == nil {
			return nil
		}
		messageID = cb.MessageID
		if sender == (c3types.Sender{}) {
			sender = cb.Actor // or a guest's tap would pass as the owner's
		}
		label := ""
		if cb.Label != "" {
			label = fmt.Sprintf(" %q", cb.Label)
		}
		text = fmt.Sprintf("[button tap] %s pressed%s (data=%q) on message %d%s", eventActor(cb.Actor), label, cb.Data, messageID, tapScopeText)
	case c3types.InboundReaction:
		reaction := ev.Event.Reaction
		if reaction == nil {
			return nil
		}
		messageID = reaction.MessageID
		text = fmt.Sprintf("[reaction] %s added %q removed %q on message %d", eventActor(reaction.Actor), reaction.Added, reaction.Removed, messageID)
	case c3types.InboundPollResult:
		poll := ev.Event.PollResult
		if poll == nil {
			return nil
		}
		if poll.MayBeGuests() { // the row keeps that, for sessions that let nobody but the owner do some things
			sender = c3types.Sender{Guest: c3types.PollVoters}
		}
		options := make([]string, len(poll.Options))
		for i, option := range poll.Options {
			options[i] = fmt.Sprintf("%q=%d", option.Text, option.VoterCount)
		}
		text = fmt.Sprintf("[poll result] poll=%q question=%q on message %d: options=[%s] total voters=%d closed=%t", poll.PollID, poll.Question, messageID, strings.Join(options, ", "), poll.TotalVoters, poll.IsClosed)
	default:
		return nil
	}
	return &c3types.Inbound{Channel: ev.Channel, ChatID: ev.ChatID, TopicID: ev.TopicID, Sender: sender, Timestamp: ev.Timestamp, ConvKind: ev.ConvKind, TestInjected: ev.TestInjected, Text: text, ReplyTo: &c3types.ReplyContext{MessageID: messageID}}
}

// tapScopeText is on every stored tap: any session can take the row, and who held
// the chat at the tap says nothing of who sent the buttons.
const tapScopeText = ". It is for the session that sent that message: if that wasn't you, it allows you nothing."

func eventActor(actor c3types.Sender) string {
	if label := senderLabel(actor); label != "" {
		return strings.NewReplacer("\n", "\\n", "\r", "\\r").Replace(label)
	}
	return "unknown actor"
}

// storeTap stores a tap for a session whose adapter says when a turn is on, so
// that it can wait for the turn's end and outlive a restart. Without a store it
// goes out at once, as other events do.
func (w *RouteWorker) storeTap(ev *c3types.Inbound) bool {
	holder, _ := w.broker.Routes.Holder(w.key)
	if ev.Kind != c3types.InboundCallback || !holder.tellsTurns() || !holder.IsAlive() || w.broker.Queue == nil {
		return false
	}
	converted := eventMessage(ev)
	if converted == nil {
		return false
	}
	if err := w.storeEvent(ev, converted); err != nil {
		log.Printf("tap not stored chan=%s topic=%s: %v", w.key.Channel, TopicKeyStr(w.key), err)
		return false
	}
	return true
}

// storeEvent stores converted, the message that ev became. A tap is marked as one,
// whoever is there: the session that takes it may be one that says when a turn is on.
func (w *RouteWorker) storeEvent(ev, converted *c3types.Inbound) error {
	if w.broker.Queue == nil {
		return errors.New("durable queue unavailable")
	}
	if ev.Kind != c3types.InboundCallback {
		_, err := w.store(inboundOccurrence{Inbound: converted}, false)
		return err
	}
	qrk := queueRouteKey(w.key)
	if err := w.broker.Queue.AppendTap(qrk, converted); err != nil {
		return err
	}
	w.evictIfOverCap(qrk)
	return nil
}

// isAgentTap leaves out taps on C3's own cards.
func isAgentTap(ev *c3types.Inbound) bool {
	return ev.Kind == c3types.InboundCallback && ev.Event != nil && ev.Event.Callback != nil &&
		!slices.ContainsFunc(reservedCallbackPrefixes, func(p string) bool { return strings.HasPrefix(ev.Event.Callback.Data, p) })
}

// convertEvent stores an event as a message, which passed the plugins as an event
// and goes to the session as any stored row does.
func (w *RouteWorker) convertEvent(ctx context.Context, ev *c3types.Inbound) (isConverted bool) {
	converted := eventMessage(ev)
	if converted == nil {
		return false
	}
	isConverted = true
	log.Printf("event converted chan=%s topic=%s kind=%s reason=direct_push_unavailable", w.key.Channel, TopicKeyStr(w.key), ev.Kind)
	defer recoverGoroutine("worker.convertEvent")
	if err := w.storeEvent(ev, converted); err != nil {
		w.noteEventStorageFailure(ev, err)
		return isConverted // without an offer: its notice says that nothing is lost
	}
	w.offer(ctx)
	return isConverted
}

func (w *RouteWorker) noteEventStorageFailure(ev *c3types.Inbound, err error) {
	log.Printf("event persist FAIL chan=%s topic=%s: %v — delivery is unconfirmed; durable fallback failed; automatic redelivery is not guaranteed", w.key.Channel, TopicKeyStr(w.key), err)
	const text = "⚠️ Channel event delivery is unconfirmed; durable fallback failed (storage error). It may not be redelivered automatically. Check the broker host's disk and resend the choice or update as a message."
	if ev.Kind == c3types.InboundCallback {
		w.warn(text) // each time: the chat was told that the tap was received
		return
	}
	w.noteStorageFailure(text)
}
