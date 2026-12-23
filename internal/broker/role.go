package broker

import (
	"log"
	"maps"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/mappings"
)

// Roles, read from the live config on every use, never from a stored label:
//   - operator: anyone on allowlist.users, the owner (telegram's
//     master_user_id) included.
//   - guest: a person in `guests`, or anyone else in a paired group. A guest
//     only writes messages, and each reaches the session marked and alone.
//   - stranger: everyone else. Gate gives them silence.
//
// A new command, event kind or button is closed to guests until somebody opens
// it: Gate lets nothing of theirs through but a plain message, and
// HandleCommand answers operators only.

// guestID is C3's id for a sender who is no operator.
func guestID(mf *mappings.MappingsFile, sender c3types.Sender) string {
	if key, _, ok := mf.GuestByTelegramID(sender.UserID); ok {
		return key
	}
	return "member:" + formatInt64(sender.UserID)
}

// guestOf returns the id and shown name of a message's sender, or "" for an
// operator and for C3 itself, whose lines have no sender. A sender who was a
// guest when the message came stays one, so a message that waited in the queue
// keeps its mark whatever the config says by then.
func guestOf(mf *mappings.MappingsFile, sender c3types.Sender) (id, name string) {
	if sender.Guest == "" && (sender.UserID == 0 || mf.IsUserAllowed(sender.UserID)) {
		return "", ""
	}
	id = guestID(mf, sender)
	switch guest, ok := mf.Guests[id]; {
	case ok:
		return id, guest.Name
	case sender.Username != "":
		return id, "@" + sender.Username
	case sender.UserID != 0:
		return id, "id " + formatInt64(sender.UserID)
	}
	return id, "unknown"
}

func (b *Broker) isFromGuest(in *c3types.Inbound) bool {
	id, _ := guestOf(b.Mappings(), in.Sender)
	return id != ""
}

// markGuest returns in as a session reads it, with the mark on a guest's text
// and on a guest's message that it quotes. It is for the copy that leaves the
// broker; the stored row stays as it came, because receipts carry the row's
// hash.
func (b *Broker) markGuest(in c3types.Inbound) c3types.Inbound {
	mf := b.Mappings()
	if in.ReplyTo != nil && in.ReplyTo.User.UserID != b.botUserID(in.Channel) {
		if id, name := guestOf(mf, in.ReplyTo.User); id != "" {
			in.ReplyTo = c3types.MarkGuestQuote(*in.ReplyTo, id, name)
		}
	}
	if id, name := guestOf(mf, in.Sender); id != "" && !in.IsEvent() {
		return c3types.MarkGuest(in, id, name)
	}
	return in
}

// botUserID is the channel's own account, whose messages a guest may quote.
func (b *Broker) botUserID(channelName string) int64 {
	ch, err := b.Channel(channelName)
	if err != nil {
		return 0
	}
	bot, ok := ch.(interface{ BotUserID() int64 })
	if !ok {
		return 0
	}
	return bot.BotUserID()
}

// guestsVotedNote goes with a poll's result where somebody other than an
// operator could vote: any group, and a guest's own chat (its id is theirs).
const guestsVotedNote = " (guests could vote here)"

func (b *Broker) canGuestsVote(key RouteKey) bool {
	return !b.Mappings().IsUserAllowed(key.ChatID)
}

const (
	guestMessagesPerMinute = 20
	guestWaitText          = "Please wait a minute: too many messages at once. This one was not passed on."
)

// guestLimiter counts what each guest sends in a minute, by the time Telegram
// gives a message and not by when it gets here: after a pause many come at
// once, and one that C3 could not store comes again and again.
type guestLimiter struct {
	mu      sync.Mutex
	minutes map[guestMinute]*guestCount
}

type guestMinute struct{ userID, minute int64 }

type guestCount struct {
	passed   map[guestMessage]bool
	isOver   bool
	lastSeen time.Time // by C3's own clock
}

type guestMessage struct{ chatID, messageID int64 }

// take says whether a guest's message may pass, and whether it is the first of
// its minute that may not. A message gets the same answer each time it comes.
func (l *guestLimiter) take(in *c3types.Inbound) (isAllowed, isFirstOver bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	maps.DeleteFunc(l.minutes, func(_ guestMinute, count *guestCount) bool { return now.Sub(count.lastSeen) > time.Minute })
	key := guestMinute{in.Sender.UserID, in.Timestamp.Unix() / 60}
	message := guestMessage{in.ChatID, in.MessageID}
	count := l.minutes[key]
	if in.Edited { // no new message: it goes the way the message went
		return count == nil || !count.isOver || count.passed[message], false
	}
	if count == nil {
		if l.minutes == nil {
			l.minutes = map[guestMinute]*guestCount{}
		}
		count = &guestCount{passed: map[guestMessage]bool{}}
		l.minutes[key] = count
	}
	count.lastSeen = now
	if count.passed[message] {
		return true, false
	}
	if len(count.passed) < guestMessagesPerMinute {
		count.passed[message] = true
		return true, false
	}
	isFirstOver = !count.isOver
	count.isOver = true
	return false, isFirstOver
}

// gateGuest decides on what came from a guest where they may write.
func (b *Broker) gateGuest(in *c3types.Inbound) GateDecision {
	if in.IsEvent() {
		return GateDrop // a tap or a reaction must not read as the owner's yes
	}
	in.Sender.Guest = guestID(b.Mappings(), in.Sender)
	isAllowed, isFirstOver := b.guestLimit.take(in)
	if isAllowed {
		return GateAllow
	}
	if isFirstOver {
		args := c3types.ReplyArgs{Channel: in.Channel, ChatID: in.ChatID, TopicID: copyTopicPtr(in.TopicID), ReplyTo: &in.MessageID, Text: guestWaitText, Markup: c3types.MarkupNone}
		go func() { // the send must not hold up the channel's poll loop
			defer recoverGoroutine("guest wait notice")
			if err := b.sendInGuestChat(args); err != nil {
				log.Printf("guest wait notice chan=%s chat=%d: %v", args.Channel, args.ChatID, err)
			}
		}()
	}
	return GateDrop
}

const fileSenderLimit = 1000

// fileSenders remembers who sent the last files, by file id: a transcript made
// again on request comes without its message.
type fileSenders struct {
	mu     sync.Mutex
	byID   map[string]c3types.Sender
	oldest []string
}

func (f *fileSenders) record(in *c3types.Inbound) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, att := range in.Attachments {
		if _, isKnown := f.byID[att.FileID]; !isKnown {
			if f.byID == nil {
				f.byID = map[string]c3types.Sender{}
			}
			if len(f.oldest) == fileSenderLimit {
				delete(f.byID, f.oldest[0])
				f.oldest = f.oldest[1:]
			}
			f.oldest = append(f.oldest, att.FileID)
		}
		f.byID[att.FileID] = in.Sender
	}
}

// markTranscript is markGuest for the bare transcript of a file.
func (b *Broker) markTranscript(route *RouteKey, fileID, transcript string) string {
	b.fileSenders.mu.Lock()
	sender, isKnown := b.fileSenders.byID[fileID]
	b.fileSenders.mu.Unlock()
	if isKnown {
		if id, name := guestOf(b.Mappings(), sender); id != "" {
			return c3types.GuestMark(name) + c3types.QuoteGuest(transcript)
		}
		return transcript
	}
	if route != nil && b.isGuestChat(*route) {
		return "[C3 no longer knows who sent this voice note, and guests write here]\n" + c3types.QuoteGuest(transcript)
	}
	return transcript
}

// senderLabelWithRole is senderLabel, saying so when the sender is a guest.
func (b *Broker) senderLabelWithRole(sender c3types.Sender) string {
	if id, name := guestOf(b.Mappings(), sender); id != "" {
		return "guest " + name
	}
	return senderLabel(sender)
}
