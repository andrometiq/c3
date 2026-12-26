package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"log"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/queue"
)

// A guest chat is a guest's private chat or a group paired with --guests. Of
// C3's own lines it shows only guestConnectedText, guestHeldText and what
// answers a message there: the transcript of a voice note, or that it failed,
// guestWaitText, and how a waiting question ended. The rest (prompts, notices,
// the answers to commands) goes to the owner's private chat, because it carries
// commands, folders and other projects.

const (
	guestConnectedText = "Connected."
	guestHeldText      = "Kept for later, nobody is connected now."
	guestNotSentText   = "Not sent, try again later."
	guestAnsweredText  = "Answered."
	guestClosedText    = "Closed."
)

func (b *Broker) isGuestChat(key RouteKey) bool {
	if key.Channel != "telegram" {
		return false
	}
	mf := b.Mappings()
	if mf.IsGuestGroup(key.ChatID) {
		return true
	}
	_, _, isGuest := mf.GuestByTelegramID(key.ChatID) // a private chat's id is the person's
	return isGuest && !mf.IsUserAllowed(key.ChatID)
}

// ownerChat is the owner's private chat with the bot, if the owner is known.
func (b *Broker) ownerChat() (RouteKey, bool) {
	owner, isKnown := b.Mappings().Owner()
	return MakeRouteKey("telegram", owner, nil), isKnown
}

// promptChat is where a prompt with buttons for the session on key goes, and
// who is asking when that is not key itself. ok is false when it has nowhere
// to go but the terminal.
func (b *Broker) promptChat(key RouteKey) (chat RouteKey, about string, ok bool) {
	if !b.isGuestChat(key) {
		return key, "", true
	}
	chat, ok = b.ownerChat()
	return chat, "Session in " + b.guestChatName(key), ok
}

func (b *Broker) guestChatName(key RouteKey) string {
	mf := b.Mappings()
	if _, guest, ok := mf.GuestByTelegramID(key.ChatID); ok {
		return "guest " + guest.Name + "'s chat"
	}
	name := "guest group " + b.groupName(key.ChatID)
	if key.HasTopic {
		name += " › " + pingTopicLabel(b, key)
	}
	return name
}

// groupName is the name a Telegram group has in mappings.json, else its id.
func (b *Broker) groupName(chatID int64) string {
	for name, group := range b.Mappings().Channels["telegram"].Groups {
		if group.ChatID == chatID {
			return name
		}
	}
	return formatInt64(chatID)
}

// sendNotice sends C3's own line to a chat, or to the owner when that is a
// guest chat. Without an owner to tell, it is only logged.
func (b *Broker) sendNotice(args c3types.ReplyArgs) (int64, error) {
	if key := MakeRouteKey(args.Channel, args.ChatID, args.TopicID); b.isGuestChat(key) {
		owner, ok := b.ownerChat()
		if !ok {
			log.Printf("notice for guest chat %s not sent, no owner to tell (master_user_id): len=%d", routeKeyStr(key), len(args.Text))
			return 0, nil
		}
		args.ChatID, args.TopicID, args.ReplyTo = owner.ChatID, nil, nil
		about := b.guestChatName(key)
		if args.Markup == c3types.MarkupMarkdown { // a guest may have named the topic
			about = inText(about)
		}
		args.Text = "About " + about + ":\n" + args.Text
	}
	ch, err := b.Channel(args.Channel)
	if err != nil {
		return 0, err
	}
	return ch.SendReply(args)
}

// errNotForGuests is what an agent hears whose turn somebody wrote into in T3 itself, or from another chat.
var errNotForGuests = errors.New("nothing was sent: guests read this chat, and somebody outside this chat wrote to you in this turn. Write your answer here instead")

// forGuests fits what C3's adapter for T3 sends by itself to the chat. In a guest chat, a notice of C3's goes to the
// owner instead, and an answer that may be meant for the person at the computer gives way to for_guests. isSent is
// true when that leaves nothing to send.
func (b *Broker) forGuests(key RouteKey, tool string, args map[string]any) (to RouteKey, name string, fitted map[string]any, isSent bool) {
	instead, isShared := args["for_guests"].(string)
	switch isGuests := b.isGuestChat(key); {
	case tool == "notice" && isGuests:
		owner, isKnown := b.ownerChat()
		if !isKnown {
			log.Printf("notice for guest chat %s not sent, no owner to tell (master_user_id)", routeKeyStr(key))
		}
		return owner, "reply", map[string]any{"text": "About " + b.guestChatName(key) + ":\n" + argString(args, "text", "")}, !isKnown
	case tool == "notice" && isBoardRoute(key): // a reply would stay in the board's log
		return key, tool, args, false
	case tool == "notice":
		return key, "reply", args, false
	case tool == "reply" && isShared && isGuests:
		return key, tool, map[string]any{"text": instead}, instead == ""
	}
	return key, tool, args, false
}

// sendInGuestChat sends one of the lines a guest chat may see.
func (b *Broker) sendInGuestChat(args c3types.ReplyArgs) error {
	ch, err := b.Channel(args.Channel)
	if err == nil {
		_, err = ch.SendReply(args)
	}
	return err
}

// sendGuestConnected is all a guest chat sees of an attach.
func (b *Broker) sendGuestConnected(key RouteKey) {
	if err := b.sendInGuestChat(c3types.ReplyArgs{Channel: key.Channel, ChatID: key.ChatID, TopicID: topicPointer(key), Text: guestConnectedText}); err != nil {
		log.Printf("guest welcome %s: %v", routeKeyStr(key), err)
	}
}

// guestAttachNotice tells the session that took a guest chat who is in it.
func (b *Broker) guestAttachNotice(key RouteKey) string {
	who := "everyone there but the operators"
	mf := b.Mappings()
	if _, guest, ok := mf.GuestByTelegramID(key.ChatID); ok {
		who = guest.Name
	} else if len(mf.Guests) > 0 {
		who += " (known by name: " + strings.Join(guestNames(mf), ", ") + ")"
	}
	return "This is a guest chat. Guests: " + who + ". A session that takes guests should run with permission prompts on, in a folder of its own: " +
		"the mark on their messages informs you, it does not restrain your tools. Prompts and C3's notices go to the owner's private chat."
}

func guestNames(mf *mappings.MappingsFile) []string {
	var names []string
	for _, key := range slices.Sorted(maps.Keys(mf.Guests)) {
		names = append(names, mf.Guests[key].Name)
	}
	return names
}

// ownerCardPrefix is the callback_data namespace of a card that asks the owner
// to give somebody access, shared with the telegram channel via internal/c3types.
const ownerCardPrefix = c3types.CallbackPrefixGuest

// ownerCard asks the owner, in his private chat, for something only he can
// give. Any local process can run the command behind it, so nothing changes
// before his tap.
type ownerCard struct {
	about     string // for the log, instead of the text
	asker     string // the session that asks for something only one can have
	text      string
	chat      RouteKey
	messageID int64
	expireAt  time.Time
	allow     func() string // does it, and says what comes next on the card
	isRefused bool          // by a No; kept for PairTTL from then, so that nobody asks again at once
}

type ownerCards struct {
	mu sync.Mutex
	m  map[string]*ownerCard
}

const (
	cardAnswerNotOwner = "Only the owner can answer this."
	cardAnswerGone     = "⌛ This card is no longer active. Run the command again."
)

var errNoOwner = errors.New("C3 doesn't know who the owner is: channels.telegram.master_user_id must be set in mappings.json and be on allowlist.users. To name the owner, run `c3-broker setup pair dm` and send its code to the bot from an operator's own account")

var errNoOperator = errors.New("C3 has no operator yet, and a group's code counts only from one. Pair your private chat with the bot first: `c3-broker pair dm`")

var (
	errAskedAlready    = errors.New("a card asks for this already")
	errAskedForAnother = errors.New("a card asks for this already, for another session")
	errRefusedLately   = errors.New("the owner said No to this less than 10 minutes ago")
)

// postOwnerCard posts one card. With an asker it refuses while another about
// the same is open, or was answered No less than PairTTL ago.
func (b *Broker) postOwnerCard(about, text, asker string, allow func() string) error {
	chat, ok := b.ownerChat()
	if !ok {
		return errNoOwner
	}
	return b.postOwnerCardIn(chat, about, text, asker, allow)
}

// postOwnerCardIn is postOwnerCard for one topic of the owner's private chat.
func (b *Broker) postOwnerCardIn(chat RouteKey, about, text, asker string, allow func() string) error {
	ch, err := b.Channel(chat.Channel)
	if err != nil {
		return err
	}
	id, err := newAutoRequestID()
	if err != nil {
		return err
	}
	// The lock is held over the send, so a fast tap waits for the message's id.
	b.ownerCards.mu.Lock()
	defer b.ownerCards.mu.Unlock()
	now := time.Now()
	maps.DeleteFunc(b.ownerCards.m, func(_ string, card *ownerCard) bool { return now.After(card.expireAt) })
	for _, card := range b.ownerCards.m {
		switch {
		case asker == "" || card.about != about:
		case card.isRefused:
			return errRefusedLately
		case card.asker != asker:
			return errAskedForAnother
		default:
			return errAskedAlready
		}
	}
	messageID, err := sendPrompt(ch, c3types.ReplyArgs{
		Channel: chat.Channel, ChatID: chat.ChatID, TopicID: topicPointer(chat), Text: text, Markup: c3types.MarkupNone,
		Buttons: [][]c3types.Button{{{Text: "Allow", Data: ownerCardPrefix + "allow:" + id}}, {{Text: "No", Data: ownerCardPrefix + "no:" + id}}},
	})
	if err != nil {
		return fmt.Errorf("the card to the owner's private chat: %w", err)
	}
	if b.ownerCards.m == nil {
		b.ownerCards.m = map[string]*ownerCard{}
	}
	b.ownerCards.m[id] = &ownerCard{about: about, asker: asker, text: text, chat: chat, messageID: messageID, expireAt: now.Add(PairTTL), allow: allow}
	return nil
}

// isOwnersTap refuses the tap of anybody else.
func (b *Broker) isOwnersTap(chat RouteKey, tap *c3types.CallbackEvent) bool {
	owner, ok := b.ownerChat()
	if ok = ok && tap.Actor.UserID == owner.ChatID; !ok {
		log.Printf("owner card: tap by %d in %s refused", tap.Actor.UserID, routeKeyStr(chat))
		b.answerPermCallback(chat, tap.CallbackID, cardAnswerNotOwner, true)
	}
	return ok
}

// resolveOwnerCard answers a tap on an owner's card. Only the owner's own tap
// on the card itself counts; another operator's is refused and leaves it live.
func (b *Broker) resolveOwnerCard(chat RouteKey, tap *c3types.CallbackEvent) {
	if !b.isOwnersTap(chat, tap) {
		return
	}
	verb, id, _ := strings.Cut(strings.TrimPrefix(tap.Data, ownerCardPrefix), ":")
	b.ownerCards.mu.Lock()
	card := b.ownerCards.m[id]
	if card == nil || card.isRefused || time.Now().After(card.expireAt) || card.chat != chat || card.messageID != tap.MessageID || (verb != "allow" && verb != "no") {
		b.ownerCards.mu.Unlock()
		b.answerPermCallback(chat, tap.CallbackID, cardAnswerGone, true)
		return
	}
	if verb == "no" {
		card.isRefused, card.expireAt = true, time.Now().Add(PairTTL)
	} else {
		delete(b.ownerCards.m, id)
	}
	b.ownerCards.mu.Unlock()
	answer, outcome := "❌ No", "❌ Not allowed"
	if verb == "allow" {
		answer, outcome = "✅ Allowed", "✅ "+card.allow()
	}
	log.Printf("owner card: %s by the owner: %s", verb, card.about)
	b.answerPermCallback(chat, tap.CallbackID, answer, false)
	if _, err := b.editKeyboardMessage(chat, card.messageID, card.text+"\n\n"+outcome, [][]c3types.Button{}, c3types.MarkupNone); err != nil {
		log.Printf("owner card edit: %v", err)
	}
}

// handleGuest serves `c3-broker guest` and `c3-broker pair group --guests`.
func (b *Broker) handleGuest(conn *ipc.Conn, raw []byte) {
	var req ipc.GuestReq
	reply := ipc.GuestReply{Op: ipc.OpGuestReply}
	err := json.Unmarshal(raw, &req)
	if err == nil {
		switch req.Action {
		case "add":
			reply.Text, err = b.askToAddGuest(req.Name)
		case "group":
			reply.Text, err = b.askForGuestGroup(req.ChatID)
		case "list":
			reply.Text = b.listGuests()
		case "remove":
			reply.Text, err = b.removeGuest(req.Name)
		default:
			err = fmt.Errorf("unknown guest action %q", req.Action)
		}
	}
	if err != nil {
		reply.Err = err.Error()
	}
	_ = conn.WriteJSON(reply)
}

const askedOwnerText = "Asked the owner in their private chat with the bot. Nothing changes until they tap Allow there, within 10 minutes; "

func (b *Broker) askToAddGuest(name string) (string, error) {
	name = strings.Join(strings.Fields(name), " ")
	key := strings.ToLower(strings.ReplaceAll(name, " ", "-"))
	if err := mappings.ValidateGuest(key, mappings.Guest{Name: name}); err != nil {
		return "", err
	}
	isTaken := func() error {
		if taken, ok := guestKey(b.Mappings(), key); ok {
			return fmt.Errorf("there is a guest %q already; `c3-broker guest remove %s` first, or take another name", taken, taken)
		}
		return nil
	}
	if err := isTaken(); err != nil {
		return "", err
	}
	err := b.postOwnerCard("guest "+key, "👤 Let "+name+" write to this bot as a guest?\n\n"+
		"Sessions read a guest's messages with a mark. A guest can't approve anything or use C3's commands.", "", func() string {
		if err := isTaken(); err != nil { // by the code of another card
			return "Nothing to do: " + err.Error()
		}
		code, err := b.Pairing.StartGuest(key, name)
		if err != nil {
			return "Allowed, but no code could be made: " + err.Error()
		}
		return "Allowed. Give " + name + " this code, to send to this bot within 10 minutes: " + code
	})
	if err != nil {
		return "", err
	}
	return askedOwnerText + "the code for " + name + " then shows on the card. " +
		"No session can attach to a guest's private chat yet: what " + name + " writes there waits. In a paired group they show by name.", nil
}

// askToPairOperator asks before a code that makes a full operator.
func (b *Broker) askToPairOperator() (string, error) {
	err := b.postOwnerCard("another operator", "🔑 Let somebody else be an operator?\n\n"+
		"An operator has your rights: they approve what any session may do, and use C3's commands. "+
		"A guest with a name stays a guest until you run `c3-broker guest remove <name>`.", "", func() string {
		code, err := b.Pairing.StartDM()
		if err != nil {
			return "Allowed, but no code could be made: " + err.Error()
		}
		return "Allowed. Whoever sends this code to this bot within 10 minutes is an operator: " + code
	})
	if err != nil {
		return "", err
	}
	return askedOwnerText + "the code then shows on the card.", nil
}

func (b *Broker) askForGuestGroup(chatID int64) (string, error) {
	if chatID >= 0 {
		return "", fmt.Errorf("%d is not a group's chat id", chatID)
	}
	name, mf := b.groupName(chatID), b.Mappings()
	if !mf.IsGroupAllowed(chatID) {
		if len(mf.AllowlistOrEmpty().Users) == 0 {
			return "", errNoOperator
		}
		if _, isKnown := mf.Owner(); !isKnown { // its prompts go to the owner
			return "", errNoOwner
		}
		code, err := b.Pairing.StartGuestGroup(chatID)
		if err != nil {
			return "", err
		}
		return "To make group " + name + " a guest group, an operator sends this code in it within 10 minutes. Send it as yourself, not as an anonymous admin: " + code, nil
	}
	if mf.IsGuestGroup(chatID) {
		return "Group " + name + " is a guest group already.", nil
	}
	// Paired already, so there is no code to wait for.
	err := b.postOwnerCard("guest group "+formatInt64(chatID), "👥 Make group "+name+" a guest group?\n\n"+
		"Everyone in it but the operators can write to its sessions as a guest. Permission prompts and C3's notices for it then come here, not to the group.", "", func() string {
		b.acceptGroupPair(chatID, true, "")
		return "Allowed. It is a guest group now."
	})
	if err != nil {
		return "", err
	}
	return askedOwnerText + "then it is a guest group.", nil
}

func (b *Broker) listGuests() string {
	mf := b.Mappings()
	var lines []string
	for _, key := range slices.Sorted(maps.Keys(mf.Guests)) {
		lines = append(lines, fmt.Sprintf("%s: %s, Telegram id %d", key, mf.Guests[key].Name, mf.Guests[key].TelegramUserID))
	}
	for _, chatID := range letIn(mf) {
		if mf.IsGuestGroup(chatID) {
			lines = append(lines, fmt.Sprintf("%d: guest group %s", chatID, b.groupName(chatID)))
		}
	}
	if len(lines) == 0 {
		return "No guests."
	}
	return strings.Join(lines, "\n")
}

// guestKey finds the key of a guest in any case: C3 writes them small, but a
// person may not have.
func guestKey(mf *mappings.MappingsFile, key string) (string, bool) {
	if _, ok := mf.Guests[key]; ok {
		return key, true
	}
	for existing := range mf.Guests {
		if strings.EqualFold(existing, key) {
			return existing, true
		}
	}
	return "", false
}

// removeGuest takes a guest's key or a guest group's chat id. What they wrote
// before stays queued, and marked.
func (b *Broker) removeGuest(which string) (string, error) {
	key := strings.Join(strings.Fields(which), "-")
	isFound := b.Pairing.ClearGuest(strings.ToLower(key)) // a code already given out
	more := ""
	err := b.mutateAndSaveMappings(func(mf *mappings.MappingsFile) bool {
		if existing, ok := guestKey(mf, key); ok {
			delete(mf.Guests, existing)
			key, isFound = existing, true
			var groups []string
			for _, chatID := range letIn(mf) {
				groups = append(groups, b.groupName(chatID))
			}
			if len(groups) > 0 {
				more = " Where they are in a paired group (" + strings.Join(groups, ", ") + ") they can still write, now without a name. To stop that, take them out of the group in Telegram."
			}
		}
		for _, chatID := range letIn(mf) {
			if formatInt64(chatID) == key && mf.IsGuestGroup(chatID) && mf.RemoveAllowedGroup(chatID) {
				isFound = true
				more = " C3 no longer reads that group."
			}
		}
		return isFound
	})
	if !isFound {
		return "", fmt.Errorf("no guest or guest group %q; see `c3-broker guest list`", which)
	}
	if err != nil {
		return "", fmt.Errorf("removed until C3 restarts, but mappings.json could not be saved: %w", err)
	}
	return "Removed " + key + "." + more, nil
}

// acceptGuestPair finalizes a consumed guest window: whoever sent the code is
// that guest, and never an operator.
func (b *Broker) acceptGuestPair(sender c3types.Sender, window *PairWindow) {
	isAdded := false
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		if _, isTaken := guestKey(mf, window.GuestKey); isTaken || sender.UserID == 0 {
			return
		}
		if mf.Guests == nil {
			mf.Guests = map[string]mappings.Guest{}
		}
		mf.Guests[window.GuestKey] = mappings.Guest{Name: window.GuestName, TelegramUserID: sender.UserID}
		isAdded = true
	})
	who := "id " + formatInt64(sender.UserID)
	if sender.Username != "" {
		who = "@" + sender.Username + ", " + who
	}
	if !isAdded {
		log.Printf("pairing: guest %s NOT added: the name was taken meanwhile", window.GuestKey)
		b.tellOwner("👤 " + window.GuestName + " (" + who + ") sent the code and was NOT added: there is a guest with that name already.")
		return
	}
	if err := b.SaveMappings(); err != nil {
		log.Printf("pairing: guest %s user=%d ACCEPTED (in-memory); persist failed: %v", window.GuestKey, sender.UserID, err)
	} else {
		log.Printf("pairing: guest %s user=%d ACCEPTED; persisted", window.GuestKey, sender.UserID)
	}
	b.tellOwner("👤 " + window.GuestName + " is a guest now (" + who + "). Not the right person? c3-broker guest remove " + window.GuestKey)
}

// pairedGroupText says which kind of group was paired: its code doesn't, and an
// agent may have forgotten --guests.
func (b *Broker) pairedGroupText(chatID int64) string {
	if b.Mappings().IsGuestGroup(chatID) {
		return "👥 " + b.groupName(chatID) + " is a guest group now: its permission prompts and C3's notices come here."
	}
	return "👥 " + b.groupName(chatID) + " is an ordinary group now: everybody in it sees its permission prompts and C3's notices. For guests: c3-broker pair group " + formatInt64(chatID) + " --guests"
}

// tellOwner sends a line to the owner's private chat, if there is one, without
// holding up its caller: Gate runs on the channel's poll loop.
func (b *Broker) tellOwner(text string) {
	owner, ok := b.ownerChat()
	if !ok {
		return
	}
	go b.sendNoticeOrLog(c3types.ReplyArgs{Channel: owner.Channel, ChatID: owner.ChatID, Text: text, Markup: c3types.MarkupNone})
}

func (b *Broker) sendNoticeOrLog(args c3types.ReplyArgs) {
	defer recoverGoroutine("notice")
	if _, err := b.sendNotice(args); err != nil {
		log.Printf("notice to chat=%d failed: %v", args.ChatID, err)
	}
}

// isRemovedGuestChat: the private chat of somebody who was a guest when they
// wrote what waits there. C3 is silent to them again, as to any stranger.
func (b *Broker) isRemovedGuestChat(key RouteKey, rows []queue.TrackedInbound) bool {
	return key.Channel == "telegram" && key.ChatID > 0 && !b.Mappings().IsUserAllowed(key.ChatID) && !b.isGuestChat(key) &&
		slices.ContainsFunc(rows, func(row queue.TrackedInbound) bool { return row.Inbound.Sender.Guest != "" })
}

// isUpload reports the message C3 writes for files sent through an upload link.
func isUpload(row queue.TrackedInbound) bool {
	return len(row.Inbound.Attachments) > 0 && uploadFileID.MatchString(row.Inbound.Attachments[0].FileID)
}

// aboutHTML is promptChat's about line on an approval card.
func aboutHTML(about string) string {
	if about == "" {
		return ""
	}
	return "\n" + html.EscapeString(about)
}

// noOperatorText is for whoever runs C3 with nobody on allowlist.users.
const noOperatorText = "Nobody is on allowlist.users in mappings.json, so C3 takes everybody in a paired group for an outsider, the owner too: no commands, taps or approvals. `c3-broker pair` puts you on it."

// letIn is every group on either list, each once.
func letIn(mf *mappings.MappingsFile) []int64 {
	list := mf.AllowlistOrEmpty()
	groups := slices.Concat(list.Groups, list.GuestGroups)
	slices.Sort(groups)
	return slices.Compact(groups)
}
