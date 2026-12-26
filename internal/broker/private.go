package broker

import (
	"cmp"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/queue"
	"github.com/Andrometiq/c3/internal/t3"
)

// The topics of the owner's own chat with the bot are a group in mappings.json whose chat id is the owner's. Nobody
// else's private chat can be one, whoever may write to the bot. How a channel has such topics is its own matter
// (channel.PrivateTopics).

// privateGroup is the owner's own chat and its name among the groups, "" while it is none.
func (b *Broker) privateGroup() (chatID int64, name string) {
	owner, isKnown := b.Mappings().Owner()
	if name = b.groupName(owner); !isKnown || name == formatInt64(owner) {
		name = ""
	}
	return owner, name
}

const strangersTopicText = "it is a topic of a private chat, and C3 uses those only in the owner's own chat, after /private"

// isStrangersTopic says whether a route is a topic of a private chat that is no such group. No session may hold it.
func (b *Broker) isStrangersTopic(key RouteKey) bool {
	owner, group := b.privateGroup()
	return key.Channel == "telegram" && key.HasTopic && key.ChatID > 0 && (group == "" || key.ChatID != owner)
}

// isHidden says whether a chat may not hear of a route, because it is the owner's own chat or a topic of it. Other operators
// have the same commands. An agent's tools do see it: agents work for the owner.
func (b *Broker) isHidden(key RouteKey, from int64) bool {
	owner, isKnown := b.Mappings().Owner()
	return isKnown && key.Channel == "telegram" && key.ChatID == owner && from != owner
}

// offersT3 says whether a message in a topic is answered with /t3's card instead of the line "Held": the owner may just
// have made the topic for it.
func (b *Broker) offersT3(key RouteKey) bool {
	_, isHeld := b.Routes.Holder(key)
	return !isHeld && t3.IsOn() && key.HasTopic && key.ChatID > 0 && key.Channel == "telegram" && !b.isStrangersTopic(key)
}

// NameTopic keeps the name that an operator gave a topic in Telegram itself. A name that another topic of the group has
// gets the topic's number, because sessions attach by name.
func (h *BrokerHost) NameTopic(chatID, topicID int64, name string, by int64) {
	b, group := h.broker, h.broker.groupName(chatID)
	if name = strings.Join(strings.Fields(name), " "); name == "" || group == formatInt64(chatID) || b.isStrangersTopic(MakeRouteKey("telegram", chatID, &topicID)) || !b.Mappings().IsUserAllowed(by) {
		return
	}
	err := b.mutateAndSaveMappings(func(mf *mappings.MappingsFile) bool {
		if other, isTaken := mf.LookupTopicInGroup("telegram", group, name); isTaken && other.TopicID != topicID {
			name = fmt.Sprintf("%s %d", name, topicID)
		}
		mf.UpsertTopic("telegram", mappings.Topic{ChatID: chatID, TopicID: topicID, Name: name, Group: group})
		return true
	})
	if err != nil {
		log.Printf("the name of topic %d in %d not saved: %v", topicID, chatID, err)
	}
}

const privateQuestion = "Give your projects topics in this chat?\n\nNew ones then start here, and only you can read them. " +
	"The group stays as it is until you move its topics. T3 threads ask here again before they keep full access."

// privateCommand answers /private: first with a card that gives the owner's projects topics in this chat, and from then
// on with the list of what can move there.
func (b *Broker) privateCommand(target RouteKey, by int64) {
	defer recoverGoroutine("broker.privateCommand")
	args := c3types.ReplyArgs{Channel: target.Channel, ChatID: target.ChatID, TopicID: topicPointer(target), Markup: c3types.MarkupNone}
	owner, isKnown := b.ownerChat()
	_, err := b.privateTopics()
	_, group := b.privateGroup()
	switch {
	case !isKnown:
		err = errNoOwner
	case by != owner.ChatID || target.Channel != owner.Channel || target.ChatID != owner.ChatID:
		err = errors.New("Only the owner can use this, in their private chat with the bot.")
	case err == nil && group == "":
		if err = b.postOwnerCardIn(target, "topics in the private chat", privateQuestion, "", b.usePrivateTopics); err == nil {
			return
		}
	case err == nil:
		args.Text, args.Buttons = b.moveList()
	}
	if err != nil {
		args.Text = err.Error()
	}
	b.sendNoticeOrLog(args)
}

// privateTopics makes links to topics, if the channel has them in a private chat.
func (b *Broker) privateTopics() (link func(chatID, topicID int64) string, err error) {
	ch, err := b.Channel("telegram")
	if topics, hasThem := ch.(channel.PrivateTopics); hasThem {
		return topics.PrivateTopics()
	}
	return nil, cmp.Or(err, errors.New("This channel has no topics in a private chat."))
}

// usePrivateTopics makes the owner's chat the group where new projects start. Only the owner's Allow calls it. Leave for
// full access there was given to one conversation, so each topic asks anew.
func (b *Broker) usePrivateTopics() string {
	owner, _ := b.privateGroup() // who has just tapped
	err := b.mutateAndSaveMappings(func(mf *mappings.MappingsFile) bool {
		telegram, name := mf.Channels["telegram"], "private"
		if telegram.Groups[name].ChatID < 0 { // an ordinary group is called so
			name += "-" + formatInt64(owner)
		}
		if telegram.Groups == nil {
			telegram.Groups = map[string]mappings.GroupConfig{}
		}
		telegram.Groups[name], telegram.DefaultGroup = mappings.GroupConfig{ChatID: owner}, name
		mf.Channels["telegram"] = telegram
		mf.TrustChat(owner, false)
		return true
	})
	if err != nil {
		log.Printf("/private not saved: %v", err)
		return "New projects start here, but only until a restart, because C3 couldn't save this."
	}
	return "New projects start here from now on. To begin one, write under New Thread.\n\nSend /private again to move topics here from a group."
}

// A topic moves by getting a second one in the owner's chat that takes over its T3 thread, what waits, and what C3
// remembers, in this order. Wherever that stops, the first one stays on the list, and moving it again goes on from there.

const (
	moveAllInUse = c3types.CallbackPrefixMove + "all"
	inUseFor     = 30 * 24 * time.Hour // since the last use
	mostMovable  = 40                  // topics on one list
)

// movePace is the rest between two topics. A move takes about five calls, and Telegram wants no more than one a second.
var movePace = 6 * time.Second

type movable struct {
	mappings.Topic
	key    RouteKey
	data   string    // of its button
	usedAt time.Time // now for one that a session has
}

// movableTopics are the topics of the owner's own groups, the last used first.
func (b *Broker) movableTopics() (topics []movable) {
	mf, used := b.Mappings(), map[RouteKey]time.Time{}
	use := func(key RouteKey, at time.Time) {
		if at.After(used[key]) {
			used[key] = at
		}
	}
	for _, m := range mf.Mappings {
		use(MakeRouteKey(m.Channel, m.ChatID, &m.TopicID), m.LastAttachedAt)
	}
	for _, sa := range mf.AllSessionAttachments() {
		for _, ref := range routeRefsFromSessionAttachment(sa) {
			use(routeKeyFromRef(ref), sa.LastAttachedAt)
		}
	}
	for _, held := range b.Routes.Snapshot() {
		use(held.Key, time.Now())
	}
	for _, topic := range mf.Channels["telegram"].Topics {
		if topic.ChatID < 0 && mf.IsGroupAllowed(topic.ChatID) && !mf.IsGuestGroup(topic.ChatID) {
			key := MakeRouteKey("telegram", topic.ChatID, &topic.TopicID)
			topics = append(topics, movable{topic, key, fmt.Sprintf("%s%d:%d", c3types.CallbackPrefixMove, topic.ChatID, topic.TopicID), used[key]})
		}
	}
	slices.SortStableFunc(topics, func(x, y movable) int { return y.usedAt.Compare(x.usedAt) })
	return topics
}

func (b *Broker) moveList() (text string, buttons [][]c3types.Button) {
	topics := b.movableTopics()
	if len(topics) == 0 {
		return "New projects start here, as topics of this chat. No group has a topic that could move here.", [][]c3types.Button{}
	}
	buttons = append(buttons, []c3types.Button{{Text: "Move all that were used in the last 30 days", Data: moveAllInUse}})
	for _, topic := range topics[:min(len(topics), mostMovable)] {
		label := shortened(topic.Name, t3NameLength)
		if !topic.usedAt.IsZero() {
			label += " · " + t3Age(time.Since(topic.usedAt))
		}
		buttons = append(buttons, []c3types.Button{{Text: label, Data: topic.data}})
	}
	return fmt.Sprintf("New projects start here, as topics of this chat. Groups still have %d. Tap one to move it here, with its T3 thread, its folder and what waits in it. "+
		"What was written stays in the group.", len(topics)), buttons
}

// resolveMoveTap moves what the owner tapped on the list, and says of each topic what came of it. It runs on the chat's
// worker, so the rest happens beside it.
func (b *Broker) resolveMoveTap(chat RouteKey, tap *c3types.CallbackEvent) {
	if !b.isOwnersTap(chat, tap) {
		return
	}
	if owner, group := b.privateGroup(); group == "" || chat.ChatID != owner {
		b.answerPermCallback(chat, tap.CallbackID, "Send /private in your private chat with the bot again.", true)
		return
	}
	if !b.moving.TryLock() {
		b.answerPermCallback(chat, tap.CallbackID, "Topics are moving right now. The list tells when that is done.", true)
		return
	}
	b.answerPermCallback(chat, tap.CallbackID, "Moving…", false)
	go func() {
		defer recoverGoroutine("broker.resolveMoveTap")
		defer b.moving.Unlock()
		topics := slices.DeleteFunc(b.movableTopics(), func(topic movable) bool {
			return tap.Data != topic.data && (tap.Data != moveAllInUse || time.Since(topic.usedAt) > inUseFor)
		})
		show := func(text string) {
			_, _ = b.editKeyboardMessage(chat, tap.MessageID, text, [][]c3types.Button{}, c3types.MarkupNone)
		}
		if len(topics) < 2 {
			show("Moving…") // Telegram refuses an edit that changes nothing, and the outcome can be the one before
		}
		outcome := ""
		for i, topic := range topics {
			if i > 0 {
				time.Sleep(movePace)
			}
			if len(topics) > 1 {
				show(fmt.Sprintf("Moving… %d of %d. If this stops, send /private again.", i+1, len(topics)))
			}
			if err := b.moveTopic(topic); err != nil {
				log.Printf("/private: %s stays: %v", routeKeyStr(topic.key), err)
				outcome += "❌ " + topic.Name + " stays: " + strings.TrimSuffix(err.Error(), ".") + ".\n"
			} else {
				outcome += "✅ " + topic.Name + " is here now." + b.watchesLeftIn(topic.key) + "\n"
			}
		}
		text, buttons := b.moveList()
		text = shortened(cmp.Or(outcome, "Nothing moved.\n")+"\n"+text, 4000)
		_, err := b.editKeyboardMessage(chat, tap.MessageID, text, buttons, c3types.MarkupNone)
		for tries := 0; err != nil && tries < 20; tries++ { // Telegram can pause a chat for minutes
			log.Printf("/private: the outcome isn't in the chat yet: %v", err)
			time.Sleep(5 * movePace)
			_, err = b.sendNotice(c3types.ReplyArgs{Channel: chat.Channel, ChatID: chat.ChatID, TopicID: topicPointer(chat), Text: text, Buttons: buttons, Markup: c3types.MarkupNone})
		}
	}()
}

func (b *Broker) watchesLeftIn(topic RouteKey) string {
	switch left, _, _ := b.watches.of(func(watch *watch) bool { return watch.Chat == topic }); len(left) {
	case 0:
		return ""
	case 1:
		return " Its watch stays there."
	default:
		return fmt.Sprintf(" %d watches stay there.", len(left))
	}
}

func (b *Broker) moveTopic(from movable) error {
	link, err := b.privateTopics()
	if err != nil {
		return err
	}
	thread, err := b.threadToMove(from.key)
	if err != nil {
		return err
	}
	to, err := b.topicToMoveTo(from.Topic)
	if err != nil {
		return err
	}
	key := MakeRouteKey("telegram", to.ChatID, &to.TopicID)
	if thread != "" {
		if holder, isHeld := b.Routes.Holder(key); isHeld && holder.IsAlive() {
			return errors.New("its topic in this chat has a session already. End one of the two")
		}
		if _, err := b.threadToMove(from.key); err != nil { // making the topic can take a while
			return err
		}
		_, err := b.askT3(t3ConnectLimit, ipc.T3Request{Action: ipc.T3Connect, ThreadID: thread, Open: b.inTerminals(), Attach: b.t3Attach(key)})
		if holder, isHeld := b.Routes.Holder(key); err != nil && !(isHeld && holder.Thread == thread) { // else only the answer got lost
			return err
		}
	}
	drain := func() error {
		_, err := b.Drain(DrainSpec{Source: from.key, Target: key, SourceName: from.Name, TargetName: to.Name, IsMove: true})
		if isEmpty := (*EmptySourceError)(nil); errors.As(err, &isEmpty) {
			return nil
		}
		if holder, isHeld := b.Routes.Holder(key); err == nil && isHeld && holder.CLI == "t3" && !b.isAsleep(holder) { // its adapter fetches once it is told to look
			if conn, _ := holder.ConnValue().(*ipc.Conn); conn != nil {
				_ = conn.WriteJSON(ipc.SessionAwakeMsg{Op: ipc.OpSessionAwake, Since: b.sleepOf(holder).Woken}) // else it looks as it connects
			}
		}
		return err
	}
	if err := drain(); err != nil {
		return err
	}
	if err := b.mutateAndSaveMappings(func(mf *mappings.MappingsFile) bool { mf.MoveTopic("telegram", from.Topic, to); return true }); err != nil {
		log.Printf("/private: that %s moved is saved with the next change, or it is on the list again after a restart: %v", routeKeyStr(from.key), err)
	}
	tell := func(in RouteKey, text string) {
		b.sendNoticeOrLog(c3types.ReplyArgs{Channel: in.Channel, ChatID: in.ChatID, TopicID: topicPointer(in), Text: text, Markup: c3types.MarkupNone})
	}
	tell(key, "“"+to.Name+"” goes on here. Before: "+link(from.ChatID, from.TopicID))
	tell(from.key, "“"+from.Name+"” goes on in the private chat with the bot: "+link(to.ChatID, to.TopicID))
	if err := drain(); err != nil { // what was written there meanwhile
		log.Printf("/private: what came last stays in %s: %v", routeKeyStr(from.key), err)
	}
	return nil
}

// threadToMove is the T3 thread that has a topic, or "". An error says why the topic can't move now.
func (b *Broker) threadToMove(from RouteKey) (thread string, err error) {
	if b.Queue == nil {
		return "", errors.New("C3 can't keep messages right now, so none could come along")
	}
	b.releaseDeadHolder(from)
	if holder, isHeld := b.Routes.Holder(from); isHeld {
		if thread = holder.Thread; holder.CLI != "t3" {
			return "", errors.New(surfaceLabel(holder.CLI) + " has it. End that session, move the topic, and resume the session: it comes along")
		}
		var answer ipc.T3Answer
		answer, err = b.askT3(t3ListLimit, ipc.T3Request{Action: ipc.T3Status, ThreadID: thread})
		if status := answer.Status; err == nil && (status == nil || status.State == "working" || status.NeedsUser) {
			err = errors.New("its thread works or waits for you. Move it when that is over")
		} else if err == nil && status.HasUnsent {
			err = errors.New("its thread still owes that chat an answer. Try again in a minute")
		}
	} else if t3.IsOn() { // without the adapter, a thread may have the topic that isn't back yet
		_, err = b.askT3(t3ListLimit, ipc.T3Request{Action: ipc.T3Threads})
	}
	rows, rowsErr := b.Queue.PeekTracked(queueRouteKey(from), -1)
	waiting, waitingErr := b.noticeSnapshot(from) // without what is on its way to the thread
	if err = cmp.Or(err, rowsErr, waitingErr); err == nil && (len(waiting) < len(rows) ||
		slices.ContainsFunc(rows, func(row queue.TrackedInbound) bool { return len(row.VoicePending) > 0 })) {
		err = errors.New("a message there is on its way, or a voice note isn't written down yet. Try again in a minute")
	}
	return thread, err
}

// topicToMoveTo is the topic of the owner's chat that an earlier move made for this one, or a new one.
func (b *Broker) topicToMoveTo(from mappings.Topic) (to mappings.Topic, err error) {
	owner, group := b.privateGroup()
	ch, err := b.Channel("telegram")
	if err != nil {
		return to, err
	}
	madeFor := fmt.Sprintf("%d:%d", from.ChatID, from.TopicID)
	isIts := func(topic mappings.Topic) bool { return topic.ChatID == owner && topic.MadeFor == madeFor }
	topics := b.Mappings().Channels["telegram"].Topics
	if at := slices.IndexFunc(topics, isIts); at >= 0 {
		if err := ch.ValidateTopic(owner, topics[at].TopicID); !errors.Is(err, channel.ErrRefused) { // else the owner has deleted it
			return topics[at], err
		}
	}
	if slices.ContainsFunc(topics, func(topic mappings.Topic) bool {
		return topic.ChatID == owner && topic.Name == from.Name && !isIts(topic)
	}) {
		return to, errors.New("this chat has another topic of that name. Rename one of the two")
	}
	id, err := ch.CreateTopic(owner, from.Name)
	if err != nil {
		return to, fmt.Errorf("Telegram made no topic for it: %w", err)
	}
	to = mappings.Topic{ChatID: owner, TopicID: id, Name: from.Name, Group: group, MadeFor: madeFor}
	return to, b.mutateAndSaveMappings(func(mf *mappings.MappingsFile) bool {
		telegram := mf.Channels["telegram"]
		telegram.Topics = append(slices.DeleteFunc(telegram.Topics, isIts), to)
		mf.Channels["telegram"] = telegram
		return true
	})
}
