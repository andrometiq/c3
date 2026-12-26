package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/t3"
)

// privateChannel is a channel whose private chats can have topics.
type privateChannel struct {
	*fakeChannel
	off  error
	busy int // so many messages with an outcome are refused

	onCreate func()
}

func (c *privateChannel) SendReply(args c3types.ReplyArgs) (int64, error) {
	if c.busy > 0 && strings.HasPrefix(args.Text, "✅") {
		c.busy--
		return 0, errors.New("Too Many Requests")
	}
	return c.fakeChannel.SendReply(args)
}

func (c *privateChannel) PrivateTopics() (func(chatID, topicID int64) string, error) {
	return func(chatID, topicID int64) string { return fmt.Sprintf("link/%d/%d", chatID, topicID) }, c.off
}

// CreateTopic gives each topic a number of its own, from 101.
func (c *privateChannel) CreateTopic(chatID int64, name string) (int64, error) {
	if c.onCreate != nil {
		c.onCreate()
	}
	_, err := c.fakeChannel.CreateTopic(chatID, name)
	return 100 + c.created(), err
}

func (c *privateChannel) created() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return int64(len(c.createCalls))
}

// withPrivateGroup makes a private chat a group, the owner's or somebody else's, with a topic that has the number and
// the name of the one in the ordinary group.
func withPrivateGroup(b *Broker, chatID int64) RouteKey {
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		telegram := mf.Channels["telegram"]
		telegram.Groups["private"] = mappings.GroupConfig{ChatID: chatID}
		mf.Channels["telegram"] = telegram
		mf.UpsertTopic("telegram", mappings.Topic{ChatID: chatID, TopicID: 281, Name: "c3", Group: "private"})
	})
	return MakeRouteKey("telegram", chatID, ptrI64Val(281))
}

// attaches is a new session that asks for a route, and what it is told.
func attaches(t *testing.T, b *Broker, req ipc.AttachReq) ipc.AttachedMsg {
	t.Helper()
	conn, _ := peerPair(t, b)
	if err := conn.WriteJSON(ipc.HelloMsg{Op: ipc.OpHello, CLI: "claude", PID: os.Getpid(), CWD: t.TempDir()}); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ReadFrame(); err != nil {
		t.Fatal(err)
	}
	req.Op = ipc.OpAttach
	if err := conn.WriteJSON(req); err != nil {
		t.Fatal(err)
	}
	raw, err := conn.ReadFrame()
	var answer ipc.AttachedMsg
	if err != nil || json.Unmarshal(raw, &answer) != nil {
		t.Fatalf("no answer to attach: %v %s", err, raw)
	}
	go func() { // a greeting must not block the broker
		for err := error(nil); err == nil; {
			_, err = conn.ReadFrame()
		}
	}()
	return answer
}

func TestOnlyTheOwnersPrivateChatHasTopicsForSessions(t *testing.T) {
	requests := map[string]ipc.AttachReq{
		"by id":     {TopicID: ptrI64Val(281), Group: "private"},
		"an unseen": {TopicID: ptrI64Val(5), Group: "private"},
		"by name":   {Name: "c3", Group: "private"},
		"a new one": {Name: "fresh", Group: "private", Create: true},
	}
	for whose, chatID := range map[string]int64{"another operator's": guestTestSecondOperator, "a guest's": guestTestAsha} {
		for how, req := range requests {
			t.Run(whose+" "+how, func(t *testing.T) {
				b, ch := guestBroker(t)
				b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddAllowedUser(guestTestSecondOperator) })
				key := withPrivateGroup(b, chatID)
				if answer := attaches(t, b, req); answer.OK || len(b.Routes.Snapshot()) != 0 || len(ch.createCalls)+len(ch.validateCalls) != 0 {
					t.Errorf("answered %+v, with routes %v, and Telegram got %v %v", answer, b.Routes.Snapshot(), ch.createCalls, ch.validateCalls)
				}
				stub := &Stub{CLI: "claude", PID: os.Getpid()}
				if refusal := b.claimRoute(stub, key, "c3", false, false, false); refusal == nil {
					t.Error("claimed")
				}
				if ok, why := b.claimRecordedRouteWithReason(stub, "s", key, "c3"); ok || !strings.Contains(why, "private chat") {
					t.Errorf("recovered: %v %q", ok, why)
				}
				if b.t3Attach(key) != nil {
					t.Error("/t3 would connect a thread to it")
				}
			})
		}
	}
	for how, req := range requests {
		t.Run("the owner's "+how, func(t *testing.T) {
			b, ch := guestBroker(t)
			ch.createReturnID = 7
			withPrivateGroup(b, guestTestOwner)
			if answer := attaches(t, b, req); !answer.OK || answer.ChatID != guestTestOwner || answer.TopicID == nil {
				t.Errorf("refused: %+v", answer)
			}
		})
	}
	b, _ := guestBroker(t)
	key := withPrivateGroup(b, guestTestOwner)
	if b.mutateMappings(func(mf *mappings.MappingsFile) { mf.Allowlist.Users = nil }); !b.isStrangersTopic(key) {
		t.Error("the chat of an owner who is no longer let in still counts")
	}
}

func TestOneTopicNumberInTwoChatsIsTwoTopics(t *testing.T) {
	b, _ := guestBroker(t)
	private := withPrivateGroup(b, guestTestOwner)
	for group, want := range map[string]RouteKey{"private": private, "main": t3TestTopic, "": t3TestTopic} {
		if got := b.resolveTopicRoute("telegram", "c3", "", nil, group); got.key != want {
			t.Errorf("observe in group %q finds %v, want %v", group, got.key, want)
		}
	}
	if got := b.resolveTopicRoute("telegram", "feature-x", "", nil, "private"); got.status != observeNotFound {
		t.Errorf("a topic of another group was found in the named one: %+v", got)
	}
	inPrivate, inGroup := attaches(t, b, ipc.AttachReq{Name: "c3", Group: "private"}), attaches(t, b, ipc.AttachReq{Name: "c3"})
	if !inPrivate.OK || inPrivate.ChatID != private.ChatID || !inGroup.OK || inGroup.ChatID != t3TestTopic.ChatID || len(b.Routes.Snapshot()) != 2 {
		t.Errorf("two sessions got %+v and %+v", inPrivate, inGroup)
	}
}

func TestATopicHasTheNameThatItGotInTelegram(t *testing.T) {
	b, _ := guestBroker(t)
	host := NewBrokerHost(b, "telegram")
	name := func(chatID, topicID int64) string {
		topic, _ := b.Mappings().LookupTopicByID("telegram", chatID, topicID)
		return topic.Name
	}
	if host.NameTopic(guestTestOwner, 9, "early", guestTestOwner); name(guestTestOwner, 9) != "" {
		t.Error("named before the chat is a group")
	}
	withPrivateGroup(b, guestTestOwner)
	for _, step := range []struct {
		chat, topic int64
		name        string
		by          int64
		want        string
	}{
		{guestTestOwner, 9, "Tax\n return", guestTestOwner, "Tax return"},
		{guestTestOwner, 9, "Taxes", guestTestOwner, "Taxes"},
		{guestTestOwner, 9, "Taxes", guestTestOwner, "Taxes"},
		{guestTestOwner, 10, "Taxes", guestTestOwner, "Taxes 10"},
		{guestTestOwner, 9, "Mine", guestTestMember, "Taxes"},
		{guestTestGroup, 9, "Taxes", guestTestOwner, "Taxes"},
		{guestTestGroup, 281, "Chat", fakeBotUserID, "c3"},
		{-999, 9, "nowhere", guestTestOwner, ""},
	} {
		if host.NameTopic(step.chat, step.topic, step.name, step.by); name(step.chat, step.topic) != step.want {
			t.Errorf("%q by %d in %d: the topic is called %q, want %q", step.name, step.by, step.chat, name(step.chat, step.topic), step.want)
		}
	}
	saved, err := mappings.Read(mustDefaultPath(t))
	if err != nil {
		t.Fatal(err)
	}
	if topic, _ := saved.LookupTopicByID("telegram", guestTestOwner, 9); topic.Name != "Taxes" {
		t.Errorf("saved as %q", topic.Name)
	}
}

// privateBroker is t3Broker on a channel whose private chats have topics.
func privateBroker(t *testing.T) (*Broker, *privateChannel) {
	t.Helper()
	b, plain := t3Broker(t)
	ch := &privateChannel{fakeChannel: plain}
	b.chMu.Lock()
	b.channels["telegram"] = &channelRegistration{Channel: ch}
	b.chMu.Unlock()
	return b, ch
}

// saysPrivate types /private and returns what C3 answers.
func saysPrivate(t *testing.T, b *Broker, ch *privateChannel, chatID, by int64, topic *int64) c3types.ReplyArgs {
	t.Helper()
	before := len(ch.sendRepliesSnapshot())
	in := messageFrom(chatID, by, 1, "/private@bot")
	in.TopicID = topic
	if reply, isHandled := NewBrokerHost(b, "telegram").HandleCommand(in); !isHandled || reply != "" {
		t.Fatalf("/private = (%q, %v)", reply, isHandled)
	}
	waitUntil(t, "an answer to /private", func() bool { return len(ch.sendRepliesSnapshot()) > before })
	return ch.sendRepliesSnapshot()[before]
}

func TestPrivateMakesTheOwnersChatTheGroupForNewProjects(t *testing.T) {
	b, ch := privateBroker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.AddAllowedUser(guestTestSecondOperator)
		mf.TrustChat(guestTestOwner, true)
		mf.TrustChat(guestTestGroup, true)
	})
	for _, who := range [][2]int64{{guestTestGroup, guestTestOwner}, {guestTestSecondOperator, guestTestSecondOperator}, {guestTestOwner, guestTestSecondOperator}} {
		if said := saysPrivate(t, b, ch, who[0], who[1], nil); len(said.Buttons) != 0 || !strings.HasPrefix(said.Text, "Only the owner") {
			t.Errorf("%d in %d reads %+v", who[1], who[0], said)
		}
	}
	ch.off = errors.New("switch them on there")
	if said := saysPrivate(t, b, ch, guestTestOwner, guestTestOwner, nil); said.Text != "switch them on there" || len(said.Buttons) != 0 {
		t.Errorf("while topics are off: %+v", said)
	}
	ch.off = nil

	topic := ptrI64Val(77)
	if said := saysPrivate(t, b, ch, guestTestOwner, guestTestOwner, topic); said.Text != privateQuestion || topicOrZero(said.TopicID) != 77 {
		t.Fatalf("the card, and it belongs where the command was typed: %+v", said)
	}
	if privateName(b) != "" || tapCard(t, b, ch.fakeChannel, 0, guestTestSecondOperator) != "" || privateName(b) != "" {
		t.Fatal("on before the owner's Allow")
	}
	if text := tapCard(t, b, ch.fakeChannel, 0, guestTestOwner); !strings.Contains(text, "New projects start here from now on.") {
		t.Errorf("the card says %q", text)
	}
	saved, err := mappings.Read(mustDefaultPath(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range []*mappings.MappingsFile{b.Mappings(), saved} {
		telegram := mf.Channels["telegram"]
		if telegram.DefaultGroup != "private" || telegram.Groups["private"].ChatID != guestTestOwner || telegram.Groups["main"].ChatID != guestTestGroup {
			t.Errorf("groups: %+v", telegram)
		}
		if mf.IsTrustedChat(guestTestOwner) || !mf.IsTrustedChat(guestTestGroup) || mf.IsGroupAllowed(guestTestOwner) || len(telegram.Topics) != 2 {
			t.Errorf("trust or topics: %+v %+v", mf.T3, telegram.Topics)
		}
	}
	ch.createReturnID = 7
	if answer := attaches(t, b, ipc.AttachReq{Name: "fresh", Create: true}); !answer.OK || answer.ChatID != guestTestOwner {
		t.Errorf("a new project went to %+v", answer)
	}
	if answer := attaches(t, b, ipc.AttachReq{Name: "c3"}); answer.OK || answer.Proposal == nil || answer.Proposal.Existing == nil || answer.Proposal.Existing.ChatID != guestTestGroup {
		t.Errorf("a topic that is still in the group: %+v", answer)
	}
}

func TestPrivateLeavesAGroupOfThatNameAlone(t *testing.T) {
	b, _ := privateBroker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.Channels["telegram"].Groups["private"] = mappings.GroupConfig{ChatID: -300}
	})
	b.usePrivateTopics()
	telegram := b.Mappings().Channels["telegram"]
	if telegram.Groups["private"].ChatID != -300 || telegram.Groups[telegram.DefaultGroup].ChatID != guestTestOwner || privateName(b) != telegram.DefaultGroup {
		t.Errorf("groups: %+v", telegram)
	}
}

func privateName(b *Broker) string { _, name := b.privateGroup(); return name }

func topicOrZero(topic *int64) int64 {
	if topic == nil {
		return 0
	}
	return *topic
}

func TestAMessageInANewPrivateTopicIsAnsweredWithTheCardOfT3(t *testing.T) {
	b, ch := privateBroker(t)
	answersWith := func(chatID, topic, messageID int64) string {
		t.Helper()
		before := len(ch.sendRepliesSnapshot())
		in := messageFrom(chatID, guestTestOwner, messageID, "begin")
		in.TopicID = &topic
		if !NewBrokerHost(b, "telegram").Emit(in) {
			t.Fatal("not taken")
		}
		waitUntil(t, "an answer", func() bool { return len(ch.sendRepliesSnapshot()) > before })
		return ch.sendRepliesSnapshot()[before].Text
	}
	const held = "📨 Held"
	if got := answersWith(guestTestOwner, 1, 1); !strings.HasPrefix(got, held) {
		t.Errorf("before /private: %q", got)
	}
	b.usePrivateTopics()
	if got := answersWith(guestTestOwner, 2, 2); !strings.HasPrefix(got, held) {
		t.Errorf("without the adapter: %q", got)
	}
	standInRun(t, b, twoT3Threads)
	if got := answersWith(guestTestOwner, 3, 3); !strings.HasPrefix(got, "Connect this chat to T3 Code.\n\nWhat you wrote waits, and goes in first.") {
		t.Errorf("the card: %q", got)
	}
	if rows, _ := b.noticeSnapshot(MakeRouteKey("telegram", guestTestOwner, ptrI64Val(3))); len(rows) != 1 {
		t.Errorf("%d messages wait, want 1", len(rows))
	}
	if got := answersWith(guestTestGroup, 281, 4); !strings.HasPrefix(got, held) {
		t.Errorf("in the group: %q", got)
	}
	if err := t3.SetOn(false); err != nil {
		t.Fatal(err)
	}
	if got := answersWith(guestTestOwner, 5, 5); !strings.HasPrefix(got, held) {
		t.Errorf("with T3 support off: %q", got)
	}
}

func TestAVoiceNoteInANewPrivateTopicLeavesRoomForTheCard(t *testing.T) {
	b, ch := privateBroker(t)
	withPrivateGroup(b, guestTestOwner)
	rc := &heldReadbackRecorder{readbackRecorderChannel: &readbackRecorderChannel{fakeChannel: ch.fakeChannel}}
	b.chMu.Lock()
	b.channels["telegram"] = &channelRegistration{Channel: rc}
	b.chMu.Unlock()
	for _, key := range []RouteKey{t3TestTopic, MakeRouteKey("telegram", guestTestOwner, ptrI64Val(9))} {
		in := messageFrom(key.ChatID, guestTestOwner, 1, "")
		in.TopicID = topicPointer(key)
		if err := b.Queue.Append(queueRouteKey(key), in); err != nil {
			t.Fatal(err)
		}
		(&RouteWorker{key: key, broker: b}).echoReadback(in, "hello", "")
	}
	if fmt.Sprint(rc.counts) != "[1 0]" {
		t.Errorf("held counts in the group and in the private topic: %v", rc.counts)
	}
}

// Another operator has the same commands in a chat of their own, and a group's General shows the whole of C3.
func TestNobodyElseHearsOfTheOwnersChat(t *testing.T) {
	m := newMoving(t)
	b, ch := m.b, m.ch
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.AddAllowedUser(guestTestSecondOperator)
		mf.UpsertTopic("telegram", mappings.Topic{ChatID: guestTestOwner, TopicID: 101, Name: "payroll", Group: "private"})
	})
	mustAttach(t, connectThreadIn(t, b, "thread:1", "/work"), ipc.AttachReq{Name: "payroll", Group: "private"})
	dm := MakeRouteKey("telegram", guestTestOwner, nil)
	for _, key := range []RouteKey{privateTestTopic, dm} {
		in := messageFrom(guestTestOwner, guestTestOwner, 1, "a secret")
		in.TopicID = topicPointer(key)
		if err := b.Queue.Append(queueRouteKey(key), in); err != nil {
			t.Fatal(err)
		}
	}
	id := int64(0)
	says := func(chat, by int64, text string) string {
		id++
		before, in := len(ch.sendRepliesSnapshot()), messageFrom(chat, by, id, text)
		if chat > 0 {
			in.ConvKind = c3types.ConvKindDM
		}
		reply, isHandled := NewBrokerHost(b, "telegram").HandleCommand(in)
		if !isHandled {
			t.Fatalf("%s isn't a command", text)
		}
		if reply == "" {
			isAnswer := func(sent c3types.ReplyArgs) bool { return sent.ChatID == chat && sent.TopicID == nil }
			waitUntil(t, "an answer to "+text, func() bool { return slices.ContainsFunc(ch.sendRepliesSnapshot()[before:], isAnswer) })
			for _, sent := range ch.sendRepliesSnapshot()[before:] {
				reply += sent.Text
			}
		}
		return reply
	}
	const other = guestTestSecondOperator
	for text, unknown := range map[string]string{"/queue": "c3", "/queue payroll": "no queue named", "/queue dm": "operator-private", "/drain payroll all": "no queue named", "/drain dm all": "operator-private",
		"/drain c3 all to payroll": "no topic named", "/queue 2": "no queue with serial", "/status": "c3 — 2"} {
		if said := says(other, other, text); !strings.Contains(said, unknown) || strings.Contains(said, "secret") || strings.Contains(said, "• payroll") || strings.Contains(said, "] payroll") || strings.Contains(said, "dm ·") {
			t.Errorf("%s of another operator: %q", text, said)
		}
	}
	if said := says(guestTestGroup, guestTestOwner, "/status"); !strings.Contains(said, "c3 — 2") || strings.Contains(said, "payroll") {
		t.Errorf("/status in a group: %q", said)
	}
	if names := b.t3Chats(t3TestTopic, MakeRouteKey("telegram", other, nil)); names["thread:1"] != "another chat" {
		t.Errorf("a card of another operator names %v", names)
	}
	for text, want := range map[string]string{"/queue": "payroll · 1", "/queue payroll": "a secret", "/status": "payroll — 1"} {
		if said := says(guestTestOwner, guestTestOwner, text); !strings.Contains(said, want) {
			t.Errorf("%s of the owner: %q", text, said)
		}
	}
	if names := b.t3Chats(t3TestTopic, dm); names["thread:1"] != "“payroll”" {
		t.Errorf("the owner's card names %v", names)
	}
}

func TestAnotherPersonsTopicsAreNeitherNamedNorShown(t *testing.T) {
	b, _ := guestBroker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddAllowedUser(guestTestSecondOperator) })
	withPrivateGroup(b, guestTestSecondOperator)
	NewBrokerHost(b, "telegram").NameTopic(guestTestSecondOperator, 99, "theirs", guestTestSecondOperator)
	if topic, isListed := b.Mappings().LookupTopicByID("telegram", guestTestSecondOperator, 99); isListed {
		t.Errorf("listed: %+v", topic)
	}
	agentSide, brokerSide := newConnPair(t)
	raw, _ := json.Marshal(ipc.ObserveReq{Op: ipc.OpObserve, ID: "o", Name: "c3", Group: "private"})
	go b.handleObserve(brokerSide, &Stub{CLI: "desktop", PID: os.Getpid(), ConnID: 9, Conn: "live"}, raw)
	if seen := readObserveResp(t, agentSide); seen.OK {
		t.Errorf("shown: %+v", seen)
	}
}
