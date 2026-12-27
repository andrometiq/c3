package broker

import (
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// savedTrust is the list of trusted chats on disk.
func savedTrust(t *testing.T) []int64 {
	t.Helper()
	path, err := mappings.DefaultPath()
	if err != nil {
		t.Fatal(err)
	}
	saved, err := mappings.Read(path)
	if err != nil {
		t.Fatal(err)
	}
	return saved.T3.TrustedChats
}

func trust(t *testing.T, b *Broker, chat int64) {
	t.Helper()
	if err := b.mutateAndSaveMappings(func(mf *mappings.MappingsFile) bool { return mf.TrustChat(chat, true) }); err != nil {
		t.Fatal(err)
	}
}

func TestOnlyTheOwnerSwitchesFullAccessForAChat(t *testing.T) {
	b, fake := t3Broker(t)
	ch := &permFakeChannel{fakeChannel: fakeChannel{caps: fake.caps, replyReturnID: 900}}
	b.chMu.Lock()
	b.channels["telegram"] = &channelRegistration{Channel: ch}
	b.chMu.Unlock()
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddAllowedUser(guestTestSecondOperator) })
	standInRun(t, b, twoT3Threads)
	card := sendT3(t, b, &ch.fakeChannel)
	last := func() (string, bool) {
		answers := ch.answersSnapshot()
		return answers[len(answers)-1].Text, answers[len(answers)-1].ShowAlert
	}

	tapT3(b, card, "keep", guestTestSecondOperator, 900)
	if text, isAlert := last(); text != t3AnswerNotOwner || !isAlert || b.Mappings().IsTrustedChat(guestTestGroup) || len(ch.editCallsSnapshot()) != 0 {
		t.Errorf("another operator's tap was answered with %q, and the list is %v", text, b.Mappings().T3.TrustedChats)
	}
	tapT3(b, card, "keep", guestTestOwner, 901) // another message
	elsewhere := card
	elsewhere.TopicID = nil
	tapT3(b, elsewhere, "keep", guestTestOwner, 900)
	if b.Mappings().IsTrustedChat(guestTestGroup) {
		t.Error("a tap on another card counted")
	}

	tapT3(b, card, "keep", guestTestOwner, 900)
	edits := ch.editCallsSnapshot()
	if shown := edits[len(edits)-1]; !strings.HasSuffix(shown.Text, "\n\nThreads with full access keep it in this group, in every topic. If a guest writes here, that ends.") ||
		!strings.HasSuffix(t3Labels(shown.Buttons), "|🔔 Tell me about other threads =tell|🔒 Ask about full access again =ask") {
		t.Errorf("switched on: %+v", shown)
	}
	if got := savedTrust(t); !slices.Equal(got, []int64{guestTestGroup}) {
		t.Errorf("saved: %v", got)
	}
	tapT3(b, card, "ask", guestTestSecondOperator, 900)
	if !b.Mappings().IsTrustedChat(guestTestGroup) {
		t.Error("another operator switched it off")
	}
	tapT3(b, card, "ask", guestTestOwner, 900)
	if got := savedTrust(t); len(got) != 0 || !strings.HasSuffix(t3Labels(ch.editCallsSnapshot()[len(ch.editCallsSnapshot())-1].Buttons), "|🔓 Every thread in this group keeps full access =keep") {
		t.Errorf("switched off, and saved: %v", got)
	}

	path, _ := mappings.DefaultPath()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o700); err != nil { // so that it can't be saved
		t.Fatal(err)
	}
	tapT3(b, card, "keep", guestTestOwner, 900)
	if text, isAlert := last(); !isAlert || text != "C3 couldn't save this, so it holds only until a restart." || !b.Mappings().IsTrustedChat(guestTestGroup) {
		t.Errorf("not saved, and the tap was answered with %q", text)
	}
}

func TestFullAccessIsSwitchedInItsOwnWords(t *testing.T) {
	b, ch := t3Broker(t)
	standInRun(t, b, twoT3Threads)
	private := &t3Card{canSwitch: true, canTrust: true, target: MakeRouteKey("telegram", guestTestOwner, nil)}
	if _, buttons := private.view("id", t3ViewStart, time.Now()); !strings.HasSuffix(t3Labels(buttons), "|🔓 Every thread in this chat keeps full access =keep") {
		t.Errorf("a private chat's card has %s", t3Labels(buttons))
	}

	card := sendT3(t, b, ch)
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
	tapT3(b, card, "keep", guestTestOwner, 900) // a guest group since the card was sent
	if b.Mappings().IsTrustedChat(guestTestGroup) {
		t.Error("a guest group is on the list")
	}
	guests := sendT3(t, b, ch)
	if strings.Contains(t3Labels(guests.Buttons), "full access") {
		t.Errorf("the card for a guest group has %s", t3Labels(guests.Buttons))
	}
	tapT3(b, guests, "keep", guestTestOwner, 900)
	if b.Mappings().IsTrustedChat(guestTestGroup) {
		t.Error("a choice that the card didn't offer counted")
	}
}

func TestAnotherOperatorsChatIsNotOfferedFullAccess(t *testing.T) {
	b, ch := t3Broker(t)
	standInRun(t, b, twoT3Threads)
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.AddAllowedUser(guestTestSecondOperator)
		telegram := mf.Channels["telegram"]
		telegram.DMChatID = guestTestSecondOperator
		mf.Channels["telegram"] = telegram
	})
	if _, isHandled := NewBrokerHost(b, "telegram").HandleCommand(messageFrom(guestTestSecondOperator, guestTestSecondOperator, 1, "/t3")); !isHandled {
		t.Fatal("/t3 isn't handled")
	}
	var card c3types.ReplyArgs
	waitUntil(t, "the card", func() bool {
		for _, reply := range ch.sendRepliesSnapshot() {
			card = reply
		}
		return len(card.Buttons) > 0
	})
	if strings.Contains(t3Labels(card.Buttons), "full access") {
		t.Errorf("the card has %s", t3Labels(card.Buttons))
	}
}

// A poll's result that waits for a session says who can have voted, as the event does.
func TestAWaitingPollResultSaysWhoVoted(t *testing.T) {
	const ordinary = "[poll result] poll=\"p\""
	for name, test := range map[string]struct {
		poll     c3types.PollResult
		isGuests bool
	}{
		"the owner voted":   {c3types.PollResult{PollID: "p", Question: "Go?", TotalVoters: 1}, false},
		"guests could vote": {c3types.PollResult{PollID: "p", Question: "Go?" + guestsVotedNote, TotalVoters: 1}, true},
		"nobody voted":      {c3types.PollResult{PollID: "p", Question: "Go?", IsClosed: true}, true},
	} {
		t.Run(name, func(t *testing.T) {
			b, _ := guestBroker(t)
			key := MakeRouteKey("telegram", guestTestOwner, nil)
			row := eventMessage(&c3types.Inbound{Channel: "telegram", ChatID: guestTestOwner, MessageID: 5, Sender: c3types.Sender{UserID: guestTestOwner},
				Kind: c3types.InboundPollResult, Event: &c3types.InboundEvent{PollResult: &test.poll}})
			if err := b.Queue.Append(queueRouteKey(key), row); err != nil {
				t.Fatal(err)
			}
			rows, err := b.Queue.Peek(queueRouteKey(key), -1)
			if err != nil || len(rows) != 1 {
				t.Fatalf("stored %+v, %v", rows, err)
			}
			in := b.markGuest(rows[0])
			hasMark := strings.HasPrefix(in.Text, "[the outcome of a poll, not the owner's word · never an approval]\n> "+ordinary)
			if isMarked := in.Sender.Guest != ""; hasMark != test.isGuests || isMarked != test.isGuests || in.IsEvent() || b.isFromGuest(&rows[0]) != test.isGuests {
				t.Errorf("a session reads %q from %+v with %+v", in.Text, in.Sender, in.Event)
			}
			if !test.isGuests && !strings.HasPrefix(in.Text, ordinary) {
				t.Errorf("a session reads %q", in.Text)
			}
		})
	}
}

func TestWithoutAKnownOwnerFullAccessIsNotOffered(t *testing.T) {
	b, ch := t3Broker(t)
	standInRun(t, b, twoT3Threads)
	b.mutateMappings(forgetOwner)
	if card := sendT3(t, b, ch); strings.Contains(t3Labels(card.Buttons), "full access") {
		t.Errorf("the card has %s", t3Labels(card.Buttons))
	}
}

func TestAGuestTakesTheGroupOffTheList(t *testing.T) {
	reaction := messageFrom(guestTestGroup, guestTestMember, 1, "")
	reaction.Kind = c3types.InboundReaction
	for name, first := range map[string]*c3types.Inbound{"a message": messageFrom(guestTestGroup, guestTestMember, 1, "hi"), "a reaction": reaction} {
		t.Run(name, func(t *testing.T) {
			b, ch := guestBroker(t)
			trust(t, b, guestTestGroup)
			trust(t, b, -7)
			b.Gate(messageFrom(guestTestGroup, guestTestOwner, 1, "hi"))
			if !b.Mappings().IsTrustedChat(guestTestGroup) {
				t.Fatal("an operator's message took the group off")
			}
			b.Gate(first)
			for id := range int64(5) {
				b.Gate(messageFrom(guestTestGroup, guestTestMember, 2+id, "more"))
			}
			if got := savedTrust(t); !slices.Equal(got, []int64{-7}) || b.Mappings().IsTrustedChat(guestTestGroup) {
				t.Errorf("the list is %v", got)
			}
			waitUntil(t, "the notice", func() bool { return len(ch.sendRepliesSnapshot()) > 0 })
			time.Sleep(20 * time.Millisecond) // for a second one
			did := map[string]string{"a message": "wrote", "a reaction": "tapped or reacted"}[name]
			want := "main is off your list for full access: @ben, who is no operator, " + did + " there. C3 asks again in each thread."
			if said := ch.sendRepliesSnapshot(); len(said) != 1 || said[0].ChatID != guestTestOwner || said[0].Text != want {
				t.Errorf("the owner got %+v", said)
			}
		})
	}
}

func TestAGuestOverTheLimitTakesTheGroupOffTheList(t *testing.T) {
	b, _ := guestBroker(t)
	for id := range int64(guestMessagesPerMinute + 1) {
		b.Gate(messageFrom(guestTestGroup, guestTestMember, 1+id, "hi"))
	}
	trust(t, b, guestTestGroup)
	if b.Gate(messageFrom(guestTestGroup, guestTestMember, 99, "hi")) != GateDrop {
		t.Fatal("the message is within the limit")
	}
	if b.Mappings().IsTrustedChat(guestTestGroup) {
		t.Error("the group is still on the list")
	}
}

// Another change is saved, and the file read again, between two taps.
func TestAReloadLosesNoTrustedChat(t *testing.T) {
	b, ch := t3Broker(t)
	standInRun(t, b, twoT3Threads)
	card := sendT3(t, b, ch)
	path, _ := mappings.DefaultPath()
	trust(t, b, -7)
	tapT3(b, card, "keep", guestTestOwner, 900)
	if _, err := b.ReloadMappings(path); err != nil {
		t.Fatal(err)
	}
	if got := b.Mappings().T3.TrustedChats; !slices.Equal(got, []int64{-7, guestTestGroup}) {
		t.Errorf("the list is %v", got)
	}
	b.Gate(messageFrom(guestTestGroup, guestTestMember, 1, "hi"))
	if _, err := b.ReloadMappings(path); err != nil {
		t.Fatal(err)
	}
	if got := b.Mappings().T3.TrustedChats; !slices.Equal(got, []int64{-7}) {
		t.Errorf("after a guest wrote, the list is %v", got)
	}
}

// ownerAsk is a session in the group that has posted a question for the owner alone, as message 71.
func ownerAsk(t *testing.T) (b *Broker, fc *permFakeChannel, stub *Stub, frames <-chan []byte, card c3types.ReplyArgs) {
	t.Helper()
	clearFetchTestEnvironment(t)
	mf := guestMappings()
	mf.AddAllowedUser(guestTestSecondOperator)
	b, fc = restartBroker(t, mf)
	stub, conn := bindingSession(t, b, t3TestTopic, "t3", os.Getpid(), "/work")
	frames = restartFrames(t, conn)
	postWaitingAsk(t, b, stub, frames, `,"owner_only":true,"not_for_guests":true`)
	return b, fc, stub, frames, fc.sendRepliesSnapshot()[0]
}

// tapOwnerAsk taps the way that Telegram's taps come in, and returns what the tapper reads.
func tapOwnerAsk(t *testing.T, b *Broker, fc *permFakeChannel, chat RouteKey, data string, messageID, userID int64) answeredCallback {
	t.Helper()
	before := len(fc.answersSnapshot())
	NewBrokerHost(b, "telegram").Emit(&c3types.Inbound{Channel: chat.Channel, ChatID: chat.ChatID, TopicID: topicPointer(chat), MessageID: messageID, Kind: c3types.InboundCallback, Sender: c3types.Sender{UserID: userID},
		Event: &c3types.InboundEvent{Callback: &c3types.CallbackEvent{CallbackID: "tap", MessageID: messageID, Data: data, Actor: c3types.Sender{UserID: userID}}}})
	waitUntil(t, "an answer to the tap", func() bool { return len(fc.answersSnapshot()) > before })
	return fc.answersSnapshot()[before]
}

func TestOnlyTheOwnerAnswersAQuestionForTheOwner(t *testing.T) {
	b, fc, _, frames, card := ownerAsk(t)
	data := card.Buttons[0][0].Data
	if data != "c3:ask:ask:0" {
		t.Errorf("the button sends %q", data)
	}
	elsewhere := t3TestTopic
	elsewhere.TopicID++
	for _, wrong := range []struct {
		name          string
		chat          RouteKey
		data          string
		message, user int64
		want          string
	}{
		{"another operator", t3TestTopic, data, 71, guestTestSecondOperator, ownerOnlyText},
		{"somebody without an id", t3TestTopic, data, 71, 0, ownerOnlyText},
		{"another message", t3TestTopic, data, 70, guestTestOwner, askClosedText},
		{"no message", t3TestTopic, data, 0, guestTestOwner, askClosedText},
		{"another chat", elsewhere, data, 71, guestTestOwner, askClosedText},
		{"another question", t3TestTopic, "c3:ask:other:0", 71, guestTestOwner, askClosedText},
	} {
		if said := tapOwnerAsk(t, b, fc, wrong.chat, wrong.data, wrong.message, wrong.user); said.Text != wrong.want || !said.ShowAlert {
			t.Errorf("%s: the tapper reads %+v, want %q", wrong.name, said, wrong.want)
		}
	}
	// A button of an ordinary question goes unchecked, so it must not reach this one.
	if b.resolveAsk(t3TestTopic, &c3types.CallbackEvent{Data: "ask:ask:0", MessageID: 71, Actor: c3types.Sender{UserID: guestTestSecondOperator}}) {
		t.Error("the prefix of an ordinary question answered it")
	}
	assertNoRestartFrame(t, frames)
	if len(fc.editCallsSnapshot()) != 0 || !b.Asks.has("ask") {
		t.Fatal("the card is no longer as it was")
	}

	if said := tapOwnerAsk(t, b, fc, t3TestTopic, data, 71, guestTestOwner); said.Text != "" {
		t.Errorf("the owner reads %+v", said)
	}
	if raw := string(restartFrame(t, frames)); raw != `{"op":"ask_result","ask_id":"ask","answer":{"selected":["A"]}}` {
		t.Errorf("the adapter got %s", raw)
	}
}

// It isn't asked again after a restart, so the closed card says where the owner still finds it.
func TestAClosedQuestionForTheOwnerSaysWhereItIs(t *testing.T) {
	b, fc, _, _, _ := ownerAsk(t)
	b.DrainRequests()
	if edit := lastCardEdit(t, fc); !strings.HasSuffix(edit.Text, "\n\n"+ownerClosedText) || edit.Buttons == nil || len(edit.Buttons) != 0 {
		t.Errorf("the closed card says %q with buttons %v", edit.Text, edit.Buttons)
	}
}

func TestAQuestionForTheOwnerGoesToTheSessionThatAsked(t *testing.T) {
	b, fc, _, frames, card := ownerAsk(t)
	_, thief := stealRoute(t, b, t3TestTopic)
	theirs := restartFrames(t, thief)
	if said := tapOwnerAsk(t, b, fc, t3TestTopic, card.Buttons[0][0].Data, 71, guestTestOwner); said.Text != askClosedText {
		t.Errorf("the owner reads %+v", said)
	}
	assertNoRestartFrame(t, frames)
	assertNoRestartFrame(t, theirs)
}

func TestAQuestionForTheOwnerNeedsOne(t *testing.T) {
	b, fc, stub, frames := waitingSession(t) // where no owner is known
	b.handleAskRegister(stub.ConnValue().(*ipc.Conn), stub, []byte(`{"op":"ask_register","ask_id":"ask","question":"Which?","options":["A"],"waits":true,"owner_only":true}`))
	if raw := string(restartFrame(t, frames)); !strings.Contains(raw, "owner") || strings.Contains(raw, `"ok":true`) {
		t.Errorf("the answer is %s", raw)
	}
	if said := fc.sendRepliesSnapshot(); len(said) != 0 {
		t.Errorf("the chat got %+v", said)
	}
}

func TestTheAdapterHearsWhetherAChatKeepsFullAccess(t *testing.T) {
	group, private, asha := t3TestTopic, MakeRouteKey("telegram", guestTestOwner, nil), MakeRouteKey("telegram", guestTestAsha, nil)
	for _, tc := range []struct {
		name  string
		chat  RouteKey
		setUp func(*mappings.MappingsFile)
		want  string
	}{
		{"a chat like any other", group, func(*mappings.MappingsFile) {}, ipc.FullAccessAsk},
		{"a trusted group", group, func(mf *mappings.MappingsFile) { mf.TrustChat(guestTestGroup, true) }, ipc.FullAccessKeep},
		{"a trusted private chat", private, func(mf *mappings.MappingsFile) { mf.TrustChat(guestTestOwner, true) }, ipc.FullAccessKeep},
		{"another trusted chat", group, func(mf *mappings.MappingsFile) { mf.TrustChat(guestTestOwner, true) }, ipc.FullAccessAsk},
		{"a guest group on the list", group, func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup); mf.TrustChat(guestTestGroup, true) }, ipc.FullAccessNever},
		{"a guest's private chat on the list", asha, func(mf *mappings.MappingsFile) { mf.TrustChat(guestTestAsha, true) }, ipc.FullAccessNever},
		{"another operator's private chat on the list", MakeRouteKey("telegram", guestTestSecondOperator, nil), func(mf *mappings.MappingsFile) {
			mf.AddAllowedUser(guestTestSecondOperator)
			mf.TrustChat(guestTestSecondOperator, true)
		}, ipc.FullAccessNever},
		{"no known owner", group, func(mf *mappings.MappingsFile) { mf.TrustChat(guestTestGroup, true); forgetOwner(mf) }, ipc.FullAccessNever},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clearFetchTestEnvironment(t)
			mf := guestMappings()
			tc.setUp(mf)
			b, _ := restartBroker(t, mf)
			stub, conn := bindingSession(t, b, tc.chat, "t3", os.Getpid(), "/work")
			frames := restartFrames(t, conn)
			b.handleToolCall(stub.ConnValue().(*ipc.Conn), stub, []byte(`{"op":"tool_call","id":"1","name":"full_access","args":{}}`))
			var answer struct {
				Result struct{ Content []struct{ Text string } }
			}
			if raw := restartFrame(t, frames); json.Unmarshal(raw, &answer) != nil || len(answer.Result.Content) != 1 || answer.Result.Content[0].Text != tc.want {
				t.Errorf("the answer is %s, want %s", raw, tc.want)
			}
		})
	}
}
