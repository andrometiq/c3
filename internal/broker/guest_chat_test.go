package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

const guestTestSecondOperator int64 = 43

// guestChatBroker is guestBroker with a second operator and with the group
// paired as a guest group.
func guestChatBroker(t *testing.T) (*Broker, *fakeChannel) {
	t.Helper()
	b, ch := guestBroker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.AddGuestGroup(guestTestGroup)
		mf.AddAllowedUser(guestTestSecondOperator)
	})
	return b, ch
}

func askBrokerAboutGuests(t *testing.T, b *Broker, req ipc.GuestReq) ipc.GuestReply {
	t.Helper()
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	raw, _ := json.Marshal(req)
	go b.handleGuest(ipc.NewConn(server), raw)
	frame, err := ipc.NewConn(client).ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var reply ipc.GuestReply
	if err := json.Unmarshal(frame, &reply); err != nil {
		t.Fatal(err)
	}
	return reply
}

// tapCard taps a button of the last card sent, as the route worker would
// resolve it, and returns the card's text afterwards ("" when unchanged).
func tapCard(t *testing.T, b *Broker, ch *fakeChannel, button int, userID int64) string {
	t.Helper()
	replies, edits := ch.sendRepliesSnapshot(), len(ch.editCallsSnapshot())
	card := replies[len(replies)-1]
	if len(card.Buttons) <= button {
		t.Fatalf("the last message is no card: %+v", card)
	}
	b.resolveOwnerCard(MakeRouteKey("telegram", card.ChatID, card.TopicID),
		&c3types.CallbackEvent{CallbackID: "cb", MessageID: 900, Actor: c3types.Sender{UserID: userID}, Data: card.Buttons[button][0].Data})
	if calls := ch.editCallsSnapshot(); len(calls) > edits {
		return calls[len(calls)-1].Text
	}
	return ""
}

func codeOn(t *testing.T, card string) string {
	t.Helper()
	code := regexp.MustCompile(`\d{4}$`).FindString(card)
	if code == "" {
		t.Fatalf("no code on %q", card)
	}
	return code
}

func TestGuestAddWaitsForTheOwnersTapAndMakesOnlyAGuest(t *testing.T) {
	b, ch := guestChatBroker(t)
	if reply := askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "add", Name: "Mary  Ann"}); reply.Err != "" || regexp.MustCompile(`\d{4}`).MatchString(reply.Text) {
		t.Fatalf("reply = %+v", reply)
	}
	card := ch.sendRepliesSnapshot()[0]
	if card.ChatID != guestTestOwner || card.TopicID != nil || !strings.Contains(card.Text, "Mary Ann") {
		t.Fatalf("card = %+v", card)
	}
	const mary = 555
	for _, who := range []int64{guestTestSecondOperator, guestTestAsha, guestTestMember, 0} {
		if text := tapCard(t, b, ch, 0, who); text != "" || b.Pairing.AnyActive() {
			t.Fatalf("a tap by %d counted: %q", who, text)
		}
	}
	code := codeOn(t, tapCard(t, b, ch, 0, guestTestOwner))
	if tapCard(t, b, ch, 0, guestTestOwner) != "" {
		t.Fatal("one card allowed twice")
	}
	if b.Gate(messageFrom(mary, mary, 1, "hello")) != GateDrop || b.Gate(messageFrom(mary, mary, 2, code)) != GatePairConsumed {
		t.Fatal("the code did not pair")
	}
	saved, err := mappings.Read(mustDefaultPath(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range []*mappings.MappingsFile{b.Mappings(), saved} {
		if guest := mf.Guests["mary-ann"]; guest.Name != "Mary Ann" || guest.TelegramUserID != mary || mf.IsUserAllowed(mary) {
			t.Fatalf("guests = %+v, operators = %v", mf.Guests, mf.Allowlist.Users)
		}
	}
	waitUntil(t, "word to the owner", func() bool {
		replies := ch.sendRepliesSnapshot()
		last := replies[len(replies)-1]
		return last.ChatID == guestTestOwner && strings.Contains(last.Text, "Mary Ann is a guest now")
	})
	if in := messageFrom(mary, mary, 3, code); b.Gate(in) != GateAllow || in.Sender.Guest != "mary-ann" {
		t.Fatalf("Mary's next message: %+v", in.Sender)
	}
	if reply := askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "add", Name: "Mary Ann"}); reply.Err == "" {
		t.Fatal("a second Mary Ann took over the first")
	}
}

// The route worker hands the tap over, and only one on the card itself counts.
func TestOwnersTapReachesTheCard(t *testing.T) {
	b, ch := guestChatBroker(t)
	askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "add", Name: "Mary"})
	card := ch.sendRepliesSnapshot()[0]
	tap := func(chat, message int64) int {
		w := &RouteWorker{broker: b, key: MakeRouteKey("telegram", chat, nil)}
		actor := c3types.Sender{UserID: guestTestOwner}
		w.flushEvent(context.Background(), &c3types.Inbound{Channel: "telegram", ChatID: chat, Kind: c3types.InboundCallback, Sender: actor,
			Event: &c3types.InboundEvent{Callback: &c3types.CallbackEvent{CallbackID: "cb", MessageID: message, Actor: actor, Data: card.Buttons[0][0].Data}}})
		return len(ch.editCallsSnapshot())
	}
	if tap(guestTestOwner, 901) != 0 || tap(guestTestGroup, 900) != 0 {
		t.Fatal("a tap on another message settled the card")
	}
	if tap(guestTestOwner, 900) != 1 {
		t.Fatal("the tap on the card did not count")
	}
}

func TestTwoCardsForOneGuestGiveOneCodeThatWorks(t *testing.T) {
	b, ch := guestChatBroker(t)
	var data []string
	for range 2 {
		askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "add", Name: "Mary"})
		replies := ch.sendRepliesSnapshot()
		data = append(data, replies[len(replies)-1].Buttons[0][0].Data)
	}
	allow := func(i int) string {
		b.resolveOwnerCard(MakeRouteKey("telegram", guestTestOwner, nil),
			&c3types.CallbackEvent{CallbackID: "cb", MessageID: 900, Actor: c3types.Sender{UserID: guestTestOwner}, Data: data[i]})
		edits := ch.editCallsSnapshot()
		return edits[len(edits)-1].Text
	}
	if b.Gate(messageFrom(601, 601, 1, codeOn(t, allow(0)))) != GatePairConsumed {
		t.Fatal("the first card's code did not pair")
	}
	if text := allow(1); !strings.Contains(text, "there is a guest \"mary\" already") || b.Pairing.AnyActive() {
		t.Fatalf("the second card gave a code nobody can use: %q", text)
	}
}

func TestANameTakenBeforeTheCodeCameIsToldToTheOwner(t *testing.T) {
	b, ch := guestChatBroker(t)
	code, err := b.Pairing.StartGuest("asha", "Asha") // a guest already, by hand
	if err != nil {
		t.Fatal(err)
	}
	b.Gate(messageFrom(601, 601, 1, code))
	waitUntil(t, "word to the owner", func() bool { return len(ch.sendRepliesSnapshot()) == 1 })
	if reply := ch.sendRepliesSnapshot()[0]; reply.ChatID != guestTestOwner || !strings.Contains(reply.Text, "NOT added") || b.Mappings().Guests["asha"].TelegramUserID != guestTestAsha {
		t.Fatalf("told %+v, guests %+v", reply, b.Mappings().Guests)
	}
}

func TestRemovingAGuestSaysWhatStillWorks(t *testing.T) {
	b, _ := guestBroker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.Guests["Ravi"] = mappings.Guest{Name: "Ravi", TelegramUserID: 555} // a key written by hand
	})
	if reply := askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "add", Name: "ravi"}); reply.Err == "" {
		t.Fatal("a second ravi beside Ravi")
	}
	for name, key := range map[string]string{"asha": "asha", "ravi": "Ravi"} {
		reply := askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "remove", Name: name})
		for _, part := range []string{"Removed " + key, "main", "can still write", "without a name", "in Telegram"} {
			if !strings.Contains(reply.Text, part) {
				t.Errorf("the answer doesn't say %q: %+v", part, reply)
			}
		}
	}
	if b.Gate(messageFrom(guestTestGroup, guestTestAsha, 1, "hi")) != GateAllow {
		t.Fatal("the answer is wrong: they can't write in the group")
	}
	if guests := b.Mappings().Guests; len(guests) != 0 {
		t.Fatalf("still there: %+v", guests)
	}
	if reply := askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "remove", Name: "-100"}); reply.Err == "" {
		t.Fatal("an ordinary group counted as a guest group")
	}
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.AddGuestGroup(guestTestGroup)
		mf.Guests["asha"] = mappings.Guest{Name: "Asha", TelegramUserID: guestTestAsha}
	})
	if reply := askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "remove", Name: "-100"}); reply.Text != "Removed -100. C3 no longer reads that group." {
		t.Fatalf("group: %+v", reply)
	}
	if reply := askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "remove", Name: "asha"}); reply.Text != "Removed asha." {
		t.Fatalf("without a paired group: %+v", reply)
	}
}

func TestARemovedGuestsChatHearsNothingMore(t *testing.T) {
	b, ch := guestBroker(t)
	key := MakeRouteKey("telegram", guestTestAsha, nil)
	in := messageFrom(guestTestAsha, guestTestAsha, 1, "hi")
	b.Gate(in)
	if err := b.Queue.Append(queueRouteKey(key), in); err != nil {
		t.Fatal(err)
	}
	if _, err := b.removeGuest("asha"); err != nil {
		t.Fatal(err)
	}
	b.evaluateNotices(key, true)
	settleNotice(t, b, key)
	if replies := ch.sendRepliesSnapshot(); len(replies) != 0 {
		t.Fatalf("told %+v", replies)
	}
}

func TestWhatNobodyWroteIsNotAnsweredInAGuestChat(t *testing.T) {
	upload := messageFrom(guestTestGroup, guestTestOwner, 0, "Uploaded: 1 file")
	upload.Attachments = []c3types.Attachment{{Kind: "document", FileID: "up-" + strings.Repeat("a", 32)}}
	poll := eventMessage(&c3types.Inbound{Channel: "telegram", ChatID: guestTestGroup, MessageID: 5, Kind: c3types.InboundPollResult,
		Event: &c3types.InboundEvent{PollResult: &c3types.PollResult{PollID: "p", IsClosed: true}}})
	for name, in := range map[string]*c3types.Inbound{"an upload": upload, "a poll's result": poll} {
		t.Run(name, func(t *testing.T) {
			b, ch := guestChatBroker(t)
			key := MakeRouteKey("telegram", guestTestGroup, nil)
			if err := b.Queue.Append(queueRouteKey(key), in); err != nil {
				t.Fatal(err)
			}
			b.evaluateNotices(key, true)
			settleNotice(t, b, key)
			if replies := ch.sendRepliesSnapshot(); len(replies) != 0 {
				t.Fatalf("nobody wrote there, and C3 said %+v", replies)
			}
		})
	}
}

func TestCommandAnswersOfAGuestChatGoToTheOwner(t *testing.T) {
	b, ch := guestChatBroker(t)
	waiting := inboundOn(guestTestGroup, ptrI64Val(281), 1, "x")
	if err := b.Queue.Append(queueRouteKey(MakeRouteKey("telegram", guestTestGroup, ptrI64Val(281))), waiting); err != nil {
		t.Fatal(err)
	}
	host := NewBrokerHost(b, "telegram")
	for _, topic := range []*int64{ptrI64Val(281), nil} {
		for _, text := range []string{"/status", "/queue", "/queue c3", "/queue nosuch", "/drain", "/drain c3 1"} { // the last one moves it, in the second round
			before := len(ch.sendRepliesSnapshot())
			in := messageFrom(guestTestGroup, guestTestSecondOperator, 1, text)
			in.TopicID = topic
			if reply, isHandled := host.HandleCommand(in); !isHandled || reply != "" { // the channel would send it in the chat
				t.Errorf("%q answered in the guest chat: %q, %v", text, reply, isHandled)
				continue
			}
			waitUntil(t, text+" answered to the owner", func() bool {
				return slices.ContainsFunc(ch.sendRepliesSnapshot()[before:], func(reply c3types.ReplyArgs) bool {
					return reply.ChatID == guestTestOwner && reply.TopicID == nil && strings.HasPrefix(reply.Text, "About guest group main")
				})
			})
		}
	}
	for _, reply := range ch.sendRepliesSnapshot() {
		if reply.ChatID != guestTestOwner && reply.Text != guestHeldText {
			t.Errorf("the guest chat read %q", reply.Text)
		}
	}
}

func TestAnOperatorWhoIsAlsoAGuestKeepsAnOwnersChat(t *testing.T) {
	b, _ := guestChatBroker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.Guests["second"] = mappings.Guest{Name: "Second", TelegramUserID: guestTestSecondOperator}
	})
	if b.isGuestChat(MakeRouteKey("telegram", guestTestSecondOperator, nil)) || !b.isGuestChat(MakeRouteKey("telegram", guestTestAsha, nil)) {
		t.Fatal("whose chat is a guest's is wrong")
	}
	if in := messageFrom(guestTestSecondOperator, guestTestSecondOperator, 1, "hi"); b.Gate(in) != GateAllow || in.Sender.Guest != "" {
		t.Fatalf("gated as a guest: %+v", in.Sender)
	}
}

func TestTheGuestChatsVoiceNoteSaysNothingOfTheQueue(t *testing.T) {
	b, ch := guestBroker(t)
	rc := &heldReadbackRecorder{readbackRecorderChannel: &readbackRecorderChannel{fakeChannel: ch}}
	b.chMu.Lock()
	b.channels["telegram"] = &channelRegistration{Channel: rc}
	b.chMu.Unlock()
	key := MakeRouteKey("telegram", guestTestGroup, nil)
	if err := b.Queue.Append(queueRouteKey(key), messageFrom(guestTestGroup, guestTestAsha, 1, "hi")); err != nil {
		t.Fatal(err)
	}
	w := &RouteWorker{key: key, broker: b}
	w.echoReadback(messageFrom(guestTestGroup, guestTestAsha, 1, ""), "hello", "")
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
	w.echoReadback(messageFrom(guestTestGroup, guestTestAsha, 1, ""), "hello", "")
	if fmt.Sprint(rc.counts) != "[1 0]" {
		t.Fatalf("held counts in the ordinary and the guest group = %v", rc.counts)
	}
}

func TestAnOwnerWithoutAnEntryIsToldHeCountsAsAnOutsider(t *testing.T) {
	b, _ := guestBroker(t)
	stub := &Stub{CLI: "claude", ConnID: 1}
	notice := func(chatID int64) string {
		return b.withRouteSet(stub, ipc.AttachedMsg{OK: true, Channel: "telegram", ChatID: chatID}).Notice
	}
	var logged protoLogBuf
	defer log.SetOutput(log.Writer())
	log.SetOutput(&logged)
	if b.AutoStartDMPairingIfEmpty(); notice(guestTestGroup) != "" || strings.Contains(logged.String(), noOperatorText) {
		t.Fatal("told although there is an operator")
	}
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.Allowlist.Users = nil })
	if got := notice(guestTestGroup); got != noOperatorText {
		t.Fatalf("attach says %q", got)
	}
	if b.AutoStartDMPairingIfEmpty(); strings.Count(logged.String(), noOperatorText) != 1 {
		t.Fatalf("the start logged %s", logged.String())
	}
}

func TestGuestCardsNoAndAStaleTapGiveNothing(t *testing.T) {
	b, ch := guestChatBroker(t)
	askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "add", Name: "Mary"})
	if text := tapCard(t, b, ch, 1, guestTestOwner); !strings.HasSuffix(text, "❌ Not allowed") || b.Pairing.AnyActive() {
		t.Fatalf("after No: %q", text)
	}
	askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "add", Name: "Mary"})
	for _, card := range b.ownerCards.m {
		card.expireAt = time.Now().Add(-time.Second)
	}
	if text := tapCard(t, b, ch, 0, guestTestOwner); text != "" || b.Pairing.AnyActive() {
		t.Fatalf("an old card still allowed: %q", text)
	}
}

func TestGuestGroupPairing(t *testing.T) {
	b, ch := guestBroker(t)
	const newGroup = -300
	code := codeOn(t, askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "group", ChatID: newGroup}).Text)
	if b.Mappings().IsGroupAllowed(newGroup) || b.Gate(messageFrom(newGroup, guestTestOwner, 1, code)) != GatePairConsumed {
		t.Fatal("the code did not pair the group")
	}
	if mf := b.Mappings(); !mf.IsGroupAllowed(newGroup) || !mf.IsGuestGroup(newGroup) || mf.IsUserAllowed(guestTestMember) {
		t.Fatalf("allowlist = %+v", mf.Allowlist)
	}

	waitUntil(t, "the line to the owner", func() bool { return len(ch.sendRepliesSnapshot()) == 1 })

	// A group paired before has no code to wait for, so the owner is asked, and
	// pairing it again the ordinary way doesn't bring the prompts back.
	askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "group", ChatID: guestTestGroup})
	if b.Mappings().IsGuestGroup(guestTestGroup) {
		t.Fatal("a guest group before the owner's tap")
	}
	tapCard(t, b, ch, 0, guestTestOwner)
	b.acceptGroupPair(guestTestGroup, false, "")
	if !b.Mappings().IsGuestGroup(guestTestGroup) {
		t.Fatal("the paired group is no guest group")
	}

	if reply := askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "list"}); reply.Text != "asha: Asha, Telegram id 123\n-300: guest group -300\n-100: guest group main" {
		t.Fatalf("list = %+v", reply)
	}
	for _, name := range []string{"Asha", "-300"} {
		if reply := askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "remove", Name: name}); reply.Err != "" {
			t.Fatal(reply.Err)
		}
	}
	if b.Gate(messageFrom(newGroup, guestTestOwner, 9, "hi")) != GateDrop || b.Gate(messageFrom(guestTestAsha, guestTestAsha, 9, "hi")) != GateDrop {
		t.Fatal("removed, and still let in")
	}
	if reply := askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "remove", Name: "nobody"}); reply.Err == "" {
		t.Fatal("removing nobody said it worked")
	}
}

func TestGuestCodeAndOperatorCodeStayApart(t *testing.T) {
	b, _ := guestBroker(t)
	guestCode, err := b.Pairing.StartGuest("mary", "Mary")
	if err != nil {
		t.Fatal(err)
	}
	if !b.Pairing.AnyActive() {
		t.Fatal("a guest's open code is not known as one")
	}
	dmCode, err := b.Pairing.StartDM()
	if err != nil {
		t.Fatal(err)
	}
	b.Gate(messageFrom(601, 601, 1, dmCode))
	b.Gate(messageFrom(602, 602, 2, guestCode))
	if mf := b.Mappings(); !mf.IsUserAllowed(601) || mf.IsUserAllowed(602) || mf.Guests["mary"].TelegramUserID != 602 {
		t.Fatalf("operators %v, guests %v", mf.Allowlist.Users, mf.Guests)
	}

	code, err := b.Pairing.StartGuest("eve", "Eve")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < pairMaxWrongCodes; i++ {
		b.Gate(messageFrom(700, 700, int64(i), fmt.Sprintf("%04d", (atoiCode(t, code)+1+i)%10000)))
	}
	if b.Gate(messageFrom(700, 700, 99, code)) != GateDrop {
		t.Fatal("the code still works after too many wrong ones")
	}
}

func TestNoTwoPrivateCodesAreTheSame(t *testing.T) {
	p := newPairingState()
	drawn := []string{"1111", "1111", "2222", "2222", "1111", "3333"}
	p.draw = func() (string, error) {
		code := drawn[0]
		drawn = drawn[1:]
		return code, nil
	}
	guests, _ := p.StartGuest("mary", "Mary")
	operators, _ := p.StartDM()
	second, _ := p.StartGuest("eve", "Eve")
	if guests != "1111" || operators != "2222" || second != "3333" {
		t.Fatalf("codes %s, %s and %s: one code would make its sender either of two people", guests, operators, second)
	}
}

func atoiCode(t *testing.T, code string) (n int) {
	t.Helper()
	if _, err := fmt.Sscanf(code, "%d", &n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestGuestGrantsNeedAKnownOwner(t *testing.T) {
	for name, forget := range map[string]func(*mappings.MappingsFile){
		"no master_user_id": func(mf *mappings.MappingsFile) {
			telegram := mf.Channels["telegram"]
			telegram.MasterUserID = 0
			mf.Channels["telegram"] = telegram
		},
		"the owner is no operator": func(mf *mappings.MappingsFile) { mf.Allowlist.Users = []int64{guestTestSecondOperator} },
	} {
		b, ch := guestChatBroker(t)
		b.mutateMappings(forget)
		for _, req := range []ipc.GuestReq{{Action: "add", Name: "Mary"}, {Action: "group", ChatID: -300}} {
			if reply := askBrokerAboutGuests(t, b, req); !strings.Contains(reply.Err, "master_user_id") {
				t.Errorf("%s, %s: %+v", name, req.Action, reply)
			}
		}
		stub, _ := liveHolderFrames(t, b, MakeRouteKey("telegram", guestTestGroup, nil))
		stub.AddRoute(MakeRouteKey("telegram", guestTestGroup, nil))
		b.handlePermissionRequest(nil, stub, []byte(`{"request_id":"abcde","tool_name":"Bash","preview":"ls"}`))
		b.notifyAttachedTopics("updated")
		if replies := ch.sendRepliesSnapshot(); len(replies) != 0 {
			t.Errorf("%s: sent %+v", name, replies)
		}
	}
}

func startPairing(t *testing.T, b *Broker, req ipc.PairModeStartReq) (reply ipc.PairModeReplyMsg) {
	t.Helper()
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	raw, _ := json.Marshal(req)
	go b.handlePairModeStart(ipc.NewConn(server), raw)
	frame, err := ipc.NewConn(client).ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(frame, &reply); err != nil {
		t.Fatal(err)
	}
	return reply
}

func TestPairingAnOperatorAsksAKnownOwnerFirst(t *testing.T) {
	b, ch := guestChatBroker(t)
	const newcomer = 601
	var code string
	logged := captureLog(t, func() {
		reply := startPairing(t, b, ipc.PairModeStartReq{Target: "dm"})
		if !reply.OK || reply.Code != "" || !strings.Contains(reply.Text, "Asked the owner") || b.Pairing.AnyActive() {
			t.Fatalf("before the tap: %+v", reply)
		}
		card := ch.sendRepliesSnapshot()[0]
		if card.ChatID != guestTestOwner || !strings.Contains(card.Text, "operator") || !strings.Contains(card.Text, "guest remove") {
			t.Fatalf("card = %+v", card)
		}
		if text := tapCard(t, b, ch, 0, guestTestSecondOperator); text != "" || b.Pairing.AnyActive() {
			t.Fatalf("another operator's tap counted: %q", text)
		}
		code = codeOn(t, tapCard(t, b, ch, 0, guestTestOwner))
	})
	if strings.Contains(logged, code) {
		t.Fatal("the code is in the log, where any local agent reads it")
	}
	if b.Gate(messageFrom(newcomer, newcomer, 1, code)) != GatePairConsumed || !b.Mappings().IsUserAllowed(newcomer) {
		t.Fatal("the code did not make an operator")
	}

	startPairing(t, b, ipc.PairModeStartReq{Target: "dm"})
	if text := tapCard(t, b, ch, 1, guestTestOwner); !strings.HasSuffix(text, "❌ Not allowed") || b.Pairing.AnyActive() {
		t.Fatalf("after No: %q", text)
	}

	sent := len(ch.sendRepliesSnapshot())
	if reply := startPairing(t, b, ipc.PairModeStartReq{Target: "group", ChatID: -300}); !reply.OK || len(reply.Code) != 4 || len(ch.sendRepliesSnapshot()) != sent {
		t.Fatalf("an ordinary group: %+v", reply)
	}
}

func forgetOwner(mf *mappings.MappingsFile) {
	telegram := mf.Channels["telegram"]
	telegram.MasterUserID = 0
	mf.Channels["telegram"] = telegram
}

func TestPairingAnOperatorIsRefusedWhileNobodyCanAllowIt(t *testing.T) {
	for name, forget := range map[string]func(*mappings.MappingsFile){
		"no master_user_id":        forgetOwner,
		"the owner is no operator": func(mf *mappings.MappingsFile) { mf.Allowlist.Users = []int64{guestTestSecondOperator} },
	} {
		b, ch := guestBroker(t)
		b.mutateMappings(forget)
		reply := startPairing(t, b, ipc.PairModeStartReq{Target: "dm"})
		if reply.OK || reply.Code != "" || !strings.Contains(reply.Err, "c3-broker setup pair dm") || b.Pairing.AnyActive() || len(ch.sendRepliesSnapshot()) != 0 {
			t.Errorf("%s: %+v", name, reply)
		}
	}
}

func TestTheFirstOperatorPairedIsTheOwner(t *testing.T) {
	b, ch := guestBroker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		forgetOwner(mf)
		mf.Allowlist.Users = nil
	})
	reply := startPairing(t, b, ipc.PairModeStartReq{Target: "dm"})
	if !reply.OK || reply.Text != "" || len(ch.sendRepliesSnapshot()) != 0 {
		t.Fatalf("first setup: %+v", reply)
	}
	if b.Gate(messageFrom(601, 601, 1, reply.Code)) != GatePairConsumed {
		t.Fatal("the code did not pair")
	}
	path, err := mappings.DefaultPath()
	if err != nil {
		t.Fatal(err)
	}
	saved, err := mappings.Read(path)
	if err != nil {
		t.Fatal(err)
	}
	for where, mf := range map[string]*mappings.MappingsFile{"running": b.Mappings(), "saved": saved} {
		if owner, isKnown := mf.Owner(); !isKnown || owner != 601 {
			t.Errorf("%s: owner %d, %v", where, owner, isKnown)
		}
	}

	startPairing(t, b, ipc.PairModeStartReq{Target: "dm"})
	waitUntil(t, "the card", func() bool { return len(ch.sendRepliesSnapshot()) == 1 })
	b.Gate(messageFrom(602, 602, 2, codeOn(t, tapCard(t, b, ch, 0, 601))))
	if owner, _ := b.Mappings().Owner(); !b.Mappings().IsUserAllowed(602) || owner != 601 {
		t.Errorf("after a second pairing the owner is %d", owner)
	}
}

func TestALaterOperatorIsNotTheOwner(t *testing.T) { // the owner allowed the code, then the config lost them
	b, _ := guestChatBroker(t)
	code, err := b.Pairing.StartDM()
	if err != nil {
		t.Fatal(err)
	}
	b.mutateMappings(forgetOwner)
	b.Gate(messageFrom(601, 601, 1, code))
	if mf := b.Mappings(); !mf.IsUserAllowed(601) || mf.Channels["telegram"].MasterUserID != 0 {
		t.Errorf("operators %v, owner %d", mf.Allowlist.Users, mf.Channels["telegram"].MasterUserID)
	}
}

func TestPairingLeavesANamedOwnerAlone(t *testing.T) { // the allowlist was lost, not the owner
	b, _ := guestBroker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.Allowlist.Users = nil })
	b.Gate(messageFrom(601, 601, 1, startPairing(t, b, ipc.PairModeStartReq{Target: "dm"}).Code))
	if mf := b.Mappings(); !mf.IsUserAllowed(601) || mf.Channels["telegram"].MasterUserID != guestTestOwner {
		t.Errorf("operators %v, owner %d", mf.Allowlist.Users, mf.Channels["telegram"].MasterUserID)
	}
}

func TestPairingAnOperatorWithoutAWayToAskGivesNoCode(t *testing.T) {
	b, _ := guestBroker(t)
	b.chMu.Lock()
	delete(b.channels, "telegram")
	b.chMu.Unlock()
	if reply := startPairing(t, b, ipc.PairModeStartReq{Target: "dm"}); reply.OK || reply.Err == "" || reply.Code != "" || b.Pairing.AnyActive() {
		t.Fatalf("reply = %+v", reply)
	}
}

func TestPermissionPromptOfAGuestChatGoesToTheOwner(t *testing.T) {
	b, ch := guestChatBroker(t)
	key, owners := MakeRouteKey("telegram", guestTestGroup, ptrI64Val(281)), MakeRouteKey("telegram", guestTestOwner, nil)
	client, server := net.Pipe()
	t.Cleanup(func() { client.Close(); server.Close() })
	stub := &Stub{CLI: "claude", PID: 1, CWD: "/work/guests", ConnID: 1, Conn: ipc.NewConn(server)}
	b.Routes.Claim(key, stub)
	stub.AddRoute(key)
	verdicts := make(chan ipc.PermissionVerdictMsg, 1)
	go func() {
		var verdict ipc.PermissionVerdictMsg
		if raw, err := ipc.NewConn(client).ReadFrame(); err == nil && json.Unmarshal(raw, &verdict) == nil {
			verdicts <- verdict
		}
	}()

	b.handlePermissionRequest(nil, stub, []byte(`{"request_id":"abcde","tool_name":"Bash","preview":"rm -r build"}`))
	replies := ch.sendRepliesSnapshot()
	if len(replies) != 1 || replies[0].ChatID != guestTestOwner || replies[0].TopicID != nil || len(replies[0].Buttons) == 0 {
		t.Fatalf("prompt = %+v", replies)
	}
	for _, part := range []string{"guest group main › c3", "claude in /work/guests", "rm -r build"} {
		if !strings.Contains(replies[0].Text, part) {
			t.Errorf("the prompt doesn't say %q: %q", part, replies[0].Text)
		}
	}
	tap := func(route RouteKey, actor int64) bool {
		return b.resolvePerm(route, &c3types.CallbackEvent{CallbackID: "cb", MessageID: 900, Actor: c3types.Sender{UserID: actor}, Data: "perm:allow:abcde"})
	}
	if tap(key, guestTestAsha) || tap(owners, guestTestAsha) || tap(key, guestTestOwner) {
		t.Fatal("a tap by a guest, or in the guest chat, counted")
	}
	if !tap(owners, guestTestOwner) {
		t.Fatal("the owner's tap did not count")
	}
	select {
	case verdict := <-verdicts:
		if verdict.RequestID != "abcde" || verdict.Behavior != "allow" {
			t.Fatalf("verdict = %+v", verdict)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the session got no verdict")
	}
	if edits := ch.editCallsSnapshot(); len(edits) != 1 || edits[0].ChatID != guestTestOwner {
		t.Fatalf("edits = %+v", edits)
	}
}

func TestGuestChatNoticesGoToTheOwner(t *testing.T) {
	b, ch := guestChatBroker(t)
	key := MakeRouteKey("telegram", guestTestGroup, ptrI64Val(281))
	stub, _ := liveHolderFrames(t, b, key)
	stub.AddRoute(key)
	stub.MarkRouteConfirmed(key)
	stub.CLI, stub.CWD = "claude", "/work/guests"
	w := &RouteWorker{key: key, broker: b}
	for name, send := range map[string]func(){
		"welcome":       func() { b.sendWelcome(stub, key, "c3") },
		"recovered":     func() { b.sendRecoverWelcome(stub, key, "c3", 2) },
		"update":        func() { b.notifyAttachedTopics("updated") },
		"restart":       func() { b.renderRestartNotice(restartNotice{kind: "permission", route: key, text: "restarting"}) },
		"session alert": func() { b.handleSessionAlert(stub, []byte(`{"message":"low disk"}`)) },
		"storage":       func() { w.noteStorageFailure("storage error") },
		"oversize":      func() { w.notifyOversizeSetAside(1) },
	} {
		before := len(ch.sendRepliesSnapshot())
		send()
		waitUntil(t, name, func() bool { return len(ch.sendRepliesSnapshot()) > before })
		hasOwner, isConnectedSaid := false, false
		for _, reply := range ch.sendRepliesSnapshot()[before:] {
			hasOwner = hasOwner || reply.ChatID == guestTestOwner && strings.Contains(reply.Text, "guest group main › c3")
			if isWarning := name == "session alert" || name == "storage" || name == "oversize"; isWarning != (reply.Notice == c3types.NoticeWarning) {
				t.Errorf("%s: the notice's kind = %q", name, reply.Notice)
			}
			if reply.ChatID != guestTestOwner && reply.Text != guestConnectedText {
				t.Errorf("%s: a guest chat was told %q", name, reply.Text)
			}
			isConnectedSaid = isConnectedSaid || reply.ChatID == guestTestGroup && reply.Text == guestConnectedText
		}
		if !hasOwner {
			t.Errorf("%s: the owner was not told", name)
		}
		if isConnectedSaid != (name == "welcome" || name == "recovered") {
			t.Errorf("%s: the guest chat read \"Connected.\": %v", name, isConnectedSaid)
		}
	}
}

func TestAGuestChatsUntoldNoticeLogsNoWords(t *testing.T) {
	b, ch := guestChatBroker(t)
	b.mutateMappings(forgetOwner)
	logged := captureLog(t, func() {
		if _, err := b.sendNotice(c3types.ReplyArgs{Channel: "telegram", ChatID: guestTestGroup, TopicID: ptrI64Val(281), Text: "secret words"}); err != nil {
			t.Fatal(err)
		}
	})
	if len(ch.sendRepliesSnapshot()) != 0 || !strings.Contains(logged, "no owner to tell") || !strings.Contains(logged, "len=12") || strings.Contains(logged, "secret words") {
		t.Fatalf("sent %+v, log = %q", ch.sendRepliesSnapshot(), logged)
	}
}

// The log says what the owner answered to, not what the card said.
func TestAnOwnersAnswerIsLoggedWithoutTheCardsWords(t *testing.T) {
	b, ch := guestChatBroker(t)
	if reply := askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "add", Name: "Mary Ann"}); reply.Err != "" {
		t.Fatal(reply.Err)
	}
	logged := captureLog(t, func() { tapCard(t, b, ch, 0, guestTestOwner) })
	if !strings.Contains(logged, "owner card: allow by the owner: guest mary-ann") || strings.Contains(logged, "write to this bot") {
		t.Fatalf("log = %q", logged)
	}
}

// What the adapter for T3 sends by itself.
func TestT3sLinesInAGuestChat(t *testing.T) {
	b, ch := guestChatBroker(t)
	about := "About guest group main › c3:\n"
	for _, test := range []struct {
		chat, wantChat int64
		tool           string
		args           map[string]any
		want           string // empty: nothing is sent
	}{
		{guestTestGroup, guestTestOwner, "notice", map[string]any{"text": "The turn failed."}, about + "The turn failed."},
		{guestTestOwner, guestTestOwner, "notice", map[string]any{"text": "The turn failed."}, "The turn failed."},
		{guestTestGroup, guestTestGroup, "reply", map[string]any{"text": "42"}, "42"},
		{guestTestGroup, guestTestGroup, "reply", map[string]any{"text": "42", "media": []any{map[string]any{"kind": "photo", "url": "https://example.com/x"}}, "for_guests": "It stayed."}, "It stayed."},
		{guestTestGroup, 0, "reply", map[string]any{"text": "42", "for_guests": ""}, ""},
		{guestTestOwner, guestTestOwner, "reply", map[string]any{"text": "42", "for_guests": "It stayed."}, "42"},
		{guestTestGroup, 0, "reply", map[string]any{"text": "42", "not_for_guests": true}, ""},
		{guestTestOwner, guestTestOwner, "reply", map[string]any{"text": "42", "not_for_guests": true}, "42"},
	} {
		var topic *int64
		if test.chat == guestTestGroup {
			topic = ptrI64Val(281)
		}
		w := &RouteWorker{key: MakeRouteKey("telegram", test.chat, topic), broker: b}
		before, result := len(ch.sendRepliesSnapshot()), make(chan OutboundResult, 1)
		w.dispatchOutbound(context.Background(), &OutboundJob{Tool: test.tool, Args: test.args, ResultCh: result})
		if err := (<-result).Err; (err != nil) != (test.args["not_for_guests"] != nil && test.want == "") {
			t.Errorf("%s %v: %v", test.tool, test.args, err)
		}
		sent := ch.sendRepliesSnapshot()[before:]
		if test.want == "" && len(sent) == 0 {
			continue
		}
		if len(sent) != 1 || sent[0].ChatID != test.wantChat || sent[0].Text != test.want || len(sent[0].Media) != 0 {
			t.Errorf("%s %v: sent %+v", test.tool, test.args, sent)
		}
	}
}

// The welcome of a session that is not live yet is edited once it is; in a guest
// chat that message is in another chat.
func TestNoEditIsPlannedForAGuestChatsWelcome(t *testing.T) {
	for _, isGuests := range []bool{false, true} {
		b, _ := guestBroker(t)
		if isGuests {
			b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
		}
		key := MakeRouteKey("telegram", guestTestGroup, nil)
		stub, _ := liveHolderFrames(t, b, key)
		stub.AddRoute(key)
		stub.SetRenderRoute(ipc.RenderQueueOnly, "test", false)
		b.sendRecoverWelcome(stub, key, "main", 0)
		if (stub.recoverWelcome == nil) != isGuests {
			t.Errorf("guest group %v: planned edit = %+v", isGuests, stub.recoverWelcome)
		}
	}
}

func TestGuestChatHeldNotice(t *testing.T) {
	for _, isGuests := range []bool{true, false} {
		b, ch := guestBroker(t)
		if isGuests {
			b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
		}
		key := MakeRouteKey("telegram", guestTestGroup, nil)
		if err := b.Queue.Append(queueRouteKey(key), messageFrom(guestTestGroup, guestTestAsha, 1, "hi")); err != nil {
			t.Fatal(err)
		}
		b.evaluateNotices(key, true)
		if reply := waitNoticeReplies(t, ch, 1)[0]; reply.ChatID != guestTestGroup || (reply.Text == guestHeldText) != isGuests {
			t.Errorf("guest group %v: %+v", isGuests, reply)
		}
	}
}

func TestAttachResultOfAGuestChatNamesTheGuests(t *testing.T) {
	b, _ := guestChatBroker(t)
	stub := &Stub{CLI: "claude", ConnID: 1}
	for chatID, want := range map[int64][]string{
		guestTestGroup: {"guest chat", "Asha", "permission prompts on"},
		guestTestAsha:  {"guest chat", "Asha"},
		guestTestOwner: nil, -200: nil,
	} {
		notice := b.withRouteSet(stub, ipc.AttachedMsg{OK: true, Channel: "telegram", ChatID: chatID}).Notice
		if (notice == "") != (want == nil) || slices.ContainsFunc(want, func(part string) bool { return !strings.Contains(notice, part) }) {
			t.Errorf("chat %d: notice %q, want %q in it", chatID, notice, want)
		}
	}
}

func TestBoardLinesAreNotMirroredToAGuestChat(t *testing.T) {
	b, _ := guestBroker(t)
	board, group := RouteKey{Channel: "board", ChatID: 5}, MakeRouteKey("telegram", guestTestGroup, nil)
	stub, _ := liveHolderFrames(t, b, group)
	b.Routes.Claim(board, stub)
	for _, key := range []RouteKey{board, group} {
		stub.AddRoute(key)
		stub.MarkRouteConfirmed(key)
	}
	if _, ok := b.boardMirrorTelegramRoute(board); !ok {
		t.Fatal("an ordinary group gets no mirror; the test shows nothing")
	}
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
	if key, ok := b.boardMirrorTelegramRoute(board); ok {
		t.Fatalf("the owner's board lines go to %+v", key)
	}
}

func mustDefaultPath(t *testing.T) string {
	t.Helper()
	path, err := mappings.DefaultPath()
	if err != nil {
		t.Fatal(err)
	}
	return path
}

// While there is no operator a code is given without asking anybody. It must
// not outlive that.
func TestAReloadThatBringsAnOperatorEndsTheOpenCode(t *testing.T) {
	b, ch := guestChatBroker(t)
	withOwner := b.Mappings()
	withoutOwner := withOwner.Clone()
	withoutOwner.Allowlist.Users = nil
	withOperator := withoutOwner.Clone()
	withOperator.AddAllowedUser(guestTestSecondOperator)
	for _, reloaded := range []*mappings.MappingsFile{withOperator, withOwner} {
		b.SetMappings(withoutOwner)
		open := startPairing(t, b, ipc.PairModeStartReq{Target: "dm"}).Code
		b.SetMappings(reloaded)
		if b.Gate(messageFrom(601, 601, 1, open)) != GateDrop || b.Mappings().IsUserAllowed(601) {
			t.Error("a code nobody approved made an operator")
		}
	}
	startPairing(t, b, ipc.PairModeStartReq{Target: "dm"})
	waitUntil(t, "the card", func() bool { return len(ch.sendRepliesSnapshot()) == 1 })
	approved := codeOn(t, tapCard(t, b, ch, 0, guestTestOwner))
	b.SetMappings(b.Mappings()) // a reload for another reason
	if b.Gate(messageFrom(602, 602, 2, approved)); !b.Mappings().IsUserAllowed(602) {
		t.Error("a reload took away the code the owner approved")
	}
}

// Every way a guest group can stand in the config, and what each reader makes of it.
func TestEachFormOfAGuestGroup(t *testing.T) {
	const g = guestTestGroup
	for name, c := range map[string]struct {
		groups, guests, removed []int64
		in, isGuest, listed     bool
	}{
		"guest":                            {nil, []int64{g}, nil, true, true, true},
		"on both lists":                    {[]int64{g}, []int64{g}, nil, true, true, true},
		"removed":                          {nil, nil, []int64{g}, false, true, false},
		"guest and removed":                {nil, []int64{g}, []int64{g}, true, true, true},
		"all three":                        {[]int64{g}, []int64{g}, []int64{g}, true, true, true},
		"ordinary":                         {[]int64{g}, nil, nil, true, false, false},
		"by hand: ordinary, still removed": {[]int64{g}, nil, []int64{g}, true, true, true},
	} {
		t.Run(name, func(t *testing.T) {
			b, _ := guestBroker(t)
			b.mutateMappings(func(mf *mappings.MappingsFile) {
				mf.Allowlist.Groups, mf.Allowlist.GuestGroups, mf.Allowlist.RemovedGuestGroups = c.groups, c.guests, c.removed
			})
			key := MakeRouteKey("telegram", g, nil)
			in := b.Gate(messageFrom(g, guestTestMember, 5, "hi")) == GateAllow
			if in != c.in {
				t.Errorf("let in %v, want %v", in, c.in)
			}
			if got := b.isGuestChat(key); got != c.isGuest {
				t.Errorf("guest chat %v, want %v", got, c.isGuest)
			}
			if got := strings.Contains(b.listGuests(), fmt.Sprint(g)); got != c.listed {
				t.Errorf("on `guest list` %v, want %v: %s", got, c.listed, b.listGuests())
			}
			if !c.isGuest {
				return
			}
			_, err := b.removeGuest(fmt.Sprint(g))
			if (err == nil) != c.in {
				t.Errorf("`guest remove`: %v", err)
			}
			if b.Gate(messageFrom(g, guestTestMember, 6, "hi")) == GateAllow {
				t.Errorf("still let in after `guest remove`")
			}
			mf, err := mappings.Read(os.Getenv("XDG_CONFIG_HOME") + "/c3/mappings.json")
			if c.in && err == nil && (mf.IsGroupAllowed(g) || !mf.IsGuestGroup(g)) {
				t.Errorf("on disk: %+v", mf.Allowlist)
			}
			b.acceptGroupPair(g, false, "")
			if !b.isGuestChat(key) || !b.Mappings().IsGroupAllowed(g) {
				t.Errorf("paired anew: %+v", b.Mappings().Allowlist)
			}
		})
	}
}
