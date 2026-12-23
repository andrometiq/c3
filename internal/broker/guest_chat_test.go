package broker

import (
	"encoding/json"
	"fmt"
	"net"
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
	askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "group", ChatID: newGroup})
	code := codeOn(t, tapCard(t, b, ch, 0, guestTestOwner))
	if b.Mappings().IsGroupAllowed(newGroup) || b.Gate(messageFrom(newGroup, guestTestMember, 1, code)) != GatePairConsumed {
		t.Fatal("the code did not pair the group")
	}
	if mf := b.Mappings(); !mf.IsGroupAllowed(newGroup) || !mf.IsGuestGroup(newGroup) || mf.IsUserAllowed(guestTestMember) {
		t.Fatalf("allowlist = %+v", mf.Allowlist)
	}

	// A group paired before has no code to wait for, and pairing it again the
	// ordinary way doesn't bring the prompts back.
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
	dmCode, err := b.Pairing.StartDM()
	if err != nil || dmCode == guestCode {
		t.Fatalf("codes %q and %q, %v", guestCode, dmCode, err)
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
		hasOwner := false
		for _, reply := range ch.sendRepliesSnapshot()[before:] {
			hasOwner = hasOwner || reply.ChatID == guestTestOwner && strings.Contains(reply.Text, "guest group main › c3")
			if reply.ChatID != guestTestOwner && reply.Text != guestConnectedText {
				t.Errorf("%s: a guest chat was told %q", name, reply.Text)
			}
		}
		if !hasOwner {
			t.Errorf("%s: the owner was not told", name)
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
