package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/t3"
)

var t3TestTopic = func() RouteKey { topic := int64(281); return MakeRouteKey("telegram", guestTestGroup, &topic) }()

func t3Broker(t *testing.T) (*Broker, *fakeChannel) {
	t.Helper()
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	if err := t3.SetOn(true); err != nil {
		t.Fatal(err)
	}
	b, ch := guestBroker(t)
	shop := filepath.Join(t.TempDir(), "shop")
	if err := os.Mkdir(shop, 0o700); err != nil {
		t.Fatal(err)
	}
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.UpsertMapping("/work/older", mappings.Mapping{Channel: "telegram", ChatID: guestTestGroup, TopicID: 281, LastAttachedAt: time.Unix(1, 0)})
		mf.UpsertMapping(shop, mappings.Mapping{Channel: "telegram", ChatID: guestTestGroup, TopicID: 281, LastAttachedAt: time.Unix(2, 0)})
	})
	return b, ch
}

// standInRun is `c3-t3-adapter run`'s own connection. It answers each request with what answer returns.
func standInRun(t *testing.T, b *Broker, answer func(ipc.T3Request) ipc.T3Answer) *ipc.Conn {
	t.Helper()
	conn, _ := peerPair(t, b)
	if err := conn.WriteJSON(ipc.T3Hello{Op: ipc.OpT3Hello, PID: 1, ProtocolVersion: ipc.ProtocolVersion}); err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			raw, err := conn.ReadFrame()
			if err != nil {
				return
			}
			var req ipc.T3Request
			_ = json.Unmarshal(raw, &req)
			reply := answer(req)
			reply.Op, reply.ID = ipc.OpT3Answer, req.ID
			_ = conn.WriteJSON(reply)
		}
	}()
	waitUntil(t, "the adapter's connection", func() bool {
		b.t3.mu.Lock()
		defer b.t3.mu.Unlock()
		return b.t3.conn != nil
	})
	return conn
}

// sendT3 types /t3 in the topic as the owner and returns what C3 says next.
func sendT3(t *testing.T, b *Broker, ch *fakeChannel) c3types.ReplyArgs {
	t.Helper()
	return saysT3(t, b, ch, "/t3@bot")
}

func saysT3(t *testing.T, b *Broker, ch *fakeChannel, text string) c3types.ReplyArgs {
	t.Helper()
	before := len(ch.sendRepliesSnapshot())
	in := messageFrom(guestTestGroup, guestTestOwner, 1, text)
	in.TopicID = topicPointer(t3TestTopic)
	if reply, isHandled := NewBrokerHost(b, "telegram").HandleCommand(in); !isHandled || reply != "" {
		t.Fatalf("/t3 = (%q, %v)", reply, isHandled)
	}
	var answer c3types.ReplyArgs
	waitUntil(t, "an answer to /t3", func() bool {
		for _, sent := range ch.sendRepliesSnapshot()[before:] {
			if !strings.HasPrefix(sent.Text, "👋") { // the greeting of a session that just attached comes when it likes
				answer = sent
				return true
			}
		}
		return false
	})
	return answer
}

// t3Choice is what a button of the card sends, also one of another view.
func t3Choice(card c3types.ReplyArgs, choice string) string {
	data := card.Buttons[0][0].Data
	return data[:strings.LastIndex(data, ":")+1] + choice
}

func tapT3(b *Broker, card c3types.ReplyArgs, choice string, userID, messageID int64) {
	b.resolveT3Card(MakeRouteKey("telegram", card.ChatID, card.TopicID),
		&c3types.CallbackEvent{CallbackID: "cb", MessageID: messageID, Actor: c3types.Sender{UserID: userID}, Data: t3Choice(card, choice)})
}

// t3Labels are a card's buttons, each with what it sends.
func t3Labels(rows [][]c3types.Button) string {
	var labels []string
	for _, row := range rows {
		labels = append(labels, row[0].Text+" ="+row[0].Data[strings.LastIndex(row[0].Data, ":")+1:])
	}
	return strings.Join(labels, "|")
}

func lastEdit(ch *fakeChannel) string {
	if edits := ch.editCallsSnapshot(); len(edits) > 0 {
		return edits[len(edits)-1].Text
	}
	return ""
}

func twoT3Threads(req ipc.T3Request) ipc.T3Answer {
	if req.Action == ipc.T3Threads {
		return ipc.T3Answer{Threads: []ipc.T3Thread{{ID: "thread:1", Title: "Fix the\nlogin", Folder: "/work/shop"}, {ID: "thread:2"}}}
	}
	return ipc.T3Answer{Text: "It is in Auto mode."}
}

func TestT3ShowsThreadsAndConnectsThePick(t *testing.T) {
	b, ch := t3Broker(t)
	requests := make(chan ipc.T3Request, 10)
	standInRun(t, b, func(req ipc.T3Request) ipc.T3Answer { requests <- req; return twoT3Threads(req) })
	card := sendT3(t, b, ch)
	if list := <-requests; list.Action != ipc.T3Threads || list.Folder != b.folderOf(t3TestTopic) {
		t.Errorf("asked for %+v", list)
	}
	if got := t3Labels(card.Buttons); got != "➕ Start a new thread in shop =in0|💬 Continue a thread =threads|🔔 Tell me about other threads =tell|🔓 Every thread in this group keeps full access =keep" {
		t.Errorf("buttons: %s", got)
	}
	if card.ChatID != guestTestGroup || card.TopicID == nil || *card.TopicID != 281 {
		t.Errorf("the card is in %d, %v", card.ChatID, card.TopicID)
	}

	tapT3(b, card, "threads", guestTestOwner, 900)
	tapT3(b, card, "1", guestTestOwner, 900)
	pick := <-requests
	if pick.Action != ipc.T3Connect || pick.ThreadID != "thread:2" || pick.Attach == nil {
		t.Fatalf("asked for %+v", pick)
	}
	waitUntil(t, "the result on the card", func() bool {
		return lastEdit(ch) == "✅ Connected to “Unnamed thread”.\nIt is in Auto mode."
	})

	// The thread's own connection sends the attach as it came, and has the topic.
	thread, _ := peerPair(t, b)
	if err := thread.WriteJSON(ipc.HelloMsg{Op: ipc.OpHello, CLI: "t3", PID: os.Getpid(), CWD: b.folderOf(t3TestTopic)}); err != nil {
		t.Fatal(err)
	}
	if _, err := thread.ReadFrame(); err != nil {
		t.Fatal(err)
	}
	if err := thread.WriteJSON(pick.Attach); err != nil {
		t.Fatal(err)
	}
	raw, err := thread.ReadFrame()
	var attached ipc.AttachedMsg
	if err := errors.Join(err, json.Unmarshal(raw, &attached)); err != nil || !attached.OK {
		t.Fatalf("attached %s, %v", raw, err)
	}
	if holder, isHeld := b.Routes.Holder(t3TestTopic); !isHeld || holder.CLI != "t3" {
		t.Errorf("the topic is held by %v", holder)
	}

	card = sendT3(t, b, ch)
	<-requests
	if !strings.Contains(card.Text, "A T3 thread has it now. It stays in T3, but leaves this chat.") {
		t.Errorf("the next card doesn't say who has the topic: %s", card.Text)
	}
	tapT3(b, card, "in0", guestTestOwner, 900)
	if pick := <-requests; pick.Action != ipc.T3New || filepath.Base(pick.Folder) != "shop" || pick.ThreadID != "" {
		t.Errorf("a new thread: asked for %+v", pick)
	}
}

func TestTheT3CardTellsThreadsAndFoldersApart(t *testing.T) {
	b, ch := t3Broker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.Mappings = nil }) // C3 knows no folder for the topic
	ago := func(age time.Duration) string {
		return time.Now().Add(-age - 5*time.Second).UTC().Format(time.RFC3339Nano)
	}
	list := ipc.T3Answer{Folders: []string{"/work/shop", "/work/site"}, Threads: []ipc.T3Thread{
		{ID: "here", Title: "New conversation", Folder: "/work/shop", UsedAt: ago(5 * time.Minute), State: "waiting for your approval", NeedsUser: true},
		{ID: "there", Title: "General Conversation", Folder: "/work/shop", UsedAt: ago(3 * time.Hour), State: "limit until 14:30"},
		{ID: "free", Title: "General Conversation", Folder: "/work/site", UsedAt: ago(50 * time.Hour)}}}
	picks := make(chan ipc.T3Request, 10)
	standInRun(t, b, func(req ipc.T3Request) ipc.T3Answer {
		if req.Action != ipc.T3Threads {
			picks <- req
			return ipc.T3Answer{}
		}
		return list
	})
	other := t3TestTopic
	other.TopicID++
	b.Routes.Claim(t3TestTopic, &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 71, Thread: "here"})
	b.Routes.Claim(other, &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 72, Thread: "there"})
	card := sendT3(t, b, ch)
	if want := "Connect this chat to T3 Code.\n\nNow it has “Unnamed thread · shop”. That thread stays in T3, but leaves this chat.\n\nTo rename it instead, send /t3 name and the new name."; card.Text != want {
		t.Errorf("the card says %q", card.Text)
	}
	const start = "⚙️ This thread =this|⌨️ Commands =cmds|🔍 Look closer =steps|📝 What changed =changes|➕ Start a new thread =folders|💬 Continue a thread =threads|🔔 Tell me about other threads =tell|🔓 Every thread in this group keeps full access =keep"
	if got := t3Labels(card.Buttons); got != start {
		t.Errorf("buttons: %s", got)
	}
	for _, view := range []struct{ choice, text, buttons string }{
		{"threads", fmt.Sprintf("Which thread should go on here?\n\n1. 🔔 Unnamed thread · waiting for your approval · shop · 5 min ago · connected here now\n2. ⚠️ General Conversation · limit until 14:30 · shop · 3 h ago · now in “topic-%d”\n"+
			"3. General Conversation · site · 2 days ago\n\nA thread from another chat leaves that one.\n\nTo look for one, send /t3 find and some words.", other.TopicID),
			"1. 🔔 Unnamed thread =0|2. ⚠️ General Conversation =1|3. General Conversation =2|🗄 Archived =threadsa0|‹ Back =start"},
		{"start", card.Text, start},
		{"folders", "In which folder should the new thread start?\n\n1. shop\n2. site", "1. shop =in0|2. site =in1|‹ Back =start"},
	} {
		tapT3(b, card, view.choice, guestTestOwner, 900)
		edits := ch.editCallsSnapshot()
		if shown := edits[len(edits)-1]; shown.Text != view.text || t3Labels(shown.Buttons) != view.buttons {
			t.Errorf("%s shows %q with %s", view.choice, shown.Text, t3Labels(shown.Buttons))
		}
	}
	for _, choice := range []string{"new", "", "3", "in2", "-1"} { // the card never offered these
		tapT3(b, card, choice, guestTestOwner, 900)
	}
	if edits := len(ch.editCallsSnapshot()); edits != 3 || len(picks) != 0 {
		t.Errorf("%d edits, %d picks before a choice", edits, len(picks))
	}
	tapT3(b, card, "in1", guestTestOwner, 900)
	if pick := <-picks; pick.Action != ipc.T3New || pick.Folder != "/work/site" {
		t.Errorf("asked for %+v", pick)
	}

	list = ipc.T3Answer{Threads: list.Threads}
	if said := sendT3(t, b, ch); !strings.Contains(said.Text, "T3 has no open project") || t3Labels(said.Buttons) != "⚙️ This thread =this|⌨️ Commands =cmds|🔍 Look closer =steps|📝 What changed =changes|💬 Continue a thread =threads|🔔 Tell me about other threads =tell|🔓 Every thread in this group keeps full access =keep" {
		t.Errorf("without projects: %q with %s", said.Text, t3Labels(said.Buttons))
	}
	list = ipc.T3Answer{Folders: []string{"/work/shop"}}
	if got := t3Labels(sendT3(t, b, ch).Buttons); got != "⚙️ This thread =this|⌨️ Commands =cmds|🔍 Look closer =steps|📝 What changed =changes|➕ Start a new thread in shop =in0|🗄 Archived threads =threadsa0|🔔 Tell me about other threads =tell|🔓 Every thread in this group keeps full access =keep" {
		t.Errorf("without threads: %s", got)
	}
	list = ipc.T3Answer{}
	b.Routes.Release(t3TestTopic, 71)
	if said := sendT3(t, b, ch); !strings.Contains(said.Text, "T3 has no open project") || !strings.HasPrefix(t3Labels(said.Buttons), "🗄 Archived threads =threadsa0|") {
		t.Errorf("with nothing in T3: %+v", said)
	}
}

// view taps a choice of a card and returns what the card then shows.
func view(b *Broker, ch *fakeChannel, card c3types.ReplyArgs, choice string) string {
	tapT3(b, card, choice, guestTestOwner, 900)
	return lastEdit(ch)
}

// Everybody in a group reads the card.
func TestAGroupsT3CardKeepsOtherChatsAndPathsToItself(t *testing.T) {
	b, ch := t3Broker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.Mappings = nil })
	folders := []string{"/home/ann/acme/site", "/home/ann/shop/site", "/x/ann/shop/site"}
	for i := range t3CardFolders {
		folders = append(folders, fmt.Sprint("/work/", i))
	}
	standInRun(t, b, func(ipc.T3Request) ipc.T3Answer {
		return ipc.T3Answer{Folders: folders, Threads: []ipc.T3Thread{{ID: "there", Title: "Plan"}}}
	})
	topic := int64(5)
	elsewhere := MakeRouteKey("telegram", guestTestGroup-1, &topic)
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.UpsertTopic("telegram", mappings.Topic{ChatID: elsewhere.ChatID, TopicID: topic, Name: "client-x"})
	})
	b.Routes.Claim(elsewhere, &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 73, Thread: "there"})
	card := sendT3(t, b, ch)
	if got := view(b, ch, card, "threads"); !strings.Contains(got, "1. Plan · now in another chat\n") || strings.Contains(got, "client-x") {
		t.Errorf("the group reads %q", got)
	}
	if got := view(b, ch, card, "folders"); !strings.Contains(got, "1. acme/site\n2. home/ann/shop/site\n3. x/ann/shop/site\n4. 0\n") || strings.Contains(got, " /") || !strings.Contains(got, "T3 has more projects") {
		t.Errorf("the group reads %q", got)
	}
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
	card = sendT3(t, b, ch) // to the owner
	if got := view(b, ch, card, "threads"); !strings.Contains(got, "go on in that chat?") || !strings.Contains(got, "now in “client-x”") {
		t.Errorf("the owner reads %q", got)
	}
}

func TestAFolderThatIsGoneIsNoPlaceForAThread(t *testing.T) {
	b, ch := t3Broker(t)
	standInRun(t, b, func(ipc.T3Request) ipc.T3Answer { return ipc.T3Answer{Folders: []string{"/work/a", "/work/b"}} })
	if err := os.Remove(b.folderOf(t3TestTopic)); err != nil {
		t.Fatal(err)
	}
	if got := t3Labels(sendT3(t, b, ch).Buttons); got != "➕ Start a new thread =folders|🗄 Archived threads =threadsa0|🔔 Tell me about other threads =tell|🔓 Every thread in this group keeps full access =keep" {
		t.Errorf("buttons: %s", got)
	}
}

// slowChannel holds one edit until it is let go.
type slowChannel struct {
	fakeChannel
	began, letGo chan struct{}
	once         sync.Once
}

func (c *slowChannel) EditMessage(args c3types.EditArgs) (*c3types.EditResult, error) {
	c.once.Do(func() { close(c.began); <-c.letGo })
	return c.fakeChannel.EditMessage(args)
}

// Telegram can take many seconds for an edit. A pick waits for it, or the view would cover the pick's result;
// other cards don't.
func TestASlowEditHoldsUpOnlyItsOwnT3Card(t *testing.T) {
	b, _ := t3Broker(t)
	ch := &slowChannel{fakeChannel: fakeChannel{caps: &c3types.Capabilities{Channel: "telegram", EditMessages: true, InlineKeyboards: true}, replyReturnID: 900}, began: make(chan struct{}), letGo: make(chan struct{})}
	b.chMu.Lock()
	b.channels["telegram"] = &channelRegistration{Channel: ch}
	b.chMu.Unlock()
	var picks atomic.Int32
	standInRun(t, b, func(req ipc.T3Request) ipc.T3Answer {
		if req.Action != ipc.T3Threads {
			picks.Add(1)
		}
		return twoT3Threads(req)
	})
	card := sendT3(t, b, &ch.fakeChannel)
	go tapT3(b, card, "threads", guestTestOwner, 900)
	<-ch.began
	picked := make(chan struct{})
	go func() { tapT3(b, card, "0", guestTestOwner, 900); close(picked) }()
	free := make(chan struct{})
	go func() { b.t3CardOf("another"); close(free) }()
	select {
	case <-free:
	case <-time.After(5 * time.Second):
		t.Fatal("a card waits for another card's edit")
	}
	select {
	case <-picked:
		t.Error("the pick went ahead of the edit")
	case <-time.After(50 * time.Millisecond):
	}
	again := make(chan struct{})
	go func() { tapT3(b, card, "1", guestTestOwner, 900); close(again) }()
	time.Sleep(20 * time.Millisecond) // it waits too
	close(ch.letGo)
	<-picked
	<-again
	waitUntil(t, "the result", func() bool { return strings.HasPrefix(lastEdit(&ch.fakeChannel), "✅") })
	time.Sleep(50 * time.Millisecond)
	if picks.Load() != 1 {
		t.Errorf("%d picks of one card went through", picks.Load())
	}
}

// Two cards can be on their way at once; the one that was asked for last stays.
func TestAnOlderT3CardThatComesLateDoesNotReplaceANewer(t *testing.T) {
	b, ch := t3Broker(t)
	standInRun(t, b, twoT3Threads)
	card := sendT3(t, b, ch)
	id, _, _ := strings.Cut(strings.TrimPrefix(card.Buttons[0][0].Data, t3CardPrefix), ":")
	newer := b.t3CardOf(id)
	newer.mu.Lock()
	defer newer.mu.Unlock()
	b.t3.cardsMu.Lock()
	newer.number = b.t3.made + 2
	b.t3.cardsMu.Unlock()
	sendT3(t, b, ch)
	time.Sleep(20 * time.Millisecond)
	if b.t3CardOf(id) != newer {
		t.Error("the newer card is gone")
	}
}

func TestAStaleT3ChoiceDoesNothing(t *testing.T) {
	b, _ := t3Broker(t)
	answering := &permFakeChannel{fakeChannel: fakeChannel{caps: &c3types.Capabilities{Channel: "telegram", EditMessages: true, InlineKeyboards: true}, replyReturnID: 900}}
	ch := &answering.fakeChannel
	b.chMu.Lock()
	b.channels["telegram"] = &channelRegistration{Channel: answering}
	b.chMu.Unlock()
	connected := make(chan ipc.T3Request, 10)
	standInRun(t, b, func(req ipc.T3Request) ipc.T3Answer {
		if req.Action != ipc.T3Threads {
			connected <- req
		}
		return twoT3Threads(req)
	})
	tap := func(card c3types.ReplyArgs, userID, messageID int64, want string) {
		t.Helper()
		tapT3(b, card, "0", userID, messageID)
		if answers := answering.answersSnapshot(); answers[len(answers)-1].Text != want {
			t.Errorf("the tap was answered with %q, want %q", answers[len(answers)-1].Text, want)
		}
	}
	older, card := sendT3(t, b, ch), sendT3(t, b, ch)
	tap(older, guestTestOwner, 900, t3AnswerGone)
	tap(card, guestTestOwner, 901, t3AnswerGone)
	tap(card, guestTestMember, 900, t3AnswerNotOperator)
	elsewhere := card
	elsewhere.TopicID = nil
	tap(elsewhere, guestTestOwner, 900, t3AnswerGone)
	tap(card, guestTestOwner, 900, "Connecting…") // still there for the operator
	waitUntil(t, "the operator's tap", func() bool { return strings.HasPrefix(lastEdit(ch), "✅") })
	tap(card, guestTestOwner, 900, t3AnswerGone)

	card = sendT3(t, b, ch)
	b.t3.cardsMu.Lock()
	for _, waiting := range b.t3.cards {
		waiting.expireAt = time.Now()
	}
	b.t3.cardsMu.Unlock()
	tap(card, guestTestOwner, 900, t3AnswerGone)

	card = sendT3(t, b, ch)
	b.Routes.Claim(t3TestTopic, &Stub{CLI: "claude", PID: os.Getpid(), CWD: "/work/shop", ConnID: 77})
	tap(card, guestTestOwner, 900, "Connecting…")
	waitUntil(t, "the refusal", func() bool { return strings.Contains(lastEdit(ch), "another session took this chat") })
	if len(connected) != 1 {
		t.Errorf("%d connects, want only the first", len(connected))
	}
}

func TestT3CardOfAGuestChatGoesToTheOwner(t *testing.T) {
	b, ch := t3Broker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
	standInRun(t, b, twoT3Threads)
	card := sendT3(t, b, ch)
	if card.ChatID != guestTestOwner || card.TopicID != nil || !strings.HasPrefix(card.Text, "Session in guest group ") {
		t.Fatalf("the card is in %d: %s", card.ChatID, card.Text)
	}
	tapT3(b, card, "0", guestTestOwner, 900)
	waitUntil(t, "the result", func() bool { return strings.Contains(lastEdit(ch), "✅ Connected to") })
	for _, edit := range ch.editCallsSnapshot() {
		if edit.ChatID != guestTestOwner {
			t.Errorf("an edit in %d", edit.ChatID)
		}
	}
}

func TestT3NamesTheThreadOfTheChat(t *testing.T) {
	b, ch := t3Broker(t)
	requests, answer := make(chan ipc.T3Request, 10), ipc.T3Answer{}
	conn := standInRun(t, b, func(req ipc.T3Request) ipc.T3Answer { requests <- req; return answer })
	says := func(text, want string) {
		t.Helper()
		if got := saysT3(t, b, ch, text); !strings.Contains(got.Text, want) {
			t.Errorf("%s: %q, want %q", text, got.Text, want)
		}
	}
	says("/t3 name Invoice fixes", "This chat has no T3 thread.")
	b.Routes.Claim(t3TestTopic, &Stub{ConnID: 71, CLI: "claude", PID: os.Getpid()})
	says("/t3 name Invoice fixes", "This chat has no T3 thread.")
	b.Routes.Release(t3TestTopic, 71)
	thread := &Stub{ConnID: 72, CLI: "t3", PID: os.Getpid(), Thread: "thread:1"}
	b.Routes.Claim(t3TestTopic, thread)

	says("/t3 name", "Put the new name behind it")
	says("/t3 name "+strings.Repeat("ü", 101), "too long")
	says("/t3 what is this", "/t3 name and a new name")
	if len(requests) != 0 {
		t.Fatalf("T3 was asked for %+v", <-requests)
	}
	says("/T3@bot Rename  Invoice\n fixes ", "✅ This chat's thread is now called “Invoice fixes” in T3.")
	if got := <-requests; got.Action != ipc.T3Name || got.ThreadID != "thread:1" || got.Title != "Invoice fixes" {
		t.Errorf("asked for %+v", got)
	}
	answer.Err = "that thread was deleted"
	says("/t3 name "+strings.Repeat("ü", 100), "❌ Not renamed: that thread was deleted")
	answer.IsUnsure = true
	says("/t3 name Invoice fixes", "❔ that thread was deleted. C3 doesn't know whether")
	for len(requests) > 0 {
		<-requests
	}
	if runtime.GOOS != "windows" {
		gone := exec.Command("true")
		if err := gone.Run(); err != nil {
			t.Fatal(err)
		}
		b.Routes.ForceReleaseKey(t3TestTopic)
		b.Routes.Claim(t3TestTopic, &Stub{ConnID: 73, CLI: "t3", PID: gone.Process.Pid, Thread: "thread:1"})
		if says("/t3 name Invoice fixes", "This chat has no T3 thread."); len(requests) != 0 {
			t.Error("a session that is gone renames its thread")
		}
	}
	b.Routes.ForceReleaseKey(t3TestTopic)
	b.Routes.Claim(t3TestTopic, thread)
	_ = conn.Close()
	waitUntil(t, "the end of the connection", func() bool {
		b.t3.mu.Lock()
		defer b.t3.mu.Unlock()
		return b.t3.conn == nil
	})
	says("/t3 name Invoice fixes", "isn't running")

	guest := messageFrom(guestTestGroup, guestTestOwner+1, 1, "/t3 name Mine")
	guest.TopicID = topicPointer(t3TestTopic)
	before := len(ch.sendRepliesSnapshot())
	if reply, isHandled := NewBrokerHost(b, "telegram").HandleCommand(guest); !isHandled || reply != "" {
		t.Errorf("from somebody else: %q, %v", reply, isHandled)
	}
	time.Sleep(20 * time.Millisecond)
	if after := ch.sendRepliesSnapshot(); len(after) != before {
		t.Errorf("somebody else hears %q", after[before:][0].Text)
	}
}

func TestT3SaysWhyItCannot(t *testing.T) {
	b, ch := t3Broker(t)
	if said := sendT3(t, b, ch); !strings.Contains(said.Text, "isn't running") || said.Buttons != nil {
		t.Errorf("without the adapter: %+v", said)
	}
	refusal := ipc.T3Answer{}
	conn := standInRun(t, b, func(req ipc.T3Request) ipc.T3Answer {
		if req.Action == ipc.T3Threads {
			return twoT3Threads(req)
		}
		return refusal
	})
	refusal.Err = "that thread was deleted"
	tapT3(b, sendT3(t, b, ch), "0", guestTestOwner, 900)
	waitUntil(t, "the refusal", func() bool {
		return lastEdit(ch) == "❌ Not connected to “Fix the login · shop”: that thread was deleted"
	})
	_ = conn.Close()
	waitUntil(t, "the end of the connection", func() bool {
		b.t3.mu.Lock()
		defer b.t3.mu.Unlock()
		return b.t3.conn == nil
	})
	if err := t3.SetOn(false); err != nil {
		t.Fatal(err)
	}
	if said := sendT3(t, b, ch); !strings.Contains(said.Text, "T3 support is off") {
		t.Errorf("when it is off: %+v", said)
	}
}

func TestATapOnTheT3CardGoesThroughTheChatsWorker(t *testing.T) {
	b, ch := t3Broker(t)
	standInRun(t, b, twoT3Threads)
	card := sendT3(t, b, ch)
	owner := c3types.Sender{UserID: guestTestOwner}
	in := &c3types.Inbound{Channel: "telegram", ChatID: card.ChatID, TopicID: card.TopicID, MessageID: 900, Sender: owner, Timestamp: time.Now(), Kind: c3types.InboundCallback,
		Event: &c3types.InboundEvent{Callback: &c3types.CallbackEvent{CallbackID: "cb", MessageID: 900, Actor: owner, Data: t3Choice(card, "0")}}}
	if host := NewBrokerHost(b, "telegram"); host.GateInbound(in) != channel.GateInboundAllow || !host.Emit(in) {
		t.Fatal("the tap was not let in")
	}
	waitUntil(t, "the result", func() bool { return strings.HasPrefix(lastEdit(ch), "✅ Connected to") })
}

// attachAs is a session of its own that sends req and has the chat afterwards.
func attachAs(t *testing.T, b *Broker, cli string, req *ipc.AttachReq) {
	t.Helper()
	conn, _ := peerPair(t, b)
	err := conn.WriteJSON(ipc.HelloMsg{Op: ipc.OpHello, CLI: cli, PID: os.Getpid(), CWD: "/work/" + cli})
	if _, readError := conn.ReadFrame(); err == nil {
		err = readError
	}
	go func() { // it reads whatever comes, as the pipe holds nothing
		for err := error(nil); err == nil; {
			_, err = conn.ReadFrame()
		}
	}()
	if err = errors.Join(err, conn.WriteJSON(req)); err != nil {
		t.Error(err)
	}
	waitUntil(t, cli+" has the topic", func() bool {
		holder, isHeld := b.Routes.Holder(t3TestTopic)
		return isHeld && holder.CLI == cli
	})
}

func TestT3SaysWhomItTookTheChatFromIfTheCardDidNot(t *testing.T) {
	b, ch := t3Broker(t)
	comesLater := ""
	standInRun(t, b, func(req ipc.T3Request) ipc.T3Answer {
		if req.Attach != nil {
			if comesLater != "" {
				attachAs(t, b, comesLater, req.Attach)
			}
			attachAs(t, b, "t3", req.Attach)
		}
		return twoT3Threads(req)
	})
	attachAs(t, b, "claude", b.t3Attach(t3TestTopic))
	card := sendT3(t, b, ch)
	if !strings.Contains(card.Text, "Claude Code has it now") {
		t.Errorf("the card: %s", card.Text)
	}
	tapT3(b, card, "0", guestTestOwner, 900)
	waitUntil(t, "the first result", func() bool { return strings.HasPrefix(lastEdit(ch), "✅") })
	if strings.Contains(lastEdit(ch), "taken from") {
		t.Errorf("it repeats the card: %s", lastEdit(ch))
	}

	comesLater = "codex"
	tapT3(b, sendT3(t, b, ch), "0", guestTestOwner, 900)
	waitUntil(t, "the second result", func() bool {
		return strings.HasSuffix(lastEdit(ch), "This chat was taken from Codex, which got it after your tap.")
	})
}

func TestT3DoesNotSayNotConnectedWhenItCannotKnow(t *testing.T) {
	usual := t3ConnectLimit
	t.Cleanup(func() { t3ConnectLimit = usual })
	for name, isSlow := range map[string]bool{"T3 is slow": true, "the adapter stops": false} {
		t.Run(name, func(t *testing.T) {
			t3ConnectLimit = usual
			if isSlow {
				t3ConnectLimit = 20 * time.Millisecond
			}
			b, ch := t3Broker(t)
			ended := make(chan struct{})
			var conn *ipc.Conn
			conn = standInRun(t, b, func(req ipc.T3Request) ipc.T3Answer {
				if req.Action != ipc.T3Threads {
					if !isSlow {
						_ = conn.Close()
					}
					<-ended
				}
				return twoT3Threads(req)
			})
			tapT3(b, sendT3(t, b, ch), "0", guestTestOwner, 900)
			waitUntil(t, "the result", func() bool {
				return strings.HasSuffix(lastEdit(ch), "C3 doesn't know whether it worked; look at the topic or send /t3 again.")
			})
			close(ended)
		})
	}
}

func TestAnOlderConnectionOfTheT3AdapterEndsAlone(t *testing.T) {
	b, ch := t3Broker(t)
	current := func() *ipc.Conn {
		b.t3.mu.Lock()
		defer b.t3.mu.Unlock()
		return b.t3.conn
	}
	older, side := net.Pipe()
	ended := make(chan struct{})
	go func() { b.HandleConn(side); close(ended) }()
	if err := ipc.NewConn(older).WriteJSON(ipc.T3Hello{Op: ipc.OpT3Hello}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the older connection", func() bool { return current() != nil })
	first := current()
	standInRun(t, b, func(req ipc.T3Request) ipc.T3Answer {
		_ = older.Close()
		<-ended
		return twoT3Threads(req)
	})
	waitUntil(t, "the newer connection", func() bool { return current() != first })
	if said := sendT3(t, b, ch); len(said.Buttons) != 4 || current() == nil {
		t.Errorf("said %s", said.Text)
	}
}

func TestAnAdapterThatGoesLeavesNoRequestWaiting(t *testing.T) {
	b, ch := t3Broker(t)
	conn, _ := peerPair(t, b)
	if err := conn.WriteJSON(ipc.T3Hello{Op: ipc.OpT3Hello}); err != nil {
		t.Fatal(err)
	}
	go func() {
		_, _ = conn.ReadFrame()
		_ = conn.Close()
	}()
	waitUntil(t, "the adapter's connection", func() bool {
		b.t3.mu.Lock()
		defer b.t3.mu.Unlock()
		return b.t3.conn != nil
	})
	if said := sendT3(t, b, ch); !strings.Contains(said.Text, "stopped before it answered") {
		t.Errorf("said %s", said.Text)
	}
}

// standInAdapter makes a program that notes each start in a file and then does what script says.
func standInAdapter(t *testing.T, script string) (starts func() []string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell script fixture")
	}
	folder := t.TempDir()
	noted, program := filepath.Join(folder, "starts"), filepath.Join(folder, "c3-t3-adapter")
	if err := os.WriteFile(program, []byte("#!/bin/sh\necho \"$1 $$\" >> '"+noted+"'\n"+script+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := (&t3.Setup{Adapter: program}).Save(); err != nil {
		t.Fatal(err)
	}
	return func() []string {
		data, _ := os.ReadFile(noted)
		return strings.Fields(strings.ReplaceAll(string(data), "run ", ""))
	}
}

func t3AdapterState(t *testing.T, b *Broker, isRestart bool) string {
	t.Helper()
	conn, _ := peerPair(t, b)
	defer conn.Close()
	if err := conn.WriteJSON(ipc.HelloMsg{Op: ipc.OpHello, CLI: "c3-broker-cli", PID: os.Getpid()}); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ReadFrame(); err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteJSON(ipc.T3AdapterReq{Op: ipc.OpT3Adapter, Restart: isRestart}); err != nil {
		t.Fatal(err)
	}
	raw, err := conn.ReadFrame()
	var reply ipc.T3AdapterReply
	if err := errors.Join(err, json.Unmarshal(raw, &reply)); err != nil || reply.Op != ipc.OpT3AdapterReply {
		t.Fatalf("%s, %v", raw, err)
	}
	return reply.State
}

func TestTheT3AdapterRunsOnlyWhileT3IsOn(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("T3 adapter supervision checks /proc and is Linux-only")
	}
	b, _ := t3Broker(t)
	starts := standInAdapter(t, "exec sleep 60")
	b.RestartT3Adapter()
	waitUntil(t, "a start", func() bool { return len(starts()) == 1 })
	waitUntil(t, "its state", func() bool { return t3AdapterState(t, b, false) == "running, pid "+starts()[0] })
	isAlive := func(pid string) bool { _, err := os.Stat("/proc/" + pid); return err == nil }

	t3AdapterState(t, b, true)
	waitUntil(t, "a second start", func() bool { return len(starts()) == 2 })
	if first := starts()[0]; isAlive(first) {
		t.Error("the first one still runs")
	}
	if err := t3.SetOn(false); err != nil {
		t.Fatal(err)
	}
	if state := t3AdapterState(t, b, true); !strings.Contains(state, "off") || isAlive(starts()[1]) || len(starts()) != 2 {
		t.Errorf("when it is off: %s, starts %v", state, starts())
	}
	if err := t3.SetOn(true); err != nil {
		t.Fatal(err)
	}
	b.RestartT3Adapter()
	waitUntil(t, "a third start", func() bool { return len(starts()) == 3 })
	b.StopT3Adapter()
	if isAlive(starts()[2]) {
		t.Error("it outlives the broker")
	}
}

func TestAT3AdapterThatKeepsStoppingIsToldOnce(t *testing.T) {
	first, longest := t3FirstPause, t3LongestPause
	t.Cleanup(func() { t3FirstPause, t3LongestPause = first, longest })
	t3FirstPause, t3LongestPause = time.Millisecond, 2*time.Second
	b, ch := t3Broker(t)
	starts := standInAdapter(t, "exit 3")
	b.RestartT3Adapter()
	waitUntil(t, "eight starts", func() bool { return len(starts()) >= t3FailuresBeforeNotice+3 })
	b.StopT3Adapter()
	said := ch.sendRepliesSnapshot()
	if len(said) != 1 || said[0].ChatID != guestTestOwner || !strings.Contains(said[0].Text, "exit status 3") {
		t.Errorf("told the owner %+v", said)
	}
}
