package broker

import (
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// connectThreadIn is connectThread from a folder of its own.
func connectThreadIn(t *testing.T, b *Broker, thread, folder string) *ipc.Conn {
	t.Helper()
	peer, done := peerPair(t, b)
	t.Cleanup(done)
	if err := peer.WriteJSON(ipc.HelloMsg{Op: ipc.OpHello, CLI: "t3", PID: os.Getpid(), CWD: folder, Thread: thread,
		Capabilities: []string{ipc.CapabilityThreads, ipc.CapabilityRoutes}, ProtocolVersion: ipc.ProtocolVersion}); err != nil {
		t.Fatal(err)
	}
	var ack ipc.HelloAckMsg
	if err := json.Unmarshal(readOp(t, peer, ipc.OpHelloAck), &ack); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(ack.AcceptedCapabilities, ipc.CapabilityRoutes) {
		t.Fatalf("the broker did not say that it names every route: %v", ack.AcceptedCapabilities)
	}
	return peer
}

// restartBoardBroker is the next broker: it knows what b saved, and has its
// channels, without the web chat's and the boards' when isWebOff.
func restartBoardBroker(t *testing.T, b *Broker, isWebOff bool) *Broker {
	t.Helper()
	raw, err := json.Marshal(b.Mappings())
	if err != nil {
		t.Fatal(err)
	}
	mf := &mappings.MappingsFile{}
	if err := json.Unmarshal(raw, mf); err != nil {
		t.Fatal(err)
	}
	next := newTestBroker(t, mf)
	t.Cleanup(next.Shutdown)
	for _, name := range []string{"telegram", "web", channel.BoardChannelName} {
		if ch, err := b.Channel(name); err == nil && (name == "telegram" || !isWebOff) {
			registerTestChannel(next, ch)
		}
	}
	return next
}

func routeNames(refs []ipc.RouteRef) string {
	names := []string{}
	for _, ref := range refs {
		names = append(names, ref.Name)
	}
	slices.Sort(names)
	return strings.Join(names, " ")
}

// An adapter for T3 sends recover_session after each attach and once a day, and
// takes the answer for what the thread holds.
func TestRecoverNamesTheWholeSetEachTime(t *testing.T) {
	b, _, _, _ := newBoardBroker(t)
	peer := connectThreadIn(t, b, "one", "/work")
	if got := recoverThread(t, peer, "one"); got.Recovered || len(got.Routes) != 0 {
		t.Fatalf("a thread without a chat: %+v", got)
	}
	for _, expr := range []string{"c3", "+web", "+board:plan"} {
		if attached := mustAttach(t, peer, ipc.AttachReq{Expr: expr}); expr == "+web" && (!strings.Contains(attached.Notice, "Voice on the page") || strings.Contains(attached.Notice, "reply-tool") || strings.Contains(attached.Notice, "laptop")) {
			t.Errorf("the owner of a thread reads %q", attached.Notice) // its adapter has the rules for the agent
		}
	}
	for range 2 {
		got := recoverThread(t, peer, "one")
		if names := routeNames(got.Routes); got.Recovered || names != "board:plan c3 web" || got.Output == nil || got.Output.Name != "web" {
			t.Fatalf("recovered %v, routes %q, output %+v; want all three, output web", got.Recovered, names, got.Output)
		}
	}
	if err := peer.WriteJSON(ipc.ReleaseReq{Op: ipc.OpRelease}); err != nil {
		t.Fatal(err)
	}
	if got := recoverThread(t, peer, "one"); got.Recovered || len(got.Routes) != 0 {
		t.Fatalf("after a detach: %+v", got)
	}
}

// With a board as output, the topic beside it still has its buttons.
func TestAttachAndRecoverSayWhatEachChannelCan(t *testing.T) {
	b, _, _, _ := newBoardBroker(t)
	peer := connectThreadIn(t, b, "one", "/work")
	mustAttach(t, peer, ipc.AttachReq{Expr: "+board:plan"})
	attached := mustAttach(t, peer, ipc.AttachReq{Name: "c3", Add: true})
	for from, caps := range map[string]map[string]*c3types.Capabilities{"attach": attached.ChannelCaps, "recover": recoverThread(t, peer, "one").ChannelCaps} {
		if len(caps) != 2 || caps["telegram"] == nil || !caps["telegram"].InlineKeyboards || caps[channel.BoardChannelName] == nil || caps[channel.BoardChannelName].InlineKeyboards {
			t.Errorf("%s says %+v", from, caps)
		}
	}
}

// A thread that has no chat yet sends no recover_session, so its first board
// must learn whose it is from the hello.
func TestAThreadsFirstBoardStaysItsOwn(t *testing.T) {
	b, _, _, _ := newBoardBroker(t)
	peer := connectThreadIn(t, b, "one", "/work")
	mustAttach(t, peer, ipc.AttachReq{Expr: "+board:plan"})
	mustAttach(t, peer, ipc.AttachReq{Expr: "+board:notes"})
	mustAttach(t, peer, ipc.AttachReq{Name: "c3", Add: true})
	mustAttach(t, peer, ipc.AttachReq{Expr: "+web"})

	b = restartBoardBroker(t, b, false)
	other := connectThreadIn(t, b, "two", "/work")
	if got := attachVia(t, other, ipc.AttachReq{Expr: "+board:plan"}); got.OK {
		t.Fatalf("another thread in the same folder got the board: %+v", got)
	}
	// Its adapter may have forgotten the folder that the thread began in.
	peer = connectThreadIn(t, b, "one", "/elsewhere")
	if got := recoverThread(t, peer, "one"); !got.Recovered || routeNames(got.Routes) != "board:notes board:plan c3 web" {
		t.Fatalf("after a restart the thread has %q (recovered %v), want all four", routeNames(got.Routes), got.Recovered)
	}
	if got := attachVia(t, peer, ipc.AttachReq{Expr: "+board:plan"}); !got.OK {
		t.Fatalf("its own board was refused: %+v", got)
	}
}

func systemEvent(t *testing.T, peer *ipc.Conn) *c3types.SystemEvent {
	t.Helper()
	var push ipc.InboundMsg
	if err := json.Unmarshal(readOp(t, peer, ipc.OpInbound), &push); err != nil {
		t.Fatal(err)
	}
	if push.Inbound.Event == nil || push.Inbound.Event.System == nil {
		t.Fatalf("not a system event: %+v", push.Inbound)
	}
	return push.Inbound.Event.System
}

// TestStealOneRouteEvictsFromSet has the other half: a terminal hears of its
// output route alone.
func TestAThreadHearsOfEveryChatItLoses(t *testing.T) {
	for _, tc := range []struct{ taken, title, channel, left string }{
		{"c3", "Route taken", "telegram", "board:plan web"},
		{"web", "Output route changed", "web", "board:plan c3"},
	} {
		b, _, _, _ := newBoardBroker(t)
		peer := connectThreadIn(t, b, "one", "/work")
		for _, expr := range []string{"c3", "+web", "+board:plan"} {
			mustAttach(t, peer, ipc.AttachReq{Expr: expr})
		}
		thief := connectThreadIn(t, b, "two", "/work")
		mustAttach(t, thief, ipc.AttachReq{Expr: tc.taken, Steal: true})
		if event := systemEvent(t, peer); event.Title != tc.title || !strings.HasPrefix(event.Route, tc.channel+"/") || !strings.Contains(event.Message, tc.taken+" was taken by t3") {
			t.Fatalf("%s was taken, and the thread heard %+v", tc.taken, event)
		}
		if got := recoverThread(t, peer, "one"); routeNames(got.Routes) != tc.left {
			t.Fatalf("%s was taken, and the thread has %q, want %q", tc.taken, routeNames(got.Routes), tc.left)
		}
	}
}

// A thread asks for what it holds as soon as it hears of a loss. Its record must
// have forgotten the route by then, or the answer could claim it again.
func TestALossIsToldAfterTheRecordForgotIt(t *testing.T) {
	b, _, _, _ := newBoardBroker(t)
	peer := connectThreadIn(t, b, "one", "/work")
	mustAttach(t, peer, ipc.AttachReq{Name: "c3"})
	b.mutationMu.Lock() // the record can't be saved yet
	thief := b.Stubs.Register("claude", 99, "/thief", struct{}{})
	done := make(chan bool)
	go func() { done <- b.tryClaim(nil, thief, c3TopicKey, "c3", true, true, false) }()
	heard := make(chan string, 1)
	go func() { heard <- systemEvent(t, peer).Title }()
	select {
	case title := <-heard:
		t.Errorf("%q came before the record was saved", title)
	case <-time.After(200 * time.Millisecond):
	}
	b.mutationMu.Unlock()
	if !<-done {
		t.Fatal("the steal failed")
	}
	if title := <-heard; title != "Output route changed" {
		t.Fatalf("heard %q", title)
	}
}

// While the web channel is off, a thread's boards are out of reach but still its
// own: neither the daily recover_session nor the one after an attach drops them.
func TestBoardsStayInTheRecordWhileTheWebChannelIsOff(t *testing.T) {
	b, _, _, _ := newBoardBroker(t)
	peer := connectThreadIn(t, b, "one", "/work")
	for _, expr := range []string{"c3", "+board:plan", "+board:notes"} {
		mustAttach(t, peer, ipc.AttachReq{Expr: expr})
	}
	boards, _ := b.Channel(channel.BoardChannelName)

	b = restartBoardBroker(t, b, true)
	peer = connectThreadIn(t, b, "one", "/work")
	for range 3 {
		if got := recoverThread(t, peer, "one"); routeNames(got.Routes) != "c3" {
			t.Fatalf("with the web channel off the thread has %q", routeNames(got.Routes))
		}
	}
	b = restartBoardBroker(t, b, false)
	registerTestChannel(b, boards)
	if got := recoverThread(t, connectThreadIn(t, b, "one", "/work"), "one"); routeNames(got.Routes) != "board:notes board:plan c3" {
		t.Fatalf("with the web channel back the thread has %q", routeNames(got.Routes))
	}
}

// Boards that a session detached stay gone, also when it attaches before its id is known.
func TestDetachedBoardsStayGoneWhileTheWebChannelIsOff(t *testing.T) {
	b, _, _, _ := newBoardBroker(t)
	peer, stub, _ := connectSession(t, b, 101, boardCWD, boardSession)
	mustAttach(t, peer, ipc.AttachReq{Name: "c3"})
	mustAttach(t, peer, ipc.AttachReq{Expr: "+board:plan"})
	if err := peer.WriteJSON(ipc.ReleaseReq{Op: ipc.OpRelease}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		sa, _ := b.Mappings().LookupSessionAttachment("claude", boardSession)
		return len(stub.Routes()) == 0 && sa.Detached
	})

	b = restartBoardBroker(t, b, true)
	peer, _, _ = connectSession(t, b, 101, boardCWD, "")
	mustAttach(t, peer, ipc.AttachReq{Name: "c3"})
	recoverThread(t, peer, boardSession)
	if routes := storedRoutes(t, b, boardSession); !sameRouteSet(routes, []RouteKey{c3TopicKey}) {
		t.Fatalf("the detached board is in the record again: %v", routes)
	}
}

const pageActLine = "[board plan · 1 · msg 7] (sent by the page, not typed by the owner) looks good"

func boardActLine(id int64, text string, isFromPage bool) *c3types.Inbound {
	return &c3types.Inbound{Channel: channel.BoardChannelName, ChatID: 1, MessageID: id, Sender: c3types.Sender{UserID: 42, Username: "operator"},
		Text: text, FromPage: isFromPage, Timestamp: time.Now().UTC(), ConvKind: c3types.ConvKindDM}
}

func TestAPagesActIsMarkedWhereverItIsRead(t *testing.T) {
	b, _, _, _ := newBoardBroker(t)
	peer := connectThreadIn(t, b, "one", "/work")
	mustAttach(t, peer, ipc.AttachReq{Name: "c3"})
	mustAttach(t, peer, ipc.AttachReq{Expr: "+board:plan"})

	NewBrokerHost(b, channel.BoardChannelName).Emit(boardActLine(7, "[board plan · 1 · msg 7] a mark in the field alone", true))
	var push ipc.InboundMsg
	if err := json.Unmarshal(readOp(t, peer, ipc.OpInbound), &push); err != nil || !push.Inbound.FromPage {
		t.Fatalf("pushed %+v, %v", push.Inbound, err)
	}

	// The rest waits: lines of this C3 and of one from before the field, some
	// moved to the topic, one of them by that older C3.
	b.Queue.Consume(queueRouteKey(firstBoard), 1)
	seed := func(key RouteKey, in *c3types.Inbound) {
		t.Helper()
		if err := b.Queue.Append(queueRouteKey(key), in); err != nil {
			t.Fatal(err)
		}
	}
	seed(firstBoard, boardActLine(8, "[board plan · 1 · msg 8] a mark in the field alone", true))
	seed(firstBoard, boardActLine(9, pageActLine, false))
	seed(firstBoard, boardActLine(10, "[board plan · 1 · msg 10] the owner's: (sent by the page", false))
	drained := make(chan error)
	go func() {
		_, err := b.Drain(DrainSpec{Source: firstBoard, Target: c3TopicKey, SourceName: "board:plan"})
		drained <- err
	}()
	readOp(t, peer, ipc.OpSessionAwake) // the drain has the thread look at its queues
	if err := <-drained; err != nil {
		t.Fatal(err)
	}
	old := boardActLine(11, drainBanner("board:plan", boardActLine(11, "", false))+pageActLine, false)
	old.Channel, old.ChatID, old.TopicID, old.DrainedFrom = "telegram", -100, ptrI64Val(281), "board__1"
	seed(c3TopicKey, old)
	typed := boardActLine(12, pageActLine, false)
	typed.Channel, typed.ChatID, typed.TopicID = "telegram", -100, ptrI64Val(281)
	seed(c3TopicKey, typed)
	seed(firstBoard, boardActLine(13, pageActLine, false))

	if err := peer.WriteJSON(ipc.FetchQueueReq{Op: ipc.OpFetchQueue, ID: "f", All: true}); err != nil {
		t.Fatal(err)
	}
	var fetched ipc.FetchQueueResp
	if err := json.Unmarshal(readOp(t, peer, ipc.OpFetchQueueResult), &fetched); err != nil {
		t.Fatal(err)
	}
	got := map[int64]bool{}
	for _, in := range fetched.Messages {
		got[in.MessageID] = in.FromPage
	}
	want := map[int64]bool{8: true, 9: true, 10: false, 11: true, 12: false, 13: true}
	if len(got) != len(want) {
		t.Fatalf("fetched %v, want %v", got, want)
	}
	for id, isFromPage := range want {
		if got[id] != isFromPage {
			t.Errorf("message %d: from the page %v, want %v", id, got[id], isFromPage)
		}
	}
	merged := mergeBatch([]*c3types.Inbound{boardActLine(9, pageActLine, false), boardActLine(10, "his", false)})
	for _, source := range merged.Merged { // whose words each part is
		if source.FromPage != want[source.MessageID] {
			t.Errorf("part %d: from the page %v", source.MessageID, source.FromPage)
		}
	}
	if !merged.FromPage || len(merged.Merged) == 0 {
		t.Error("a page's act merged with his message passes for his")
	}
}

// What C3 writes in the place of a page's act is no more the owner's word than the act was.
func TestThePagesMarkSurvivesARewrite(t *testing.T) {
	for _, in := range []*c3types.Inbound{boardActLine(7, "[board plan · 1 · msg 7] a mark in the field alone", true), boardActLine(9, pageActLine, false)} {
		if notice := oversizeNotice(*in, 1, "", false); !notice.FromPage {
			t.Errorf("message %d: the notice that it was too long passes for the owner's", in.MessageID)
		}
		if revision := voiceRevisionInbound(*in, in.MessageID, "looks good"); !revision.FromPage {
			t.Errorf("message %d: its transcript passes for the owner's", in.MessageID)
		}
	}
	if his := boardActLine(10, "his", false); oversizeNotice(*his, 1, "", false).FromPage || voiceRevisionInbound(*his, 10, "his").FromPage {
		t.Error("the owner's own message passes for the page's")
	}
	moved := boardActLine(8, "the mark in the text is lost", true)
	moved.Channel, moved.ChatID, moved.TopicID = "telegram", -100, ptrI64Val(281)
	if !isBoardFromPageInbound(moved) {
		t.Error("in another chat the field alone doesn't count")
	}
}

func TestAThreadWithoutACLIHasNoRecords(t *testing.T) {
	for cli, want := range map[string]string{"": "", "t3": "t3#thread", "t3#thread": ""} {
		if family := (&Stub{CLI: cli, Thread: "one"}).sessionFamily(); family != want {
			t.Errorf("CLI %q: family %q, want %q", cli, family, want)
		}
	}
}

// The adapter for T3 sends C3's own lines with the tool "notice".
func TestANoticeOnABoardStaysOutOfItsLog(t *testing.T) {
	b, telegram, _, boards := newBoardBroker(t)
	peer := connectThreadIn(t, b, "one", "/work")
	mustAttach(t, peer, ipc.AttachReq{Name: "c3"})
	waitForReply(t, telegram, "Attached")
	mustAttach(t, peer, ipc.AttachReq{Expr: "+board:plan"})
	for _, chat := range []string{"telegram", "board:plan"} {
		if err := peer.WriteJSON(ipc.ToolCallReq{Op: ipc.OpToolCall, ID: chat, Name: "notice", Args: map[string]any{"channel": chat, "text": "It failed."}}); err != nil {
			t.Fatal(err)
		}
		var result ipc.ToolResultMsg
		if err := json.Unmarshal(readOp(t, peer, ipc.OpToolResult), &result); err != nil || result.Error != nil {
			t.Fatalf("%s: %+v, %v", chat, result.Error, err)
		}
	}
	if sent := boards.sendRepliesSnapshot(); len(sent) != 1 || sent[0].Text != "It failed." || sent[0].Notice == "" || sent[0].ChatID != 1 {
		t.Fatalf("the board got %+v", sent)
	}
	sent := telegram.sendRepliesSnapshot()
	if last := sent[len(sent)-1]; last.Text != "It failed." || last.Notice != "" {
		t.Fatalf("the topic got %+v", last)
	}
}

// A web chat that is turned off takes neither the messages nor the answers of a session that had it, and is there again
// once it is on.
func TestAWebChatThatIsOffIsNotRecovered(t *testing.T) {
	b, _, _, _ := newBoardBroker(t)
	peer := connectThreadIn(t, b, "one", "/work")
	for _, expr := range []string{"c3", "+web"} {
		mustAttach(t, peer, ipc.AttachReq{Expr: expr})
	}
	web, _ := b.Channel("web")
	b = restartBoardBroker(t, b, true)
	peer = connectThreadIn(t, b, "one", "/work")
	for i := range 3 {
		if got := recoverThread(t, peer, "one"); got.Recovered != (i == 0) || routeNames(got.Routes) != "c3" || got.Output == nil || got.Output.Name != "c3" {
			t.Fatalf("with the web chat off the thread has %q, output %+v", routeNames(got.Routes), got.Output)
		}
	}
	b = restartBoardBroker(t, b, false)
	registerTestChannel(b, web)
	if got := recoverThread(t, connectThreadIn(t, b, "one", "/work"), "one"); routeNames(got.Routes) != "c3 web" {
		t.Fatalf("with the web chat on again the thread has %q", routeNames(got.Routes))
	}

	raw, _ := json.Marshal(b.Mappings())
	mf := &mappings.MappingsFile{}
	if err := json.Unmarshal(raw, mf); err != nil {
		t.Fatal(err)
	}
	none := newTestBroker(t, mf) // its Telegram didn't start, say for a mistake in the file
	t.Cleanup(none.Shutdown)
	if got := recoverThread(t, connectThreadIn(t, none, "one", "/work"), "one"); routeNames(got.Routes) != "c3 web" {
		t.Fatalf("without any channel the thread keeps %q", routeNames(got.Routes))
	}
}

func TestAThreadSwitchesOnlyWhatIsOfOneKind(t *testing.T) {
	b, _, _, _ := newBoardBroker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		telegram := mf.Channels["telegram"]
		other := telegram.Topics[0]
		other.Name, other.TopicID = "other", other.TopicID+50
		telegram.Topics = append(telegram.Topics, other)
		mf.Channels["telegram"] = telegram
	})
	peer := connectThreadIn(t, b, "one", "/work")
	for _, step := range []struct {
		expr, want string
		isAlready  bool
	}{{"c3", "c3", false}, {"web", "c3 web", false}, {"web", "c3 web", true}, {"other", "other web", false}} {
		if got := mustAttach(t, peer, ipc.AttachReq{Expr: step.expr}); routeNames(got.Routes) != step.want || got.AlreadyAttached != step.isAlready {
			t.Errorf("after %q the thread has %q, already: %v", step.expr, routeNames(got.Routes), got.AlreadyAttached)
		}
	}
	mustAttach(t, peer, ipc.AttachReq{Expr: "c3"})
	if err := peer.WriteJSON(ipc.ReleaseReq{Op: ipc.OpRelease}); err != nil {
		t.Fatal(err)
	}
	recoverThread(t, peer, "one")
	stub := b.Stubs.Register("claude", 99, "/work", struct{}{})
	for _, key := range []RouteKey{c3TopicKey, MakeRouteKey("web", 42, nil)} {
		if !b.tryClaim(nil, stub, key, "x", true, false, false) {
			t.Fatal("not claimed")
		}
	}
	if got := stub.Routes(); len(got) != 1 {
		t.Errorf("a terminal that switches has %v", got)
	}
}

// The adapter for T3 asks again until a card is there.
func TestTheWebChatHearsOnceOfARequestThatIsMadeAgain(t *testing.T) {
	b, telegram, webChannel := brokerWithWeb(t, nil)
	defer b.Shutdown()
	telegram.caps = &c3types.Capabilities{Channel: "telegram", InlineKeyboards: true}
	web := MakeRouteKey("web", 42, nil)
	stub := b.Stubs.Register("t3", 1, "/work", nil)
	for _, key := range []RouteKey{c3TopicKey, web} {
		if _, ok := b.Routes.Claim(key, stub); !ok {
			t.Fatal("not claimed")
		}
		bindOutputRouteForTest(stub, &key)
	}
	ask := func(waits bool, id string) int {
		b.handlePermissionRequest(nil, stub, mustMarshalJSON(t, ipc.PermissionReq{Op: ipc.OpPermissionRequest, RequestID: id, ToolName: "Bash", Preview: "make", Waits: waits}))
		return len(webChannel.sendRepliesSnapshot())
	}
	telegram.sendReplyErr = errors.New("no network")
	if first, second := ask(true, "abcde"), ask(true, "abcde"); first != 0 || second != 0 {
		t.Errorf("before the card is there the web chat has %d and %d lines", first, second)
	}
	if got := ask(false, "fghij"); got != 1 { // it isn't made again
		t.Errorf("without a card the web chat has %d lines", got)
	}
	telegram.sendReplyErr, telegram.replyReturnID = nil, 7
	if first, second := ask(true, "abcde"), ask(true, "abcde"); first != 2 || second != 2 {
		t.Errorf("with the card the web chat has %d lines, and %d after another request", first, second)
	}
}
