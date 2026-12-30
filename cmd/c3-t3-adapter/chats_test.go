package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

func board(number int64) ipc.RouteRef {
	return ipc.RouteRef{Channel: "board", ChatID: number, Name: "board:plan"}
}

func webChat() ipc.RouteRef { return ipc.RouteRef{Channel: "web", ChatID: 1, Name: "web"} }

func from(route ipc.RouteRef, id int64, text string) c3types.Inbound {
	in := message(id, text)
	in.Channel, in.ChatID, in.TopicID = route.Channel, route.ChatID, route.TopicID
	return in
}

func routesOf(m *member) (routes []string) {
	m.locked(func() {
		for _, chat := range m.Chats {
			routes = append(routes, chat.Route)
		}
	})
	return routes
}

// withMore gives a thread other chats beside its topic.
func withMore(t *testing.T, chat *fakeBroker, m *member, more ...ipc.RouteRef) {
	t.Helper()
	chat.set(func() { chat.more = more })
	if err := m.askWhichChats(); err != nil {
		t.Fatal(err)
	}
	eventually(t, "it has the chats", func() bool { return len(routesOf(m)) == 1+len(more) && !m.isBehind() })
}

// aMember serves a thread without T3 and without a broker.
func aMember(t *testing.T) *member {
	t.Helper()
	store, err := openStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m := &member{runner: newRunner(t.Context(), newFakeT3(), store), conversation: newConversation(store.thread(threadID)), cards: newCards(), canPermSession: true, canT3Policy: true}
	m.id = threadID
	return m
}

func TestABoardComesDuringATelegramTurn(t *testing.T) {
	server, chat := newFakeT3(), newFakeBroker(t)
	chat.canType, chat.notice = true, "a notice"
	m := startAdapter(t, server, t.TempDir()).members[threadID]
	server.waitsForAnswers()
	chat.push(message(1, "work"))
	waitForTexts(t, server, 1)
	server.tell(asksFor("a", 10, "one")...)
	expect(t, server, chat, []string{"run this command: one"}, []string{})
	topic := m.chat()
	chat.set(func() { chat.deaf = topic.Route })
	trying := &handover{ID: "x" + chatMark(topic.Route), Keys: []string{"x"}}
	_ = m.change(func() { m.say(topic, "a line"); topic.Trying = trying })

	route, output := board(12), alpha()
	chat.set(func() {
		chat.more = []ipc.RouteRef{route}
		_ = chat.conn.WriteJSON(ipc.AttachedMsg{Op: ipc.OpAttached, OK: true, Channel: route.Channel, ChatID: route.ChatID, Name: route.Name, Notice: "the board's link",
			Routes: []ipc.RouteRef{alpha(), route}, Output: &output, Capabilities: &c3types.Capabilities{Channel: "board"},
			ChannelCaps: map[string]*c3types.Capabilities{"board": {Channel: "board"}, "telegram": {Channel: "telegram", Typing: true}}})
	})
	eventually(t, "the board is there", func() bool { return slices.Equal(routesOf(m), []string{topic.Route, "board/12"}) })
	settle()
	m.locked(func() {
		if m.Chats[0] != topic || len(topic.Outbox) != 1 || len(topic.posted) != 1 || topic.Trying != trying || topic.Notice != "" || topic.NeedsSheet {
			t.Errorf("the topic is %+v, on its way to T3 is %v", topic, topic.Trying)
		}
		if other := m.Chats[1]; other.Notice != "" || other.NeedsSheet || other.Agent == "" || len(other.Outbox) != 0 {
			t.Errorf("the board is %+v", other)
		}
	})
	if rules := m.manual(m.Chats[1]); m.Chats[1].SheetDigest != sheetDigest(rules, sheetReplyDirect, true) { // else its first message brings them again
		t.Errorf("the notice counts as other rules than %q", rules)
	}
	chat.set(func() { chat.deaf, chat.typed = "", 0 })
	chat.tapOn(1, "allow")
	eventually(t, "typing goes on", func() (isShown bool) { chat.set(func() { isShown = chat.typed > 2 }); return isShown })
	server.answer("42")
	lines := []string{"run this command: one", "a line", "#1 allow", "42"}
	eventually(t, "the topic has it all", func() bool { return len(chat.received()) >= len(lines) })
	settle()
	got := chat.received()
	slices.Sort(got)
	if slices.Sort(lines); !slices.Equal(got, lines) {
		t.Errorf("the chats have %q, want %q", got, lines)
	}
}

func TestAThreadLosesOneOfThreeChats(t *testing.T) {
	m := aMember(t)
	sync := func(routes ...ipc.RouteRef) (isChanged bool) {
		m.locked(func() { m.isChanged = false; m.syncChats(routes); isChanged = m.isChanged })
		return isChanged
	}
	sync(board(13), board(12), alpha(), webChat())
	if got := routesOf(m); !slices.Equal(got, []string{"telegram/-100/5", "web/1", "board/12", "board/13"}) {
		t.Fatalf("it has %q", got)
	}
	for i, route := range []ipc.RouteRef{alpha(), webChat(), board(12), board(13)} {
		m.pushed = append(m.pushed, &ipc.InboundMsg{Inbound: from(route, int64(i), "hello")})
	}
	chats := slices.Clone(m.Chats)
	chats[0].Outbox = []outgoing{{Text: "42"}}
	chats[0].Trying, m.Output, m.overtaking = &handover{ID: "x"}, "board/12", "x"
	chats[0].tapped["card"], chats[1].tapped["card"] = "allow", "chat"
	pushed := func() (ids []int64) {
		for _, push := range m.pushed {
			ids = append(ids, push.Inbound.MessageID)
		}
		return ids
	}

	if sync(webChat(), alpha(), board(12), board(13)) || !slices.Equal(m.Chats, chats) || len(m.pushed) != 4 {
		t.Error("the same chats once more changed something")
	}
	if isChanged := sync(alpha(), webChat(), board(13)); !isChanged || !slices.Equal(m.Chats, []*chatState{chats[0], chats[1], chats[3]}) {
		t.Errorf("without a board it has %q", routesOf(m))
	}
	if !slices.Equal(pushed(), []int64{0, 1, 3}) || chats[0].Trying == nil || m.Output != "" || m.overtaking == "" || chats[0].tapped["card"] == "" || len(chats[0].Outbox) != 1 {
		t.Errorf("as a board went, there is %v pushed, %v on its way, output %q, %q", pushed(), chats[0].Trying, m.Output, chats[0].tapped)
	}
	if sync(webChat(), board(13)); !slices.Equal(pushed(), []int64{1, 3}) || m.overtaking != "" || len(chats[0].tapped) != 0 || chats[1].tapped["card"] != "chat" {
		t.Errorf("as the topic went, there is %v pushed, %q", pushed(), chats[0].tapped)
	}
	if sync(alpha(), webChat(), board(13)); m.Chats[0] == chats[0] || len(m.Chats[0].Outbox) != 0 || m.Chats[0].Trying == nil || m.has(chats[0]) {
		t.Error("a chat that was taken back has what the lost one had")
	}
	m.working.Wait()
}

// A release and a refused recover, as this broker answers them.
func TestWhichChatsAnAnswerLeaves(t *testing.T) {
	_, chat, adapter := connectedChat(t)
	m := adapter.members[threadID]
	withMore(t, chat, m, board(12), board(13))
	chat.set(func() {
		_ = chat.conn.WriteJSON(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Err: "not now"})
	})
	settle()
	if got := routesOf(m); len(got) != 3 {
		t.Errorf("a refusal left %q", got)
	}
	m.setRoute([]ipc.RouteRef{board(12), alpha()}, nil)
	if got := routesOf(m); !slices.Equal(got, []string{"telegram/-100/5", "board/12"}) {
		t.Errorf("a release left %q", got)
	}
	for _, title := range []string{"Route taken", "Board closed", "Board handed over", "Output route changed"} {
		withMore(t, chat, m, board(12), board(13))
		chat.set(func() {
			chat.more = []ipc.RouteRef{board(13)}
			_ = chat.conn.WriteJSON(ipc.InboundMsg{Op: ipc.OpInbound, Inbound: c3types.Inbound{Kind: c3types.InboundSystem, Event: &c3types.InboundEvent{System: &c3types.SystemEvent{Title: title}}}})
		})
		eventually(t, title, func() bool { return slices.Equal(routesOf(m), []string{"telegram/-100/5", "board/13"}) })
	}
}

func TestStopHoldsBackEachChatUntilItWritesAgain(t *testing.T) {
	t.Run("pushed", func(t *testing.T) { stopWithTwoChats(t, false) })
	t.Run("in the broker's queue", func(t *testing.T) { stopWithTwoChats(t, true) })
}

func stopWithTwoChats(t *testing.T, isBehind bool) {
	server, chat, adapter := connectedChat(t)
	m := adapter.members[threadID]
	withMore(t, chat, m, webChat())
	server.refuses(func(command map[string]any) error {
		if command["type"] == "thread.stop" {
			return nil
		}
		return &t3.CallError{Reason: "Not now."}
	})
	chat.push(message(1, "in the topic"))
	chat.push(from(webChat(), 900, "in the web chat"))
	refused := "T3 doesn't take your message: Not now. C3 keeps it and tries again."
	eventually(t, "the refusals", func() bool { return len(chat.received()) > 1 })
	settle()
	if lines := chat.received(); !slices.Equal(slices.Sorted(slices.Values(lines)), []string{refused, "web/1: " + refused}) {
		t.Errorf("the chats have %q", lines)
	}
	chat.push(message(2, "/stop"))
	held := heldBack + "the turn was stopped" + goesFirst
	eventually(t, "both chats are told", func() bool {
		return slices.Contains(chat.received(), held) && slices.Contains(chat.received(), "web/1: "+held)
	})
	server.refuses(nil)
	if isBehind {
		m.asked.Add(1)
	}
	eventually(t, "the /stop leaves the queue", func() bool { return chat.queued() == 2 && !m.isBehind() })
	settle()
	if texts := server.texts(); len(texts) != 0 {
		t.Fatalf("nobody wrote again, and the agent got %q", texts)
	}
	fetches := func() (count int) { chat.set(func() { count = chat.fetches }); return count }
	before := fetches()
	for range 5 {
		settle()
	}
	if now := fetches(); now != before {
		t.Errorf("nothing changed, and it looked into the queue %d times", now-before)
	}
	chat.push(from(webChat(), 901, "web again"))
	eventually(t, "the web chat's messages", func() bool { return strings.Contains(strings.Join(server.texts(), ""), "web again") })
	settle()
	if texts := strings.Join(server.texts(), ""); !strings.Contains(texts, "in the web chat") || strings.Contains(texts, "in the topic") {
		t.Errorf("as the web chat wrote, the agent got %q", texts)
	}
	eventually(t, "the web chat's messages leave the queue", func() bool { return chat.queued() == 1 })
	chat.push(message(3, "topic again"))
	waitForEmptyQueue(t, chat)
	for _, text := range []string{"in the topic", "topic again", "in the web chat", "web again"} {
		if texts := strings.Join(server.texts(), ""); strings.Count(texts, text) != 1 {
			t.Errorf("%q isn't there once: %q", text, texts)
		}
	}
}

// T3 answers a number that it knows with the old refusal, whatever chat the message came from.
func TestNumbersGoOnWhenAChatIsLostAndTakenBack(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	m, tried := adapter.members[threadID], []string{}
	server.refuses(func(command map[string]any) error {
		tried = append(tried, command["commandId"].(string))
		return &t3.CallError{Reason: "Not now."}
	})
	chat.push(message(1, "hello"))
	eventually(t, "refusals", func() (areSome bool) { server.set(func() { areSome = len(tried) > 1 }); return areSome })
	m.setRoute(nil, nil)
	count, refused := 0, int64(0)
	settle()
	server.set(func() { count = len(tried) })
	m.locked(func() { refused = m.Refused })
	if refused != int64(count) {
		t.Fatalf("%d refusals, and it knows of %d", count, refused)
	}
	server.refuses(nil)
	if _, err := adapter.attach(t.Context(), threadID, &ipc.AttachReq{Op: ipc.OpAttach, Channel: "telegram", ChatID: -100, TopicID: alpha().TopicID}); err != nil {
		t.Fatal(err)
	}
	waitForTexts(t, server, 1)
	m.locked(func() { refused = m.Refused })
	if refused != int64(count) {
		t.Errorf("an old number was used again: %d refusals, then %d", count, refused)
	}
}

// C3 ended after a message left and before it noted that, in both directions.
func TestARestartWithSeveralChats(t *testing.T) {
	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	chat.more = []ipc.RouteRef{webChat(), board(12)}
	first := startAdapter(t, server, folder)
	m := first.members[threadID]
	eventually(t, "it has the chats", func() bool { return len(routesOf(m)) == 3 })
	chat.set(func() { chat.noAcks = true })
	chat.push(from(board(12), 7, "a comment"))
	waitForTexts(t, server, 1)
	first.stop()

	state, err := openStore(folder)
	if err != nil {
		t.Fatal(err)
	}
	thread := state.thread(threadID)
	thread.Chats[2].Trying = &handover{ID: strings.TrimPrefix(server.last()["messageId"].(string), messagePrefix), Keys: thread.Handed, Agent: thread.Chats[2].Agent}
	thread.Handed = nil
	thread.Chats[0].Outbox = []outgoing{{Text: "may have arrived", IsTrying: true}, {Text: "42"}}
	thread.Chats[1].Outbox = []outgoing{{Text: "43"}}
	if err := state.save(); err != nil {
		t.Fatal(err)
	}
	startAdapter(t, server, folder)
	server.answer("44")
	want := []string{inDoubt, "42", "web/1: 43", "board/12: 44 (to 7)"}
	eventually(t, "every chat has its own", func() bool { return len(chat.received()) >= len(want) })
	waitForEmptyQueue(t, chat)
	settle()
	got := chat.received()
	slices.Sort(got)
	if slices.Sort(want); !slices.Equal(got, want) || len(server.texts()) != 1 {
		t.Errorf("the chats have %q, want %q; the agent got %q", got, want, server.texts())
	}
}

func TestAChatThatCannotBeReachedHoldsUpNoOther(t *testing.T) {
	_, chat, adapter := connectedChat(t)
	m := adapter.members[threadID]
	withMore(t, chat, m, webChat())
	chat.set(func() { chat.deaf = alpha().Channel + "/-100/5" })
	_ = m.change(func() { m.say(m.Chats[0], "one"); m.say(m.Chats[1], "two") })
	waitForChat(t, chat, "web/1: two")
	chat.set(func() { chat.deaf = "" })
	waitForChat(t, chat, "web/1: two", "one")
}

// What was told, answered, closed and stopped in a chat stays so when the chat comes back, also after a restart.
func TestAChatThatComesBackGoesOn(t *testing.T) {
	m := aMember(t)
	sync := func(routes ...ipc.RouteRef) { m.locked(func() { m.syncChats(routes) }); m.working.Wait() }
	sync(alpha())
	chat := m.chat()
	chat.Replied, chat.RepliedAt, chat.Asked, chat.StoppedAt, chat.HasGuests, chat.Notice = "run:1", 4, []asked{{"c3:msg:x", 7}}, 8, true, "guests"
	chat.Said, chat.Answers, chat.Closed, chat.Told["raise"] = []string{"item:1", cardMark + "question"}, []string{"request:1"}, []string{"item:blocked"}, "archived"
	chat.Agent, chat.Pending, chat.Told["held"], chat.Told["T3"] = "claude", "c3:msg:x", "archived", "key"
	chat.Outbox, chat.Given, chat.CameAt = []outgoing{{Text: "42"}}, map[string]map[string]any{"a": nil}, map[string]time.Time{"a": {}}
	sync()
	if err := m.store.save(); err != nil {
		t.Fatal(err)
	}
	again, err := openStore(filepath.Dir(m.store.path))
	if err != nil {
		t.Fatal(err)
	}
	m.threadState = again.thread(threadID)
	sync(alpha())
	want := newChatState(chat.Route)
	want.Name = "alpha"
	want.Replied, want.RepliedAt, want.Asked, want.StoppedAt, want.Notice, want.HasGuests = "run:1", 4, chat.Asked, 8, "guests", true
	want.Said, want.Answers, want.Closed, want.Told["raise"], want.Agent, want.Pending = chat.Said[:1], chat.Answers, chat.Closed, "archived", "claude", "c3:msg:x"
	if back := m.chat(); m.has(chat) || !reflect.DeepEqual(back, want) || len(m.Past) != 0 {
		t.Errorf("it came back as %+v", back)
	}
	// What came after the reply still gets its answer, and the turn before it doesn't answer again.
	m.runs["run:1"], m.runs["run:2"] = t3.Run{ID: "run:1"}, t3.Run{ID: "run:2"}
	for run, isReplied := range map[string]bool{"run:1": false, "run:2": true} {
		if m.messages["c3:msg:x"] = (t3.Message{ID: "c3:msg:x", RunID: run}); m.isReplied(m.chat(), "run:1") != isReplied {
			t.Errorf("the next message is in %s, and the first turn's answer is due: %v", run, isReplied)
		}
	}
	for number := range int64(9) {
		sync(board(number))
	}
	isKept := func() bool {
		return len(m.Past) == mostPast && slices.ContainsFunc(m.Past, func(chat *chatState) bool { return chat.isTelegram() })
	}
	if sync(board(1)); !isKept() { // with what /stop holds back there
		t.Errorf("it remembers %d chats", len(m.Past))
	}
	for _, chat := range m.Past {
		chat.StoppedAt, chat.HasGuests = 0, false
	}
	if sync(alpha(), board(1), board(2), board(3), board(4), board(5), board(6)); m.chat().Replied != "run:1" {
		t.Error("it forgot the topic")
	}
	if sync(); !isKept() { // lost with six boards at once
		t.Errorf("it remembers %d chats, and not the topic", len(m.Past))
	}
}

func tookAway(route ipc.RouteRef) ipc.InboundMsg {
	return ipc.InboundMsg{Op: ipc.OpInbound, Inbound: c3types.Inbound{Kind: c3types.InboundSystem, Event: &c3types.InboundEvent{
		System: &c3types.SystemEvent{Title: "Route taken", Route: routeID(route)}}}}
}

// loseAndTakeBack gives the topic to another session, and back to the thread after what happens between. If nobody has
// used the thread for a while, C3 doesn't serve it meanwhile.
func loseAndTakeBack(t *testing.T, chat *fakeBroker, adapter *adapter, isLetGo bool, between func()) {
	t.Helper()
	if m := adapter.members[threadID]; isLetGo {
		m.locked(func() { m.lastUsed = time.Now().Add(-2 * time.Hour) })
	}
	chat.set(func() { chat.refuses = true; _ = chat.conn.WriteJSON(tookAway(alpha())) })
	eventually(t, "the topic is gone", func() bool { return len(adapter.store.connected()) == 0 })
	if isLetGo {
		eventually(t, "it is let go", func() bool { adapter.mu.Lock(); defer adapter.mu.Unlock(); return adapter.members[threadID] == nil })
	}
	between()
	if _, err := adapter.attach(t.Context(), threadID, &ipc.AttachReq{Op: ipc.OpAttach, Channel: "telegram", ChatID: -100, TopicID: alpha().TopicID}); err != nil {
		t.Fatal(err)
	}
}

func TestWhatStopHeldBackStaysSoWhenTheTopicComesBack(t *testing.T) {
	for name, isLetGo := range map[string]bool{"served meanwhile": false, "let go meanwhile": true} {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := connectedChat(t)
			m := adapter.members[threadID]
			server.refuses(func(command map[string]any) error {
				if command["type"] == "message.dispatch" {
					return t3.ErrDown
				}
				return nil
			})
			chat.push(message(1, "delete the folder"))
			settle()
			chat.push(message(2, "/stop"))
			eventually(t, "the stop", func() (isStopped bool) { m.locked(func() { isStopped = m.chat().StoppedAt != 0 }); return isStopped })
			settle()
			loseAndTakeBack(t, chat, adapter, isLetGo, func() { server.refuses(nil) })
			for range 5 {
				settle()
			}
			if texts := server.texts(); len(texts) != 0 {
				t.Fatalf("nobody wrote, and the agent got %q", texts)
			}
			chat.push(message(3, "go on"))
			waitForEmptyQueue(t, chat)
			if texts := strings.Join(server.texts(), ""); !strings.Contains(texts, "delete the folder") || !strings.Contains(texts, "go on") {
				t.Errorf("the agent got %q", texts)
			}
		})
	}
}

// T3 took a message and didn't answer in time. It shows the message while another session has the topic.
func TestAMessageInDoubtGoesInOnceWhenTheTopicComesBack(t *testing.T) {
	for name, test := range map[string]struct{ hasMore, isLetGo bool }{"alone": {}, "with another beside it": {hasMore: true}, "let go meanwhile": {true, true}} {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := connectedChat(t)
			m := adapter.members[threadID]
			tries := 0
			server.set(func() {
				server.refuse = func(command map[string]any) error {
					if command["type"] != "message.dispatch" {
						return nil
					}
					if tries++; tries > 1 {
						return t3.ErrSilent
					}
					server.hidden = len(server.events)
					return nil
				}
				server.after = func(command map[string]any) error {
					if command["type"] == "message.dispatch" {
						return t3.ErrSilent
					}
					return nil
				}
			})
			chat.push(message(1, "pay the invoice"))
			waitForChat(t, chat, noAnswer)
			loseAndTakeBack(t, chat, adapter, test.isLetGo, func() {
				settle()
				server.set(func() { server.hidden, server.refuse, server.after = 0, nil, nil })
				if !test.isLetGo {
					eventually(t, "T3 shows the message", func() (isShown bool) { m.locked(func() { isShown = len(m.messages) == 1 }); return isShown })
					m.locked(func() {
						if m.Past[0].Trying != nil {
							t.Error("it counts as in doubt still")
						}
					})
				}
				if test.hasMore {
					chat.set(func() { chat.queue = append(chat.queue, message(2, "two")) })
				}
			})
			waitForEmptyQueue(t, chat)
			settle()
			if count := strings.Count(strings.Join(server.texts(), ""), "pay the invoice"); count != 1 {
				t.Errorf("the agent got it %d times", count)
			}
		})
	}
}

// The agent took the topic back before the broker said which chats the thread has. Until then nothing goes in from there.
func TestATopicTakenAndTakenBackAtOnce(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	m, route := adapter.members[threadID], alpha()
	var first *chatState
	m.locked(func() {
		first, m.Access = m.chat(), &access{Mode: "full-access", Low: "auto", Stage: accessWanted}
	})
	server.refuses(func(map[string]any) error { return t3.ErrDown })
	chat.push(message(1, "hello"))
	settle()
	chat.set(func() { chat.isMute = true; _ = chat.conn.WriteJSON(tookAway(route)) })
	settle()
	server.refuses(nil)
	settle()
	if texts := server.texts(); len(texts) != 0 {
		t.Errorf("another session has the topic, and the agent got %q", texts)
	}
	chat.set(func() {
		chat.isMute = false
		_ = chat.conn.WriteJSON(ipc.AttachedMsg{Op: ipc.OpAttached, OK: true, Channel: route.Channel, ChatID: route.ChatID, TopicID: route.TopicID, Routes: []ipc.RouteRef{route}, Output: &route})
	})
	waitForTexts(t, server, 1)
	m.locked(func() {
		if m.has(first) || m.Access != nil {
			t.Errorf("the lost chat left %+v", m.Access)
		}
	})
	m.lost("telegram/-100/6")
	if m.topic() != "alpha" {
		t.Error("it gave up a chat because of another one")
	}
}

// A release between the two would leave a chat that the broker no longer holds.
func TestTheRoutesAndTheChatsChangeAtOnce(t *testing.T) {
	_, _, adapter := connectedChat(t)
	m, route := adapter.members[threadID], alpha()
	m.store.Lock()
	done := make(chan struct{})
	go func() { m.setRoute([]ipc.RouteRef{route}, &route); close(done) }()
	settle()
	if m.session.RouteMu.TryLock() {
		m.session.RouteMu.Unlock()
		t.Error("the routes can change while the chats don't follow yet")
	}
	m.store.Unlock()
	<-done
}

// Else the look at the queue can come before the new chat is there, and nothing starts another.
func TestTheQueueIsLookedAtOnlyWhenTheChatsAreKnown(t *testing.T) {
	_, chat, adapter := connectedChat(t)
	m, route := adapter.members[threadID], alpha()
	eventually(t, "it is quiet", func() bool { return !m.isBehind() })
	m.store.Lock()
	before := m.asked.Load()
	chat.set(func() {
		_ = chat.conn.WriteJSON(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Routes: []ipc.RouteRef{route}, Output: &route})
	})
	settle()
	if m.asked.Load() != before {
		t.Error("it would look too early")
	}
	m.store.Unlock()
	eventually(t, "the look", func() bool { return m.asked.Load() > before })
}

// T3 takes a while to lower the mode, and the topic goes to another session meanwhile.
func TestAMessageFromALostChatLetsNothingGo(t *testing.T) {
	server, _, adapter := connectedChat(t)
	m := adapter.members[threadID]
	server.set(func() { server.setMode("full-access") })
	server.tell(`run.updated {"id":"run:7","ordinal":7,"status":"queued","userMessageId":"typed:1","queueHeld":true}`, `message.updated {"id":"typed:1","runId":"run:7","createdBy":"user","text":"later"}`)
	eventually(t, "T3 holds one back", func() (isHeld bool) { m.locked(func() { isHeld = len(m.held()) == 1 }); return isHeld })
	server.refuses(func(command map[string]any) error {
		if command["type"] == "thread.runtime-mode.set" {
			m.setRoute(nil, nil)
		}
		return nil
	})
	if err := m.dispatch(t.Context(), m.chat(), handover{ID: "x"}, []c3types.Inbound{message(1, "hello")}, ""); !errors.Is(err, errElsewhere) {
		t.Errorf("it went in: %v", err)
	}
	if kinds := server.kinds(); !slices.Equal(kinds, []string{"thread.runtime-mode.set"}) {
		t.Errorf("T3 got %q", kinds)
	}
}

// The next chat has nothing to do with the /stop, so it gets no button to kill the agent.
func TestAStopFromALostChatIsNotWatched(t *testing.T) {
	_, chat, adapter := chatting(t)
	m := adapter.members[threadID]
	eventually(t, "C3 knows the run", func() (isKnown bool) { m.locked(func() { isKnown = isAtWork(m.runs["run:1"]) }); return isKnown })
	lost := m.chat()
	m.locked(func() { m.stopper = lost })
	moveTo(t, chat, adapter)
	m.watchStop(lost, "run:1", m.stops)
	m.locked(func() {
		if m.Stuck != "" {
			t.Error("the next chat is offered to kill the agent")
		}
	})
}

func TestAPlainQuestionComesAgainWithItsChat(t *testing.T) {
	server, chat, adapter := chatting(t)
	server.tell(asks("a", 10, `[{"id":"q","question":"Delete the old database?"}]`)...)
	waitForCame(t, adapter)
	loseAndTakeBack(t, chat, adapter, false, settle)
	eventually(t, "the question again", func() bool { return len(chat.received()) == 2 })
	waitForCame(t, adapter)
	chat.push(writtenNext(2, "yes"))
	eventually(t, "the answer", func() bool { return len(server.answers()) == 1 })
}

func TestWhatAChatKeepsWhenItIsLost(t *testing.T) {
	m := aMember(t)
	m.locked(func() {
		unnamed := newChatState("") // from an older file
		m.Chats = []*chatState{unnamed}
		m.syncChats([]ipc.RouteRef{webChat()})
		if len(m.Past) != 0 || len(m.Lost) != 0 || m.has(unnamed) {
			t.Errorf("of a chat that nobody can name it keeps %+v, %q", m.Past, m.Lost)
		}
		m.Chats = []*chatState{unnamed}
		m.syncChats([]ipc.RouteRef{webChat(), alpha()})
		if len(m.Past) != 0 || len(m.Lost) != 0 || m.Chats[0] != unnamed || unnamed.Route != routeID(alpha()) {
			t.Errorf("the broker named the chat, and it is %+v; lost: %+v", m.Chats[0], m.Past)
		}
		for _, chat := range m.Chats {
			m.tell(chat, "raise", "key", "T3 refused.")
		}
		m.Chats[1].Outbox = []outgoing{{Text: "42"}} // the line was sent
		m.pushed = []*ipc.InboundMsg{{Inbound: message(1, "hello")}}
		if m.syncChats(nil); len(m.pushed) != 0 {
			t.Error("another session can have it by now, and it would still go in")
		}
		m.syncChats([]ipc.RouteRef{alpha(), webChat()})
		if len(m.Chats[0].Told) != 0 || m.Chats[1].Told["raise"] != "key" {
			t.Errorf("it counts as told: %v in the topic, %v in the web chat", m.Chats[0].Told, m.Chats[1].Told)
		}
	})
}

func TestNothingIsDoneForALostChat(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	m, route := adapter.members[threadID], alpha()
	lost := m.chat()
	m.locked(func() { lost.Pending = "c3:msg:x" })
	accepted := served{m}.Replying(routeID(alpha()), true)
	m.setRoute(nil, nil)
	server.set(func() { server.setMode("full-access") })
	waitForThread(t, adapter, "full access", func(thread t3.Thread) bool { return thread.RuntimeMode == "full-access" })
	if err := m.dispatch(t.Context(), lost, handover{ID: "x"}, []c3types.Inbound{message(1, "hello")}, ""); !errors.Is(err, errElsewhere) {
		t.Errorf("a message from a lost chat: %v", err)
	}
	if err := m.answerBlocked(lost, card{id: "x"}); err == nil {
		t.Error("a tap from a lost chat went through")
	}
	if err := accepted(); err != nil {
		t.Fatal(err)
	}
	m.setRoute([]ipc.RouteRef{route}, &route) // its successor has the same route
	m.locked(func() {
		m.say(lost, "a line")
		m.sayWith(lost, "x", "an offer")
		m.tell(lost, "held", "x", "held")
		m.once(lost, "x", outgoing{Text: "once"})
		if len(lost.Outbox) != 0 || len(lost.Told) != 0 || lost.Pending == "" {
			t.Errorf("the lost chat has %+v", lost)
		}
		lost.Outbox = []outgoing{{Text: "42"}}
	})
	if m.sendNext(lost) || len(chat.received()) != 0 {
		t.Errorf("what was for the lost chat went out: %q", chat.received())
	}
	if got := server.taken(); len(got) != 0 {
		t.Errorf("T3 got %v", got)
	}
}

func TestAnOutboxThatRestsIsLeftAlone(t *testing.T) {
	_, chat, adapter := connectedChat(t)
	m, resting := adapter.members[threadID], &chatState{restsTill: time.Now().Add(time.Hour)}
	m.locked(func() {
		*resting = chatState{Route: m.chat().Route, restsTill: resting.restsTill, Outbox: []outgoing{{Text: "42"}}}
		m.Chats = []*chatState{resting}
	})
	if m.sendNext(resting) || len(chat.received()) != 0 {
		t.Errorf("it was sent: %q", chat.received())
	}
}

func TestTheStatusTellsOfAnAnswerThatIsNotInTheChatYet(t *testing.T) {
	a := withMode(t, "codex", "auto")
	m := a.member()
	runs := "[]"
	hasUnsent := func() bool {
		a.server.set(func() { a.server.projection = fmt.Sprintf(`{"thread":{"id":%q},"runs":%s}`, threadID, runs) })
		answer, err := a.adapter.answer(t.Context(), ipc.T3Request{Action: ipc.T3Status, ThreadID: threadID})
		if err != nil {
			t.Fatal(err)
		}
		return answer.Status.HasUnsent
	}
	eventually(t, "all is told", func() bool { return !hasUnsent() })
	if runs = `[{"id":"run:9","status":"queued"}]`; !hasUnsent() {
		t.Error("nothing says that a message waits in T3 for its turn")
	}
	runs = "[]"
	m.locked(func() {
		m.chat().restsTill = time.Now().Add(time.Hour) // as when Telegram asked for a pause
		m.chat().Outbox = []outgoing{{Text: "42"}}
	})
	if !hasUnsent() {
		t.Error("nothing says that an answer waits")
	}
}

func TestAStopLetsTheNextTryBegin(t *testing.T) {
	m := aMember(t)
	m.locked(func() { m.syncChats([]ipc.RouteRef{alpha()}) })
	before := m.situation()
	if m.chat().StoppedAt = 5; m.situation() == before {
		t.Error("a /stop changes nothing for what waits")
	}
}

func TestWhichMessageCameTooLate(t *testing.T) {
	m := aMember(t)
	m.locked(func() { m.syncChats([]ipc.RouteRef{alpha()}) })
	chat := m.chat()
	mine, others := messagePrefix+"b"+chatMark(chat.Route), messagePrefix+"a"+chatMark("board/12")
	m.items = map[string]t3.TurnItem{
		"other":   {ID: "other", RunID: "run:1", Type: "user_message", Ordinal: 30, MessageID: others},
		"closing": {ID: "closing", RunID: "run:1", Type: "assistant_message", Status: "completed", Text: "Done.", Ordinal: 40},
		"mine":    {ID: "mine", RunID: "run:1", Type: "user_message", Ordinal: 50, MessageID: mine},
	}
	chat.Pending, chat.Replied, chat.RepliedAt = mine, "run:1", 20
	if !m.isTooLate(chat, "run:1") {
		t.Error("another chat's message counts as one that this one still waits for")
	}
	m.items["earlier"] = t3.TurnItem{ID: "earlier", RunID: "run:1", Type: "user_message", Ordinal: 25, MessageID: messagePrefix + "c" + chatMark(chat.Route)}
	m.items["reply"] = t3.TurnItem{ID: "reply", RunID: "run:1", Type: "dynamic_tool", Status: "completed", Ordinal: 35, ToolName: toolNames("reply")[0]}
	m.messages["other"] = t3.Message{ID: others, RunID: "run:1"}
	if m.isTooLate(chat, "run:1") {
		t.Error("a reply that can have been for the other chat counts")
	}
	if delete(m.messages, "other"); !m.isTooLate(chat, "run:1") {
		t.Error("a reply after its last message doesn't count")
	}
	// Antigravity's Run mcp_c3_t3_reply counts when it carries text or a media caption, and not for bare media-only.
	m.items["reply"] = t3.TurnItem{ID: "reply", RunID: "run:1", Type: "dynamic_tool", Status: "completed", Ordinal: 35, ToolName: "Run mcp_c3_t3_reply",
		Input: json.RawMessage(`{"text":"","media":[{"path":"/tmp/a.pdf"}]}`)}
	if m.isTooLate(chat, "run:1") {
		t.Error("bare media-only Antigravity reply should not count as replied in isTooLate")
	}
	m.items["reply"] = t3.TurnItem{ID: "reply", RunID: "run:1", Type: "dynamic_tool", Status: "completed", Ordinal: 35, ToolName: "Run mcp_c3_t3_reply",
		Input: json.RawMessage(`{"text":"","media":[{"path":"/tmp/a.png","caption":"The chart"}]}`)}
	if !m.isTooLate(chat, "run:1") {
		t.Error("captioned Antigravity Run mcp_c3_t3_reply should count in isTooLate")
	}
	if chat.Replied = "run:0"; m.isTooLate(chat, "run:1") {
		t.Error("a reply in another run counts")
	}
}

func TestAReplyCountsForTheRunThatMadeIt(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	m := adapter.members[threadID]
	chat.push(message(1, "one"))
	waitForTexts(t, server, 1)
	run := func() (run string) { m.locked(func() { run = m.currentRun() }); return run }
	eventually(t, "the first run", func() bool { return run() != "" })
	first, accepted := run(), served{m}.Replying(routeID(alpha()), true)
	server.answer("ONE")
	chat.push(message(2, "two"))
	waitForTexts(t, server, 2)
	eventually(t, "the second run", func() bool { return run() != first })
	if err := accepted(); err != nil {
		t.Fatal(err)
	}
	m.locked(func() {
		if m.chat().Replied != first {
			t.Errorf("a reply from %s counts for %s", first, m.chat().Replied)
		}
	})
}

// The question of an agent went to a chat with guests, and the thread moved before C3 heard so.
func TestGuestsAreNotedWhereTheyAre(t *testing.T) {
	_, _, adapter := connectedChat(t)
	m := adapter.members[threadID]
	refused := func(route string) []byte {
		raw, _ := json.Marshal(ipc.AskRegisteredMsg{Op: ipc.OpAskRegistered, AskID: "a", Err: "guests", IsGuestChat: true, OnlyRoute: route})
		return raw
	}
	if m.takeCardFrame(refused("telegram/-200/9")); m.chat().mayHaveGuests() {
		t.Error("the topic has the guests of another")
	}
	if m.takeCardFrame(refused(routeID(alpha()))); !m.chat().mayHaveGuests() {
		t.Error("the topic's guests aren't noted")
	}
}

func TestT3ComesBackDuringTheLookAtTheQueue(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	m := adapter.members[threadID]
	server.set(func() { server.isDown = true })
	eventually(t, "T3 is away", func() (isAway bool) { m.locked(func() { isAway = !m.isCurrent }); return isAway })
	chat.set(func() { chat.queue = append(chat.queue, message(8, "hello")) })
	m.asked.Add(1)
	away := "T3 isn't running, or C3 can't reach it. Your messages are kept."
	waitForChat(t, chat, away)
	chat.set(func() {
		chat.onFetch = func() {
			m.locked(func() { m.isCurrent = true })
			server.set(func() { server.isDown = false })
		}
	})
	waitForTexts(t, server, 1)
	settle()
	waitForChat(t, chat, away)
}

func TestASecondStopHoldsToo(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	stops := func() (count int) {
		for _, command := range server.taken() {
			if command["type"] == "thread.stop" {
				count++
			}
		}
		return count
	}
	server.refuses(func(command map[string]any) error {
		if command["type"] == "thread.stop" {
			return nil
		}
		return &t3.CallError{Reason: "Not now."}
	})
	stoppedAt := func() (at int64) {
		m := adapter.members[threadID]
		m.locked(func() { at = m.chat().StoppedAt })
		return at
	}
	chat.push(message(1, "hello"))
	chat.push(message(2, "/stop"))
	eventually(t, "the first stop", func() bool { return stoppedAt() == 2 })
	server.refuses(nil)
	chat.push(message(3, "/stop"))
	eventually(t, "the second", func() bool { return stoppedAt() == 3 })
	settle()
	if texts := server.texts(); len(texts) != 0 || stops() != 2 {
		t.Fatalf("after two stops the agent got %q, and T3 %d", texts, stops())
	}
	chat.push(message(4, "go on"))
	waitForEmptyQueue(t, chat)
	if texts := strings.Join(server.texts(), ""); strings.Count(texts, "hello") != 1 || strings.Count(texts, "go on") != 1 {
		t.Errorf("then it got %q", texts)
	}
}

// The older of two can be the one looked at last: it was pushed, and the newer waits in the broker's queue.
func TestTheNewerStopCounts(t *testing.T) {
	server, _, adapter := connectedChat(t)
	m := adapter.members[threadID]
	server.refuses(func(command map[string]any) error {
		if command["type"] == "thread.stop" {
			return nil
		}
		return t3.ErrDown
	})
	m.locked(func() { m.pushed = []*ipc.InboundMsg{{Inbound: message(5, "/stop")}} })
	queue := []c3types.Inbound{message(6, "hello"), message(9, "/stop")}
	if err := m.handOverOrStop(t.Context(), queue[:1], queue); !errors.Is(err, errHeld) {
		t.Error(err)
	}
	if at := m.chat().StoppedAt; at != 9 {
		t.Errorf("held back up to %d", at)
	}
}

func TestOnlyTheChatThatWaitsHearsThatT3IsAway(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	m := adapter.members[threadID]
	withMore(t, chat, m, board(12))
	server.set(func() { server.isDown = true })
	eventually(t, "T3 is away", func() (isAway bool) { m.locked(func() { isAway = !m.isCurrent }); return isAway })
	chat.push(from(board(12), 7, "a comment"))
	waitForChat(t, chat, "About board:plan:\nT3 isn't running, or C3 can't reach it. Your messages are kept.") // a board keeps no such lines
	m.locked(func() { m.pushed = nil })                                                                        // as after a restart: it waits in the broker's queue only
	m.asked.Add(1)
	chat.set(func() { chat.queue = append(chat.queue, message(8, "hello")) })
	waitForChat(t, chat, "About board:plan:\nT3 isn't running, or C3 can't reach it. Your messages are kept.", "T3 isn't running, or C3 can't reach it. Your messages are kept.")
}

func TestAChatThatComesLateHearsWhatIsWrongWithT3(t *testing.T) {
	_, chat, adapter := connectedChat(t)
	m := adapter.members[threadID]
	adapter.heard(t3.ErrNoKey)
	text := "T3 no longer accepts C3's key; run `c3-broker t3 on`. Your messages are kept."
	waitForChat(t, chat, text)
	withMore(t, chat, m, board(12), webChat())
	waitForChat(t, chat, text, "web/1: "+text)
}

// The word of a chat that is gone counts for nothing: neither as a yes, nor by its absence as a no.
func TestATapInALostChatDecidesNothing(t *testing.T) {
	server, chat, adapter := chatting(t)
	m := adapter.members[threadID]
	server.tell(asksFor("a", 10, "one")...)
	expect(t, server, chat, []string{"run this command: one"}, []string{})
	topic, asked := m.chat(), card{}
	m.locked(func() { asked = topic.posted[0] })
	m.decide(topic, asked) // the tap went with the chat, which is back
	m.setRoute(nil, nil)
	m.locked(func() { topic.tapped[asked.id] = "allow" })
	m.decide(topic, asked)
	if got := server.answers(); len(got) != 0 {
		t.Errorf("T3 has %q", got)
	}
}

func TestAFileThatComesAfterItsChatIsLost(t *testing.T) {
	for name, isAnswer := range map[string]bool{"in a message": false, "in an answer": true} {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := connectedChat(t)
			m := adapter.members[threadID]
			server.waitsForAnswers()
			if isAnswer {
				chat.push(message(1, "work"))
				waitForTexts(t, server, 1)
				server.tell(askedAt(asks("a", 10, "["+remove+"]"), time.Now().Add(-time.Minute), "run:1")...)
				eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
			}
			lines := chat.received()
			before, isDue := len(server.texts()), make(chan struct{})
			chat.set(func() { chat.slowFile = isDue })
			in := writtenNext(2, "this one")
			in.Attachments = []c3types.Attachment{{Kind: "photo", FileID: "file:1"}}
			chat.push(in)
			settle()
			m.setRoute(nil, nil)
			close(isDue)
			eventually(t, "the file comes", func() (isThere bool) { chat.set(func() { isThere = chat.slowFile == nil }); return isThere })
			settle()
			settle()
			if got := chat.received(); !slices.Equal(got, lines) || len(server.answers()) != 0 {
				t.Errorf("the chat has %q, T3 has %q", got, server.answers())
			}
			m.locked(func() {
				if len(server.texts()) != before || slices.Contains(m.Handed, keysOf(&in)[0]) || m.Chats != nil && m.chat().Trying != nil {
					t.Errorf("the agent got %q; handed over: %q", server.texts(), m.Handed)
				}
			})
		})
	}
}

func TestAStopHoldsUntilTheOwnerWritesAgain(t *testing.T) {
	own, theirs := message(5, "hello"), fromGuest(6, "me too")
	if waiting := []c3types.Inbound{own, theirs}; isLifted(waiting, 5) || !isLifted(append(waiting, message(7, "go on")), 5) {
		t.Error("a guest let go what the owner had written, or the owner couldn't")
	}
	if isLifted([]c3types.Inbound{own, message(7, "/stop")}, 5) {
		t.Error("another /stop let it go")
	}
}

func TestWhatIsOnlyForTelegram(t *testing.T) {
	topic, plan := newChatState(routeID(alpha())), newChatState("board/12")
	unmarked := messagePrefix + "x" // from before there were other chats
	if !topic.isOurs(unmarked) || plan.isOurs(unmarked) {
		t.Error("a message without a mark isn't Telegram's")
	}
	topic.HasGuests, plan.HasGuests = true, true
	if !topic.mayHaveGuests() || plan.mayHaveGuests() {
		t.Error("the owner's board counts as one that guests read")
	}
	_, chat, adapter := connectedChat(t)
	m := adapter.members[threadID]
	chat.set(func() { chat.refuses, chat.access = true, ipc.FullAccessKeep })
	_ = m.askWhichChats()
	eventually(t, "no chat", func() bool { return len(routesOf(m)) == 0 })
	if got := m.brokerOnAccess(t.Context(), ""); got != ipc.FullAccessNever {
		t.Errorf("without a chat that can say yes, full access is %q", got)
	}
}

func TestWhoAsksInAThreadWithSeveralChats(t *testing.T) {
	m := aMember(t)
	thread := served{m}
	if now := thread.Talk(); len(now.Chats) != 0 || now.IsByOperator || thread.Replying("", true)() != nil {
		t.Error("a thread without a chat speaks to one")
	}
	m.locked(func() { m.syncChats([]ipc.RouteRef{alpha(), webChat(), board(12)}) })
	sent := messagePrefix + "x" + chatMark("board/12")
	m.runs["run:1"] = t3.Run{ID: "run:1", Ordinal: 1, Status: "running", UserMessageID: sent}
	m.items["item:5"] = t3.TurnItem{ID: "item:5", RunID: "run:1", Type: "user_message", MessageID: sent, Ordinal: 5}
	if to, refusal := thread.Talk().place("reply", "", false); refusal != "" || to.Route != "board/12" {
		t.Errorf("it speaks to %+v, %q", to, refusal)
	}
	telegram, onBoard := m.Chats[0], m.Chats[2]
	onBoard.Pending = sent
	note := thread.Replying("board/12", true)
	m.items["item:6"] = t3.TurnItem{ID: "item:6", RunID: "run:1", Type: "user_message", MessageID: messagePrefix + "y" + chatMark("board/12"), Ordinal: 6} // while the reply was sent
	if err := note(); err != nil || onBoard.Replied != "run:1" || onBoard.RepliedAt != 5 || onBoard.Pending != "" || telegram.Replied != "" {
		t.Errorf("%v: the reply counts as %+v on the board, %+v in the topic", err, onBoard, telegram)
	}
	m.working.Wait()
}

func TestABrokerThatDoesNotSayWhichChatsIsRefused(t *testing.T) {
	for _, missing := range []string{threadCapability, ipc.CapabilityRoutes} {
		chat := newFakeBroker(t)
		chat.accepts = slices.DeleteFunc(chat.accepts, func(one string) bool { return one == missing })
		store, err := openStore(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := newRunner(t.Context(), newFakeT3(), store).connect(threadID); err == nil || !strings.Contains(err.Error(), "restart it") {
			t.Errorf("without %s it ended with %v", missing, err)
		}
		chat.set(func() {
			if asked, _ := chat.hello["capabilities"].([]any); !slices.Contains(asked, any(missing)) {
				t.Errorf("it asked for %v", asked)
			}
		})
	}
}

func TestAFileOfTheSecondVersion(t *testing.T) {
	folder := t.TempDir()
	path := filepath.Join(folder, "threads.json")
	second := []byte(`{"Version":2,"Told":["news"],"Left":[{"Agent":"claude","Session":"s","Thread":"loose"}],"Threads":{
		"connected":{"Folder":"/work","Sequence":7,"Closed":["request:1"],"Handed":["a"],"Chats":[{"Route":"telegram/-100/5","Refused":3,"Notice":"This chat has guests.","Outbox":[{"Text":"42"}],"Told":{"T3":"key"}}]},
		"loose":{"IsLoose":true,"Closed":["request:2"],"Trying":{"ID":"x"},"Access":{"Mode":"full-access","Stage":"wanted"},"Chats":[{"Route":"telegram/-100/6","Refused":4,"Outbox":[{"Text":"late"}]}]},
		"never had one":{"IsLoose":true,"Trying":{"ID":"x"},"Chats":[{"Route":"","Refused":1}]},
		"without a route":{"Trying":{"ID":"x"},"Access":{"Mode":"full-access","Stage":"wanted","IsUntold":true},"Chats":[{"Route":"","Refused":5}]}}}`)
	if err := os.WriteFile(path, second, 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := openStore(folder)
	if err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]struct{ chats, refused int }{"connected": {1, 3}, "loose": {0, 4}, "never had one": {0, 1}, "without a route": {1, 5}} {
		if thread := store.thread(id); len(thread.Chats) != want.chats || thread.Refused != int64(want.refused) {
			t.Errorf("%s has %d chats and %d refusals", id, len(thread.Chats), thread.Refused)
		}
	}
	for id, isTrying := range map[string]bool{"loose": true, "never had one": false, "without a route": false} {
		thread := store.thread(id)
		if hasTrying := slices.ContainsFunc(slices.Concat(thread.Chats, thread.Past), func(chat *chatState) bool { return chat.Trying != nil }); hasTrying != isTrying || thread.Access != nil && thread.Access.Stage != "" {
			t.Errorf("the next chat of %s gets %v, %+v", id, hasTrying, thread.Access)
		}
	}
	if past := store.thread("loose").Past; len(past) != 1 || !slices.Equal(past[0].Closed, []string{"request:2"}) || len(past[0].Outbox) != 0 || past[0].Told == nil {
		t.Errorf("of the chat that it had lost it knows %+v", past)
	}
	thread := store.thread("connected")
	if chat := thread.chat(); thread.Folder != "/work" || thread.Sequence != 7 || !slices.Equal(thread.Handed, []string{"a"}) || !slices.Equal(store.told, []string{"news"}) ||
		!slices.Equal(chat.Closed, []string{"request:1"}) || len(chat.Outbox) != 1 || chat.Notice == "" || chat.Told["T3"] != "key" || chat.unsent == nil || chat.isRefused == nil {
		t.Errorf("the thread is %+v, its chat %+v", thread, chat)
	}
	if got := store.connected(); !slices.Equal(got, []string{"connected", "without a route"}) {
		t.Errorf("connected: %q", got)
	}

	copied := path + ".before-3"
	if _, err := os.Stat(copied); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("copied before anything changed: %v", err)
	}
	if err := store.save(); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(copied); err != nil || !bytes.Equal(data, second) {
		t.Errorf("the copy has %s, %v", data, err)
	}
	if runtime.GOOS != "windows" {
		if info, err := os.Stat(copied); err != nil || info.Mode().Perm() != 0o600 {
			t.Errorf("the copy: %v, %v", info, err)
		}
	}
	again, err := openStore(folder)
	if err := errors.Join(err, os.Remove(copied)); err != nil {
		t.Fatal(err)
	}
	if session := (ipc.T3Session{Agent: "claude", ID: "s"}); store.leftBy(session) != "loose" || again.leftBy(session) != "loose" {
		t.Errorf("the session was in %q, then in %q", store.leftBy(session), again.leftBy(session))
	}
	if err := errors.Join(store.save(), again.save()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(copied); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a file of this version was copied: %v", err)
	}
}

func TestAFileWithAnyNumberOfChats(t *testing.T) {
	m := aMember(t)
	m.locked(func() { m.syncChats([]ipc.RouteRef{alpha(), webChat(), board(12)}) })
	m.working.Wait()
	m.locked(func() {
		m.Output, m.Refused = "web/1", 2
		m.Chats[1].RepliedAt, m.Chats[1].Asked, m.Chats[2].Closed = 5, []asked{{"x", 901}}, []string{"request:1"}
		m.store.thread("without").LeftAt = time.Now()
	})
	if err := m.store.save(); err != nil {
		t.Fatal(err)
	}
	again, err := openStore(filepath.Dir(m.store.path))
	if err != nil {
		t.Fatal(err)
	}
	before, _ := json.Marshal(m.store.threads)
	if after, _ := json.Marshal(again.threads); !bytes.Equal(before, after) || len(again.thread(threadID).Chats) != 3 || len(again.thread("without").Chats) != 0 {
		t.Errorf("read %s, want %s", after, before)
	}
	for _, chat := range again.thread(threadID).Chats {
		chat.Told["x"], chat.isRefused["x"], chat.unsent["x"] = "y", true, 1
	}
}

func TestEachMessageThatT3GetsIsNotedInItsChat(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	m := adapter.members[threadID]
	withMore(t, chat, m, board(12))
	chat.push(from(board(12), 7, "a comment"))
	waitForTexts(t, server, 1)
	waitForEmptyQueue(t, chat)
	m.locked(func() {
		if len(m.Chats[0].Asked) != 0 || len(m.Chats[1].Asked) != 1 || m.Chats[1].Asked[0].ID != 7 || m.Chats[0].Pending != "" || m.Chats[1].Pending == "" {
			t.Errorf("the topic is %+v, the board %+v", m.Chats[0], m.Chats[1])
		}
	})
	server.answer("42")
	waitForChat(t, chat, "board/12: 42 (to 7)")
}

func TestT3HoldsTheMessagesOfTwoChatsBack(t *testing.T) {
	m := aMember(t)
	m.locked(func() { m.syncChats([]ipc.RouteRef{alpha(), board(12)}) })
	m.working.Wait()
	for i, chat := range m.Chats {
		run := []string{"run:1", "run:2"}[i]
		m.runs[run] = t3.Run{ID: run, Ordinal: int64(i + 1), Status: "queued", QueueHeld: true, UserMessageID: messagePrefix + "x" + chatMark(chat.Route)}
	}
	now := time.Now()
	for _, at := range []time.Time{now, now.Add(2 * reasonPatience)} {
		m.tick(at)
	}
	if told := m.Chats[0].Outbox; len(told) != 2 || !strings.HasPrefix(told[0].Text, heldBack[:20]) || !strings.HasPrefix(told[1].Text, "About board:plan:\n"+heldBack[:20]) || len(m.Chats[1].Outbox) != 0 {
		t.Errorf("the topic has %+v, the board %+v", told, m.Chats[1].Outbox)
	}
	delete(m.runs, "run:1") // the topic's went in, and the board's still waits
	m.tick(now.Add(2 * reasonPatience))
	if !m.Chats[0].heldSince.IsZero() || m.Chats[1].heldSince.IsZero() {
		t.Error("one chat's wait counts for the other")
	}
}

func TestHowLongAThreadWithoutAChatIsKept(t *testing.T) {
	folder, now := t.TempDir(), time.Now()
	store, err := openStore(folder)
	if err != nil {
		t.Fatal(err)
	}
	past := []*chatState{newChatState("telegram/-100/5")}
	store.threads = map[string]*threadState{
		"left long ago":          {Past: past, LeftAt: now.Add(-keptAlone - time.Hour)},
		"left yesterday":         {Past: past, LeftAt: now.Add(-24 * time.Hour)},
		"served until C3 ended":  {Past: past},
		"has a chat, served ago": {Chats: past, LeftAt: now.Add(-keptAlone - time.Hour)},
	}
	if err := store.save(); err != nil {
		t.Fatal(err)
	}
	if store, err = openStore(folder); err != nil {
		t.Fatal(err)
	}
	if got := slices.Sorted(maps.Keys(store.threads)); !slices.Equal(got, []string{"has a chat, served ago", "left yesterday", "served until C3 ended"}) {
		t.Errorf("it keeps %q", got)
	}
	if left := store.threads["served until C3 ended"].LeftAt; left.Before(now) {
		t.Errorf("that one counts from %v", left)
	}
	m := aMember(t)
	if m.locked(func() { m.syncChats([]ipc.RouteRef{alpha()}) }); m.alone() != nil {
		t.Error("it lost no chat, and something stays")
	}
	m.locked(func() { m.Folder, m.Handed, m.Refused = "/work", []string{"key"}, 3; m.syncChats(nil) })
	if left := m.alone(); left == nil || left.Folder != "/work" || !slices.Equal(left.Handed, []string{"key"}) || left.Refused != 3 || len(left.Past) != 1 {
		t.Errorf("what stays is %+v", left)
	}
}

func TestADeletedThreadIsForgotten(t *testing.T) {
	for name, isLetGo := range map[string]bool{"while C3 serves it": false, "later": true} {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := connectedChat(t)
			m := adapter.members[threadID]
			isServed := func() bool { adapter.mu.Lock(); defer adapter.mu.Unlock(); return adapter.members[threadID] != nil }
			kept := func() (state *threadState) {
				m.locked(func() { state = adapter.store.threads[threadID] })
				return state
			}
			if isLetGo {
				m.locked(func() { m.lastUsed = time.Now().Add(-2 * time.Hour) })
			}
			chat.set(func() { chat.refuses = true; _ = chat.conn.WriteJSON(tookAway(alpha())) })
			if isLetGo {
				eventually(t, "it is let go", func() bool { return !isServed() })
				if state := kept(); state == nil || len(state.Past) != 1 || state.LeftAt.IsZero() {
					t.Fatalf("it keeps %+v", state)
				}
				server.set(func() { server.isGone = true })
				_, _ = adapter.attach(t.Context(), threadID, &ipc.AttachReq{Op: ipc.OpAttach, Channel: "telegram", ChatID: -100, TopicID: alpha().TopicID})
			} else {
				server.tell(`thread.deleted {"id":"thread:1","deletedAt":"2026-01-01"}`)
			}
			eventually(t, "it is forgotten", func() bool { return !isServed() && kept() == nil })
		})
	}
}

// Another session took the topic, the thread took it back, and only then the news of the first comes.
func TestLateNewsOfALossDropsNothing(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	m := adapter.members[threadID]
	var first *chatState
	m.locked(func() {
		first, m.Access = m.chat(), &access{Mode: "full-access", Low: "auto", Stage: accessWanted}
	})
	chat.set(func() { chat.isMute = true; _ = chat.conn.WriteJSON(tookAway(alpha())) })
	eventually(t, "the news", func() (isLeaving bool) { m.locked(func() { isLeaving = first.isLeaving }); return isLeaving })
	_ = m.change(func() { m.send(first, outgoing{Text: "42"}) })
	chat.push(message(1, "hello"))
	for range 3 {
		settle()
	}
	if texts, lines := server.texts(), chat.received(); len(texts)+len(lines) != 0 {
		t.Errorf("until the broker has said what is left, the agent got %q, the topic %q", texts, lines)
	}
	if err := m.answered(first, "request:1"); !errors.Is(err, errElsewhere) {
		t.Errorf("an answer counts: %v", err)
	}
	chat.set(func() { chat.isMute = false })
	if err := m.askWhichChats(); err != nil {
		t.Fatal(err)
	}
	waitForTexts(t, server, 1)
	eventually(t, "the answer", func() bool { return slices.Contains(chat.received(), "42") })
	m.locked(func() {
		if m.chat() != first || len(m.Past) != 0 || len(m.Lost) != 0 {
			t.Errorf("the chat is %+v, lost %+v", m.chat(), m.Past)
		}
	})
}

// The owner began anew in the web chat while a message from the lost topic was in doubt.
func TestAMessageFromBeforeANewContextDoesNotUseItUp(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	m := adapter.members[threadID]
	withMore(t, chat, m, webChat())
	old := &handover{ID: "old", IsFresh: true}
	m.locked(func() {
		m.Chats[0].Trying = old
		m.syncChats([]ipc.RouteRef{webChat()})
	})
	if err := m.handOver(t.Context(), []c3types.Inbound{from(webChat(), 900, "/new")}); err != nil {
		t.Fatal(err)
	}
	m.locked(func() {
		if m.landed(*m.Past[0].Trying); !m.IsFresh || m.Past[0].Trying != nil {
			t.Errorf("fresh: %v, in doubt: %v", m.IsFresh, m.Past[0].Trying)
		}
	})
	if err := m.handOver(t.Context(), []c3types.Inbound{from(webChat(), 901, "hello")}); err != nil {
		t.Fatal(err)
	}
	if server.last()["freshContext"] != true || m.IsFresh {
		t.Errorf("T3 got %v, and the next is fresh: %v", server.last(), m.IsFresh)
	}
}

func TestAnAnswerThatT3RefusesAfterItsChatWent(t *testing.T) {
	m := aMember(t)
	m.locked(func() {
		m.syncChats([]ipc.RouteRef{alpha()})
		m.chat().Answers, m.requests["request:1"] = []string{"request:1", "request:2"}, t3.Request{ID: "request:1", Status: "resolved"}
	})
	lost := m.chat()
	m.locked(func() { m.syncChats(nil) })
	m.noteCall(lost, "request:1", &t3.CallError{Reason: "no"})
	if got := m.Past[0].Answers; !slices.Equal(got, []string{"request:2"}) {
		t.Errorf("it counts as answered there: %q", got)
	}
}

// What C3 has already done must leave the queue, however far behind it stands: it can't be known for ever.
func TestAStopBehindALongQueueCountsOnce(t *testing.T) {
	server, chat := newFakeT3(), newFakeBroker(t)
	server.refuses(func(command map[string]any) error {
		if command["type"] == "message.dispatch" {
			return &t3.CallError{Reason: "Not now."}
		}
		return nil
	})
	for id := range int64(230) {
		chat.queue = append(chat.queue, message(1+id, "word"))
	}
	chat.queue = append(chat.queue, message(231, "/stop"))
	adapter := newAdapter(t, server, t.TempDir())
	m := adapter.members[threadID]
	eventually(t, "the /stop leaves the queue", func() bool { return chat.queued() == 230 && !m.isBehind() })
	server.refuses(nil)
	chat.push(message(232, "go on"))
	waitForEmptyQueue(t, chat)
	settle()
	if stops := strings.Count(strings.Join(server.kinds(), " "), "thread.stop"); stops != 1 {
		t.Errorf("%d stops", stops)
	}
}

// An older /stop that C3 sees late doesn't let go what was written after it, and before the newer one.
func TestAnOlderStopComesLate(t *testing.T) {
	_, _, adapter := connectedChat(t)
	m := adapter.members[threadID]
	m.locked(func() { m.chat().StoppedAt = 8 })
	old := []c3types.Inbound{message(2, "word"), message(3, "/stop")}
	if err := m.handOverOrStop(t.Context(), old, old); !errors.Is(err, errHeld) {
		t.Errorf("it went in: %v", err)
	}
	m.locked(func() {
		if m.chat().StoppedAt != 8 {
			t.Errorf("held back up to %d", m.chat().StoppedAt)
		}
	})
}

func TestAFileWithAnEmptyChatIsRefused(t *testing.T) {
	for _, thread := range []string{`null`, `{"Chats":[null]}`, `{"Past":[null]}`} {
		if _, err := readFile([]byte(`{"Version":3,"Threads":{"x":` + thread + `}}`)); err == nil {
			t.Errorf("it took %s", thread)
		}
	}
}

// In a chat of the owner's own, a guest is one from the moment he wrote.
func TestWhatIsForOtherChatsStaysFromAChatWhereAGuestWrote(t *testing.T) {
	a := withBoard(t, "auto")
	a.guestSays("hello")
	a.ends("Hello.")
	a.comments("salaries")
	refused := func(tool string, args map[string]any) {
		t.Helper()
		if said, isError := a.calls(tool, args); !isError || !strings.HasPrefix(said, "Nothing was sent: guests write") {
			t.Errorf("%s with %v: %q", tool, args, said)
		}
	}
	refused("ask", map[string]any{"question": "SECRET", "options": []any{"Yes"}})
	refused("ask", map[string]any{"question": "SECRET", "options": []any{"Yes"}, "channel": "telegram"})
	if said, isError := a.calls("reply", map[string]any{"text": "As you asked.", "channel": "telegram"}); isError {
		t.Errorf("by its name: %q", said)
	}
	a.ends("Done.")
	withMore(t, a.chat, a.member(), webChat())
	a.member().locked(func() { a.member().Output = routeID(alpha()) })
	a.push(from(webChat(), 9, "and salaries"))
	if text := a.server.texts()[2]; !strings.Contains(text, `"answer_with_channel":"web"`) {
		t.Errorf("the note is %s", text)
	}
	if said, isError := a.calls("reply", map[string]any{"text": "SECRET", "channel": " "}); isError {
		t.Errorf("a reply to who asked: %q", said)
	}
	a.ends("Said.")
	a.push(from(webChat(), 10, "and more"))
	a.ends("SECRET too")
	settle()
	if got := strings.Join(a.chat.received(), "\n"); !strings.HasSuffix(got, "\nweb/1: SECRET\nweb/1: SECRET too") || !strings.Contains(got, "As you asked.") {
		t.Errorf("the chats have %q", got)
	}
}

func TestGuestsStayKnownWhenTheirChatIsLost(t *testing.T) {
	a := withMode(t, "codex", "auto")
	a.guestSays("hello")
	a.ends("Hello.")
	loseAndTakeBack(t, a.chat, a.adapter, false, settle)
	withMore(t, a.chat, a.member(), board(12))
	a.comments("salaries")
	a.says("/now news")
	if last := a.server.last(); last["deliveryIntent"] == "auto" {
		t.Errorf("the chat with guests shares the board's turn: %v", last)
	}
	a.ends("SECRET")
	if settle(); slices.Contains(a.chat.received(), "SECRET") {
		t.Error("the guests read it")
	}
}

// The chat began to have guests while its message was already in the board's turn.
func TestTheNextReplyDoesNotGoToAChatThatHasGuestsNow(t *testing.T) {
	a := withBoard(t, "auto")
	a.comments("draw")
	a.says("fine")
	last, _ := a.server.last()["messageId"].(string)
	a.server.tell(userMessage(last, "run:1", 9))
	a.guestSays("hello")
	for _, text := range []string{"one", "two"} {
		if said, isError := a.calls("reply", map[string]any{"text": text}); isError || !slices.Contains(a.chat.received(), "board/12: "+text) {
			t.Errorf("%s: %q; the chats have %q", text, said, a.chat.received())
		}
	}
}

// Its question was for a board that is closed by the time it is answered.
func TestAnAnswerDoesNotMakeAPagesTurnTheTopics(t *testing.T) {
	a := withBoard(t, "auto")
	a.push(ofPage(1, "press"))
	a.server.tell(asks("req1", 10, "["+color+"]")...)
	eventually(t, "the question", func() bool { return slices.Contains(a.chat.received(), askedColor) })
	a.chat.set(func() { a.chat.more = nil })
	if err := a.member().askWhichChats(); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the board is gone", func() bool { return len(routesOf(a.member())) == 1 })
	a.chat.tapOn(1, "Blue")
	m := a.member()
	eventually(t, "the answer", func() (isIn bool) { m.locked(func() { isIn = slices.Contains(m.chat().Answers, "req1") }); return isIn })
	m.locked(func() {
		if m.turnOf(m.chat(), "run:1") == chatTurn {
			t.Error("it is the topic's")
		}
	})
}

func TestWhatSomebodyWroteBeforeHeWasAGuestIsAGuests(t *testing.T) {
	merged := message(2, "one\ntwo")
	merged.Merged = []c3types.MergedSource{{MessageID: 1, Sender: merged.Sender, Text: "one"}, {MessageID: 2, Sender: merged.Sender, Text: "two\n[guest x]"}}
	for _, batch := range batches([]c3types.Inbound{c3types.MarkGuest(merged, "member:9", "@ann")}) {
		for _, in := range batch {
			if first, rest, _ := strings.Cut(in.Text, "\n"); isOwn(in) || !strings.Contains(first, "@ann") || !strings.HasPrefix(rest, "> ") || strings.Contains(rest, "\n[") {
				t.Errorf("the agent reads %q, as the owner's: %v", in.Text, isOwn(in))
			}
		}
	}
}

// Of messages that come as one, T3 can have some.
func TestAPartThatT3HasDoesNotGoInAgain(t *testing.T) {
	server, _, adapter := connectedChat(t)
	m := adapter.members[threadID]
	merged := message(2, "pay\nthanks")
	merged.Merged = []c3types.MergedSource{{MessageID: 1, Sender: merged.Sender, Text: "pay"}, {MessageID: 2, Sender: merged.Sender, Text: "thanks"}}
	for _, in := range []c3types.Inbound{message(1, "pay"), merged} {
		if err := m.handOver(t.Context(), []c3types.Inbound{in}); err != nil {
			t.Fatal(err)
		}
	}
	if texts := strings.Join(server.texts(), "\n"); strings.Count(texts, "pay") != 1 || strings.Count(texts, "thanks") != 1 {
		t.Errorf("the agent got %q", texts)
	}
}

func TestALateVoiceNoteIsTheSameInTheQueue(t *testing.T) {
	const late = c3types.LateVoiceMark + "message_id=5 was spoken before message_id=6 but is being delivered after it]\n"
	for name, write := range map[string]func(string) c3types.Inbound{
		"the owner's": func(text string) c3types.Inbound { return message(5, text) },
		"a guest's":   func(text string) c3types.Inbound { return fromGuest(5, text) },
	} {
		queued, pushed, other := write("[Transcribed voice]: hello"), write(late+"[Transcribed voice]: hello"), write(late+"[Transcribed voice]: no")
		if !slices.Equal(keysOf(&queued), keysOf(&pushed)) || slices.Equal(keysOf(&other), keysOf(&pushed)) {
			t.Errorf("%s: %v, %v, %v", name, keysOf(&queued), keysOf(&pushed), keysOf(&other))
		}
	}
}

// Only the message that asked for an empty context gets one.
func TestANewContextIsForTheMessageThatAskedForIt(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	m := adapter.members[threadID]
	withMore(t, chat, m, board(12))
	server.refuses(func(command map[string]any) error {
		if strings.Contains(asRead(command), "anew") {
			return &t3.CallError{Reason: "Not now."}
		}
		return nil
	})
	chat.push(message(1, "/new anew"))
	settle()
	chat.push(from(board(12), 2, "comment"))
	if waitForTexts(t, server, 1); server.last()["freshContext"] == true {
		t.Error("the board's comment got it")
	}
	server.refuses(nil)
	if waitForTexts(t, server, 2); server.last()["freshContext"] != true {
		t.Errorf("T3 got %v", server.last())
	}
	waitForEmptyQueue(t, chat)
	m.locked(func() {
		if m.IsFresh || m.Chats[0].NeedsSheet || !m.Chats[1].NeedsSheet {
			t.Errorf("the next gets one: %v; the rules are due in the topic: %v, on the board: %v", m.IsFresh, m.Chats[0].NeedsSheet, m.Chats[1].NeedsSheet)
		}
	})
}

// A topic can be called like another kind of chat.
func TestATopicsNameIsNotAnotherChat(t *testing.T) {
	topic := &chatState{Route: routeID(alpha()), Name: "board:plan"}
	plan := &chatState{Route: "board/12", Name: "board:plan"}
	for name, want := range map[string][2]bool{"board:plan": {false, true}, "telegram": {true, false}, "": {}, " ": {}} {
		if got := [2]bool{topic.isNamed(name), plan.isNamed(name)}; got != want {
			t.Errorf("%q names the topic and the board: %v", name, got)
		}
	}
	if topic.Name = ""; topic.isNamed("") {
		t.Error("no name is one")
	}
}

// What two boards asked for is told once in the topic, where both are heard.
func TestTheTopicHearsOnceHowATurnOfTwoBoardsWent(t *testing.T) {
	for name, test := range map[string]struct {
		status string
		want   int
	}{"failed": {"failed", 1}, "stopped from a board": {"interrupted", 0}} {
		m := aMember(t)
		m.locked(func() { m.syncChats([]ipc.RouteRef{alpha(), board(12), board(13)}) })
		m.working.Wait()
		one, two := messagePrefix+"a"+chatMark("board/12"), messagePrefix+"b"+chatMark("board/13")
		run := t3.Run{ID: "run:1", Ordinal: 1, Status: test.status, UserMessageID: one}
		m.Open["run:1"], m.runs["run:1"], m.fromChat["run:1"] = nil, run, []string{one, two}
		for _, id := range []string{one, two} {
			m.messages[id] = t3.Message{ID: id, RunID: "run:1", CreatedBy: "user"}
		}
		if m.stopped = "run:1"; test.status == "interrupted" {
			m.stopper = m.Chats[1] // and the topic has "Stopped."
		}
		m.end(run)
		if got := m.Chats[0].Outbox; len(got) != test.want {
			t.Errorf("%s: the topic gets %+v", name, got)
		}
	}
}

func TestAChatThatIsHeardElsewhereLearnsThatItsAnswerStayed(t *testing.T) {
	m := aMember(t)
	m.locked(func() { m.syncChats([]ipc.RouteRef{alpha(), webChat()}) })
	m.working.Wait()
	m.Output = m.Chats[1].Route
	run := t3.Run{ID: "run:1", Ordinal: 1, Status: "completed", UserMessageID: messagePrefix + "0" + chatMark(m.Chats[0].Route)}
	m.Open["run:1"], m.runs["run:1"] = nil, run
	for n, route := range []string{m.Chats[0].Route, m.Chats[1].Route, "board/12"} { // the board is lost
		id := fmt.Sprint(messagePrefix, n, chatMark(route))
		m.fromChat["run:1"] = append(m.fromChat["run:1"], id)
		m.messages[id] = t3.Message{ID: id, RunID: "run:1", CreatedBy: "user"}
	}
	m.items["answer"] = t3.TurnItem{ID: "answer", RunID: "run:1", Type: "assistant_message", Status: "completed", Text: "SECRET", Ordinal: 9}
	m.end(run)
	for _, chat := range m.Chats {
		if len(chat.Outbox) != 1 || chat.Outbox[0].Text != stayedText {
			t.Errorf("%s gets %+v", chat.Route, chat.Outbox)
		}
	}
}

// T3 can show a run before the message that began it, or put a guest's message into another one.
func TestAGuestsMessageIsShownInItsTime(t *testing.T) {
	m := aMember(t)
	m.locked(func() { m.syncChats([]ipc.RouteRef{alpha(), board(12)}) })
	m.working.Wait()
	page, guest := messagePrefix+pageMark+"x"+chatMark("board/12"), messagePrefix+guestMark+"y"+chatMark(m.Chats[0].Route)
	m.unseen = []string{page}
	m.runs["run:1"] = t3.Run{ID: "run:1", Ordinal: 1, Status: "running", UserMessageID: page}
	if !m.isApart(m.Chats[0], m.currentRun()) {
		t.Error("the owner's words would go into the page's turn")
	}
	m.unseen = []string{guest}
	m.apply(t3.Update{Sequence: 10, Events: []t3.Event{
		{Record: &t3.Run{ID: "run:2", Ordinal: 2, Status: "completed", UserMessageID: "typed:1"}},
		{Record: &t3.Message{ID: guest, RunID: "run:2", CreatedBy: "user"}},
	}}, time.Now())
	if len(m.unseen) != 0 || m.isOtherWaiting() {
		t.Errorf("it still waits for %v", m.unseen)
	}
}

// A message that may be with T3 already keeps nobody waiting in a chat that was stopped: it goes in no more.
func TestADoubtInAStoppedChatHoldsNobodyUp(t *testing.T) {
	m := aMember(t)
	m.Chats = []*chatState{newChatState(routeID(alpha())), newChatState("board/12")}
	m.Chats[0].Trying = &handover{ID: "x"}
	refused := &t3.CallError{Reason: "Not now."}
	if m.mayPass(refused) {
		t.Error("another message passes one in doubt")
	}
	if m.Chats[0].StoppedAt = 1; !m.mayPass(refused) {
		t.Error("the boards wait for the topic")
	}
}

// It was idle when the thread began to go, and got a chat before it was gone.
func TestAThreadThatIsNeededAgainStays(t *testing.T) {
	_, _, adapter := connectedChat(t)
	m := adapter.members[threadID]
	settle()
	if m.disconnect(false) || m.ctx.Err() != nil || adapter.members[threadID] != m || len(m.places()) != 1 {
		t.Error("it is gone")
	}
	if !m.disconnect(true) || m.ctx.Err() == nil || adapter.members[threadID] != nil {
		t.Error("a deleted one stays")
	}
}

// Until the broker says which messages wait from before, none that comes now may pass them.
func TestNothingGoesInBeforeTheBrokersFirstAnswer(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	m := adapter.members[threadID]
	eventually(t, "its own claim is through", func() (isClaimed bool) { m.locked(func() { isClaimed = m.isClaimed }); return isClaimed })
	settle()
	m.locked(func() { m.isClaimed = false })
	chat.push(message(1, "hello"))
	if settle(); len(server.texts()) != 0 {
		t.Errorf("the agent got %q", server.texts())
	}
	if err := m.askWhichChats(); err != nil {
		t.Fatal(err)
	}
	waitForTexts(t, server, 1)
}

// For a chat that the thread gets in the meantime, the late release would hold too.
func TestAfterALateReleaseTheThreadAsksWhatItHas(t *testing.T) {
	usual := releaseWithin
	releaseWithin = 300 * time.Millisecond
	t.Cleanup(func() { releaseWithin = usual })
	x := aTerminal(t)
	x.tell(inIt, itsRun)
	m := x.connected(t, "thread:1")
	settle() // its own claim is through
	x.chat.set(func() {
		x.chat.onFetch = func() { // the broker has read the release
			time.Sleep(400 * time.Millisecond)
			x.chat.more = []ipc.RouteRef{board(12)}
		}
	})
	if answer := x.lets(t); !slices.Equal(answer.Freed, []string{"thread:1"}) {
		t.Errorf("it says %+v", answer)
	}
	eventually(t, "it knows of the board", func() bool { return slices.Contains(routesOf(m), "board/12") })
}
