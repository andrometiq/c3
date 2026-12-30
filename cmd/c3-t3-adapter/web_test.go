package main

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel/web"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mode"
	"github.com/Andrometiq/c3/internal/t3"
)

// spoken is what the web chat says when the user turns its voice on or off.
func spoken(title string) ipc.InboundMsg {
	return ipc.InboundMsg{Op: ipc.OpInbound, Inbound: c3types.Inbound{Channel: "web", ChatID: 1, Kind: c3types.InboundSystem,
		Event: &c3types.InboundEvent{System: &c3types.SystemEvent{Source: "web", Title: title}}}}
}

func webNext(id int64, text string) c3types.Inbound {
	in := from(webChat(), id, text)
	in.Timestamp = time.Now().Add(time.Second)
	return in
}

func TestTheWebChatBesideTheTopic(t *testing.T) {
	a := withMode(t, "codex", "auto")
	m := a.member()
	a.says("before")
	a.ends("one")
	said := resultText(run(t.Context(), operators{toolsOf(t, a.adapter)}, "attach", map[string]any{"expr": "+web"}))
	if !strings.Contains(said, "the web chat's link and rules") || !strings.Contains(said, webAddedText) || strings.Contains(said, "output:") {
		t.Errorf("the agent hears %q", said)
	}
	eventually(t, "both", func() bool { return slices.Equal(routesOf(m), []string{routeID(alpha()), "web/1"}) })
	m.locked(func() {
		if m.Output != "" || m.Chats[0].NeedsSheet {
			t.Errorf("answers go to %q, and the topic is %+v", m.Output, m.Chats[0])
		}
	})
	a.push(from(webChat(), 2, "aloud"))
	rules := a.server.texts()[1]
	for _, want := range []string{"`spoken_replies` with a message gives the state", "summarise code", "not here", "your own question tool"} {
		if !strings.Contains(rules, want) {
			t.Errorf("the web chat's rules lack %q: %s", want, rules)
		}
	}
	if !strings.Contains(rules, `"channel":"web"`) || !strings.Contains(rules, `"answer_with_channel":"web"`) || strings.Contains(rules, `"spoken_replies"`) || strings.Contains(rules, "Spoken replies ON/OFF") {
		t.Errorf("the note is %s", rules)
	}
	a.ends("two")
	for i, state := range []string{"ON", "OFF"} {
		a.chat.set(func() { _ = a.chat.conn.WriteJSON(spoken("Spoken replies " + state)) })
		eventually(t, state, func() (isKnown bool) { m.locked(func() { isKnown = m.Chats[1].Spoken == state }); return isKnown })
		a.push(from(webChat(), int64(3+i), "voice"+state))
		if text := a.server.texts()[2+i]; !strings.Contains(text, `"spoken_replies":"`+state+`"`) || strings.Contains(text, `"rules"`) {
			t.Errorf("the note is %s", text)
		}
		a.ends("said " + state)
	}
	a.says("after")
	if text := a.server.texts()[4]; strings.Contains(text, "spoken_replies") || strings.Contains(text, `"rules"`) {
		t.Errorf("the topic's note is %s", text)
	}
	a.ends("three")
	a.told("one", "web/1: two", "web/1: said ON", "web/1: said OFF", "three")
}

// The rules quote the page's own sheet, so a change there must not leave the words for other hosts in them.
func TestTheWebChatsSheetFitsT3(t *testing.T) {
	m := aMember(t)
	caps := (&web.Channel{}).Capabilities()
	m.caps = map[string]*c3types.Capabilities{"web": &caps}
	if rules := m.manual(newChatState(routeID(alpha()))); !strings.HasSuffix(rules, "\n\n"+fileRule) {
		t.Errorf("the topic's rules are %s", rules)
	}
	guests := newChatState(routeID(alpha()))
	guests.HasGuests = true
	if rules := m.manual(guests); !strings.HasSuffix(rules, "\n\n"+tapRule) {
		t.Errorf("the rules for a chat with guests are %s", rules)
	}
	rules := m.manual(newChatState("web/1"))
	if strings.Contains(rules, "📎") {
		t.Errorf("the web chat's rules are %s", rules)
	}
	if strings.Contains(rules, "a notice") || !strings.Contains(rules, "`spoken_replies`") || !strings.HasSuffix(rules, webRules) || strings.Contains(rules, "output") {
		t.Errorf("the rules are\n%s", rules)
	}
	if text := sheet(rules, "claudeAgent", "auto", true, false); strings.Count(text, mode.WebPageRule) != 1 {
		t.Errorf("the rule on pages comes %d times in\n%s", strings.Count(text, mode.WebPageRule), text)
	}
}

func TestTheWebChatOnTheTopicsWord(t *testing.T) {
	const link = "This thread has the web chat too. What you write there is answered there, and this topic stays as it is. the web chat's link and rules"
	const asked = "A claude session in shop has the web chat. Take it over? [Take it over Leave it]"
	claude := &ipc.Holder{CLI: "claude", CWD: "/work/shop"}
	for _, test := range []struct {
		text     string
		has      bool // the thread has it already
		holder   *ipc.Holder
		tap      string
		isGuests bool
		want     []string
		hasThen  bool
	}{
		{text: "/web", want: []string{link}, hasThen: true},
		{text: "/web", holder: claude, tap: "Take it over", want: []string{asked, link}, hasThen: true},
		{text: "/web", holder: claude, tap: "Leave it", want: []string{asked}},
		{text: "/web take it over", holder: claude, want: []string{link}, hasThen: true},
		{text: "/web", holder: &ipc.Holder{CLI: "t3", CWD: "/work/shop"}, tap: "Leave it", want: []string{"Another T3 thread in shop has the web chat. Take it over? [Take it over Leave it]"}},
		{text: "/web", holder: claude, isGuests: true, want: []string{"Guests read that chat, so it gets no buttons. Send `/web` there with one of these names: Take it over."}},
		{text: "/web off", has: true, want: []string{"The web chat is off this thread."}},
		{text: "/web off", want: []string{"This thread doesn't have the web chat."}},
		{text: "/web", has: true, want: []string{"This thread has the web chat already."}, hasThen: true},
		{text: "/web of", has: true, want: []string{"Send `/web` to add the web chat to this thread, or `/web off` to let it go."}, hasThen: true},
	} {
		t.Run(test.text, func(t *testing.T) {
			server, chat, adapter := connectedChat(t)
			m := adapter.members[threadID]
			if test.has {
				withMore(t, chat, m, webChat())
			}
			chat.set(func() { chat.holder, chat.tap, chat.isGuests = test.holder, test.tap, test.isGuests })
			chat.push(message(1, test.text))
			got := func() []string { return append(chat.received(), ownersOf(chat)...) }
			eventually(t, "the answer", func() bool { return len(got()) >= len(test.want) })
			waitForEmptyQueue(t, chat)
			settle()
			if lines := got(); !slices.Equal(lines, test.want) {
				t.Errorf("the topic has %q, want %q", lines, test.want)
			}
			if has := slices.Contains(routesOf(m), "web/1"); has != test.hasThen || !slices.Contains(routesOf(m), routeID(alpha())) {
				t.Errorf("the thread has %q", routesOf(m))
			}
			if len(server.texts()) > 0 {
				t.Errorf("the agent got %q", server.texts())
			}
		})
	}
}

func TestWhoCannotAskForTheWebChat(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	m := adapter.members[threadID]
	withMore(t, chat, m, board(12))
	chat.push(fromGuest(1, "/web"))
	waitForTexts(t, server, 1)
	chat.push(ofPage(2, "/web"))
	waitForTexts(t, server, 2)
	settle()
	if got := routesOf(m); !slices.Equal(got, []string{routeID(alpha()), "board/12"}) {
		t.Errorf("the thread has %q", got)
	}
	withMore(t, chat, m, webChat())
	before := len(chat.received())
	chat.push(from(webChat(), 3, "/web off"))
	eventually(t, "the answer", func() bool { return len(chat.received()) > before })
	if got := chat.received()[before]; got != "web/1: Send that in the thread's Telegram chat." || len(routesOf(m)) != 2 {
		t.Errorf("the web chat gets %q, and the thread has %q", got, routesOf(m))
	}
}

func TestWhereAllAnswersGo(t *testing.T) {
	a := withMode(t, "codex", "auto")
	m := a.member()
	withMore(t, a.chat, m, webChat(), board(12))
	isTold := func(channel string) { // the agent goes by it when it names one
		if got := a.server.texts(); !strings.Contains(got[len(got)-1], `"answer_with_channel":"`+channel+`"`) {
			t.Errorf("the note isn't for %s: %s", channel, got[len(got)-1])
		}
	}
	output := func(target string) (string, bool) {
		result := run(t.Context(), operators{toolsOf(t, a.adapter)}, "output", map[string]any{"target": target})
		return resultText(result), result.IsError
	}
	now := func() (route string) { m.locked(func() { route = m.Output }); return route }
	a.push(ofPage(1, "act"))
	if said, failed := a.calls("output", map[string]any{"target": "web"}); !failed || said != notOperatorText {
		t.Errorf("a page's turn hears %q", said)
	}
	a.ends("none")
	for target, want := range map[string]string{"board:plan": "board:plan can't get all answers", "board:none": "no chat", "": "no chat"} {
		if said, failed := output(target); !failed || !strings.Contains(said, want) {
			t.Errorf("%q: the agent hears %q", target, said)
		}
	}
	m.locked(func() { m.Chats[0].Notice = "guests read it" })
	if said, failed := output("telegram"); !failed || !strings.Contains(said, "telegram can't get all answers") || now() != "" {
		t.Errorf("where guests read, the agent hears %q", said)
	}
	m.locked(func() { m.Chats[0].Notice = "" })
	if said, failed := output("web"); failed || now() != "web/1" || a.chat.output != "web/1" {
		t.Errorf("the agent hears %q; answers go to %q, the broker has %q", said, now(), a.chat.output)
	}
	a.says("typed")
	isTold("web")
	a.ends("one")
	if said, failed := output("Asker"); failed || now() != "" {
		t.Errorf("the agent hears %q", said)
	}
	a.says("again")
	isTold("telegram")
	a.ends("two")
	a.told("board/12: none (to 1)", "web/1: one", "two")
}

func TestAQuestionInTheWebChat(t *testing.T) {
	const inWords = "web/1: Color\nWhich one?\n• Red\n• Blue\n\nYour next message here is the answer."
	begin := func(t *testing.T, asker ipc.RouteRef) (*fakeT3, *fakeBroker, *member) {
		server, chat, adapter := connectedChat(t)
		m := adapter.members[threadID]
		withMore(t, chat, m, webChat(), board(12))
		server.waitsForAnswers()
		chat.push(from(asker, 1, "work"))
		waitForTexts(t, server, 1)
		return server, chat, m
	}
	isThere := func(t *testing.T, m *member, at int) {
		eventually(t, "the question is known to be there", func() (isSo bool) { m.locked(func() { isSo = len(m.Chats[at].CameAt) > 0 }); return isSo })
	}
	t.Run("asked there", func(t *testing.T) {
		server, chat, m := begin(t, webChat())
		server.tell(asks("a", 10, "["+color+","+name+"]")...)
		isThere(t, m, 1)
		m.locked(func() { m.since["a"] = time.Now().Add(-time.Hour) }) // or the topic would hear later that something waits
		wake(m.hasNews)
		chat.push(webNext(2, "blue"))
		eventually(t, "the second", func() bool { return len(chat.received()) == 2 })
		eventually(t, "it is known too", func() (isSo bool) { m.locked(func() { isSo = len(m.Chats[1].CameAt) == 2 }); return isSo })
		chat.push(webNext(3, "Plan"))
		eventually(t, "the answer", func() bool { return len(server.answers()) == 1 })
		settle()
		if got := server.answers(); got[0] != `a {"color":"blue-1","name":"Plan"}` {
			t.Errorf("T3 got %q", got)
		}
		if got := chat.received(); !slices.Equal(got, []string{inWords, "web/1: " + askedName}) {
			t.Errorf("the chats have %q", got)
		}
	})
	t.Run("asked in the topic", func(t *testing.T) {
		server, chat, m := begin(t, alpha())
		server.tell(asks("a", 10, "["+color+"]")...)
		isThere(t, m, 0)
		chat.push(webNext(2, "blue"))
		waitForTexts(t, server, 2)
		settle()
		if got := chat.received(); len(server.answers()) != 0 || !slices.Equal(got, []string{askedColor}) { // also with a later message from the web chat
			t.Errorf("T3 has %q, the chats have %q", server.answers(), got)
		}
	})
	t.Run("approvals are off", func(t *testing.T) {
		server, chat, _ := begin(t, webChat())
		server.set(func() { server.off.Store(&map[t3.Feature]string{t3.Approvals: "x"}) })
		server.tell(asks("a", 10, "["+color+"]")...)
		eventually(t, "the question", func() bool { return slices.Contains(chat.received(), inWords) })
	})
	t.Run("where all answers go", func(t *testing.T) {
		server, chat, m := begin(t, alpha())
		if err := (served{m}).SetOutput("web/1"); err != nil {
			t.Fatal(err)
		}
		server.tell(asks("a", 10, "["+color+"]")...)
		isThere(t, m, 1)
		if err := (served{m}).SetOutput(""); err != nil { // it stays where it is
			t.Fatal(err)
		}
		wake(m.hasNews)
		settle()
		chat.push(webNext(2, "blue"))
		eventually(t, "the answer", func() bool { return len(server.answers()) == 1 })
		if got := chat.received(); !slices.Equal(got, []string{inWords}) {
			t.Errorf("the chats have %q", got)
		}
	})
	t.Run("connected once more", func(t *testing.T) {
		server, chat, m := begin(t, webChat())
		server.tell(asks("a", 10, "["+color+"]")...)
		isThere(t, m, 1)
		run(t.Context(), operators{served{m}}, "attach", map[string]any{"expr": "+web"})
		settle()
		chat.push(webNext(2, "blue"))
		eventually(t, "the answer", func() bool { return len(server.answers()) == 1 })
		if got := chat.received(); !slices.Equal(got, []string{inWords}) {
			t.Errorf("the chats have %q", got)
		}
	})
	t.Run("asked on the board", func(t *testing.T) {
		server, chat, _ := begin(t, board(12))
		server.tell(asks("a", 10, "["+color+"]")...)
		eventually(t, "the card", func() bool { return slices.Equal(chat.received(), []string{askedColor}) })
	})
	t.Run("the topic goes", func(t *testing.T) {
		server, chat, m := begin(t, alpha())
		server.tell(asks("a", 10, "["+color+"]")...)
		isThere(t, m, 0)
		chat.set(func() { chat.refuses = true; _ = chat.conn.WriteJSON(tookAway(alpha())) })
		eventually(t, "it comes to the web chat", func() bool { return slices.Contains(chat.received(), inWords) })
	})
	t.Run("T3 had an answer", func(t *testing.T) {
		server, chat, m := begin(t, webChat())
		server.tell(asks("a", 10, "["+color+"]")...)
		isThere(t, m, 1)
		server.refuses(func(command map[string]any) error {
			if command["type"] == "runtime-request.respond" {
				server.add(requestIs("a", "user_input", "resolved", ""))
				return &t3.CallError{Reason: "it is over"}
			}
			return nil
		})
		chat.push(webNext(2, "blue"))
		eventually(t, "the line", func() bool { return len(chat.received()) == 2 })
		if got := chat.received()[1]; !strings.HasPrefix(got, "web/1: T3 had an answer already.") {
			t.Errorf("the web chat has %q", got)
		}
	})
}

// Without a topic nothing can be approved, but questions work.
func TestAThreadWithTheWebChatAlone(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	m := adapter.members[threadID]
	withMore(t, chat, m, webChat())
	chat.set(func() { chat.refuses = true; _ = chat.conn.WriteJSON(tookAway(alpha())) })
	eventually(t, "only the web chat", func() bool { return slices.Equal(routesOf(m), []string{"web/1"}) })
	server.waitsForAnswers()
	chat.push(from(webChat(), 1, "work"))
	waitForTexts(t, server, 1)
	server.tell(asks("a", 10, "["+name+"]")...)
	server.tell(asksFor("b", 20, "make")...)
	eventually(t, "both", func() bool { return len(chat.received()) == 2 })
	settle()
	got := chat.received()
	slices.Sort(got)
	if want := []string{"web/1: The agent needs you at the computer: it waits for an answer in T3.", "web/1: " + askedName}; !slices.Equal(got, want) {
		t.Errorf("the web chat has %q", got)
	}
}

// The web chat has no buttons for /model, so it says which names there are.
func TestAModelFromTheWebChat(t *testing.T) {
	server, chat, adapter := chatWithEffort(t, levels, `[]`)
	withMore(t, chat, adapter.members[threadID], webChat())
	chat.push(from(webChat(), 1, "/model"))
	const want = "web/1: The web chat shows no buttons. Send `/model` there with one of these names: Small, Large."
	eventually(t, "the names", func() bool { return slices.Contains(chat.received(), want) })
	withMore(t, chat, adapter.members[threadID], webChat(), board(12))
	chat.push(from(board(12), 3, "/model"))
	eventually(t, "those for the board", func() bool {
		return slices.Contains(chat.received(), "About board:plan:\n"+strings.Replace(want[len("web/1: "):], "The web chat", "A board", 1))
	})
	chat.push(from(webChat(), 2, "/model large"))
	eventually(t, "the model", func() bool { return slices.Contains(server.kinds(), "thread.model-selection.set") })
}

// Whether replies are read aloud outlives a restart of C3, but not the loss of the chat: it can change meanwhile.
func TestWhatIsKeptOfSpokenReplies(t *testing.T) {
	m := aMember(t)
	m.locked(func() { m.syncChats([]ipc.RouteRef{webChat()}) })
	m.Chats[0].Spoken = "ON"
	var read threadState
	if data, err := json.Marshal(m.threadState); err != nil || json.Unmarshal(data, &read) != nil || read.Chats[0].Spoken != "ON" {
		t.Errorf("after a restart: %+v, %v", read.Chats, err)
	}
	m.locked(func() { m.syncChats(nil); m.syncChats([]ipc.RouteRef{webChat()}) })
	if m.Chats[0].Spoken != "" {
		t.Error("it is still said to be on")
	}
}

// What a topic hears of its cards means nothing in the web chat beside it.
func TestWhatIsNotToldInTheWebChat(t *testing.T) {
	for name, do := range map[string]func(*fakeT3){
		"archived": func(server *fakeT3) {
			server.tell(`thread.archived {"id":"thread:1","runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"},"archivedAt":"2026-01-01T00:00:00Z"}`)
		},
		"another T3": func(server *fakeT3) {
			server.set(func() { server.off.Store(&map[t3.Feature]string{t3.Approvals: "x", t3.Questions: "x"}) })
		},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := chatting(t)
			m := adapter.members[threadID]
			withMore(t, chat, m, webChat())
			server.tell(asksFor("a", 10, "one")...)
			expect(t, server, chat, []string{"run this command: one"}, []string{})
			m.locked(func() {
				m.overtaking = messagePrefix + "x"
				if inTopic, inWeb := m.overtaken(m.Chats[0]), m.overtaken(m.Chats[1]); len(inTopic) != 1 || len(inWeb) != 0 {
					t.Errorf("a message declines %v from the topic and %v from the web chat", inTopic, inWeb)
				}
				m.overtaking = ""
			})
			do(server)
			eventually(t, "the topic hears of it", func() bool { return len(chat.received()) > 2 })
			settle()
			settle()
			if got := chat.received(); slices.ContainsFunc(got, func(line string) bool { return strings.HasPrefix(line, "web") }) {
				t.Errorf("the chats have %q", got)
			}
		})
	}
}

func TestWhichChatGetsAQuestion(t *testing.T) {
	m := aMember(t)
	request := t3.Request{ID: "a", Kind: "user_input", Status: "pending"}
	request.ResponseCapability.Type = "live"
	m.requests["a"] = request
	asks := t3.TurnItem{ID: "asks", RunID: "run:1", Type: "user_input_request", RequestID: "a"}
	m.locked(func() { m.syncChats([]ipc.RouteRef{board(12)}) })
	if got := m.asksIn(asks); got != nil {
		t.Errorf("%s gets it", got.Route)
	}
	m.locked(func() { m.syncChats([]ipc.RouteRef{board(12), alpha(), webChat()}) })
	if got := m.asksIn(asks); got != m.telegram() {
		t.Errorf("%+v gets it", got)
	}
	m.chatAt("web/1").Outbox = []outgoing{{Asks: "ab x"}, {Asks: "a color"}} // it waits to go there
	if got := m.asksIn(asks); got != m.chatAt("web/1") {
		t.Errorf("%+v gets it while it is on its way", got)
	}
	m.chatAt("web/1").Outbox = nil
	m.chatAt("web/1").CameAt = map[string]time.Time{"a color": time.Now()} // it came there while the topic was away
	if got := m.asksIn(asks); got != m.chatAt("web/1") {
		t.Errorf("%+v gets it too", got)
	}
}

func TestAnUploadLinkIsForTheChatThatAsks(t *testing.T) {
	a := withMode(t, "codex", "auto")
	withMore(t, a.chat, a.member(), webChat())
	for i, route := range []ipc.RouteRef{alpha(), webChat()} {
		a.push(from(route, int64(i+1), "file"+route.Channel))
		if said, failed := a.calls("upload_link", nil); failed || !strings.HasPrefix(said, "a link for "+routeID(route)) {
			t.Errorf("the agent hears %q", said)
		}
		a.ends("done")
	}
	if err := (served{a.member()}).SetOutput(routeID(alpha())); err != nil {
		t.Fatal(err)
	}
	a.chat.set(func() { a.chat.isGuests = true })
	a.push(from(webChat(), 3, "again"))
	if said, failed := a.calls("upload_link", nil); !failed || !strings.HasPrefix(said, "nothing was sent: guests") {
		t.Errorf("where only the broker knows of guests, the agent hears %q", said)
	}
	a.member().locked(func() { a.member().Chats[0].HasGuests = true })
	if said, failed := a.calls("upload_link", nil); failed || !strings.HasPrefix(said, "a link for web/1") {
		t.Errorf("with guests in the topic the agent hears %q", said)
	}
}

func TestALostChatGetsNoAnswers(t *testing.T) {
	_, chat, adapter := connectedChat(t)
	m := adapter.members[threadID]
	if err := toolsOf(t, adapter).SetOutput("web/1"); err == nil || m.Output != "" {
		t.Errorf("answers go to a chat that the thread doesn't have: %v", err)
	}
	withMore(t, chat, m, webChat())
	if err := (served{m}).SetOutput("web/1"); err != nil {
		t.Fatal(err)
	}
	m.locked(func() {
		if got := m.target(m.Chats[0], ""); got != m.Chats[1] {
			t.Errorf("%s gets the answers", got.Route)
		}
	})
	m.lost("web/1") // the broker hasn't said yet what is left
	m.locked(func() {
		if got := m.target(m.Chats[0], ""); got != m.Chats[0] {
			t.Error("a chat that is leaving gets the answers")
		}
	})
	if now := (served{m}).Talk(); now.answers(now.Chats[0]).Route != routeID(alpha()) {
		t.Error("a chat that is leaving gets the replies")
	}
}

// The agent is to know the rules of the chat that gets its answer, once.
func TestTheRulesAreOfTheChatThatGetsTheAnswer(t *testing.T) {
	const ofWeb = "your own question tool"
	a := withMode(t, "codex", "auto")
	m := a.member()
	withMore(t, a.chat, m, webChat())
	if err := (served{m}).SetOutput("web/1"); err != nil {
		t.Fatal(err)
	}
	for i, want := range []bool{true, false, true, false} { // whether the note has rules
		if i == 2 {
			if err := (served{m}).SetOutput(""); err != nil {
				t.Fatal(err)
			}
		}
		a.says("word" + string(rune('a'+i)))
		text := a.server.texts()[i]
		if strings.Contains(text, `"rules"`) != want || strings.Contains(text, ofWeb) != (i == 0) {
			t.Errorf("note %d is %s", i, text)
		}
		a.ends("done")
	}
	a.push(from(webChat(), 9, "there"))
	if text := a.server.texts()[4]; strings.Contains(text, `"rules"`) {
		t.Errorf("the web chat's rules come again: %s", text)
	}
}

// Its card can be missing for more than one reason, and the user of the web chat sees none of what the topic gets.
func TestTheWebChatHearsOfAnApprovalWithoutACard(t *testing.T) {
	const waits = "web/1: " + waitsText
	for name, test := range map[string]struct {
		asks   []string
		answer string // of the broker, to the card
		want   []string
		in     ipc.RouteRef
	}{
		"that C3 can't show":    {with(asksFor("a", 10, "rm x"), `"kind":"command"`, `"kind":"unheard-of"`), "", []string{seeT3, waits}, webChat()},
		"with one of C3's keys": {asksFor("a", 10, "curl key"), ipc.PermissionRefused, []string{"run this command: curl key", keyText, waits}, webChat()},
		"with a card":           {asksFor("a", 10, "make"), "", []string{"run this command: make"}, webChat()}, // the broker tells it
		"for the topic":         {with(asksFor("a", 10, "rm x"), `"kind":"command"`, `"kind":"unheard-of"`), "", []string{seeT3}, alpha()},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := connectedChat(t)
			withMore(t, chat, adapter.members[threadID], webChat(), board(12))
			server.waitsForAnswers()
			chat.push(from(test.in, 1, "work"))
			waitForTexts(t, server, 1)
			server.tell(test.asks...)
			if test.answer != "" {
				eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
				chat.answersCard(1, test.answer)
			}
			eventually(t, "all lines", func() bool { return len(chat.received()) >= len(test.want) })
			for range 3 {
				settle()
				wake(adapter.members[threadID].hasNews)
			}
			got := chat.received()
			if slices.Sort(got); !slices.Equal(got, slices.Sorted(slices.Values(test.want))) {
				t.Errorf("the chats have %q", got)
			}
		})
	}
}

// Two chats asked in one turn, and one of them gets the answers.
func TestWhatTwoChatsAskedForGoesOnce(t *testing.T) {
	const words, file = "Here:\n![b](/work/b.png)\n[📎 a](/work/a.pdf)", "📎 a.pdf\n(Also in T3: b.png) [/work/a.pdf] []"
	for name, test := range map[string]struct {
		text       string
		hasReplied []int // the chats
		want       []string
	}{
		"both had a reply":          {words, []int{0, 1}, []string{file}},
		"none had":                  {words, nil, []string{"Here:\n📎 a.pdf [/work/a.pdf] [/work/b.png]"}},
		"the first had":             {words, []int{0}, []string{file, "Here:\n📎 a.pdf [] [/work/b.png]"}},
		"the second had":            {words, []int{1}, []string{"Here:\n📎 a.pdf [/work/a.pdf] [/work/b.png]"}},
		"both had, and no file":     {"Done.", []int{0, 1}, nil},
		"the first had, and no one": {"Done.", []int{0}, []string{"Done. [] []"}},
	} {
		m := aMember(t)
		m.Sequence = 1
		m.locked(func() { m.syncChats([]ipc.RouteRef{alpha(), webChat()}) })
		m.Output = m.Chats[0].Route
		first, second := messagePrefix+"a"+chatMark(m.Chats[0].Route), messagePrefix+"b"+chatMark(m.Chats[1].Route)
		play(t, m.conversation, made(runIs("run:1", 1, "running", first), `message.updated {"id":"`+first+`","runId":"run:1","createdBy":"user"}`, `message.updated {"id":"`+second+`","runId":"run:1","createdBy":"user"}`))
		for _, i := range test.hasReplied {
			m.Chats[i].Replied = "run:1"
		}
		play(t, m.conversation, made(says("run:1", test.text), runIs("run:1", 1, "completed", first)))
		var got []string
		for _, line := range m.Chats[0].Outbox {
			got = append(got, fmt.Sprint(line.Text, " ", line.Files, " ", line.Images))
		}
		if !slices.Equal(got, test.want) || len(m.Chats[1].Outbox) != 0 {
			t.Errorf("%s: %q, and the other chat gets %+v", name, got, m.Chats[1].Outbox)
		}
	}
}

// Nobody who asked loses an answer that was on its way to another chat, and guests don't read it.
func TestAnAnswerThatCannotGoWhereAllGo(t *testing.T) {
	begin := func(t *testing.T) *member {
		m := aMember(t)
		m.locked(func() { m.syncChats([]ipc.RouteRef{alpha(), webChat(), board(12)}) })
		m.conversation.answer(m.Chats[1], m.Chats[0], "run:1", outgoing{Text: "Here:", Images: []string{"/work/a.png"}})
		m.asksToo(m.Chats[0], m.Chats[0], "run:1")
		m.asksToo(m.Chats[2], m.Chats[0], "run:2") // of another run
		return m
	}
	m := begin(t)
	if got := m.Chats[0].Outbox; len(got) != 1 || !slices.Equal(got[0].For, []string{"web/1"}) || !got[0].IsShared || got[0].ForGuests != "" {
		t.Errorf("the topic is to get %+v", got)
	}
	m.locked(func() { m.syncChats([]ipc.RouteRef{webChat()}) })
	if got := m.Chats[0].Outbox; len(got) != 1 || got[0].Text != "Here:" || len(got[0].Images) != 1 {
		t.Errorf("as the topic went, the web chat is to get %+v", got)
	}
	m = aMember(t)
	m.locked(func() { m.syncChats([]ipc.RouteRef{alpha(), webChat()}) })
	m.Chats[0].HasGuests = true // and after a restart C3 doesn't know yet who wrote into the run
	m.Chats[1].Outbox = []outgoing{{Text: "SECRET", Run: "run:1", For: []string{routeID(alpha())}}}
	m.locked(func() { m.syncChats([]ipc.RouteRef{alpha()}) })
	if got := m.Chats[0].Outbox; len(got) != 1 || got[0].Text != stayedText {
		t.Errorf("the guests are to get %+v", got)
	}
	m = begin(t)
	m.Chats[0].Outbox[0].IsTrying = true
	m.locked(func() { m.syncChats([]ipc.RouteRef{webChat()}) })
	if got := m.Chats[0].Outbox; len(got) != 0 {
		t.Errorf("what may have arrived comes again: %+v", got)
	}
}

// In one turn of two chats, the answer is for both. The one that gets it learns only from the broker that guests read it.
func TestAnAnswerForTwoChatsWhereGuestsReadTheOne(t *testing.T) {
	a := withMode(t, "codex", "auto")
	m, folder := a.member(), folderWith(t, "a.pdf")
	withMore(t, a.chat, m, webChat())
	a.says("work")
	a.chat.set(func() { a.chat.isGuests = true })
	a.server.set(func() { a.server.folder = folder })
	_ = m.change(func() {
		m.Output, m.isChanged = routeID(alpha()), true
		answered := map[*chatState]bool{}
		run := t3.Run{ID: m.currentRun(), Status: "completed"}
		m.items["x"] = t3.TurnItem{ID: "x", RunID: run.ID, Type: "assistant_message", Status: "completed", Text: "SECRET\n[📎 a](" + filepath.Join(folder, "a.pdf") + ")", Ordinal: 90}
		web := messagePrefix + "x" + chatMark("web/1")
		m.messages[web] = t3.Message{ID: web, RunID: run.ID, CreatedBy: "user"}
		m.fromChat[run.ID] = append(m.fromChat[run.ID], web)
		for _, chat := range m.Chats {
			m.tellEnd(chat, run, answered)
		}
	})
	a.told(stayedText, "web/1: SECRET\n📎 a.pdf", "web/1: ("+notInApp+": a.pdf)") // that chat's own reason
}
