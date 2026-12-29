package main

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

// waits is a message in T3's queue, in the form that it has there.
func waits(run, place int, message, rest string) []string {
	id, text := fmt.Sprint("run:", run), fmt.Sprint("text  of ", run)
	if strings.HasPrefix(message, messagePrefix) {
		text, _ = note{Channel: "telegram", Topic: "[x](y)"}.over(text)
	}
	return []string{fmt.Sprintf(`run.updated {"id":%q,"ordinal":%d,"status":"queued","userMessageId":%q,"queuePosition":%d%s}`, id, run, message, place, rest),
		fmt.Sprintf(`message.updated {"id":%q,"runId":%q,"createdBy":"user","text":%q}`, message, id, text)}
}

func TestWhatWaitsInT3(t *testing.T) {
	other := newChatState("web/1")
	events := append(waits(2, 3, "c3:msg:2", ""), waits(3, 1, "typed:3", `,"queueHeld":true`)...)
	events = append(events, waits(4, 2, "c3:msg:4"+chatMark(other.Route), "")...)         // of another chat
	events = append(events, waits(5, 4, "c3:msg:5", `,"steerWhenReadyRunId":"run:1"`)...) // goes into the turn at work
	events = append(events, runIs("run:6", 6, "queued", "auto:6"), `message.updated {"id":"auto:6","runId":"run:6","createdBy":"agent","delegatedCompletion":{"parentRunId":"run:1"}}`)
	m, _ := stepsMember(t, "", append(events, runIs("run:1", 1, "running", "c3:msg:1"))...)
	asks := func(item string) (got string) {
		answer, err := m.runner.answer(t.Context(), ipc.T3Request{Action: ipc.T3Waiting, ThreadID: threadID, Chat: m.chat().Route, Item: item})
		if err != nil {
			return err.Error()
		}
		for _, one := range answer.Steps {
			got += fmt.Sprintf("%s %s: %s|%s|", one.ID, one.Status, one.Words, one.Input)
		}
		return got
	}
	if got, want := asks(""), "run:2 queued: text of 2|text  of 2|"; got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if got := asks("run:2"); got != "run:2 queued: text of 2|text  of 2|" {
		t.Errorf("one: %s", got)
	}
	if got := asks("run:4"); got != "this message doesn't wait in T3 any more" {
		t.Errorf("another chat's: %s", got)
	}
	m.chat().Route = "telegram/100/5" // the owner's own, where they also see what they typed in T3
	if got, want := asks(""), "run:3 held: text of 3|text  of 3|run:2 queued: text of 2|text  of 2|"; got != want {
		t.Errorf("in private\ngot  %s\nwant %s", got, want)
	}
	m.chat().HasGuests = true
	if got := asks(""); got != errNotShown.Error() {
		t.Errorf("among guests: %s", got)
	}
}

func (c *conversation) says(id, text string) {
	message := c.messages[id]
	message.ID, message.Text = id, text
	c.messages[id] = message
}

func TestAWaitingMessageGoesInOrOut(t *testing.T) {
	const (
		works   = "running"
		steered = "map[commandId:c3:cmd:r queuedRunId:run:2 targetRunId:run:1 threadId:thread:1 type:queued-message.promote-to-steer]"
		started = "map[commandId:c3:cmd:r runId:run:2 threadId:thread:1 type:queued-run.start]"
		taken   = "map[commandId:c3:cmd:r runId:run:2 threadId:thread:1 type:queued-run.cancel]"
	)
	for name, test := range map[string]struct {
		action, turn string
		change       func(*member)
		want         string
	}{
		"into the turn at work":  {ipc.T3SendNow, works, nil, steered},
		"while nothing works":    {ipc.T3SendNow, "interrupted", nil, started},
		"out":                    {ipc.T3TakeOut, works, nil, taken},
		"not beside a question":  {ipc.T3SendNow, works, func(m *member) { m.requests["q"] = t3.Request{ID: "q", Status: "pending"} }, "the agent waits for you; answer its card first"},
		"not a goal":             {ipc.T3SendNow, works, func(m *member) { m.says("c3:msg:2", "/goal\nShip it") }, "T3 would stop the turn at work for it"},
		"a goal when none works": {ipc.T3SendNow, "interrupted", func(m *member) { m.says("c3:msg:2", "/goal Ship it") }, started},
		"not into a compaction":  {ipc.T3SendNow, works, func(m *member) { m.says("c3:msg:1", "/Compact") }, "T3 would stop the turn at work for it"},
		"not into a guest's turn": {ipc.T3SendNow, works, func(m *member) {
			m.messages["c3:msg:g.x"] = t3.Message{ID: "c3:msg:" + guestMark + "x.12345678", RunID: "run:1"}
		}, "the turn at work isn't one that"},
		"not into one that stops": {ipc.T3SendNow, works, func(m *member) { m.stopped = "run:1" }, "the turn at work is just being stopped"},
		"not while T3 is away":    {ipc.T3SendNow, works, func(m *member) { m.isCurrent = false }, t3.ErrDown.Error()},
		"not among guests":        {ipc.T3TakeOut, works, func(m *member) { m.chat().HasGuests = true }, errNotShown.Error()},
		"what T3 refuses": {ipc.T3TakeOut, works, func(m *member) {
			m.server.(*fakeT3).refuse = func(map[string]any) error { return &t3.CallError{Reason: "no"} }
		}, "T3 refused it: no"},
		"what C3 can't be sure of": {ipc.T3TakeOut, works, func(m *member) { m.server.(*fakeT3).refuse = func(map[string]any) error { return t3.ErrLost } }, "unsure: The connection to T3 ended before it answered"},
	} {
		t.Run(name, func(t *testing.T) {
			m, _ := stepsMember(t, "", append(waits(2, 1, "c3:msg:2", ""), runIs("run:1", 1, test.turn, "c3:msg:1"))...)
			m.isCurrent = true
			if test.change != nil {
				test.change(m)
			}
			answer, err := m.runner.answer(t.Context(), ipc.T3Request{ID: "r", Action: test.action, ThreadID: threadID, Chat: m.chat().Route, Item: "run:2"})
			got := fmt.Sprint(err)
			if err == nil {
				got = strings.Trim(fmt.Sprint(m.server.(*fakeT3).taken()), "[]") + "]"
			} else if commands := m.server.(*fakeT3).taken(); len(commands) > 0 {
				t.Errorf("T3 got %v", commands)
			}
			if answer.IsUnsure {
				got = "unsure: " + got
			}
			if !strings.HasPrefix(got, test.want) || err == nil && answer.Text == "" {
				t.Errorf("got  %s with %q\nwant %s", got, answer.Text, test.want)
			}
		})
	}
}

func TestAMessageTakenOutHereIsNotToldOfAgain(t *testing.T) {
	for _, isHere := range []bool{true, false} {
		m, _ := stepsMember(t, "", append(waits(2, 1, "c3:msg:2", ""), runIs("run:1", 1, "running", "c3:msg:1"))...)
		if isHere {
			if _, err := m.runner.answer(t.Context(), ipc.T3Request{ID: "r", Action: ipc.T3TakeOut, ThreadID: threadID, Chat: m.chat().Route, Item: "run:2"}); err != nil {
				t.Fatal(err)
			}
		}
		play(t, m.conversation, made(runIs("run:2", 2, "cancelled", "c3:msg:2")))
		m.tick(start)
		m.tick(start.Add(time.Hour))
		if lines := strings.Join(sent(m.conversation), "|"); strings.Contains(lines, "taken out of the queue") == isHere {
			t.Errorf("taken out here %v: the chat reads %q", isHere, lines)
		}
	}
}

// The agent has replied to the turn at work already, and answers the message that goes into it in words.
func TestTheAnswerToAMessageSentNow(t *testing.T) {
	m, _ := stepsMember(t, "", append([]string{runIs("run:1", 1, "running", "c3:msg:1")}, waits(2, 1, "c3:msg:2", "")...)...)
	m.isCurrent, m.chat().Replied = true, "run:1"
	if _, err := m.runner.answer(t.Context(), ipc.T3Request{ID: "r", Action: ipc.T3SendNow, ThreadID: threadID, Chat: m.chat().Route, Item: "run:2"}); err != nil {
		t.Fatal(err)
	}
	play(t, m.conversation, made(`message.updated {"id":"c3:msg:2","runId":"run:1","createdBy":"user","text":"two"}`, runIs("run:2", 2, "cancelled", "c3:msg:2"),
		says("run:1", "The answer."), runIs("run:1", 1, "completed", "c3:msg:1")))
	if got := sent(m.conversation); !slices.Contains(got, "The answer.") {
		t.Errorf("the chat has %q", got)
	}
}

// If T3 refuses it, the last words are still for the message before.
func TestAMessageThatDoesNotGoInTakesNoAnswer(t *testing.T) {
	for refusal, want := range map[error]string{&t3.CallError{Reason: "no"}: "c3:msg:1", t3.ErrLost: "c3:msg:2"} { // it may have gone in
		m, _ := stepsMember(t, "", append([]string{runIs("run:1", 1, "running", "c3:msg:1")}, waits(2, 1, "c3:msg:2", "")...)...)
		m.isCurrent, m.chat().Pending = true, "c3:msg:1"
		m.server.(*fakeT3).refuse = func(map[string]any) error { return refusal }
		if _, err := m.runner.answer(t.Context(), ipc.T3Request{ID: "r", Action: ipc.T3SendNow, ThreadID: threadID, Chat: m.chat().Route, Item: "run:2"}); err == nil {
			t.Fatal("T3 refused nothing")
		}
		if got := m.chat().Pending; got != want {
			t.Errorf("%v: the answer is for %q", refusal, got)
		}
	}
}

func TestTheFreshStartStaysIfItsMessageIsTakenOut(t *testing.T) {
	m, _ := stepsMember(t, "", append(waits(2, 1, "c3:msg:2", ""), append(waits(3, 2, "c3:msg:3", ""), runIs("run:1", 1, "running", "c3:msg:1"))...)...)
	m.IsFresh = true
	m.landed(handover{ID: "2", IsFresh: true})
	m.landed(handover{ID: "3"})
	for _, run := range []string{"run:3", "run:2"} {
		if _, err := m.runner.answer(t.Context(), ipc.T3Request{ID: run, Action: ipc.T3TakeOut, ThreadID: threadID, Chat: m.chat().Route, Item: run}); err != nil {
			t.Fatal(err)
		}
		if m.IsFresh != (run == "run:2") {
			t.Errorf("without %s the next message starts afresh: %v", run, m.IsFresh)
		}
	}
	m, _ = stepsMember(t, "", append(waits(2, 1, "c3:msg:2", ""), runIs("run:1", 1, "running", "c3:msg:1"))...)
	m.landed(handover{ID: "2", IsFresh: true}) // "/new" and its words in one message
	if _, err := m.runner.answer(t.Context(), ipc.T3Request{ID: "r", Action: ipc.T3TakeOut, ThreadID: threadID, Chat: m.chat().Route, Item: "run:2"}); err != nil || m.IsFresh {
		t.Errorf("%v, and another message starts afresh: %v", err, m.IsFresh)
	}
}

func TestTheRulesGoOnceMoreIfTheirMessageIsTakenOut(t *testing.T) {
	m, _ := stepsMember(t, "", append(waits(2, 1, "c3:msg:2", ""), append(waits(3, 2, "c3:msg:3", ""), runIs("run:1", 1, "running", "c3:msg:1"))...)...)
	m.chat().NeedsSheet = true
	m.landed(handover{ID: "2"})
	m.landed(handover{ID: "3"})
	for _, run := range []string{"run:3", "run:2"} {
		if _, err := m.runner.answer(t.Context(), ipc.T3Request{ID: run, Action: ipc.T3TakeOut, ThreadID: threadID, Chat: m.chat().Route, Item: run}); err != nil {
			t.Fatal(err)
		}
		if m.chat().NeedsSheet != (run == "run:2") {
			t.Errorf("without %s the next message carries the rules: %v", run, m.chat().NeedsSheet)
		}
	}
}

func TestARollbackBringsTheRulesAgain(t *testing.T) {
	m, _ := stepsMember(t, "", runIs("run:1", 1, "completed", "c3:msg:1"), runIs("run:2", 2, "completed", "c3:msg:2"))
	m.landed(handover{ID: "1"})
	if m.chat().NeedsSheet {
		t.Fatal("the rules went out")
	}
	m.Fresh, m.isCurrent = "c3:msg:2", true
	back := made(runIs("run:2", 2, "rolled_back", "c3:msg:2"))
	play(t, m.conversation, back)
	if !m.chat().NeedsSheet || m.IsFresh {
		t.Errorf("after a rollback: rules %v, an empty context %v", m.chat().NeedsSheet, m.IsFresh)
	}
	m.landed(handover{ID: "3"})
	if play(t, m.conversation, back); m.chat().NeedsSheet {
		t.Error("the same rollback brings the rules twice")
	}
}

// What T3 held back goes too when one of them begins, so a page's among them counts, and the owner's yes for their own.
func TestAMessageSentNowAndFullAccess(t *testing.T) {
	for name, test := range map[string]struct{ word, others, own string }{
		"alone in a chat that is trusted":  {ipc.FullAccessKeep, "", fullMode},
		"beside a page's":                  {ipc.FullAccessKeep, messagePrefix + pageMark + "p" + chatMark("board/12"), "auto"},
		"in a chat that never said a word": {ipc.FullAccessAsk, "", "auto"},
	} {
		t.Run(name, func(t *testing.T) {
			a := withBoard(t, fullMode)
			a.chat.set(func() { a.chat.access = test.word })
			chat := a.member().chat().Route
			a.server.set(func() {
				a.server.turns = append(a.server.turns, &fakeTurn{number: 1, message: messagePrefix + "o" + chatMark(chat), text: "own", status: "queued", isHeld: true})
				a.server.show(a.server.turns[0])
				if test.others != "" {
					a.server.turns = append(a.server.turns, &fakeTurn{number: 2, message: test.others, text: "psst", status: "queued", isHeld: true})
					a.server.show(a.server.turns[1])
				}
			})
			a.settled()
			if _, err := a.member().runner.answer(t.Context(), ipc.T3Request{ID: "r", Action: ipc.T3SendNow, ThreadID: threadID, Chat: chat, Item: "run:1"}); err != nil {
				t.Fatal(err)
			}
			a.endTurn()
			a.began("own", test.own)
			a.began("psst", "auto")
			if test.others != "" && a.server.turns[1].mode == "" {
				t.Error("the page's never began")
			}
		})
	}
}

func TestQueueByDefaultAndNowBargeIn(t *testing.T) {
	server, chat, _ := connectedChat(t)
	server.set(func() { server.hasQueue = true })
	words := []string{"first", "second", "urgent", "after"}

	// Idle: normal message omits deliveryIntent and starts immediately.
	chat.push(message(1, "first"))
	waitForQueue(t, server, words, "first running")
	if last := server.last(); last["deliveryIntent"] != nil {
		t.Fatalf("idle normal message set deliveryIntent=%v", last["deliveryIntent"])
	}

	// Mid-turn: normal message omits deliveryIntent and queues behind the active turn.
	chat.push(message(2, "second"))
	waitForQueue(t, server, words, "first running", "second queued")
	if last := server.last(); last["deliveryIntent"] != nil {
		t.Fatalf("mid-turn normal message set deliveryIntent=%v", last["deliveryIntent"])
	}

	// Bare /now sends a short hint and dispatches nothing to T3.
	before := len(server.taken())
	chat.push(message(3, "/now"))
	eventually(t, "bare /now hint", func() bool {
		return slices.ContainsFunc(chat.received(), func(s string) bool { return strings.Contains(s, "/now <message>") })
	})
	if len(server.taken()) != before {
		t.Fatalf("bare /now dispatched to T3: %v", server.taken()[before:])
	}

	// Explicit /now <msg>: strips prefix, sets deliveryIntent="auto", and steers into the active turn.
	chat.push(message(4, "/now urgent"))
	waitForTexts(t, server, 3)
	if last := server.last(); last["deliveryIntent"] != "auto" || strings.Contains(last["text"].(string), "/now") || !strings.Contains(last["text"].(string), "urgent") {
		t.Fatalf("/now dispatch = %v", last)
	}
	waitForQueue(t, server, words, "first running", "second queued")

	// /now with attachment only (no caption text) uploads and barges in.
	path := filepath.Join(t.TempDir(), "note.txt")
	if err := os.WriteFile(path, []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	chat.set(func() { chat.files["f1"] = path })
	att := message(5, "/now")
	att.Attachments = []c3types.Attachment{{Kind: "document", FileID: "f1", Name: "note.txt", MIME: "text/plain"}}
	chat.push(att)
	waitForTexts(t, server, 4)
	if last := server.last(); last["deliveryIntent"] != "auto" {
		t.Fatalf("/now with attachment dispatch = %v", last)
	}

	// Idle /now starts immediately with deliveryIntent="auto".
	server.set(func() {
		server.endTurn("completed", false)
		server.endTurn("completed", false)
	})
	chat.push(message(6, "/now after"))
	waitForQueue(t, server, words, "first completed", "second completed", "after running")
	if last := server.last(); last["deliveryIntent"] != "auto" {
		t.Fatalf("idle /now dispatch = %v", last)
	}
}

func TestNowBlockedForGuestsPagesAndForwards(t *testing.T) {
	a := withBoard(t, "auto")
	a.says("work")

	guest := fromGuest(2, "/now from guest")
	page := ofPage(3, "/now from page")
	fwd := message(4, "/now forwarded")
	fwd.ForwardOrigin = &c3types.ForwardOrigin{Name: "Someone"}

	for name, in := range map[string]c3types.Inbound{"guest": guest, "board page": page, "forward": fwd} {
		t.Run(name, func(t *testing.T) {
			if word, _ := commandOf(&in); word != "" {
				t.Fatalf("%s parsed as command %q", name, word)
			}
			before := len(a.server.texts())
			a.chat.push(in)
			waitForTexts(t, a.server, before+1)
			last := a.server.last()
			if last["deliveryIntent"] != nil {
				t.Errorf("%s set deliveryIntent=%v", name, last["deliveryIntent"])
			}
			if !strings.Contains(last["text"].(string), "/now") {
				t.Errorf("%s unexpectedly stripped /now: %q", name, last["text"])
			}
		})
	}
}

func TestNormalMessageLeavesOpenApprovalIntactWhileNowDeclines(t *testing.T) {
	server, chat, _ := chatting(t)
	server.set(func() { server.hasQueue = true })
	server.tell(asksFor("a", 10, "git push")...)
	expect(t, server, chat, []string{"run this command: git push"}, []string{})

	// Normal message queues without declining the open approval.
	chat.push(message(2, "after this, run tests"))
	waitForTexts(t, server, 2)
	settle()
	if last := server.last(); last["deliveryIntent"] != nil {
		t.Fatalf("normal message set deliveryIntent=%v", last["deliveryIntent"])
	}
	if got := server.answers(); len(got) != 0 {
		t.Fatalf("normal message declined open approval: %q", got)
	}

	// Explicit /now declines the open approval and barges in.
	chat.push(message(3, "/now skip the push"))
	waitForTexts(t, server, 3)
	expect(t, server, chat, []string{"run this command: git push", "#1 not_run A message came instead"}, []string{"a decline" + wroteInstead})
	if last := server.last(); last["deliveryIntent"] != "auto" {
		t.Fatalf("/now did not set deliveryIntent=auto: %v", last)
	}
}

func TestWaitingCardSignalsByDriverAndLifecycle(t *testing.T) {
	for driver, wantRestart := range map[string]bool{
		"claudeAgent": false,
		"codex":       false,
		"antigravity": true,
		"acpRegistry": true,
	} {
		t.Run(driver, func(t *testing.T) {
			server, chat, _ := connectedChat(t)
			server.set(func() {
				server.hasQueue = true
				server.providers = fmt.Sprintf(`{"instanceId":"claude","driver":%q,"models":[{"slug":"small","name":"Small"}]}`, driver)
			})
			frames := func() (got []ipc.T3QueuedMsg) {
				chat.set(func() { got = slices.Clone(chat.queuedFrames) })
				return got
			}
			chat.push(message(1, "working"))
			waitForQueue(t, server, []string{"working"}, "working running")

			// First queued message emits waiting-card signal with driver-aware RestartsTurn and preview.
			chat.push(message(2, "second"))
			eventually(t, "first waiting-card frame", func() bool { return len(frames()) >= 1 })
			first := frames()[0]
			if first.RunID != "run:2" || first.Preview != "second" || first.Count != 1 || first.RestartsTurn != wantRestart || first.Chat != routeID(alpha()) {
				t.Fatalf("first frame = %+v, want RunID=run:2 Preview=second Count=1 RestartsTurn=%v", first, wantRestart)
			}

			// Second queued message keeps the oldest (FIFO head) RunID=run:2 with Count=2.
			chat.push(message(3, "third"))
			eventually(t, "updated waiting-card frame", func() bool { return len(frames()) >= 2 })
			second := frames()[1]
			if second.RunID != "run:2" || second.Preview != "second" || second.Count != 2 || second.RestartsTurn != wantRestart {
				t.Fatalf("second frame = %+v, want RunID=run:2 Preview=second Count=2 RestartsTurn=%v", second, wantRestart)
			}

			// When active turns finish and no queued runs remain, a clear frame (RunID="") is sent.
			server.set(func() {
				server.endTurn("completed", false)
				server.endTurn("completed", false)
			})
			eventually(t, "clear waiting-card frame", func() bool {
				got := frames()
				return len(got) >= 3 && got[len(got)-1].RunID == ""
			})
		})
	}

	t.Run("guest chat gets no waiting-card frame", func(t *testing.T) {
		server, chat, adapter := connectedChat(t)
		server.set(func() { server.hasQueue = true })
		inGuestChat(chat, adapter)
		chat.push(message(1, "working"))
		waitForQueue(t, server, []string{"working"}, "working running")
		chat.push(message(2, "queued"))
		waitForQueue(t, server, []string{"working", "queued"}, "working running", "queued queued")
		settle()
		var got []ipc.T3QueuedMsg
		chat.set(func() { got = slices.Clone(chat.queuedFrames) })
		if len(got) != 0 {
			t.Errorf("guest chat emitted waiting-card frames: %+v", got)
		}
	})

	t.Run("web and board chats get no waiting-card frame", func(t *testing.T) {
		a := withBoard(t, "auto")
		withMore(t, a.chat, a.member(), webChat(), board(12))
		a.says("working")
		a.comments("on board")
		a.push(from(webChat(), 3, "on web"))
		a.settled()
		settle()
		var got []ipc.T3QueuedMsg
		a.chat.set(func() { got = slices.Clone(a.chat.queuedFrames) })
		if len(got) != 0 {
			t.Errorf("board/web emitted waiting-card frames: %+v", got)
		}
	})

	t.Run("reaction event gets no waiting-card frame", func(t *testing.T) {
		server, chat, _ := connectedChat(t)
		server.set(func() { server.hasQueue = true })
		chat.push(message(1, "working"))
		waitForQueue(t, server, []string{"working"}, "working running")
		chat.push(c3types.Inbound{
			Channel: "telegram", ChatID: -100, TopicID: alpha().TopicID, MessageID: 2,
			Kind:   c3types.InboundReaction,
			Sender: c3types.Sender{UserID: 42, Username: "owner"},
			Event:  &c3types.InboundEvent{Reaction: &c3types.ReactionEvent{MessageID: 1, Added: []string{"👍"}}},
		})
		waitForTexts(t, server, 2)
		settle()
		var got []ipc.T3QueuedMsg
		chat.set(func() { got = slices.Clone(chat.queuedFrames) })
		if len(got) != 0 {
			t.Errorf("reaction emitted waiting-card frames: %+v", got)
		}
	})
}

func TestWaitingCardFIFOAndNextCardAfterCancelOrPromote(t *testing.T) {
	for _, action := range []string{ipc.T3TakeOut, ipc.T3SendNow} {
		t.Run(action, func(t *testing.T) {
			server, chat, adapter := connectedChat(t)
			server.set(func() { server.hasQueue = true })
			frames := func() (got []ipc.T3QueuedMsg) {
				chat.set(func() { got = slices.Clone(chat.queuedFrames) })
				return got
			}
			chat.push(message(1, "working"))
			waitForQueue(t, server, []string{"working"}, "working running")
			chat.push(message(2, "first queued"))
			eventually(t, "card for first queued", func() bool { return len(frames()) >= 1 })
			chat.push(message(3, "second queued"))
			eventually(t, "updated card for two queued", func() bool {
				got := frames()
				return len(got) >= 2 && got[len(got)-1].Count == 2
			})
			head := frames()[len(frames())-1]
			if head.RunID != "run:2" || head.Preview != "first queued" || head.Count != 2 {
				t.Fatalf("head before %s = %+v, want RunID=run:2 Preview='first queued' Count=2", action, head)
			}

			// Act on the oldest queued run (run:2), then T3 transitions run:2 out of the queue.
			if _, err := adapter.answer(t.Context(), ipc.T3Request{
				ID: "act1", Action: action, ThreadID: threadID, Chat: routeID(alpha()), Item: "run:2",
			}); err != nil {
				t.Fatalf("%s failed: %v", action, err)
			}
			var msg2 string
			server.set(func() { msg2 = server.turns[1].message })
			server.tell(runIs("run:2", 2, "cancelled", msg2))

			// tellQueued MUST emit a fresh waiting card for the next remaining queued run (run:3).
			eventually(t, "fresh card for second queued", func() bool {
				got := frames()
				last := got[len(got)-1]
				return last.RunID == "run:3" && last.Preview == "second queued" && last.Count == 1
			})
		})
	}
}

func TestNowWithPhotoAlbumAndSplitBurstKeepsAllPartsTogether(t *testing.T) {
	t.Run("3-photo album in merged burst", func(t *testing.T) {
		server, chat, _ := connectedChat(t)
		server.set(func() { server.hasQueue = true })
		chat.push(message(1, "working"))
		waitForQueue(t, server, []string{"working"}, "working running")

		dir := t.TempDir()
		for i := 1; i <= 3; i++ {
			p := filepath.Join(dir, fmt.Sprintf("img%d.jpg", i))
			if err := os.WriteFile(p, []byte(fmt.Sprintf("photo-%d", i)), 0o600); err != nil {
				t.Fatal(err)
			}
			chat.set(func() { chat.files[fmt.Sprintf("p%d", i)] = p })
		}
		album := c3types.Inbound{
			Channel: "telegram", ChatID: -100, TopicID: alpha().TopicID, MessageID: 12,
			Sender: c3types.Sender{UserID: 42, Username: "owner"},
			Text:   "/now inspect all three",
			Merged: []c3types.MergedSource{
				{MessageID: 10, Sender: c3types.Sender{UserID: 42, Username: "owner"}, Text: "/now inspect all three"},
				{MessageID: 11, Sender: c3types.Sender{UserID: 42, Username: "owner"}, Text: ""},
				{MessageID: 12, Sender: c3types.Sender{UserID: 42, Username: "owner"}, Text: ""},
			},
			Attachments: []c3types.Attachment{
				{Kind: "photo", FileID: "p1", Name: "img1.jpg", MIME: "image/jpeg", SourceMessageID: 10},
				{Kind: "photo", FileID: "p2", Name: "img2.jpg", MIME: "image/jpeg", SourceMessageID: 11},
				{Kind: "photo", FileID: "p3", Name: "img3.jpg", MIME: "image/jpeg", SourceMessageID: 12},
			},
		}
		before := len(server.taken())
		chat.push(album)
		waitForTexts(t, server, 2)
		settle()
		dispatched := 0
		var dispatchCmd map[string]any
		for _, cmd := range server.taken()[before:] {
			if cmd["type"] == "message.dispatch" {
				dispatched++
				dispatchCmd = cmd
			}
		}
		if dispatched != 1 {
			t.Fatalf("got %d message.dispatch calls, want 1 (all 3 photos together)", dispatched)
		}
		if dispatchCmd["deliveryIntent"] != "auto" {
			t.Fatalf("deliveryIntent = %v, want auto", dispatchCmd["deliveryIntent"])
		}
		if strings.Contains(dispatchCmd["text"].(string), "/now") || !strings.Contains(dispatchCmd["text"].(string), "inspect all three") {
			t.Fatalf("unexpected text: %q", dispatchCmd["text"])
		}
		atts, ok := dispatchCmd["attachments"].([]t3.Attachment)
		if !ok || len(atts) != 3 {
			t.Fatalf("got attachments=%#v (ok=%v), want 3 t3.Attachments", dispatchCmd["attachments"], ok)
		}
	})

	t.Run("sleep-queued album stays together while unrelated message stays separate", func(t *testing.T) {
		p1 := message(10, "/now look")
		p1.MediaGroupID = "alb-1"
		p1.Attachments = []c3types.Attachment{{Kind: "photo", FileID: "p1"}}
		p2 := message(11, "")
		p2.MediaGroupID = "alb-1"
		p2.Attachments = []c3types.Attachment{{Kind: "photo", FileID: "p2"}}
		p3 := message(12, "")
		p3.MediaGroupID = "alb-1"
		p3.Attachments = []c3types.Attachment{{Kind: "photo", FileID: "p3"}}
		unrelated := message(13, "separate later thought")

		got := batches([]c3types.Inbound{p1, p2, p3, unrelated})
		if len(got) != 2 {
			t.Fatalf("got %d batches, want 2: %+v", len(got), got)
		}
		if len(got[0]) != 3 || got[0][0].MessageID != 10 || got[0][2].MessageID != 12 {
			t.Errorf("album batch = %+v, want 3 album parts", got[0])
		}
		if len(got[1]) != 1 || got[1][0].MessageID != 13 {
			t.Errorf("unrelated batch = %+v, want [13]", got[1])
		}
	})

	t.Run("split long text in merged burst stays in one /now batch", func(t *testing.T) {
		split := c3types.Inbound{
			Channel: "telegram", ChatID: -100, TopicID: alpha().TopicID, MessageID: 21,
			Sender: c3types.Sender{UserID: 42, Username: "owner"},
			Text:   "/now first part\nsecond part",
			Merged: []c3types.MergedSource{
				{MessageID: 20, Sender: c3types.Sender{UserID: 42, Username: "owner"}, Text: "/now first part"},
				{MessageID: 21, Sender: c3types.Sender{UserID: 42, Username: "owner"}, Text: "second part"},
			},
		}
		got := batches([]c3types.Inbound{split})
		if len(got) != 1 || len(got[0]) != 2 {
			t.Fatalf("got %d batches (%+v), want 1 batch of 2 parts", len(got), got)
		}
	})
}

func TestT3StreamReconnectPreservesWaitingCard(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	server.set(func() { server.hasQueue = true })
	frames := func() (got []ipc.T3QueuedMsg) {
		chat.set(func() { got = slices.Clone(chat.queuedFrames) })
		return got
	}

	chat.push(message(1, "working"))
	waitForQueue(t, server, []string{"working"}, "working running")
	chat.push(message(2, "still waiting"))
	eventually(t, "initial waiting card", func() bool {
		got := frames()
		return len(got) == 1 && got[0].RunID == "run:2"
	})

	// Simulate a transient T3 stream disconnect (Lost) followed by a reconnect snapshot
	// where run:1 is still running and run:2 is still queued.
	m := adapter.members[threadID]
	if err := m.take(t3.Update{Lost: true}); err != nil {
		t.Fatal(err)
	}
	var msg1, msg2 string
	server.set(func() {
		msg1, msg2 = server.turns[0].message, server.turns[1].message
	})
	snapshot := snapshotOf(t, made(
		`thread.created {"id":"thread:1","projectId":"p","title":"T","runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"}}`,
		runIs("run:1", 1, "running", msg1),
		fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user","text":"working"}`, msg1),
		fmt.Sprintf(`run.updated {"id":"run:2","ordinal":2,"status":"queued","userMessageId":%q,"queuePosition":1}`, msg2),
		fmt.Sprintf(`message.updated {"id":%q,"runId":"run:2","createdBy":"user","text":"still waiting"}`, msg2),
	))
	if err := m.take(snapshot); err != nil {
		t.Fatal(err)
	}
	settle()

	// The waiting card must NOT have been cleared and run:2 must NOT have been re-seeded.
	got := frames()
	if len(got) != 1 || got[0].RunID != "run:2" {
		t.Fatalf("frames after reconnect = %+v, want only the original run:2 frame", got)
	}
	m.locked(func() {
		if m.seededQueued["run:2"] {
			t.Errorf("run:2 was wrongly added to seededQueued on reconnect")
		}
	})
}

func TestMakeWayTimestampGuardAgainstDelayedNow(t *testing.T) {
	server, chat, adapter := chatting(t)
	server.set(func() { server.hasQueue = true })
	server.tell(asksFor("a", 10, "git push")...)
	expect(t, server, chat, []string{"run this command: git push"}, []string{})

	// Confirm the approval's CameAt was recorded when the card was posted.
	m := adapter.members[threadID]
	var cameAt time.Time
	eventually(t, "approval CameAt recorded", func() bool {
		m.locked(func() { cameAt = m.chat().CameAt["a"] })
		return !cameAt.IsZero()
	})

	// Delayed /now written BEFORE the approval card appeared: must NOT auto-decline it,
	// and must omit deliveryIntent so T3 queues it instead of taking it as a decline.
	earlyNow := message(2, "/now old thought")
	earlyNow.Timestamp = cameAt.Add(-10 * time.Second)
	chat.push(earlyNow)
	waitForTexts(t, server, 2)
	settle()
	if got := server.answers(); len(got) != 0 {
		t.Fatalf("delayed /now written before approval declined it: %q", got)
	}
	if last := server.last(); last["deliveryIntent"] != nil {
		t.Fatalf("delayed /now set deliveryIntent=%v while approval stayed open", last["deliveryIntent"])
	}

	// Fresh /now written AFTER the approval card appeared: DOES decline it and barges in.
	laterNow := message(3, "/now skip the push")
	laterNow.Timestamp = cameAt.Add(5 * time.Second)
	chat.push(laterNow)
	waitForTexts(t, server, 3)
	expect(t, server, chat, []string{"run this command: git push", "#1 not_run A message came instead"}, []string{"a decline" + wroteInstead})
	if last := server.last(); last["deliveryIntent"] != "auto" {
		t.Fatalf("fresh /now did not set deliveryIntent=auto: %v", last)
	}
}

func TestWaitingCardRequiresBrokerCapability(t *testing.T) {
	server, chat := newFakeT3(), newFakeBroker(t)
	chat.accepts = []string{threadCapability, ipc.CapabilityRoutes} // older broker without CapabilityT3Queued
	server.set(func() { server.hasQueue = true })
	startAdapter(t, server, t.TempDir())
	chat.push(message(1, "working"))
	waitForQueue(t, server, []string{"working"}, "working running")
	chat.push(message(2, "queued"))
	waitForQueue(t, server, []string{"working", "queued"}, "working running", "queued queued")
	settle()
	var got []ipc.T3QueuedMsg
	chat.set(func() { got = slices.Clone(chat.queuedFrames) })
	if len(got) != 0 {
		t.Fatalf("sent OpT3Queued to broker without CapabilityT3Queued: %+v", got)
	}
}

func TestWaitingCardRetriesAfterFailedBrokerWrite(t *testing.T) {
	events := append([]string{runIs("run:1", 1, "running", "c3:msg:1")}, waits(2, 1, "c3:msg:2", "")...)
	m, _ := stepsMember(t, "", events...)
	session := adaptercore.NewSession("t3")
	m.session = &session
	m.isKnown, m.isCurrent, m.canQueueCard = true, true, true
	m.session.SetRouteStateLocked([]ipc.RouteRef{alpha()}, nil)
	m.chat().Route = routeID(alpha())
	route := m.chat().Route

	// First call: closed pipe fails WriteJSON; queuedNoted must NOT record the frame.
	c1, c2 := net.Pipe()
	_ = c1.Close()
	_ = c2.Close()
	m.conn = ipc.NewConn(c1)
	m.tellQueued()
	m.locked(func() {
		if prev := m.queuedNoted[route]; prev.RunID != "" {
			t.Fatalf("failed write marked queuedNoted=%+v", prev)
		}
	})

	// Second call on a working pipe retries and delivers the waiting-card frame.
	a, b := net.Pipe()
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	m.conn = ipc.NewConn(a)
	peer := ipc.NewConn(b)
	gotCh := make(chan ipc.T3QueuedMsg, 1)
	go func() {
		raw, err := peer.ReadFrame()
		if err != nil {
			return
		}
		var frame ipc.T3QueuedMsg
		if json.Unmarshal(raw, &frame) == nil {
			gotCh <- frame
		}
	}()
	m.tellQueued()
	select {
	case got := <-gotCh:
		if got.Op != ipc.OpT3Queued || got.RunID != "run:2" || got.Preview != "text of 2" || got.Count != 1 {
			t.Fatalf("retried frame = %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for retried OpT3Queued frame")
	}
	m.locked(func() {
		if prev := m.queuedNoted[route]; prev.RunID != "run:2" {
			t.Fatalf("successful retry did not record queuedNoted: %+v", prev)
		}
	})
}

func TestPromoteDriverAwareAnswerText(t *testing.T) {
	for driver, want := range map[string]string{
		"claudeAgent": "✅ It goes into the turn at work.",
		"codex":       "✅ It goes into the turn at work.",
		"antigravity": "✅ Interrupting the current turn and sending it now.",
		"acpRegistry": "✅ Interrupting the current turn and sending it now.",
	} {
		t.Run(driver, func(t *testing.T) {
			events := append(waits(2, 1, "c3:msg:2", ""),
				runIs("run:1", 1, "running", "c3:msg:1"),
				fmt.Sprintf(`provider-thread.updated {"id":"pt:1","driver":%q}`, driver),
				`run.updated {"id":"run:1","ordinal":1,"status":"running","userMessageId":"c3:msg:1","providerThreadId":"pt:1"}`,
			)
			m, _ := stepsMember(t, "", events...)
			m.isCurrent = true
			answer, err := m.runner.answer(t.Context(), ipc.T3Request{ID: "r", Action: ipc.T3SendNow, ThreadID: threadID, Chat: m.chat().Route, Item: "run:2"})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if answer.Text != want {
				t.Errorf("driver %s: got %q, want %q", driver, answer.Text, want)
			}
		})
	}
}
