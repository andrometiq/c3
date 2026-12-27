package main

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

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
