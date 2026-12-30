package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	timedOutCard = "#1 timed_out Owner unavailable"
	agyPush      = `use this tool: "run_command git push …"` // what agyWants asks for, in C3's words
)

// timesOut has C3 decline what has waited for so long.
func timesOut(m *member, after time.Duration) {
	m.locked(func() { m.approvalTimeout = after })
	wake(m.hasNews)
}

// agyWants is an approval of Antigravity's, whose driver takes no feedback, in a run.
func agyWants(id string, run, ordinal int) []string {
	return with(agyAsksInput(id, ordinal, "antigravity", "run_command", "Run it?", map[string]any{"command": "git push origin main"}), "run:1", fmt.Sprint("run:", run))
}

// atWork is Claude at work on a chat message in run:1, on auto.
func atWork(t *testing.T) (*fakeT3, *fakeBroker, *adapter) {
	t.Helper()
	tellsAfter(t, 1_000_000) // a slow machine isn't what these are about
	return chatting(t)
}

// agyAtWork is Antigravity at work on a chat message in run:1, on auto.
func agyAtWork(t *testing.T, folder string) (*fakeT3, *fakeBroker, *adapter) {
	t.Helper()
	tellsAfter(t, 1_000_000)
	server, chat := newFakeT3(), newFakeBroker(t)
	server.providers = `{"instanceId":"agy","driver":"antigravity"}`
	server.tell(inT3("auto", "agy"))
	server.waitsForAnswers()
	adapter := startAdapter(t, server, folder)
	chat.push(message(1, "work"))
	waitForTexts(t, server, 1)
	return server, chat, adapter
}

// timesOutIn has one approval of a run time out, and waits until C3 has declined it.
func timesOutIn(t *testing.T, server *fakeT3, chat *fakeBroker, m *member, id string, run int) {
	t.Helper()
	timesOut(m, time.Hour)
	var cards int
	chat.set(func() { cards = len(chat.cards) })
	server.tell(agyWants(id, run, 10)...)
	eventually(t, "the card of "+id, func() (isOut bool) {
		m.locked(func() {
			isOnItsWay := func(chat *chatState) bool { return chat.Trying != nil }
			isOut = !m.chat().CameAt[id].IsZero() && len(m.unseen) == 0 && !slices.ContainsFunc(m.Chats, isOnItsWay) // the message that began the run, too
		})
		return isOut
	})
	timesOut(m, time.Nanosecond)
	line := fmt.Sprintf("#%d timed_out Owner unavailable", cards+1)
	eventually(t, line, func() bool {
		return slices.Contains(chat.received(), line) && slices.Contains(server.answers(), id+" decline")
	})
	timesOut(m, time.Hour)
}

// ends ends the last run as the agent does that got no reason for a no: without a word.
func (f *fakeT3) ends(status string) {
	f.set(func() {
		message := ""
		for _, command := range f.commands {
			if command["type"] == "message.dispatch" {
				message = command["messageId"].(string)
			}
		}
		f.add(runIs(fmt.Sprint("run:", f.runs), f.runs, status, message))
	})
}

// goOns are C3's own messages to the agent, by their ids.
func (f *fakeT3) goOns() (ids []string) {
	for _, command := range f.taken() {
		if id, _ := command["messageId"].(string); command["type"] == "message.dispatch" && isTimeoutCont(id) {
			ids = append(ids, id)
		}
	}
	return ids
}

func contOf(m *member) (p *timeoutCont) {
	m.locked(func() {
		if m.PendingTimeoutCont != nil {
			copied := *m.PendingTimeoutCont
			p = &copied
		}
	})
	return p
}

func streakOf(m *member) (streak int) {
	m.locked(func() { streak = m.TimeoutContStreak })
	return streak
}

func TestAnApprovalTimesOut(t *testing.T) {
	for name, test := range map[string]struct {
		events []string
		answer string
	}{
		"the agent hears why":            {asksFor("a", 10, "git push"), "a decline: " + whyTimedOut},
		"its driver can't tell it why":   {agyWants("a", 1, 10), "a decline"},
		"a file change of Claude's, too": {with(asksFor("a", 10, "git push"), `"requestKind":"command"`, `"requestKind":"file-change"`), "a decline: " + whyTimedOut},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := atWork(t)
			m := adapter.members[threadID]
			timesOut(m, time.Hour)
			server.tell(test.events...)
			eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
			settle()
			if got := server.answers(); len(got) > 0 {
				t.Fatalf("it was declined at once: %q", got)
			}
			timesOut(m, time.Nanosecond)
			expect(t, server, chat, []string{chat.received()[0], timedOutCard}, []string{test.answer})
		})
	}
}

// The agent that heard why goes on in its own turn, so nothing more may reach it.
func TestAnAgentThatHeardWhyGetsNoMessage(t *testing.T) {
	server, chat, adapter := atWork(t)
	m := adapter.members[threadID]
	server.tell(asksFor("a", 10, "git push")...)
	eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
	timesOut(m, time.Nanosecond)
	eventually(t, "the card is settled", func() bool { return slices.Contains(chat.received(), timedOutCard) })
	if p := contOf(m); p != nil {
		t.Errorf("C3 would have it go on: %+v", p)
	}
	server.tell(fmt.Sprintf(`message.updated {"id":"approval-feedback:a","runId":"run:1","createdBy":"user","text":%q}`, whyTimedOut)) // as T3 records it
	server.answer("the rest is done")
	eventually(t, "the answer", func() bool { return slices.Contains(chat.received(), "the rest is done") })
	settle()
	if got := server.goOns(); len(got) > 0 {
		t.Errorf("C3 had it go on: %q", got)
	}
}

func TestWhatDoesNotTimeOut(t *testing.T) {
	inMode := func(mode string) func(*testing.T, *fakeT3, *fakeBroker, *adapter) {
		return func(t *testing.T, server *fakeT3, _ *fakeBroker, adapter *adapter) {
			server.tell(inT3(mode, "claude"))
			waitForThread(t, adapter, mode, func(thread t3.Thread) bool { return thread.RuntimeMode == mode })
		}
	}
	for name, test := range map[string]struct {
		events []string
		setup  func(*testing.T, *fakeT3, *fakeBroker, *adapter)
		after  time.Duration
	}{
		"the timeout is off": {events: asksFor("a", 10, "git push"), after: 0},
		"supervised":         {events: asksFor("a", 10, "git push"), after: 1, setup: inMode("approval-required")},
		"edits only":         {events: asksFor("a", 10, "git push"), after: 1, setup: inMode("auto-accept-edits")},
		"full access":        {events: asksFor("a", 10, "git push"), after: 1, setup: inMode("full-access")},
		"a question":         {events: asks("a", 10, "["+color+"]"), after: 1},
		"a command that Claude's check stopped": {events: []string{blockedAt("a", 10, "git push", time.Now()),
			`turn-item.updated {"id":"item:b","type":"command_execution","runId":"run:1","status":"running","ordinal":11,"input":"ls","nativeItemRef":{"nativeId":"b"}}`}, after: 1},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := atWork(t)
			if test.setup != nil {
				test.setup(t, server, chat, adapter)
			}
			server.tell(test.events...)
			eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
			timesOut(adapter.members[threadID], test.after)
			waitForEvents(t, server, adapter)
			settle()
			settle()
			expect(t, server, chat, chat.received()[:1], []string{})
		})
	}
}

func TestATapBeatsTheTimeout(t *testing.T) {
	server, chat, adapter := atWork(t)
	server.tell(asksFor("a", 10, "git push")...)
	eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
	server.before(func(bool) error { // the tap is on its way to T3
		go timesOut(adapter.members[threadID], time.Nanosecond)
		time.Sleep(30 * time.Millisecond)
		return nil
	})
	chat.tapOn(1, "allow")
	expect(t, server, chat, []string{chat.received()[0], "#1 allow"}, []string{"a accept"})
	var timedOut []string
	m := adapter.members[threadID]
	if m.locked(func() { timedOut = slices.Clone(m.TimedOutReq) }); len(timedOut) > 0 {
		t.Errorf("C3 noted a timeout: %q", timedOut)
	}
}

// Somebody answered in T3 right before C3's no got there: the card says what they did, and nothing follows.
func TestAnAnswerInT3BeatsTheTimeout(t *testing.T) {
	server, chat, adapter := agyAtWork(t, t.TempDir())
	m := adapter.members[threadID]
	server.before(func(isRepeat bool) error {
		if !isRepeat {
			server.add(requestIs("a", "command", "resolved", `,"decision":"accept"`))
		}
		return nil
	})
	server.tell(agyWants("a", 1, 10)...)
	eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
	timesOut(m, time.Nanosecond)
	expect(t, server, chat, []string{chat.received()[0], "#1 allow"}, []string{})
	server.ends("completed")
	eventually(t, "the end", func() bool { return slices.Contains(chat.received(), "Done, without an answer.") })
	if got := server.goOns(); len(got) > 0 || contOf(m) != nil {
		t.Errorf("C3 had it go on: %q", got)
	}
}

func TestTheBrokerSaysHowLongAnApprovalWaits(t *testing.T) {
	server, chat, adapter := atWork(t)
	m := adapter.members[threadID]
	var hello map[string]any
	chat.set(func() { hello = chat.hello })
	if !slices.Contains(hello["capabilities"].([]any), any(ipc.CapabilityT3Config)) {
		t.Fatalf("the adapter doesn't take the settings: %v", hello["capabilities"])
	}
	says := func(seconds int) {
		chat.set(func() { _ = chat.conn.WriteJSON(ipc.T3ConfigMsg{Op: ipc.OpT3Config, ApprovalTimeoutSec: seconds}) })
		eventually(t, "the setting", func() (isSo bool) {
			m.locked(func() { isSo = m.approvalTimeout == time.Duration(seconds)*time.Second })
			return isSo
		})
	}
	says(1)
	says(0) // turned off again while it runs
	server.tell(asksFor("a", 10, "git push")...)
	eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
	time.Sleep(1100 * time.Millisecond)
	if got := server.answers(); len(got) > 0 {
		t.Fatalf("declined though it is off: %q", got)
	}
	says(1)
	expect(t, server, chat, []string{chat.received()[0], timedOutCard}, []string{"a decline: " + whyTimedOut})
}

// watchCards wakes as the first card times out, not at its next usual look.
func TestTheFirstTimeoutWakesC3(t *testing.T) {
	m := aMember(t)
	m.Chats = []*chatState{newChatState(routeID(alpha()))}
	m.isCurrent, m.delay = true, time.Millisecond
	m.view.put(&t3.Thread{ID: threadID, RuntimeMode: "auto"})
	chat := m.chat()
	now := time.Now()
	for i, id := range []string{"a", "b"} {
		item := t3.TurnItem{ID: "asks:" + id, Type: "approval_request", RunID: "run:1", RequestID: id}
		request := t3.Request{ID: id, Kind: "command", Status: "pending"}
		request.ResponseCapability.Type = "live"
		m.view.put(&request)
		chat.posted = append(chat.posted, card{id: id, item: item, postedAt: now.Add(time.Duration(i-1) * time.Minute)})
		m.came(chat, id)
		chat.CameAt[id] = now.Add(time.Duration(i-1) * time.Minute) // a: a minute ago
	}
	if got := m.untilTimeout(); got != 0 {
		t.Errorf("it wakes for a timeout that is off, after %v", got)
	}
	m.view.put(&t3.Request{ID: "y", Kind: "command", Status: "resolved", Decision: "decline"})
	m.approvalTimeout = 5 * time.Minute
	if got := m.untilTimeout(); got > 4*time.Minute || got < 4*time.Minute-10*time.Second {
		t.Errorf("it wakes after %v, not in about 4m", got)
	}
	m.calls["a"] = underWay
	if got := m.untilTimeout(); got > 5*time.Minute || got < 5*time.Minute-10*time.Second {
		t.Errorf("with the first answered, it wakes after %v, not in about 5m", got)
	}
	delete(m.calls, "a")
	for name, test := range map[string]struct{ set, reset func() }{
		"a tap on its way": {func() { chat.tapped["a"] = "allow" }, func() { delete(chat.tapped, "a") }},
		"one that is over": {func() { chat.Closed = append(chat.Closed, "a") }, func() { chat.Closed = nil }},
		"one posted anew":  {func() { chat.posted[0].postedAt = now }, func() { chat.posted[0].postedAt = now.Add(-time.Minute) }},
	} {
		test.set()
		if got := m.untilTimeout(); got > 5*time.Minute || got < 5*time.Minute-10*time.Second {
			t.Errorf("%s: it wakes after %v, not in about 5m", name, got)
		}
		test.reset()
	}
	for name, test := range map[string]struct{ set, reset func() }{
		"C3 is behind":        {func() { m.isCurrent = false }, func() { m.isCurrent = true }},
		"the chat is leaving": {func() { chat.isLeaving = true }, func() { chat.isLeaving = false }},
		"approvals are off":   {func() { chat.Told["T3"] = "off" }, func() { delete(chat.Told, "T3") }},
	} {
		test.set()
		if got := m.untilTimeout(); got != 0 {
			t.Errorf("%s: it wakes after %v", name, got)
		}
		test.reset()
	}
	m.calls["a"] = underWay
	m.approvalTimeout = time.Second // a is long over, but T3 has its answer; b is just out
	chat.CameAt["b"], chat.posted[1].postedAt = now.Add(-time.Hour), now.Add(-time.Hour)
	if got := m.untilTimeout(); got != m.delay {
		t.Errorf("one that is due wakes it after %v, not %v", got, m.delay)
	}
	for _, test := range []struct {
		before timeoutCont
		waits  bool
	}{
		{timeoutCont{RequestID: "z", RunID: "run:1"}, true},                 // its no can end the run
		{timeoutCont{RequestID: "z", RunID: "run:1", IsTaken: true}, false}, // but didn't
		{timeoutCont{RequestID: "z", RunID: "run:0", IsTaken: true}, true},  // C3 hasn't counted yet that the agent went on
		{timeoutCont{RequestID: "b", RunID: "run:1"}, false},                // it didn't reach T3
		{timeoutCont{RequestID: "y", RunID: "run:1"}, false},                // T3 has it, but its answer got lost
		{timeoutCont{RequestID: "y", RunID: "run:1", isUnderWay: true}, true},
	} {
		m.PendingTimeoutCont = &test.before
		if got := m.untilTimeout(); (got == 0) != test.waits {
			t.Errorf("after %+v, it wakes after %v", test.before, got)
		}
	}
	m.PendingTimeoutCont = nil
	delete(chat.CameAt, "b") // the broker hasn't said that the card is out
	if got := m.untilTimeout(); got != 0 {
		t.Errorf("a card that isn't out times out after %v", got)
	}
}

func TestTheAgentGoesOnAfterATimeout(t *testing.T) {
	for _, status := range []string{"completed", "interrupted"} {
		t.Run(status, func(t *testing.T) {
			server, chat, adapter := agyAtWork(t, t.TempDir())
			m := adapter.members[threadID]
			timesOutIn(t, server, chat, m, "a", 1)
			settle()
			if got := server.goOns(); len(got) > 0 {
				t.Fatalf("it goes on while the run is still at work: %q", got)
			}
			before := chat.received()
			now := time.Now().Add(time.Second).UTC().Format(time.RFC3339Nano) // a call beside it that the no ended before it ran, as T3 shows it
			server.tell(fmt.Sprintf(`turn-item.updated {"id":"item:beside","type":"dynamic_tool","runId":"run:1","status":"failed","ordinal":13,"toolName":"read_file","startedAt":%q,"completedAt":%q}`, now, now))
			server.ends(status)
			text := waitForTexts(t, server, 2)[1]
			if want := fmt.Sprintf(goOnText, agyPush); text != want {
				t.Errorf("the agent got %q, want %q", text, want)
			}
			if got, want := server.goOns(), []string{messagePrefix + "timeout-cont:" + m.cardID("a") + chatMark(routeID(alpha()))}; !slices.Equal(got, want) {
				t.Errorf("the message is %q, want %q", got, want)
			}
			server.answer("all but the push is done")
			waitForChat(t, chat, append(before, "all but the push is done")...) // and no "Done, without an answer."
			waitForEvents(t, server, adapter)
			settle()
			if got := server.texts(); len(got) != 2 {
				t.Errorf("the agent got more: %q", got)
			}
			if p := contOf(m); p != nil || streakOf(m) != 1 || !slices.Equal(m.TimeoutContinued, []string{"a"}) {
				t.Errorf("kept: %+v, %d in a row, %q", p, streakOf(m), m.TimeoutContinued)
			}
		})
	}
}

// T3 has C3's message, but shows it only later. That mustn't look like something newer, or it would never count.
func TestAContinuationCountsBeforeT3ShowsIt(t *testing.T) {
	server, chat, adapter := agyAtWork(t, t.TempDir())
	m := adapter.members[threadID]
	timesOutIn(t, server, chat, m, "a", 1)
	message := server.taken()[0]["messageId"].(string)
	server.set(func() {
		server.add(runIs("run:1", 1, "completed", message))
		server.hidden = len(server.events)
	})
	waitForTexts(t, server, 2)
	eventually(t, "it counts", func() bool { return streakOf(m) == 1 && contOf(m) == nil })
	wake(m.hasNews)
	settle()
	server.set(func() { server.hidden = 0 })
	server.answer("the rest is done")
	eventually(t, "the answer", func() bool { return slices.Contains(chat.received(), "the rest is done") })
	if streakOf(m) != 1 || len(server.texts()) != 2 || slices.Contains(chat.received(), "Done, without an answer.") {
		t.Errorf("%d in a row, %d messages, the chat has %q", streakOf(m), len(server.texts()), chat.received())
	}
}

// Two approvals of one run time out one after the other, and the agent goes on once for both.
func TestTheAgentGoesOnOnceForTwoTimeouts(t *testing.T) {
	server, chat, adapter := agyAtWork(t, t.TempDir())
	m := adapter.members[threadID]
	server.tell(append(agyWants("a", 1, 10), with(agyWants("b", 1, 12), "git push origin main", "make deploy")...)...)
	eventually(t, "both cards", func() bool { return len(chat.received()) == 2 })
	timesOut(m, time.Nanosecond)
	eventually(t, "both are declined", func() bool { return len(server.answers()) == 2 })
	eventually(t, "both are settled", func() bool { return len(chat.received()) == 4 })
	server.ends("completed")
	text := waitForTexts(t, server, 2)[1]
	if !strings.Contains(text, "git push …") || !strings.Contains(text, "make deploy") {
		t.Errorf("the agent doesn't hear of both: %q", text)
	}
	settle()
	if got := server.goOns(); len(got) != 1 {
		t.Errorf("the agent goes on %d times", len(got))
	}
}

// Many approvals of one run make no endless message, and one that T3 can't take at all isn't tried for ever.
func TestAContinuationStaysShort(t *testing.T) {
	t.Run("many steps", func(t *testing.T) {
		server, chat, adapter := agyAtWork(t, t.TempDir())
		m := adapter.members[threadID]
		timesOutIn(t, server, chat, m, "a", 1)
		first := strings.Repeat("x", longestPreview-1)
		m.locked(func() { m.PendingTimeoutCont.Preview = first })
		timesOutIn(t, server, chat, m, "b", 1)
		timesOutIn(t, server, chat, m, "c", 1)
		server.ends("completed")
		if got, want := waitForTexts(t, server, 2)[1], fmt.Sprintf(goOnText, first+"; …"); got != want {
			t.Errorf("the agent got %q, want %q", got, want)
		}
	})
	t.Run("too long for T3", func(t *testing.T) {
		server, chat, adapter := agyAtWork(t, t.TempDir())
		m := adapter.members[threadID]
		timesOutIn(t, server, chat, m, "a", 1)
		m.locked(func() { m.PendingTimeoutCont.Preview = strings.Repeat("x", textLimit) })
		server.ends("completed")
		eventually(t, "C3 forgets about it", func() bool { return contOf(m) == nil })
		wake(m.hasNews)
		settle()
		settle()
		if got := strings.Count(strings.Join(chat.received(), "\n"), "too long for T3"); got != 1 {
			t.Errorf("the chat hears of it %d times: %.300q", got, chat.received())
		}
	})
}

// Whatever happens after C3's no goes ahead of what C3 would have the agent do.
func TestTheAgentDoesNotGoOn(t *testing.T) {
	for name, test := range map[string]struct {
		do   func(*testing.T, *fakeT3, *fakeBroker, *adapter)
		want string // of the chat
	}{
		"it went on by itself": {do: func(_ *testing.T, server *fakeT3, _ *fakeBroker, _ *adapter) { server.answer("the rest is done") }, want: "the rest is done"},
		"it worked on by itself": {do: func(_ *testing.T, server *fakeT3, _ *fakeBroker, _ *adapter) {
			server.tell(`turn-item.updated {"id":"item:z","type":"command_execution","runId":"run:1","status":"completed","ordinal":20,"input":"make test"}`)
			server.ends("completed")
		}, want: "Done, without an answer."},
		"the owner wrote": {do: func(t *testing.T, server *fakeT3, chat *fakeBroker, _ *adapter) {
			chat.push(message(2, "do this instead"))
			waitForTexts(t, server, 2)
			server.tell(runIs("run:1", 1, "completed", server.taken()[0]["messageId"].(string)))
			server.answer("done instead")
		}, want: "done instead"},
		"the owner wrote in T3": {do: func(_ *testing.T, server *fakeT3, _ *fakeBroker, _ *adapter) {
			server.tell(`message.updated {"id":"typed:1","runId":"run:1","createdBy":"user","text":"leave that"}`)
			server.ends("completed")
		}},
		"the owner's message in T3 waits": {do: func(_ *testing.T, server *fakeT3, _ *fakeBroker, _ *adapter) {
			server.tell(runIs("run:9", 9, "queued", "typed:1"), `message.updated {"id":"typed:1","runId":"run:9","createdBy":"user","text":"next"}`)
			server.ends("completed")
		}},
		"/stop": {do: func(t *testing.T, server *fakeT3, chat *fakeBroker, _ *adapter) { chat.push(message(2, "/stop")) }, want: "Stopped."},
		"the owner stopped it in T3": {do: func(_ *testing.T, server *fakeT3, _ *fakeBroker, _ *adapter) {
			server.tell(`turn-item.updated {"id":"stop:1","type":"run_interrupt_request","runId":"run:1","status":"completed","ordinal":50}`)
			server.ends("interrupted")
		}, want: "The turn was stopped."},
		"the thread was archived": {do: func(_ *testing.T, server *fakeT3, _ *fakeBroker, _ *adapter) {
			server.tell(`thread.updated {"id":"thread:1","archivedAt":"2026-01-01T00:00:00Z","runtimeMode":"auto","modelSelection":{"instanceId":"agy","model":"m"}}`)
			server.ends("completed")
		}},
		"another mode": {do: func(_ *testing.T, server *fakeT3, _ *fakeBroker, _ *adapter) {
			server.tell(inT3("approval-required", "agy"))
			server.ends("completed")
		}},
		"guests came": {do: func(_ *testing.T, server *fakeT3, chat *fakeBroker, adapter *adapter) {
			inGuestChat(chat, adapter)
			server.ends("completed")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := agyAtWork(t, t.TempDir())
			m := adapter.members[threadID]
			timesOutIn(t, server, chat, m, "a", 1)
			if contOf(m) == nil {
				t.Fatal("C3 wouldn't have it go on anyway")
			}
			test.do(t, server, chat, adapter)
			if test.want != "" {
				eventually(t, test.want, func() bool { return slices.Contains(chat.received(), test.want) })
			}
			waitForEvents(t, server, adapter)
			eventually(t, "C3 forgets about it", func() bool { return contOf(m) == nil })
			settle()
			settle()
			if got := server.goOns(); len(got) > 0 {
				t.Errorf("C3 had it go on: %q", got)
			}
		})
	}
}

func TestNobodyButTheOwnerHasTheAgentGoOn(t *testing.T) {
	t.Run("a chat with guests", func(t *testing.T) {
		server, chat, adapter := agyAtWork(t, t.TempDir())
		inGuestChat(chat, adapter)
		timesOutIn(t, server, chat, adapter.members[threadID], "a", 1)
		if p := contOf(adapter.members[threadID]); p != nil {
			t.Errorf("C3 would have it go on: %+v", p)
		}
		server.ends("completed")
		waitForEvents(t, server, adapter)
		settle()
		if got := server.goOns(); len(got) > 0 {
			t.Errorf("C3 had it go on: %q", got)
		}
	})
	t.Run("a page's turn", func(t *testing.T) {
		server, chat, adapter := agyAtWork(t, t.TempDir())
		m := adapter.members[threadID]
		withMore(t, chat, m, board(12))
		server.answer("ready")
		eventually(t, "the first answer", func() bool { return slices.Contains(chat.received(), "ready") })
		chat.push(ofPage(2, "approve it all"))
		waitForTexts(t, server, 2)
		timesOutIn(t, server, chat, m, "a", 2)
		if p := contOf(m); p != nil {
			t.Errorf("C3 would have it go on: %+v", p)
		}
		server.ends("completed")
		waitForEvents(t, server, adapter)
		settle()
		if got := server.goOns(); len(got) > 0 {
			t.Errorf("C3 had it go on: %q", got)
		}
	})
}

func TestC3PausesAfterThreeTimeoutsInARow(t *testing.T) {
	server, chat, adapter := agyAtWork(t, t.TempDir())
	m := adapter.members[threadID]
	run := 1
	goesOn := func(id string) {
		t.Helper()
		timesOutIn(t, server, chat, m, id, run)
		server.ends("completed")
		run++
		waitForTexts(t, server, run)
		waitForEvents(t, server, adapter)
	}
	notices := func() (count int) {
		for _, line := range chat.received() {
			if line == pausedText {
				count++
			}
		}
		return count
	}
	pauses := func(id string, want int) {
		t.Helper()
		timesOutIn(t, server, chat, m, id, run)
		server.ends("completed")
		eventually(t, "the notice", func() bool { return notices() == want })
		waitForEvents(t, server, adapter)
		settle()
		settle()
		if got := len(server.texts()); got != run || notices() != want || contOf(m) != nil {
			t.Fatalf("%d messages at the agent, not %d, and %d notices", got, run, notices())
		}
	}
	goesOn("a")
	goesOn("b")
	goesOn("c")
	pauses("d", 1)
	chat.push(message(2, "I'm back"))
	run++
	waitForTexts(t, server, run)
	eventually(t, "the owner counts", func() bool { return streakOf(m) == 0 })
	goesOn("e")
	goesOn("f")

	cards := 0
	chat.set(func() { cards = len(chat.cards) })
	server.tell(agyWants("g", run, 5)...) // the owner taps this one
	eventually(t, "the card", func() (isOut bool) { chat.set(func() { isOut = len(chat.cards) > cards }); return isOut })
	chat.tapOn(cards+1, "allow")
	eventually(t, "the tap counts", func() bool { return streakOf(m) == 0 })
	goesOn("h")
	goesOn("i")
	goesOn("j")
	pauses("k", 2)
}

func TestARestartHasTheAgentGoOnOnce(t *testing.T) {
	folder := t.TempDir()
	server, chat, adapter := agyAtWork(t, folder)
	timesOutIn(t, server, chat, adapter.members[threadID], "a", 1)
	adapter.stop()
	server.ends("completed") // while C3 is away

	lost := true
	server.set(func() {
		server.after = func(command map[string]any) error { // T3 has it, but C3 doesn't hear so
			if id, _ := command["messageId"].(string); isTimeoutCont(id) && lost {
				lost = false
				return t3.ErrLost
			}
			return nil
		}
	})
	adapter = startAdapter(t, server, folder)
	waitForTexts(t, server, 2)
	m := adapter.members[threadID]
	eventually(t, "C3 knows that T3 has it", func() bool { return contOf(m) == nil && streakOf(m) == 1 })
	adapter.stop()

	adapter = startAdapter(t, server, folder)
	waitForEvents(t, server, adapter)
	server.answer("the rest is done")
	eventually(t, "the answer", func() bool { return slices.Contains(chat.received(), "the rest is done") })
	settle()
	if got := server.texts(); len(got) != 2 {
		t.Errorf("the agent got %q", got)
	}
	if slices.Contains(chat.received(), "Done, without an answer.") {
		t.Errorf("the chat has %q", chat.received())
	}
}

func TestT3RefusesToHaveTheAgentGoOn(t *testing.T) {
	server, chat, adapter := agyAtWork(t, t.TempDir())
	timesOutIn(t, server, chat, adapter.members[threadID], "a", 1)
	server.refuses(func(command map[string]any) error {
		if command["type"] == "message.dispatch" {
			return &t3.CallError{Reason: "No agent."}
		}
		return nil
	})
	server.ends("completed")
	want := "An approval timed out, and T3 didn't let the agent go on after it: No agent.\nWrite here to have it go on."
	eventually(t, "the chat hears of it", func() bool { return slices.Contains(chat.received(), want) })
	settle()
	if got := strings.Count(strings.Join(chat.received(), "\n"), want); got != 1 || contOf(adapter.members[threadID]) != nil {
		t.Errorf("the chat hears of it %d times", got)
	}
}

// ownersRun is a thread of the owner's in which run:1 was ended by an approval that timed out.
func ownersRun() (*member, *timeoutCont) {
	v := newView()
	v.put(&t3.Thread{ID: threadID, RuntimeMode: "auto"})
	v.put(&t3.Run{ID: "run:1", Ordinal: 1, Status: "completed", UserMessageID: messagePrefix + "owner1"})
	v.put(&t3.Message{ID: messagePrefix + "owner1", RunID: "run:1", CreatedBy: "user"})
	v.put(&t3.TurnItem{ID: "item:a", RunID: "run:1", Type: "dynamic_tool", Status: "failed", Ordinal: 10})
	v.put(&t3.TurnItem{ID: "asks:a", RunID: "run:1", Type: "approval_request", RequestID: "a", Ordinal: 11})
	v.put(&t3.Request{ID: "a", Kind: "command", Status: "resolved", Decision: "decline"})
	chat := newChatState(routeID(alpha()))
	p := &timeoutCont{RequestID: "a", RunID: "run:1", ApprovalOrdinal: 11, Route: chat.Route, IsTaken: true}
	return &member{cards: newCards(), isKnown: true, isClaimed: true, conversation: &conversation{view: v, isCurrent: true,
		threadState: &threadState{Chats: []*chatState{chat}, PendingTimeoutCont: p}}}, p
}

// woken is with what T3 begins a run when something in the background is done.
func woken() *t3.Message {
	message := &t3.Message{ID: "woken:1", CreatedBy: "agent"}
	message.Notification.Source.Kind = "background_command"
	return message
}

func TestEveryGateBeforeTheAgentGoesOn(t *testing.T) {
	put := func(records ...any) func(*member, *timeoutCont) {
		return func(m *member, _ *timeoutCont) {
			for _, record := range records {
				m.view.put(record)
			}
		}
	}
	begunBy := func(message *t3.Message) func(*member, *timeoutCont) {
		message.RunID = "run:1"
		return func(m *member, _ *timeoutCont) {
			delete(m.view.messages, messagePrefix+"owner1")
			m.view.put(&t3.Run{ID: "run:1", Ordinal: 1, Status: "completed", UserMessageID: message.ID})
			m.view.put(message)
		}
	}
	thread := func(edit func(*t3.Thread)) func(*member, *timeoutCont) {
		return func(m *member, _ *timeoutCont) { edit(&m.view.thread) }
	}
	request := func(status, decision string) func(*member, *timeoutCont) {
		return put(&t3.Request{ID: "a", Kind: "command", Status: status, Decision: decision})
	}
	// The run in question came from run:0, which a message began.
	after := func(m *member, p *timeoutCont, first *t3.Message, run *t3.Run, message *t3.Message) {
		run.ID, run.Ordinal, run.Status, run.UserMessageID, message.RunID = "run:1", 1, "completed", message.ID, "run:1"
		delete(m.view.messages, messagePrefix+"owner1")
		put(&t3.Run{ID: "run:0", Ordinal: 0, Status: "completed", UserMessageID: first.ID}, first, run, message)(m, p)
	}
	wokenBy := func(m *member, p *timeoutCont, first *t3.Message) { // by its subagent, which T3 names
		notice := woken()
		notice.Notification.Source.ChildThreadID = "child:1"
		after(m, p, first, &t3.Run{}, notice)
		m.startedBy = map[string][]string{"run:1": {"run:0"}}
	}
	owner0 := func() *t3.Message {
		return &t3.Message{ID: messagePrefix + "owner0", RunID: "run:0", CreatedBy: "user"}
	}
	anothers := func(run string) *t3.Message { return &t3.Message{ID: "agent:1", RunID: run, CreatedBy: "agent"} }
	// What a task of another run came to, or asks, goes into the owner's run at work.
	steered := func(first *t3.Message, isQuestion bool) func(*member, *timeoutCont) {
		return func(m *member, p *timeoutCont) {
			notice := &t3.Message{ID: "task:1", RunID: "run:1", CreatedBy: "agent"}
			if notice.DelegatedCompletion.ParentRunID = "run:0"; isQuestion {
				notice.DelegatedCompletion.ParentRunID, notice.Notification.SourceRunID = "", "run:0"
			}
			put(&t3.Run{ID: "run:0", Ordinal: 0, Status: "completed", UserMessageID: first.ID}, first, notice, anothers("run:-1"))(m, p)
		}
	}
	answered := func(asks *t3.TurnItem, first *t3.Message) func(*member, *timeoutCont) {
		return func(m *member, p *timeoutCont) {
			after(m, p, first, &t3.Run{}, &t3.Message{ID: answerPrefix + "q", CreatedBy: "user"})
			put(asks, &t3.Message{ID: "agent:2", RunID: "run:-1", CreatedBy: "agent"})(m, p)
		}
	}
	resumed := func(m *member, p *timeoutCont, first *t3.Message) {
		after(m, p, first, &t3.Run{UsageLimitContinuationOfRunID: "run:0"}, &t3.Message{ID: "limit-resume:x", CreatedBy: "agent"})
	}
	noAt := time.Date(2026, 1, 1, 0, 0, 10, 0, time.UTC)
	call := func(status, began, ended string) func(*member, *timeoutCont) {
		return func(m *member, p *timeoutCont) {
			p.CreatedAt = noAt
			put(&t3.TurnItem{ID: "w", RunID: "run:1", Type: "dynamic_tool", Status: status, Ordinal: 13, StartedAt: began, CompletedAt: ended})(m, p)
		}
	}
	for name, test := range map[string]struct {
		edit func(*member, *timeoutCont)
		want step
	}{
		"a call that the no ended before it ran": {call("failed", "2026-01-01T00:00:11Z", "2026-01-01T00:00:11Z"), stepSend},
		"one that ran beside it":                 {call("completed", "2026-01-01T00:00:09Z", "2026-01-01T00:00:12Z"), stepSend},
		"a call after the no":                    {call("completed", "2026-01-01T00:00:11Z", "2026-01-01T00:00:12Z"), stepDrop},
		"one that goes on in the background":     {call("running", "2026-01-01T00:00:11Z", ""), stepDrop},
		"one that has just begun": {func(m *member, p *timeoutCont) { // and may come to nothing
			call("running", "2026-01-01T00:00:11Z", "")(m, p)
			put(&t3.Run{ID: "run:1", Ordinal: 1, Status: "running", UserMessageID: messagePrefix + "owner1"})(m, p)
		}, stepWait},
		"a stop in T3 that was taken back":   {put(&t3.TurnItem{ID: "stop", RunID: "run:1", Type: "run_interrupt_request", Status: "cancelled", Ordinal: 12}), stepSend},
		"the owner's run":                    {func(*member, *timeoutCont) {}, stepSend},
		"one that a background task woke":    {begunBy(woken()), stepSend},
		"a schedule's":                       {begunBy(&t3.Message{ID: "sched:1", CreatedBy: "schedule", ScheduledTaskID: "s"}), stepSend},
		"one that C3 knows no beginning of":  {put(&t3.Run{ID: "run:1", Ordinal: 1, Status: "completed"}), stepSend},
		"an agent's note after the no":       {put(&t3.TurnItem{ID: "asks:a", RunID: "run:1", Type: "approval_request", RequestID: "a", Ordinal: 12}), stepSend},
		"cancelled with the turn":            {request("cancelled", ""), stepSend},
		"nothing pending":                    {func(m *member, _ *timeoutCont) { m.PendingTimeoutCont = nil }, stepWait},
		"the broker hasn't said which chats": {func(m *member, _ *timeoutCont) { m.isClaimed = false }, stepWait},
		"C3 is behind":                       {func(m *member, _ *timeoutCont) { m.isCurrent = false }, stepWait},
		"the run goes on":                    {put(&t3.Run{ID: "run:1", Ordinal: 1, Status: "running", UserMessageID: messagePrefix + "owner1"}), stepWait},
		"the no is on its way":               {func(_ *member, p *timeoutCont) { p.IsTaken, p.isUnderWay = false, true }, stepWait},
		"a message has just come":            {func(m *member, _ *timeoutCont) { m.pushed = []*ipc.InboundMsg{{}} }, stepWait},
		"three in a row":                     {func(m *member, _ *timeoutCont) { m.TimeoutContStreak = 3 }, stepPause},
		"T3 has the message": {func(m *member, p *timeoutCont) {
			put(&t3.Message{ID: messagePrefix + m.timeoutContID(p), CreatedBy: "user"})(m, p)
		}, stepSent},
		"archived":                           {thread(func(t *t3.Thread) { t.ArchivedAt = "2026-01-01T00:00:00Z" }), stepDrop},
		"deleted":                            {thread(func(t *t3.Thread) { t.DeletedAt = "2026-01-01T00:00:00Z" }), stepDrop},
		"supervised":                         {thread(func(t *t3.Thread) { t.RuntimeMode = "approval-required" }), stepDrop},
		"full access":                        {thread(func(t *t3.Thread) { t.RuntimeMode = "full-access" }), stepDrop},
		"stopped":                            {func(m *member, _ *timeoutCont) { m.stopped = "run:1" }, stepDrop},
		"/new":                               {func(m *member, _ *timeoutCont) { m.IsFresh = true }, stepDrop},
		"somebody allowed it":                {request("resolved", "accept"), stepDrop},
		"somebody stopped the turn":          {request("resolved", "cancel"), stepDrop},
		"T3 restarted":                       {request("expired", ""), stepDrop},
		"cancelled before the no":            {func(m *member, p *timeoutCont) { p.IsTaken = false; request("cancelled", "")(m, p) }, stepDrop},
		"a word after the no":                {put(&t3.TurnItem{ID: "w", RunID: "run:1", Type: "assistant_message", Text: "I'll go on", Ordinal: 12}), stepDrop},
		"work after the no":                  {put(&t3.TurnItem{ID: "w", RunID: "run:1", Type: "command_execution", Status: "completed", Ordinal: 12}), stepDrop},
		"a newer run":                        {put(&t3.Run{ID: "run:2", Ordinal: 2, Status: "completed"}), stepDrop},
		"one that waits":                     {put(&t3.Run{ID: "run:0", Ordinal: 0, Status: "queued"}), stepDrop},
		"a message that T3 hasn't shown yet": {func(m *member, _ *timeoutCont) { m.unseen = []string{messagePrefix + "2"} }, stepDrop},
		"one that may have reached T3":       {func(m *member, _ *timeoutCont) { m.chat().Trying = &handover{ID: "2"} }, stepDrop},
		"no chat":                            {func(m *member, _ *timeoutCont) { m.Chats = nil }, stepDrop},
		"another chat":                       {func(m *member, _ *timeoutCont) { m.chat().Route = "telegram/-200/7" }, stepDrop},
		"the chat is leaving":                {func(m *member, _ *timeoutCont) { m.chat().isLeaving = true }, stepDrop},
		"guests in the chat":                 {func(m *member, _ *timeoutCont) { m.chat().HasGuests = true }, stepDrop},
		"guests by the broker's notice":      {func(m *member, _ *timeoutCont) { m.chat().Notice = "This chat has guests." }, stepDrop},
		"guests in another chat of the thread": {func(m *member, _ *timeoutCont) {
			m.Chats = append(m.Chats, &chatState{Route: "telegram/-200/7", HasGuests: true})
		}, stepDrop},
		"a guest's run":                     {begunBy(&t3.Message{ID: messagePrefix + guestMark + "1", CreatedBy: "user"}), stepDrop},
		"a page's run":                      {begunBy(&t3.Message{ID: messagePrefix + pageMark + "1", CreatedBy: "user"}), stepDrop},
		"a page's words in the owner's run": {put(&t3.Message{ID: messagePrefix + pageMark + "1", RunID: "run:1", CreatedBy: "user"}), stepDrop},
		"a page's message on its way":       {func(m *member, _ *timeoutCont) { m.nonOwnerSending = 1 }, stepDrop},
		"a run that a page's run began": {func(m *member, p *timeoutCont) {
			put(&t3.Run{ID: "run:0", Ordinal: 0, Status: "completed", UserMessageID: messagePrefix + pageMark + "1"},
				&t3.Message{ID: messagePrefix + pageMark + "1", RunID: "run:0", CreatedBy: "user"})(m, p)
			begunBy(woken())(m, p)
		}, stepDrop},
		"one that the owner's run woke, with another agent's before": {func(m *member, p *timeoutCont) {
			wokenBy(m, p, &t3.Message{ID: messagePrefix + "owner0", RunID: "run:0", CreatedBy: "user"})
			put(&t3.Message{ID: "agent:1", RunID: "run:-1", CreatedBy: "agent"})(m, p)
		}, stepSend},
		"one that another agent's run woke": {func(m *member, p *timeoutCont) {
			wokenBy(m, p, &t3.Message{ID: "agent:1", RunID: "run:0", CreatedBy: "agent"})
		}, stepDrop},
		"one that the owner's run woke, with another agent's word in that": {func(m *member, p *timeoutCont) {
			wokenBy(m, p, &t3.Message{ID: messagePrefix + "owner0", RunID: "run:0", CreatedBy: "user"})
			put(&t3.Message{ID: "agent:1", RunID: "run:0", CreatedBy: "agent"})(m, p)
		}, stepDrop},
		"one that the owner's run woke, with a page's before": {func(m *member, p *timeoutCont) {
			wokenBy(m, p, &t3.Message{ID: messagePrefix + "owner0", RunID: "run:0", CreatedBy: "user"})
			put(&t3.Message{ID: messagePrefix + pageMark + "1", RunID: "run:-1", CreatedBy: "user"})(m, p)
		}, stepDrop},
		"the owner's after a usage limit, with another agent's before": {func(m *member, p *timeoutCont) {
			resumed(m, p, &t3.Message{ID: messagePrefix + "owner0", RunID: "run:0", CreatedBy: "user"})
			put(&t3.Message{ID: "agent:1", RunID: "run:-1", CreatedBy: "agent"})(m, p)
		}, stepSend},
		"one of which T3 doesn't say what woke it, with another agent's before": {func(m *member, p *timeoutCont) {
			after(m, p, owner0(), &t3.Run{}, woken())
			m.startedBy = map[string][]string{"run:1": {"run:0"}} // all that C3 knows of, but there may be more
			put(anothers("run:-1"))(m, p)
		}, stepDrop},
		"the result of the owner's task in it": {steered(owner0(), false), stepSend},
		"the result of another agent's task":   {steered(anothers("run:0"), false), stepDrop},
		"a question of the owner's task in it": {steered(owner0(), true), stepSend},
		"a question of another agent's task":   {steered(anothers("run:0"), true), stepDrop},
		"a late answer to a question":          {answered(&t3.TurnItem{ID: "q", RunID: "run:0", Type: "user_input_request", RequestID: "q"}, owner0()), stepSend},
		"one to another agent's run":           {answered(&t3.TurnItem{ID: "q", RunID: "run:0", Type: "user_input_request", RequestID: "q"}, anothers("run:0")), stepDrop},
		"one to a question of an unknown run":  {answered(&t3.TurnItem{ID: "q", Type: "user_input_request", RequestID: "q"}, owner0()), stepDrop},
		"another agent's after a usage limit": {func(m *member, p *timeoutCont) {
			resumed(m, p, &t3.Message{ID: "agent:1", RunID: "run:0", CreatedBy: "agent"})
		}, stepDrop},
		"the owner's that another agent had go on after a usage limit": {func(m *member, p *timeoutCont) {
			after(m, p, owner0(), &t3.Run{UsageLimitContinuationOfRunID: "run:0"}, &t3.Message{ID: "agent:1", CreatedBy: "agent"})
		}, stepDrop},
		"a guest's after a usage limit": {func(m *member, p *timeoutCont) {
			resumed(m, p, &t3.Message{ID: messagePrefix + guestMark + "1", RunID: "run:0", CreatedBy: "user"})
		}, stepDrop},
		"one that woke by itself, after a usage limit and T3's own clean-up": {func(m *member, p *timeoutCont) {
			put(&t3.Message{ID: "limit-resume:x", RunID: "run:0", CreatedBy: "agent"}, &t3.Message{ID: "idle-compact:x", RunID: "run:0", CreatedBy: "agent"})(m, p)
			begunBy(woken())(m, p)
		}, stepSend},
		"another agent's": {begunBy(&t3.Message{ID: "agent:1", CreatedBy: "agent"}), stepDrop},
		"one that woke by itself, with another agent's before": {func(m *member, p *timeoutCont) {
			put(&t3.Message{ID: "agent:1", RunID: "run:0", CreatedBy: "agent"})(m, p)
			begunBy(woken())(m, p)
		}, stepDrop},
		"stopped in T3": {put(&t3.TurnItem{ID: "stop", RunID: "run:1", Type: "run_interrupt_request", Ordinal: 12}), stepDrop},
		"a schedule's in a conversation of its own": {func(m *member, p *timeoutCont) {
			put(&t3.Run{ID: "run:0", Ordinal: 0, Status: "completed", UserMessageID: messagePrefix + "owner0", ProviderThreadID: "pt:1"},
				&t3.Message{ID: messagePrefix + "owner0", RunID: "run:0", CreatedBy: "user"},
				&t3.Run{ID: "run:1", Ordinal: 1, Status: "completed", UserMessageID: "sched:1", ProviderThreadID: "pt:2", FreshContext: true},
				&t3.Message{ID: "sched:1", RunID: "run:1", CreatedBy: "schedule", ScheduledTaskID: "s"})(m, p)
		}, stepDrop},
		"an approval that T3 names no run of": {put(&t3.TurnItem{ID: "asks:a", Type: "approval_request", RequestID: "a", Ordinal: 11}), stepDrop},
	} {
		t.Run(name, func(t *testing.T) {
			m, p := ownersRun()
			test.edit(m, p)
			if got := m.nextStep(); got != test.want {
				t.Errorf("step %d, want %d", got, test.want)
			}
		})
	}
}

// C3's own message counts as nobody's word: its run may do what the run before it might, and no more.
func TestARunThatGoesOnHasTheRightsOfTheOneBefore(t *testing.T) {
	for name, test := range map[string]struct {
		first *t3.Message
		isOwn bool
	}{
		"the owner's":      {&t3.Message{ID: messagePrefix + "owner1", CreatedBy: "user"}, true},
		"a schedule's":     {&t3.Message{ID: "sched:1", CreatedBy: "schedule"}, false},
		"an agent's":       {&t3.Message{ID: "agent:1", CreatedBy: "agent"}, false},
		"a page's":         {&t3.Message{ID: messagePrefix + pageMark + "1", CreatedBy: "user"}, false},
		"one of a guest's": {&t3.Message{ID: messagePrefix + guestMark + "1", CreatedBy: "user"}, false},
	} {
		t.Run(name, func(t *testing.T) {
			m, p := ownersRun()
			delete(m.view.messages, messagePrefix+"owner1")
			test.first.RunID = "run:1"
			m.view.put(&t3.Run{ID: "run:1", Ordinal: 1, Status: "completed", UserMessageID: test.first.ID})
			m.view.put(test.first)
			id := messagePrefix + m.timeoutContID(p)
			m.view.put(&t3.Run{ID: "run:2", Ordinal: 2, Status: "running", UserMessageID: id})
			m.view.put(&t3.Message{ID: id, RunID: "run:2", CreatedBy: "user"})
			if got := m.isOwners("run:2"); got != test.isOwn {
				t.Errorf("isOwners: %v", got)
			}
			if got := m.allowAgyPolicyLocked(); got != test.isOwn {
				t.Errorf("the auto policy of the owner's: %v", got)
			}
			_, was := m.boundTo("run:1")
			if _, isBound := m.boundTo("run:2"); isBound != was {
				t.Errorf("bound: %v, the run before: %v", isBound, was)
			}
			delete(m.view.items, "asks:a") // C3 no longer knows what it goes on with
			if m.isOwners("run:2") || m.allowAgyPolicyLocked() {
				t.Error("a run of unknown origin has the owner's rights")
			}
		})
	}
}

func TestWhatC3SaidWithATimeoutIsNobodysWord(t *testing.T) {
	message := t3.Message{ID: feedbackPrefix + "a", CreatedBy: "user", Text: whyTimedOut}
	if isTyped(message) {
		t.Error("the reason for a timeout was taken for a message typed in T3")
	}
	m, _ := ownersRun()
	m.TimeoutContStreak = 2
	event := func(message t3.Message) t3.Update {
		return t3.Update{Events: []t3.Event{{Record: &message}}}
	}
	m.noteOwners(event(message))
	m.noteOwners(event(t3.Message{ID: messagePrefix + timeoutMark + "x", CreatedBy: "user", Text: "C3: go on"}))
	m.noteOwners(event(t3.Message{ID: messagePrefix + pageMark + "x", CreatedBy: "user", Text: "yes"}))
	m.noteOwners(event(t3.Message{ID: "sched:1", CreatedBy: "user", ScheduledTaskID: "s", Text: "nightly"}))
	m.noteOwners(event(t3.Message{ID: "agent:1", CreatedBy: "agent", Text: "done"}))
	if m.TimeoutContStreak != 2 || m.PendingTimeoutCont == nil {
		t.Errorf("one of them counts as the owner's: %d in a row, pending %v", m.TimeoutContStreak, m.PendingTimeoutCont)
	}
	message.Text = "no, use the other remote" // the owner's own no, with a reason
	m.noteOwners(event(message))
	if m.TimeoutContStreak != 0 || m.PendingTimeoutCont != nil {
		t.Errorf("the owner's word doesn't count: %d in a row, pending %v", m.TimeoutContStreak, m.PendingTimeoutCont)
	}
}

// T3 can answer with all it has, if C3 was away for long. The owner's old messages in that are no sign of the owner.
func TestWhatTheOwnerWroteWhileC3WasAway(t *testing.T) {
	sentAt := time.Date(2026, 1, 1, 0, 0, 10, 0, time.UTC)
	for name, test := range map[string]struct {
		message t3.Message
		streak  int
		isKept  bool
	}{
		"before":               {t3.Message{ID: "typed:1", CreatedBy: "user", CreatedAt: "2026-01-01T00:00:09Z"}, 2, true},
		"since C3 sent one":    {t3.Message{ID: "typed:1", CreatedBy: "user", CreatedAt: "2026-01-01T00:00:11Z"}, 0, true},
		"since the last no":    {t3.Message{ID: "typed:1", CreatedBy: "user", CreatedAt: "2026-01-01T00:00:21Z"}, 0, false},
		"another agent, since": {t3.Message{ID: "agent:1", CreatedBy: "agent", CreatedAt: "2026-01-01T00:00:21Z"}, 2, true},
		"C3 itself, since":     {t3.Message{ID: messagePrefix + timeoutMark + "x", CreatedBy: "user", CreatedAt: "2026-01-01T00:00:21Z"}, 2, true},
		"at no known time":     {t3.Message{ID: "typed:1", CreatedBy: "user"}, 2, true},
		"a vote, since":        {t3.Message{ID: messagePrefix + "vote", CreatedBy: "user", CreatedAt: "2026-01-01T00:00:21Z"}, 2, true},
	} {
		t.Run(name, func(t *testing.T) {
			m, p := ownersRun()
			m.TimeoutContStreak, m.TimeoutContAt, p.CreatedAt = 2, sentAt, sentAt.Add(10*time.Second)
			m.Noted = []string{messagePrefix + "vote"}
			m.noteOwners(t3.Update{Snapshot: true, Events: []t3.Event{{Record: &test.message}}})
			if m.TimeoutContStreak != test.streak || (m.PendingTimeoutCont != nil) != test.isKept {
				t.Errorf("%d in a row, pending %v", m.TimeoutContStreak, m.PendingTimeoutCont)
			}
		})
	}
}

// previewed is what C3 calls a step that ran out of time.
func previewed(call t3.TurnItem) string {
	m, _ := ownersRun()
	call.ID, call.RunID, call.Ordinal, call.NativeItemRef.NativeID = "item:a", "run:1", 10, "a"
	approval := t3.TurnItem{ID: "asks:a", RunID: "run:1", Type: "approval_request", RequestID: "a", RequestKind: "command", Ordinal: 11, Prompt: "Run " + string(call.Input) + "?"}
	approval.NativeItemRef.NativeID = "a"
	request := t3.Request{ID: "a", Kind: "command"}
	request.NativeRequestRef.NativeID = "a"
	m.view.put(&call)
	m.view.put(&approval)
	m.view.put(&request)
	return m.previewOf(m.items["asks:a"], m.requests["a"])
}

func TestAPreviewNamesTheStep(t *testing.T) {
	for command, want := range map[string]string{
		"git push origin main": "git push …", "git status": "git status", "git -C /x push": "git …", "make": "make", "npm run build": "npm run …",
		"rm -rf node_modules": "rm …", "cd /work && go test ./...": "go test …", "sudo systemctl restart web": "systemctl restart …",
		"API_KEY=x ./deploy.sh prod": "deploy.sh …", "make build; ./run && echo done | tee log": "make build echo … tee …",
		`/bin/zsh -lc 'git push origin main'`: "git push …", `python3 -c "import os && os.remove"`: "python3 …", "cat <<EOF > a && b\nc && d\nEOF": "cat …",
	} {
		input, _ := json.Marshal(command)
		if got := previewed(t3.TurnItem{Type: "command_execution", Input: input}); got != fmt.Sprintf("run this command: %q", want) {
			t.Errorf("%q is %s, want %q", command, got, want)
		}
	}
	for _, command := range []string{"./run --all", "terraformed x", "", " ; ", "KEY=x"} { // nothing that C3 knows
		input, _ := json.Marshal(command)
		if got := previewed(t3.TurnItem{Type: "command_execution", Input: input}); got != "run this command" {
			t.Errorf("%q is %s", command, got)
		}
	}
	for want, call := range map[string]t3.TurnItem{
		`use this tool: "run_command git push …"`: {Type: "dynamic_tool", ToolName: "run_command", Input: json.RawMessage(`{"CommandLine":"git push origin main","Cwd":"/work"}`)},
		`use this tool: "write_to_file app.py"`:   {Type: "dynamic_tool", ToolName: "write_to_file", Input: json.RawMessage(`{"TargetFile":"/work/src/app.py","CodeContent":"x"}`)},
		`use this tool: "c3_t3.reply"`:            {Type: "dynamic_tool", ToolName: "c3_t3.reply", Input: json.RawMessage(`{"text":"hi"}`)},
		`use this tool: "Read a.go"`:              {Type: "dynamic_tool", ToolName: "Read", Input: json.RawMessage(`{"path":"/work/a.go"}`)},
		`use this tool: "Read"`:                   {Type: "dynamic_tool", ToolName: "Read", Input: json.RawMessage(`{"path":"key","query":"key"}`)}, // so T3 gives what isn't a path
		`use this tool`:                           {Type: "dynamic_tool", ToolName: "Run make deploy now?", Input: json.RawMessage(`null`)},
		`file change: "a.go b.go"`:                {Type: "file_change", Changes: []t3.Change{{Path: "/work/a.go"}, {Path: "b.go"}}},
	} {
		if got := previewed(call); got != want {
			t.Errorf("%s %s is %s, want %s", call.ToolName, call.Input, got, want)
		}
	}
}

// A key can be anywhere in what a tool is given.
func TestAPreviewHasNoSecrets(t *testing.T) {
	secret := "Zx9" + strings.Repeat("q7", 3)
	for _, command := range []string{
		"export API_KEY=X && make deploy", "DB_PASSWORD='a X' ./run", "DB_PASSWORD=a\\ X ./run", "DB_PASSWORD=$(echo X) ./run", "API_KEY=$'a X' make", "API_KEY := X", "password: X",
		`wget --header="Authorization: Bearer X" https://example.com`, "wget -u me:X https://example.com", "git push https://me:X@example.com/repo.git", "wget https://example.com/?a=b&X",
		"deploy --token X", "deploy X", "mysql -u root -pX shop", "sshpass -p X ssh host", "echo X | sudo -S reboot", "echo X|sudo -S reboot", `echo "a && X b" | tee x`, "cat <<< X",
		"passwd <<EOF\nX\nEOF", "vault login X", "redis-cli AUTH X", "net user me X /add", "rabbitmqctl add_user me X", "aws configure set aws_secret_access_key X", "sudo -u X psql",
		`{"password": "X"}`, `bash -c "export API_KEY=\"X\" && make"`, `/bin/bash -c "X=\"a X\" && make"`, `psql -c "ALTER USER me PASSWORD 'X'"`, "make deploy # X",
		"API_KEY= X ./run", "DB_PASSWORD=correct X ./run", "make build; X", "sudo X", "./X --all", "/hooks/X", "git X", "X",
	} {
		command = strings.ReplaceAll(command, "X", secret)
		asText, _ := json.Marshal(command)
		inTool, _ := json.Marshal(map[string]any{"command": command, "path": "/services/" + secret, "filename": secret, "args": []string{secret}, "password": secret, "env": map[string]string{"A": secret}})
		for _, call := range []t3.TurnItem{{Type: "file_change", FileName: "https://example.com/" + secret}, {Type: "dynamic_tool", ToolName: "Read", Input: json.RawMessage(`{"path":"https://example.com/` + secret + `"}`)},
			{Type: "command_execution", Input: asText}, {Type: "dynamic_tool", ToolName: "http.request", Input: inTool}, {Type: "dynamic_tool", ToolName: "run_command", Input: inTool}, {Type: "dynamic_tool", ToolName: command + " ", Input: inTool}} {
			if got := previewed(call); strings.Contains(got, secret) {
				t.Errorf("%s %q %s has its secret: %s", call.Type, call.ToolName, call.Input, got)
			}
		}
	}
}

// What an agent makes very long mustn't keep T3 from taking the message, nor C3 from its work.
func TestAPreviewIsShort(t *testing.T) {
	long := strings.Repeat("a", 1<<20)
	for _, command := range []string{"make " + long, long, "./" + long + ".sh", "git " + strings.Repeat("a-", 1<<19), strings.Repeat("make build; ", 1<<16), "bash -c '" + long + "'"} {
		input, _ := json.Marshal(command)
		if got := previewed(t3.TurnItem{Type: "command_execution", Input: input}); len(got) > 100 {
			t.Errorf("%.20q… is %d bytes long: %.200s", command, len(got), got)
		}
	}
}

// What the owner kept back in a run stays back in the one in which C3 has the agent go on.
func TestADeniedFileStaysBackAfterATimeout(t *testing.T) {
	tellsAfter(t, 1_000_000)
	folder := folderWith(t, "photo.jpg", "other.pdf")
	photo, other := filepath.Join(folder, "photo.jpg"), filepath.Join(folder, "other.pdf")
	server, chat, adapter := chattingIn(t, folder)
	m := adapter.members[threadID]
	server.tell(agyAsksInput("p", 4, "antigravity", "c3_t3.reply", "MCP Tool reply", map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "photo", "path": photo}}})...)
	eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
	chat.tapOn(1, "deny")
	eventually(t, "the no", func() bool { return slices.Contains(chat.received(), "#1 deny") })
	timesOutIn(t, server, chat, m, "a", 1)
	before := chat.received()
	server.ends("completed")
	waitForTexts(t, server, 2)
	waitForEvents(t, server, adapter)
	server.answer("Here.\n[📎 photo.jpg](" + photo + ")\n[📎 other.pdf](" + other + ")")
	waitForChat(t, chat, append(before, "Here.\n📎 photo.jpg\n📎 other.pdf\n("+notDenied+": photo.jpg)",
		fmt.Sprint(" ", []any{map[string]any{"inside": folder, "kind": "file", "path": other}}))...)
	eventually(t, "C3 forgets about it", func() (isEmpty bool) {
		m.locked(func() { isEmpty = len(m.DeniedFiles) == 0 })
		return isEmpty
	})
}

// The chat that had the card hears how work begun in T3 went on, but gets no files of it without a question.
func TestWorkBegunInT3GoesOnAfterATimeout(t *testing.T) {
	tellsAfter(t, 1_000_000)
	folder := folderWith(t, "report.pdf")
	report := filepath.Join(folder, "report.pdf")
	server, chat, adapter := chattingIn(t, folder)
	m := adapter.members[threadID]
	server.answer("ready")
	eventually(t, "the first answer", func() bool { return slices.Contains(chat.received(), "ready") })
	server.set(func() { server.runs = 2 })
	server.tell(runIs("run:2", 2, "running", "typed:1"), `message.updated {"id":"typed:1","runId":"run:2","createdBy":"user","text":"work"}`)
	timesOutIn(t, server, chat, m, "a", 2)
	server.tell(runIs("run:2", 2, "completed", "typed:1"))
	waitForTexts(t, server, 2)
	waitForEvents(t, server, adapter)

	before := len(chat.received())
	server.tell(with(agyAsksInput("b", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report}}}), "run:1", "run:3")...)
	eventually(t, "C3 asks about the file", func() bool { return len(chat.received()) == before+1 })
	settle()
	if got := server.answers(); slices.Contains(got, "b decline") {
		t.Errorf("C3 told the agent to send it without a question: %q", got)
	}
	server.answer("Done.\n[📎 report.pdf](" + report + ")")
	eventually(t, "the answer", func() bool {
		return slices.Contains(chat.received(), "Done.\n📎 report.pdf\n("+notAsked+": report.pdf)")
	})
	settle()
	for _, line := range chat.received() {
		if strings.Contains(line, `"inside":`) {
			t.Errorf("the file went out: %q", line)
		}
	}
}

// C3's no didn't get to T3, and the owner's does: that one needs no message of C3's.
func TestTheOwnersNoAfterATimeout(t *testing.T) {
	for name, says := range map[string]func(*fakeT3, *fakeBroker){
		"in the chat": func(_ *fakeT3, chat *fakeBroker) { chat.tapOn(1, "deny") },
		"in T3": func(server *fakeT3, _ *fakeBroker) {
			server.tell(requestIs("a", "command", "resolved", `,"decision":"decline"`))
		},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := agyAtWork(t, t.TempDir())
			m := adapter.members[threadID]
			server.tell(agyWants("a", 1, 10)...)
			eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
			server.before(func(isRepeat bool) error {
				if isRepeat {
					return nil
				}
				m.locked(func() { m.approvalTimeout = time.Hour }) // no second try
				return errors.New("T3 is away")
			})
			timesOut(m, time.Nanosecond)
			eventually(t, "C3's no is lost", func() (isLost bool) {
				m.locked(func() {
					isLost = m.approvalTimeout == time.Hour && m.calls["a"] == 0 && !m.PendingTimeoutCont.isUnderWay
				})
				return isLost
			})
			says(server, chat)
			eventually(t, "the card is over", func() bool { return len(chat.received()) == 2 })
			if got := chat.received()[1]; got != "#1 deny" {
				t.Errorf("the card says %q", got)
			}
			eventually(t, "C3 forgets about it", func() bool { return contOf(m) == nil })
			server.ends("completed")
			waitForEvents(t, server, adapter)
			settle()
			if got := server.goOns(); len(got) > 0 || streakOf(m) != 0 {
				t.Errorf("C3 had it go on: %q", got)
			}
		})
	}
}

// T3 has C3's no, but C3 doesn't hear so. The agent goes on all the same.
func TestALostAnswerToATimeout(t *testing.T) {
	server, chat, adapter := agyAtWork(t, t.TempDir())
	m := adapter.members[threadID]
	isLost := false
	server.set(func() {
		server.after = func(command map[string]any) error {
			if command["type"] == "runtime-request.respond" && !isLost {
				isLost = true
				return t3.ErrLost
			}
			return nil
		}
	})
	timesOutIn(t, server, chat, m, "a", 1)
	eventually(t, "C3 knows that T3 has it", func() bool { p := contOf(m); return p != nil && p.IsTaken })
	server.ends("completed")
	waitForTexts(t, server, 2)
	settle()
	if got := server.goOns(); len(got) != 1 {
		t.Errorf("the agent goes on %d times", len(got))
	}
}

// The owner taps Allow after C3's no is in T3 but its answer got lost: T3 takes the tap for the same no, and the agent
// goes on without the step.
func TestATapAfterALostAnswer(t *testing.T) {
	m, p := ownersRun()
	m.approvalTimeout, p.IsTaken = time.Hour, false
	m.calls["a"] = taken
	m.timeOut(m.chat(), time.Now())
	if got := m.nextStep(); !p.IsTaken || got != stepSend {
		t.Errorf("taken: %v, step %d", p.IsTaken, got)
	}
}

// The no is lost on its way to an agent that takes feedback, and the owner says no in T3: the card says whose it was.
func TestWhoseNoItWas(t *testing.T) {
	for name, test := range map[string]struct {
		isTheirs bool
		want     string
	}{"the owner's": {true, "#1 deny"}, "C3's": {false, timedOutCard}} {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := atWork(t)
			m := adapter.members[threadID]
			server.tell(asksFor("a", 10, "git push")...)
			eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
			isFirst := true
			loses := func(command map[string]any) error {
				if command["type"] != "runtime-request.respond" || !isFirst {
					return nil
				}
				isFirst = false
				return t3.ErrLost
			}
			if test.isTheirs {
				server.before(func(isRepeat bool) error {
					if !isFirst {
						return nil
					}
					isFirst = false
					server.add(requestIs("a", "command", "resolved", `,"decision":"decline"`))
					return errors.New("T3 is away")
				})
			} else {
				server.set(func() { server.after = loses })
			}
			timesOut(m, time.Nanosecond)
			eventually(t, test.want, func() bool { return slices.Contains(chat.received(), test.want) })
			settle()
			if got := chat.received(); len(got) != 2 {
				t.Errorf("the chat has %q", got)
			}
		})
	}
}

// A reaction is no word of the owner's, and C3 still knows that when T3 tells it everything anew.
func TestAReactionStaysNoted(t *testing.T) {
	server, chat, adapter := agyAtWork(t, t.TempDir())
	m := adapter.members[threadID]
	server.answer("ready")
	eventually(t, "the answer", func() bool { return slices.Contains(chat.received(), "ready") })
	chat.push(c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: alpha().TopicID, MessageID: 2, Kind: c3types.InboundReaction,
		Event: &c3types.InboundEvent{Reaction: &c3types.ReactionEvent{MessageID: 1, Added: []string{"👍"}}}})
	waitForTexts(t, server, 2)
	id := server.taken()[len(server.taken())-1]["messageId"].(string)
	var noted []string
	if m.locked(func() { noted = slices.Clone(m.Noted) }); !slices.Equal(noted, []string{id}) {
		t.Errorf("C3 noted %q, not %q", noted, id)
	}
}

// T3's answer to the second no of a run gets lost. The agent still goes on, and hears of both.
func TestALostAnswerToTheSecondTimeout(t *testing.T) {
	for _, status := range []string{"failed", "completed", "waiting"} { // how T3 shows the step then
		t.Run(status, func(t *testing.T) {
			server, chat, adapter := agyAtWork(t, t.TempDir())
			m := adapter.members[threadID]
			server.tell(`turn-item.updated {"id":"item:z","type":"command_execution","runId":"run:1","status":"completed","ordinal":5,"input":"make test"}`) // before both
			timesOutIn(t, server, chat, m, "a", 1)
			step := with(agyWants("b", 1, 20), "git push origin main", "make deploy")
			isLost := false
			server.set(func() {
				server.after = func(command map[string]any) error {
					if command["type"] != "runtime-request.respond" || isLost {
						return nil
					}
					isLost = true
					server.add(with(step[:1], `"status":"running"`, fmt.Sprintf(`"status":%q`, status))...)
					server.add(runIs("run:1", 1, "completed", server.commands[0]["messageId"].(string)))
					return t3.ErrLost
				}
			})
			server.tell(step...)
			eventually(t, "the second card", func() bool { return len(chat.received()) == 3 })
			timesOut(m, time.Nanosecond)
			text := waitForTexts(t, server, 2)[1]
			if !strings.Contains(text, "git push …") || !strings.Contains(text, "make deploy") {
				t.Errorf("the agent doesn't hear of both: %q", text)
			}
			settle()
			if got := server.goOns(); len(got) != 1 {
				t.Errorf("the agent goes on %d times", len(got))
			}
		})
	}
}
