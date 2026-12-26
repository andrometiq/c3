package main

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/t3"
)

// hitsLimit ends a turn at a usage limit, as T3 0.1.17 tells it.
func hitsLimit(run string, ordinal int, message string, ends time.Time) []string {
	return []string{fmt.Sprintf(`turn-item.updated {"id":"limit:%[1]s","type":"error","runId":%[1]q,"status":"failed","ordinal":20,"failure":{"class":"usage_limit","message":"Usage limit reached.","resetAt":%q}}`, run, resetOf(ends)),
		runIs(run, ordinal, "failed", message)}
}

func resetOf(ends time.Time) string { return ends.UTC().Format("2006-01-02T15:04:05.000Z") }

func goesOn(run string, ends time.Time) string {
	return fmt.Sprintf(`thread.updated {"id":"thread:1","runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"},"limitRecovery":{"runId":%q,"resetAt":%q,"autoResume":true}}`, run, resetOf(ends))
}

// expectAll waits for lines that can come in any order, in the chat or, where guests read it, with the owner.
func expectAll(t *testing.T, chat *fakeBroker, lines ...string) {
	t.Helper()
	slices.Sort(lines)
	got := func() (got []string) {
		chat.set(func() { got = slices.Concat(chat.sent, chat.owners) })
		slices.Sort(got)
		return got
	}
	eventually(t, fmt.Sprintf("%q in the chat, not %q", lines, got()), func() bool { return len(got()) >= len(lines) })
	settle()
	settle()
	if got := got(); !slices.Equal(got, lines) {
		t.Fatalf("the chat has %q, want %q", got, lines)
	}
}

func TestGoingOnAfterAUsageLimit(t *testing.T) {
	ends := time.Now().Add(time.Hour).Truncate(time.Minute)
	at := ends.Local().Format("Mon 2 Jan at 15:04.")
	failed := "The turn failed: Usage limit reached.\nThe limit ends on " + at
	card := failed + " [Go on when it ends]"
	const settled = "The thread is settled. Un-settle it to resume at the reset."
	for name, test := range map[string]struct {
		ends     time.Time
		isGuests bool
		isPicky  bool
		refusal  string
		before   func(message string) []string // what T3 tells before the tap
		want     []string
		isSet    bool
	}{
		"it is set":            {want: []string{card, "T3 goes on with this turn by itself when the limit ends, on " + at, "#1 accepted"}, isSet: true},
		"T3 refuses":           {refusal: settled, want: []string{card, "T3 won't go on by itself: " + settled, "#1 closed T3 refused"}},
		"T3 does it already":   {before: func(string) []string { return []string{goesOn("run:1", ends)} }, want: []string{card, "#1 closed T3 goes on by itself"}},
		"another turn began":   {before: func(string) []string { return []string{runIs("run:2", 2, "running", "typed:1")} }, want: []string{card, "#1 closed Another turn has begun"}},
		"the limit has ended":  {ends: time.Now().Add(-time.Minute).Truncate(time.Minute), want: []string{""}},
		"guests read the chat": {isGuests: true, want: []string{failed}},
		"it has no buttons":    {isPicky: true, want: []string{card, failed}},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, _ := chatting(t)
			chat.set(func() { chat.isGuests, chat.isPicky = test.isGuests, test.isPicky })
			server.refuses(func(command map[string]any) error {
				if test.refusal != "" && command["type"] == "thread.metadata.update" {
					return &t3.CallError{Reason: test.refusal}
				}
				return nil
			})
			message := server.last()["messageId"].(string)
			if test.ends.IsZero() {
				test.ends = ends
			} else {
				test.want[0] = strings.TrimSuffix(failed, at) + test.ends.Local().Format("Mon 2 Jan at 15:04.")
			}
			server.tell(hitsLimit("run:1", 1, message, test.ends)...)
			if test.before != nil {
				waitForChat(t, chat, card)
				server.tell(test.before(message)...)
				expectAll(t, chat, test.want...)
			}
			if test.want[0] == card {
				eventually(t, "a card", func() bool { return len(chat.received()) > 0 })
				settle()
				chat.tapOn(1, "Go on when it ends")
				chat.tapOn(1, "Go on when it ends")
			}
			expectAll(t, chat, test.want...)
			var set []any
			for _, command := range server.taken() {
				if command["type"] == "thread.metadata.update" {
					set = append(set, command["limitRecovery"])
				}
			}
			if want := map[string]any{"runId": "run:1", "resetAt": resetOf(ends), "autoResume": true}; test.isSet != (len(set) == 1) || test.isSet && asJSON(set[0]) != asJSON(want) {
				t.Errorf("T3 got %v", set)
			}
		})
	}
}

func TestTheOfferToGoOnAfterARestart(t *testing.T) {
	server, chat := newFakeT3(), newFakeBroker(t)
	folder, ends := t.TempDir(), time.Now().Add(time.Hour)
	first := startAdapter(t, server, folder)
	chat.push(message(1, "work"))
	waitForTexts(t, server, 1)
	waitForEmptyQueue(t, chat)
	server.tell(hitsLimit("run:1", 1, server.last()["messageId"].(string), ends)...)
	card := "The turn failed: Usage limit reached.\nThe limit ends on " + ends.Local().Format("Mon 2 Jan at 15:04.") + " [Go on when it ends]"
	waitForChat(t, chat, card)
	first.stop()
	second := startAdapter(t, server, folder)
	waitForChat(t, chat, card, card)
	chat.tapOn(2, "Go on when it ends")
	lines := []string{card, card, "T3 goes on with this turn by itself when the limit ends, on " + ends.Local().Format("Mon 2 Jan at 15:04."), "#1 accepted"} // both have one id
	expectAll(t, chat, lines...)
	second.stop()
	startAdapter(t, server, folder)
	expectAll(t, chat, lines...)
}

func TestStoppingAnAgentThatGoesOn(t *testing.T) {
	const card = stuckText + killText + " [Kill the agent]"
	over := func(server *fakeT3) {
		server.tell(runIs("run:1", 1, "interrupted", server.taken()[0]["messageId"].(string)))
	}
	for name, test := range map[string]struct {
		answer string // T3's, or why it refuses
		before func(server *fakeT3, chat *fakeBroker)
		onStop func(server *fakeT3, firstMessage string)
		do     func(t *testing.T, server *fakeT3, chat *fakeBroker)
		want   []string
	}{
		"it was killed":     {answer: `{"outcome":"killed","sharedWithThreadIds":[]}`, want: []string{card, "The agent was killed. Your next message starts it again.", "#1 accepted"}},
		"nothing to kill":   {answer: `{"outcome":"released","sharedWithThreadIds":[]}`, want: []string{card, "The turn has ended, and T3 closed the agent's session. It names no process that it killed.", "#1 accepted"}},
		"it takes a while":  {answer: `{"outcome":"releasing","sharedWithThreadIds":[]}`, want: []string{card, "The turn has ended; the agent is still shutting down.", "#1 accepted"}},
		"others need it":    {answer: `{"outcome":"shared","sharedWithThreadIds":["thread:2"]}`, want: []string{card, "The turn has ended, but nothing was killed: the agent's process works for other threads too. Stop those to end it.", "#1 accepted"}},
		"a newer turn runs": {answer: "superseded", want: []string{card, "Nothing was killed: a new turn has begun.", "#1 closed T3 refused"}},
		"T3 fails":          {answer: "", want: []string{card, "T3 couldn't kill the agent.", "#1 closed T3 refused"}},
		"it stops in time":  {onStop: func(server *fakeT3, firstMessage string) { server.add(runIs("run:1", 1, "interrupted", firstMessage)) }},
		"it stops by itself": {do: func(t *testing.T, server *fakeT3, chat *fakeBroker) {
			expectAll(t, chat, "Stopped.", card)
			over(server)
		}, want: []string{card, "#1 closed The turn is over"}},
		"another turn begins": {onStop: func(server *fakeT3, firstMessage string) {
			server.add(runIs("run:1", 1, "interrupted", firstMessage), runIs("run:2", 2, "running", "typed:1"))
		}},
		"T3 stopped a later run than C3 knew": {onStop: func(server *fakeT3, firstMessage string) {
			server.add(runIs("run:1", 1, "interrupted", firstMessage), runIs("run:2", 2, "running", "typed:1"), `turn-item.updated {"id":"stop:2","type":"run_interrupt_request","runId":"run:2","status":"completed","ordinal":60}`)
		}, want: []string{card}},
		"this T3 can't":        {before: func(server *fakeT3, _ *fakeBroker) { server.off.Store(&map[t3.Feature]string{t3.ForceStop: "x"}) }, want: []string{stuckText}},
		"guests read the chat": {before: func(_ *fakeT3, chat *fakeBroker) { chat.set(func() { chat.isGuests = true }) }, want: []string{stuckText}},
	} {
		t.Run(name, func(t *testing.T) {
			if test.onStop != nil {
				// Give m.watch enough time to persist the stop-time events before watchStop wakes.
				usual := stopPatience
				stopPatience = 150
				t.Cleanup(func() { stopPatience = usual })
			}
			server, chat, adapter := chatting(t)
			m := adapter.members[threadID]
			eventually(t, "C3 knows the run", func() (isKnown bool) {
				m.locked(func() { isKnown = isAtWork(m.runs["run:1"]) })
				return isKnown
			})
			firstMessage := server.taken()[0]["messageId"].(string)
			var stoppedAt time.Time
			if test.before != nil {
				test.before(server, chat)
			}
			server.set(func() {
				server.isDeaf, server.forced = true, test.answer
				if test.onStop != nil {
					server.after = func(command map[string]any) error {
						if command["type"] == "thread.stop" {
							stoppedAt = time.Now()
							test.onStop(server, firstMessage)
						}
						return nil
					}
				}
			})
			chat.push(message(2, "/stop"))
			eventually(t, "the stop", func() bool { return server.last()["type"] == "thread.stop" })
			isKillTap := test.before == nil && test.onStop == nil && test.do == nil
			switch {
			case test.onStop != nil:
				waitForEvents(t, server, adapter)
				if len(test.want) == 0 {
					time.Sleep(time.Until(stoppedAt.Add(stopPatience*adapter.delay + 60*time.Millisecond)))
				}
			case test.do != nil:
				test.do(t, server, chat)
			case isKillTap:
				expectAll(t, chat, "Stopped.", card)
				chat.tapOn(1, "Kill the agent")
				chat.tapOn(1, "Kill the agent")
			}
			expectAll(t, chat, append(test.want, "Stopped.")...)
			var kills []any
			for _, command := range server.taken() {
				if command["method"] == "orchestration.forceStopThread" {
					kills = append(kills, command["payload"])
				}
			}
			if want := []any{map[string]any{"threadId": threadID, "runId": "run:1"}}; isKillTap && asJSON(kills) != asJSON(want) || !isKillTap && kills != nil {
				t.Errorf("T3 got %v", kills)
			}
		})
	}
}

// The line waits behind an answer that Telegram doesn't take, and is neither lost nor told twice.
func TestTheLineOfAnOfferComesOnce(t *testing.T) {
	const behind = "The first answer."
	for name, test := range map[string]struct {
		lasts    time.Duration // the limit
		restarts bool
		isAway   bool // T3, until the limit has ended or the line is in the chat
	}{
		"T3 comes back after the limit's end":  {lasts: 700 * time.Millisecond, isAway: true},
		"T3 comes back before the limit's end": {lasts: time.Hour, isAway: true},
		"T3 comes back after a restart of C3":  {lasts: time.Hour, restarts: true, isAway: true},
		"T3 is there":                          {lasts: time.Hour},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
			adapter := startAdapter(t, server, folder)
			chat.push(message(1, "one"))
			waitForTexts(t, server, 1)
			waitForEmptyQueue(t, chat)
			chat.set(func() { chat.fail, chat.fails = "no route claimed", 100_000 })
			server.answer(behind)
			chat.push(message(2, "two"))
			waitForTexts(t, server, 2)
			waitForEmptyQueue(t, chat)
			ends := time.Now().Add(test.lasts)
			server.tell(hitsLimit("run:2", 2, server.last()["messageId"].(string), ends)...)
			waits := func(count int) func() bool {
				return func() bool {
					adapter.store.Lock()
					defer adapter.store.Unlock()
					return len(adapter.store.threads[threadID].chat().Outbox) == count
				}
			}
			eventually(t, "both wait", waits(2))
			if test.restarts {
				eventually(t, "a pause between two tries", func() (isPause bool) {
					adapter.members[threadID].locked(func() { isPause = !adapter.store.threads[threadID].chat().Outbox[0].IsTrying })
					chat.set(func() { isPause = isPause && chat.fails < 99_993 })
					return isPause
				})
				adapter.stop()
			}
			if test.isAway {
				server.set(func() { server.isDown = true })
			}
			if test.restarts {
				adapter = newAdapter(t, server, folder)
			}
			if m := adapter.members[threadID]; test.isAway {
				eventually(t, "C3 sees that T3 is away", func() (isAway bool) { m.locked(func() { isAway = !m.isCurrent }); return isAway })
			}
			chat.set(func() { chat.fail, chat.fails = "", 0 })
			line := "The turn failed: Usage limit reached.\nThe limit ends on " + ends.Local().Format("Mon 2 Jan at 15:04.")
			switch {
			case !test.isAway:
				line += " [Go on when it ends]"
			case test.lasts < time.Hour:
				time.Sleep(time.Until(ends))
			default:
				waitForChat(t, chat, behind, line)
			}
			server.set(func() { server.isDown = false })
			waitForChat(t, chat, behind, line)
			eventually(t, "an empty outbox", waits(0))
			if m := adapter.members[threadID]; test.isAway {
				eventually(t, "T3 is back", func() (isBack bool) { m.locked(func() { isBack = m.isCurrent }); return isBack })
			}
			settle()
			waitForChat(t, chat, behind, line)
		})
	}
}

func TestTheLineOfAnOfferStaysUntilItsCardIsOut(t *testing.T) {
	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	first := startAdapter(t, server, folder)
	chat.push(message(1, "work"))
	waitForTexts(t, server, 1)
	waitForEmptyQueue(t, chat)
	chat.set(func() { chat.isMute = true })
	ends := time.Now().Add(500 * time.Millisecond)
	server.tell(hitsLimit("run:1", 1, server.last()["messageId"].(string), ends)...)
	m := first.members[threadID]
	eventually(t, "the card is on its way", func() (isPosted bool) { m.locked(func() { isPosted = len(m.chat().posted) == 1 }); return isPosted })
	first.stop()
	time.Sleep(time.Until(ends))
	chat.set(func() { chat.isMute = false })
	startAdapter(t, server, folder)
	waitForChat(t, chat, "The turn failed: Usage limit reached.\nThe limit ends on "+ends.Local().Format("Mon 2 Jan at 15:04."))
}

func TestASecondStopOffersAgain(t *testing.T) {
	const card = stuckText + killText + " [Kill the agent]"
	for name, test := range map[string]struct {
		isTapped bool
		first    []string
	}{
		"T3 couldn't kill the agent": {true, []string{"Stopped.", card, "T3 couldn't kill the agent.", "#1 closed T3 refused"}},
		"nobody tapped":              {false, []string{"Stopped.", card, "#1 closed There is a newer one"}},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := chatting(t)
			m := adapter.members[threadID]
			eventually(t, "C3 knows the run", func() (isKnown bool) { m.locked(func() { isKnown = isAtWork(m.runs["run:1"]) }); return isKnown })
			server.set(func() { server.isDeaf = true })
			chat.push(message(2, "/stop"))
			waitForChat(t, chat, "Stopped.", card)
			if test.isTapped {
				chat.tapOn(1, killButton)
				expectAll(t, chat, slices.Clone(test.first)...)
			}
			chat.push(message(3, "/stop"))
			expectAll(t, chat, append(test.first, "Stopped.", card)...)
			server.set(func() { server.forced = `{"outcome":"killed"}` })
			chat.tapOn(2, killButton)
			expectAll(t, chat, append(test.first, "Stopped.", card, "The agent was killed. Your next message starts it again.", "#2 accepted")...)
		})
	}
}

// T3 takes a force stop for a run that is over too, and would end the idle agent with its background work.
func TestAForceStopWhoseAnswerIsLost(t *testing.T) {
	const card = stuckText + killText + " [Kill the agent]"
	over := func(server *fakeT3) string { return runIs("run:1", 1, "interrupted", server.message) }
	unsure := []string{"Stopped.", card, "The turn is over. C3 can't tell whether T3 killed the agent, because its answer got lost.", "#1 closed Not known whether T3 did it"}
	for name, test := range map[string]struct {
		err   error
		later string                        // what T3 says to another try, if not that it did it
		then  func(server *fakeT3) []string // what T3 tells
		kills int
		want  []string
	}{
		"T3 did it":            {err: t3.ErrLost, then: func(server *fakeT3) []string { return []string{over(server)} }, kills: 1, want: unsure},
		"another turn began":   {err: t3.ErrLost, then: func(server *fakeT3) []string { return []string{over(server), runIs("run:2", 2, "running", "typed:1")} }, kills: 1, want: unsure},
		"T3 says so itself":    {err: t3.ErrLost, later: "superseded", kills: 2, want: unsure},
		"T3 never got it":      {err: t3.ErrLost, kills: 2, want: []string{"Stopped.", card, "The agent was killed. Your next message starts it again.", "#1 accepted"}},
		"nothing was sent yet": {err: t3.ErrDown, then: func(server *fakeT3) []string { return []string{over(server)} }, kills: 1, want: []string{"Stopped.", card, "#1 closed The turn is over"}},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := chatting(t)
			m := adapter.members[threadID]
			eventually(t, "C3 knows the run", func() (isKnown bool) { m.locked(func() { isKnown = isAtWork(m.runs["run:1"]) }); return isKnown })
			kills := 0
			server.set(func() {
				server.isDeaf, server.forced = true, cmp.Or(test.later, `{"outcome":"killed"}`)
				server.onForce = func() error {
					if kills++; kills > 1 {
						return nil
					}
					if test.then != nil {
						server.add(test.then(server)...)
						server.mu.Unlock() // the thread tells it before C3 tries again
						defer server.mu.Lock()
						eventually(t, "the end of the turn", func() (isOver bool) { m.locked(func() { isOver = !isAtWork(m.runs["run:1"]) }); return isOver })
					}
					return test.err
				}
			})
			chat.push(message(2, "/stop"))
			waitForChat(t, chat, "Stopped.", card)
			chat.tapOn(1, killButton)
			expectAll(t, chat, test.want...)
			server.set(func() {
				if kills != test.kills {
					t.Errorf("T3 was asked %d times", kills)
				}
			})
		})
	}
}
