package main

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	forTheOwner = " for the owner"
	asksOwner   = " [Full access for this thread]" + forTheOwner
	busyText    = "Thread thread:1 has an active turn. Stop the current turn to change the runtime mode."
)

var agentDrivers = []string{"claudeAgent", "codex"}

// changeMode does what T3 does with a change of the mode: Claude's session must be idle for it, Codex's needn't.
func (f *fakeT3) changeMode(mode string) *t3.CallError {
	if f.driver != "" && f.driver != "codex" && f.atWork() != nil {
		return &t3.CallError{Reason: busyText}
	}
	if !f.isLate {
		f.setMode(mode)
		return nil
	}
	f.setMode(f.mode)
	f.mode = mode
	go func() { settle(); f.set(func() { f.setMode(mode) }) }()
	return nil
}

// setMode tells of the thread as it last was, with another mode.
func (f *fakeT3) setMode(mode string) {
	thread := map[string]any{"id": threadID, "modelSelection": map[string]string{"instanceId": "claude", "model": "small"}}
	for _, event := range f.events {
		if strings.HasPrefix(event.Type, "thread.") {
			_ = json.Unmarshal(event.Payload, &thread)
		}
	}
	thread["runtimeMode"], f.mode = mode, mode
	f.add("thread.runtime-mode-updated " + asJSON(thread))
}

// steps are the commands that T3 took: a mode that was set, or a message by its word.
func (f *fakeT3) steps(words ...string) (steps []string) {
	for _, command := range f.taken() {
		step := fmt.Sprint(command["type"])
		switch step {
		case "thread.runtime-mode.set":
			step = command["runtimeMode"].(string)
		case "message.dispatch":
			said, _, _ := strings.Cut(asRead(command), "\n<t3_context") // the rules in there have words of their own
			for _, word := range words {
				if strings.Contains(said, word) {
					step = word
				}
			}
		}
		steps = append(steps, step)
	}
	return steps
}

// accessTest is a thread with an agent and a mode, connected to a chat.
type accessTest struct {
	*testing.T
	server  *fakeT3
	chat    *fakeBroker
	adapter *adapter
	folder  string
	words   []string
	in      func(c3types.Inbound) c3types.Inbound // gives a message the chat that the thread has
}

func withMode(t *testing.T, driver, mode string) *accessTest {
	t.Helper()
	a := &accessTest{T: t, server: newFakeT3(), chat: newFakeBroker(t), folder: t.TempDir(), in: func(in c3types.Inbound) c3types.Inbound { return in }}
	a.server.set(func() {
		a.server.driver, a.server.hasQueue = driver, true
		a.server.providers = fmt.Sprintf(`{"instanceId":"claude","driver":%q}`, driver)
		a.server.setMode(mode)
	})
	a.start()
	return a
}

func (a *accessTest) start() {
	a.Helper()
	a.adapter = startAdapter(a.T, a.server, a.folder)
	eventually(a.T, "the thread is known", func() (isKnown bool) {
		m := a.member()
		m.locked(func() { isKnown = m.isKnown && m.isCurrent })
		return isKnown
	})
}

func (a *accessTest) member() *member { return a.adapter.members[threadID] }

// says sends a word from the chat, and waits until T3 has it.
func (a *accessTest) says(word string) { a.Helper(); a.push(message(int64(len(a.words)+1), word)) }

func (a *accessTest) guestSays(word string) {
	a.Helper()
	a.push(fromGuest(int64(len(a.words)+1), word))
}

func (a *accessTest) push(in c3types.Inbound) {
	a.Helper()
	word := in.Text[strings.LastIndex(in.Text, " ")+1:]
	a.words = append(a.words, word)
	a.chat.push(a.in(in))
	eventually(a.T, word+" is in T3", func() bool { return slices.Contains(a.server.steps(a.words...), word) })
	waitForEmptyQueue(a.T, a.chat)
}

func (a *accessTest) endTurn() {
	a.Helper()
	a.server.set(func() { a.server.endTurn("completed", false) })
	a.settled()
}

// settled waits until the adapter knows what T3 knows.
func (a *accessTest) settled() {
	a.Helper()
	m := a.member()
	eventually(a.T, "the adapter is up to date", func() (isSo bool) {
		var last int64
		a.server.set(func() { last = int64(len(a.server.events)) })
		m.locked(func() { isSo = m.Sequence == last })
		return isSo
	})
}

// inT3 is a change that somebody makes at the computer.
func (a *accessTest) inT3(mode string) {
	a.Helper()
	a.server.set(func() { a.server.setMode(mode) })
	a.settled()
}

func (a *accessTest) took(want ...string) {
	a.Helper()
	settle()
	if got := a.server.steps(a.words...); !slices.Equal(got, want) {
		a.Fatalf("T3 took %q, want %q", got, want)
	}
}

// began is the mode that the turn of a word began with.
func (a *accessTest) began(word, mode string) {
	a.Helper()
	a.server.mu.Lock()
	defer a.server.mu.Unlock()
	for _, turn := range a.server.turns {
		if strings.Contains(turn.text, word) && turn.mode != mode {
			a.Errorf("the turn of %q began on %q, want %q", word, turn.mode, mode)
		}
	}
}

func (a *accessTest) asked(cards int) {
	a.Helper()
	eventually(a.T, "the card", func() (isThere bool) { a.chat.set(func() { isThere = len(a.chat.cards) >= cards }); return isThere })
}

// tap is the owner's, on a card with its button.
func (a *accessTest) tap(card int) {
	a.Helper()
	a.asked(card)
	settle() // for the broker's word that it is out
	a.chat.tapOn(card, keepButton)
	settle()
}

// told are all the lines in the chat, in any order, but for those on the answers.
func (a *accessTest) told(want ...string) {
	a.Helper()
	slices.Sort(want)
	var got []string
	isSo := func() bool {
		got = slices.DeleteFunc(a.chat.received(), func(line string) bool { return line == "Done, without an answer." })
		slices.Sort(got)
		return slices.Equal(got, want)
	}
	for end := time.Now().Add(5 * time.Second); !isSo() && time.Now().Before(end); {
		settle()
	}
	if settle(); !isSo() {
		a.Fatalf("the chat has %q, want %q", got, want)
	}
}

func (a *accessTest) stage() (stage string) {
	m := a.member()
	m.locked(func() {
		if m.Access != nil && m.Access.Card != "" {
			stage = "asked"
		} else if m.Access != nil {
			stage = m.Access.Stage
		}
	})
	return stage
}

// kept has the owner keep full access: the word "first" goes in without, "second" with it.
func (a *accessTest) kept() {
	a.Helper()
	a.says("first")
	a.tap(1)
	a.endTurn()
	a.says("second")
	a.endTurn()
	a.took("auto", "first", "full-access", "second")
}

// move connects the thread to another chat of the owner's, or back to the first.
func (a *accessTest) move(topic int64) {
	a.Helper()
	route := alpha()
	route.TopicID = &topic
	a.chat.set(func() { a.chat.moved = &route })
	a.in = func(in c3types.Inbound) c3types.Inbound { in.TopicID = &topic; return in }
	if _, err := a.adapter.attach(a.Context(), threadID, &ipc.AttachReq{Op: ipc.OpAttach, Channel: "telegram", ChatID: -100, TopicID: &topic}); err != nil {
		a.Fatal(err)
	}
}

func TestATrustedChatKeepsFullAccess(t *testing.T) {
	for _, driver := range agentDrivers {
		a := withMode(t, driver, "full-access")
		a.chat.set(func() { a.chat.access = ipc.FullAccessKeep })
		if told := resultText(run(t.Context(), operators{toolsOf(t, a.adapter)}, "attach", map[string]any{"name": "alpha"})); !strings.Contains(told, "This thread has full access and keeps it here.") {
			t.Errorf("the agent is told %q", told)
		}
		a.says("one")
		a.says("/now two") // into the turn at work
		a.took("one", "two")
		a.began("one", "full-access")
		if turns := a.server.queue("one", "two"); !slices.Equal(turns, []string{"one running"}) {
			t.Errorf("T3 has %q", turns)
		}
		waitForChat(t, a.chat)
	}
}

// The list only keeps C3 from lowering a mode.
func TestATrustedChatRaisesNothing(t *testing.T) {
	a := withMode(t, "codex", "auto")
	a.chat.set(func() { a.chat.access = ipc.FullAccessKeep })
	a.says("one")
	a.took("one")
}

func TestTheOwnersTapCountsFromTheNextIdleMessage(t *testing.T) {
	for _, driver := range agentDrivers {
		t.Run(driver, func(t *testing.T) {
			a := withMode(t, driver, "full-access")
			a.says("one")
			waitForChat(t, a.chat, nowAutoText+asksOwner)
			a.tap(1)
			a.told(nowAutoText+asksOwner, keptText, "#1 accepted")
			a.says("/now two")
			a.took("auto", "one", "two") // nothing at the tap, nor while the turn runs
			a.endTurn()
			a.says("three")
			a.says("/now four")
			a.endTurn()
			a.says("five")
			a.took("auto", "one", "two", "full-access", "three", "four", "five")
			a.began("one", "auto")
			a.began("three", "full-access")
			a.began("five", "full-access")
			if turns := a.server.queue("three", "four"); !slices.Equal(turns, []string{"three completed"}) {
				t.Errorf("four didn't go into three's turn: %q", turns)
			}
			a.told(nowAutoText+asksOwner, keptText, "#1 accepted")
		})
	}
}

func TestOnlyAMessageRaisesTheMode(t *testing.T) {
	a := withMode(t, "codex", "full-access")
	a.says("one")
	a.tap(1)
	a.endTurn()
	m := a.member()
	run(t.Context(), operators{toolsOf(t, a.adapter)}, "attach", map[string]any{"name": "alpha"})
	if mode, _, err := m.settleAccess(t.Context(), nil, false); mode != "auto" || err != nil {
		t.Errorf("settled on %q, %v", mode, err)
	}
	a.took("auto", "one")
	if a.stage() != accessWanted {
		t.Errorf("the owner's yes is %q", a.stage())
	}
}

func TestAGuestsFirstMessageNeverRunsWithFullAccess(t *testing.T) {
	for _, driver := range agentDrivers {
		for _, isTrusted := range []bool{false, true} {
			t.Run(fmt.Sprint(driver, " trusted ", isTrusted), func(t *testing.T) {
				a := withMode(t, driver, "full-access")
				var before []string
				if isTrusted {
					a.chat.set(func() { a.chat.access = ipc.FullAccessKeep }) // and it says so still: the adapter knows who wrote
				} else {
					a.kept()
					before = a.server.steps(a.words...)
				}
				a.says("work")
				a.words = append(a.words, "psst")
				a.chat.push(fromGuest(50, "psst"))
				if driver == "claudeAgent" { // T3 refuses it during the turn, so the guest waits
					settle()
					a.took(append(before, "work")...)
				}
				a.endTurn()
				eventually(t, "the guest's message", func() bool { return slices.Contains(a.server.steps("psst"), "psst") })
				a.took(append(before, "work", "auto", "psst")...)
				a.began("work", "full-access")
				a.began("psst", "auto")
				waitForEmptyQueue(t, a.chat)
				a.endTurn()
				a.says("after")
				a.took(append(before, "work", "auto", "psst", "after")...) // the guest ended it
				if a.stage() != "" {
					t.Errorf("the owner's yes is still there: %s", a.stage())
				}
			})
		}
	}
}

func TestATapThatMeetsAGuestsMessage(t *testing.T) {
	t.Run("the tap is first", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.says("one")
		a.tap(1)
		a.endTurn()
		a.guestSays("psst")
		a.endTurn()
		a.says("two")
		a.took("auto", "one", "psst", "two")
		a.began("psst", "auto")
	})
	t.Run("the message is first", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.says("one")
		waitForChat(t, a.chat, nowAutoText+asksOwner)
		a.endTurn()
		isDue := make(chan struct{})
		a.chat.set(func() { a.chat.slowFile = isDue })
		a.words = append(a.words, "psst")
		a.chat.push(fromGuest(50, "psst", c3types.Attachment{Kind: "photo", FileID: "f"}))
		eventually(t, "the question is closed", func() bool { return slices.Contains(a.chat.received(), "#1 closed No longer open") })
		a.tap(1)
		close(isDue)
		eventually(t, "the guest's message", func() bool { return slices.Contains(a.server.steps("psst"), "psst") })
		waitForEmptyQueue(t, a.chat)
		a.endTurn()
		a.says("two")
		a.took("auto", "one", "psst", "two")
		a.began("psst", "auto")
		a.told(nowAutoText+asksOwner, "#1 closed No longer open")
	})
}

// T3 keeps a guest's message from the chat that the thread had before, and starts it later in the mode of that moment.
func TestAGuestsMessageThatWaitsInT3KeepsTheModeDown(t *testing.T) {
	a := withMode(t, "codex", "auto")
	a.says("work")
	a.guestSays("psst")
	a.chat.push(message(30, "/stop"))
	waitForQueue(t, a.server, []string{"psst"}, "psst held")
	a.inT3("full-access")
	a.move(9)
	a.tap(1)
	if a.stage() != accessWanted {
		t.Fatalf("the owner's yes is %q", a.stage())
	}
	a.settled()
	a.says("hello")
	a.took("work", "psst", "thread.stop", "auto", "queue.resume", "hello") // no raise
	a.endTurn()
	a.endTurn()
	a.says("later")
	a.took("work", "psst", "thread.stop", "auto", "queue.resume", "hello", "full-access", "later")
	a.began("psst", "auto")
	a.began("later", "full-access")
}

// The result of a poll that nobody was there for waits as a message.
func TestGuestsVotesNeverRunWithFullAccess(t *testing.T) {
	a := withMode(t, "codex", "full-access")
	a.kept()
	in := message(9, "[poll result] outcome")
	in.Sender = c3types.Sender{Guest: c3types.PollVoters}
	a.push(c3types.MarkGuest(in, "member:0", ""))
	a.took("auto", "first", "full-access", "second", "auto", "outcome")
	a.began("outcome", "auto")
	a.member().locked(func() {
		if a.member().chat().HasGuests {
			t.Error("a vote counts as a guest who wrote in the chat")
		}
	})
}

func TestAGuestsMessageThatWaitsInT3TakesFullAccessAway(t *testing.T) {
	a := withMode(t, "codex", "auto")
	a.chat.set(func() { a.chat.access = ipc.FullAccessKeep })
	a.says("work")
	a.guestSays("psst")
	a.chat.push(message(30, "/stop"))
	waitForQueue(t, a.server, []string{"psst"}, "psst held")
	a.inT3("full-access")
	a.says("hello") // which lets the guest's go
	a.took("work", "psst", "thread.stop", "auto", "queue.resume", "hello")
	a.began("psst", "auto")
}

// A tap can be on its way while the question that it answers makes room for another.
func TestATapOnAnEarlierQuestion(t *testing.T) {
	a := withMode(t, "codex", "full-access")
	a.says("one")
	if done, _, err := a.member().keep(card{id: "earlier"}); done != "" || err != nil || a.stage() != "asked" {
		t.Errorf("it does %q, %v, and the owner's word is %q", done, err, a.stage())
	}
}

func TestWhichGuestsMessagesWaitInT3(t *testing.T) {
	const guests = messagePrefix + guestMark + "1"
	message := fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user"}`, guests)
	limited := `thread.updated {"id":"thread:1","runtimeMode":"auto","limitRecovery":{"runId":"run:1","autoResume":true}}`
	for name, test := range map[string]struct {
		unseen []string
		events []string
		want   bool
	}{
		"none":                                 {},
		"one that T3 hasn't shown":             {unseen: []string{guests}, want: true},
		"one whose turn T3 hasn't shown":       {unseen: []string{guests}, events: []string{message}, want: true},
		"one in the queue":                     {events: []string{runIs("run:1", 1, "queued", guests), message}, want: true},
		"one that a restart cut off":           {events: []string{runIs("run:1", 1, "running", guests), message, runIs("run:1", 1, "cancelled", guests)}, want: true},
		"one that goes on after a usage limit": {events: []string{message, runIs("run:1", 1, "failed", guests), limited}, want: true},
		"one that is through":                  {unseen: []string{guests}, events: []string{message, runIs("run:1", 1, "completed", guests)}},
	} {
		c := connected()
		c.unseen, c.Sequence = test.unseen, 1
		for i, event := range test.events {
			kind, payload, _ := strings.Cut(event, " ")
			c.apply(change{int64(i + 2), kind, []byte(payload)}.update(t), time.Now())
		}
		if got := c.isOtherWaiting(); got != test.want {
			t.Errorf("%s: waiting %v", name, got)
		}
	}
}

func TestAChangeInT3CountsForWhatItIs(t *testing.T) {
	t.Run("lowered after the owner kept it", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.kept()
		a.inT3("auto")
		a.says("third")
		a.took("auto", "first", "full-access", "second", "third")
		a.told(nowAutoText+asksOwner, keptText, "#1 accepted")
		a.endTurn()
		a.inT3("full-access") // that asks anew
		a.says("fourth")
		a.asked(2)
	})
	t.Run("lowered after C3 couldn't", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.kept()
		a.chat.set(func() { a.chat.access = "error" })
		tries := make(chan struct{}, 1000)
		a.on("auto", true, func() error { tries <- struct{}{}; return &t3.CallError{Reason: busyText} })
		a.words = append(a.words, "third")
		a.chat.push(message(30, "third"))
		<-tries
		a.chat.set(func() { a.chat.access = "" })
		eventually(t, "the message", func() bool { return slices.Contains(a.server.steps("third"), "third") })
		a.endTurn()
		a.server.refuses(nil)
		a.inT3("auto")
		a.says("fourth")
		a.took("auto", "first", "full-access", "second", "third", "fourth")
		a.told(nowAutoText+asksOwner, keptText, "#1 accepted", "This thread has full access, and T3 doesn't change that while it works. Your message goes in when it is done.")
	})
	t.Run("lowered further after the tap", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.says("one")
		a.tap(1)
		a.endTurn()
		a.inT3("approval-required")
		a.says("two")
		a.took("auto", "one", "two")
	})
	t.Run("raised without a tap", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.says("one")
		waitForChat(t, a.chat, nowAutoText+asksOwner)
		a.endTurn()
		a.inT3("full-access")
		a.says("two")
		a.took("auto", "one", "auto", "two")
		a.began("two", "auto")
		a.told(nowAutoText+asksOwner, "#1 closed No longer open", nowAutoText+asksOwner)
	})
}

// A word on the thread from before the raise can come after it.
func TestAnOlderWordOnTheThreadAfterARaise(t *testing.T) {
	a := withMode(t, "codex", "full-access")
	a.says("one")
	a.tap(1)
	a.endTurn()
	a.server.set(func() { a.server.isLate = true })
	a.says("two")
	a.server.set(func() { a.server.isLate = false })
	a.guestSays("psst")
	a.endTurn()
	a.took("auto", "one", "full-access", "two", "auto", "psst")
	a.began("two", "full-access")
	a.began("psst", "auto")
	a.told(nowAutoText+asksOwner, keptText, "#1 accepted", nowAutoText)
}

func TestAModeRaisedInT3WhileAMessageIsOnItsWay(t *testing.T) {
	a := withMode(t, "codex", "auto")
	a.server.set(func() { a.server.slowness = 300 * time.Millisecond }) // to say which agent it is
	go func() { time.Sleep(100 * time.Millisecond); a.server.set(func() { a.server.setMode("full-access") }) }()
	a.guestSays("psst")
	a.took("auto", "psst")
	a.began("psst", "auto")
}

// on has T3 do something else when C3 sets a mode, the first time or each time. What do returns is the answer.
func (a *accessTest) on(mode string, isEach bool, do func() error) {
	isDone := false
	a.server.refuses(func(command map[string]any) error {
		if command["runtimeMode"] != mode || isDone && !isEach {
			return nil
		}
		isDone = true
		return do()
	})
}

// T3 raises the mode, but its answer is lost: the next try goes by what T3 shows, and tells nobody.
func TestARaiseWhoseAnswerIsLost(t *testing.T) {
	for _, isTrusted := range []bool{false, true} {
		a := withMode(t, "codex", "full-access")
		a.says("one")
		a.tap(1)
		a.endTurn()
		a.on("full-access", false, func() error { a.server.setMode("full-access"); return t3.ErrLost })
		a.says("two")
		eventually(t, "the message", func() bool { return slices.Contains(a.server.steps("two"), "two") })
		a.began("two", "full-access")
		a.endTurn()
		if isTrusted {
			a.chat.set(func() { a.chat.access = ipc.FullAccessKeep })
		}
		a.inT3("auto")
		a.says("three")
		a.says("four")
		if steps := a.server.steps(a.words...); !slices.Equal(steps[slices.Index(steps, "two"):], []string{"two", "three", "four"}) { // what C3 did before that depends on how soon T3 shows the mode
			t.Errorf("T3 took %q", steps)
		}
		a.told(nowAutoText+asksOwner, keptText, "#1 accepted")
	}
}

func TestARaiseThatNeverReachedT3(t *testing.T) {
	a := withMode(t, "codex", "full-access")
	a.says("one")
	a.tap(1)
	a.endTurn()
	tries := make(chan struct{}, 1000)
	a.on("full-access", true, func() error { tries <- struct{}{}; return t3.ErrDown })
	a.words = append(a.words, "two")
	a.chat.push(message(2, "two"))
	<-tries
	a.member().setRoute(nil, nil)
	a.server.refuses(nil)
	a.chat.set(func() { a.chat.access, a.chat.queue = ipc.FullAccessKeep, nil })
	if told, err := a.adapter.attach(t.Context(), threadID, &ipc.AttachReq{Op: ipc.OpAttach, Channel: "telegram", ChatID: -100, TopicID: alpha().TopicID}); err != nil || strings.Contains(told, "keeps it here") {
		t.Errorf("the agent is told %q, %v", told, err)
	}
	a.says("three")
	if steps := a.server.steps(a.words...); steps[len(steps)-1] != "three" || slices.Contains(steps, "full-access") {
		t.Errorf("T3 took %q", steps)
	}
	a.began("three", "auto")
}

// T3 raises the mode, answers with an error, and its word on the mode takes a while.
func TestAGuestAfterARaiseThatT3SaysItRefused(t *testing.T) {
	a := withMode(t, "codex", "full-access")
	a.says("one")
	a.tap(1)
	a.endTurn()
	a.on("full-access", true, func() error {
		a.server.hidden = len(a.server.events)
		a.server.setMode("full-access")
		return &t3.CallError{Reason: "Failed."}
	})
	a.says("two") // and the mode of its turn is the one that the owner wants
	a.server.refuses(func(command map[string]any) error {
		if command["runtimeMode"] != nil {
			return &t3.CallError{Reason: busyText}
		}
		return nil
	})
	a.words = append(a.words, "psst")
	a.chat.push(fromGuest(50, "psst"))
	settle()
	settle()
	a.took("auto", "one", "two") // it waits until T3 takes the lowering
	a.told(nowAutoText+asksOwner, keptText, "#1 accepted", "T3 doesn't give full access now: Failed. Your message went in on Auto.",
		"T3 may have given this thread its full access back, and doesn't change the mode while it works. Your message goes in when it is done.")
	a.server.refuses(nil)
	eventually(t, "the lowering", func() bool { return slices.Equal(a.server.steps(a.words...), []string{"auto", "one", "two", "auto"}) })
	settle()
	a.took("auto", "one", "two", "auto") // and until T3's events tell of that
	a.server.set(func() { a.server.hidden = 0 })
	eventually(t, "the guest's message", func() bool { return slices.Contains(a.server.steps("psst"), "psst") })
	a.took("auto", "one", "two", "auto", "psst")
	a.endTurn()
	a.began("psst", "auto")
}

func TestALoweringWhoseAnswerIsLost(t *testing.T) {
	lose := func(a *accessTest) {
		a.on("auto", false, func() error { a.server.setMode("auto"); return t3.ErrLost })
	}
	took := func(a *accessTest, want ...string) { // C3 may lower it once more before T3 shows that it did
		a.Helper()
		eventually(a.T, "the last message", func() bool { return slices.Contains(a.server.steps(want...), want[len(want)-1]) })
		if got := slices.DeleteFunc(a.server.steps(a.words...), func(step string) bool { return step == "auto" }); !slices.Equal(got, want) {
			a.Errorf("T3 took %q, want %q", got, want)
		}
	}
	t.Run("the first", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		lose(a)
		a.says("one")
		took(a, "one")
		a.told(nowAutoText + asksOwner)
		a.tap(1)
		a.endTurn()
		a.says("two")
		took(a, "one", "full-access", "two")
	})
	t.Run("a guest's", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		lose(a)
		a.guestSays("psst")
		took(a, "psst")
		a.told(nowAutoText)
	})
	t.Run("after the owner kept it", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.kept()
		a.chat.set(func() { a.chat.access = "error" })
		lose(a)
		a.says("third")
		a.endTurn()
		a.chat.set(func() { a.chat.access = "" })
		a.says("fourth")
		took(a, "first", "full-access", "second", "third", "full-access", "fourth")
		a.told(nowAutoText+asksOwner, keptText, "#1 accepted", nowAutoText)
	})
}

// The thread gets another chat while T3 changes its mode for the first.
func TestAMoveWhileTheModeChanges(t *testing.T) {
	moves := func(a *accessTest, mode, access string) {
		topic := int64(9)
		route := alpha()
		route.TopicID = &topic
		a.on(mode, false, func() error {
			a.server.hidden = len(a.server.events)
			go func() {
				a.chat.set(func() { a.chat.moved, a.chat.queue, a.chat.access = &route, nil, access })
				a.member().setRoute([]ipc.RouteRef{route}, &route)
				a.server.set(func() { a.server.hidden = 0 })
			}()
			return nil
		})
		a.chat.push(message(30, "left"))
		eventually(a.T, "the move", func() (isMoved bool) {
			a.server.set(func() { isMoved = a.server.hidden == 0 && a.server.mode == mode })
			return isMoved
		})
		a.settled()
		a.move(topic)
	}
	t.Run("lowered", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		moves(a, "auto", "")
		a.says("hello")
		a.took("auto", "hello")
		a.told(nowAutoText + asksOwner)
		a.tap(1)
		a.endTurn()
		a.says("two")
		a.took("auto", "hello", "full-access", "two")
	})
	t.Run("lowered, and the other may not have it", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		moves(a, "auto", ipc.FullAccessNever)
		a.says("hello")
		a.took("auto", "hello")
		a.told(nowAutoText)
	})
	t.Run("raised", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.says("one")
		a.tap(1)
		a.endTurn()
		moves(a, "full-access", "")
		a.says("hello")
		a.took("auto", "one", "full-access", "auto", "hello")
		a.began("hello", "auto")
	})
	t.Run("before that, and the yes was for the first", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.kept()
		topic := int64(9)
		route := alpha()
		route.TopicID = &topic
		a.chat.set(func() {
			a.chat.onAccess = func() { // the broker gives no word for a chat that the thread has left
				a.chat.moved, a.chat.queue = &route, nil
				a.member().setRoute([]ipc.RouteRef{route}, &route)
			}
		})
		a.chat.push(message(30, "left"))
		eventually(t, "the move", func() (isMoved bool) { a.chat.set(func() { isMoved = a.chat.onAccess == nil }); return isMoved })
		settle()
		a.move(topic)
		a.says("hello")
		a.took("auto", "first", "full-access", "second", "auto", "hello")
		a.began("hello", "auto")
		if stage := a.stage(); stage != "asked" {
			t.Fatalf("in the new chat the yes is %q, want asked", stage)
		}
	})
}

// At a connect the message that waited and the attach both look at the mode.
func TestAConnectAsksOnce(t *testing.T) {
	for range 30 {
		a := &accessTest{T: t, server: newFakeT3(), chat: newFakeBroker(t), folder: t.TempDir(), words: []string{"one"}}
		a.server.set(func() { a.server.driver = "codex"; a.server.setMode("full-access") })
		a.chat.queue = []c3types.Inbound{message(1, "one")}
		a.adapter = newAdapter(t, a.server, a.folder)
		if _, err := a.adapter.attach(t.Context(), threadID, &ipc.AttachReq{Op: ipc.OpAttach, Channel: "telegram", ChatID: -100, TopicID: alpha().TopicID}); err != nil {
			t.Fatal(err)
		}
		waitForTexts(t, a.server, 1)
		a.took("auto", "one")
		a.asked(1)
		settle()
		// The attach can put the same question out again, and the broker then closes the first card.
		cards, lines := []string{}, a.chat.received()
		a.chat.set(func() { cards = slices.Clone(a.chat.cards) })
		if len(slices.Compact(cards)) != 1 || !slices.Equal(slices.Compact(lines), []string{nowAutoText + asksOwner}) {
			t.Fatalf("cards %q, lines %q, want one question", cards, lines)
		}
		a.adapter.stop()
	}
}

func TestTheQuestionOnAnOlderBroker(t *testing.T) {
	a := withMode(t, "codex", "full-access")
	a.says("one")
	waitForChat(t, a.chat, nowAutoText+asksOwner)
	a.adapter.stop()
	a.chat.set(func() { a.chat.access = "error" }) // it doesn't know the tool, and would let any operator tap
	a.start()
	settle()
	settle()
	waitForChat(t, a.chat, nowAutoText+asksOwner)
}

// While it isn't known whether T3 raised the mode, the chat becomes one that must not have it.
func TestADoubtInAGuestChat(t *testing.T) {
	a := withMode(t, "codex", "full-access")
	a.says("one")
	a.tap(1)
	a.endTurn()
	a.on("full-access", true, func() error { // it did, and doesn't show it
		a.server.hidden = len(a.server.events)
		a.server.setMode("full-access")
		return &t3.CallError{Reason: "Failed."}
	})
	a.says("two")
	a.chat.set(func() { a.chat.access = ipc.FullAccessNever })
	a.on("auto", true, func() error { return &t3.CallError{Reason: busyText} })
	a.words = append(a.words, "three")
	a.chat.push(message(30, "three"))
	settle()
	settle()
	a.took("auto", "one", "two")
	a.server.set(func() { a.server.hidden, a.server.refuse = 0, nil })
	eventually(t, "the message", func() bool { return slices.Contains(a.server.steps("three"), "three") })
	a.took("auto", "one", "two", "auto", "three")
	a.endTurn()
	a.began("three", "auto")
}

// Claude's background work has T3 refuse every change. T3 shows the owner's message, which came after the raise, so the
// mode that it shows holds.
func TestWhoWritesAfterARefusedRaise(t *testing.T) {
	const reason = "Background work."
	for name, next := range map[string]func(a *accessTest){
		"a guest":          func(a *accessTest) { a.guestSays("three") },
		"the owner, moved": func(a *accessTest) { a.move(9); a.says("three") },
	} {
		t.Run(name, func(t *testing.T) {
			a := withMode(t, "claudeAgent", "full-access")
			a.says("one")
			a.tap(1)
			a.endTurn()
			a.server.refuses(func(command map[string]any) error {
				if command["runtimeMode"] != nil {
					return &t3.CallError{Reason: reason}
				}
				return nil
			})
			a.says("two")
			a.endTurn()
			refusal := "T3 doesn't give full access now: " + reason + " Your message went in on Auto."
			eventually(t, "the refusal in the chat", func() bool { return slices.Contains(a.chat.received(), refusal) }) // a move drops what isn't sent
			next(a)
			a.took("auto", "one", "two", "three")
			a.endTurn()
			a.began("three", "auto")
			a.told(nowAutoText+asksOwner, keptText, "#1 accepted", refusal)
		})
	}
}

// Before T3 lowered the mode for a guest, the owner did, and picked an agent that needs another one.
func TestAnotherAgentWhileTheModeGoesDown(t *testing.T) {
	a := withMode(t, "codex", "full-access")
	tries := make(chan struct{}, 1000)
	a.on("auto", true, func() error { tries <- struct{}{}; return t3.ErrLost })
	a.words = append(a.words, "psst")
	a.chat.push(fromGuest(1, "psst"))
	<-tries
	a.server.set(func() {
		a.server.providers = `{"instanceId":"claude","driver":"codex"},{"instanceId":"reg","driver":"acpRegistry"}`
		a.server.refuse, a.server.mode = nil, "auto"
		a.server.add(inT3("auto", "reg"))
	})
	eventually(t, "the guest's message", func() bool { return slices.Contains(a.server.steps("psst"), "psst") })
	a.took("approval-required", "psst")
	a.began("psst", "approval-required")
	a.told(nowSupervisedText)
}

// T3's events come later than C3 waits for them.
func TestLateNewsOfTheMode(t *testing.T) {
	usual := endKnownWithin
	endKnownWithin = 50 * time.Millisecond
	t.Cleanup(func() { endKnownWithin = usual })
	count := func(a *accessTest, mode string) (n int) {
		for _, step := range a.server.steps() {
			if step == mode {
				n++
			}
		}
		return n
	}
	t.Run("of a raise, and of C3 making sure", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.says("one")
		a.tap(1)
		a.endTurn()
		a.server.set(func() { a.server.hidden = len(a.server.events) })
		a.words = append(a.words, "two")
		a.chat.push(message(2, "two"))
		eventually(t, "the second lowering", func() bool { return count(a, "auto") > 1 })
		a.server.set(func() { a.server.hidden++ }) // the raise alone
		time.Sleep(300 * time.Millisecond)
		a.server.set(func() { a.server.hidden = 0 })
		eventually(t, "the message", func() bool { return slices.Contains(a.server.steps("two"), "two") })
		a.settled()
		a.began("two", "full-access")
		if stage := a.stage(); stage != accessKept {
			t.Errorf("the owner's yes is %q", stage)
		}
	})
	t.Run("of a lowering", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.kept()
		a.chat.set(func() { a.chat.access = "error" })
		a.server.set(func() { a.server.hidden = len(a.server.events) })
		a.words = append(a.words, "third")
		a.chat.push(message(30, "third"))
		eventually(t, "the lowering", func() bool { return count(a, "auto") > 1 })
		a.chat.set(func() { a.chat.access = "" })
		time.Sleep(300 * time.Millisecond)
		a.server.set(func() { a.server.hidden = 0 })
		eventually(t, "the message", func() bool { return slices.Contains(a.server.steps("third"), "third") })
		a.endTurn()
		a.began("third", "auto")
		a.says("fourth")
		a.began("fourth", "full-access")
	})
}

func TestALoweringThatT3Refuses(t *testing.T) {
	const waiting = "This thread has full access, and T3 doesn't change that while it works. Your message goes in when it is done."
	refused := &t3.CallError{Reason: busyText}
	t.Run("the owner does it", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.on("auto", true, func() error { return refused })
		a.words = append(a.words, "one")
		a.chat.push(message(1, "one"))
		waitForChat(t, a.chat, waiting)
		a.inT3("auto")
		eventually(t, "the message", func() bool { return slices.Contains(a.server.steps("one"), "one") })
		a.took("one")
		a.told(waiting)
	})
	t.Run("the thread moves meanwhile", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.kept()
		topic := int64(9)
		route := alpha()
		route.TopicID = &topic
		a.chat.set(func() { a.chat.access = "error" })
		hasMoved := make(chan struct{})
		a.on("auto", false, func() error {
			a.chat.set(func() { a.chat.moved, a.chat.queue, a.chat.access = &route, nil, "" })
			a.member().setRoute([]ipc.RouteRef{route}, &route)
			close(hasMoved)
			return refused
		})
		a.chat.push(message(30, "left"))
		<-hasMoved
		a.move(topic)
		a.says("hello")
		a.took("auto", "first", "full-access", "second", "auto", "hello")
		a.began("hello", "auto")
	})
}

func TestTheQuestionClosesWithAnyOtherMode(t *testing.T) {
	a := withMode(t, "codex", "full-access")
	a.says("one")
	waitForChat(t, a.chat, nowAutoText+asksOwner)
	a.inT3("approval-required")
	a.told(nowAutoText+asksOwner, "#1 closed No longer open")
}

func TestAChatThatIsTrustedWhileTheQuestionIsOpen(t *testing.T) {
	a := withMode(t, "codex", "full-access")
	a.says("one")
	waitForChat(t, a.chat, nowAutoText+asksOwner)
	a.endTurn()
	a.chat.set(func() { a.chat.access = ipc.FullAccessKeep })
	a.inT3("full-access")
	a.told(nowAutoText+asksOwner, "#1 closed No longer open")
	a.says("two")
	a.endTurn()
	a.inT3("auto")
	a.says("three")
	a.took("auto", "one", "two", "three")
	a.told(nowAutoText+asksOwner, "#1 closed No longer open")
}

func TestAnotherChatIsAskedAnew(t *testing.T) {
	for name, leave := range map[string]func(a *accessTest){
		"moved away and back":   func(a *accessTest) { a.move(9); a.asked(2); a.move(5) }, // lowered and asked at the first
		"given up, taken again": func(a *accessTest) { a.member().setRoute(nil, nil); a.move(5) },
		"moved, and written to": func(a *accessTest) { a.move(9) },
	} {
		t.Run(name, func(t *testing.T) {
			a := withMode(t, "codex", "full-access")
			a.kept()
			leave(a)
			a.says("third")
			a.took("auto", "first", "full-access", "second", "auto", "third")
			a.began("third", "auto")
			a.asked(2)
		})
	}
}

func TestARefusedRaiseHoldsNothingBack(t *testing.T) {
	a := withMode(t, "claudeAgent", "full-access")
	a.says("one")
	a.tap(1)
	a.endTurn()
	const reason = "The current session is still running background agents or commands."
	a.server.refuses(func(command map[string]any) error {
		if command["runtimeMode"] == "full-access" {
			m := a.member()
			m.locked(func() {
				if m.Access.Later != "" {
					t.Error("a message from before the raise is to show what came of it")
				}
			})
			return &t3.CallError{Reason: reason}
		}
		return nil
	})
	a.says("two")
	a.endTurn()
	a.says("three")
	a.endTurn()
	a.began("three", "auto")
	a.told(nowAutoText+asksOwner, keptText, "#1 accepted", "T3 doesn't give full access now: "+reason+" Your message went in on Auto.")
	a.server.refuses(nil)
	a.says("four")
	a.took("auto", "one", "two", "three", "full-access", "four")
}

func TestWhileT3RefusesEveryChangeTheOwnersMessagesGoIn(t *testing.T) {
	a := withMode(t, "claudeAgent", "full-access")
	refuse := func() {
		a.server.refuses(func(command map[string]any) error {
			if command["runtimeMode"] != nil {
				return &t3.CallError{Reason: "Background work."}
			}
			return nil
		})
	}
	const told = "T3 doesn't give full access now: Background work. Your message went in on Auto."
	a.says("one")
	a.tap(1)
	a.endTurn()
	refuse()
	a.says("two")
	a.says("/now three")
	a.endTurn()
	a.took("auto", "one", "two", "three")
	a.told(nowAutoText+asksOwner, keptText, "#1 accepted", told)
	a.server.refuses(nil)
	a.inT3("approval-required")
	a.says("four")
	a.endTurn()
	a.inT3("full-access")
	a.says("five") // which asks anew, and after another yes the same refusal is news again
	a.tap(2)
	a.endTurn()
	refuse()
	a.says("six")
	a.told(nowAutoText+asksOwner, keptText, "#1 accepted", told, nowAutoText+asksOwner, keptText, "#2 accepted", told)
}

func TestARegistryAgentGetsBackWhatItHad(t *testing.T) {
	for _, mode := range []string{"auto", "full-access"} {
		a := withMode(t, "acpRegistry", mode)
		a.says("one")
		waitForChat(t, a.chat, (&access{Mode: mode, Low: "approval-required"}).line()+asksOwner)
		a.tap(1)
		a.endTurn()
		a.says("two")
		a.says("/now three")
		a.took("approval-required", "one", mode, "two", "three")
		if turns := a.server.queue("two", "three"); !slices.Equal(turns, []string{"two running"}) {
			t.Errorf("on %s T3 has %q", mode, turns)
		}
	}
}

// C3 gives a thread to such an agent only on a mode that asks, also where the owner lets threads keep what they have.
func TestARegistryAgentIsGivenNoThreadOnAuto(t *testing.T) {
	const agents = `{"instanceId":"claude","driver":"codex","models":[{"slug":"small","name":"Small"}]},{"instanceId":"reg","displayName":"Reg","driver":"acpRegistry","enabled":true,"status":"ready","models":[{"slug":"m","name":"Big"}]}`
	const now = "This thread now uses Big (Reg)."
	switches := func(a *accessTest, id int64) {
		a.server.set(func() { a.server.providers = agents })
		a.chat.set(func() { a.chat.sent, a.chat.taps = nil, []string{otherAgent, "Reg", "Big"} })
		a.chat.push(message(id, "/model"))
	}
	t.Run("in a trusted chat", func(t *testing.T) {
		a := withMode(t, "codex", "auto")
		a.chat.set(func() { a.chat.access = ipc.FullAccessKeep })
		switches(a, 100)
		eventually(t, "the switch and the button", func() bool {
			got := a.chat.received()
			return slices.Contains(got, now) && slices.Contains(got, nowSupervisedText+asksOwner)
		})
		a.took("approval-required", "thread.model-selection.set")
	})
	t.Run("from one such agent to another", func(t *testing.T) {
		a := withMode(t, "acpRegistry", "auto")
		a.says("first")
		a.tap(1)
		a.endTurn()
		a.says("second")
		a.endTurn()
		switches(a, 100)
		eventually(t, "the switch", func() bool { return slices.Contains(a.chat.received(), now) })
		a.says("third")
		a.took("approval-required", "first", "auto", "second", "approval-required", "thread.model-selection.set", "third")
	})
	t.Run("while T3 may have raised the mode", func(t *testing.T) {
		a := withMode(t, "codex", "auto")
		m := a.member()
		_ = m.change(func() {
			m.Access, m.isChanged = &access{Mode: fullMode, Low: "auto", Stage: accessWanted, IsInDoubt: true, Later: "c3:msg:later"}, true
		})
		a.server.refuses(func(command map[string]any) error {
			if command["runtimeMode"] != nil {
				return t3.ErrDown
			}
			return nil
		})
		m.lowerFor(t.Context(), m.chat(), "acpRegistry")
		m.locked(func() {
			if m.Access == nil || !m.Access.IsInDoubt || m.Access.Later == "" || m.Access.Mode != fullMode || m.Access.Stage != accessWanted {
				t.Errorf("C3 forgot that: %+v", m.Access)
			}
		})
	})
	t.Run("while C3 doesn't know the mode", func(t *testing.T) {
		a := withMode(t, "codex", "approval-required")
		m := a.member()
		m.locked(func() { m.isCurrent = false })
		if isReady, _ := m.lowerFor(t.Context(), m.chat(), "acpRegistry"); isReady {
			t.Error("it can be on Auto by now")
		}
	})
	t.Run("while C3 lowers full access", func(t *testing.T) {
		a := withMode(t, "codex", fullMode)
		m, isDone := a.member(), make(chan struct{})
		a.server.set(func() {
			a.server.onDispatch = func(command map[string]any) {
				if command["type"] == "thread.model-selection.set" {
					go func() { defer close(isDone); _, _, _ = m.settleAccess(t.Context(), nil, false) }()
					time.Sleep(100 * time.Millisecond)
				}
			}
		})
		switches(a, 100)
		eventually(t, "the switch", func() bool { return slices.Contains(a.chat.received(), now) })
		<-isDone
		if got := m.known().RuntimeMode; got != "approval-required" {
			t.Errorf("it is on %s", got)
		}
	})
	t.Run("one that T3 doesn't list", func(t *testing.T) {
		a := withMode(t, "codex", "auto")
		a.server.set(func() { a.server.providers = `{"instanceId":"other","driver":"codex"}` })
		a.says("first")
		a.took("approval-required", "first")
	})
	t.Run("T3 refuses it", func(t *testing.T) {
		a := withMode(t, "codex", "auto")
		a.server.refuses(func(command map[string]any) error {
			if command["type"] == "thread.model-selection.set" {
				return &t3.CallError{Reason: "No."}
			}
			return nil
		})
		switches(a, 100)
		eventually(t, "a word on the mode", func() bool {
			return slices.Contains(a.chat.received(), "C3 had set this thread to Supervised for that agent, and it still is.")
		})
	})
	refusesModel := func(a *accessTest) {
		a.server.refuses(func(command map[string]any) error {
			if command["type"] == "thread.model-selection.set" {
				return &t3.CallError{Reason: "No."}
			}
			return nil
		})
	}
	const still = "C3 had set this thread to Supervised for that agent, and it still is."
	t.Run("the yes to full access outlives a refused switch", func(t *testing.T) {
		a := withMode(t, "codex", fullMode)
		a.says("first")
		a.tap(1)
		a.endTurn()
		refusesModel(a)
		switches(a, 100)
		eventually(t, "a word on the mode", func() bool { return slices.Contains(a.chat.received(), still) })
		a.says("second")
		a.endTurn()
		a.says("third")
		a.began("second", fullMode)
		a.began("third", fullMode)
		if got := a.member().known().RuntimeMode; got != fullMode || a.stage() != accessKept {
			t.Errorf("it is on %s, and the yes is %q", got, a.stage())
		}
	})
	t.Run("Auto that the owner sets in T3 after a refused switch ends the yes to full access", func(t *testing.T) {
		a := withMode(t, "codex", fullMode)
		a.says("first")
		a.tap(1)
		a.endTurn()
		refusesModel(a)
		switches(a, 100)
		eventually(t, "a word on the mode", func() bool { return slices.Contains(a.chat.received(), still) })
		a.inT3("auto")
		a.says("second")
		a.began("second", "auto")
		a.took("auto", "first", "approval-required", "second")
	})
	t.Run("the yes outlives a raise whose answer is lost", func(t *testing.T) {
		a := withMode(t, "acpRegistry", fullMode) // the agent before asked on Auto
		m := a.member()
		_ = m.change(func() {
			m.Access, m.isChanged = &access{Mode: fullMode, Low: "auto", Stage: accessWanted, IsInDoubt: true}, true
		})
		a.says("first")
		a.took("approval-required", fullMode, "first")
		a.began("first", fullMode)
	})
	t.Run("the yes to Auto outlives a refused switch", func(t *testing.T) {
		a := withMode(t, "codex", "auto")
		m := a.member()
		_ = m.change(func() { // from the time with such an agent
			m.Access, m.isChanged = &access{Mode: "auto", Low: "approval-required", Stage: accessKept}, true
		})
		refusesModel(a)
		switches(a, 100)
		eventually(t, "a word on the mode", func() bool { return slices.Contains(a.chat.received(), still) })
		a.says("first")
		a.began("first", "auto")
		if a.stage() != accessKept {
			t.Errorf("the yes is %q", a.stage())
		}
	})
	t.Run("the yes to Auto outlives a lowering whose answer is lost", func(t *testing.T) {
		a := withMode(t, "codex", "auto")
		m := a.member()
		_ = m.change(func() {
			m.Access, m.isChanged = &access{Mode: "auto", Low: "approval-required", Stage: accessKept}, true
		})
		a.server.refuses(func(command map[string]any) error {
			if command["runtimeMode"] == "approval-required" {
				return t3.ErrLost
			}
			return nil
		})
		m.settling.Lock()
		m.lowerFor(t.Context(), m.chat(), "acpRegistry")
		m.settling.Unlock()
		a.says("first") // before T3 shows it
		a.endTurn()
		a.inT3("approval-required")
		a.says("second")
		a.began("second", "auto")
	})
	t.Run("the question outlives a refused change of the mode", func(t *testing.T) {
		a := withMode(t, "codex", fullMode)
		a.says("first")
		a.asked(1)
		a.endTurn()
		a.on("approval-required", true, func() error { return &t3.CallError{Reason: "No."} })
		m := a.member()
		m.settling.Lock()
		isReady, _ := m.lowerFor(t.Context(), m.chat(), "acpRegistry")
		m.settling.Unlock()
		if isReady || a.stage() != "asked" {
			t.Errorf("ready %v, and the question is %q", isReady, a.stage())
		}
		a.tap(1)
		a.says("second")
		a.took("auto", "first", fullMode, "second")
	})
	t.Run("the yes doesn't go to the other agent", func(t *testing.T) {
		a := withMode(t, "codex", fullMode)
		a.says("first")
		a.tap(1)
		a.endTurn()
		switches(a, 100)
		eventually(t, "the switch", func() bool { return slices.Contains(a.chat.received(), now) })
		a.says("second")
		a.took("auto", "first", "approval-required", "thread.model-selection.set", "second")
		if got := a.chat.received(); !slices.Contains(got, nowSupervisedText) || a.stage() != "" {
			t.Errorf("the yes is %q, and the chat has %q", a.stage(), got)
		}
	})
	t.Run("not during a turn", func(t *testing.T) {
		a := withMode(t, "codex", "auto")
		a.says("first")
		switches(a, 100)
		eventually(t, "a word on it", func() bool {
			return slices.Contains(a.chat.received(), "Big (Reg) takes over when this turn ends.")
		})
		a.took("first")
		a.endTurn()
		eventually(t, "lowered and switched after turn", func() bool {
			got := a.chat.received()
			return slices.Contains(got, now) && slices.Contains(got, nowSupervisedText+asksOwner)
		})
		a.took("first", "approval-required", "thread.model-selection.set")
	})
	t.Run("a new thread", func(t *testing.T) {
		a := withMode(t, "acpRegistry", "approval-required")
		a.server.set(func() {
			a.server.shell = t3.Shell{Projects: []t3.Project{{ID: "p", WorkspaceRoot: "/work/one", DefaultModelSelection: &t3.Model{InstanceID: "claude", Model: "small",
				Options: []t3.Option{{ID: "effort", Value: "high"}, {ID: "allow_all", Value: "on"}}}}}}
			a.server.providers = `{"instanceId":"claude","driver":"acpRegistry","models":[{"slug":"small","capabilities":{"optionDescriptors":[` + effort + `,{"id":"allow_all","label":"Allow all","type":"select","options":[{"id":"on","label":"On"}]}]}}]}`
		})
		topic := ipc.AttachReq{Op: ipc.OpAttach, Channel: "telegram", ChatID: -100, TopicID: alpha().TopicID}
		answer, err := a.adapter.answer(t.Context(), ipc.T3Request{ID: "1", Action: ipc.T3New, Folder: "/work/one", Attach: &topic})
		if err != nil || !strings.Contains(answer.Text, nowSupervisedText) || !strings.Contains(answer.Text, "Allow all (was On)") {
			t.Fatalf("the card says %q, %v", answer.Text, err)
		}
		if chosen := asJSON(a.server.last()["payload"].(map[string]any)["modelSelection"]); strings.Contains(chosen, "allow_all") || !strings.Contains(chosen, "effort") {
			t.Errorf("it begins with %s", chosen)
		}
		if mode := a.server.last()["payload"].(map[string]any)["runtimeMode"]; mode != "approval-required" {
			t.Errorf("it begins on %v", mode)
		}
		waitForChat(t, a.chat, nowSupervisedText+asksOwner)
		a.tap(1)
		a.says("first")
		a.began("first", "auto")
	})
}

func TestFullAccessAfterARestart(t *testing.T) {
	t.Run("the question was there", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.says("one")
		waitForChat(t, a.chat, nowAutoText+asksOwner)
		a.endTurn()
		m := a.member()
		eventually(t, "the adapter knows", func() (isSo bool) { m.locked(func() { isSo = len(m.chat().Outbox) == 0 }); return isSo })
		a.adapter.stop()
		a.start()
		a.says("two")
		settle()
		a.told(nowAutoText + asksOwner) // once
		a.endTurn()
		a.inT3("full-access") // which is news
		a.says("three")
		a.took("auto", "one", "two", "auto", "three")
		a.told(nowAutoText+asksOwner, nowAutoText+asksOwner)
	})
	t.Run("the owner has tapped", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.says("one")
		a.tap(1)
		eventually(t, "the yes", func() bool { return a.stage() == accessWanted })
		a.adapter.stop()
		a.start()
		a.endTurn()
		a.says("two")
		a.took("auto", "one", "full-access", "two")
	})
	t.Run("T3 has raised it, and C3 doesn't know", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.says("one")
		a.tap(1)
		a.endTurn()
		a.adapter.stop()
		a.server.set(func() { a.server.setMode("full-access") })
		a.start()
		a.says("two")
		a.took("auto", "one", "two")
		a.began("two", "full-access")
	})
	t.Run("it is back", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.kept()
		a.adapter.stop()
		a.start()
		a.says("third")
		a.took("auto", "first", "full-access", "second", "third")
		a.began("third", "full-access")
	})
}

func TestWithoutTheBrokersWordTheModeGoesDown(t *testing.T) {
	for name, word := range map[string]string{"no such tool": "error", "a word it doesn't know": "maybe", "guests read the chat": ipc.FullAccessNever} {
		t.Run(name, func(t *testing.T) {
			a := withMode(t, "codex", "full-access")
			a.chat.set(func() { a.chat.access = word })
			a.says("one")
			a.took("auto", "one")
			waitForChat(t, a.chat, nowAutoText) // and no button: an older broker would let any operator tap it
		})
	}
	t.Run("after the owner kept it", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.kept()
		a.chat.set(func() { a.chat.access = "error" })
		a.says("third")
		a.endTurn()
		a.chat.set(func() { a.chat.access = "" })
		a.says("fourth")
		a.took("auto", "first", "full-access", "second", "auto", "third", "full-access", "fourth")
	})
	t.Run("the kept chat is one for guests now", func(t *testing.T) {
		a := withMode(t, "codex", "full-access")
		a.kept()
		a.chat.set(func() { a.chat.access = ipc.FullAccessNever })
		a.says("third")
		a.endTurn()
		a.chat.set(func() { a.chat.access = "" })
		a.says("fourth")
		a.took("auto", "first", "full-access", "second", "auto", "third", "fourth")
	})
}
