package main

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	fullAccess = `thread.runtime-mode-updated {"id":"thread:1","runtimeMode":"full-access","modelSelection":{"instanceId":"claude","model":"small"}}`
	heldBack   = "What was still waiting is held back, because "
	goesFirst  = ". It goes first when you write again."
	tooLong    = "This message is too long for T3, so the agent didn't get it."
)

// kinds are the types of the commands T3 took.
func (f *fakeT3) kinds() []string {
	kinds := []string{}
	for _, command := range f.taken() {
		kinds = append(kinds, command["type"].(string))
	}
	return kinds
}

// queue tells how the turns stand, each by a word from its message.
func (f *fakeT3) queue(words ...string) (stand []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, turn := range f.turns {
		for _, word := range words {
			if strings.Contains(turn.text, word) {
				state := turn.status
				if turn.isHeld {
					state = "held"
				}
				stand = append(stand, word+" "+state)
			}
		}
	}
	return stand
}

func waitForQueue(t *testing.T, server *fakeT3, words []string, want ...string) {
	t.Helper()
	eventually(t, strings.Join(want, ", "), func() bool { return slices.Equal(server.queue(words...), want) })
}

// Somebody can have changed the mode in T3 since C3 last heard of the thread.
func TestAMessageWaitsUntilC3KnowsTheThreadAsItIs(t *testing.T) {
	server, chat, adapter := chatting(t)
	server.goes(true, fullAccess)
	m := adapter.members[threadID]
	eventually(t, "C3 hears nothing of the thread", func() (isAway bool) { m.locked(func() { isAway = !m.isCurrent }); return isAway })
	before := len(server.kinds())
	chat.push(fromGuest(2, "rm -r build"))
	settle()
	settle()
	if kinds := server.kinds()[before:]; len(kinds) > 0 {
		t.Errorf("T3 took %q", kinds)
	}
	server.goes(false)
	waitForTexts(t, server, 2)
	if kinds := server.kinds()[before:]; !slices.Equal(kinds, []string{"thread.runtime-mode.set", "message.dispatch"}) {
		t.Errorf("then T3 took %q", kinds)
	}
}

func TestAMessageForAThreadThatT3StopsShowingIsKept(t *testing.T) {
	for _, lacksRight := range []bool{false, true} {
		server, chat, adapter := chatting(t)
		server.set(func() { server.unopened = &t3.CallError{Reason: "No.", LacksRight: lacksRight} })
		m := adapter.members[threadID]
		eventually(t, "C3 knows that T3 refuses", func() (isBlocked bool) { m.locked(func() { isBlocked = m.blocked != nil }); return isBlocked })
		chat.push(message(2, "two"))
		waitForChat(t, chat, "T3 can't open this thread: No. C3 tries again.")
		if len(server.texts()) != 1 || chat.queued() != 1 {
			t.Errorf("the agent has %q, %d wait", server.texts(), chat.queued())
		}
		server.set(func() { server.unopened = nil })
		waitForTexts(t, server, 2)
		waitForEmptyQueue(t, chat)
	}
}

// When T3 refuses a thread and then quits, the stale refusal reason is cleared so the chat hears that T3 is away,
// not the old refusal; and while T3 refuses, a typed answer to an open question hears why instead of waiting silently.
func TestRefusedThreadThenT3QuitsAndTypedAnswer(t *testing.T) {
	t.Run("typed answer hears refusal", func(t *testing.T) {
		server, chat, adapter := chatting(t)
		server.tell(askedAt(asks("a", 10, "["+backup+"]"), time.Now(), "run:1")...)
		eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
		server.set(func() { server.unopened = &t3.CallError{Reason: "No.", LacksRight: true} })
		m := adapter.members[threadID]
		eventually(t, "C3 knows that T3 refuses", func() (isBlocked bool) { m.locked(func() { isBlocked = m.blocked != nil }); return isBlocked })
		chat.push(writtenNext(2, "yes"))
		eventually(t, "refusal told", func() bool {
			return slices.Contains(chat.received(), "T3 can't open this thread: No. C3 tries again.")
		})
		server.set(func() { server.unopened = nil })
		eventually(t, "answer delivered", func() bool { return len(server.answers()) == 1 })
	})

	t.Run("refusal cleared when T3 quits", func(t *testing.T) {
		was := awayPatience
		awayPatience = 1
		t.Cleanup(func() { awayPatience = was })
		server, chat, adapter := chatting(t)
		server.set(func() { server.unopened = &t3.CallError{Reason: "No."} })
		m := adapter.members[threadID]
		eventually(t, "C3 knows that T3 refuses", func() (isBlocked bool) { m.locked(func() { isBlocked = m.blocked != nil }); return isBlocked })
		server.set(func() { server.unopened = nil; server.isDown = true })
		eventually(t, "stale refusal cleared", func() (isClear bool) { m.locked(func() { isClear = m.blocked == nil }); return isClear })
		chat.push(message(2, "two"))
		waitForChat(t, chat, "T3 isn't running, or C3 can't reach it. Your messages are kept.")
		for _, line := range chat.received() {
			if strings.Contains(line, "T3 can't open this thread") {
				t.Errorf("chat got stale refusal after T3 quit: %q", line)
			}
		}
	})
}

func TestNoMessageRunsWithFullAccess(t *testing.T) {
	chat, server := newFakeBroker(t), newFakeT3()
	tries := make(chan struct{}, 1000)
	server.refuses(func(command map[string]any) error {
		if command["type"] != "thread.runtime-mode.set" {
			return nil
		}
		tries <- struct{}{}
		return &t3.CallError{Reason: "Thread thread:1 has an active turn."}
	})
	server.tell(fullAccess, runIs("run:100", 100, "running", "typed:1"), `message.updated {"id":"typed:1","runId":"run:100","createdBy":"user"}`)
	adapter := startAdapter(t, server, t.TempDir())
	waitForThread(t, adapter, "full access", func(thread t3.Thread) bool { return thread.RuntimeMode == "full-access" })
	told := resultText(run(t.Context(), operators{toolsOf(t, adapter)}, "attach", map[string]any{"name": "alpha"}))
	if !strings.Contains(told, "before the first message") || strings.Contains(told, "C3 set it") {
		t.Errorf("T3 refused, and the agent is told %q", told)
	}
	chat.push(message(1, "rm -r build"))
	eventually(t, "several tries", func() bool { return len(tries) > 3 }) // one was the attach
	waiting := "This thread has full access, and T3 doesn't change that while it works. Your message goes in when it is done."
	waitForChat(t, chat, waiting)
	if len(server.texts()) != 0 || chat.queued() != 1 {
		t.Fatalf("the agent has %q, %d wait", server.texts(), chat.queued())
	}
	server.refuses(nil)
	server.tell(runIs("run:100", 100, "completed", "typed:1"))
	waitForTexts(t, server, 1)
	if kinds := server.kinds(); !slices.Equal(kinds, []string{"thread.runtime-mode.set", "message.dispatch"}) {
		t.Errorf("T3 took %q", kinds)
	}
	waitForChat(t, chat, waiting, nowAutoText+asksOwner)
}

func TestWhatT3HoldsBackIsToldAndGoesFirst(t *testing.T) {
	for name, test := range map[string]struct {
		cause func(server *fakeT3, chat *fakeBroker)
		lines []string
	}{
		"the chat stopped the turn": {func(_ *fakeT3, chat *fakeBroker) { chat.push(message(3, "/stop")) },
			[]string{"Stopped.", heldBack + "the turn was stopped" + goesFirst}},
		"the turn failed": {func(server *fakeT3, _ *fakeBroker) { server.set(func() { server.endTurn("failed", true) }) },
			[]string{"The turn failed: T3 gives no reason.", heldBack + "the turn before it failed" + goesFirst}},
		"T3 restarted": {func(server *fakeT3, _ *fakeBroker) {
			server.set(func() { server.isDown = true })
			settle()
			server.set(func() { server.isDown = false; server.endTurn("cancelled", true) })
		}, []string{heldBack + "T3 restarted" + goesFirst}},
	} {
		t.Run(name, func(t *testing.T) {
			words := []string{"first", "second"}
			server, chat, adapter := connectedChat(t)
			server.set(func() { server.hasQueue = true })
			chat.push(message(1, "first"))
			waitForQueue(t, server, words, "first running")
			chat.push(message(2, "/new second"))
			waitForQueue(t, server, words, "first running", "second queued")
			m := adapter.members[threadID]
			eventually(t, "the adapter knows both turns", func() (isSo bool) { // else a /stop doesn't know which one it stops
				m.locked(func() { isSo = m.runs["run:1"].Status == "running" && m.runs["run:2"].Status == "queued" })
				return isSo
			})
			test.cause(server, chat)
			waitForChat(t, chat, test.lines...) // and nothing starts by itself
			if stand := server.queue("second"); !slices.Equal(stand, []string{"second held"}) {
				t.Fatalf("T3 has %q", stand)
			}
			chat.push(message(4, "third"))
			waitForTexts(t, server, 3) // into the second's turn or behind it
			if kinds := server.kinds(); !slices.Equal(kinds[len(kinds)-2:], []string{"queue.resume", "message.dispatch"}) {
				t.Errorf("T3 took %q", kinds)
			}
			waitForQueue(t, server, words[1:2], "second running")
		})
	}
}

func TestAQueueThatT3KeepsHoldingIsTold(t *testing.T) {
	server, chat, _ := connectedChat(t)
	server.set(func() { server.hasQueue = true })
	server.refuses(func(command map[string]any) error {
		if command["type"] == "queue.resume" {
			return &t3.CallError{Reason: "Continue the limited thread before resuming its queue."}
		}
		return nil
	})
	chat.push(message(1, "first"))
	chat.push(message(2, "/new second"))
	waitForQueue(t, server, []string{"first", "second"}, "first running", "second queued")
	server.set(func() { server.endTurn("failed", true) })
	lines := []string{"The turn failed: T3 gives no reason.", heldBack + "the turn before it failed" + goesFirst}
	waitForChat(t, chat, lines...)
	chat.push(message(3, "third"))
	waitForTexts(t, server, 3)
	waitForChat(t, chat, append(lines, "T3 still holds back what was waiting: Continue the limited thread before resuming its queue.")...)
}

func TestWhatFollowsNewStaysBehindIt(t *testing.T) {
	server, chat, _ := connectedChat(t)
	server.set(func() { server.hasQueue = true })
	for i, text := range []string{"long work", "/new start over", "and use Go"} {
		chat.push(message(int64(i+1), text))
	}
	waitForQueue(t, server, []string{"long work", "start over", "use Go"}, "long work running", "start over queued", "use Go queued")
}

func TestARefusedMessageGoesInOnceItCan(t *testing.T) {
	server, chat, _ := connectedChat(t)
	server.refuses(func(map[string]any) error {
		return &t3.CallError{Reason: "The thread is still preparing its worktree."}
	})
	chat.push(message(1, "hello"))
	told := "T3 doesn't take your message: The thread is still preparing its worktree. C3 keeps it and tries again."
	waitForChat(t, chat, told)
	server.refuses(nil) // T3 stands by its old answers
	waitForTexts(t, server, 1)
	waitForEmptyQueue(t, chat)
	waitForChat(t, chat, told)
}

func TestARefusalForAMissingRightIsFinal(t *testing.T) {
	for name, test := range map[string]struct {
		mode, refused, text string // of the thread, and what C3 may not do
	}{
		"the message":        {"auto", "message.dispatch", "/logout"},
		"the mode before it": {"full-access", "thread.runtime-mode.set", "hello"},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := connectedChat(t)
			isIn := func(mode string) {
				server.tell(strings.Replace(fullAccess, "full-access", mode, 1))
				waitForThread(t, adapter, mode, func(thread t3.Thread) bool { return thread.RuntimeMode == mode })
			}
			isIn(test.mode)
			server.refuses(func(command map[string]any) error {
				if command["type"] == test.refused {
					return &t3.CallError{Reason: "The authenticated token is missing required scope: providers:manage.", LacksRight: true}
				}
				return nil
			})
			chat.push(message(1, test.text))
			told := "Your message was dropped, because C3 has no right to do that in T3: The authenticated token is missing required scope: providers:manage."
			waitForChat(t, chat, told)
			waitForEmptyQueue(t, chat)
			server.refuses(nil)
			isIn("auto")
			chat.push(message(2, "next"))
			waitForTexts(t, server, 1)
			waitForChat(t, chat, told)
			if got := server.texts()[0]; !strings.Contains(got, "next") {
				t.Errorf("the agent got %q", got)
			}
		})
	}
}

func TestStopPassesAMessageThatT3Refuses(t *testing.T) {
	for name, isBehind := range map[string]bool{"pushed": false, "in the broker's queue": true} {
		t.Run(name, func(t *testing.T) {
			chat, server := newFakeBroker(t), newFakeT3()
			server.refuses(func(command map[string]any) error {
				if command["type"] == "thread.stop" {
					return nil
				}
				return &t3.CallError{Reason: "Not now."}
			})
			if isBehind {
				chat.queue = []c3types.Inbound{message(1, "one"), message(2, "/stop")}
				newAdapter(t, server, t.TempDir())
			} else {
				startAdapter(t, server, t.TempDir())
				chat.push(message(1, "one"))
				eventually(t, "a refusal", func() bool { return len(chat.received()) > 0 })
				chat.push(message(2, "/stop"))
			}
			eventually(t, "the chat is told", func() bool {
				lines := chat.received()
				return len(lines) > 1 && slices.Equal(lines[len(lines)-2:], []string{"Stopped.", heldBack + "the turn was stopped" + goesFirst})
			})
			server.refuses(nil)
			eventually(t, "only the /stop leaves the queue", func() bool { return chat.queued() < 2 })
			settle()
			if len(server.texts()) != 0 || chat.queued() != 1 {
				t.Fatalf("nobody wrote again, and the agent got %q", server.texts())
			}
			chat.push(message(3, "three"))
			waitForEmptyQueue(t, chat)
			texts := strings.Join(server.texts(), "")
			if one := strings.Index(texts, "one"); one < 0 || one > strings.Index(texts, "three") {
				t.Errorf("the agent got %q", texts)
			}
			if stops := strings.Count(strings.Join(server.kinds(), " "), "thread.stop"); stops != 1 {
				t.Errorf("%d stops", stops)
			}
		})
	}
}

const noAnswer = "T3 gives no answer to your message. C3 keeps it and tries again."

// The stop comes while C3 still waits for T3's word on the message before it.
func TestStopPassesAMessageThatT3NeverAnswers(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	var tried []string
	server.refuses(func(command map[string]any) error {
		if tried = append(tried, command["type"].(string)); len(tried) > 1 {
			return nil
		}
		chat.push(message(2, "/stop"))
		m := adapter.members[threadID]
		eventually(t, "the stop has come", func() (hasCome bool) { m.locked(func() { hasCome = len(m.pushed) == 2 }); return hasCome })
		return t3.ErrSilent
	})
	chat.push(message(1, "one"))
	waitForChat(t, chat, "Stopped.", heldBack+"the turn was stopped"+goesFirst)
	server.set(func() {
		if !slices.Equal(tried, []string{"message.dispatch", "thread.stop"}) {
			t.Errorf("T3 was asked for %q", tried)
		}
	})
	chat.push(message(3, "three"))
	waitForEmptyQueue(t, chat)
	if texts := server.texts(); len(texts) != 2 || !strings.Contains(texts[0], "one") || !strings.Contains(texts[1], "three") {
		t.Errorf("the agent got %q", texts)
	}
}

func TestAMessageThatT3AnswersTooLateGoesInOnce(t *testing.T) {
	for name, test := range map[string]struct {
		hasIt bool
		lines []string
	}{
		"T3 has it":          {true, []string{}},
		"T3 doesn't have it": {false, []string{noAnswer}},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := connectedChat(t)
			m, tries := adapter.members[threadID], 0
			silent := func(command map[string]any) error {
				if tries++; tries > 1 {
					return nil
				}
				if test.hasIt {
					server.mu.Unlock() // so that the thread can show it
					defer server.mu.Lock()
					eventually(t, "the message is seen in the thread", func() (isSeen bool) {
						m.locked(func() { _, isSeen = m.messages[command["messageId"].(string)] })
						return isSeen
					})
				}
				return t3.ErrSilent
			}
			server.set(func() {
				if test.hasIt {
					server.after = silent
				} else {
					server.refuse = silent
				}
			})
			chat.push(message(1, "pay the invoice"))
			waitForEmptyQueue(t, chat)
			chat.push(message(2, "two"))
			waitForEmptyQueue(t, chat)
			waitForChat(t, chat, test.lines...)
			if texts := server.texts(); len(texts) != 2 || !strings.Contains(texts[0], "pay the invoice") || !strings.Contains(texts[1], "two") {
				t.Errorf("the agent got %q", texts)
			}
		})
	}
}

func TestLongMessages(t *testing.T) {
	long := strings.Repeat("word ", 9_000)
	longest := strings.Repeat("\U0001F3F9", 60_001) // T3 counts two for each
	for name, test := range map[string]struct {
		queue     []c3types.Inbound
		fileLimit int
		want      []string // in each message to the agent
		uploaded  []string
		lines     []string
	}{
		"several go in several parts": {queue: []c3types.Inbound{message(1, "one "+long), message(2, "two "+long), message(3, "three "+long)},
			want: []string{"two", "three"}},
		"one that is too long goes in as a file": {queue: []c3types.Inbound{message(1, longest), message(2, "two")}, fileLimit: 1 << 20,
			want: []string{"message.txt", "two"}, uploaded: []string{"message.txt text/plain"}},
		"or is told as too long": {queue: []c3types.Inbound{message(1, longest), message(2, "two")},
			want: []string{"two"}, lines: []string{tooLong}},
		"a command can't be a file": {queue: []c3types.Inbound{message(1, "/review "+longest), message(2, "two")}, fileLimit: 1 << 20,
			want: []string{"two"}, lines: []string{tooLong}},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat := newFakeT3(), newFakeBroker(t)
			chat.queue, server.fileLimit = test.queue, test.fileLimit
			startAdapter(t, server, t.TempDir())
			waitForEmptyQueue(t, chat)
			texts := waitForTexts(t, server, len(test.want))
			for i, want := range test.want {
				if len(texts) != len(test.want) || size(texts[i]) > textLimit || !strings.Contains(texts[i], want) {
					t.Fatalf("%d messages for the agent, %d has %d characters", len(texts), i, size(texts[i]))
				}
			}
			waitForChat(t, chat, test.lines...)
			if !slices.Equal(server.uploaded, test.uploaded) {
				t.Errorf("uploaded %q", server.uploaded)
			}
		})
	}
}

func TestALostAnswerWhileMoreComesDeliversOnce(t *testing.T) {
	server, chat := newFakeT3(), newFakeBroker(t)
	chat.queue = []c3types.Inbound{message(1, "pay the invoice"), message(2, "two")}
	isLost, shown := false, 0
	server.refuse = func(map[string]any) error { shown = len(server.events); return nil }
	server.after = func(command map[string]any) error {
		if isLost || command["type"] != "message.dispatch" {
			return nil
		}
		isLost, server.events = true, server.events[:shown] // so it can't be seen in the thread either
		chat.push(message(3, "three"))
		return t3.ErrLost
	}
	startAdapter(t, server, t.TempDir())
	waitForEmptyQueue(t, chat)
	if texts := strings.Join(waitForTexts(t, server, 2), ""); strings.Count(texts, "pay the invoice") != 1 || strings.Count(texts, "three") != 1 {
		t.Errorf("the agent got %q", texts)
	}
}

// A message can leave the broker's queue while T3 takes it in, by /drain or when the queue is full.
func TestAMessageThatMovesUpInTheQueueIsKept(t *testing.T) {
	server, chat := newFakeT3(), newFakeBroker(t)
	chat.queue = []c3types.Inbound{message(1, "one")}
	server.after = func(map[string]any) error {
		chat.set(func() { chat.queue = []c3types.Inbound{message(2, "two")} })
		server.after, server.refuse = nil, func(map[string]any) error { return t3.ErrDown }
		return nil
	}
	newAdapter(t, server, t.TempDir())
	waitForTexts(t, server, 1)
	settle()
	if chat.queued() != 1 {
		t.Error("the broker's queue let go of a message that T3 doesn't have")
	}
	server.refuses(nil)
	if texts := waitForTexts(t, server, 2); !strings.Contains(texts[1], "two") {
		t.Errorf("the agent got %q", texts)
	}
	waitForEmptyQueue(t, chat)
}

func TestABrokerThatNamesNoMessagesIsToldAboutOnce(t *testing.T) {
	server, chat := newFakeT3(), newFakeBroker(t)
	chat.queue, chat.isOld = []c3types.Inbound{message(1, "one")}, true
	newAdapter(t, server, t.TempDir())
	const told = "C3's broker is older than its adapter for T3, so your messages wait. Run `c3-broker restart`."
	waitForChat(t, chat, told)
	settle()
	settle()
	waitForChat(t, chat, told)
}

// C3 starts again after a /stop with a long queue. What was written after it is not among the first 50.
func TestAWordFarBehindAStopLetsAllGo(t *testing.T) {
	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	for id := range int64(60) {
		chat.queue = append(chat.queue, message(id+1, fmt.Sprintf("word%d.", id+1)))
	}
	store, err := openStore(folder)
	if err != nil {
		t.Fatal(err)
	}
	chatOf := newChatState(routeID(alpha()))
	chatOf.StoppedAt = 55
	store.thread(threadID).Chats = []*chatState{chatOf}
	if err := store.save(); err != nil {
		t.Fatal(err)
	}
	newAdapter(t, server, folder)
	waitForEmptyQueue(t, chat)
	texts := strings.Join(server.texts(), "")
	for id := range 60 {
		if word := fmt.Sprintf("word%d.", id+1); strings.Count(texts, word) != 1 {
			t.Fatalf("%s came %d times", word, strings.Count(texts, word))
		}
	}
}

// Its disk is full, say. C3 hears nothing of that, and must not ask without a pause.
func TestABrokerThatCannotTakeIsLeftInPeace(t *testing.T) {
	server, chat := newFakeT3(), newFakeBroker(t)
	chat.queue, chat.isFull = []c3types.Inbound{message(1, "one")}, true
	m := newAdapter(t, server, t.TempDir()).members[threadID]
	begun, takes := time.Now(), 0
	eventually(t, "it tries again", func() bool { chat.set(func() { takes = chat.takes }); return takes > 1 })
	time.Sleep(300 * time.Millisecond)
	chat.set(func() { takes, chat.isFull = chat.takes, false })
	if most := int(time.Since(begun)/m.delay) + 5; takes > most {
		t.Errorf("%d takes, want at most %d", takes, most)
	}
	waitForEmptyQueue(t, chat)
	if texts := server.texts(); len(texts) != 1 {
		t.Errorf("the agent got %q", texts)
	}
}

// As when C3 starts long before T3. C3 remembers only the last 200 that it handed over.
func TestALongQueueThatWasPushedAsWellComesOnce(t *testing.T) {
	server, chat := newFakeT3(), newFakeBroker(t)
	server.isDown = true
	m := newAdapter(t, server, t.TempDir()).members[threadID]
	eventually(t, "the topic is back", func() bool { return m.topic() == "alpha" })
	const count = 260
	for id := range int64(count) {
		chat.push(message(id+1, fmt.Sprintf("word%d.", id+1)))
	}
	eventually(t, "all are pushed", func() (areAll bool) { m.locked(func() { areAll = len(m.pushed) == count }); return areAll })
	server.set(func() { server.isDown = false })
	waitForEmptyQueue(t, chat)
	eventually(t, "nothing waits", func() (isDone bool) { m.locked(func() { isDone = len(m.pushed) == 0 }); return isDone })
	texts := strings.Join(server.texts(), "")
	for id := range count {
		if word := fmt.Sprintf("word%d.", id+1); strings.Count(texts, word) != 1 {
			t.Fatalf("%s came %d times", word, strings.Count(texts, word))
		}
	}
}

// T3 can report an error for a command that it has carried out.
func TestAnErrorAfterTheMessageWasTakenDeliversOnce(t *testing.T) {
	server, chat, _ := connectedChat(t)
	isFirst := true
	server.set(func() {
		server.after = func(map[string]any) error {
			if !isFirst {
				return nil
			}
			isFirst = false
			return &t3.CallError{Reason: "The result could not be read."}
		}
	})
	chat.push(message(1, "pay the invoice"))
	waitForEmptyQueue(t, chat)
	waitForChat(t, chat)
	if texts := server.texts(); len(texts) != 1 {
		t.Errorf("the agent got %q", texts)
	}
}

func TestT3BeingAwayIsToldOnce(t *testing.T) {
	server, chat, _ := connectedChat(t)
	server.refuses(func(map[string]any) error { return t3.ErrDown })
	server.set(func() { server.isDown = true })
	chat.push(message(1, "hello?"))
	chat.push(message(2, "anybody?"))
	away := "T3 isn't running, or C3 can't reach it. Your messages are kept."
	waitForChat(t, chat, away)
	server.refuses(nil)
	server.set(func() { server.isDown = false })
	waitForTexts(t, server, 2)
	waitForChat(t, chat, away)
}

func TestAnAnswerInParts(t *testing.T) {
	m, folder := aMember(t), folderWith(t, "a", "b", "c")
	m.server.(*fakeT3).folder = folder
	m.Chats = []*chatState{newChatState(routeID(alpha()))}
	play(t, m.conversation, made(runIs("run:1", 1, "running", "typed"), `message.updated {"id":"typed","runId":"run:1","createdBy":"user"}`))
	path := func(name string) []string { return []string{filepath.Join(folder, name)} }
	whole := outgoing{Text: "x", Images: slices.Concat(path("a"), path("b")), Files: path("c"), IsShared: true, ForGuests: "g", Run: "run:1", For: []string{"r"}, IsTrying: true}
	words, a := whole, outgoing{IsShared: true, Run: "run:1", For: []string{"r"}}
	words.Images, words.Files, words.IsTrying = nil, nil, false
	b, c := a, a
	a.Images, b.Images, c.Files = path("a"), path("b"), path("c")
	silent, first := whole, a
	silent.Text, first.ForGuests = "", "g" // somebody has to tell them
	for name, test := range map[string]struct {
		line outgoing
		want []outgoing
	}{
		"words and files": {whole, []outgoing{words, a, b, c}},
		"files alone":     {silent, []outgoing{first, b, c}},
		"words alone":     {words, []outgoing{words}},
	} {
		if got, _ := m.partsOf(m.chat(), test.line); !reflect.DeepEqual(got, test.want) {
			t.Errorf("%s: %+v, want %+v", name, got, test.want)
		}
	}
}

// Each file goes by itself, after the words, so one that fails costs neither them nor another file.
func TestAFileThatFailsCostsNoOther(t *testing.T) {
	server, chat, _ := connectedChat(t)
	names := []string{"a.png", "b.png", "c.pdf", "d.pdf"}
	folder := folderWith(t, names...)
	server.set(func() { server.folder = folder })
	link := func(name string) string {
		mark := map[string]string{".png": "![a]", ".pdf": "[📎 " + name + "]"}[filepath.Ext(name)]
		return mark + "(" + filepath.Join(folder, name) + ")"
	}
	const words, tooLarge = "All:\n📎 c.pdf\n📎 d.pdf", "send failed: telegram: media file too large: x"
	var want []string
	for i, test := range []struct {
		words          string
		names          []string
		failOn, reason string
		line           string // in its place
	}{
		{"All:\n", names, "", "", ""},
		{"All:\n", names, "a.png", "send failed: telegram: send photo: Bad Request: PHOTO_INVALID_DIMENSIONS", "(Could not be sent: a.png)"},
		{"All:\n", names, "b.png", tooLarge, "(Too large for the chat: b.png)"},
		{"All:\n", names, "d.pdf", "nothing was sent: x can't be opened: gone", "(Could not be sent: d.pdf)"},
		{"All:\n", names, "c.pdf", "send failed: telegram: broken pipe", inDoubt},
		{"All:\n", names, "", "partial send: sent 1 of 2; part 2 failed: Bad Request", "The rest of this answer didn't arrive; it is in T3."},
		{"", names[:2], "a.png", tooLarge, "(Too large for the chat: a.png)"},
		{"", names[:1], "a.png", tooLarge, "(Too large for the chat: a.png)"},
	} {
		chat.push(message(int64(i+1), "go"))
		waitForTexts(t, server, i+1)
		chat.set(func() { chat.fail, chat.failOn = test.reason, test.failOn })
		answer := test.words
		if test.words != "" {
			want = append(want, words)
			if test.reason != "" && test.failOn == "" {
				want[len(want)-1] = test.line
			}
		}
		for _, name := range test.names {
			answer += link(name) + "\n"
			kind := map[string]string{".png": "photo", ".pdf": "file"}[filepath.Ext(name)]
			line := fmt.Sprint(" ", []any{map[string]any{"inside": folder, "kind": kind, "path": filepath.Join(folder, name)}})
			if name == test.failOn {
				line = test.line
			}
			want = append(want, line)
		}
		server.answer(answer)
		waitForChat(t, chat, want...)
	}
}

// withFileToSend is the state of a C3 that ended before an answer with a file had gone.
func withFileToSend(t *testing.T) (stateDir, folder, file string) {
	t.Helper()
	stateDir, folder = t.TempDir(), folderWith(t, "a.pdf")
	file = filepath.Join(folder, "a.pdf")
	s, err := openStore(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	thread, topic := s.thread(threadID), newChatState(routeID(alpha()))
	topic.Outbox = []outgoing{{Text: "Here:\n📎 a.pdf", Files: []string{file}, Run: "run:1"}, {Text: "Bye."}}
	thread.Folder, thread.Sequence, thread.Chats = folder, 10, []*chatState{topic}
	if err := s.save(); err != nil {
		t.Fatal(err)
	}
	return stateDir, folder, file
}

// T3 never says whose turn it was then.
func TestAFileOfADeletedThreadHoldsNothingUp(t *testing.T) {
	stateDir, _, _ := withFileToSend(t)
	server, chat := newFakeT3(), newFakeBroker(t)
	server.isGone = true
	newAdapter(t, server, stateDir)
	waitForChat(t, chat, "Here:\n📎 a.pdf\n("+notOwn+": a.pdf)", "Bye.", "This T3 thread was deleted. `/t3` picks another.")
}

// The broker knows of guests before C3's part in T3 does, and the answer can have waited.
func TestAFileWaitsForWhoseTurnItWas(t *testing.T) {
	stateDir, folder, file := withFileToSend(t)
	server, chat := newFakeT3(), newFakeBroker(t)
	message := messagePrefix + "1" + chatMark(routeID(alpha()))
	server.set(func() {
		server.folder, server.isDown = folder, true // as after a restart of both
		server.add(runIs("run:1", 1, "completed", message), fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user"}`, message))
	})
	newAdapter(t, server, stateDir)
	settle()
	if sent := chat.received(); len(sent) > 0 {
		t.Errorf("before T3 is there: %q", sent)
	}
	server.set(func() { server.isDown = false })
	waitForChat(t, chat, "Here:\n📎 a.pdf", fmt.Sprint(" ", []any{map[string]any{"inside": folder, "kind": "file", "path": file}}), "Bye.")
}

func TestAFileForAChatThatHasGuestsByNow(t *testing.T) {
	server, chat, _ := connectedChat(t)
	folder := folderWith(t, "a.png", "b.pdf")
	server.set(func() { server.folder = folder })
	chat.push(message(1, "go"))
	waitForTexts(t, server, 1)
	chat.set(func() { chat.isGuests = true })
	server.answer("Here:\n![a](" + filepath.Join(folder, "a.png") + ")\n[📎 b.pdf](" + filepath.Join(folder, "b.pdf") + ")")
	waitForChat(t, chat, "Here:\n📎 b.pdf", "("+notOwn+": a.png)", "("+notOwn+": b.pdf)")
}

func TestTheLineAboutADoubtIsSentAgain(t *testing.T) {
	server, chat, _ := connectedChat(t)
	chat.push(message(1, "hello"))
	waitForTexts(t, server, 1)
	chat.set(func() { chat.fail, chat.fails = "send failed: context deadline exceeded", 3 })
	server.answer("42")
	waitForChat(t, chat, inDoubt)
}

func TestAThreadDeletedWhileC3WasAwayGivesItsTopicBack(t *testing.T) {
	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	first := startAdapter(t, server, folder)
	eventually(t, "a saved state", func() bool {
		store, err := openStore(folder)
		return err == nil && store.threads[threadID] != nil && store.threads[threadID].Sequence > 0
	})
	first.stop()
	server.isGone = true
	chat.queue = []c3types.Inbound{message(1, "hello?")}
	second := newAdapter(t, server, folder)
	waitForChat(t, chat, "This T3 thread was deleted. `/t3` picks another.")
	eventually(t, "the topic is free", func() (isFree bool) { chat.set(func() { isFree = chat.isFree }); return isFree })
	eventually(t, "C3 forgot the thread", func() bool { second.mu.Lock(); defer second.mu.Unlock(); return len(second.members) == 0 })
}

func TestAMessageDuringAReplyIsNotAnsweredByIt(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	chat.push(message(1, "first"))
	waitForEmptyQueue(t, chat)
	accepted := toolsOf(t, adapter).Replying(routeID(alpha()), true)
	chat.push(message(2, "second"))
	waitForEmptyQueue(t, chat)
	if err := accepted(); err != nil {
		t.Fatal(err)
	}
	m := adapter.members[threadID]
	m.locked(func() {
		if m.chat().Pending != server.last()["messageId"] {
			t.Errorf("%q waits for an answer", m.chat().Pending)
		}
	})
}

func TestConnectingEndsWithoutTheBroker(t *testing.T) {
	chat := newFakeBroker(t)
	chat.isMute = true
	store, err := openStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	r := newRunner(context.Background(), newFakeT3(), store)
	r.limit = 20 * time.Millisecond
	if _, err := r.connect(threadID); err == nil || !strings.Contains(err.Error(), "too long to answer") {
		t.Errorf("connect ended with %v", err)
	}
}

func TestAThreadThatNobodyNeedsIsLetGo(t *testing.T) {
	_, _, adapter := connectedChat(t)
	m := adapter.members[threadID]
	isServed := func() bool { adapter.mu.Lock(); defer adapter.mu.Unlock(); return len(adapter.members) > 0 }
	m.locked(func() { m.lastUsed = time.Now().Add(-2 * time.Hour) })
	settle()
	if !isServed() {
		t.Fatal("it has a topic")
	}
	m.setRoute(nil, nil)
	eventually(t, "it is let go", func() bool { return !isServed() })
}
