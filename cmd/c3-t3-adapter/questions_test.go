package main

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

// askedAt gives the request in asks' events the time at which T3 made it, and moves them to a run.
func askedAt(events []string, at time.Time, run string) []string {
	var dated []string
	for _, event := range events {
		event = strings.Replace(event, `"kind":"user_input",`, `"kind":"user_input","createdAt":"`+at.UTC().Format(time.RFC3339Nano)+`",`, 1)
		dated = append(dated, strings.ReplaceAll(event, "run:1", run))
	}
	return dated
}

func writtenAt(id int64, text string, at time.Time) (in c3types.Inbound) {
	in = message(id, text)
	in.Timestamp = at
	return in
}

// heldForFullAccess is a thread with full access at work, whose chat has written something that waits in C3.
func heldForFullAccess(t *testing.T) (*fakeT3, *fakeBroker) {
	t.Helper()
	server, chat, adapter := connectedChat(t)
	server.waitsForAnswers()
	usual := server.refuse
	server.refuses(func(command map[string]any) error {
		if command["type"] == "thread.runtime-mode.set" {
			return &t3.CallError{Reason: "The thread is at work."}
		}
		return usual(command)
	})
	begin, _ := deskRun()
	server.tell(append(begin, fullAccess)...)
	waitForThread(t, adapter, "full access", func(thread t3.Thread) bool { return thread.RuntimeMode == "full-access" })
	chat.push(writtenAt(1, "after that, delete the old backups", time.Now().Add(-time.Minute)))
	eventually(t, "it waits", func() bool { return len(chat.received()) == 1 })
	time.Sleep(500 * time.Millisecond) // C3 looks again after 1, 2, 4 ... 60 seconds; here it is 2 to 120 ms
	return server, chat
}

const backup = `{"id":"b","question":"Make a backup first?","options":[{"label":"Yes"},{"label":"No"}]}`
const remove = `{"id":"d","question":"Delete the old database?","options":[{"label":"Yes"},{"label":"No"}]}`

// An old message waits as a question comes: the chat hears nothing about it when the question is answered.
func TestAnAnswerThatWasTakenIsNotCalledPassedOver(t *testing.T) {
	server, chat := heldForFullAccess(t)
	server.tell(askedAt(asks("a", 10, "["+backup+","+remove+"]"), time.Now(), "run:100")...)
	eventually(t, "the card", func() bool { return len(chat.received()) >= 2 })
	chat.push(writtenAt(2, "yes", time.Now()))
	eventually(t, "the second card", func() bool { return strings.Contains(strings.Join(chat.received(), ""), "Delete the old") })
	settle()
	settle()
	if got := chat.received(); slices.Contains(got, passedText) {
		t.Errorf("the chat reads %q", got[1:])
	}
}

// This computer's clock is 20 seconds ahead of Telegram's: what is written in the first seconds after a question
// counts as older. The second time the chat hears nothing, though it did what C3 asked.
func TestAnAnswerWithAClockThatIsAheadIsToldEachTime(t *testing.T) {
	server, chat, _ := chatting(t)
	telegram := time.Now()
	server.tell(askedAt(asks("a", 10, "["+backup+"]"), telegram.Add(20*time.Second), "run:1")...)
	eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
	chat.push(writtenAt(2, "yes", telegram.Add(6*time.Second)))
	waitForEmptyQueue(t, chat)
	settle()
	first := len(chat.received())
	chat.push(writtenAt(3, "yes", telegram.Add(12*time.Second)))
	waitForEmptyQueue(t, chat)
	settle()
	settle()
	if len(server.answers()) == 0 && len(chat.received()) == first {
		t.Errorf("neither answer was taken, and the chat hears nothing of the second: %q", chat.received())
	}
}

// The rule by time alone: the message comes to the adapter only after the question, as a voice note
// does whose words took a while, or what waited in the broker's queue.
func TestAVoiceNoteSpokenBeforeTheQuestionIsNoAnswer(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(askedAt(asks("a", 10, "["+remove+"]"), time.Now(), "run:1")...)
	eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
	chat.push(writtenAt(2, "yes, go ahead", time.Now().Add(-20*time.Second)))
	waitForEmptyQueue(t, chat)
	settle()
	if got := server.answers(); len(got) > 0 {
		t.Errorf("T3 got %q", got)
	}
}

// Telegram can't be reached for five minutes and more. The card is given up; docs/USAGE.md still promises that writing
// something else declines the approval.
func TestAMessageDeclinesAnApprovalWhoseCardWasGivenUp(t *testing.T) {
	server, chat, adapter := chatting(t)
	m := adapter.members[threadID]
	server.tell(asksFor("a", 10, "git push")...)
	for try := 1; try <= mostTries; try++ {
		eventually(t, "the card", func() (isPosted bool) {
			m.locked(func() { isPosted = len(m.posted) == 1 })
			return isPosted && len(chat.received()) > 0
		})
		chat.set(func() {
			_ = chat.conn.WriteJSON(ipc.PermissionVerdictMsg{Op: ipc.OpPermissionVerdict, RequestID: chat.cards[0], Behavior: ipc.PermissionUnsent})
		})
		eventually(t, "it is noted", func() (isNoted bool) {
			m.locked(func() { isNoted = len(m.unsent) == 1 && slices.Max(mapsValues(m.unsent)) == try })
			return isNoted
		})
	}
	eventually(t, "the word on it", func() bool { return strings.Contains(strings.Join(chat.received(), ""), "can't be sent") })
	cards := len(chat.received())
	settle()
	settle()
	if got := chat.received(); len(got) != cards {
		t.Errorf("it goes on: %q", got[cards:])
	}
	chat.push(message(2, "do something else"))
	waitForTexts(t, server, 2)
	settle()
	if got := server.answers(); len(got) != 1 {
		t.Errorf("T3 got %q for the approval, and the message can't go into the turn before", got)
	}
}

// As TestAQuestionFromTheDeskStaysThere, "made a guest group later", with a question that has no options.
func TestAPlainQuestionThatGuestsMustNotReadIsToldToTheOwner(t *testing.T) {
	server, chat, _ := connectedChat(t)
	chat.set(func() { chat.isGuests = true })
	begin, _ := deskRun()
	server.tell(append(begin, askedAt(asks("a", 10, "["+name+"]"), time.Now(), "run:100")...)...)
	time.Sleep(300 * time.Millisecond)
	if got := chat.received(); len(got) > 0 {
		t.Errorf("the guests read %q", got)
	}
	if got := ownersOf(chat); len(got) == 0 {
		t.Error("nobody hears that the agent waits")
	}
}

// Two voice notes, one right after the other, both spoken when the chat showed only the first question of a form. The
// second gets its words when the second question is there, which nobody had seen as it was spoken.
func TestWhatWasWrittenBeforeTheSecondQuestionIsNoAnswerToIt(t *testing.T) {
	server, chat, _ := chatting(t)
	asked := time.Now().Add(-time.Minute)
	server.tell(askedAt(asks("a", 10, "["+backup+","+remove+"]"), asked, "run:1")...)
	eventually(t, "the first card", func() bool { return len(chat.received()) == 1 })
	chat.push(writtenAt(2, "yes", asked.Add(40*time.Second)))
	eventually(t, "the second card", func() bool { return len(chat.received()) == 2 })
	chat.push(writtenAt(3, "yes, please do that", asked.Add(45*time.Second)))
	waitForEmptyQueue(t, chat)
	settle()
	settle()
	if got := server.answers(); len(got) > 0 {
		t.Errorf("a message from 15 seconds before %q came is T3's answer to it: %q", "Delete the old database?", got)
	}
}

// The same without voice: the chat wrote both while T3 couldn't be heard.
func TestTwoMessagesThatWaitedAnswerOneQuestion(t *testing.T) {
	server, chat, _ := chatting(t)
	asked := time.Now().Add(-time.Minute)
	server.tell(askedAt(asks("a", 10, "["+backup+","+remove+"]"), asked, "run:1")...)
	eventually(t, "the first card", func() bool { return len(chat.received()) == 1 })
	server.goes(true)
	settle()
	chat.push(writtenAt(2, "yes", asked.Add(20*time.Second)))
	chat.push(writtenAt(3, "and then the invoice page", asked.Add(40*time.Second)))
	settle()
	server.goes(false)
	waitForEmptyQueue(t, chat)
	settle()
	settle()
	if got := server.answers(); len(got) > 0 {
		t.Errorf("T3 got %q", got)
	}
}

// `ask` in a turn that somebody typed into, in a group that got its guests after the attach.
func TestAnAskInATurnTypedIntoAtTheDesk(t *testing.T) {
	server, chat, adapter := chatting(t)
	chat.set(func() { chat.isGuests = true })
	thread := toolsOf(t, adapter)
	server.tell(`message.updated {"id":"typed:1","runId":"run:1","createdBy":"user","text":"what may it cost?"}`)
	eventually(t, "the typed line", thread.IsShared)
	result := run(t.Context(), thread, "ask", map[string]any{"question": "Is 90,000 all right?", "options": []any{"Yes", "No"}})
	if got := chat.received(); !result.IsError || len(got) > 0 {
		t.Errorf("the guests read %q; the agent hears %q", got, resultText(result))
	}
}

func mapsValues(counts map[string]int) (values []int) {
	for _, count := range counts {
		values = append(values, count)
	}
	return values
}
