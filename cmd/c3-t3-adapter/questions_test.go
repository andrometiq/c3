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

// writtenNext is written after what the chat shows now: nobody answers within the same second.
func writtenNext(id int64, text string) c3types.Inbound {
	return writtenAt(id, text, time.Now().Add(time.Second))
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
	chat.push(writtenNext(2, "yes"))
	eventually(t, "the second card", func() bool { return strings.Contains(strings.Join(chat.received(), ""), "Delete the old") })
	settle()
	settle()
	if got := chat.received(); strings.Contains(strings.Join(got, "\n"), passedText) {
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
			m.locked(func() { isPosted = len(m.chat().posted) == 1 })
			return isPosted && len(chat.received()) > 0
		})
		chat.set(func() {
			_ = chat.conn.WriteJSON(ipc.PermissionVerdictMsg{Op: ipc.OpPermissionVerdict, RequestID: chat.cards[0], Behavior: ipc.PermissionUnsent})
		})
		eventually(t, "it is noted", func() (isNoted bool) {
			m.locked(func() { isNoted = len(m.chat().unsent) == 1 && slices.Max(mapsValues(m.chat().unsent)) == try })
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
	chat.push(message(2, "/now do something else"))
	waitForTexts(t, server, 2)
	settle()
	if got := server.answers(); len(got) != 1 {
		t.Errorf("T3 got %q for the approval, and the message can't go into the turn before", got)
	}
}

// The broker shows no call that holds one of C3's own keys.
func TestACardThatWouldShowAKeyIsToldInWords(t *testing.T) {
	refused := func(chat *fakeBroker) {
		chat.set(func() {
			_ = chat.conn.WriteJSON(ipc.PermissionVerdictMsg{Op: ipc.OpPermissionVerdict, RequestID: chat.cards[0], Behavior: ipc.PermissionRefused})
		})
	}
	server, chat, _ := chatting(t)
	server.tell(asksFor("a", 10, "curl")...)
	expect(t, server, chat, []string{"run this command: curl"}, []string{})
	refused(chat)
	expect(t, server, chat, []string{"run this command: curl", keyText}, []string{})
	chat.push(message(2, "/now leave it"))
	expect(t, server, chat, []string{"run this command: curl", keyText}, []string{"a decline" + wroteInstead})

	server, chat, _ = chatting(t)
	server.tell(blockedAt("a", 10, "curl", time.Now()))
	expect(t, server, chat, []string{"Blocked by Claude's own check: curl"}, []string{})
	refused(chat)
	expect(t, server, chat, []string{"Blocked by Claude's own check: curl", blockedText}, []string{})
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
	chat.push(writtenNext(2, "yes"))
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
	chat.push(writtenNext(2, "yes"))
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
	eventually(t, "the typed line", func() bool { return thread.Talk().Chats[0].IsShared })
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

const third = `{"id":"p","question":"Push it?","options":[{"label":"Yes"},{"label":"No"}]}`

// Two voice notes in a row, as in TestWhatWasWrittenBeforeTheSecondQuestionIsNoAnswerToIt, but the first gets its
// words after a few seconds, as usual, and not after 20. The second was sent 2 seconds before that.
func TestTwoVoiceNotesAFewSecondsApart(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(askedAt(asks("a", 10, "["+backup+","+remove+"]"), time.Now().Add(-time.Minute), "run:1")...)
	eventually(t, "the first card", func() bool { return len(chat.received()) == 1 })
	chat.push(writtenNext(2, "yes"))
	eventually(t, "the second card", func() bool { return len(chat.received()) == 2 })
	chat.push(writtenAt(3, "yes, please do that", time.Now().Add(-2*time.Second)))
	waitForEmptyQueue(t, chat)
	settle()
	settle()
	if got := server.answers(); len(got) > 0 {
		t.Errorf("a message from 2 seconds before %q came is T3's answer to it: %q", "Delete the old database?", got)
	}
}

// The broker keeps a text for 1.5 seconds. A tap in that time overtakes it.
func TestATapOvertakesAText(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(askedAt(asks("a", 10, "["+backup+","+remove+"]"), time.Now().Add(-time.Minute), "run:1")...)
	eventually(t, "the first card", func() bool { return len(chat.received()) == 1 })
	written := time.Now().Add(-1200 * time.Millisecond)
	chat.tapOn(1, "Yes")
	eventually(t, "the second card", func() bool { return len(chat.received()) == 2 })
	chat.push(writtenAt(3, "and then the invoice page", written))
	waitForEmptyQueue(t, chat)
	settle()
	settle()
	if got := server.answers(); len(got) > 0 {
		t.Errorf("T3 got %q", got)
	}
}

// C3 starts again in the middle of a form; a message from before the second question still waits in the broker's queue.
func TestARestartInTheMiddleOfAForm(t *testing.T) {
	server, chat := newFakeT3(), newFakeBroker(t)
	folder := t.TempDir()
	adapter := startAdapter(t, server, folder)
	server.waitsForAnswers()
	chat.push(message(1, "work"))
	waitForTexts(t, server, 1)
	asked := time.Now().Add(-time.Minute)
	server.tell(askedAt(asks("a", 10, "["+backup+","+remove+"]"), asked, "run:1")...)
	eventually(t, "the first card", func() bool { return len(chat.received()) == 1 })
	chat.push(writtenNext(2, "yes"))
	eventually(t, "the second card", func() bool { return len(chat.received()) == 2 })
	adapter.stop()
	chat.set(func() {
		chat.queue = append(chat.queue, writtenAt(3, "yes, please do that", asked.Add(25*time.Second)))
	})
	startAdapter(t, server, folder)
	waitForEmptyQueue(t, chat)
	settle()
	settle()
	if got := server.answers(); len(got) > 0 {
		t.Errorf("T3 got %q", got)
	}
}

func moveTo(t *testing.T, chat *fakeBroker, adapter *adapter, waiting ...string) ipc.RouteRef {
	t.Helper()
	topic := int64(9)
	other := ipc.RouteRef{Channel: "telegram", ChatID: -200, TopicID: &topic, Name: "other"}
	chat.set(func() {
		chat.moved, chat.queue = &other, nil
		for i, text := range waiting {
			in := writtenAt(int64(50+i), text, time.Now().Add(-10*time.Second))
			in.ChatID, in.TopicID = other.ChatID, other.TopicID
			chat.queue = append(chat.queue, in)
		}
	})
	if _, err := adapter.attach(t.Context(), threadID, &ipc.AttachReq{Op: ipc.OpAttach, Channel: "telegram", ChatID: -200, TopicID: &topic}); err != nil {
		t.Fatal(err)
	}
	return other
}

// The question has been open for a minute in the old topic; the new one has a message from 10 seconds ago, when nothing
// was asked there.
func TestWhatWaitedInTheNewChatIsNoAnswer(t *testing.T) {
	server, chat, adapter := chatting(t)
	server.tell(askedAt(asks("a", 10, "["+remove+"]"), time.Now().Add(-time.Minute), "run:1")...)
	eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
	moveTo(t, chat, adapter, "yes, go on with the invoice page")
	waitForEmptyQueue(t, chat)
	settle()
	settle()
	if got := server.answers(); len(got) > 0 {
		t.Errorf("T3 got %q; the chat %q", got, chat.received())
	}
}

// The same in the middle of a form.
func TestAMoveInTheMiddleOfAForm(t *testing.T) {
	server, chat, adapter := chatting(t)
	server.tell(askedAt(asks("a", 10, "["+backup+","+remove+"]"), time.Now().Add(-time.Minute), "run:1")...)
	eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
	chat.push(writtenNext(2, "yes"))
	eventually(t, "the second card", func() bool { return len(chat.received()) == 2 })
	moveTo(t, chat, adapter)
	eventually(t, "the first card again", func() bool { return len(chat.received()) == 3 })
	if got := server.answers(); len(got) > 0 {
		t.Errorf("T3 got %q", got)
	}
}

// The answer has a file, and while C3 fetches it the thread gets another chat. That one is asked for itself.
func TestAnAnswerFromTheFormerChatIsNotTheNextOnes(t *testing.T) {
	server, chat, adapter := chatting(t)
	server.tell(askedAt(asks("a", 10, "["+remove+"]"), time.Now().Add(-time.Minute), "run:1")...)
	eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
	isDue := make(chan struct{})
	chat.set(func() { chat.slowFile = isDue })
	in := writtenNext(2, "as in the picture")
	in.Attachments = []c3types.Attachment{{Kind: "photo", FileID: "f1"}}
	chat.push(in)
	settle()
	moveTo(t, chat, adapter)
	eventually(t, "the card in the next chat", func() bool { return len(chat.received()) == 2 })
	close(isDue)
	eventually(t, "the file comes", func() (isThere bool) { chat.set(func() { isThere = chat.slowFile == nil }); return isThere })
	settle()
	settle()
	if got := server.answers(); len(got) > 0 {
		t.Errorf("T3 got %q", got)
	}
}

// What was told in words gets no card later, even when T3 tells more of it.
func TestABlockedCommandToldInWordsStaysSo(t *testing.T) {
	server, chat, _ := connectedChat(t)
	chat.push(message(1, "clean up"))
	waitForTexts(t, server, 1)
	whole := blockedAt("a", 10, "rm -rf build", time.Now())
	server.tell(strings.Replace(whole, `"input":"rm -rf build"`, `"input":null`, 1))
	waitForChat(t, chat, blockedText)
	server.tell(whole)
	settle()
	settle()
	waitForChat(t, chat, blockedText)
}

// T3 refused what the former chat decided, and still waits. The next chat decides anew: the old card said "not run".
func TestTheNextChatDecidesWhatT3Refused(t *testing.T) {
	server, chat, adapter := chatting(t)
	server.tell(asksFor("a", 10, "git push")...)
	eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
	server.before(func(bool) error { return &t3.CallError{Reason: "no"} })
	chat.tapOn(1, "allow")
	count := func(text string, times int) func() bool {
		return func() bool { return strings.Count(strings.Join(chat.received(), "\n"), text) == times }
	}
	eventually(t, "it is told", count("Give it in T3.", 1))
	moveTo(t, chat, adapter)
	eventually(t, "the next chat has the card", count("run this command: git push", 2))
	settle()
	if got := server.answers(); len(got) != 0 {
		t.Errorf("T3 got the former chat's word again: %q", got)
	}
}

// The old topic can't take the card, for example since it was deleted. The owner connects the thread to another one.
func TestACardThatWasGivenUpComesInTheNextChat(t *testing.T) {
	server, chat, adapter := chatting(t)
	m := adapter.members[threadID]
	server.tell(asksFor("a", 10, "git push")...)
	for try := 1; try <= mostTries; try++ {
		eventually(t, "the card", func() (isPosted bool) {
			m.locked(func() { isPosted = len(m.chat().posted) == 1 })
			return isPosted && len(chat.received()) > 0
		})
		chat.set(func() {
			_ = chat.conn.WriteJSON(ipc.PermissionVerdictMsg{Op: ipc.OpPermissionVerdict, RequestID: chat.cards[0], Behavior: ipc.PermissionUnsent})
		})
		eventually(t, "it is noted", func() (isNoted bool) {
			m.locked(func() {
				for _, count := range m.chat().unsent {
					isNoted = count == try
				}
			})
			return isNoted
		})
	}
	eventually(t, "the word on it", func() bool { return strings.Contains(strings.Join(chat.received(), ""), "can't be sent") })
	before := len(chat.received())
	moveTo(t, chat, adapter)
	time.Sleep(500 * time.Millisecond)
	if got := chat.received(); len(got) == before {
		t.Errorf("the new chat hears nothing of the approval that is open")
	}
}

// A voice note is under way as a form comes, and gets its words after the first answer was typed.
func TestALateVoiceNoteAfterATypedAnswer(t *testing.T) {
	server, chat, _ := chatting(t)
	asked := time.Now().Add(-10 * time.Second)
	server.tell(askedAt(asks("a", 10, "["+backup+","+remove+"]"), asked, "run:1")...)
	eventually(t, "the first card", func() bool { return len(chat.received()) == 1 })
	chat.push(writtenNext(3, "yes"))
	eventually(t, "the second card", func() bool { return len(chat.received()) == 2 })
	chat.push(writtenAt(2, "after that, the invoice page", asked.Add(-5*time.Second)))
	waitForEmptyQueue(t, chat)
	settle()
	settle()
	if got := server.answers(); len(got) > 0 {
		t.Errorf("T3 got %q", got)
	}
	if got := strings.Join(chat.received()[2:], "\n"); !strings.Contains(got, "“after that, the invoice page"+passedText) {
		t.Errorf("the line doesn't say which message: %q", got)
	}
}

// The broker has moved the thread, and its word on that is still on its way.
func TestACardIsNotPostedInAChatThatC3HasNotHeardOf(t *testing.T) {
	server, chat, adapter := chatting(t)
	m, topic := adapter.members[threadID], int64(9)
	other := ipc.RouteRef{Channel: "telegram", ChatID: -200, TopicID: &topic, Name: "other"}
	chat.set(func() { chat.moved = &other })
	server.tell(asks("a", 10, "["+color+"]")...)
	time.Sleep(100 * time.Millisecond)
	if got := chat.received(); len(got) != 0 {
		t.Errorf("the new chat has %q", got)
	}
	m.setRoute([]ipc.RouteRef{other}, &other)
	expect(t, server, chat, []string{askedColor}, []string{})
	offer := card{id: "a", button: goOnButton}
	if frame := offer.frame("telegram/1").(ipc.AskRegisterReq); frame.OnlyRoute != "telegram/1" {
		t.Error("an offer can go to any chat")
	}
}

func TestAMessageFromTheFormerChatDeclinesNothing(t *testing.T) {
	server, chat, adapter := chatting(t)
	server.tell(asksFor("a", 10, "one")...)
	expect(t, server, chat, []string{"run this command: one"}, []string{})
	m := adapter.members[threadID]
	_, err := m.makeWay(t.Context(), newChatState("telegram/-300"), handover{ID: "x" + chatMark("telegram/-300"), IsNow: true}, []c3types.Inbound{message(2, "wait")}, "auto")
	settle()
	if got := server.answers(); err != errElsewhere || len(got) != 0 {
		t.Errorf("%v; T3 has %q", err, got)
	}
}

// The message that would have declined them stays behind in the former chat.
func TestApprovalsThatAMessageDidNotReachAreOpenInTheNextChat(t *testing.T) {
	server, chat, adapter := chatting(t)
	server.tell(append(asksFor("a", 10, "one"), asksFor("b", 12, "two")...)...)
	expect(t, server, chat, []string{"run this command: one", "run this command: two"}, []string{})
	tried := make(chan struct{}, 1000)
	isDown := true
	server.before(func(bool) error {
		if isDown {
			tried <- struct{}{}
			return t3.ErrDown
		}
		return nil
	})
	chat.push(message(2, "/now wait"))
	<-tried
	chat.set(func() { chat.sent, chat.cards = nil, nil })
	moveTo(t, chat, adapter)
	eventually(t, "the cards in the new chat", func() bool { return len(chat.received()) == 2 })
	settle()
	server.set(func() { isDown = false })
	chat.tapOn(1, "allow")
	chat.tapOn(2, "allow")
	eventually(t, "both answers", func() bool { return len(server.answers()) == 2 })
	if got := server.answers(); !slices.Contains(got, "a accept") || !slices.Contains(got, "b accept") {
		t.Errorf("T3 has %q", got)
	}
}

// Three questions: text, tap, text; each late message is told about once, and none answers.
func TestAFormOfThree(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(askedAt(asks("a", 10, "["+backup+","+remove+","+third+"]"), time.Now().Add(-time.Minute), "run:1")...)
	eventually(t, "card 1", func() bool { return len(chat.received()) == 1 })
	chat.push(writtenNext(2, "yes"))
	eventually(t, "card 2", func() bool { return len(chat.received()) == 2 })
	chat.push(writtenAt(3, "late one", time.Now().Add(-20*time.Second)))
	waitForEmptyQueue(t, chat)
	chat.tapOn(2, "No")
	eventually(t, "card 3", func() bool { return strings.Contains(strings.Join(chat.received(), ""), "Push it?") })
	chat.push(writtenAt(4, "late two", time.Now().Add(-10*time.Second)))
	waitForEmptyQueue(t, chat)
	settle()
	if got := server.answers(); len(got) > 0 {
		t.Fatalf("T3 got %q", got)
	}
	time.Sleep(1100 * time.Millisecond)
	chat.push(writtenAt(5, "no", time.Now().Truncate(time.Second)))
	eventually(t, "the answer", func() bool { return len(server.answers()) == 1 })
	settle()
	if got, want := server.answers()[0], `a {"b":"Yes","d":"No","p":"No"}`; got != want {
		t.Errorf("T3 got %s", got)
	}
	if count := strings.Count(strings.Join(chat.received(), "\n"), passedText); count != 2 {
		t.Errorf("told %d times: %q", count, chat.received())
	}
	if got := len(server.texts()); got != 3 {
		t.Errorf("the agent got %d messages, want 3", got)
	}
}

// The owner's line about a question that guests mustn't read comes once, however often C3 looks.
func TestTheOwnersLineComesOnce(t *testing.T) {
	server, chat, _ := connectedChat(t)
	chat.set(func() { chat.isGuests = true })
	begin, _ := deskRun()
	server.tell(append(begin, askedAt(asks("a", 10, "["+name+","+name+"]"), time.Now(), "run:100")...)...)
	time.Sleep(1500 * time.Millisecond)
	if got := chat.received(); len(got) > 0 {
		t.Errorf("the guests read %q", got)
	}
	if got := ownersOf(chat); len(got) != 1 {
		t.Errorf("the owner got %q", got)
	}
}

// The agent asked at the desk, in a thread that no chat had. The owner writes in a topic from the phone, C3 keeps that
// since nobody is there, and then he picks the thread with /t3.
func TestWhatWaitedForTheFirstConnectIsNoAnswer(t *testing.T) {
	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	server.waitsForAnswers()
	begin, _ := deskRun()
	server.tell(append(begin, askedAt(asks("a", 10, "["+remove+"]"), time.Now().Add(-time.Minute), "run:100")...)...)
	store, err := openStore(folder)
	if err != nil {
		t.Fatal(err)
	}
	store.thread(threadID) // it has no topic
	if err := store.save(); err != nil {
		t.Fatal(err)
	}
	chat.set(func() { chat.refuses = true })
	adapter := newAdapter(t, server, folder)
	settle()
	chat.set(func() { chat.refuses = false })
	moveTo(t, chat, adapter, "how far are you? go on with the invoice page")
	waitForEmptyQueue(t, chat)
	settle()
	settle()
	if got := server.answers(); len(got) > 0 {
		t.Errorf("T3 got %q; the chat %q", got, chat.received())
	}
}

// A message is passed over and T3 doesn't take it yet: C3 looks at it again and again, and says so once.
func TestAMessagePassedOverIsToldOnce(t *testing.T) {
	server, chat := heldForFullAccess(t)
	server.tell(askedAt(asks("a", 10, "["+remove+"]"), time.Now(), "run:100")...)
	eventually(t, "the card", func() bool { return len(chat.received()) >= 2 })
	chat.push(writtenAt(2, "yes, go ahead", time.Now().Add(-20*time.Second)))
	time.Sleep(1500 * time.Millisecond)
	if got := strings.Count(strings.Join(chat.received(), "\n"), passedText); got != 1 {
		t.Errorf("told %d times: %q", got, chat.received())
	}
	if got := server.answers(); len(got) > 0 {
		t.Errorf("T3 got %q", got)
	}
}

// A message sent just before a question is none, however short the time.
func TestAMessageFromTwoSecondsBeforeAQuestionIsNoAnswer(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(askedAt(asks("a", 10, "["+remove+"]"), time.Now(), "run:1")...)
	eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
	chat.push(writtenAt(2, "yes, and then the invoice page", time.Now().Add(-2*time.Second)))
	waitForEmptyQueue(t, chat)
	settle()
	if got := server.answers(); len(got) > 0 {
		t.Errorf("T3 got %q", got)
	}
}

// C3 was away as the agent asked. The owner wrote in the topic, which shows no question.
func TestWhatWasWrittenWhileC3WasAwayIsNoAnswer(t *testing.T) {
	server, chat := newFakeT3(), newFakeBroker(t)
	folder := t.TempDir()
	first := startAdapter(t, server, folder)
	server.waitsForAnswers()
	chat.push(message(1, "work"))
	waitForTexts(t, server, 1)
	waitForEmptyQueue(t, chat)
	first.stop()
	server.tell(askedAt(asks("a", 10, "["+remove+"]"), time.Now().Add(-10*time.Minute), "run:1")...)
	startAdapter(t, server, folder)
	// the broker pushes what waited in the queue, as it does after a hello
	eventually(t, "connected", func() bool { return len(chat.received()) >= 1 })
	chat.push(writtenAt(2, "yes, go on with the invoice page", time.Now().Add(-5*time.Minute)))
	waitForEmptyQueue(t, chat)
	settle()
	settle()
	if got := server.answers(); len(got) > 0 {
		t.Errorf("written 5 minutes before the card came, and T3 got %q", got)
	}
}

// The card waits in the broker (Telegram's limit for a group, or no network), and the owner writes meanwhile.
func TestWhatWasWrittenBeforeTheCardIsOutIsNoAnswer(t *testing.T) {
	server, chat, _ := chatting(t)
	chat.set(func() { chat.isMute = true }) // the card isn't out yet
	server.tell(askedAt(asks("a", 10, "["+remove+"]"), time.Now().Add(-8*time.Second), "run:1")...)
	time.Sleep(300 * time.Millisecond)
	chat.set(func() { chat.isMute = false })
	chat.push(writtenAt(2, "yes, go on with the invoice page", time.Now().Add(-3*time.Second)))
	settle()
	settle()
	settle()
	if got := server.answers(); len(got) > 0 {
		t.Errorf("the chat never showed the question, and T3 got %q", got)
	}
}

// waitForCame waits until the adapter knows that its question is in the chat; a person takes longer to answer.
func waitForCame(t *testing.T, adapter *adapter) {
	t.Helper()
	m := adapter.members[threadID]
	eventually(t, "the question is known to be there", func() (isThere bool) {
		m.locked(func() { isThere = len(m.chat().CameAt) > 0 })
		return isThere
	})
}

// The question is in the chat, C3 restarts, and the owner answers meanwhile.
func TestAnAnswerWrittenWhileC3RestartsCounts(t *testing.T) {
	for name, options := range map[string]string{"a card": "[" + remove + "]", "a plain question": `[{"id":"q","question":"Delete the old database?"}]`} {
		t.Run(name, func(t *testing.T) {
			server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
			adapter := startAdapter(t, server, folder)
			server.waitsForAnswers()
			chat.push(message(1, "work"))
			waitForTexts(t, server, 1)
			server.tell(asks("a", 10, options)...)
			eventually(t, "the question", func() bool { return len(chat.received()) == 1 })
			waitForCame(t, adapter)
			adapter.stop()
			answer := writtenNext(2, "yes")
			time.Sleep(2100 * time.Millisecond)
			startAdapter(t, server, folder)
			chat.push(answer)
			eventually(t, "the answer", func() bool { return len(server.answers()) == 1 })
		})
	}
}

// Connected anew to the same chat: a question without buttons is asked again there, and can be answered in writing.
func TestAPlainQuestionInAChatThatIsConnectedAgain(t *testing.T) {
	server, chat, adapter := chatting(t)
	server.tell(asks("a", 10, `[{"id":"q","question":"Delete the old database?"}]`)...)
	eventually(t, "the question", func() bool { return len(chat.received()) == 1 })
	waitForCame(t, adapter)
	if _, err := adapter.attach(t.Context(), threadID, &ipc.AttachReq{Op: ipc.OpAttach}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the question again", func() bool { return len(chat.received()) == 2 })
	waitForCame(t, adapter)
	chat.push(writtenNext(2, "yes"))
	eventually(t, "the answer", func() bool { return len(server.answers()) == 1 })
}

// The same second says nothing about which came first.
func TestAMessageFromTheSecondOfTheQuestionIsNoAnswer(t *testing.T) {
	cameAt := time.Date(2026, 1, 2, 3, 4, 5, 700e6, time.UTC)
	for written, want := range map[time.Time]bool{
		cameAt.Truncate(time.Second):                        false,
		cameAt.Truncate(time.Second).Add(time.Second):       true,
		cameAt.Truncate(time.Second).Add(-10 * time.Second): false,
	} {
		if got := isAfter(written, cameAt); got != want {
			t.Errorf("written at %s, the question came at %s: %v", written, cameAt, got)
		}
	}
}
