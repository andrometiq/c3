package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

// queueing is a chat whose messages wait in T3 behind a turn at work.
type queueing struct {
	*testing.T
	server  *fakeT3
	chat    *fakeBroker
	adapter *adapter
	m       *member
	before  int // the commands that T3 had before the tap
	frames  int // and the waiting cards that the broker had
}

// queued has messages wait behind the first, which is at work, until the waiting card counts them.
func queued(t *testing.T, driver string, count int, messages ...c3types.Inbound) *queueing {
	t.Helper()
	server, chat, adapter := connectedChat(t)
	server.set(func() {
		server.hasQueue = true
		server.providers = fmt.Sprintf(`{"instanceId":"claude","driver":%q,"models":[{"slug":"small","name":"Small"}]}`, driver)
	})
	q := &queueing{T: t, server: server, chat: chat, adapter: adapter, m: adapter.members[threadID]}
	for i, one := range append([]c3types.Inbound{message(1, "working")}, messages...) {
		chat.push(one)
		eventually(t, "T3 has the message", func() bool { return len(q.turns()) == i+1 })
	}
	eventually(t, "the card counts them", func() bool {
		cards := q.cards()
		return len(cards) > 0 && cards[len(cards)-1].Count == count
	})
	waitForEvents(t, server, adapter)
	q.before, q.frames = len(server.taken()), len(q.cards())
	return q
}

func (q *queueing) turns() (turns []fakeTurn) {
	q.server.set(func() {
		for _, turn := range q.server.turns {
			turns = append(turns, *turn)
		}
	})
	return turns
}

func (q *queueing) cards() (cards []ipc.T3QueuedMsg) {
	q.chat.set(func() { cards = slices.Clone(q.chat.queuedFrames) })
	return cards
}

// taps is a tap on the waiting card, or in /t3 waiting.
func (q *queueing) taps(id, action, item string) (ipc.T3Answer, error) {
	return q.adapter.answer(q.Context(), ipc.T3Request{ID: id, Action: action, ThreadID: threadID, Chat: routeID(alpha()), Item: item})
}

// did are the commands that T3 took since then, each with its run.
func (q *queueing) did() (did []string) {
	for _, command := range q.server.taken()[q.before:] {
		step := fmt.Sprint(command["type"], " ", command["runId"])
		if command["runId"] == nil {
			step = fmt.Sprint(command["type"], " ", command["queuedRunId"], " into ", command["targetRunId"])
		}
		did = append(did, step)
	}
	return did
}

func (q *queueing) checkDid(want ...string) {
	q.Helper()
	if got := q.did(); !slices.Equal(got, want) {
		q.Fatalf("T3 was told\ngot  %q\nwant %q", got, want)
	}
}

// checkCards compares the cards since the tap, each as the run that it names and its count.
func (q *queueing) checkCards(want ...string) {
	q.Helper()
	var got []string
	read := func() []string {
		got = nil
		for _, card := range q.cards()[q.frames:] {
			got = append(got, fmt.Sprint(card.RunID, " ", card.Count))
		}
		return got
	}
	eventually(q.T, "the card follows", func() bool { return len(read()) >= len(want) })
	waitForEvents(q.T, q.server, q.adapter)
	settle()
	if !slices.Equal(read(), want) {
		q.Fatalf("the broker was told of the cards %q, want %q", got, want)
	}
}

// noteIn reads the one note that a message in T3 has.
func noteIn(t *testing.T, turn fakeTurn) (words string, about note) {
	t.Helper()
	var context struct{ Records []json.RawMessage }
	if err := json.Unmarshal([]byte(asJSON(turn.context)), &context); err != nil {
		t.Fatal(err)
	}
	words, about, isWhole := readNote(turn.text, context.Records)
	if !isWhole || strings.Count(turn.text, "t3-context://") != 1 {
		t.Fatalf("no single note above %q, but %s", turn.text, asJSON(turn.context))
	}
	return words, about
}

func numbersIn(about note) (numbers []int64) {
	for _, one := range about.Messages {
		numbers = append(numbers, one.MessageID)
	}
	return numbers
}

func withPhoto(t *testing.T, chat *fakeBroker, in c3types.Inbound, name string) c3types.Inbound {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(name), 0o600); err != nil {
		t.Fatal(err)
	}
	chat.set(func() { chat.files[name] = path })
	in.Attachments = []c3types.Attachment{{Kind: "photo", FileID: name, Name: name, MIME: "image/jpeg"}}
	return in
}

var threeMerged = []string{"queued-run.edit run:2", "queued-run.cancel run:3", "queued-run.cancel run:4", "queued-message.promote-to-steer run:2 into run:1"}

func TestOneTapSendsAllThatWait(t *testing.T) {
	for driver, want := range map[string]string{
		"antigravity": "✅ Interrupting the current turn and sending all 3 queued messages now.",
		"claudeAgent": "✅ Sending all 3 queued messages into the turn at work.",
	} {
		t.Run(driver, func(t *testing.T) {
			third := message(3, "second\nof [msg 9] them")
			third.ReplyTo = &c3types.ReplyContext{MessageID: 1, Text: "working"}
			q := queued(t, driver, 3, message(2, "first"), third, message(4, "third"))
			answer, err := q.taps("r", ipc.T3SendAll, "run:2")
			if err != nil || answer.Text != want {
				t.Fatalf("got %q, %v, want %q", answer.Text, err, want)
			}
			q.checkDid(threeMerged...)
			q.checkCards(" 0") // cleared once, and no second or third card
			turns := q.turns()
			words, about := noteIn(t, turns[1])
			if want := "[msg 2] first\n\n[msg 3] second\nof [msg 9] them\n\n[msg 4] third"; words != want {
				t.Errorf("the agent reads\ngot  %q\nwant %q", words, want)
			}
			if got := numbersIn(about); !slices.Equal(got, []int64{2, 3, 4}) || about.Messages[1].ReplyTo == nil || about.Topic != "alpha" {
				t.Errorf("the note says %+v", about)
			}
			if turns[1].into != 1 || turns[2].status != "cancelled" || turns[3].status != "cancelled" {
				t.Errorf("T3 has %+v", turns)
			}
			// The agent's last words are for them, and nobody hears of one that was taken out.
			q.m.locked(func() {
				if got := q.m.chat().Pending; got != turns[1].message {
					t.Errorf("the answer is for %q, want %q", got, turns[1].message)
				}
				for _, run := range []string{"run:3", "run:4"} {
					if _, isOpen := q.m.Open[run]; isOpen {
						t.Errorf("%s still counts as open", run)
					}
				}
				q.m.chat().Replied = "run:1"
			})
			q.server.tell(says("run:1", "All done."))
			q.server.set(func() { q.server.endTurn("completed", false) })
			waitForChat(t, q.chat, "All done.")
		})
	}
}

// An edit comes as a message of its own with the old number and time. One that only cuts the old words short still goes in,
// after them, and once: the first try here fails when T3 has the new text already.
func TestAShortenedMessageGoesInAfterTheOldOne(t *testing.T) {
	q := queued(t, "antigravity", 3, message(2, "first"), message(3, "Deploy the branch\n\nto production"), message(3, "Deploy the branch"))
	q.server.set(func() {
		q.server.refuse = func(command map[string]any) error {
			if command["type"] == "queued-run.cancel" {
				return &t3.CallError{Reason: "no"}
			}
			return nil
		}
	})
	if _, err := q.taps("r", ipc.T3SendAll, "run:2"); err == nil {
		t.Fatal("the first try went through")
	}
	check := func() {
		t.Helper()
		words, about := noteIn(t, q.turns()[1])
		if want := "[msg 2] first\n\n[msg 3] Deploy the branch\n\nto production\n\n[msg 3] Deploy the branch"; words != want {
			t.Fatalf("the agent reads\ngot  %q\nwant %q", words, want)
		}
		if got := numbersIn(about); !slices.Equal(got, []int64{2, 3, 3}) {
			t.Fatalf("the note is about %v", got)
		}
	}
	check()
	q.server.set(func() { q.server.refuse = nil })
	q.before = len(q.server.taken())
	answer, err := q.taps("s", ipc.T3SendAll, "run:2")
	if err != nil || answer.Text != "✅ Interrupting the current turn and sending all 3 queued messages now." {
		t.Fatalf("got %q, %v", answer.Text, err)
	}
	q.checkDid(threeMerged[1:]...) // no second edit
	check()
}

func TestOneThatWaitsAloneGoesInUnchanged(t *testing.T) {
	for _, action := range []string{ipc.T3SendNow, ipc.T3SendAll} { // the second, if the others went meanwhile
		q := queued(t, "antigravity", 1, message(2, "first"))
		text := q.turns()[1].text
		answer, err := q.taps("r", action, "run:2")
		if err != nil || answer.Text != "✅ Interrupting the current turn and sending it now." {
			t.Fatalf("%s: %q, %v", action, answer.Text, err)
		}
		q.checkDid("queued-message.promote-to-steer run:2 into run:1")
		q.checkCards(" 0")
		if got := q.turns()[1].text; got != text {
			t.Errorf("%s: its text is %q now, was %q", action, got, text)
		}
	}
}

// Send it now, in /t3 waiting, is about the one message that it shows.
func TestSendNowTakesNoOtherAlong(t *testing.T) {
	q := queued(t, "antigravity", 3, message(2, "first"), message(3, "second"), message(4, "third"))
	if _, err := q.taps("r", ipc.T3SendNow, "run:3"); err != nil {
		t.Fatal(err)
	}
	q.checkDid("queued-message.promote-to-steer run:3 into run:1")
	q.checkCards("run:2 2")
	if _, err := q.taps("s", ipc.T3TakeOut, "run:2"); err != nil {
		t.Fatal(err)
	}
	q.checkCards("run:2 2", "run:4 1")
}

func TestFilesGoAlongWithWhatWaits(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	server.set(func() { server.hasQueue = true })
	q := &queueing{T: t, server: server, chat: chat, adapter: adapter, m: adapter.members[threadID]}
	for i, one := range []c3types.Inbound{message(1, "working"), withPhoto(t, chat, message(2, "look"), "a.jpg"), message(3, "and"), withPhoto(t, chat, message(4, "here"), "b.jpg")} {
		chat.push(one)
		eventually(t, "T3 has the message", func() bool { return len(q.turns()) == i+1 })
	}
	waitForEvents(t, server, adapter)
	if _, err := q.taps("r", ipc.T3SendAll, "run:2"); err != nil {
		t.Fatal(err)
	}
	files, _ := q.turns()[1].files.([]json.RawMessage)
	if len(files) != 2 || fileID(files[0]) != "file-2-1" || fileID(files[1]) != "file-4-1" {
		t.Errorf("the files are %s", asJSON(q.turns()[1].files))
	}
	_, about := noteIn(t, q.turns()[1])
	if len(about.Messages) != 3 || len(about.Messages[0].Files) != 1 || len(about.Messages[2].Files) != 1 {
		t.Errorf("the note says %+v", about)
	}
}

// Whatever T3 says no to, each message still waits there or is in the first, and the next tap goes on.
func TestNothingIsLostIfSendingAllFails(t *testing.T) {
	refusal, lost := error(&t3.CallError{Reason: "no"}), t3.ErrLost
	for name, test := range map[string]struct {
		kind   string // of the command that fails
		with   error
		isDone bool // T3 carried it out, and only its answer is lost
		cards  []string
		again  []string
	}{
		"the edit is refused":        {"queued-run.edit", refusal, false, nil, threeMerged},
		"the edit never came":        {"queued-run.edit", lost, false, nil, threeMerged},
		"the edit's answer is lost":  {"queued-run.edit", lost, true, []string{"run:2 3"}, threeMerged[1:]},
		"the second can't go":        {"queued-run.cancel", refusal, false, []string{"run:2 3"}, threeMerged[1:]},
		"the promotion is refused":   {"queued-message.promote-to-steer", refusal, false, []string{"run:2 1"}, threeMerged[3:]},
		"the promotion's never came": {"queued-message.promote-to-steer", lost, false, []string{"run:2 1"}, threeMerged[3:]},
	} {
		t.Run(name, func(t *testing.T) {
			q := queued(t, "antigravity", 3, message(2, "first"), message(3, "second"), message(4, "third"))
			var last string
			q.m.locked(func() { last = q.m.chat().Pending })
			fail := func(command map[string]any) error {
				if command["type"] == test.kind {
					return test.with
				}
				return nil
			}
			q.server.set(func() {
				if q.server.refuse = fail; test.isDone {
					q.server.refuse, q.server.after = nil, fail
				}
			})
			answer, err := q.taps("r", ipc.T3SendAll, "run:2")
			if err == nil || answer.IsUnsure != (test.with == lost) {
				t.Fatalf("got %+v, %v", answer, err)
			}
			q.checkCards(test.cards...)
			var all string
			for _, turn := range q.turns()[1:] {
				if turn.status == "queued" {
					all += turn.text
				}
			}
			for _, word := range []string{"first", "second", "third"} {
				if !strings.Contains(all, word) {
					t.Errorf("T3 has no %q any more, but %q", word, all)
				}
			}
			q.m.locked(func() {
				if test.kind == "queued-run.edit" && q.m.chat().Pending != last {
					t.Errorf("the answer is for %q, was %q", q.m.chat().Pending, last)
				}
			})
			q.server.set(func() { q.server.refuse, q.server.after = nil, nil })
			q.before = len(q.server.taken())
			action := ipc.T3SendAll
			if test.kind == "queued-message.promote-to-steer" { // its card counts one
				action = ipc.T3SendNow
			}
			if _, err := q.taps("s", action, "run:2"); err != nil {
				t.Fatal(err)
			}
			q.checkDid(test.again...)
			if words, _ := noteIn(t, q.turns()[1]); words != "[msg 2] first\n\n[msg 3] second\n\n[msg 4] third" {
				t.Errorf("the agent reads %q", words)
			}
			q.checkCards(append(slices.Clone(test.cards), " 0")...)
		})
	}
}

// What can't be a part of another message ends those that go in. It stays where it is, with a card of its own.
func TestWhatCanNotGoAlongStillWaits(t *testing.T) {
	for name, test := range map[string]struct {
		messages []c3types.Inbound
		change   func(*queueing)
		first    string
		want     string
		did      []string
		card     string
	}{
		"a command at the end": {[]c3types.Inbound{message(2, "first"), message(3, "second"), message(4, "/review it")}, nil, "run:2",
			"sending the first 2 of 3 queued messages now. The next can't go in together with them, so it still waits.",
			[]string{"queued-run.edit run:2", "queued-run.cancel run:3", "queued-message.promote-to-steer run:2 into run:1"}, "run:4 1"},
		"a fresh start between": {[]c3types.Inbound{message(2, "first"), message(3, "/new second"), message(4, "third")}, nil, "run:2",
			"sending the first of 3 queued messages now. The next can't go in together with it, so it still waits.",
			[]string{"queued-message.promote-to-steer run:2 into run:1"}, "run:3 2"},
		"a command first": {[]c3types.Inbound{message(2, "/review it"), message(3, "second")}, nil, "run:2",
			"sending the first of 2 queued messages now.",
			[]string{"queued-message.promote-to-steer run:2 into run:1"}, "run:3 1"},
		"one that has no note since somebody changed it in T3": {[]c3types.Inbound{message(2, "first"), message(3, "second")}, func(q *queueing) {
			q.server.set(func() { q.server.turns[2].text = "typed over" })
		}, "run:2", "sending the first of 2 queued messages now.", []string{"queued-message.promote-to-steer run:2 into run:1"}, "run:3 1"},
	} {
		t.Run(name, func(t *testing.T) {
			q := queued(t, "antigravity", len(test.messages), test.messages...)
			if test.change != nil {
				test.change(q)
			}
			answer, err := q.taps("r", ipc.T3SendAll, test.first)
			if err != nil || !strings.Contains(answer.Text, test.want) {
				t.Fatalf("got %q, %v", answer.Text, err)
			}
			q.checkDid(test.did...)
			q.checkCards(test.card)
		})
	}
}

// The words are those that T3 has at the tap.
func TestWordsChangedInT3GoIn(t *testing.T) {
	q := queued(t, "antigravity", 2, message(2, "first"), message(3, "second"))
	q.server.set(func() {
		q.server.turns[2].text = strings.Replace(q.server.turns[2].text, "second", "other words", 1)
	})
	if _, err := q.taps("r", ipc.T3SendAll, "run:2"); err != nil {
		t.Fatal(err)
	}
	if words, _ := noteIn(t, q.turns()[1]); words != "[msg 2] first\n\n[msg 3] other words" {
		t.Errorf("the agent reads %q", words)
	}
}

// The turn at work can end while the messages become one, and T3 begins with it by itself.
func TestTheTurnEndsWhileAllAreSent(t *testing.T) {
	q := queued(t, "antigravity", 3, message(2, "first"), message(3, "second"), message(4, "third"))
	q.server.onDispatch = func(command map[string]any) {
		if command["type"] == "queued-message.promote-to-steer" {
			q.server.set(func() {
				if turn := q.server.atWork(); turn != nil && turn.number == 1 {
					q.server.endTurn("completed", false)
				}
			})
		}
	}
	answer, err := q.taps("r", ipc.T3SendAll, "run:2")
	if err != nil || answer.Text != "✅ A turn begins with all 3 queued messages." {
		t.Fatalf("got %q, %v", answer.Text, err)
	}
	q.checkDid(threeMerged[:3]...)
	if turns := q.turns(); turns[1].status != "running" {
		t.Errorf("T3 has %+v", turns)
	}
}

// The turn was stopped as they became one, so T3 holds that back until C3 has it begin.
func TestTheTurnIsStoppedWhileAllAreSent(t *testing.T) {
	q := queued(t, "antigravity", 2, message(2, "first"), message(3, "second"))
	q.server.onDispatch = func(command map[string]any) {
		if command["type"] != "queued-run.cancel" {
			return
		}
		q.server.set(func() { q.server.endTurn("interrupted", true) })
		waitForEvents(t, q.server, q.adapter)
	}
	answer, err := q.taps("r", ipc.T3SendAll, "run:2")
	if err != nil || answer.Text != "✅ A turn begins with all 2 queued messages. What T3 held back with that follows." {
		t.Fatalf("got %q, %v", answer.Text, err)
	}
	q.checkDid("queued-run.edit run:2", "queued-run.cancel run:3", "queued-run.start run:2")
}

// An approval that opens as they become one keeps that waiting: T3 could take it for a no.
func TestAnApprovalOpensWhileAllAreSent(t *testing.T) {
	q := queued(t, "antigravity", 2, message(2, "first"), message(3, "second"))
	q.server.onDispatch = func(command map[string]any) {
		if command["type"] == "queued-run.cancel" {
			q.m.locked(func() { q.m.requests["q"] = t3.Request{ID: "q", Status: "pending"} })
		}
	}
	if _, err := q.taps("r", ipc.T3SendAll, "run:2"); err == nil || err.Error() != "the agent waits for you; answer its card first" {
		t.Fatalf("got %v", err)
	}
	q.checkDid("queued-run.edit run:2", "queued-run.cancel run:3")
	q.checkCards("run:2 1")
	if words, _ := noteIn(t, q.turns()[1]); words != "[msg 2] first\n\n[msg 3] second" {
		t.Errorf("what waits is %q", words)
	}
}

func TestSendingAllIsRefusedBeforeAnythingChanges(t *testing.T) {
	for name, test := range map[string]struct {
		change func(*member)
		want   string
	}{
		"beside a question":      {func(m *member) { m.requests["q"] = t3.Request{ID: "q", Status: "pending"} }, "the agent waits for you; answer its card first"},
		"with a goal among them": {func(m *member) { m.says("c3:msg:3", "/goal Ship it") }, "one of them is a /goal"},
		"into a compaction":      {func(m *member) { m.says("c3:msg:1", "/compact") }, "T3 would stop the turn at work for it"},
		"into one that stops":    {func(m *member) { m.stopped = "run:1" }, "the turn at work is just being stopped"},
		"into a guest's turn": {func(m *member) {
			m.messages["c3:msg:g.x"] = t3.Message{ID: "c3:msg:" + guestMark + "x.12345678", RunID: "run:1"}
		}, "the turn at work isn't one that"},
		"while T3 is away":        {func(m *member) { m.isCurrent = false }, t3.ErrDown.Error()},
		"if T3 can't tell of it":  {func(m *member) { m.server.(*fakeT3).projection = "away" }, t3.ErrDown.Error()},
		"if C3 can't read it":     {func(m *member) { m.server.(*fakeT3).projection = `{"runs":{}}` }, "C3 can't read T3's queue"},
		"in a chat with guests":   {func(m *member) { m.chat().HasGuests = true }, errNotShown.Error()},
		"if none of them is left": {func(m *member) { m.server.(*fakeT3).projection = `{"runs":[],"messages":[]}` }, errNotWaiting.Error()},
	} {
		t.Run(name, func(t *testing.T) {
			m, _ := stepsMember(t, "", slices.Concat(waits(2, 1, "c3:msg:2", ""), waits(3, 2, "c3:msg:3", ""), []string{runIs("run:1", 1, "running", "c3:msg:1")})...)
			m.isCurrent = true
			test.change(m)
			_, err := m.runner.answer(t.Context(), ipc.T3Request{ID: "r", Action: ipc.T3SendAll, ThreadID: threadID, Chat: m.chat().Route, Item: "run:2"})
			if err == nil || !strings.HasPrefix(err.Error(), test.want) {
				t.Errorf("got %v, want %s", err, test.want)
			}
			if commands := m.server.(*fakeT3).taken(); len(commands) > 0 {
				t.Errorf("T3 got %v", commands)
			}
			if m.heldCard != "" {
				t.Error("the card is still held")
			}
		})
	}
}

// projectionOf is T3's queue for the runs of a thread, as readQueue asks for it.
func projectionOf(m *member) string {
	runs, messages := []any{}, []any{}
	for id, run := range m.runs {
		runs = append(runs, map[string]any{"id": id, "status": run.Status, "userMessageId": run.UserMessageID})
		one := m.messages[run.UserMessageID]
		text, context := one.Text, map[string]any{}
		if number, isChats := strings.CutPrefix(id, "run:"); isChats && strings.HasPrefix(one.ID, messagePrefix) {
			var at int64
			_, _ = fmt.Sscan(number, &at)
			text, context = note{Channel: "telegram", Messages: []origin{{MessageID: at}}}.over(linkOfNote.ReplaceAllString(text, ""))
		}
		messages = append(messages, map[string]any{"id": one.ID, "text": text, "context": context, "attachments": []any{}, "followsThreadSelection": true})
	}
	return asJSON(map[string]any{"runs": runs, "messages": messages})
}

// Only what the card counts goes in: the owner's own messages from this chat that T3 starts by itself.
func TestSendingAllTakesOnlyWhatTheCardCounts(t *testing.T) {
	other := newChatState("web/1")
	events := slices.Concat(
		waits(2, 1, "c3:msg:2", ""),
		waits(3, 2, "c3:msg:"+guestMark+"3", ""),
		waits(4, 3, "c3:msg:"+pageMark+"4", ""),
		waits(5, 4, "c3:msg:5", `,"queueHeld":true`),
		waits(6, 5, "c3:msg:6"+chatMark(other.Route), ""),
		waits(7, 6, "typed:7", ""),
		waits(8, 7, "c3:msg:8", `,"steerWhenReadyRunId":"run:1"`),
		waits(9, 8, "c3:msg:9", ""),
		waits(10, 9, "c3:msg:10", ""),
		waits(12, 11, "c3:msg:12", ""),
		waits(11, 10, "c3:msg:11", ""),
		[]string{runIs("run:13", 13, "queued", "auto:13"), `message.updated {"id":"auto:13","runId":"run:13","createdBy":"agent","delegatedCompletion":{"parentRunId":"run:1"}}`, runIs("run:1", 1, "running", "c3:msg:1")})
	m, _ := stepsMember(t, "", events...)
	m.isCurrent = true
	m.seededQueued, m.notedMsgs = map[string]bool{"run:9": true}, map[string]bool{"c3:msg:10": true}
	m.server.(*fakeT3).projection = projectionOf(m)
	answer, err := m.runner.answer(t.Context(), ipc.T3Request{ID: "r", Action: ipc.T3SendAll, ThreadID: threadID, Chat: m.chat().Route, Item: "run:2"})
	if err != nil || !strings.Contains(answer.Text, "all 3 queued messages") {
		t.Fatalf("got %q, %v", answer.Text, err)
	}
	var got []string
	for _, command := range m.server.(*fakeT3).taken() {
		got = append(got, fmt.Sprint(command["type"], " ", command["runId"], command["queuedRunId"], " ", command["commandId"]))
	}
	if want := []string{"queued-run.edit run:2<nil> c3:cmd:r:edit", "queued-run.cancel run:11<nil> c3:cmd:r:cancel:run:11", "queued-run.cancel run:12<nil> c3:cmd:r:cancel:run:12",
		"queued-message.promote-to-steer <nil>run:2 c3:cmd:r"}; !slices.Equal(got, want) {
		t.Errorf("T3 was told\ngot  %q\nwant %q", got, want)
	}
	if text := m.server.(*fakeT3).taken()[0]["text"].(string); !strings.HasSuffix(text, "\n\n[msg 2] text  of 2\n\n[msg 11] text  of 11\n\n[msg 12] text  of 12") {
		t.Errorf("the agent reads %q", text)
	}
}

// The rules that C3 gave the agent with a later message come with the first now, so they aren't due again. How it is to
// answer is as careful as for the most careful of them.
func TestWhatCameWithAMessageThatIsMerged(t *testing.T) {
	for name, test := range map[string]struct {
		sheet          string
		sheets, expect map[string]string
	}{
		"the last one's":  {"c3:msg:3", map[string]string{"c3:msg:2": sheetReplyDirect, "c3:msg:3": sheetReplyAsked}, map[string]string{"c3:msg:2": sheetReplyAsked, "c3:msg:3": sheetReplyAsked}},
		"the first one's": {"c3:msg:2", map[string]string{"c3:msg:2": sheetReplyAsked, "c3:msg:3": sheetReplyDirect}, map[string]string{"c3:msg:2": sheetReplyAsked, "c3:msg:3": sheetReplyDirect}},
		"none":            {"c3:msg:1", nil, nil},
	} {
		t.Run(name, func(t *testing.T) {
			m, _ := stepsMember(t, "", slices.Concat(waits(2, 1, "c3:msg:2", ""), waits(3, 2, "c3:msg:3", ""), []string{runIs("run:1", 1, "running", "c3:msg:1")})...)
			m.isCurrent = true
			chat := m.chat()
			chat.NeedsSheet, chat.Sheet, chat.SheetReply, chat.Pending, m.RunSheet = false, test.sheet, sheetReplyAsked, "c3:msg:3", test.sheets
			m.Fresh = "c3:msg:1"
			m.server.(*fakeT3).projection = projectionOf(m)
			if _, err := m.runner.answer(t.Context(), ipc.T3Request{ID: "r", Action: ipc.T3SendAll, ThreadID: threadID, Chat: chat.Route, Item: "run:2"}); err != nil {
				t.Fatal(err)
			}
			wantSheet := test.sheet
			if wantSheet == "c3:msg:3" {
				wantSheet = "c3:msg:2"
			}
			if chat.NeedsSheet || chat.Sheet != wantSheet || chat.SheetReply != sheetReplyAsked || chat.Pending != "c3:msg:2" || m.IsFresh || m.Fresh != "c3:msg:1" {
				t.Errorf("afterwards the chat has %+v, fresh %v %q", chat, m.IsFresh, m.Fresh)
			}
			if fmt.Sprint(m.RunSheet) != fmt.Sprint(test.expect) {
				t.Errorf("it answers as %v, want %v", m.RunSheet, test.expect)
			}
		})
	}
}

// aQueued is a message that waits, with a file for each name.
func aQueued(number int64, words string, about note, files ...string) queuedMessage {
	about.Channel, about.Messages = "telegram", append(about.Messages, origin{MessageID: number})
	one := queuedMessage{run: fmt.Sprint("run:", number), id: fmt.Sprint(messagePrefix, number), model: t3.Model{InstanceID: "claude", Model: "small"}, isFree: true, isPlain: true, words: words, about: about}
	for _, name := range files {
		one.files = append(one.files, json.RawMessage(asJSON(t3.Attachment{Type: "image", ID: name, SizeBytes: 30 << 20})))
	}
	return one
}

func TestTheNotesOfSeveralBecomeOne(t *testing.T) {
	first := aQueued(2, "[msg 1] a\n\n[msg 2] b", note{Topic: "old", Rules: "rules", Notice: "guests", Files: []string{"no a"}, Lost: []string{"x"}, Messages: []origin{{MessageID: 1}}})
	second := aQueued(3, "c", note{Topic: "new", Spoken: "ON", Files: []string{"no c"}, Lost: []string{"x", "y"}})
	count, all := merge([]queuedMessage{first, second})
	want := note{Channel: "telegram", Topic: "new", Spoken: "ON", Rules: "rules", Notice: "guests", Files: []string{"no a", "no c"}, Lost: []string{"x", "y"},
		Messages: []origin{{MessageID: 1}, {MessageID: 2}, {MessageID: 3}}}
	if count != 2 || all.words != "[msg 1] a\n\n[msg 2] b\n\n[msg 3] c" || asJSON(all.about) != asJSON(want) || all.run != "run:2" {
		t.Errorf("%d are %q with\n%s\nwant\n%s", count, all.words, asJSON(all.about), asJSON(want))
	}
	second.about.Rules, second.about.Notice = "newer rules", ""
	if _, all = merge([]queuedMessage{first, second}); all.about.Rules != "newer rules" || all.about.Notice != "" {
		t.Errorf("the rules are %q with %q", all.about.Rules, all.about.Notice)
	}
	if asJSON(first.about.Messages) != `[{"message_id":1},{"message_id":2}]` {
		t.Errorf("the first one's own note changed to %+v", first.about)
	}
}

func TestHowManyGoTogether(t *testing.T) {
	long := strings.Repeat("x", 50_000)
	isNot := func(edit func(*queuedMessage)) queuedMessage {
		one := aQueued(3, "c", note{})
		edit(&one)
		return one
	}
	last := aQueued(4, "d", note{})
	for name, test := range map[string]struct {
		waiting []queuedMessage
		want    int
	}{
		"none":                       {nil, 0},
		"one":                        {[]queuedMessage{last}, 1},
		"all":                        {[]queuedMessage{aQueued(2, "b", note{}), aQueued(3, "c", note{}), last}, 3},
		"too long for one message":   {[]queuedMessage{aQueued(2, long, note{}), aQueued(3, long, note{}), aQueued(4, long, note{})}, 2},
		"too much in the note":       {[]queuedMessage{aQueued(2, "b", note{Files: []string{long}}), aQueued(3, "c", note{Files: []string{long}}), last}, 1},
		"images too large":           {[]queuedMessage{aQueued(2, "b", note{}, "f1", "f2"), aQueued(3, "c", note{}, "f3"), last}, 1},
		"the same file twice":        {[]queuedMessage{aQueued(2, "b", note{}, "f1"), aQueued(3, "c", note{}, "f1"), last}, 1},
		"a command":                  {[]queuedMessage{aQueued(2, "b", note{}), isNot(func(one *queuedMessage) { one.isPlain = false }), last}, 1},
		"for another model":          {[]queuedMessage{aQueued(2, "b", note{}), isNot(func(one *queuedMessage) { one.isFree, one.model.Model = false, "large" }), last}, 1},
		"with the same model picked": {[]queuedMessage{aQueued(2, "b", note{}), isNot(func(one *queuedMessage) { one.isFree = false }), last}, 3},
		"with models nobody knows":   {[]queuedMessage{isNot(func(one *queuedMessage) { one.isFree, one.model = false, t3.Model{} }), isNot(func(one *queuedMessage) { one.isFree, one.model = false, t3.Model{} })}, 1},
		"from another kind of chat":  {[]queuedMessage{aQueued(2, "b", note{}), isNot(func(one *queuedMessage) { one.about.Channel = "web" }), last}, 1},
	} {
		if got, _ := merge(test.waiting); got != test.want {
			t.Errorf("%s: %d go together, want %d", name, got, test.want)
		}
	}
	pictures := []queuedMessage{aQueued(2, "b", note{}), aQueued(3, "c", note{})}
	for i := range pictures { // Upload sends one over 10 MiB as a file, and T3 counts it as an image all the same
		pictures[i].files = []json.RawMessage{json.RawMessage(asJSON(t3.Attachment{Type: "file", ID: fmt.Sprint("f", i), MIMEType: "image/jpeg", SizeBytes: 45 << 20}))}
	}
	if got, all := merge(pictures); got != 1 || len(all.files) != 1 {
		t.Errorf("%d go together with %d pictures of 45 MiB, want 1", got, len(all.files))
	}
	var many []queuedMessage
	for i := range int64(filesLimit + 5) {
		one := aQueued(i+1, "x", note{})
		one.files = []json.RawMessage{json.RawMessage(fmt.Sprintf(`{"type":"file","id":"f%d"}`, i))}
		many = append(many, one)
	}
	if got, all := merge(many); got != filesLimit || len(all.files) != filesLimit {
		t.Errorf("%d go together with %d files, want %d", got, len(all.files), filesLimit)
	}
}

// Telegram gives a message that was edited its old number, so the number alone doesn't show that its words are in.
func TestAnEditedMessageGoesInBesideTheOldOne(t *testing.T) {
	old, edited := aQueued(2, "go away", note{}), aQueued(2, "go", note{})
	count, all := merge([]queuedMessage{old, edited})
	if count != 2 || all.words != "[msg 2] go away\n\n[msg 2] go" {
		t.Errorf("%d are %q", count, all.words)
	}
	if count, again := merge([]queuedMessage{all, edited}); count != 2 || again.words != all.words {
		t.Errorf("once more, %d are %q", count, again.words)
	}
	for name, one := range map[string]queuedMessage{"one without a number": aQueued(0, "go", note{}), "a file without an id": aQueued(2, "go", note{}, "")} {
		if one.holds(one) {
			t.Errorf("%s passes for the one that is in", name)
		}
	}
}

func TestOnlyC3sOwnNoteIsTakenApart(t *testing.T) {
	record := func(from map[string]any) json.RawMessage {
		return json.RawMessage(asJSON(from["records"].([]any)[0]))
	}
	text, from := note{Channel: "telegram", Messages: []origin{{MessageID: 2}}}.over("words")
	nowhere, fromNowhere := note{Messages: []origin{{MessageID: 2}}}.over("words")
	button, fromButton := note{Channel: "telegram", Button: "Allow"}.over("words")
	for name, test := range map[string]struct {
		text    string
		records []json.RawMessage
		want    bool
	}{
		"as C3 made it":              {text, []json.RawMessage{record(from)}, true},
		"without its link":           {"words", []json.RawMessage{record(from)}, false},
		"without its record":         {text, nil, false},
		"with one of T3's beside it": {text, []json.RawMessage{record(from), json.RawMessage(`{"kind":"file"}`)}, false},
		"with another's record":      {text, []json.RawMessage{record(fromButton)}, false},
		"of no known chat":           {nowhere, []json.RawMessage{record(fromNowhere)}, false},
		"a tap":                      {button, []json.RawMessage{record(fromButton)}, false},
	} {
		if words, _, got := readNote(test.text, test.records); got != test.want || got && words != "words" {
			t.Errorf("%s: %v with %q", name, got, words)
		}
	}
}
