package broker

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// manyThreads are threads named after their place in a list.
func manyThreads(prefix string, count int, state string) (threads []ipc.T3Thread) {
	for i := range count {
		threads = append(threads, ipc.T3Thread{ID: fmt.Sprint("thread:", prefix, i+1), Title: fmt.Sprint(prefix, i+1), State: state})
	}
	return threads
}

// withLists is a topic without a session, in front of a T3 with these lists.
func withLists(t *testing.T, recent ipc.T3Answer, others map[string]ipc.T3Answer) *sessionTest {
	t.Helper()
	b, _ := t3Broker(t)
	taps := &permFakeChannel{fakeChannel: fakeChannel{caps: &c3types.Capabilities{Channel: "telegram", EditMessages: true, InlineKeyboards: true}, replyReturnID: 900}}
	b.chMu.Lock()
	b.channels["telegram"] = &channelRegistration{Channel: taps}
	b.chMu.Unlock()
	x := &sessionTest{Broker: b, ch: &taps.fakeChannel, taps: taps, requests: make(chan ipc.T3Request, 10)}
	standInRun(t, b, func(req ipc.T3Request) ipc.T3Answer {
		if req.Action == ipc.T3Threads {
			return recent
		}
		x.requests <- req
		return others[req.Action]
	})
	return x
}

// turns taps a choice and returns the lines and the buttons of the page that comes.
func (x *sessionTest) turns(t *testing.T, card c3types.ReplyArgs, choice string) (text, buttons string) {
	t.Helper()
	before := len(x.ch.editCallsSnapshot())
	if alert := x.tap(card, choice); alert != "" {
		t.Fatalf("%s: %q", choice, alert)
	}
	waitUntil(t, "the page "+choice, func() bool { return len(x.ch.editCallsSnapshot()) > before })
	return lastEdit(x.ch), x.lastButtons()
}

// numbered are the buttons of threads in a list, in short.
func numbered(list, prefix string, from, to int) (buttons string) {
	for i := from; i <= to; i++ {
		buttons += fmt.Sprintf("%d. ⚪ %s%d =%s%d|", i, prefix, i, list, i-1)
	}
	return buttons
}

const listEnd = "🗄 Archived =threadsa0|"

func TestTheListOfThreadsHasPages(t *testing.T) {
	for _, test := range []struct {
		count int
		older string
		pages []string // by "Older"
	}{
		{0, "", nil},
		{8, "", []string{numbered("", "n", 1, 8) + listEnd + "‹ Back =start"}},
		{9, "", []string{numbered("", "n", 1, 8) + "Older › =threads8|" + listEnd + "‹ Back =start", numbered("", "n", 9, 9) + listEnd + "‹ Back =threads0"}},
		{60, "", append([]string{numbered("", "n", 1, 8) + "Older › =threads8|" + listEnd + "‹ Back =start"}, numbered("", "n", 9, 16)+"Older › =threads16|"+listEnd+"‹ Back =threads0")},
		{9, "2026-01-01", []string{numbered("", "n", 1, 8) + "Older › =threads8|" + listEnd + "‹ Back =start", numbered("", "n", 9, 9) + strings.NewReplacer("1. ⚪ o1 =0", "10. ⚪ o1 =9", "2. ⚪ o2 =1", "11. ⚪ o2 =10", "3. ⚪ o3 =2", "12. ⚪ o3 =11").Replace(numbered("", "o", 1, 3)) + listEnd + "‹ Back =threads0"}},
		{0, "2026-01-01", []string{numbered("", "o", 1, 3) + listEnd + "‹ Back =start"}},
		{8, "2026-01-01", []string{numbered("", "n", 1, 8) + "Older › =threads8|" + listEnd + "‹ Back =start", strings.NewReplacer("1. ⚪ o1 =0", "9. ⚪ o1 =8", "2. ⚪ o2 =1", "10. ⚪ o2 =9", "3. ⚪ o3 =2", "11. ⚪ o3 =10").Replace(numbered("", "o", 1, 3)) + listEnd + "‹ Back =threads0"}},
	} {
		t.Run(fmt.Sprint(test.count, test.older), func(t *testing.T) {
			x := withLists(t, ipc.T3Answer{Threads: manyThreads("n", test.count, "idle"), Folders: []string{"/work"}, Older: test.older},
				map[string]ipc.T3Answer{ipc.T3Older: {Threads: manyThreads("o", 3, "idle")}})
			card := sendT3(t, x.Broker, x.ch)
			if offers := strings.Contains(t3Labels(card.Buttons), "💬 Continue a thread =threads"); offers != (len(test.pages) > 0) || offers == strings.Contains(t3Labels(card.Buttons), "🗄 Archived threads =threadsa0") {
				t.Errorf("the card has %s", t3Labels(card.Buttons))
			}
			choice := t3ViewThreads
			for _, want := range test.pages {
				if _, buttons := x.turns(t, card, choice); buttons != want {
					t.Errorf("%s shows\n%s, want\n%s", choice, buttons, want)
				}
				choice = t3ViewThreads + fmt.Sprint(8)
			}
			if test.older != "" {
				if asked := <-x.requests; asked.Action != ipc.T3Older || asked.Cursor != test.older {
					t.Errorf("asked for %+v", asked)
				}
			}
			x.asksNothing(t)
		})
	}
}

func TestAPageThatIsGoneSaysSo(t *testing.T) {
	stale := map[string]ipc.T3Answer{ipc.T3Older: {Err: "This list is out of date. Send /t3 again."}}
	x := withLists(t, ipc.T3Answer{Threads: manyThreads("n", 1, "idle"), Older: "2026-01-01"}, stale)
	card := sendT3(t, x.Broker, x.ch)
	if text, buttons := x.turns(t, card, "threads"); text != "Which thread should go on here?\n\n1. ⚪ n1\n\nTo look for one, send /t3 find and some words.\n\nThe older threads are missing: This list is out of date. Send /t3 again." || buttons != numbered("", "n", 1, 1)+listEnd+"‹ Back =start" {
		t.Errorf("with a recent one: %q with %s", text, buttons)
	}
	x = withLists(t, ipc.T3Answer{Threads: manyThreads("n", 8, "idle"), Older: "2026-01-01"}, stale)
	card = sendT3(t, x.Broker, x.ch)
	if text, buttons := x.turns(t, card, "threads8"); text != "This list is out of date. Send /t3 again." || buttons != "‹ Back =start" {
		t.Errorf("shows %q with %s", text, buttons)
	}
}

func TestAnOlderPageWithNothingNewOffersTheNext(t *testing.T) {
	x := withLists(t, ipc.T3Answer{Threads: manyThreads("n", 2, "idle"), Older: "first"}, map[string]ipc.T3Answer{ipc.T3Older: {Threads: manyThreads("n", 2, "idle"), Older: "second"}})
	card := sendT3(t, x.Broker, x.ch)
	if _, buttons := x.turns(t, card, "threads"); buttons != numbered("", "n", 1, 2)+"Older › =threads0|"+listEnd+"‹ Back =start" {
		t.Errorf("shows %s", buttons)
	}
	x.turns(t, card, "threads0")
	<-x.requests
	if asked := <-x.requests; asked.Cursor != "second" {
		t.Errorf("then asked for %+v", asked)
	}
}

// A number means the same thread however long the card stands.
func TestATapOnAnOlderPageStillMeansItsThread(t *testing.T) {
	x := withLists(t, ipc.T3Answer{Threads: manyThreads("n", 8, "idle"), Older: "2026-01-01"},
		map[string]ipc.T3Answer{ipc.T3Older: {Threads: append(manyThreads("n", 1, "idle"), manyThreads("o", 2, "idle")...)}, ipc.T3Archived: {Threads: manyThreads("a", 9, ipc.T3IsArchived)}})
	card := sendT3(t, x.Broker, x.ch)
	x.turns(t, card, "threads8")
	x.turns(t, card, "threadsa0")
	<-x.requests
	<-x.requests
	x.tap(card, "9")
	if pick := <-x.requests; pick.Action != ipc.T3Connect || pick.ThreadID != "thread:o2" {
		t.Errorf("picked %+v", pick)
	}
}

func TestAnArchivedThreadIsBroughtBackFirst(t *testing.T) {
	x := withLists(t, ipc.T3Answer{Threads: manyThreads("n", 2, "idle")}, map[string]ipc.T3Answer{ipc.T3Archived: {Threads: manyThreads("a", 9, ipc.T3IsArchived)}, ipc.T3Unarchive: {Text: "It is in Auto mode."}})
	card := sendT3(t, x.Broker, x.ch)
	text, buttons := x.turns(t, card, "threadsa0")
	if !strings.HasPrefix(text, "🗄 Archived. Which thread should go on here?\n\n1. 🗄 a1\n") || !strings.HasSuffix(buttons, "|8. 🗄 a8 =a7|Older › =threadsa8|‹ Back =threads") {
		t.Errorf("shows %q with %s", text, buttons)
	}
	if _, buttons := x.turns(t, card, "threadsa8"); buttons != "9. 🗄 a9 =a8|‹ Back =threadsa0" {
		t.Errorf("then %s", buttons)
	}
	if text, buttons := x.turns(t, card, "a8"); text != "“a9” is archived." || buttons != "Bring it back and connect it =back-a8|‹ Back =threadsa8" {
		t.Errorf("the pick shows %q with %s", text, buttons)
	}
	if asked := <-x.requests; asked.Action != ipc.T3Archived {
		t.Errorf("asked for %+v", asked)
	}
	x.asksNothing(t)
	if alert := x.tap(card, "back-1"); alert != t3AnswerGone { // that one isn't archived
		t.Errorf("a wrong choice: %q", alert)
	}
	x.tap(card, "back-a8")
	x.waitForCard(t, "✅ Connected to “a9”.\nIt is in Auto mode.")
	if pick := <-x.requests; pick.Action != ipc.T3Unarchive || pick.ThreadID != "thread:a9" || pick.Attach == nil {
		t.Errorf("asked for %+v", pick)
	}
}

func TestTheArchiveCanBeEmpty(t *testing.T) {
	x := withLists(t, ipc.T3Answer{Folders: []string{"/work"}}, nil)
	card := sendT3(t, x.Broker, x.ch)
	if text, buttons := x.turns(t, card, "threadsa0"); text != "No thread is archived." || buttons != "‹ Back =start" {
		t.Errorf("shows %q with %s", text, buttons)
	}
}

func TestFindShowsLinesOnlyInPrivate(t *testing.T) {
	found := func() map[string]ipc.T3Answer {
		threads := append(manyThreads("n", 1, "idle"), manyThreads("a", 1, ipc.T3IsArchived)...)
		threads[0].Line = "the secret\nof the invoice"
		return map[string]ipc.T3Answer{ipc.T3Find: {Threads: threads, Text: "The archived threads are missing."}}
	}
	const line = "\n    the secret of the invoice"
	for name, test := range map[string]struct {
		isGuest, hasLine bool
		chat             int64
	}{
		"a group":         {false, false, guestTestGroup},
		"one with guests": {true, true, guestTestOwner}, // its card stands in the owner's private chat
	} {
		t.Run(name, func(t *testing.T) {
			x := withLists(t, ipc.T3Answer{Threads: manyThreads("n", 1, "idle")}, found())
			if test.isGuest {
				x.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
			}
			card := saysT3(t, x.Broker, x.ch, "/t3 find  the   invoice")
			if asked := <-x.requests; asked.Action != ipc.T3Find || asked.Query != "the invoice" {
				t.Errorf("asked for %+v", asked)
			}
			if card.ChatID != test.chat || strings.Contains(card.Text, line) != test.hasLine || strings.Contains(card.Text, "secret") != test.hasLine {
				t.Errorf("in %d: %q", card.ChatID, card.Text)
			}
			if !strings.Contains(card.Text, "🔎 “the invoice”. Which thread should go on") || !strings.HasSuffix(card.Text, "\n\nThe archived threads are missing.") {
				t.Errorf("it says %q", card.Text)
			}
			if got := t3Labels(card.Buttons); got != "1. ⚪ n1 =f0|2. 🗄 a1 =f1|🗄 Archived =threadsa0|‹ Back =start" {
				t.Errorf("buttons: %s", got)
			}
			for _, choice := range []string{"start", "threadsf0", "f1"} {
				if text, _ := x.turns(t, card, choice); strings.Contains(text, "secret") != (test.hasLine && choice == "threadsf0") {
					t.Errorf("%s shows %q", choice, text)
				}
			}
			x.tap(card, "back-f1")
			if pick := <-x.requests; pick.Action != ipc.T3Unarchive || pick.ThreadID != "thread:a1" {
				t.Errorf("picked %+v", pick)
			}
		})
	}
}

func TestTheOwnersPrivateChatFindsLines(t *testing.T) {
	x := withLists(t, ipc.T3Answer{}, map[string]ipc.T3Answer{ipc.T3Find: {Threads: []ipc.T3Thread{{ID: "a", Title: "A", Line: "the invoice"}}}})
	card := &t3Card{chat: RouteKey{Channel: "telegram", ChatID: guestTestOwner}}
	if err := x.findForT3Card(card, "invoice"); err != nil || card.found[0].Line != "the invoice" {
		t.Errorf("found %+v, %v", card.found, err)
	}
}

func TestWhatFindSays(t *testing.T) {
	x := withLists(t, ipc.T3Answer{Threads: manyThreads("n", 1, "idle")}, nil)
	const tooShort = "Put 2 to 200 characters behind it, such as: /t3 find invoice"
	for query, isFine := range map[string]bool{"": false, " x ": false, "ok": true, strings.Repeat("ab", 100): true, strings.Repeat("x", 300): false, strings.Repeat("😀", 101): false} {
		said := saysT3(t, x.Broker, x.ch, "/t3 find "+query)
		if isFine != (said.Text != tooShort) {
			t.Errorf("%.20q: %q", query, said.Text)
		}
		if isFine {
			<-x.requests
		}
	}
	x.asksNothing(t)
	said := saysT3(t, x.Broker, x.ch, "/t3 find invoice")
	if want := "Nothing found for “invoice”. The messages of archived threads aren't searched."; said.Text != want || t3Labels(said.Buttons) != "🗄 Archived =threadsa0|‹ Back =start" {
		t.Errorf("without a match: %q with %s", said.Text, t3Labels(said.Buttons))
	}
	if text, _ := x.turns(t, said, "threads"); !strings.HasSuffix(text, "\n\nTo look for one, send /t3 find and some words.") {
		t.Errorf("the list says %q", text)
	}
}

func TestAPageOfLongNamesFitsInOneMessage(t *testing.T) {
	for _, letter := range []string{"x", "😀"} {
		b, _ := t3Broker(t)
		long := strings.Repeat(letter, 250)
		thread := ipc.T3Thread{Title: long, Folder: "/" + long, UsedAt: "2026-01-01T00:00:00Z", State: "waiting for your approval", NeedsUser: true, Line: long}
		b.mutateMappings(func(mf *mappings.MappingsFile) {
			mf.UpsertTopic("telegram", mappings.Topic{ChatID: guestTestGroup, TopicID: 281, Name: strings.Repeat(letter, 64)})
		})
		card := &t3Card{query: strings.Repeat("ab", 100), missing: "T3's search didn't work, so these are only titles. The archived threads are missing.",
			about: "Session in guest group " + strings.Repeat("g", 128) + " › " + strings.Repeat("t", 128),
			taken: "Now it has “" + t3ThreadName(thread) + "”. That thread stays in T3, but leaves this chat."}
		for i := range t3CardThreads {
			thread.ID = fmt.Sprint(i)
			b.Routes.Claim(t3TestTopic, &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 71, Thread: thread.ID})
			card.chats = b.t3Chats(RouteKey{}, t3TestTopic)
			b.Routes.Release(t3TestTopic, 71)
			card.found = append(card.found, thread)
		}
		name := card.chats[thread.ID]
		for _, one := range card.found {
			card.chats[one.ID] = name
		}
		if text, _ := card.view("id", "threadsf0", time.Now()); utf16Len(text) > 4096 || !strings.Contains(text, name) || !strings.Contains(text, "\n8. ") {
			t.Errorf("%d units with the chat %q", utf16Len(text), name)
		}
	}
}

func TestFindSaysWhoLosesTheChat(t *testing.T) {
	x := withLists(t, ipc.T3Answer{Threads: manyThreads("n", 1, "idle")}, map[string]ipc.T3Answer{ipc.T3Find: {Threads: manyThreads("n", 1, "idle")}})
	x.Routes.Claim(t3TestTopic, &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 71, Thread: "thread:other"})
	if card := saysT3(t, x.Broker, x.ch, "/t3 find n1"); !strings.Contains(card.Text, "A T3 thread has it now. It stays in T3, but leaves this chat.") {
		t.Errorf("it says %q", card.Text)
	}
}

func TestArchiveIsAskedFirst(t *testing.T) {
	x, card, _ := threadsPage(t, nil)
	x.answer = func(req ipc.T3Request) ipc.T3Answer {
		if req.Agreed == "" {
			return ipc.T3Answer{Text: "Archive this thread?", IsQuestion: true, Asked: "Archive this thread?"}
		}
		return ipc.T3Answer{Text: "Archived."}
	}
	x.tap(card, t3PickArchive)
	x.waitForCard(t, "Archive this thread?")
	if got := x.lastButtons(); got != "Archive it =anyway|‹ Back =start" {
		t.Errorf("the question's buttons: %s", got)
	}
	edits := x.ch.editCallsSnapshot()
	card.Buttons = edits[len(edits)-1].Buttons
	x.tap(card, t3PickAnyway)
	x.waitForCard(t, "Archived.")
	<-x.requests
	if yes := <-x.requests; yes.Action != ipc.T3Archive || yes.Agreed != "Archive this thread?" || yes.ThreadID != "thread:1" {
		t.Errorf("asked for %+v", yes)
	}
}

func TestTheThreadOfAChatComesBack(t *testing.T) {
	x, card, _ := threadsPage(t, func(s *ipc.AgentStatus) { s.State, s.Since = ipc.T3IsArchived, time.Now() })
	x.answer = func(ipc.T3Request) ipc.T3Answer { return ipc.T3Answer{Text: "The thread is back in T3."} }
	x.tap(card, t3PickReturn)
	x.waitForCard(t, "The thread is back in T3.")
	if asked := <-x.requests; asked.Action != ipc.T3Unarchive || asked.ThreadID != "thread:1" || asked.Attach != nil {
		t.Errorf("asked for %+v", asked)
	}
}

func TestOnlyAnOperatorSearches(t *testing.T) {
	x := withLists(t, ipc.T3Answer{Threads: manyThreads("n", 1, "idle"), Older: "2026-01-01"}, nil)
	card := sendT3(t, x.Broker, x.ch)
	for _, choice := range []string{"threads", "threads8", "threadsa0", "0"} {
		tapT3(x.Broker, card, choice, guestTestMember, 900)
		if answers := x.taps.answersSnapshot(); answers[len(answers)-1].Text != t3AnswerNotOperator {
			t.Errorf("%s: %+v", choice, answers)
		}
	}
	x.asksNothing(t)
	in := messageFrom(guestTestGroup, guestTestMember, 1, "/t3 find invoice")
	in.TopicID = topicPointer(t3TestTopic)
	NewBrokerHost(x.Broker, "telegram").HandleCommand(in)
	time.Sleep(50 * time.Millisecond)
	x.asksNothing(t)
}
