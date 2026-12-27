package broker

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// threadsPage is a topic that thread:1 has, with its card open on the page "This thread".
func threadsPage(t *testing.T, change func(*ipc.AgentStatus)) (x *sessionTest, card c3types.ReplyArgs, page c3types.EditArgs) {
	t.Helper()
	x = newSessionTest(t)
	x.Routes.Claim(t3TestTopic, &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 71, Thread: "thread:1"})
	status := ipc.AgentStatus{Title: "Fix the login", Folder: "/work/shop", Agent: "Claude Code", Model: "claude-opus-4-1", Mode: "auto", State: "idle", CanRestart: true}
	if change != nil {
		change(&status)
	}
	then := x.answer
	x.answer = func(req ipc.T3Request) ipc.T3Answer {
		if req.Action == ipc.T3Status {
			return ipc.T3Answer{Status: &status}
		}
		return then(req)
	}
	card = sendT3(t, x.Broker, x.ch)
	return x, card, x.opens(t, card)
}

// opens taps "This thread" and returns what the card shows then.
func (x *sessionTest) opens(t *testing.T, card c3types.ReplyArgs) c3types.EditArgs {
	t.Helper()
	before := len(x.ch.editCallsSnapshot())
	x.tap(card, t3ViewThis)
	waitUntil(t, "the page", func() bool { return len(x.ch.editCallsSnapshot()) > before })
	if asked := <-x.requests; asked.Action != ipc.T3Status || asked.ThreadID != "thread:1" {
		t.Errorf("asked for %+v", asked)
	}
	edits := x.ch.editCallsSnapshot()
	return edits[len(edits)-1]
}

func (x *sessionTest) lastButtons() string {
	edits := x.ch.editCallsSnapshot()
	return t3Labels(edits[len(edits)-1].Buttons)
}

const pageButtons = "🔄 Restart the agent =restart|🔌 Let go of this chat =letgo|🗄 Archive =archive|‹ Back =start"

func (x *sessionTest) waits(t *testing.T, count int) {
	t.Helper()
	for i := range count {
		in := messageFrom(guestTestGroup, guestTestOwner, int64(50+i), "go on")
		in.TopicID = topicPointer(t3TestTopic)
		if err := x.Queue.Append(queueRouteKey(t3TestTopic), in); err != nil {
			t.Fatal(err)
		}
	}
}

func TestThePageTellsHowTheThreadIs(t *testing.T) {
	at := time.Now().Add(-time.Minute)
	for name, test := range map[string]struct {
		change        func(*ipc.AgentStatus)
		text, buttons string
	}{
		"idle": {nil, "“Fix the login” · shop\nClaude Code · Opus 4.1\n⚪ idle · asks first (Auto)", pageButtons},
		"with effort and switches": {func(s *ipc.AgentStatus) { s.Effort, s.Options = "High", []string{"Fast mode", "Context window: 1M"} },
			"“Fix the login” · shop\nClaude Code · Opus 4.1 · High · Fast mode · Context window: 1M\n⚪ idle · asks first (Auto)", pageButtons},
		"new": {func(s *ipc.AgentStatus) { s.State = "" }, "“Fix the login” · shop\nClaude Code · Opus 4.1\nasks first (Auto)", pageButtons},
		"at work": {func(s *ipc.AgentStatus) {
			s.State, s.Since, s.Work = "working", at, []ipc.AgentWork{{Title: "npm run dev"}, {Title: "a review"}}
		}, "“Fix the login” · shop\nClaude Code · Opus 4.1\n🟢 working since " + statusClock(at) + " · asks first (Auto)\nStill running: npm run dev, a review", pageButtons},
		"with older tools": {func(s *ipc.AgentStatus) { s.HasOldTools = true },
			"“Fix the login” · shop\nClaude Code · Opus 4.1\n⚪ idle · asks first (Auto)\nC3's tools in this agent: older. A restart brings the new ones.", pageButtons},
		"Codex": {func(s *ipc.AgentStatus) { s.Agent, s.Model, s.CanRestart, s.HasOldTools = "Codex", "gpt", false, true },
			"“Fix the login” · shop\nCodex · gpt\n⚪ idle · asks first (Auto)\nC3's tools in this agent: older. The new ones come once no Codex thread has worked for 10 minutes.", strings.Join(strings.Split(pageButtons, "|")[1:], "|")},
		"archived": {func(s *ipc.AgentStatus) { s.State, s.Since, s.CanRestart = ipc.T3IsArchived, at, false },
			"“Fix the login” · shop\nClaude Code · Opus 4.1\n🗄 archived since " + statusClock(at) + " · asks first (Auto)", "🔌 Let go of this chat =letgo|🗄 Bring it back =return|‹ Back =start"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, page := threadsPage(t, test.change); page.Text != test.text || t3Labels(page.Buttons) != test.buttons {
				t.Errorf("shows %q with %s", page.Text, t3Labels(page.Buttons))
			}
		})
	}

	x, card, _ := threadsPage(t, nil)
	x.waits(t, 2)
	x.answer = func(ipc.T3Request) ipc.T3Answer { return ipc.T3Answer{Err: "T3 isn't running."} }
	if page := x.opens(t, card); page.Text != "C3 can't tell how the thread is: T3 isn't running.\n2 messages wait for it." || t3Labels(page.Buttons) != "🔌 Let go of this chat =letgo|‹ Back =start" {
		t.Errorf("without T3: %q with %s", page.Text, t3Labels(page.Buttons))
	}
}

func TestAPageThatComesLateDoesNotReplaceALaterView(t *testing.T) {
	x, card, _ := threadsPage(t, nil)
	isAsked, mayAnswer := make(chan bool), make(chan bool)
	x.answer = func(ipc.T3Request) ipc.T3Answer {
		isAsked <- true
		<-mayAnswer
		return ipc.T3Answer{Status: &ipc.AgentStatus{Title: "late"}}
	}
	x.tap(card, t3ViewThis)
	<-isAsked
	x.tap(card, "threads")
	close(mayAnswer)
	time.Sleep(50 * time.Millisecond)
	if got := lastEdit(x.ch); !strings.HasPrefix(got, "Which thread") {
		t.Errorf("the card shows %q", got)
	}
}

func TestAChatWithoutAThreadHasNoPage(t *testing.T) {
	x := newSessionTest(t)
	card := sendT3(t, x.Broker, x.ch)
	for _, choice := range []string{t3ViewThis, t3PickRestart, t3PickLetGo, t3PickAnyway, t3ViewAsked} {
		if alert := x.tap(card, choice); alert != t3AnswerGone {
			t.Errorf("%s: %q", choice, alert)
		}
	}
	x.asksNothing(t)
}

func TestWhatCutsSomethingOffIsAskedFirst(t *testing.T) {
	x, card, _ := threadsPage(t, nil)
	const asks, asked1 = "Still running: npm run dev. A restart cuts that off.", "the question and all that it is about"
	x.answer = func(req ipc.T3Request) ipc.T3Answer {
		if req.Agreed != asked1 {
			return ipc.T3Answer{Text: asks, IsQuestion: true, Asked: asked1}
		}
		return ipc.T3Answer{Text: "The agent starts again."}
	}
	x.tap(card, t3PickRestart)
	x.waitForCard(t, asks)
	asked := <-x.requests
	if asked.Action != ipc.T3Restart || asked.ThreadID != "thread:1" || asked.Agreed != "" || asked.Chat != ipc.RouteID("telegram", guestTestGroup, topicPointer(t3TestTopic)) {
		t.Errorf("asked for %+v", asked)
	}
	if got := x.lastButtons(); got != "Restart anyway =anyway|‹ Back =start" {
		t.Errorf("the question's buttons: %s", got)
	}
	if alert := x.tap(card, t3PickAnyway); alert != t3AnswerGone { // a tap on the card as it was before
		t.Errorf("a late tap: %q", alert)
	}
	edits := x.ch.editCallsSnapshot()
	card.Buttons = edits[len(edits)-1].Buttons
	x.tap(card, t3PickAnyway)
	x.waitForCard(t, "The agent starts again.")
	if again := <-x.requests; again.Agreed != asked1 || again.Action != ipc.T3Restart {
		t.Errorf("then for %+v", again)
	}
	if alert := x.tap(card, t3PickAnyway); alert != t3AnswerGone {
		t.Errorf("twice: %q", alert)
	}
}

// Whoever goes elsewhere on the card hasn't said yes, also if the question still stands on another device.
func TestAQuestionIsForgottenElsewhereOnTheCard(t *testing.T) {
	for _, choice := range []string{t3ViewStart, t3ViewThis, t3ViewThreads, t3NewsOn} {
		x, card, _ := threadsPage(t, nil)
		status := x.answer
		x.answer = func(req ipc.T3Request) ipc.T3Answer {
			if req.Action == ipc.T3Status {
				return status(req)
			}
			return ipc.T3Answer{Text: "It works right now.", IsQuestion: true, Asked: "it"}
		}
		x.tap(card, t3PickRestart)
		x.waitForCard(t, "It works right now.")
		<-x.requests
		edits := x.ch.editCallsSnapshot()
		card.Buttons = edits[len(edits)-1].Buttons
		x.tap(card, choice)
		waitUntil(t, "the view", func() bool { return len(x.ch.editCallsSnapshot()) > len(edits) })
		if choice == t3ViewThis {
			<-x.requests
		}
		if alert := x.tap(card, t3PickAnyway); alert != t3AnswerGone {
			t.Errorf("after %s: %q", choice, alert)
		}
		x.asksNothing(t)
	}
}

func TestTheQuestionAboutASessionIsForgottenToo(t *testing.T) {
	x, card, _ := threadsPage(t, nil)
	id, _, _ := strings.Cut(strings.TrimPrefix(card.Buttons[0][0].Data, t3CardPrefix), ":")
	made := x.t3CardOf(id)
	made.mu.Lock()
	made.recent = &ipc.T3Session{Agent: "claude", ID: "s"}
	made.mu.Unlock()
	x.tap(card, t3ViewStart)
	if alert := x.tap(card, t3PickSure); alert != t3AnswerGone {
		t.Errorf("a late yes: %q", alert)
	}
	x.asksNothing(t)
}

func TestHowAnActEnds(t *testing.T) {
	for name, test := range map[string]struct {
		choice string
		answer ipc.T3Answer
		waits  int
		want   string
	}{
		"refused":        {t3PickRestart, ipc.T3Answer{Err: "T3 isn't running."}, 0, "❌ Not restarted: T3 isn't running."},
		"in doubt":       {t3PickRestart, ipc.T3Answer{Err: "The connection ended", IsUnsure: true}, 0, "❔ The connection ended. C3 doesn't know whether it worked; send /t3 to look."},
		"let go":         {t3PickLetGo, ipc.T3Answer{Text: "The chat is free now."}, 0, "The chat is free now."},
		"one waits":      {t3PickLetGo, ipc.T3Answer{Text: "The chat is free now."}, 1, "The chat is free now.\n1 message waits in the chat, for whoever gets it next."},
		"some wait":      {t3PickLetGo, ipc.T3Answer{Text: "The chat is free now."}, 3, "The chat is free now.\n3 messages wait in the chat, for whoever gets it next."},
		"at length":      {t3PickLetGo, ipc.T3Answer{Text: strings.Repeat("x", 5000)}, 0, strings.Repeat("x", 3999) + "…"},
		"let go refused": {t3PickLetGo, ipc.T3Answer{Err: "a message is on its way"}, 3, "❌ Not let go: a message is on its way."},
	} {
		t.Run(name, func(t *testing.T) {
			x, card, _ := threadsPage(t, nil)
			x.waits(t, test.waits)
			x.answer = func(ipc.T3Request) ipc.T3Answer { return test.answer }
			x.tap(card, test.choice)
			waitUntil(t, "the result", func() bool { return lastEdit(x.ch) == test.want })
			if x.lastButtons() != "" {
				t.Errorf("it keeps %s", x.lastButtons())
			}
		})
	}
}

func TestAnActIsOnlyForTheThreadOfTheCard(t *testing.T) {
	x, card, _ := threadsPage(t, nil)
	tapT3(x.Broker, card, t3PickRestart, guestTestMember, 900)
	if answers := x.taps.answersSnapshot(); answers[len(answers)-1].Text != t3AnswerNotOperator {
		t.Errorf("a guest's tap: %+v", answers)
	}
	x.Routes.Claim(t3TestTopic, &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 72, Thread: "thread:2"})
	x.Routes.Release(t3TestTopic, 71)
	x.Routes.Claim(t3TestTopic, &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 72, Thread: "thread:2"})
	x.tap(card, t3PickRestart)
	x.waitForCard(t, "⌛ Not restarted: the chat doesn't have this thread any more.")
	x.asksNothing(t)
}

func TestThePageOfAGuestChatIsTheOwners(t *testing.T) {
	x, card, _ := threadsPage(t, nil)
	x.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
	for _, choice := range []string{t3ViewThis, t3PickLetGo, "threads"} { // the card stands where guests read now
		if alert := x.tap(card, choice); alert != t3AnswerGone {
			t.Errorf("%s: %q", choice, alert)
		}
	}
	x.asksNothing(t)
	card = sendT3(t, x.Broker, x.ch)
	page := x.opens(t, card)
	if page.ChatID != guestTestOwner || !strings.HasPrefix(page.Text, "Session in guest group ") || !strings.Contains(t3Labels(page.Buttons), "🔌 Let go of that chat =letgo") {
		t.Errorf("in %d: %q with %s", page.ChatID, page.Text, t3Labels(page.Buttons))
	}
	x.tap(card, t3PickLetGo)
	x.waitForCard(t, "Session in guest group ")
	if asked := <-x.requests; asked.Action != ipc.T3LetGo || asked.Chat != ipc.RouteID("telegram", guestTestGroup, topicPointer(t3TestTopic)) {
		t.Errorf("asked for %+v", asked)
	}
}

// T3's answer can take a while, and a guest write meanwhile.
func TestGuestsDoNotReadWhatComesLate(t *testing.T) {
	for _, choice := range []string{t3ViewThis, t3PickRestart, t3PickLetGo, "threadsa0"} {
		t.Run(choice, func(t *testing.T) {
			x, card, _ := threadsPage(t, nil)
			x.answer = func(ipc.T3Request) ipc.T3Answer {
				x.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
				return ipc.T3Answer{Text: "Still running: secret", IsQuestion: choice == t3PickRestart, Threads: []ipc.T3Thread{{Title: "secret"}}}
			}
			x.tap(card, choice)
			x.waitForCard(t, "This chat has guests by now.")
			if got := x.lastButtons(); got != "" {
				t.Errorf("it keeps %s", got)
			}
		})
	}
	t.Run("a new card", func(t *testing.T) {
		x := withLists(t, ipc.T3Answer{Threads: manyThreads("n", 1, "idle")}, nil)
		card := &t3Card{target: t3TestTopic, chat: t3TestTopic}
		x.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
		if err := x.showT3Card(card, func(string) (string, [][]c3types.Button) { return "secret", nil }); err == nil || len(x.ch.sendRepliesSnapshot()) != 0 {
			t.Errorf("it was sent: %v", err)
		}
	})
}

func TestStatusTellsOfOlderTools(t *testing.T) {
	card := statusCard{Agent: &ipc.AgentStatus{CanRestart: true, HasOldTools: true}}
	if got := drawNotes(card); got != "- 🧰 C3's tools in this agent: older. A restart brings the new ones." {
		t.Errorf("the notes: %q", got)
	}
}
