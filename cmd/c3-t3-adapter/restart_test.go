package main

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

// atRest is a thread whose turn has ended, with an agent that lives and one that doesn't.
const atRest = `{"thread":{"activeProviderThreadId":"p1"},"runs":[{"id":"run:1","status":"completed"}],"subagents":[],"runtimeRequests":[],` +
	`"providerThreads":[{"id":"p1","driver":"claudeAgent","nativeThreadRef":{"nativeId":"abc"}}],"providerSessions":[{"id":"s1","driver":"claudeAgent","status":"ready"},{"id":"s2","driver":"claudeAgent","status":"stopped"}]}`

const (
	withRun      = `{"id":"run:1","status":"running"}`
	withTask     = `{"id":"p1","pendingBackgroundTasks":[{"taskId":"t","kind":"command","description":"npm run dev"}],`
	goesOnLater  = `"thread":{"limitRecovery":{"runId":"run:1","resetAt":"2099-01-01T00:00:00Z","autoResume":true},`
	taskQuestion = "Still running: npm run dev. A restart cuts that off."
)

// hitsItsLimit is a thread that T3 goes on with by itself when the usage limit of its last turn ends.
func (f *fakeT3) hitsItsLimit() {
	f.set(func() {
		f.projection = strings.NewReplacer(`"thread":{`, goesOnLater, `"completed"`, `"failed"`).Replace(atRest)
	})
}

// now changes one thing in the thread at rest. T3's answer has that from here on.
func (f *fakeT3) now(old, new string) {
	f.set(func() { f.projection = strings.Replace(atRest, old, new, 1) })
}

// ended are the agents that C3 had T3 end.
func (f *fakeT3) ended() (sessions []string) {
	for _, command := range f.taken() {
		if command["type"] == "provider-session.detach" {
			sessions = append(sessions, command["providerSessionId"].(string))
		}
	}
	return sessions
}

// asks sends a request of the card of the thread's topic.
func (a *adapter) asks(t *testing.T, action, agreed string) (ipc.T3Answer, string) {
	t.Helper()
	answer, err := a.answer(t.Context(), ipc.T3Request{ID: "ask", Action: action, ThreadID: threadID, Chat: routeID(alpha()), Agreed: agreed})
	if err != nil {
		return answer, err.Error()
	}
	return answer, ""
}

func shortly(t *testing.T) {
	usual := actWithin
	actWithin = 300 * time.Millisecond
	t.Cleanup(func() { actWithin = usual })
}

func TestARestartAsksBeforeItCutsAnythingOff(t *testing.T) {
	const (
		cuts    = " A restart cuts that off."
		canCut  = " A restart can cut that off."
		held    = `"completed"},{"id":"run:2","status":"queued","queueHeld":true}`
		isCodex = `"driver":"codex","status":"ready"`
	)
	for name, test := range map[string]struct {
		old, new   string // in the thread at rest
		agreed     string
		text, err  string
		isQuestion bool
		ends       bool
	}{
		"at rest":                      {text: restartedText, ends: true},
		"at work":                      {old: `{"id":"run:1","status":"completed"}`, new: withRun, text: "It works right now." + cuts, isQuestion: true},
		"at work, and agreed":          {old: `{"id":"run:1","status":"completed"}`, new: withRun, agreed: "It works right now." + cuts + "\nrun:1", text: restartedText, ends: true},
		"at work on another turn":      {old: `{"id":"run:1","status":"completed"}`, new: withRun, agreed: "It works right now." + cuts + "\nrun:0", text: "It works right now." + cuts, isQuestion: true},
		"with a message that goes in":  {old: `"completed"}`, new: `"completed"},{"id":"run:2","status":"queued"}`, text: "A message waits in it." + canCut, isQuestion: true},
		"with one that T3 holds back":  {old: `"completed"}`, new: held, text: "A message waits in it." + canCut, isQuestion: true},
		"with that, and agreed":        {old: `"completed"}`, new: held, agreed: "A message waits in it." + canCut + "\nrun:2", text: restartedText, ends: true},
		"with an approval":             {old: `"runtimeRequests":[`, new: `"runtimeRequests":[{"kind":"command","status":"pending"}`, text: "It waits for your approval." + cuts, isQuestion: true},
		"with a question":              {old: `"runtimeRequests":[`, new: `"runtimeRequests":[{"kind":"user_input","status":"pending"}`, text: "It waits for your answer." + cuts, isQuestion: true},
		"with background work":         {old: `{"id":"p1",`, new: withTask, text: taskQuestion, isQuestion: true},
		"with it, and agreed":          {old: `{"id":"p1",`, new: withTask, agreed: taskQuestion + "\nt", text: restartedText, ends: true},
		"with other work than that":    {old: `{"id":"p1",`, new: withTask, agreed: "Still running: a review." + cuts + "\ns", text: taskQuestion, isQuestion: true},
		"with a subagent":              {old: `"subagents":[`, new: `"subagents":[{"id":"s","title":"a review","status":"running"}`, text: "Still running: a review." + cuts, isQuestion: true},
		"with several of these":        {old: `"completed"}],"subagents":[`, new: held + `],"subagents":[{"id":"s","title":"a review","status":"running"}`, text: "A message waits in it; still running: a review." + cuts, isQuestion: true},
		"with runs that C3 can't read": {old: `"runs":[`, new: `"runs":{},"x":[`, err: errUnclear.Error()},
		"nor its agents":               {old: `"providerSessions"`, new: `"x"`, err: errUnclear.Error()},
		"archived":                     {old: `"thread":{`, new: `"thread":{"archivedAt":"2026-01-01T00:00:00Z",`, err: errIsArchived.Error()},
		"Codex":                        {old: `"driver":"claudeAgent","status":"ready"`, new: isCodex, err: errIsShared.Error()},
		"Codex at work, and agreed":    {old: `"completed"}],"subagents":[],"runtimeRequests":[],"providerThreads":[{"id":"p1","driver":"claudeAgent","nativeThreadRef":{"nativeId":"abc"}}],"providerSessions":[{"id":"s1","driver":"claudeAgent","status":"ready"`, new: `"running"}],"subagents":[],"runtimeRequests":[],"providerThreads":[{"id":"p1"}],"providerSessions":[{"id":"s1",` + isCodex, agreed: "It works right now." + cuts + "\nrun:1", err: errIsShared.Error()},
		"another that shares one":      {old: `"status":"ready"`, new: `"status":"ready","capabilities":{"sessions":{"supportsMultipleProviderThreadsPerSession":true}}`, err: errIsShared.Error()},
		"one that names no abilities":  {old: `"status":"ready"`, new: `"status":"ready","capabilities":null`, text: restartedText, ends: true},
		"when its agent has ended":     {old: `"ready"`, new: `"stopped"`, text: restartedText},
	} {
		t.Run(name, func(t *testing.T) {
			server, _, adapter := connectedChat(t)
			server.now(test.old, test.new)
			answer, problem := adapter.asks(t, ipc.T3Restart, test.agreed)
			if problem != test.err || problem == "" && answer.Text != test.text || answer.IsQuestion != test.isQuestion {
				t.Errorf("answered %+v, %q", answer, problem)
			}
			if ended := server.ended(); test.ends && !slices.Equal(ended, []string{"s1"}) || !test.ends && len(ended) != 0 {
				t.Errorf("ended %v", ended)
			}
			adapter.members[threadID].comesIn(t)
		})
	}
}

// The text names only the first few, but a yes is good for all that ran then, and for nothing else.
func TestAYesIsForAllThatRan(t *testing.T) {
	server, _, adapter := connectedChat(t)
	runs := func(last string) {
		var tasks []string
		for _, id := range []string{"1", "2", "3", "4", "5", last} {
			tasks = append(tasks, `{"taskId":"`+id+`","kind":"command","description":"npm run dev"}`)
		}
		server.now(`{"id":"p1",`, `{"id":"p1","pendingBackgroundTasks":[`+strings.Join(tasks, ",")+`],`)
	}
	for _, action := range []string{ipc.T3Restart, ipc.T3LetGo} {
		runs("6")
		first, _ := adapter.asks(t, action, "")
		runs("7")
		second, problem := adapter.asks(t, action, first.Asked)
		if !first.IsQuestion || !strings.Contains(first.Text, " and 1 more.") || !second.IsQuestion || second.Text != first.Text || problem != "" || len(server.ended()) != 0 {
			t.Fatalf("%s: asked %+v, then %+v, %q; ended %v", action, first, second, problem, server.ended())
		}
		if answer, problem := adapter.asks(t, action, second.Asked); answer.IsQuestion || problem != "" {
			t.Errorf("%s: at last %+v, %q", action, answer, problem)
		}
		server.set(func() { server.commands = nil })
	}
}

func TestARestartWhileT3MayHaveAMessage(t *testing.T) {
	server, _, adapter := connectedChat(t)
	server.now("", "")
	m := adapter.members[threadID]
	m.locked(func() { m.chat().Trying = &handover{ID: "x"} })
	if answer, problem := adapter.asks(t, ipc.T3Restart, ""); answer.Text != "A message is about to go in. A restart can cut that off." || !answer.IsQuestion || problem != "" || len(server.ended()) != 0 {
		t.Errorf("answered %+v, %q; ended %v", answer, problem, server.ended())
	}
}

func TestARestartThatT3DoesNotDo(t *testing.T) {
	shortly(t)
	server, _, adapter := connectedChat(t)
	server.now("", "")
	server.refuses(func(map[string]any) error { return &t3.CallError{Reason: "it won't end"} })
	if _, problem := adapter.asks(t, ipc.T3Restart, ""); !strings.Contains(problem, "it won't end") {
		t.Errorf("it says %q", problem)
	}
	server.refuses(func(map[string]any) error { return t3.ErrLost })
	if answer, problem := adapter.asks(t, ipc.T3Restart, ""); !answer.IsUnsure || problem == "" {
		t.Errorf("without an answer: %+v, %q", answer, problem)
	}
	m := adapter.members[threadID]
	m.handing.Lock()
	_, problem := adapter.asks(t, ipc.T3Restart, "")
	if m.handing.Unlock(); problem != errOnItsWay.Error() {
		t.Errorf("while a message goes in: %q", problem)
	}
	if _, err := adapter.answer(t.Context(), ipc.T3Request{Action: ipc.T3Restart, ThreadID: "other"}); !errors.Is(err, errNotConnected) {
		t.Errorf("another thread: %v", err)
	}
}

// The end of the agent, or the archive, would take away what the owner was promised for later.
func TestATurnThatT3GoesOnWithCountsAsWork(t *testing.T) {
	const words = "It goes on by itself after the usage limit."
	server, _, adapter := connectedChat(t)
	server.hitsItsLimit()
	if answer, problem := adapter.asks(t, ipc.T3Restart, ""); answer.Text != words+" A restart can cut that off." || problem != "" || !answer.IsQuestion {
		t.Errorf("a restart: %+v, %q", answer, problem)
	}
	if _, problem := adapter.asks(t, ipc.T3Archive, archiveQuestion); problem != "it goes on by itself after the usage limit" {
		t.Errorf("the archive: %q", problem)
	}
	asks, _ := adapter.asks(t, ipc.T3LetGo, "")
	if !asks.IsQuestion || !strings.HasPrefix(asks.Text, words+" If you let go now, ") {
		t.Errorf("letting go: %+v", asks)
	}
	if answer, problem := adapter.asks(t, ipc.T3LetGo, asks.Asked); problem != "" || answer.Text != letGoText+" Its agent goes on there." {
		t.Errorf("letting go all the same: %+v, %q", answer, problem)
	}
	if len(server.ended()) != 0 || server.did("thread.archive") != 0 {
		t.Errorf("T3 was told %v", server.taken())
	}

	for name, change := range map[string][]string{
		"T3 won't go on":       {`"autoResume":true`, `"autoResume":false`},
		"another turn came":    {`"failed"}`, `"failed"},{"id":"run:2","status":"completed"}`},
		"it has gone on since": {`"failed"}`, `"completed"}`},
	} {
		projection, _ := lenient[statusProjection](json.RawMessage(strings.NewReplacer(change...).Replace(server.projection)))
		if now, isKnown := doingOf(projection); !isKnown || now.words() != "" {
			t.Errorf("%s: %q", name, now.words())
		}
	}
}

// A field that only /status shows is no reason to say that something is at work.
func TestWhatC3DoesNotNeedDoesNotCountAsWork(t *testing.T) {
	for change, isFine := range map[string]bool{
		`"thread":{|"thread":{"pullRequests":{"a":1},"linkedPullRequest":"x","modelSelection":"x","title":1,`: true,
		`"status":"completed"|"status":"completed","startedAt":1`:                                             true,
		`"providerThreads":[{|"providerThreads":[{"contextUsage":"x",`:                                        true,
		`"status":"ready"|"status":"ready","capabilities":[],"cwd":1`:                                         true,
		`"thread":{|"thread":{"archivedAt":1,`:                                                                false,
		`"thread":{|"thread":{"limitRecovery":"soon",`:                                                        false,
		`"status":"completed"|"status":1`:                                                                     false,
		`"status":"ready"|"status":1`:                                                                         false,
		`"providerThreads":[{|"providerThreads":[{"pendingBackgroundTasks":1,`:                                false,
	} {
		old, new, _ := strings.Cut(change, "|")
		projection, _ := lenient[statusProjection](json.RawMessage(strings.Replace(atRest, old, new, 1)))
		if now, isKnown := doingOf(projection); isKnown != isFine || now.words() != "" {
			t.Errorf("%s: %v, %q", new, isKnown, now.words())
		}
	}
	if !(statusSession{Capabilities: json.RawMessage(`[]`)}).isShared() {
		t.Error("a process that may serve other threads would be ended")
	}
}

// The next message brings Claude's own word on the work that the restart ended. It is no answer of a turn before.
func TestWhatARestartEndedIsNoAnswer(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	server.now("", "")
	if _, problem := adapter.asks(t, ipc.T3Restart, ""); problem != "" {
		t.Fatal(problem)
	}
	chat.push(message(1, "go on"))
	waitForTexts(t, server, 1)
	server.answer("Going on.")
	waitForChat(t, chat, "Going on.")
}

func TestLettingGoOfOneChat(t *testing.T) {
	const also = " If you let go now, that goes on in T3, and the chat hears nothing of it."
	for name, test := range map[string]struct {
		old, new, agreed string
		edit             func(*fakeT3, *member)
		more             []ipc.RouteRef
		text             string
		isQuestion, ends bool
	}{
		"the last, at rest": {text: letGoText + "\nOr go on in a terminal: `claude --resume abc` in work.", ends: true},
		"of Codex":          {old: `"driver":"claudeAgent","nativeThreadRef"`, new: `"driver":"codex","nativeThreadRef"`, text: letGoText + "\nOr go on in a terminal: `codex resume abc` in work.", ends: true},
		"of an agent that C3 can't open in a terminal": {old: `"driver":"claudeAgent","nativeThreadRef"`, new: `"driver":"cursor","nativeThreadRef"`, text: letGoText, ends: true},
		"of an archived thread":                        {old: `"thread":{`, new: `"thread":{"archivedAt":"2026-01-01T00:00:00Z",`, text: letGoText + "\nOr go on in a terminal: `claude --resume abc` in work.", ends: true},
		"one of two":                                   {more: []ipc.RouteRef{webChat()}, text: letGoText + " Its other chat stays with it."},
		"one of three":                                 {more: []ipc.RouteRef{webChat(), board(12)}, text: letGoText + " Its 2 other chats stay with it."},
		"one of two, at work":                          {old: `{"id":"run:1","status":"completed"}`, new: withRun, more: []ipc.RouteRef{webChat()}, text: "It works right now." + also, isQuestion: true},
		"at work":                                      {old: `{"id":"run:1","status":"completed"}`, new: withRun, text: "It works right now." + also, isQuestion: true},
		"at work, and agreed":                          {old: `{"id":"run:1","status":"completed"}`, new: withRun, agreed: "It works right now." + also + "\nrun:1", text: letGoText + " Its agent goes on there."},
		"other than what was agreed":                   {old: `{"id":"p1",`, new: withTask, agreed: "It works right now." + also, text: "Still running: npm run dev." + also, isQuestion: true},
		"with an approval":                             {old: `"runtimeRequests":[`, new: `"runtimeRequests":[{"kind":"command","status":"pending"}`, text: "It waits for your approval." + also, isQuestion: true},
		"with messages in T3":                          {old: `"completed"}`, new: `"completed"},{"id":"run:2","status":"queued","queueHeld":true},{"id":"run:3","status":"queued"}`, text: "2 messages wait in it." + also, isQuestion: true},
		"an answer on its way":                         {edit: func(_ *fakeT3, m *member) { m.locked(func() { m.chat().Trying = &handover{ID: "x"} }) }, text: "An answer is still on its way to the chat." + also, isQuestion: true},
		"what C3 can't read":                           {old: `"runs":[`, new: `"runs":{},"x":[`, text: "C3 can't tell what is at work." + also, isQuestion: true},
	} {
		t.Run(name, func(t *testing.T) {
			shortly(t)
			server, chat, adapter := connectedChat(t)
			m := adapter.members[threadID]
			server.tell(runIs("run:1", 1, "completed", "other"))
			eventually(t, "the run", func() (isIn bool) { m.locked(func() { isIn = m.runs["run:1"].ID != "" }); return isIn })
			if test.more != nil {
				withMore(t, chat, m, test.more...)
			}
			server.now(test.old, test.new)
			if test.edit != nil {
				test.edit(server, m)
			}
			answer, problem := adapter.asks(t, ipc.T3LetGo, test.agreed)
			if answer.Text != test.text || problem != "" || answer.IsQuestion != test.isQuestion {
				t.Errorf("answered %+v, %q", answer, problem)
			}
			if ended := server.ended(); test.ends != (len(ended) == 1) {
				t.Errorf("ended %v", ended)
			}
			want := 1 + len(test.more)
			if !test.isQuestion {
				want--
			}
			if left := routesOf(m); len(left) != want || !test.isQuestion && slices.Contains(left, routeID(alpha())) {
				t.Errorf("it has %v", left)
			}
			m.comesIn(t)
		})
	}
}

// The agent of a chat that came during the look isn't ended.
func TestAChatThatComesMeanwhileKeepsTheAgent(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	server.now("", "")
	m := adapter.members[threadID]
	server.tell(runIs("run:1", 1, "completed", "other"))
	m.locked(func() { m.chat().Trying = &handover{ID: "x"} }) // so the look waits
	done := make(chan ipc.T3Answer)
	go func() {
		answer, _ := adapter.asks(t, ipc.T3LetGo, "")
		done <- answer
	}()
	eventually(t, "the look", func() bool {
		if m.handing.TryLock() {
			m.handing.Unlock()
			return false
		}
		return true
	})
	chat.set(func() { chat.more = []ipc.RouteRef{webChat()} })
	if err := m.askWhichChats(); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the web chat", func() bool { return len(routesOf(m)) == 2 })
	m.locked(func() { m.chat().Trying = nil })
	if answer := <-done; answer.Text != letGoText+" Its other chat stays with it." || len(server.ended()) != 0 {
		t.Errorf("answered %+v; ended %v", answer, server.ended())
	}
}

func TestAChatIsLetGoOfWithoutT3(t *testing.T) {
	server, _, adapter := connectedChat(t)
	server.set(func() { server.projection = "away" })
	answer, problem := adapter.asks(t, ipc.T3LetGo, "")
	if problem != "" || !answer.IsQuestion || !strings.HasPrefix(answer.Text, "T3 doesn't answer, so C3 can't tell what is at work.") {
		t.Fatalf("answered %+v, %q", answer, problem)
	}
	if answer, problem := adapter.asks(t, ipc.T3LetGo, answer.Asked); problem != "" || answer.IsQuestion || len(routesOf(adapter.members[threadID])) != 0 {
		t.Errorf("then %+v, %q", answer, problem)
	}
	if _, problem := adapter.asks(t, ipc.T3LetGo, ""); problem != errNotConnected.Error() {
		t.Errorf("twice: %q", problem)
	}
}

// T3 refuses to end the agent: the chat stays, or nobody could try again.
func TestAChatStaysIfItsAgentDoesNotEnd(t *testing.T) {
	server, _, adapter := connectedChat(t)
	server.tell(runIs("run:1", 1, "completed", "other"))
	server.now("", "")
	server.refuses(func(map[string]any) error { return &t3.CallError{Reason: "it won't end"} })
	if _, problem := adapter.asks(t, ipc.T3LetGo, ""); !strings.Contains(problem, "it won't end") || len(routesOf(adapter.members[threadID])) != 1 {
		t.Errorf("it says %q, and has %v", problem, routesOf(adapter.members[threadID]))
	}
}

func TestWhoHasOlderTools(t *testing.T) {
	_, _, adapter := connectedChat(t)
	m := adapter.members[threadID]
	has := func(want bool, when string) {
		t.Helper()
		if m.hasOldTools() != want {
			t.Errorf("%s: %v", when, !want)
		}
	}
	has(false, "before any call")
	served{m}.NoteTools(toolsHash(), os.Getpid())
	has(false, "with today's")
	served{m}.NoteTools("", os.Getpid())
	has(true, "from before C3 told them apart")
	served{m}.NoteTools(toolsHash(), os.Getpid())
	has(false, "after a restart")
	agent := exec.Command("sleep", "60")
	if err := agent.Start(); err != nil {
		t.Skip(err)
	}
	served{m}.NoteTools("other", agent.Process.Pid)
	has(true, "with other ones")
	_ = agent.Process.Kill()
	_ = agent.Wait()
	has(false, "once that agent has ended")
}
