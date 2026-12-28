package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const terminalID = "0b7c-41"

// importT3 is a T3 that keeps the threads it is given, and their conversations.
type importT3 struct {
	*fakeT3
	config   string
	threads  map[string]string // the projection of each, by id
	deleted  []string          // their ids stay taken
	isOlder  bool              // it doesn't know importedNativeThread
	isLosing bool              // it takes a thread, and the answer is lost
	created  []map[string]any
	down     atomic.Int32  // so many looks at a thread don't reach it
	isStuck  bool          // it can't end an agent
	delay    time.Duration // before it says what it knows of a thread
}

func (s *importT3) Call(ctx context.Context, method string, payload, result any) error {
	fields, _ := payload.(map[string]any)
	id, _ := fields["threadId"].(string)
	switch {
	case method == "server.getConfig":
		return json.Unmarshal([]byte(s.config), result)
	case method == "orchestration.getThreadProjection":
		if id == "" {
			id = payload.(map[string]string)["threadId"]
		}
		if s.down.Add(-1) >= 0 {
			return t3.ErrDown
		}
		known := s.threads[id]
		if time.Sleep(s.delay); known == "" {
			return &t3.CallError{Reason: "no such thread", HasNoThread: true}
		}
		return json.Unmarshal([]byte(known), result)
	case fields["type"] == "thread.create":
		if s.threads[id] != "" || slices.Contains(s.deleted, id) {
			return &t3.CallError{Reason: "Thread " + id + " already exists."}
		}
		s.created = append(s.created, fields)
		native := fields["importedNativeThread"].(map[string]any)["ref"].(map[string]string)
		s.threads[id] = strings.Replace(withSession(native["nativeId"]), "claudeAgent", native["driver"], 1)
		if s.isOlder {
			s.threads[id] = withSession("")
		}
		if s.isLosing {
			s.isLosing = false
			return t3.ErrLost
		}
		return nil
	case fields["type"] == "provider-session.detach" && s.isStuck:
		return &t3.CallError{Reason: "it won't end"}
	case fields["type"] == "thread.delete":
		s.deleted = append(s.deleted, id)
		delete(s.threads, id)
	}
	return s.fakeT3.Call(ctx, method, payload, result)
}

// withSession is a thread that goes on with a session of its agent's.
func withSession(session string) string {
	return fmt.Sprintf(`{"thread":{"activeProviderThreadId":null},"providerThreads":[{"id":"p1","driver":"claudeAgent","nativeThreadRef":{"nativeId":%q}}]}`, session)
}

// terminal is a session that a terminal had, in the home of T3's second Claude.
type terminal struct {
	*importT3
	*runner
	chat         *fakeBroker
	home, folder string
	record       string
	request      ipc.T3Request
}

func aTerminal(t *testing.T) *terminal {
	t.Helper()
	chat, home, folder := newFakeBroker(t), t.TempDir(), filepath.Join(t.TempDir(), "my.shop")
	chat.refuses = true // no thread had a topic
	s := &importT3{fakeT3: newFakeT3(), threads: map[string]string{}}
	s.config = `{"homeDirectory":` + asJSON(home) + `,"settings":{"providerInstances":{"empty":{"config":{"homePath":` + asJSON(t.TempDir()) + `}},"claude":{"config":{"homePath":"~/.second"}}}},"providers":[
		{"instanceId":"codex","driver":"codex","enabled":true,"status":"ready","models":[{"slug":"gpt"}]},
		{"instanceId":"empty","driver":"claudeAgent","enabled":true,"status":"ready","models":[{"slug":"other"}]},
		{"instanceId":"claude","driver":"claudeAgent","enabled":true,"status":"ready","models":[{"slug":"first"},{"slug":"small"},{"slug":"large"}]}]}`
	t.Setenv("CLAUDE_CONFIG_DIR", filepath.Join(home, "nothing"))
	t.Setenv("CODEX_HOME", filepath.Join(home, "nothing"))
	store, err := openStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	topic := ipc.AttachReq{Op: ipc.OpAttach, Channel: "telegram", ChatID: -100, TopicID: alpha().TopicID, Steal: true}
	x := &terminal{importT3: s, runner: newRunner(t.Context(), s, store), chat: chat, home: home, folder: folder,
		request: ipc.T3Request{ID: "ask1", Action: ipc.T3Import, Threads: []string{"thread:1"}, // the one that has a chat in these tests
			Attach: &topic, Session: &ipc.T3Session{Agent: "claude", ID: terminalID, Folder: folder}}}
	x.runner.delay = time.Millisecond
	t.Cleanup(x.runner.working.Wait) // before its folder goes; the test's context has ended then
	x.record = filepath.Join(home, ".second", "projects", claudesName(folder), terminalID+".jsonl")
	if err := os.Mkdir(folder, 0o700); err != nil {
		t.Fatal(err)
	}
	x.write(t, x.record, 3*time.Minute, `{"type":"ai-title","aiTitle":"Fix the\ninvoices"}`+"\n"+`{"type":"user","timestamp":"2026-01-01T00:00:00Z","cwd":`+asJSON(folder)+`,"message":{"content":"go on"}}`+"\n"+
		`{"type":"assistant","timestamp":"2026-01-01T00:00:01Z","message":{"model":"large","stop_reason":"end_turn"}}`+"\n")
	return x
}

func (x *terminal) write(t *testing.T, path string, age time.Duration, text string) {
	t.Helper()
	at := time.Now().Add(-age)
	if err := errors.Join(os.MkdirAll(filepath.Dir(path), 0o700), os.WriteFile(path, []byte(text), 0o600), os.Chtimes(path, at, at)); err != nil {
		t.Fatal(err)
	}
}

// imports sends the request again under another id, as each tap does.
func (x *terminal) imports(t *testing.T) (ipc.T3Answer, string) {
	t.Helper()
	x.request.ID += "x"
	answer, err := x.answer(t.Context(), x.request)
	if err != nil {
		return answer, err.Error()
	}
	return answer, ""
}

// has are the threads that the card hears of, one for each session.
func (x *terminal) has(t *testing.T, sessions ...ipc.T3Session) []string {
	t.Helper()
	answer, err := x.answer(t.Context(), ipc.T3Request{Action: ipc.T3Threads, Sessions: sessions})
	if err != nil {
		t.Error(err)
	}
	return answer.HasEach
}

func (x *terminal) hasChat() bool { return len(x.store.connected()) > 0 }

const threadOfTerminal = "c3:session:claude:" + terminalID

func TestATerminalSessionGoesOnInAThread(t *testing.T) {
	x := aTerminal(t)
	answer, problem := x.imports(t)
	if want := connectSummary("", "Auto") + "\nUse it in one place at a time. Back to a terminal: claude --resume " + terminalID + " in my.shop."; problem != "" || answer.Text != want || answer.IsRecent {
		t.Fatalf("answered %+v, %s", answer, problem)
	}
	if got := x.store.connected(); !slices.Equal(got, []string{threadOfTerminal}) || !x.chat.attach.Steal {
		t.Errorf("connected %v with %+v", got, x.chat.attach)
	}
	made := x.taken()[0]["payload"].(map[string]any)
	if made["type"] != "project.create" || made["workspaceRoot"] != x.folder || made["title"] != "my.shop" {
		t.Errorf("the project: %v", made)
	}
	want := map[string]any{"type": "thread.create", "commandId": "c3:cmd:session:ask1x:1", "threadId": threadOfTerminal, "projectId": made["projectId"], "title": "Fix the invoices",
		"modelSelection": map[string]any{"instanceId": "claude", "model": "large"}, "runtimeMode": "auto", "interactionMode": "default", "branch": nil, "worktreePath": nil, "createdBy": "user", "creationSource": "mcp",
		"importedNativeThread": map[string]any{"ref": map[string]any{"driver": "claudeAgent", "nativeId": terminalID, "strength": "strong"}}}
	if len(x.created) != 1 || asJSON(x.created[0]) != asJSON(want) {
		t.Errorf("made %s, want %s", asJSON(x.created), asJSON(want))
	}
	if answer, problem := x.imports(t); problem != "" || answer.IsRecent || len(x.created) != 1 {
		t.Errorf("once more: %s, %d threads", problem, len(x.created))
	}
}

func TestACodexSessionGoesOnInAThread(t *testing.T) {
	x := aTerminal(t)
	x.request.Session = &ipc.T3Session{Agent: "codex", ID: terminalID, Folder: "/work/elsewhere"}
	x.write(t, filepath.Join(x.home, ".codex", "sessions", "2026", "01", "02", "rollout-2026-01-02T00-00-00-"+terminalID+".jsonl"), time.Hour,
		`{"type":"event_msg","payload":{"type":"task_started"}}`+"\n"+`{"type":"turn_context","payload":{"model":"gone","cwd":`+asJSON(x.folder)+`}}`+"\n")
	answer, problem := x.imports(t)
	if problem != "" || !strings.Contains(answer.Text, "codex resume "+terminalID+" in my.shop.") {
		t.Fatalf("answered %+v, %s", answer, problem)
	}
	if got := x.created[0]; got["threadId"] != "c3:session:codex:"+terminalID || got["title"] != unnamed || asJSON(got["modelSelection"]) != `{"instanceId":"codex","model":"gpt"}` {
		t.Errorf("made %v", got)
	}
}

// Nothing may be made, and no chat claimed, when it isn't certain that the agent finds the conversation.
func TestASessionThatIsNotFoundStartsNothing(t *testing.T) {
	const gone, off, lost = "C3 can't find this session's record, so nothing was done.", "T3 can't start Claude Code now. Look at its settings in T3.", "C3 can't tell in which folder this session was, so nothing was done."
	for name, test := range map[string]struct {
		edit func(*testing.T, *terminal)
		want string
	}{
		"no record": {func(t *testing.T, x *terminal) { _ = os.Remove(x.record) }, gone},
		"nobody spoke": {func(t *testing.T, x *terminal) {
			x.write(t, x.record, time.Hour, `{"type":"ai-title","aiTitle":"x"}`+"\n")
		}, gone},
		"an id's path":  {func(t *testing.T, x *terminal) { x.request.Session.ID = "../x" }, gone},
		"an empty id":   {func(t *testing.T, x *terminal) { x.request.Session.ID = "" }, gone},
		"another agent": {func(t *testing.T, x *terminal) { x.request.Session.Agent = "grok" }, "C3 can't bring sessions of this agent into T3"},
		"no session":    {func(t *testing.T, x *terminal) { x.request.Session = nil }, "the broker didn't say which session"},
		"in the usual home, where T3's Claude doesn't look": {func(t *testing.T, x *terminal) {
			t.Setenv("CLAUDE_CONFIG_DIR", filepath.Join(x.home, ".second"))
			x.config = strings.Replace(x.config, "~/.second", "~/.third", 1)
		}, gone},
		"in the home that C3's own Claude has": {func(t *testing.T, x *terminal) {
			t.Setenv("CLAUDE_CONFIG_DIR", filepath.Join(x.home, ".second"))
			x.config = strings.Replace(x.config, `"homePath":"~/.second"`, `"homePath":""`, 1)
		}, gone},
		"T3 doesn't say where its user's home is": {func(t *testing.T, x *terminal) {
			t.Chdir(x.home)
			x.config = strings.Replace(x.config, `"homeDirectory":`, `"x":`, 1)
		}, gone},
		"nor that a home is below it": {func(t *testing.T, x *terminal) {
			x.config = strings.NewReplacer(`"homeDirectory":`, `"x":`, `"~/.second"`, asJSON("~"+filepath.Join(x.home, ".second"))).Replace(x.config)
		}, gone},
		"T3 gives that Claude another home": {func(t *testing.T, x *terminal) {
			x.config = strings.Replace(x.config, `"config":{"homePath":"~/.second"}`, `"config":{"homePath":"~/.second"},"environment":[{"name":"CLAUDE_CONFIG_DIR","value":"/x"}]`, 1)
		}, gone},
		"a home that isn't whole": {func(t *testing.T, x *terminal) {
			t.Chdir(x.home) // T3 has another
			x.config = strings.Replace(x.config, "~/.second", ".second", 1)
		}, gone},
		"T3 gives that Claude another user's home": {func(t *testing.T, x *terminal) {
			x.config = strings.Replace(x.config, `"config":{"homePath":"~/.second"}`, `"config":{"homePath":"~/.second"},"environment":[{"name":"HOME","value":"/x"}]`, 1)
		}, gone},
		"no Claude has a model": {func(t *testing.T, x *terminal) {
			x.config = regexp.MustCompile(`"models":\[[^]]*\]`).ReplaceAllString(x.config, `"models":[]`)
		}, off},
		"no Claude is ready": {func(t *testing.T, x *terminal) { x.config = strings.ReplaceAll(x.config, `"ready"`, `"error"`) }, off},
		"the folder is gone": {func(t *testing.T, x *terminal) { _ = os.Remove(x.folder) }, "The session's folder is gone, so T3 can't go on there."},
		"the folder isn't the record's": {func(t *testing.T, x *terminal) {
			other := filepath.Join(x.home, ".second", "projects", "-work-other", terminalID+".jsonl")
			if err := errors.Join(os.MkdirAll(filepath.Dir(other), 0o700), os.Rename(x.record, other)); err != nil {
				t.Fatal(err)
			}
		}, lost},
	} {
		t.Run(name, func(t *testing.T) {
			x := aTerminal(t)
			test.edit(t, x)
			if _, problem := x.imports(t); problem != test.want {
				t.Errorf("it says %q", problem)
			}
			if len(x.created) != 0 || len(x.taken()) != 0 || x.hasChat() {
				t.Errorf("made %v, took %v, connected %v", x.created, x.taken(), x.store.connected())
			}
		})
	}
}

func TestTheSessionsFolderIsTheOneOfItsRecord(t *testing.T) {
	for _, test := range []struct{ agent, known, recorded, record, want string }{
		{"claude", "/work/shop", "/work/shop", "-work-shop", "/work/shop"},
		{"claude", "/work/shop", "/work/shop/api", "-work-shop", "/work/shop"}, // the agent went there
		{"claude", "/work/shop/topic", "/tmp", "-work-shop", "/work/shop"},     // the broker knows the topic's folder
		{"claude", "/work/shop", "/work/a.b", "-work-a-b", "/work/a.b"},
		{"claude", "/work/ü😀", "", "-work----", "/work/ü😀"},
		{"claude", "/work/shop", "/work/api", "-work-other", ""},
		{"claude", "", "", "-", ""},
		{"codex", "/work/shop", "/work/api", "02", "/work/api"},
		{"codex", "/work/shop", "", "02", "/work/shop"},
	} {
		if got := folderOf(ipc.T3Session{Agent: test.agent, Folder: test.known}, "/home/projects/"+test.record+"/x.jsonl", test.recorded); got != test.want {
			t.Errorf("%+v: %q", test, got)
		}
	}
}

func TestASessionUsedAMomentAgoIsAskedAboutOnce(t *testing.T) {
	x := aTerminal(t)
	at := time.Now().Add(-time.Minute)
	if err := os.Chtimes(x.record, at, at); err != nil {
		t.Fatal(err)
	}
	if answer, problem := x.imports(t); !answer.IsRecent || problem != "" || len(x.created) != 0 || x.hasChat() {
		t.Errorf("answered %+v, %s; made %v", answer, problem, x.created)
	}
	x.request.IsSure = true
	if answer, problem := x.imports(t); answer.IsRecent || problem != "" || len(x.created) != 1 || !x.hasChat() {
		t.Errorf("then %+v, %s", answer, problem)
	}
}

func TestASessionHasOneThread(t *testing.T) {
	const theirs = "import:claude:" + terminalID
	archived := strings.Replace(withSession(terminalID), `{"active`, `{"archivedAt":"2026-01-01T00:00:00Z","active`, 1)
	other := `{"thread":{"activeProviderThreadId":"p2"},"providerThreads":[{"id":"p1","driver":"claudeAgent","nativeThreadRef":{"nativeId":"` + terminalID + `"}},{"id":"p2","driver":"claudeAgent","nativeThreadRef":{"nativeId":"new"}}]}`
	for name, test := range map[string]struct {
		threads map[string]string
		deleted []string
		want    string // the thread that has the chat, or why none
		isNew   bool
	}{
		"C3's is there":         {map[string]string{threadOfTerminal: withSession(terminalID)}, nil, threadOfTerminal, false},
		"T3's own import":       {map[string]string{theirs: withSession(terminalID)}, nil, theirs, false},
		"it is archived":        {map[string]string{threadOfTerminal: archived}, nil, errArchived.Error(), false},
		"T3's own is archived":  {map[string]string{theirs: archived}, nil, errArchived.Error(), false},
		"deleted":               {nil, []string{threadOfTerminal}, threadOfTerminal + ":2", true},
		"T3 shows the deleted":  {map[string]string{threadOfTerminal: strings.Replace(archived, "archivedAt", "deletedAt", 1)}, nil, threadOfTerminal + ":2", true},
		"deleted, then C3's":    {map[string]string{threadOfTerminal + ":3": withSession(terminalID)}, []string{threadOfTerminal, threadOfTerminal + ":2"}, threadOfTerminal + ":3", false},
		"deleted three times":   {nil, []string{threadOfTerminal, threadOfTerminal + ":2", threadOfTerminal + ":3"}, "T3 refused it: Thread " + threadOfTerminal + ":3 already exists.", false},
		"it has another by now": {map[string]string{threadOfTerminal: other}, nil, threadOfTerminal + ":2", true}, // after /new
		"one archived, one not": {map[string]string{theirs: archived, threadOfTerminal: withSession(terminalID)}, nil, threadOfTerminal, false},
		"all have":              {map[string]string{threadOfTerminal: other, threadOfTerminal + ":2": other, threadOfTerminal + ":3": other}, nil, "this session's threads in T3 went on with other conversations", false},
	} {
		t.Run(name, func(t *testing.T) {
			x := aTerminal(t)
			for id, projection := range test.threads {
				x.threads[id] = projection
			}
			x.deleted = test.deleted
			_, problem := x.imports(t)
			if got := strings.Join(x.store.connected(), " "); got+problem != test.want && !(got == "" && strings.HasSuffix(problem, test.want)) {
				t.Errorf("connected %q, says %q", got, problem)
			}
			if len(x.created) != map[bool]int{true: 1}[test.isNew] {
				t.Errorf("made %v", x.created)
			}
			if name == "all have" && len(x.taken()) != 0 {
				t.Errorf("a project for nothing: %v", x.taken())
			}
		})
	}
	t.Run("the answer is lost", func(t *testing.T) {
		x := aTerminal(t)
		x.isLosing = true
		if _, problem := x.imports(t); problem == "" || x.hasChat() {
			t.Errorf("it says %q", problem)
		}
		if _, problem := x.imports(t); problem != "" || len(x.created) != 1 || !slices.Equal(x.store.connected(), []string{threadOfTerminal}) {
			t.Errorf("then %q, made %d", problem, len(x.created))
		}
	})
	t.Run("two taps at once", func(t *testing.T) {
		x := aTerminal(t)
		x.importT3.delay = 10 * time.Millisecond
		done := make(chan bool, 2)
		for i := range 2 {
			request := x.request
			request.ID = fmt.Sprint("tap", i)
			go func() { _, _ = x.answer(t.Context(), request); done <- true }() // of two claims for one thread the later counts
		}
		if _, _ = <-done, <-done; len(x.created) != 1 {
			t.Errorf("made %d", len(x.created))
		}
	})
}

// An older T3 would drop the field and begin an empty conversation.
func TestAT3ThatDropsTheSessionIsFoundOut(t *testing.T) {
	x := aTerminal(t)
	x.isOlder = true
	if _, problem := x.imports(t); problem != errNoImport.Error() || x.hasChat() {
		t.Errorf("it says %q, connected %v", problem, x.store.connected())
	}
	if got := x.last(); got["type"] != "thread.delete" || got["threadId"] != threadOfTerminal || got["onlyIfUnused"] != true {
		t.Errorf("the empty thread: %v", got)
	}
	if _, problem := x.imports(t); problem != errNoImport.Error() || len(x.created) != 1 {
		t.Errorf("once more: %q, made %d", problem, len(x.created))
	}
	if list, err := x.answer(t.Context(), ipc.T3Request{Action: ipc.T3Threads}); err != nil || list.CanImport {
		t.Errorf("the list: %+v, %v", list, err)
	}
	if list, err := aTerminal(t).answer(t.Context(), ipc.T3Request{Action: ipc.T3Threads}); err != nil || !list.CanImport {
		t.Errorf("the list of another T3: %+v, %v", list, err)
	}
}

func TestAChatThatIsRefusedLeavesTheThreadInT3(t *testing.T) {
	x := aTerminal(t)
	x.chat.isTaken = true
	if _, problem := x.imports(t); problem != "the thread is in T3 now, but isn't connected: someone has it" || x.hasChat() {
		t.Errorf("it says %q", problem)
	}
}

func TestTheThreadsProjectAndModel(t *testing.T) {
	model := func(instance, name string) *t3.Model { return &t3.Model{InstanceID: instance, Model: name} }
	for name, test := range map[string]struct {
		projects []t3.Project
		latest   *t3.Model
		own      string // the session's
		project  string // "" for a new one
		model    string
	}{
		"its own model":         {[]t3.Project{{ID: "p", WorkspaceRoot: "HERE/", DefaultModelSelection: model("claude", "small")}}, model("claude", "small"), "large", "p", "large"},
		"the project's":         {[]t3.Project{{ID: "p", WorkspaceRoot: "HERE", DefaultModelSelection: model("claude", "small")}}, model("claude", "large"), "gone", "p", "small"},
		"the latest thread's":   {[]t3.Project{{ID: "p", WorkspaceRoot: "HERE", DefaultModelSelection: model("codex", "gpt")}}, model("claude", "small"), "gone", "p", "small"},
		"the first":             {nil, model("codex", "gpt"), "gone", "", "first"},
		"an archived project":   {[]t3.Project{{ID: "p", WorkspaceRoot: "HERE", ArchivedAt: "2026-01-01"}}, nil, "large", "", "large"},
		"only the folder above": {[]t3.Project{{ID: "p", WorkspaceRoot: "ABOVE"}}, nil, "large", "", "large"},
	} {
		t.Run(name, func(t *testing.T) {
			x := aTerminal(t)
			for _, project := range test.projects {
				project.WorkspaceRoot = strings.NewReplacer("HERE", x.folder, "ABOVE", filepath.Dir(x.folder)).Replace(project.WorkspaceRoot)
				x.shell.Projects = append(x.shell.Projects, project)
			}
			if test.latest != nil {
				x.shell.Threads = []t3.ThreadShell{{ID: "latest", ModelSelection: *test.latest}}
			}
			text, _ := os.ReadFile(x.record)
			x.write(t, x.record, time.Hour, strings.Replace(string(text), `"large"`, asJSON(test.own), 1))
			if _, problem := x.imports(t); problem != "" {
				t.Fatal(problem)
			}
			got := x.created[0]
			if project := got["projectId"]; project != test.project && !(test.project == "" && strings.HasPrefix(project.(string), "c3:project:")) {
				t.Errorf("in project %v", project)
			}
			if got["modelSelection"].(t3.Model).Model != test.model {
				t.Errorf("with %v", got["modelSelection"])
			}
		})
	}
}

// inIt has T3 say that the threads of this test go on with the terminal's session, whatever they are called.
const inIt = `provider-thread.updated {"id":"p1","driver":"claudeAgent","nativeThreadRef":{"nativeId":"` + terminalID + `"}}`

// itsRun is the one that they had.
const itsRun = `run.updated {"id":"r1","ordinal":1,"status":"completed"}`

// connected is a thread that has a chat and goes on with the terminal's session, though not by its name.
func (x *terminal) connected(t *testing.T, id string) *member {
	t.Helper()
	x.threads[id] = inItIdle
	if _, err := x.answer(t.Context(), ipc.T3Request{Action: ipc.T3Connect, ThreadID: id, Attach: x.request.Attach}); err != nil {
		t.Fatal(err)
	}
	m := x.members[id]
	if !m.waitFor(t.Context(), time.Second, func() bool { return len(m.agents) > 0 && m.isCurrent }) {
		t.Fatal("the thread's news don't come")
	}
	return m
}

// leaves notes that a thread had the conversation. Another one may be saving.
func (x *terminal) leaves(thread string) error {
	x.store.Lock()
	defer x.store.Unlock()
	return x.store.leave(*x.request.Session, thread)
}

// leavesAll gives the thread's chats up, as its user can.
func (m *member) leavesAll(t *testing.T) {
	t.Helper()
	if result := detach(t.Context(), served{m}, ""); result.IsError {
		t.Fatal(resultText(result))
	}
}

// comesIn checks that nobody kept the way for messages into the thread to himself.
func (m *member) comesIn(t *testing.T) {
	t.Helper()
	soon, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if !until(soon, m.handing.TryLock) {
		t.Error("no message can come in any more")
		return
	}
	m.handing.Unlock()
}

func TestAThreadLetsGoOfItsConversation(t *testing.T) {
	const idle = `"runs":[{"id":"r1","status":"completed"}],"subagents":[{"id":"s","status":"completed"}],"runtimeRequests":[{"status":"resolved"},{"status":"pending","responseCapability":{"type":"not_resumable"}}],"providerThreads":[{"id":"p1","driver":"claudeAgent","nativeThreadRef":{"nativeId":"` + terminalID + `"}}],"providerSessions":[{"id":"s1","status":"ready"},{"id":"s2","status":"stopped"},{"id":"s3","status":"error"}]`
	const thread = "thread:1"
	for name, test := range map[string]struct {
		old, new string // in the idle thread
		edit     func(*terminal, *member)
		want     string // freed, busy, or "" if it isn't in that conversation
	}{
		"idle":                                 {want: "freed"},
		"before its first turn":                {`"thread":{"activeProviderThreadId":"p1"},"runs":[{"id":"r1","status":"completed"}]`, `"thread":{"activeProviderThreadId":null},"runs":[]`, nil, "freed"},
		"archived with what waited there":      {`{"activeProviderThreadId":"p1"},"runs":[{"id":"r1","status":"completed"`, `{"activeProviderThreadId":"p1","archivedAt":"2026-01-01T00:00:00Z"},"runs":[{"id":"r1","status":"queued"`, func(x *terminal, _ *member) { x.tell(strings.Replace(itsRun, "completed", "queued", 1)) }, "freed"},
		"a run":                                {`"runs":[{"id":"r1","status":"completed"`, `"runs":[{"id":"r1","status":"running"`, nil, "busy"},
		"a run that waits":                     {`"runs":[{"id":"r1","status":"completed"`, `"runs":[{"id":"r1","status":"waiting"`, nil, "busy"},
		"a queued message":                     {`"runs":[{"id":"r1","status":"completed"`, `"runs":[{"id":"r1","status":"queued"`, nil, "busy"},
		"a subagent":                           {`"id":"s","status":"completed"`, `"id":"s","status":"running"`, nil, "busy"},
		"an open question":                     {`"not_resumable"`, `"live"`, nil, "busy"},
		"background work":                      {`{"id":"p1",`, `{"id":"p1","pendingBackgroundTasks":[{"taskId":"t"}],`, nil, "busy"},
		"unknown runs":                         {`"runs":[`, `"runs":{},"x":[`, nil, "busy"},
		"no word on requests":                  {`"runtimeRequests"`, `"x"`, nil, "busy"},
		"nor on subagents":                     {`"subagents"`, `"x"`, nil, "busy"},
		"nor on its agents":                    {`"providerThreads"`, `"x"`, nil, "busy"},
		"nor on its sessions":                  {`"providerSessions"`, `"x"`, nil, "busy"},
		"after /new, which C3 hasn't heard of": {`"activeProviderThreadId":"p1"`, `"activeProviderThreadId":"p2"`, nil, ""},
		"T3 isn't running":                     {"", "", func(x *terminal, _ *member) { x.importT3.down.Store(1) }, "unasked"},
		"T3 has lost it":                       {"", "", func(x *terminal, _ *member) { delete(x.threads, thread) }, "refused"},
		"T3 can't end it":                      {"", "", func(x *terminal, _ *member) { x.importT3.isStuck = true }, "refused"},
		"a message on its way in":              {"", "", func(_ *terminal, m *member) { m.handing.Lock() }, "busy"},
		"an answer that isn't out": {"", "", func(x *terminal, m *member) {
			x.chat.set(func() { x.chat.fail, x.chat.fails = "Too Many Requests: retry after 5", 1000 })
			_ = m.change(func() { m.say(m.chat(), "The answer.") })
		}, "busy"},
		"a turn whose end C3 hasn't heard of": {"", "", func(_ *terminal, m *member) { m.locked(func() { m.Open["r"] = nil }) }, "busy"},
		"another session":                     {"", "", func(x *terminal, _ *member) { x.request.Session = &ipc.T3Session{Agent: "claude", ID: "other"} }, ""},
		"of another agent":                    {"", "", func(x *terminal, _ *member) { x.request.Session = &ipc.T3Session{Agent: "codex", ID: terminalID} }, ""},
	} {
		t.Run(name, func(t *testing.T) {
			usual := releaseWithin
			releaseWithin = 300 * time.Millisecond
			t.Cleanup(func() { releaseWithin = usual })
			x := aTerminal(t)
			x.tell(inIt, itsRun)
			m := x.connected(t, thread)
			x.request = ipc.T3Request{Action: ipc.T3Release, Session: x.request.Session, Threads: x.request.Threads}
			x.threads[thread] = strings.Replace(`{"thread":{"activeProviderThreadId":"p1"},`+idle+`}`, test.old, test.new, 1)
			before := len(x.taken())
			if test.edit != nil {
				test.edit(x, m)
			}
			answer, problem := x.imports(t)
			if got := strings.Repeat("freed", len(answer.Freed)) + strings.Repeat("busy", len(answer.Busy)) + strings.Repeat("unasked", len(answer.Unasked)) + strings.Repeat("refused", len(answer.Refused)); got != test.want || problem != "" {
				t.Errorf("it says %+v, %q", answer, problem)
			}
			if name == "a message on its way in" {
				m.handing.Unlock()
			}
			m.comesIn(t)
			var ended []any
			for _, call := range x.taken()[before:] {
				if call["type"] == "provider-session.detach" && call["threadId"] == thread {
					ended = append(ended, call["providerSessionId"])
				}
			}
			isFree := false
			x.chat.set(func() { isFree = x.chat.isFree })
			if letsGo := test.want == "freed"; letsGo != isFree || letsGo == x.hasChat() || letsGo && !slices.Equal(ended, []any{"s1", "s3"}) || !letsGo && len(ended) != 0 {
				t.Errorf("the chat is free: %v, kept: %v; ended %v", isFree, x.hasChat(), ended)
			}
		})
	}
	t.Run("without a chat", func(t *testing.T) {
		x := aTerminal(t)
		x.tell(inIt, itsRun)
		x.connected(t, thread).leavesAll(t)
		x.request.Action = ipc.T3Release
		if answer, problem := x.imports(t); answer.Freed != nil || answer.Busy != nil || problem != "" {
			t.Errorf("it says %+v, %q", answer, problem)
		}
	})
}

// inItIdle is T3's word on a thread that goes on with the terminal's session and rests.
const inItIdle = `{"thread":{"activeProviderThreadId":"p1"},"runs":[{"id":"r1","status":"completed"}],"subagents":[],"runtimeRequests":[],"providerThreads":[{"id":"p1","driver":"claudeAgent","nativeThreadRef":{"nativeId":"` + terminalID + `"}}],"providerSessions":[{"id":"s1","status":"ready"}]}`

// lets has the threads let go of the terminal's session.
func (x *terminal) lets(t *testing.T) ipc.T3Answer {
	t.Helper()
	x.request.Action = ipc.T3Release
	answer, problem := x.imports(t)
	if x.request.Action = ipc.T3Import; problem != "" {
		t.Fatal(problem)
	}
	return answer
}

// "/t3 brings it back" has to hold for a thread that T3 began, however late.
func TestTheThreadThatLetGoIsTheOneThatComesBack(t *testing.T) {
	x := aTerminal(t)
	x.tell(inIt, itsRun)
	m := x.connected(t, "thread:1")
	x.threads["thread:1"] = inItIdle
	m.locked(func() { m.lastUsed = time.Now().Add(-2 * time.Hour) })
	if answer := x.lets(t); !slices.Equal(answer.Freed, []string{"thread:1"}) {
		t.Fatalf("not freed: %+v", answer)
	}
	eventually(t, "C3 forgets the thread", func() (isGone bool) {
		x.runner.mu.Lock()
		defer x.runner.mu.Unlock()
		return x.members["thread:1"] == nil
	})
	reopened, err := openStore(filepath.Dir(x.store.path)) // and starts again
	if err != nil {
		t.Fatal(err)
	}
	x.runner = newRunner(t.Context(), x.importT3, reopened)
	x.runner.delay = time.Millisecond
	t.Cleanup(x.runner.working.Wait)
	if has := x.has(t, *x.request.Session); !slices.Equal(has, []string{"thread:1"}) {
		t.Errorf("the card hears of %q", has)
	}
	if _, problem := x.imports(t); problem != "" || len(x.created) != 0 || !slices.Equal(x.store.connected(), []string{"thread:1"}) {
		t.Errorf("made %v, connected %v; %s", x.created, x.store.connected(), problem)
	}
}

// After /new the thread that had it has another conversation.
func TestAThreadThatLetGoAndWentOnIsNotTaken(t *testing.T) {
	x := aTerminal(t)
	if err := x.leaves("thread:1"); err != nil {
		t.Fatal(err)
	}
	x.threads["thread:1"] = withSession("new")
	if _, problem := x.imports(t); problem != "" || len(x.created) != 1 || !slices.Equal(x.store.connected(), []string{threadOfTerminal}) {
		t.Errorf("made %v, connected %v; %s", x.created, x.store.connected(), problem)
	}
}

func TestTheStoreKeepsTheLastThreadsThatLetGo(t *testing.T) {
	store, err := openStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	session := func(n int) ipc.T3Session { return ipc.T3Session{Agent: "claude", ID: fmt.Sprint(n)} }
	for n := range 201 {
		_ = store.leave(session(n), "old")
	}
	_ = store.leave(session(100), "thread:1")
	if other := (ipc.T3Session{Agent: "codex", ID: "100"}); len(store.left) != 200 || store.leftBy(session(0)) != "" || store.leftBy(session(100)) != "thread:1" || store.leftBy(other) != "" {
		t.Errorf("%d kept; %q, %q, %q", len(store.left), store.leftBy(session(0)), store.leftBy(session(100)), store.leftBy(other))
	}
}

// A terminal got the topic while C3 was away. The broker asks before the thread hears of it.
func TestAThreadThatLostItsTopicStillLetsGo(t *testing.T) {
	const thread = "thread:1"
	for name, test := range map[string]struct {
		edit        func(*terminal, *threadState)
		want        ipc.T3Answer
		isElsewhere bool // it has gone on with another conversation
	}{
		"idle": {func(*terminal, *threadState) {}, ipc.T3Answer{Freed: []string{thread}}, false},
		"T3 is there a little later": {func(x *terminal, _ *threadState) {
			x.isDown = true
			x.importT3.down.Store(1 << 30)
			time.AfterFunc(30*time.Millisecond, func() { x.importT3.down.Store(0); x.set(func() { x.isDown = false }) })
		}, ipc.T3Answer{Freed: []string{thread}}, false},
		"an answer that isn't out": {func(x *terminal, s *threadState) {
			s.Chats, x.chat.more = s.Chats[:1], nil
			s.chat().Outbox = []outgoing{{Text: "The answer."}}
		}, ipc.T3Answer{Busy: []string{thread}}, false},
		"one for the board": {func(_ *terminal, s *threadState) { s.Chats[1].Outbox = []outgoing{{Text: "The answer."}} }, ipc.T3Answer{Freed: []string{thread}}, false},
		"at work": {func(x *terminal, _ *threadState) {
			x.threads[thread] = strings.Replace(inItIdle, "completed", "running", 1)
		}, ipc.T3Answer{Busy: []string{thread}}, false},
		"another conversation": {func(x *terminal, _ *threadState) { x.threads[thread] = withSession("new") }, ipc.T3Answer{}, true},
		"T3 is off":            {func(x *terminal, _ *threadState) { x.isDown = true; x.importT3.down.Store(1 << 30) }, ipc.T3Answer{Unasked: []string{thread}}, false},
	} {
		t.Run(name, func(t *testing.T) {
			usual := releaseWithin
			releaseWithin = 300 * time.Millisecond
			t.Cleanup(func() { releaseWithin = usual })
			x := aTerminal(t)
			if x.tell(inIt, itsRun); test.isElsewhere {
				x.tell(strings.Replace(inIt, terminalID, "new", 1))
			}
			x.threads[thread] = inItIdle
			state := x.store.thread(thread)
			state.Folder, state.Chats = x.folder, []*chatState{newChatState(routeID(alpha())), newChatState(routeID(board(12)))}
			x.chat.set(func() { x.chat.more = []ipc.RouteRef{board(12)} }) // which it still has
			test.edit(x, state)
			hasBoard := len(state.Chats) > 1
			answers := make(chan ipc.T3Answer, 1)
			x.chat.set(func() {
				x.chat.onLost = func() {
					answer, err := x.answer(t.Context(), ipc.T3Request{Action: ipc.T3Release, ThreadID: thread, Threads: x.request.Threads, Session: x.request.Session})
					if err != nil {
						t.Error(err)
					}
					answers <- answer
				}
			})
			if _, err := x.connect(thread); err != nil {
				t.Fatal(err)
			}
			if got := <-answers; !reflect.DeepEqual(got, test.want) {
				t.Errorf("it says %+v", got)
			}
			hasEnded := slices.ContainsFunc(x.taken(), func(call map[string]any) bool { return call["type"] == "provider-session.detach" })
			if hasEnded != (test.want.Freed != nil) {
				t.Errorf("T3's agent was ended: %v", hasEnded)
			}
			left := []string{routeID(board(12))}
			if hasEnded || !hasBoard { // the board goes with the conversation, though the terminal doesn't get it
				left = nil
			}
			settle()
			if got := routesOf(x.members[thread]); !slices.Equal(got, left) {
				t.Errorf("the thread has %v", got)
			}
			x.chat.set(func() {
				if len(x.chat.more) != len(left) || x.chat.isFree {
					t.Errorf("the broker still has %v for it; the topic was released: %v", x.chat.more, x.chat.isFree)
				}
			})
		})
	}
}

// A thread can come to a session by itself, and a second one would split it.
func TestASessionGoesOnInTheThreadThatHasIt(t *testing.T) {
	x := aTerminal(t)
	x.tell(inIt, itsRun)
	x.connected(t, "thread:1").leavesAll(t)
	if _, problem := x.imports(t); problem != "" || len(x.created) != 0 || !slices.Equal(x.store.connected(), []string{"thread:1"}) {
		t.Errorf("says %q, made %v, connected %v", problem, x.created, x.store.connected())
	}
}

func TestTheListNamesTheThreadThatHasTheSession(t *testing.T) {
	x := aTerminal(t)
	x.tell(inIt, itsRun)
	x.connected(t, "thread:1")
	x.threads["c3:session:codex:two"] = strings.Replace(withSession("two"), "claudeAgent", "codex", 1)
	if has := x.has(t, ipc.T3Session{Agent: "claude", ID: "other"}, ipc.T3Session{Agent: "codex", ID: "two"}, ipc.T3Session{Agent: "claude", ID: terminalID}); !slices.Equal(has, []string{"", "c3:session:codex:two", "thread:1"}) {
		t.Errorf("they are in %q", has)
	}
	for _, thread := range []string{threadOfTerminal + ":2", "import:claude:" + terminalID} { // without a chat
		x := aTerminal(t)
		x.threads[thread] = withSession(terminalID)
		x.set(func() {
			x.shell.Threads = []t3.ThreadShell{{ID: "import:claude:other"}, {ID: "import:claude:" + terminalID}}
		})
		if has := x.has(t, *x.request.Session); !slices.Equal(has, []string{thread}) {
			t.Errorf("it is in %q, not %s", has, thread)
		}
	}
}

func TestAThreadWhoseSessionIsInATerminalIsNotConnected(t *testing.T) {
	x := aTerminal(t)
	x.threads["thread:1"] = withSession(terminalID)
	request := ipc.T3Request{Action: ipc.T3Connect, ThreadID: "thread:1", Attach: x.request.Attach, Open: []ipc.T3Session{{Agent: "codex", ID: "x"}, {Agent: "claude", ID: terminalID}}}
	if _, err := x.answer(t.Context(), request); err == nil || err.Error() != "this conversation is open in a terminal. Close it there, then send /t3 again." || x.hasChat() {
		t.Errorf("says %v", err)
	}
	x.threads["thread:1"] = `{"thread":{"activeProviderThreadId":"p2"},"providerThreads":[{"id":"p1","driver":"claudeAgent","nativeThreadRef":{"nativeId":"` + terminalID + `"}},{"id":"p2","driver":"claudeAgent","nativeThreadRef":{"nativeId":"new"}}]}`
	if _, err := x.answer(t.Context(), request); err != nil || !x.hasChat() {
		t.Errorf("after /new, with the old one open: %v", err)
	}
	x = aTerminal(t)
	x.threads["thread:1"] = withSession(terminalID)
	request.Open = request.Open[:1]
	if _, err := x.answer(t.Context(), request); err != nil || !x.hasChat() {
		t.Errorf("with another open: %v", err)
	}
}

// The broker says which sessions are open whenever a thread gets its chat, and that is after each of its restarts.
func TestAChatHearsOnceOfATerminalInItsConversation(t *testing.T) {
	x := aTerminal(t)
	x.tell(inIt, itsRun)
	said := func() int { settle(); return x.warnings() }
	x.chat.set(func() { x.chat.inTerminals = []ipc.T3Session{{Agent: "codex", ID: terminalID}} })
	m := x.connected(t, "thread:1")
	if said() != 0 {
		t.Error("told of another agent's")
	}
	x.importT3.down.Store(2) // looks that don't reach T3
	x.chat.set(func() {
		x.chat.inTerminals = []ipc.T3Session{{Agent: "codex", ID: "x"}, {Agent: "claude", ID: terminalID}}
	})
	for range 2 {
		if err := m.claim(); err != nil {
			t.Fatal(err)
		}
		eventually(t, "one word of the terminal", func() bool { return said() == 1 })
	}
}

// T3 doesn't say which conversation the thread is in, so the terminal gets no answer. The chat hears once T3 is back, if
// the terminal is still open then.
func TestAThreadThatCannotBeToldIsLookedAtAgain(t *testing.T) {
	for name, isOpen := range map[string]bool{"still open": true, "closed meanwhile": false} {
		t.Run(name, func(t *testing.T) {
			x := aTerminal(t)
			x.tell(inIt, itsRun)
			m := x.connected(t, "thread:1")
			m.locked(func() { m.isKnown, m.view = false, newView() })
			claims := 0
			x.chat.set(func() {
				x.chat.onClaim = func() {
					if x.importT3.down.Load() < 0 { // T3 is back
						claims++
					}
				}
				if isOpen {
					x.chat.inTerminals = []ipc.T3Session{*x.request.Session}
				}
			})
			x.importT3.down.Store(3)
			if answer := x.lets(t); answer.Freed != nil || answer.Busy != nil {
				t.Errorf("it says %+v", answer)
			}
			eventually(t, "a new look at the terminals", func() (isAsked bool) {
				x.chat.set(func() { isAsked = claims > 0 })
				return isAsked
			})
			if isOpen {
				eventually(t, "the warning", func() bool { return x.warnings() == 1 })
			} else if time.Sleep(5 * time.Millisecond); !m.isQuiet(nil) || x.warnings() != 0 {
				t.Error("it warns of a terminal that is closed")
			}
		})
	}
}

// warnings counts how often the chat heard that a terminal has the conversation too.
func (x *terminal) warnings() (count int) {
	x.chat.set(func() {
		for _, text := range x.chat.sent {
			if strings.Contains(text, "This conversation is open in a terminal too.") {
				count++
			}
		}
	})
	return count
}

// What was said before the thread let go, or while it had no chat, doesn't count the next time.
func TestTheWarningComesAgainForTheNextTerminal(t *testing.T) {
	x := aTerminal(t)
	x.tell(inIt, itsRun)
	m := x.connected(t, "thread:1")
	open := []ipc.T3Session{*x.request.Session}
	m.warnOfTerminal(open)
	eventually(t, "the first warning", func() bool { return x.warnings() == 1 })
	eventually(t, "nothing waits", func() bool { return m.isQuiet(nil) })
	x.threads["thread:1"] = inItIdle
	if answer := x.lets(t); len(answer.Freed) != 1 {
		t.Fatalf("not freed: %+v", answer)
	}
	m.warnOfTerminal(open) // a late one
	x.connected(t, "thread:1")
	m.warnOfTerminal(open)
	eventually(t, "the second warning", func() bool { return x.warnings() == 2 })
}

// T3 was at work as the terminal opened, so its agent stayed, and the terminal's user took the chat by its name. That
// agent knows nothing of what the terminal did then.
func TestAnAgentFromBeforeTheTerminalDoesNotAnswer(t *testing.T) {
	const thread = "thread:1"
	running, waiting := strings.Replace(inItIdle, "completed", "running", 1), strings.Replace(inItIdle, `"runtimeRequests":[]`, `"runtimeRequests":[{"status":"pending"}]`, 1)
	for name, test := range map[string]struct {
		now     string // T3's word on the thread as it gets a chat again
		isStuck bool
		isElse  bool // no terminal had this one
		isSent  bool // a message is on its way in
		problem string
		ended   int
	}{
		"at rest":                                 {now: inItIdle, ended: 1},
		"still at work":                           {now: running, problem: errOldAtWork.Error()},
		"a question waits":                        {now: waiting, problem: errOldAtWork.Error()},
		"a message on its way in":                 {now: inItIdle, isSent: true, problem: errOldAtWork.Error()},
		"T3 can't end it":                         {now: inItIdle, isStuck: true, problem: "C3 couldn't end T3's agent in this conversation, which may lack what the terminal did: "},
		"no terminal had it":                      {now: inItIdle, isElse: true},
		"no terminal had it, and a message comes": {now: inItIdle, isElse: true, isSent: true},
		"no terminal had it, and works":           {now: running, isElse: true},
	} {
		for action, chosen := range map[string]string{ipc.T3Import: "", ipc.T3Connect: thread} {
			t.Run(name+"/"+action, func(t *testing.T) {
				usual := releaseWithin
				releaseWithin = 100 * time.Millisecond
				t.Cleanup(func() { releaseWithin = usual })
				x := aTerminal(t)
				x.tell(inIt, itsRun)
				m := x.connected(t, thread)
				if x.threads[thread] = running; !test.isElse {
					if answer := x.lets(t); !slices.Equal(answer.Busy, []string{thread}) {
						t.Fatalf("not busy: %+v", answer)
					}
				} else if err := x.leaves("thread:9"); err != nil { // another did
					t.Fatal(err)
				}
				m.leavesAll(t)
				before := len(x.taken())
				if x.threads[thread], x.importT3.isStuck = test.now, test.isStuck; test.isSent {
					m.handing.Lock()
					defer m.handing.Unlock()
				}
				x.request.Action, x.request.ThreadID = action, chosen
				if _, problem := x.imports(t); !strings.HasPrefix(problem, test.problem) || (problem == "") != x.hasChat() || (problem == "") != (test.problem == "") {
					t.Errorf("says %q, connected %v", problem, x.store.connected())
				}
				ended := 0
				for _, call := range x.taken()[before:] {
					if call["type"] == "provider-session.detach" && call["providerSessionId"] == "s1" {
						ended++
					}
				}
				if ended != test.ended {
					t.Errorf("%d agents were ended", ended)
				}
				if !test.isSent {
					m.comesIn(t)
				}
			})
		}
	}
}

// A refusal because a terminal has the conversation open comes before anything is ended.
func TestAnAgentStaysWhileTheTerminalIsOpen(t *testing.T) {
	x := aTerminal(t)
	x.threads["thread:1"] = inItIdle
	if err := x.leaves("thread:1"); err != nil {
		t.Fatal(err)
	}
	x.request.Action, x.request.ThreadID, x.request.Open = ipc.T3Connect, "thread:1", []ipc.T3Session{*x.request.Session}
	if _, problem := x.imports(t); problem == "" || len(x.taken()) != 0 {
		t.Errorf("says %q, and T3 got %v", problem, x.taken())
	}
}

// /new was sent, but no message after it. Then a terminal had the session, and it is brought back for its memory.
func TestASessionComesBackWithItsMemoryAfterNew(t *testing.T) {
	x := aTerminal(t)
	x.tell(inIt, itsRun)
	m := x.connected(t, "thread:1")
	x.threads["thread:1"] = inItIdle
	x.chat.push(message(2, "/new"))
	eventually(t, "/new counts", func() (isFresh bool) {
		m.locked(func() { isFresh = m.IsFresh })
		return isFresh && m.isQuiet(nil)
	})
	if answer := x.lets(t); len(answer.Freed) != 1 {
		t.Fatalf("not freed: %+v", answer)
	}
	if _, problem := x.imports(t); problem != "" {
		t.Fatal(problem)
	}
	x.chat.push(message(3, "go on"))
	var sent map[string]any
	eventually(t, "the message", func() bool {
		sent = x.last()
		return sent["type"] == "message.dispatch"
	})
	if sent["freshContext"] == true {
		t.Error("its memory was left behind")
	}
}

// C3 couldn't let go as the terminal opened, but found out later. An hour after the chat is gone it still knows the thread.
func TestAThreadThatOnlyHeardOfTheTerminalComesBack(t *testing.T) {
	for name, refuses := range map[string]int32{"at once": 0, "after a while": 3} {
		t.Run(name, func(t *testing.T) {
			x := aTerminal(t)
			x.tell(inIt, itsRun)
			m := x.connected(t, "thread:1")
			x.threads["thread:1"] = inItIdle
			x.importT3.down.Store(refuses)
			m.warnOfTerminal([]ipc.T3Session{*x.request.Session})
			m.leavesAll(t)
			m.locked(func() { m.lastUsed = time.Now().Add(-2 * time.Hour) })
			eventually(t, "C3 forgets the thread", func() bool {
				x.runner.mu.Lock()
				defer x.runner.mu.Unlock()
				return x.members["thread:1"] == nil
			})
			if _, problem := x.imports(t); problem != "" || len(x.created) != 0 || !slices.Equal(x.store.connected(), []string{"thread:1"}) {
				t.Errorf("made %v, connected %v; %s", x.created, x.store.connected(), problem)
			}
		})
	}
}

// refusingT3 refuses so many looks at a thread.
type refusingT3 struct {
	*importT3
	looks, refuses int
	isGone         bool
}

func (s *refusingT3) Call(ctx context.Context, method string, payload, result any) error {
	if method == "orchestration.getThreadProjection" {
		if s.looks++; s.looks <= s.refuses {
			return &t3.CallError{Reason: "not now", HasNoThread: s.isGone}
		}
	}
	return s.importT3.Call(ctx, method, payload, result)
}

func TestARefusalDoesNotEndTheWarning(t *testing.T) {
	for name, test := range map[string]struct {
		refuses int
		isGone  bool
		looks   int
		warns   bool
	}{"a few times": {3, false, 0, true}, "always": {1000, false, 30, false}, "the thread is gone": {1000, true, 1, false}} {
		t.Run(name, func(t *testing.T) {
			x := aTerminal(t)
			x.tell(inIt, itsRun)
			server := &refusingT3{importT3: x.importT3}
			x.runner.server = server
			m := x.connected(t, "thread:1")
			settle() // its own claim is through
			x.chat.set(func() { x.chat.inTerminals = []ipc.T3Session{*x.request.Session} })
			server.looks, server.refuses, server.isGone = 0, test.refuses, test.isGone
			m.warnOfTerminal([]ipc.T3Session{*x.request.Session})
			if test.warns {
				eventually(t, "the warning", func() bool { return x.warnings() == 1 })
			} else if server.looks != test.looks {
				t.Errorf("%d looks", server.looks)
			}
		})
	}
}

// The card of /t3 is worth more than the word on which thread has the session.
func TestTheListComesWithoutTheThreadIfT3IsSlow(t *testing.T) {
	usual := threadWithin
	threadWithin = 500 * time.Millisecond
	t.Cleanup(func() { threadWithin = usual })
	x := aTerminal(t)
	x.threads[threadOfTerminal] = withSession(terminalID)
	x.runner.server = slowT3{x.importT3}
	start, session := time.Now(), *x.request.Session
	if has := x.has(t, session, session, session, session); strings.Join(has, "") != "" || time.Since(start) > 3*threadWithin { // side by side
		t.Errorf("after %v it says %q", time.Since(start), has)
	}
}

// slowT3 doesn't answer when it is asked about a thread.
type slowT3 struct{ *importT3 }

func (s slowT3) Call(ctx context.Context, method string, payload, result any) error {
	if method == "orchestration.getThreadProjection" {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Second):
		}
	}
	return s.importT3.Call(ctx, method, payload, result)
}

func TestADroppedNewIsDroppedOnDiskToo(t *testing.T) {
	x := aTerminal(t)
	state := x.store.thread("thread:1")
	state.IsFresh = true
	if err := errors.Join(x.store.save(), x.dropNew("thread:1"), x.dropNew("thread:2")); err != nil {
		t.Fatal(err)
	}
	if onDisk, err := openStore(filepath.Dir(x.store.path)); err != nil || onDisk.threads["thread:1"].IsFresh {
		t.Errorf("after a restart it would begin empty; %v", err)
	}
}

// T3's stream can be behind its answers. What it hasn't told yet would be lost with the chat.
func TestAThreadKeepsItsChatUntilItHasHeardAll(t *testing.T) {
	const next = `,{"id":"r2","status":"completed"}]`
	told := strings.Replace(itsRun, `"r1","ordinal":1`, `"r2","ordinal":2`, 1)
	for name, test := range map[string]struct {
		edit func(*terminal, *member)
		want ipc.T3Answer
	}{
		"a run that it hasn't heard of":         {func(*terminal, *member) {}, ipc.T3Answer{Busy: []string{"thread:1"}}},
		"it hears of it now":                    {func(x *terminal, _ *member) { time.AfterFunc(50*time.Millisecond, func() { x.tell(told) }) }, ipc.T3Answer{Freed: []string{"thread:1"}}},
		"it heard only that it began":           {func(x *terminal, _ *member) { x.tell(strings.Replace(told, "completed", "running", 1)) }, ipc.T3Answer{Busy: []string{"thread:1"}}},
		"the news have stopped":                 {func(x *terminal, m *member) { x.tell(told); x.stopsTelling(t, m, "r2") }, ipc.T3Answer{Busy: []string{"thread:1"}}},
		"a message that T3 may or may not have": {func(x *terminal, m *member) { x.tell(told); m.locked(func() { m.chat().Trying = &handover{ID: "x"} }) }, ipc.T3Answer{Busy: []string{"thread:1"}}},
	} {
		t.Run(name, func(t *testing.T) {
			usual := releaseWithin
			releaseWithin = 400 * time.Millisecond
			t.Cleanup(func() { releaseWithin = usual })
			x := aTerminal(t)
			x.tell(inIt, itsRun)
			m := x.connected(t, "thread:1")
			x.threads["thread:1"] = strings.Replace(inItIdle, `"completed"}]`, `"completed"}`+next, 1)
			test.edit(x, m)
			if answer := x.lets(t); !reflect.DeepEqual(answer, test.want) {
				t.Errorf("it says %+v", answer)
			}
		})
	}
}

// stopsTelling breaks the stream of T3's news off, after a run.
func (x *terminal) stopsTelling(t *testing.T, m *member, last string) {
	t.Helper()
	eventually(t, "the last news", func() (isIn bool) { m.locked(func() { isIn = m.runs[last].ID != "" }); return isIn })
	x.set(func() { x.isDown = true })
	eventually(t, "the news stop", func() (isOff bool) { m.locked(func() { isOff = !m.isCurrent }); return isOff })
}

// The broker gives a message out again until it hears that T3 has it.
func TestAThreadKeepsItsChatUntilTheBrokerKnowsWhatT3Has(t *testing.T) {
	x := aTerminal(t)
	x.tell(inIt, itsRun)
	m := x.connected(t, "thread:1")
	settle() // its own claim is through
	broker, conn := net.Pipe()
	defer broker.Close()
	defer conn.Close()
	push := &ipc.InboundMsg{Inbound: message(2, "go on"), Covered: 1, DeliveryToken: "token"}
	slow := &member{runner: m.runner, conversation: m.conversation, ctx: m.ctx, session: m.session, conn: ipc.NewConn(conn), isKnown: true, isClaimed: true,
		pushed: []*ipc.InboundMsg{push}, hasWork: make(chan struct{}, 1), hasWords: make(chan struct{}, 1), cards: newCards()} // the broker doesn't read what it says yet
	done := make(chan error, 1)
	go func() { _, err := slow.deliverNext(); done <- err }()
	eventually(t, "T3 has the message", func() (isIn bool) {
		m.locked(func() { isIn = m.chat().Trying == nil && len(m.Handed) > 0 })
		return isIn && x.last()["type"] == "message.dispatch"
	})
	if settle(); slow.handing.TryLock() {
		t.Error("the thread could let go now, and the terminal would get the message too")
		slow.handing.Unlock()
	}
	if raw, err := ipc.NewConn(broker).ReadFrame(); err != nil || !strings.Contains(string(raw), "token") {
		t.Errorf("the broker hears %s, %v", raw, err)
	}
	if err := <-done; err != nil {
		t.Error(err)
	}
	slow.comesIn(t)
}

// The broker gives a thread its chat a moment before the thread hears so.
func TestAThreadLetsGoOfAChatThatItIsAboutToHearOf(t *testing.T) {
	x := aTerminal(t)
	x.tell(inIt, itsRun)
	m := x.connected(t, "thread:1")
	settle() // its own claim is through
	routes, output := []ipc.RouteRef{alpha()}, alpha()
	m.session.SetRouteState(nil, nil)
	time.AfterFunc(50*time.Millisecond, func() { m.setRoute(routes, &output) })
	if answer := x.lets(t); !slices.Equal(answer.Freed, []string{"thread:1"}) || x.hasChat() {
		t.Errorf("it says %+v, connected %v", answer, x.store.connected())
	}
	if time.Sleep(60 * time.Millisecond); len(m.places()) != 0 {
		t.Error("the late word gave it back")
	}
}

// The thread's own start can be behind the terminal's.
func TestATerminalWaitsForAThreadThatIsAboutToStart(t *testing.T) {
	x := aTerminal(t)
	x.tell(inIt, itsRun)
	m := x.connected(t, "thread:1")
	x.runner.mu.Lock()
	delete(x.members, "thread:1")
	x.runner.mu.Unlock()
	time.AfterFunc(50*time.Millisecond, func() {
		x.runner.mu.Lock()
		defer x.runner.mu.Unlock()
		x.members["thread:1"] = m
	})
	if answer := x.lets(t); !slices.Equal(answer.Freed, []string{"thread:1"}) {
		t.Errorf("it says %+v", answer)
	}
}

// Two terminals open the conversation at once.
func TestAThreadLetsGoOnce(t *testing.T) {
	x := aTerminal(t)
	x.tell(inIt, itsRun)
	x.connected(t, "thread:1")
	x.importT3.delay = 10 * time.Millisecond
	answers := make(chan ipc.T3Answer, 2)
	for range 2 {
		go func() {
			answer, _ := x.answer(t.Context(), ipc.T3Request{Action: ipc.T3Release, Threads: x.request.Threads, Session: x.request.Session})
			answers <- answer
		}()
	}
	one, two := <-answers, <-answers
	if freed, busy := append(one.Freed, two.Freed...), append(one.Busy, two.Busy...); len(freed) != 1 || len(busy) != 0 {
		t.Errorf("freed %v, busy %v", freed, busy)
	}
}

// The broker is slow to answer, but it has the release.
func TestASlowReleaseDoesNotOutlastTheTerminalsPatience(t *testing.T) {
	usual := releaseWithin
	releaseWithin = 300 * time.Millisecond
	t.Cleanup(func() { releaseWithin = usual })
	x := aTerminal(t)
	x.tell(inIt, itsRun)
	x.connected(t, "thread:1")
	settle() // its own claim is through
	x.chat.set(func() { x.chat.isMute = true })
	start := time.Now()
	if answer := x.lets(t); !slices.Equal(answer.Freed, []string{"thread:1"}) || time.Since(start) > 2*time.Second || x.hasChat() {
		t.Errorf("after %v it says %+v, connected %v", time.Since(start), answer, x.store.connected())
	}
}

// A had the session last. The thread here has had it too, and T3's news don't say which of its conversations is the one now.
func TestAThreadWithTwoConversationsIsAskedAbout(t *testing.T) {
	after := strings.NewReplacer(`"p1"`, `"p2"`, terminalID, "new").Replace(inIt)
	both := strings.Replace(inItIdle, `"providerThreads":[`, `"providerThreads":[{"id":"p2","driver":"claudeAgent","nativeThreadRef":{"nativeId":"new"}},`, 1)
	wentOn := strings.Replace(both, `"activeProviderThreadId":"p1"`, `"activeProviderThreadId":"p2"`, 1)
	for name, test := range map[string]struct {
		news      []string
		now, last string // T3's word, and the thread that /t3 brings back then
	}{
		"it went on after /new":              {[]string{inIt, after}, wentOn, "thread:a"},
		"it did, and C3 hasn't heard of it":  {[]string{inIt}, wentOn, "thread:a"},
		"it is in the session, after others": {[]string{after, inIt}, both, "thread:1"},
	} {
		t.Run(name, func(t *testing.T) {
			x := aTerminal(t)
			if err := x.leaves("thread:a"); err != nil {
				t.Fatal(err)
			}
			x.tell(append(test.news, itsRun)...)
			m := x.connected(t, "thread:1")
			eventually(t, "its conversations", func() (areThere bool) {
				m.locked(func() { areThere = len(m.agents) == len(test.news) })
				return areThere
			})
			x.threads["thread:1"] = test.now
			if answer := x.lets(t); (len(answer.Freed) == 1) != (test.last == "thread:1") || answer.Busy != nil {
				t.Errorf("it says %+v", answer)
			}
			if last := x.store.leftBy(*x.request.Session); last != test.last {
				t.Errorf("/t3 would bring back %s", last)
			}
		})
	}
	var known knownThread
	if err := json.Unmarshal([]byte(strings.Replace(both, `"activeProviderThreadId":"p1"`, `"activeProviderThreadId":null`, 1)), &known); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{terminalID, "new"} {
		if known.goesOnWith(ipc.T3Session{Agent: "claude", ID: id}) {
			t.Errorf("T3 doesn't say which it is, and C3 takes %s", id)
		}
	}
}

// Busy, it is still the thread to come back to.
func TestAThreadAtWorkIsRemembered(t *testing.T) {
	usual := releaseWithin
	releaseWithin = 100 * time.Millisecond
	t.Cleanup(func() { releaseWithin = usual })
	x := aTerminal(t)
	x.tell(inIt, itsRun)
	x.connected(t, "thread:1")
	x.threads["thread:1"] = strings.Replace(inItIdle, "completed", "running", 1)
	if answer := x.lets(t); len(answer.Busy) != 1 || x.store.leftBy(*x.request.Session) != "thread:1" {
		t.Errorf("it says %+v; remembered %q", answer, x.store.leftBy(*x.request.Session))
	}
}

func TestADeletedThreadHasNoConversation(t *testing.T) {
	x := aTerminal(t)
	x.tell(inIt, itsRun)
	m := x.connected(t, "thread:1")
	m.locked(func() { m.view.thread.DeletedAt = "2026-01-01T00:00:00Z" })
	delete(x.threads, "thread:1")
	if its, _ := x.membersIn(t.Context(), *x.request.Session); len(its) != 0 {
		t.Error("it still counts")
	}
}

// Closed and opened again is news, and so is another chat.
func TestTheWarningComesAgainForATerminalThatIsOpenedAnew(t *testing.T) {
	for name, again := range map[string]func(*testing.T, *terminal, *member){
		"closed, then open as the chat is claimed": func(t *testing.T, x *terminal, m *member) {
			for _, open := range [][]ipc.T3Session{nil, {*x.request.Session}} {
				x.chat.set(func() { x.chat.inTerminals, x.chat.refuses = open, false })
				asked := m.asked.Load()
				if err := m.claim(); err != nil {
					t.Fatal(err)
				}
				eventually(t, "the broker's answer", func() bool { return m.asked.Load() > asked })
			}
		},
		"T3 can't be asked as it opens": func(t *testing.T, x *terminal, m *member) {
			m.locked(func() { m.isKnown, m.view = false, newView() })
			x.importT3.down.Store(1)
			x.chat.set(func() { x.chat.inTerminals = []ipc.T3Session{*x.request.Session} })
			x.lets(t)
		},
		"in another chat": func(t *testing.T, x *terminal, m *member) {
			topic := int64(6)
			moved := ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &topic, Name: "beta"}
			x.chat.set(func() { x.chat.moved = &moved })
			m.setRoute([]ipc.RouteRef{moved}, &moved)
			m.warnOfTerminal([]ipc.T3Session{*x.request.Session})
		},
	} {
		t.Run(name, func(t *testing.T) {
			x := aTerminal(t)
			x.tell(inIt, itsRun)
			m := x.connected(t, "thread:1")
			settle() // its own claim is through
			m.warnOfTerminal([]ipc.T3Session{*x.request.Session})
			eventually(t, "the first warning", func() bool { return x.warnings() == 1 })
			again(t, x, m)
			eventually(t, "the second warning", func() bool { return x.warnings() == 2 })
		})
	}
}

// T3 has no room for the name of its thread, so nothing may be made first.
func TestASessionWithTooLongAnIDMakesNothing(t *testing.T) {
	x := aTerminal(t)
	x.request.Session.ID = strings.Repeat("a", 181)
	x.write(t, filepath.Join(filepath.Dir(x.record), x.request.Session.ID+".jsonl"), time.Hour, `{"type":"user","cwd":`+asJSON(x.folder)+`,"message":{"content":"go on"}}`+"\n")
	if _, problem := x.imports(t); problem != errLongID.Error() || len(x.created) != 0 || len(x.taken()) != 0 {
		t.Errorf("says %q, made %v, took %v", problem, x.created, x.taken())
	}
}

// The adapter has just forgotten a thread that the broker still names. That may not cost the others their time.
func TestAThreadLetsGoThoughAnotherIsGone(t *testing.T) {
	usual := releaseWithin
	releaseWithin = 2 * time.Second
	t.Cleanup(func() { releaseWithin = usual })
	x := aTerminal(t)
	x.tell(inIt, itsRun)
	x.connected(t, "thread:1")
	x.request.Threads = []string{"thread:gone", "thread:1"}
	start := time.Now()
	if answer := x.lets(t); !slices.Equal(answer.Freed, []string{"thread:1"}) || time.Since(start) >= releaseWithin {
		t.Errorf("after %v it says %+v", time.Since(start), answer)
	}
}

// A terminal gets the conversation, so all of the thread's chats go, once each of them has all that was for it.
func TestAThreadGivesAllItsChatsUp(t *testing.T) {
	for name, test := range map[string]struct {
		edit func(*terminal, *member)
		want ipc.T3Answer
	}{
		"at rest": {func(*terminal, *member) {}, ipc.T3Answer{Freed: []string{"thread:1"}}},
		"a line that a board hasn't got": {func(x *terminal, m *member) {
			x.chat.set(func() { x.chat.deaf = routeID(board(13)) })
			_ = m.change(func() { m.send(m.Chats[2], outgoing{Text: "The answer."}) })
		}, ipc.T3Answer{Busy: []string{"thread:1"}}},
		"a comment that T3 may or may not have":   {func(_ *terminal, m *member) { m.locked(func() { m.Chats[1].Trying = &handover{ID: "x"} }) }, ipc.T3Answer{Busy: []string{"thread:1"}}},
		"it hasn't heard yet that it has a board": {func(x *terminal, m *member) { topic := alpha(); m.setRoute([]ipc.RouteRef{topic}, &topic) }, ipc.T3Answer{Freed: []string{"thread:1"}}},
	} {
		t.Run(name, func(t *testing.T) {
			usual := releaseWithin
			releaseWithin = 300 * time.Millisecond
			t.Cleanup(func() { releaseWithin = usual })
			x := aTerminal(t)
			x.tell(inIt, itsRun)
			m := x.connected(t, "thread:1")
			withMore(t, x.chat, m, board(12), board(13))
			test.edit(x, m)
			x.chat.set(func() { x.chat.isSlow = true })
			answer := x.lets(t)
			answeredAt := time.Now()
			if !reflect.DeepEqual(answer, test.want) {
				t.Errorf("it says %+v", answer)
			}
			settle()
			x.chat.set(func() {
				if x.chat.releasedAt.After(answeredAt) {
					t.Error("it answered first, and the terminal wouldn't get the topic")
				}
				if isFreed := answer.Freed != nil; isFreed != x.chat.isFree || isFreed != (len(x.chat.more) == 0) || isFreed == x.hasChat() {
					t.Errorf("the topic is free: %v; the boards are %v; the thread has %v", x.chat.isFree, x.chat.more, routesOf(m))
				}
			})
			m.comesIn(t)
		})
	}
}

// One word is enough for all chats, and it comes where the user is most likely to see it.
func TestOneChatHearsOfTheTerminal(t *testing.T) {
	x := aTerminal(t)
	x.tell(inIt, itsRun)
	m := x.connected(t, "thread:1")
	withMore(t, x.chat, m, board(12), board(13))
	warned := func() (lines []string) {
		settle()
		x.chat.set(func() {
			for _, line := range x.chat.sent {
				if place, _, isWarning := strings.Cut(line, "⚠️ This conversation is open in a terminal too."); isWarning {
					lines = append(lines, place)
				}
			}
		})
		return lines
	}
	x.chat.set(func() { x.chat.inTerminals = []ipc.T3Session{*x.request.Session} })
	for range 2 {
		if err := m.claim(); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the warning", func() bool { return len(warned()) > 0 })
		if got := warned(); !slices.Equal(got, []string{""}) {
			t.Fatalf("told in %q, want the topic once", got)
		}
	}
	// The topic goes to somebody else, and with it whoever heard of it.
	x.chat.set(func() { x.chat.refuses = true; _ = x.chat.conn.WriteJSON(tookAway(alpha())) })
	eventually(t, "a board hears of it", func() bool { return len(warned()) == 2 })
	if got := warned(); got[1] != routeID(board(12))+": " {
		t.Errorf("told in %q", got)
	}
	x.chat.set(func() { x.chat.refuses = false })
	if err := m.claim(); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the topic hears of it once more", func() bool { got := warned(); return len(got) == 3 && got[2] == "" })
}

// Nobody knows whether T3 has the message after /new. Goes it in again, it is for the session that was brought back.
func TestAMessageInDoubtDoesNotDropTheMemoryAgain(t *testing.T) {
	x := aTerminal(t)
	state := x.store.thread("thread:1")
	inDoubt := func() *chatState { return &chatState{Trying: &handover{ID: "x", IsFresh: true}} }
	state.Chats, state.Past = []*chatState{newChatState("web/1"), inDoubt()}, []*chatState{inDoubt()}
	if err := x.dropNew("thread:1"); err != nil {
		t.Fatal(err)
	}
	onDisk, err := openStore(filepath.Dir(x.store.path))
	if err != nil {
		t.Fatal(err)
	}
	if again := onDisk.threads["thread:1"]; again.Chats[1].Trying.IsFresh || again.Past[0].Trying.IsFresh {
		t.Error("it would begin with an empty context")
	}
}
