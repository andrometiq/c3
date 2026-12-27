package main

import (
	"fmt"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/ipc"
)

// stepsMember is a thread with these events, whose T3 answers for one item with whole.
func stepsMember(t *testing.T, whole string, events ...string) (m *member, asks func(item string) string) {
	t.Helper()
	server := newFakeT3()
	server.lists = map[string]string{"orchestration.getTurnItem": whole}
	m = aMember(t)
	m.server, m.conversation = server, connected()
	m.id, m.Folder = threadID, "/work"
	m.members[threadID] = m
	play(t, m.conversation, made(events...))
	return m, func(item string) (got string) {
		t.Helper()
		answer, err := m.runner.answer(t.Context(), ipc.T3Request{Action: ipc.T3Steps, ThreadID: threadID, Chat: m.chat().Route, Item: item})
		if err != nil {
			return err.Error()
		}
		for _, step := range answer.Steps {
			got += fmt.Sprintf("%s %s: %s%s|", step.ID, step.Status, step.Words, step.Object)
			if item != "" {
				got += fmt.Sprintf("%v %d|%s|%s", step.Ended.Sub(step.Began), step.Exit, step.Input, step.Output)
			}
		}
		return got
	}
}

// itemIn is an event of an item in any run.
func itemIn(run, id string, ordinal int, kind, status, rest string) string {
	return strings.Replace(item(id, ordinal, kind, status, rest), `"runId":"run:1"`, `"runId":"`+run+`"`, 1)
}

func TestStepsAreThoseOfTheThreadForThisChat(t *testing.T) {
	other := newChatState("web/1")
	m, asks := stepsMember(t, `{"item":null}`,
		runIs("run:1", 1, "interrupted", "c3:msg:1"), item("a", 1, "command_execution", "failed", `,"input":"ls"`), item("b", 2, "reasoning", "completed", `,"text":"Hm."`),
		item("c", 3, "command_execution", "interrupted", `,"input":"sleep 9"`), item("d", 4, "subagent", "running", `,"title":"look"`), item("e", 5, "dynamic_tool", "running", `,"toolName":"Read","input":{"path":"/work/x.go"}`),
		runIs("run:2", 2, "completed", "typed:1"), itemIn("run:2", "f", 1, "command_execution", "completed", `,"input":"at the desk"`),
		runIs("run:3", 3, "completed", "c3:msg:9"+chatMark(other.Route)), itemIn("run:3", "g", 1, "command_execution", "completed", `,"input":"for the web chat"`),
		runIs("run:4", 4, "running", "c3:msg:2"), itemIn("run:4", "h", 1, "command_execution", "running", `,"input":"make"`))
	const before = "e completed: x.go|d running: Subagent: look|c stopped: sleep 9|a failed: ls|"
	if got, want := asks(""), "h running: make|"+before; got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	typed := func(id, run string) string {
		return fmt.Sprintf(`message.updated {"id":%q,"runId":%q,"createdBy":"user","text":"x"}`, id, run)
	}
	play(t, m.conversation, made(runIs("run:6", 6, "completed", "typed:6"), typed("typed:6", "run:6"), typed("c3:msg:6", "run:6"), itemIn("run:6", "k", 1, "command_execution", "completed", `,"input":"begun at the desk"`),
		runIs("run:7", 7, "completed", "c3:msg:7"), typed("c3:msg:7", "run:7"), typed("typed:7", "run:7"), itemIn("run:7", "l", 1, "command_execution", "completed", `,"input":"typed into"`)))
	if got, want := asks(""), "h running: make|"+before; got != want {
		t.Errorf("with turns that both have a part in\ngot  %s\nwant %s", got, want)
	}
	for _, id := range []string{"g", "f", "b", "k", "l", "nothing"} { // of another chat, of T3's window, no step, and not there
		if got := asks(id); got != "T3 doesn't have this step any more" {
			t.Errorf("%s: %s", id, got)
		}
	}
	if calls := m.server.(*fakeT3).taken(); len(calls) != 0 {
		t.Errorf("T3 was asked for %v", calls)
	}
	m.chat().Route = "telegram/100/5" // the owner's own
	play(t, m.conversation, made(runIs("run:5", 5, "running", "c3:msg:3"+chatMark(m.chat().Route)), itemIn("run:5", "i", 1, "command_execution", "running", `,"input":"mine"`)))
	if got, want := asks(""), "l completed: typed into|k completed: begun at the desk|i running: mine|h running: make|f completed: at the desk|"+before; got != want {
		t.Errorf("in private\ngot  %s\nwant %s", got, want)
	}
	m.chat().HasGuests = true
	if got := asks(""); got != errNotShown.Error() {
		t.Errorf("among guests: %s", got)
	}
}

func TestRolledBackRunsAreLeftOutOfStepsAndShownRun(t *testing.T) {
	m, asks := stepsMember(t, `{"item":null}`,
		runIs("run:1", 1, "completed", "c3:msg:1"), item("a", 1, "command_execution", "completed", `,"input":"ls"`),
		runIs("run:2", 2, "rolled_back", "c3:msg:2"), itemIn("run:2", "b", 1, "command_execution", "completed", `,"input":"rm -rf"`))
	if got, want := asks(""), "a completed: ls|"; got != want {
		t.Errorf("steps: got %q, want %q", got, want)
	}
	if got := asks("b"); got != "T3 doesn't have this step any more" {
		t.Errorf("rolled back step: %q", got)
	}
	if got := m.shownRun(); got != "run:1" {
		t.Errorf("shownRun: got %q, want run:1", got)
	}
}

func TestAllOfOneStep(t *testing.T) {
	const times = `"startedAt":"2026-12-26T10:00:00Z","completedAt":"2026-12-26T10:00:12Z"`
	for name, test := range map[string]struct{ kind, rest, want string }{
		"a command": {"command_execution", `"input":"ls\npwd","output":"a\nb","exitCode":2`, "12s 2|ls\npwd|a\nb"},
		"a tool":    {"dynamic_tool", `"toolName":"Look","input":{"path":"a.go","from":3,"far":null},"output":{"text":"<b>","ok":true}`, "12s 0|{\n  \"path\": \"a.go\",\n  \"from\": 3,\n  \"far\": null\n}|{\n  \"text\": \"<b>\",\n  \"ok\": true\n}"},
		"a change":  {"file_change", `"fileName":"a.go","operation":"edit","diffStr":"-a\n+b"`, "12s 0|edit a.go|-a\n+b"},
		"a search":  {"file_search", `"pattern":"func","results":[{"line":7}]`, "12s 0|func|[\n  {\n    \"line\": 7\n  }\n]"},
		"the web":   {"web_search", `"patterns":["go","telegram"]`, "12s 0|go\ntelegram|"},
		"an agent":  {"subagent", `"title":"look","prompt":"Count","result":"42"`, "12s 0|Count|42"},
	} {
		t.Run(name, func(t *testing.T) {
			whole := fmt.Sprintf(`{"item":{"id":"a","type":%q,"status":"completed","runId":"run:1",%s,%s}}`, test.kind, times, test.rest)
			_, asks := stepsMember(t, whole, runIs("run:1", 1, "running", "c3:msg:1"), item("a", 1, test.kind, "running", `,"title":"It","toolName":"Look","input":"x","startedAt":"2026-12-26T10:00:00Z"`))
			_, got, _ := strings.Cut(asks("a"), "|")
			if got != test.want {
				t.Errorf("got  %q\nwant %q", got, test.want)
			}
			if !strings.HasPrefix(asks("a"), "a completed: ") {
				t.Errorf("it ended meanwhile, but: %q", asks("a"))
			}
		})
	}
}

func TestAStepThatT3CantTell(t *testing.T) {
	for whole, want := range map[string]string{"away": "T3 can't be reached", `{"item":null}`: "T3 doesn't have this step any more"} {
		_, asks := stepsMember(t, whole, runIs("run:1", 1, "running", "c3:msg:1"), item("a", 1, "command_execution", "running", `,"input":"ls"`))
		if got := asks("a"); got != want && (whole != "away" || got == "") {
			t.Errorf("%s: %q", whole, got)
		}
	}
}

func TestAVeryLongStepFitsInAnAnswer(t *testing.T) {
	long := strings.Repeat("é", 3_000_000)
	_, asks := stepsMember(t, `{"item":{"id":"a","type":"command_execution","status":"completed","input":"`+long+`","output":"`+long+`END"}}`,
		runIs("run:1", 1, "running", "c3:msg:1"), item("a", 1, "command_execution", "completed", `,"input":"ls"`))
	if got := asks("a"); len(got) > 2*toldOfStep+200 || !strings.HasSuffix(got, "éEND") || strings.Contains(got, "\uFFFD") {
		t.Errorf("%d bytes", len(got))
	}
}
