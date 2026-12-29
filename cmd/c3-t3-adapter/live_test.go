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

// workIn is a chat's work in short: the state, then each step.
func workIn(work c3types.Work) string {
	text := []string{work.State}
	for _, step := range work.Steps {
		text = append(text, step.Kind+": "+step.Words+step.Object+map[string]string{"running": " …", "failed": " !"}[step.Status])
	}
	return strings.Join(text, "\n")
}

func workNow(c *conversation) c3types.Work { return c.workFor(c.chat(), c.currentRun()) }

func item(id string, ordinal int, kind, status, rest string) string {
	return fmt.Sprintf(`turn-item.updated {"id":%q,"ordinal":%d,"type":%q,"status":%q,"runId":"run:1"%s}`, id, ordinal, kind, status, rest)
}

func TestTheWordsOfEachStep(t *testing.T) {
	for want, event := range map[string]string{
		"thought: Look at the route":              item("i", 1, "reasoning", "completed", `,"text":"**Look at the route**\n\nIt may be wrong."`),
		"thought: I read main.go first.":          item("i", 1, "reasoning", "completed", ","+`"text":"I read `+"`main.go`"+` first. Then the rest."`),
		"":                                        item("i", 1, "reasoning", "running", `,"text":"I rea"`),
		"read: a/b.go":                            item("i", 1, "dynamic_tool", "completed", `,"toolName":"Read","title":"Read /work/a/b.go","input":{"file_path":"/work/a/b.go"}`),
		"search: func main":                       item("i", 1, "dynamic_tool", "completed", `,"toolName":"Grep","input":{"pattern":"func  main"}`),
		"tool: Use list_issues …":                 item("i", 1, "dynamic_tool", "running", `,"toolName":"mcp__tracker__list_issues","input":{"n":1}`),
		"run: go test ./... !":                    item("i", 1, "command_execution", "failed", `,"input":"/usr/bin/bash -lc 'go test ./...'"`),
		"run: Run the tests":                      item("i", 1, "command_execution", "completed", `,"input":"go test ./...","description":"Run the tests"`),
		"edit: a.go, b.go":                        item("i", 1, "file_change", "completed", `,"changes":[{"path":"/work/a.go"},{"path":"/work/b.go"}]`),
		"edit: c.go":                              item("i", 1, "file_change", "completed", `,"fileName":"/work/c.go"`),
		"search: Search the web: go 1.25":         item("i", 1, "web_search", "completed", `,"patterns":["go 1.25"]`),
		"agent: Subagent: Count the files …":      item("i", 1, "subagent", "running", `,"prompt":"Count the files"`),
		"tool: Compact the context":               item("i", 1, "compaction", "completed", ""),
		"tool: What a newer T3 has":               item("i", 1, "telescope", "completed", `,"title":"What a newer T3 has"`),
		"plan: 2 of 2: Change it":                 item("i", 1, "todo_list", "running", `,"steps":[{"id":"1","text":"Read it","status":"completed"},{"id":"2","text":"Change it","status":"running"}]`),
		"none for tools that serve the agent":     item("i", 1, "dynamic_tool", "completed", `,"toolName":"ToolSearch","input":{"query":"x"}`),
		"none for C3's own":                       item("i", 1, "dynamic_tool", "completed", `,"toolName":"mcp__c3_t3__reply","input":{"text":"hi"}`),
		"none for an item that T3 has for itself": item("i", 1, "checkpoint", "completed", ""),
	} {
		c := connected()
		c.Folder, c.isCurrent = "/work", true
		play(t, c, made(runIs("run:1", 1, "running", "c3:msg:1"), event))
		if strings.HasPrefix(want, "none") {
			want = ""
		}
		if got := workIn(workNow(c)); got != strings.TrimSpace("running\n"+want) {
			t.Errorf("%s\ngives %q\nwant  %q", event, got, want)
		}
	}
}

func TestWhatAChatIsToldOfATurn(t *testing.T) {
	c := connected()
	see := func(want string, events ...string) {
		t.Helper()
		play(t, c, made(events...))
		if got := workIn(workNow(c)); got != want {
			t.Fatalf("got\n%s\nwant\n%s", got, want)
		}
	}
	see("")
	see("running", runIs("run:1", 1, "running", "c3:msg:1"))
	see("running", item("a", 1, "assistant_message", "completed", `,"text":"First the route."`)) // it can be the answer
	see("running\nsaid: First the route.\nrun: ls …\nagent: Subagent: look …", item("b", 2, "command_execution", "running", `,"input":"ls"`),
		item("s", 3, "subagent", "running", `,"title":"look"`))
	see("done\nsaid: First the route.\nrun: ls\nagent: Subagent: look …", item("c", 4, "assistant_message", "completed", `,"text":"42"`), runIs("run:1", 1, "completed", "c3:msg:1"))
	see("stopped\nsaid: First the route.\nrun: ls\nagent: Subagent: look …", runIs("run:1", 1, "interrupted", "c3:msg:1"))
	see("failed\nsaid: First the route.\nrun: ls\nagent: Subagent: look …", runIs("run:1", 1, "failed", "c3:msg:1"))
	c.isMuted = true
	see("")
	c.isMuted = false
	see("", runIs("run:2", 2, "running", "typed:1")) // at the desk
}

func TestEachToDoHasItsPlace(t *testing.T) {
	c := connected()
	c.isCurrent = true
	list := func(first, second string) string {
		return item("l", 2, "todo_list", "running", fmt.Sprintf(`,"steps":[{"text":"Read it","status":%q},{"text":"Change it","status":%q}]`, first, second))
	}
	play(t, c, made(runIs("run:1", 1, "running", "c3:msg:1"), item("a", 1, "command_execution", "completed", `,"input":"ls"`), list("running", "pending"),
		item("z", 3, "command_execution", "completed", `,"input":"pwd"`), list("completed", "running"), item("b", 4, "command_execution", "completed", `,"input":"cat"`),
		list("completed", "completed")))
	if got, want := workIn(workNow(c)), "running\nrun: ls\nplan: 1 of 2: Read it\nrun: pwd\nplan: 2 of 2: Change it\nrun: cat"; got != want {
		t.Errorf("got\n%s\nwant\n%s", got, want)
	}
}

func TestATurnThatGoesOnAfterARestartIsOne(t *testing.T) {
	c := connected()
	play(t, c, made(runIs("run:1", 1, "running", "c3:msg:1"), item("b", 1, "command_execution", "completed", `,"input":"ls"`), runIs("run:1", 1, "cancelled", "c3:msg:1")))
	if got := workNow(c); got.State != c3types.WorkRunning {
		t.Errorf("T3 can still go on, but it is %q", got.State)
	}
	play(t, c, made(`run.updated {"id":"run:2","ordinal":2,"status":"running","userMessageId":"m:2","restartContinuationOfRunId":"run:1"}`,
		`turn-item.updated {"id":"c","ordinal":1,"type":"command_execution","status":"completed","runId":"run:2","input":"pwd"}`))
	if got := workNow(c); got.Turn != "run:1" || workIn(got) != "running\nrun: ls\nrun: pwd" {
		t.Errorf("%s: %s", got.Turn, workIn(got))
	}
}

func TestAChatWithGuestsIsNotToldOfTheWork(t *testing.T) {
	c := connected()
	web := newChatState("web/1")
	c.Chats = append(c.Chats, web)
	c.chat().HasGuests = true
	for i, message := range []string{"c3:msg:1", "c3:msg:2" + chatMark(web.Route)} { // a turn of each chat
		run := fmt.Sprint("run:", i+1)
		play(t, c, made(runIs(run, i+1, "running", message), strings.Replace(item("b"+run, 1, "command_execution", "running", `,"input":"ls"`), "run:1\"", run+"\"", 2)))
		if work := workNow(c); work.Turn != "" {
			t.Errorf("%s: the chat with guests is told: %s", run, workIn(work))
		}
		if work := c.workFor(web, c.currentRun()); (work.Turn != "") != (i == 1) {
			t.Errorf("%s: the other chat is told: %q", run, workIn(work))
		}
	}
}

func TestOnlyABrokerThatTakesItHearsOfTheWork(t *testing.T) {
	for _, takes := range []bool{true, false} {
		server, chat := newFakeT3(), newFakeBroker(t)
		if takes {
			chat.accepts = append(slices.Clone(chat.accepts), ipc.CapabilityWork)
		}
		startAdapter(t, server, t.TempDir())
		chat.push(message(1, "hello"))
		eventually(t, "the turn", func() bool { return len(server.taken()) > 0 })
		server.tell(item("b", 1, "command_execution", "running", `,"input":"ls"`))
		states := func() (states []string) {
			chat.set(func() {
				for _, raw := range chat.works {
					var update ipc.WorkUpdateMsg
					_ = json.Unmarshal(raw, &update)
					states = append(states, workIn(update.Work))
				}
			})
			return states
		}
		if takes {
			eventually(t, "the step", func() bool { return slices.Contains(states(), "running\nrun: ls …") })
		}
		server.answer("42")
		waitForChat(t, chat, "42")
		settle()
		if got := states(); !takes && len(got) > 0 {
			t.Errorf("a broker that doesn't know it was told %q", got)
		} else if takes && (len(got) > 4 || got[len(got)-1] != "done\nrun: ls") {
			t.Errorf("told %q", got) // each change once, whatever else happens
		}
	}
}

func TestAToDoThatT3TellsAgainHasNoPlace(t *testing.T) {
	c := connected()
	todo := func(text string) string {
		return item("l", 1, "todo_list", "running", fmt.Sprintf(`,"steps":[{"text":%q,"status":"running"}]`, text))
	}
	play(t, c, made(runIs("run:1", 1, "running", "c3:msg:1"), item("b", 2, "command_execution", "completed", `,"input":"ls"`), todo("Read it"))) // after a restart
	c.isCurrent = true
	play(t, c, made(todo("Change it"), todo("Test it"))) // another one in the same place
	if got, want := workIn(workNow(c)), "running\nrun: ls\nplan: 1 of 1: Change it\nplan: 1 of 1: Test it"; got != want {
		t.Errorf("got\n%s\nwant\n%s", got, want)
	}
}

// The broker deletes the list as it hears of the end, and that comes before the answer.
func TestTheEndIsToldBeforeTheAnswer(t *testing.T) {
	for name, restarts := range map[string]bool{"as it happens": false, "after a restart": true} {
		t.Run(name, func(t *testing.T) {
			server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
			chat.accepts = append(slices.Clone(chat.accepts), ipc.CapabilityWork)
			first := startAdapter(t, server, folder)
			chat.push(message(1, "hello"))
			waitForTexts(t, server, 1)
			waitForEmptyQueue(t, chat)
			settle()
			if restarts {
				first.stop()
			}
			server.tell(item("b", 1, "command_execution", "completed", `,"input":"ls"`))
			server.answer("42")
			if restarts {
				startAdapter(t, server, folder)
			}
			waitForChat(t, chat, "42")
			var update ipc.WorkUpdateMsg
			chat.set(func() { _ = json.Unmarshal(chat.workAt[0], &update) })
			if got := workIn(update.Work); got != "done\nrun: ls" {
				t.Errorf("as the answer came, the broker knew %q", got)
			}
		})
	}
}

func TestWhileT3IsAwayNothingIsToldOfTheWork(t *testing.T) {
	server, chat := newFakeT3(), newFakeBroker(t)
	chat.accepts = append(slices.Clone(chat.accepts), ipc.CapabilityWork)
	m := startAdapter(t, server, t.TempDir()).members[threadID]
	chat.push(message(1, "hello"))
	waitForTexts(t, server, 1)
	works := func() (count int) { chat.set(func() { count = len(chat.works) }); return count }
	eventually(t, "the turn", func() bool { return works() > 0 })
	server.set(func() { server.isDown = true })
	eventually(t, "T3 is away", func() (isAway bool) { m.locked(func() { isAway = !m.isCurrent }); return isAway })
	settle()
	before := works()
	m.telling.Lock()
	last := m.tales[routeID(alpha())]
	last.at = time.Now().Add(-workBeat)
	m.tales[routeID(alpha())] = last
	m.telling.Unlock()
	settle()
	if got := works(); got != before {
		t.Errorf("the broker hears that the turn runs, which nobody knows: %d, then %d", before, got)
	}
	server.set(func() { server.isDown = false })
	eventually(t, "T3 is back, and so is the work", func() bool { return works() > before })
}

// told is what a chat hears of a turn after it heard of last.
func told(c *conversation, last *tale) (told []string) {
	c.isCurrent = true
	for _, next := range c.talesFor(c.chat(), c.shownRun(), last) {
		next.at = time.Now()
		told, *last = append(told, next.work.Turn+" "+workIn(next.work)), next
	}
	return told
}

func TestATurnsEndIsToldThoughAnotherBegan(t *testing.T) {
	agent := item("s", 2, "subagent", "running", `,"title":"look"`)
	for name, test := range map[string]struct {
		events []string
		want   []string
	}{
		"at the desk": {[]string{runIs("run:1", 1, "completed", "c3:msg:1"), runIs("run:2", 2, "running", "typed:1")}, []string{"run:1 done\nrun: ls"}},
		"at the desk, while a subagent works": {[]string{agent, runIs("run:1", 1, "failed", "c3:msg:1"), runIs("run:2", 2, "running", "typed:1")},
			[]string{"run:1 failed\nrun: ls\nagent: Subagent: look …"}},
		"steered": {[]string{runIs("run:1", 1, "interrupted", "c3:msg:1"), runIs("run:2", 2, "running", "c3:msg:2")},
			[]string{"run:1 stopped\nrun: ls", "run:2 running"}},
		"cancelled": {[]string{runIs("run:1", 1, "cancelled", "c3:msg:1"), runIs("run:2", 2, "running", "c3:msg:2")},
			[]string{"run:1 stopped\nrun: ls", "run:2 running"}},
		"with a message that went into it, while a subagent works": {[]string{agent, runIs("run:2", 2, "cancelled", "c3:msg:2"), runIs("run:1", 1, "completed", "c3:msg:1")},
			[]string{"run:1 done\nrun: ls\nagent: Subagent: look …"}},
		"goes on after a restart": {[]string{runIs("run:1", 1, "cancelled", "c3:msg:1"),
			`run.updated {"id":"run:2","ordinal":2,"status":"failed","userMessageId":"m:2","restartContinuationOfRunId":"run:1"}`, runIs("run:3", 3, "running", "typed:1")},
			[]string{"run:1 failed\nrun: ls"}},
	} {
		t.Run(name, func(t *testing.T) {
			c, last := connected(), tale{}
			play(t, c, made(runIs("run:1", 1, "running", "c3:msg:1"), item("b", 1, "command_execution", "running", `,"input":"ls"`)))
			if got := told(c, &last); len(got) != 1 {
				t.Fatalf("%q", got)
			}
			if strings.HasPrefix(name, "goes on") {
				play(t, c, made(test.events[:1]...))
				play(t, c, made(strings.Replace(test.events[1], "failed", "running", 1)))
				told(c, &last)
				test.events = test.events[1:]
			}
			play(t, c, made(test.events...))
			if got := told(c, &last); !slices.Equal(got, test.want) {
				t.Errorf("%q, want %q", got, test.want)
			}
			if got := told(c, &last); len(got) > 0 {
				t.Errorf("again: %q", got)
			}
		})
	}
}

func TestATurnThatARestartCutOffIsStillShown(t *testing.T) {
	c := connected()
	play(t, c, made(runIs("run:1", 1, "completed", "c3:msg:1"), strings.Replace(runIs("run:2", 2, "cancelled", "c3:msg:2"), "}", `,"startedAt":"2026-01-01T00:00:00Z"}`, 1)))
	if got := c.shownRun(); got != "run:2" {
		t.Error(got)
	}
}

func TestAChatWithoutATurnCostsNothing(t *testing.T) {
	c, last := connected(), tale{}
	play(t, c, made(runIs("run:1", 1, "completed", "c3:msg:1")))
	for i := range 2000 {
		id := fmt.Sprint("i", i)
		c.items[id] = t3.TurnItem{ID: id, Type: "command_execution", RunID: "run:1", Ordinal: int64(i), Status: "completed", Title: "x"}
	}
	told(c, &last)
	look := func() { c.talesFor(c.chat(), c.currentRun(), &last) }
	if copies := testing.AllocsPerRun(10, look); copies > 10 {
		t.Errorf("a turn that is over: %v copies", copies)
	}
	play(t, c, made(runIs("run:2", 2, "running", "c3:msg:2")))
	told(c, &last)
	if copies := testing.AllocsPerRun(10, look); copies > 50 {
		t.Errorf("a new turn, of which the many steps are none: %v copies", copies)
	}
}

func TestAToDoStaysWhenT3TellsAllAgain(t *testing.T) {
	c := connected()
	c.isCurrent = true
	list := func(status string) string {
		return item("l", 1, "todo_list", "running", fmt.Sprintf(`,"steps":[{"text":"Read it","status":%q}]`, status))
	}
	play(t, c, made(runIs("run:1", 1, "running", "c3:msg:1"), list("running")))
	c.apply(snapshotOf(t, made(runIs("run:1", 1, "running", "c3:msg:1"), list("completed"))), start)
	if got, want := workIn(workNow(c)), "running\nplan: 1 of 1: Read it"; got != want {
		t.Errorf("%q, want %q", got, want)
	}
}

func TestTheAgentsOwnReplyFindsTheListUpToDate(t *testing.T) {
	server, chat := newFakeT3(), newFakeBroker(t)
	chat.accepts = append(slices.Clone(chat.accepts), ipc.CapabilityWork)
	m := startAdapter(t, server, t.TempDir()).members[threadID]
	chat.push(message(1, "hello"))
	waitForTexts(t, server, 1)
	m.telling.Lock() // nobody tells for now
	server.tell(item("b", 1, "command_execution", "completed", `,"input":"ls"`))
	eventually(t, "the step", func() (isKnown bool) { m.locked(func() { _, isKnown = m.items["b"] }); return isKnown })
	isReady := make(chan struct{})
	go func() {
		served{m}.Replying(routeID(alpha()), true)
		close(isReady)
	}()
	select {
	case <-isReady:
		t.Error("the reply goes out though the broker doesn't know the last step")
	case <-time.After(100 * time.Millisecond):
	}
	m.telling.Unlock()
	<-isReady
	m.telling.Lock()
	defer m.telling.Unlock()
	if got := workIn(m.tales[routeID(alpha())].work); got != "running\nrun: ls" {
		t.Errorf("the broker knows %q", got)
	}
}

func TestAChatThatIsLetGoIsForgotten(t *testing.T) {
	server, chat := newFakeT3(), newFakeBroker(t)
	chat.accepts = append(slices.Clone(chat.accepts), ipc.CapabilityWork)
	m := startAdapter(t, server, t.TempDir()).members[threadID]
	chat.push(message(1, "hello"))
	known := func() (count int) {
		m.telling.Lock()
		defer m.telling.Unlock()
		return len(m.tales)
	}
	eventually(t, "the turn is told", func() bool { return known() == 1 })
	m.session.SetRouteState(nil, nil)
	eventually(t, "nothing is kept of it", func() bool { return known() == 0 })
}

func TestWorkShowsTheRunsModel(t *testing.T) {
	catalog := []provider{
		{InstanceID: "claude", Driver: "claudeAgent", DisplayName: "Claude", Enabled: true, Status: "ready", Models: []model{{Slug: "opus", Name: "Claude Opus 5.6"}}},
		{InstanceID: "agy1", Driver: "antigravity", DisplayName: "Antigravity", Enabled: true, Status: "ready", Models: []model{{Slug: "neon", Name: "Gemini Neon"}}},
		{InstanceID: "agy2", Driver: "antigravity", DisplayName: "Antigravity-work", Enabled: true, Status: "ready", Models: []model{{Slug: "neon", Name: "Gemini Neon"}}},
		{InstanceID: "codex1", Driver: "codex", DisplayName: "Codex", Enabled: true, Status: "ready", Models: []model{{Slug: "gpt", Name: "GPT 5"}}},
		{InstanceID: "codex2", Driver: "codex", DisplayName: "Codex-2", Enabled: false, Status: "ready", Models: []model{{Slug: "gpt", Name: "GPT 5"}}},
	}
	for name, test := range map[string]struct {
		sel  t3.Model
		want string
	}{
		"sole ready agent of driver":     {t3.Model{InstanceID: "claude", Model: "opus"}, "Claude Opus 5.6"},
		"two ready agents of driver":     {t3.Model{InstanceID: "agy2", Model: "neon"}, "Gemini Neon (Antigravity-work)"},
		"second agent not ready":         {t3.Model{InstanceID: "codex1", Model: "gpt"}, "GPT 5"},
		"unknown model slug shows empty": {t3.Model{InstanceID: "claude", Model: "mystery"}, ""},
		"unknown instance shows empty":   {t3.Model{InstanceID: "gone", Model: "opus"}, ""},
		"empty selection":                {t3.Model{}, ""},
	} {
		if got := modelLabel(catalog, test.sel); got != test.want {
			t.Errorf("%s: got %q, want %q", name, got, test.want)
		}
	}

	// Uses the run's own model selection, not the thread's present one.
	c := connected()
	c.knownProviders = catalog
	play(t, c, made(
		`thread.updated {"id":"thread:1","runtimeMode":"auto","modelSelection":{"instanceId":"agy1","model":"neon"}}`,
		`run.updated {"id":"run:1","ordinal":1,"status":"running","userMessageId":"c3:msg:1","modelSelection":{"instanceId":"claude","model":"opus"}}`,
	))
	if got := workNow(c).Model; got != "Claude Opus 5.6" {
		t.Errorf("work.Model = %q, want Claude Opus 5.6", got)
	}

	// End-to-end: cached providers populate Work.Model with no extra server.getConfig per work update.
	server, chat := newFakeT3(), newFakeBroker(t)
	chat.accepts = append(slices.Clone(chat.accepts), ipc.CapabilityWork)
	server.set(func() {
		server.providers = `{"instanceId":"claude","driver":"claudeAgent","displayName":"Claude","enabled":true,"status":"ready","models":[{"slug":"small","name":"Claude Opus 5.6"}]}`
	})
	startAdapter(t, server, t.TempDir())
	chat.push(message(1, "hello"))
	waitForTexts(t, server, 1)
	id := server.last()["messageId"].(string)
	server.tell(fmt.Sprintf(`run.updated {"id":"run:1","ordinal":1,"status":"running","userMessageId":%q,"modelSelection":{"instanceId":"claude","model":"small"}}`, id),
		item("b", 1, "command_execution", "running", `,"input":"ls"`))
	eventually(t, "work carries model", func() bool {
		var found bool
		chat.set(func() {
			for _, raw := range chat.works {
				var update ipc.WorkUpdateMsg
				_ = json.Unmarshal(raw, &update)
				if update.Work.Model == "Claude Opus 5.6" {
					found = true
				}
			}
		})
		return found
	})
}
