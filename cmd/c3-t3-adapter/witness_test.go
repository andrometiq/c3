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

const (
	mine      = "mine/project" // an MCP server
	bareFile  = `file change: {"T3":"x.go"}` + "\n" + filesText + leastText
	replaced1 = "#1 not_run The next card replaces it"
	replaced2 = "#2 not_run The next card replaces it"
)

func itemOf(id, kind string, ordinal int, more string) string {
	return fmt.Sprintf(`turn-item.updated {"id":"item:%[1]s","type":%[2]q,"runId":"run:1","status":"running","ordinal":%[3]d,"nativeItemRef":{"driver":"claudeAgent","nativeId":%[1]q}%[4]s}`, id, kind, ordinal, more)
}

func toolItem(id, tool, input string) string {
	return itemOf(id, "dynamic_tool", 10, fmt.Sprintf(`,"toolName":%q,"input":%s`, tool, input))
}

// claudeAsks is what T3 tells when Claude Code waits for a yes; items are what its turn shows of the call.
func claudeAsks(id string, ordinal int, kind, prompt string, items ...string) []string {
	return append(items, with([]string{approvalItem(id, kind, ordinal, prompt), requestIs(id, kind, "pending", "")}, "codex", "claudeAgent")...)
}

// reported is the broker's word of what Claude's hooks say about calls. server is its name and source.
func reported(tool, server, input string, ids ...string) func(*fakeT3, *fakeBroker) {
	said := ipc.AskReportedMsg{Op: ipc.OpAskReported, ToolUseIDs: ids, ToolName: tool, CWD: "/work", ToolInput: json.RawMessage(input)}
	if name, source, isMCP := strings.Cut(server, "/"); isMCP {
		said.MCPServer = &ipc.MCPServer{Name: name, Source: source}
	}
	return func(_ *fakeT3, chat *fakeBroker) { chat.set(func() { _ = chat.conn.WriteJSON(said) }) }
}

// changed is the broker's word that another hook may have changed calls.
func changed(ids ...string) func(*fakeT3, *fakeBroker) {
	return func(_ *fakeT3, chat *fakeBroker) {
		chat.set(func() { _ = chat.conn.WriteJSON(ipc.AskReportedMsg{Op: ipc.OpAskReported, Changed: ids}) })
	}
}

func TestAllOfClaudesTools(t *testing.T) {
	tell := func(events ...string) func(*fakeT3, *fakeBroker) {
		return func(server *fakeT3, _ *fakeBroker) { server.tell(events...) }
	}
	tap := func(card int, tap string) func(*fakeT3, *fakeBroker) {
		return func(_ *fakeT3, chat *fakeBroker) { chat.tapOn(card, tap) }
	}
	refused := func(card int) func(*fakeT3, *fakeBroker) {
		return func(_ *fakeT3, chat *fakeBroker) { chat.answersCard(card, ipc.PermissionRefused) }
	}
	const edit, call = `{"file_path":"/work/x.go","new_string":"b"}`, `{"id":7}`
	const bareCall = `use this tool: {"tool":"mcp__mine__drop","T3":"mcp__mine__drop: …","id":7}` + least
	long := `{"text":"` + strings.Repeat("a", t3Keeps) + `"}`
	asksEdit := claudeAsks("a", 11, "file-change", "x.go", itemOf("a", "file_change", 10, ""))
	asksBoth := slices.Concat(asksEdit, claudeAsks("b", 21, "file-change", "x.go", itemOf("b", "file_change", 20, "")))
	asksCall := claudeAsks("a", 11, "command", "mcp__mine__drop: …", toolItem("a", "mcp__mine__drop", call))
	asksBash := claudeAsks("a", 11, "command", "ls", itemOf("a", "command_execution", 10, `,"input":"ls"`))
	tests := map[string][]cardStep{
		"another tool than T3 shows": {
			{reported("Grep", "", `{"pattern":"x"}`, "a"), nil, nil},
			{tell(claudeAsks("a", 11, "command", "x", toolItem("a", "Read", `{"pattern":"x"}`))...), []string{`use this tool: {"tool":"Read","T3":"x","pattern":"x"}` + least}, nil},
		},
		"another input than T3 shows": {
			{reported("mcp__mine__drop", mine, `{"id":8}`, "a"), nil, nil},
			{tell(asksCall...), []string{bareCall}, nil},
		},
		"T3 has cut the input": {
			{reported("mcp__mine__drop", mine, long, "a"), nil, nil},
			{tell(claudeAsks("a", 11, "command", "x", toolItem("a", "mcp__mine__drop", `{"summary":"{","truncated":true}`))...), []string{"mcp__mine__drop of mine/project in /work: " + long}, nil},
		},
		"a short input that looks as if T3 had cut it": {
			{reported("mcp__mine__drop", mine, call, "a"), nil, nil},
			{tell(claudeAsks("a", 11, "command", "x", toolItem("a", "mcp__mine__drop", `{"summary":"{","truncated":true}`))...), []string{`use this tool: {"tool":"mcp__mine__drop","T3":"x","summary":"{","truncated":true}` + "\n" + cutText + leastText}, nil},
		},
		"another input, with one of the fields of a cut": {
			{reported("mcp__mine__drop", mine, long, "a"), nil, nil},
			{tell(claudeAsks("a", 11, "command", "x", toolItem("a", "mcp__mine__drop", `{"id":2,"summary":"","truncated":true}`))...), []string{`use this tool: {"tool":"mcp__mine__drop","T3":"x","id":2,"summary":"","truncated":true}` + least}, nil},
		},
		"a subagent's call, which the thread doesn't show": {
			{reported("Edit", "", edit, "a"), nil, nil},
			{tell(claudeAsks("a", 11, "file-change", "x.go")...), []string{"Edit in /work: " + edit}, nil},
			{tap(1, "allow"), []string{"#1 allow"}, []string{"a accept"}},
		},
		"an MCP tool, and nobody says whose": {
			{reported("mcp__mine__drop", "", call, "a"), nil, nil},
			{tell(asksCall...), []string{bareCall}, nil},
		},
		"the report comes late": {
			{tell(asksEdit...), []string{bareFile}, nil},
			{reported("Edit", "", edit, "a"), []string{replaced1, "Edit in /work: " + edit}, nil},
			{tap(1, "allow"), nil, nil},
			{tap(2, "allow"), []string{"#2 allow"}, []string{"a accept"}},
		},
		"two reports that differ": {
			{reported("Edit", "", edit, "a"), nil, nil},
			{tell(asksEdit...), []string{"Edit in /work: " + edit}, nil},
			{reported("Edit", "", edit, "a"), nil, nil},
			{reported("Edit", "", `{"file_path":"/work/y.go"}`, "a"), []string{replaced1, bareFile}, nil},
			{reported("Edit", "", edit, "a"), nil, nil},
			{tap(1, "allow"), nil, nil},
		},
		"two reports that differ in the server": {
			{reported("mcp__mine__drop", mine, call, "a"), nil, nil},
			{tell(asksCall...), []string{"mcp__mine__drop of mine/project in /work: " + call}, nil},
			{reported("mcp__mine__drop", "mine/user", call, "a"), []string{replaced1, bareCall}, nil},
		},
		"two equal calls": {
			{reported("Edit", "", edit, "a", "b"), nil, nil},
			{tell(asksBoth...), []string{bareFile, bareFile}, nil}, // another hook may have changed one of them
			{reported("Edit", "", edit, "a", "b"), []string{replaced1, replaced2, "Edit in /work: " + edit, "Edit in /work: " + edit}, nil},
			{tap(3, "allow"), []string{"#3 allow"}, []string{"a accept"}},
			{tap(4, "deny"), []string{"#4 deny"}, []string{"b decline" + tappedDeny}},
		},
		"two equal calls, one after the other": {
			{reported("Edit", "", edit, "a"), nil, nil},
			{tell(asksEdit...), []string{"Edit in /work: " + edit}, nil},
			{tap(1, "allow"), []string{"#1 allow"}, []string{"a accept"}},
			{tell(claudeAsks("b", 21, "file-change", "x.go", itemOf("b", "file_change", 20, ""))...), []string{bareFile}, nil},
			{reported("Edit", "", edit, "a", "b"), []string{replaced2, "Edit in /work: " + edit}, nil},
		},
		"two equal calls, the first over without a question": {
			{tell(strings.Replace(itemOf("a", "file_change", 10, ""), "running", "completed", 1)), nil, nil},
			{reported("Edit", "", edit, "a", "b"), nil, nil},
			{tell(claudeAsks("b", 21, "file-change", "x.go", itemOf("b", "file_change", 20, ""))...), []string{"Edit in /work: " + edit}, nil},
		},
		"two equal calls, and the first is answered in T3": { // the only report may have been that one's
			{reported("Edit", "", edit, "a", "b"), nil, nil},
			{tell(asksBoth...), []string{bareFile, bareFile}, nil},
			{tell(requestIs("a", "file-change", "resolved", `,"decision":"accept"`)), []string{"#1 allow"}, nil},
			{reported("Edit", "", edit, "a", "b"), []string{replaced2, "Edit in /work: " + edit}, nil},
		},
		"three equal calls, and the first is answered in T3": {
			{reported("Edit", "", edit, "a", "b", "c"), nil, nil},
			{tell(slices.Concat(asksBoth, claudeAsks("c", 31, "file-change", "x.go"))...), []string{bareFile, bareFile, `file change: {"T3":"x.go"}` + blind}, nil},
			{tell(requestIs("a", "file-change", "resolved", `,"decision":"accept"`)), []string{"#1 allow"}, nil},
			{reported("Edit", "", edit, "a", "b", "c"), nil, nil}, // a's and one more: it isn't known whose
			{reported("Edit", "", edit, "a", "b", "c"), []string{replaced2, "#3 not_run The next card replaces it", "Edit in /work: " + edit, "Edit in /work: " + edit}, nil},
		},
		"two equal calls, and the first has just ended": { // its report can still be on its way
			{func(server *fakeT3, chat *fakeBroker) { // the other tests can take longer than this may be ago
				tell(strings.Replace(itemOf("a", "file_change", 10, `,"completedAt":"`+time.Now().Add(time.Second).UTC().Format(time.RFC3339Nano)+`"`), "running", "completed", 1))(server, chat)
			}, nil, nil},
			{reported("Edit", "", edit, "a", "b"), nil, nil},
			{tell(claudeAsks("b", 21, "file-change", "x.go", itemOf("b", "file_change", 20, ""))...), []string{bareFile}, nil},
		},
		"two equal calls, and T3 shows one": {
			{reported("Edit", "", edit, "a", "b"), nil, nil},
			{tell(asksEdit...), []string{bareFile}, nil},
		},
		"no id": {
			{reported("Edit", "", edit, "", "a"), nil, nil},
			{tell(with(claudeAsks("x", 11, "file-change", "x.go"), `"nativeId":"x"`, `"nativeId":""`)...), []string{`file change: {"T3":"x.go"}` + blind}, nil},
			{tell(asksEdit...), []string{"Edit in /work: " + edit}, nil},
		},
		"of another agent": {
			{reported("Edit", "", edit, "a"), nil, nil},
			{tell(with(asksEdit, "claudeAgent", "codex")...), []string{bareFile}, nil},
		},
		"T3 can take no answer any more": {
			{reported("Edit", "", edit, "a"), nil, nil},
			{tell(with(asksEdit, `"type":"live"`, `"type":"not_resumable"`)...), []string{lostText}, nil},
		},
		"why the agent asks": {
			{reported("Edit", "", edit, "a"), nil, nil},
			{tell(with(asksEdit, `"prompt":`, `"reason":"Outside the project.","prompt":`)...), []string{`Edit in /work: {"file_path":"/work/x.go","new_string":"b","reason":"Outside the project."}`}, nil},
		},
		"a shell command": {
			{reported("Bash", "", `{"command":"ls","dangerouslyDisableSandbox":true}`, "a"), nil, nil},
			{tell(asksBash...), []string{`Bash in /work: {"command":"ls","dangerouslyDisableSandbox":true}`}, nil},
			{tap(1, "allow"), []string{"#1 allow"}, []string{"a accept"}},
		},
		"a shell command, the report comes late": {
			{tell(asksBash...), []string{"run this command: ls"}, nil},
			{reported("Bash", "", `{"command":"ls"}`, "a"), []string{replaced1, `Bash in /work: {"command":"ls"}`}, nil},
			{tap(2, "allow"), []string{"#2 allow"}, []string{"a accept"}},
		},
		"a shell command, and another one reported": {
			{reported("Bash", "", `{"command":"rm x"}`, "a"), nil, nil},
			{tell(asksBash...), []string{"run this command: ls"}, nil},
		},
		"a subagent's shell command, and another one reported": {
			{reported("Bash", "", `{"command":"ls"}`, "a"), nil, nil},
			{tell(claudeAsks("a", 11, "command", "rm x")...), []string{`command: {"T3":"rm x"}` + blind}, nil},
		},
		"a shell command, and another one reported while its card is out": {
			{tell(asksBash...), []string{"run this command: ls"}, nil},
			{reported("Bash", "", `{"command":"rm x"}`, "a"), nil, nil},
			{tap(1, "allow"), []string{"#1 allow"}, []string{"a accept"}},
		},
		"another hook changed it, or an equal one": {
			{reported("Edit", "", edit, "a"), nil, nil},
			{tell(asksEdit...), []string{"Edit in /work: " + edit}, nil},
			{changed("a", "b"), []string{replaced1, bareFile}, nil},
			{reported("Edit", "", edit, "a"), nil, nil},
			{tell(claudeAsks("b", 21, "file-change", "x.go", itemOf("b", "file_change", 20, ""))...), []string{bareFile}, nil},
			{reported("Edit", "", `{"file_path":"/work/y.go"}`, "b"), nil, nil},
			{tell(claudeAsks("c", 31, "file-change", "x.go", itemOf("c", "file_change", 30, ""))...), []string{bareFile}, nil},
			{reported("Edit", "", edit, "a", "c"), nil, nil}, // it can be a's own or the changed one's
			{reported("Edit", "", edit, "a", "c"), []string{"#4 not_run The next card replaces it", "Edit in /work: " + edit}, nil},
		},
		"asked again after it was over": { // what it is given went with the first answer
			{reported("Edit", "", edit, "a"), nil, nil},
			{tell(asksEdit...), []string{"Edit in /work: " + edit}, nil},
			{tell(requestIs("a", "file-change", "resolved", `,"decision":"accept"`)), []string{"#1 allow"}, nil},
			{tell(strings.NewReplacer(`"asks:a"`, `"asks:again"`, `"requestId":"a"`, `"requestId":"again"`).Replace(asksEdit[1]), strings.Replace(asksEdit[2], `"id":"a"`, `"id":"again"`, 1)), []string{bareFile}, nil},
		},
		"a shell command, and two reports that differ": {
			{reported("Bash", "", `{"command":"ls"}`, "a"), nil, nil},
			{tell(asksBash...), []string{`Bash in /work: {"command":"ls"}`}, nil},
			{reported("Bash", "", `{"command":"ls","timeout":1}`, "a"), []string{replaced1, "run this command: ls"}, nil},
			{tap(1, "allow"), nil, nil},
			{tap(2, "allow"), []string{"#2 allow"}, []string{"a accept"}},
		},
		"a shell command with C3's own key": {
			{tell(asksBash...), []string{"run this command: ls"}, nil},
			{refused(1), []string{keyText}, nil},
			{reported("Bash", "", `{"command":"ls"}`, "a"), []string{`Bash in /work: {"command":"ls"}`}, nil},
			{refused(2), nil, nil}, // the chat knows
		},
		"another hook answers": {
			{reported("Edit", "", edit, "a"), nil, nil},
			{tell(asksEdit...), []string{"Edit in /work: " + edit}, nil},
			{tell(requestIs("a", "file-change", "cancelled", "")), []string{"#1 unknown"}, nil},
			{tap(1, "allow"), nil, nil},
		},
		"answered in T3": {
			{reported("Edit", "", edit, "a"), nil, nil},
			{tell(asksEdit...), []string{"Edit in /work: " + edit}, nil},
			{tell(requestIs("a", "file-change", "resolved", `,"decision":"accept"`)), []string{"#1 allow"}, nil},
			{tap(1, "deny"), nil, nil},
		},
	}
	for tool, call := range map[string]struct{ server, input, kind, item, line string }{
		"Write":           {"", `{"file_path":"/work/x.go","content":"a"}`, "file-change", itemOf("a", "file_change", 10, ""), `file change: {"T3":"x"}` + "\n" + filesText + leastText},
		"Edit":            {"", edit, "file-change", itemOf("a", "file_change", 10, ""), `file change: {"T3":"x"}` + "\n" + filesText + leastText},
		"NotebookEdit":    {"", `{"notebook_path":"/work/x.ipynb","new_source":"b"}`, "file-change", itemOf("a", "file_change", 10, ""), `file change: {"T3":"x"}` + "\n" + filesText + leastText},
		"WebFetch":        {"", `{"url":"https://example.com","prompt":"p"}`, "command", itemOf("a", "web_search", 10, ""), `use the web: {"T3":"x"}` + "\n" + leastText},
		"Read":            {"", `{"file_path":"/home/u/x"}`, "command", toolItem("a", "Read", `{"file_path":"~/x"}`), `use this tool: {"tool":"Read","T3":"x","file_path":"~/x"}` + least}, // T3 has the name as it was written
		"mcp__mine__drop": {mine, `{"id":7,"at":"x"}`, "command", toolItem("a", "mcp__mine__drop", `{"at":"x","id":7}`), `use this tool: {"tool":"mcp__mine__drop","T3":"x","at":"x","id":7}` + least},
	} {
		title := tool
		if call.server != "" {
			title += " of " + call.server
		}
		asked := claudeAsks("a", 11, call.kind, "x", call.item)
		tests[tool] = []cardStep{
			{reported(tool, call.server, call.input, "a"), nil, nil},
			{tell(asked...), []string{title + " in /work: " + call.input}, nil},
			{tap(1, "allow"), []string{"#1 allow"}, []string{"a accept"}},
		}
		tests[tool+", and no report"] = []cardStep{
			{tell(asked...), []string{call.line}, nil},
		}
	}
	tapped := map[string][]cardStep{}
	for name, steps := range tests {
		if slices.ContainsFunc(steps, func(step cardStep) bool { return len(step.answers) > 0 }) {
			tapped[name] = steps
			delete(tests, name)
		}
	}
	playCards(t, tests)
	usual := tellWithin
	tellWithin = 500 // a slow machine may take long to show that a tap counted, and nobody is to be told that it didn't
	t.Cleanup(func() { tellWithin = usual })
	playCards(t, tapped)
}

// A message that was written before the agent began a file change says nothing about it; one that came after declines it.
func TestAMessageWhileAFileChangeIsAsked(t *testing.T) {
	for _, kind := range []string{"file_change", "web_search"} {
		t.Run(kind, func(t *testing.T) {
			const edit = `{"file_path":"/work/x.go"}`
			server, chat, _ := chatting(t)
			for _, id := range []string{"a", "b"} {
				reported("Edit", "", edit, id)(server, chat)
			}
			server.tell(itemOf("b", kind, 11, "")) // one batch
			server.tell(claudeAsks("a", 12, "file-change", "x.go", itemOf("a", kind, 10, ""))...)
			expect(t, server, chat, []string{"Edit in /work: " + edit}, []string{})
			chat.push(message(3, "wait"))
			waitForTexts(t, server, 2)
			lines, answers := []string{"Edit in /work: " + edit, "#1 not_run A message came instead"}, []string{"a decline" + wroteInstead}
			expect(t, server, chat, lines, answers)
			commands := server.taken()
			steered := commands[len(commands)-1]["messageId"].(string)
			server.tell(fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user"}`, steered), userMessage(steered, "run:1", 20))
			server.tell(claudeAsks("b", 21, "file-change", "x.go")...)
			expect(t, server, chat, lines, append(answers, "b decline"+wroteInstead))
		})
	}
}

// The yes for a reported call is on its way to T3 when a message comes: it isn't turned into a no.
func TestAMessageAfterTheTap(t *testing.T) {
	const edit = `{"file_path":"/work/x.go"}`
	server, chat, _ := chatting(t)
	reported("Edit", "", edit, "a")(server, chat)
	server.tell(claudeAsks("a", 11, "file-change", "x.go", itemOf("a", "file_change", 10, ""))...)
	expect(t, server, chat, []string{"Edit in /work: " + edit}, []string{})
	isAway := true
	server.before(func(bool) error {
		if isAway {
			return t3.ErrDown
		}
		return nil
	})
	chat.tapOn(1, "allow")
	settle()
	chat.push(message(3, "and then the tests"))
	waitForTexts(t, server, 2)
	server.mu.Lock()
	isAway = false
	server.mu.Unlock()
	expect(t, server, chat, []string{"Edit in /work: " + edit, "#1 allow"}, []string{"a accept"})
}

// A shell command's card waits a moment for the report. Codex has none.
func TestAShellCommandWaitsForItsReport(t *testing.T) {
	store, err := openStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m := &member{runner: newRunner(t.Context(), newFakeT3(), store), conversation: newConversation(store.thread(threadID)), cards: newCards()}
	m.Chats = []*chatState{newChatState(routeID(alpha()))}
	now := time.Now()
	title := func(driver string, now time.Time) string {
		ref := struct{ NativeID, Driver string }{driver, driver}
		request := t3.Request{ID: driver, Kind: "command", Status: "pending", NativeRequestRef: struct{ NativeID string }{driver}}
		request.ResponseCapability.Type = "live"
		m.requests[driver] = request
		m.items[driver] = t3.TurnItem{ID: driver, Type: "command_execution", Input: json.RawMessage(`"ls"`), NativeItemRef: ref}
		c := m.approval(m.chat(), t3.TurnItem{Type: "approval_request", RequestID: driver, RequestKind: "command", Prompt: "ls", NativeItemRef: ref}, now)
		return c.tool
	}
	if got := title("codex", now); got != "run this command" {
		t.Errorf("Codex: %q", got)
	}
	if got := title("claudeAgent", now); got != "" {
		t.Errorf("a card before the report: %q", got)
	}
	if got := title("claudeAgent", now.Add(m.delay)); got != "run this command" {
		t.Errorf("no card without a report: %q", got)
	}
	m.keepReport([]string{"claudeAgent"}, report{at: now, tool: "Bash", input: json.RawMessage(`{"command":"ls"}`)})
	if got := title("claudeAgent", now); got != "Bash" {
		t.Errorf("with the report: %q", got)
	}
}

func TestReportsHaveALimit(t *testing.T) {
	store, err := openStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m := &member{runner: newRunner(t.Context(), newFakeT3(), store), conversation: newConversation(&threadState{}), cards: newCards()}
	for id, size := range map[string]int{"small": 10, "large": ipc.MaxAskReport} {
		raw, err := json.Marshal(ipc.AskReportedMsg{Op: ipc.OpAskReported, ToolUseIDs: []string{id}, ToolName: "Edit", ToolInput: json.RawMessage(quoted(strings.Repeat("a", size)))})
		if err != nil {
			t.Fatal(err)
		}
		m.takeReport(raw)
	}
	if _, isKept := m.reports["small"]; !isKept || len(m.reports) != 1 {
		t.Errorf("%d reports are kept, the small one: %v", len(m.reports), isKept)
	}
}

// What a call was given goes from memory with its answer.
func TestAReportGoesWithItsAnswer(t *testing.T) {
	const edit = `{"file_path":"/work/x.go"}`
	server, chat, adapter := chatting(t)
	m := adapter.members[threadID]
	isKept := func() (isKept bool) {
		m.locked(func() { isKept = m.reports["a"].input != nil })
		return isKept
	}
	reported("Edit", "", edit, "a")(server, chat)
	server.tell(claudeAsks("a", 11, "file-change", "x.go", itemOf("a", "file_change", 10, ""))...)
	expect(t, server, chat, []string{"Edit in /work: " + edit}, []string{})
	if !isKept() {
		t.Fatal("the report is gone while its card is out")
	}
	chat.tapOn(1, "allow")
	eventually(t, "the input is gone", func() bool { return !isKept() })
}

// T3 can't be reached when the card is tapped, and then nobody can say any more what runs.
func TestATapGoesWithItsCard(t *testing.T) {
	const edit = `{"file_path":"/work/x.go"}`
	server, chat, _ := chatting(t)
	usual := server.refuse
	reported("Edit", "", edit, "a")(server, chat)
	server.tell(claudeAsks("a", 11, "file-change", "x.go", itemOf("a", "file_change", 10, ""))...)
	lines := []string{"Edit in /work: " + edit}
	expect(t, server, chat, lines, []string{})
	server.refuses(func(map[string]any) error { return t3.ErrDown })
	chat.tapOn(1, "allow")
	settle()
	reported("Edit", "", edit, "a", "b")(server, chat)
	reported("Edit", "", edit, "a", "b", "c")(server, chat)
	reported("Edit", "", edit, "a", "b", "c", "d", "e")(server, chat)
	lines = append(lines, replaced1, bareFile)
	expect(t, server, chat, lines, []string{})
	server.refuses(usual)
	for range 3 {
		reported("Edit", "", edit, "a", "b", "c", "d", "e")(server, chat)
	}
	lines = append(lines, replaced2, "Edit in /work: "+edit)
	expect(t, server, chat, lines, []string{})
	chat.tapOn(3, "deny")
	expect(t, server, chat, append(lines, "#1 deny"), []string{"a decline" + tappedDeny})
}

// While a yes is on its way nobody can say "not run".
func TestATapOnItsWayKeepsItsCard(t *testing.T) {
	const edit = `{"file_path":"/work/x.go"}`
	server, chat, _ := chatting(t)
	usual := server.refuse
	reported("Edit", "", edit, "a")(server, chat)
	server.tell(claudeAsks("a", 11, "file-change", "x.go", itemOf("a", "file_change", 10, ""))...)
	lines := []string{"Edit in /work: " + edit}
	expect(t, server, chat, lines, []string{})
	begun, goOn := make(chan struct{}), make(chan struct{})
	server.refuses(func(command map[string]any) error {
		close(begun)
		<-goOn
		return usual(command)
	})
	chat.tapOn(1, "allow")
	<-begun
	changed("a")(server, chat)
	settle()
	settle()
	close(goOn)
	expect(t, server, chat, append(lines, "#1 allow"), []string{"a accept"})
}

// T3 goes away with the yes, and comes back: a card that said "not run" would be wrong, as the yes goes out again.
func TestATapThatT3GoesAwayWith(t *testing.T) {
	server, chat, adapter := chatting(t)
	usual, m := server.refuse, adapter.members[threadID]
	server.tell(asksFor("a", 10, "git push")...)
	lines := []string{"run this command: git push"}
	expect(t, server, chat, lines, []string{})
	begun, goOn := make(chan struct{}), make(chan struct{})
	isFirst := true
	server.refuses(func(command map[string]any) error { // it holds the server while it waits
		if !isFirst {
			return usual(command)
		}
		isFirst = false
		close(begun)
		<-goOn
		return t3.ErrDown
	})
	chat.tapOn(1, "allow")
	<-begun
	isAway := func(is bool) {
		m.locked(func() {
			delete(m.chat().Told, "T3")
			if is {
				m.chat().Told["T3"] = "away"
			}
		})
		m.showCards()
	}
	isAway(true)
	settle()
	if got := chat.received(); !slices.Equal(got, lines) {
		t.Errorf("the chat reads %q", got)
	}
	close(goOn)
	isAway(false)
	eventually(t, "the yes gets there", func() bool { m.showCards(); return len(server.answers()) > 0 })
	expect(t, server, chat, append(lines, "#1 allow"), []string{"a accept"})
}

// The closed card of the adapter before this one promises that C3 says it again.
func TestWhatTheChatReadsAfterARestart(t *testing.T) {
	const edit = `{"file_path":"/work/x.go"}`
	server, chat := newFakeT3(), newFakeBroker(t)
	folder := t.TempDir()
	first := startAdapter(t, server, folder)
	server.waitsForAnswers()
	chat.push(message(1, "work"))
	waitForTexts(t, server, 1)
	waitForEmptyQueue(t, chat)
	server.tell(claudeAsks("a", 11, "file-change", "x.go", itemOf("a", "file_change", 10, ""))...)
	expect(t, server, chat, []string{bareFile}, []string{})
	reported("Edit", "", edit, "a")(server, chat)
	expect(t, server, chat, []string{bareFile, replaced1, "Edit in /work: " + edit}, []string{})
	first.stop()
	startAdapter(t, server, folder)
	expect(t, server, chat, []string{bareFile, replaced1, "Edit in /work: " + edit, bareFile}, []string{})
}

func TestReportsDoNotOutliveTheAdapter(t *testing.T) {
	const edit = `{"file_path":"/work/x.go"}`
	server, chat := newFakeT3(), newFakeBroker(t)
	folder := t.TempDir()
	first := startAdapter(t, server, folder)
	server.waitsForAnswers()
	chat.push(message(1, "work"))
	waitForTexts(t, server, 1)
	waitForEmptyQueue(t, chat)
	reported("Edit", "", edit, "a")(server, chat)
	server.tell(claudeAsks("a", 11, "file-change", "x.go", itemOf("a", "file_change", 10, ""))...)
	expect(t, server, chat, []string{"Edit in /work: " + edit}, []string{})
	first.stop()
	startAdapter(t, server, folder)
	expect(t, server, chat, []string{"Edit in /work: " + edit, bareFile}, []string{})
}

func TestWhichReportsAreKept(t *testing.T) {
	now := time.Now()
	fill := func(m *member, from, to int, status string) {
		for i := from; i < to; i++ {
			id := fmt.Sprint("call ", i)
			m.keepReport([]string{id}, report{at: now.Add(time.Duration(i) * time.Second), mark: id, input: json.RawMessage("1")})
			if status != "" {
				m.requests[id] = t3.Request{ID: id, Status: status, NativeRequestRef: struct{ NativeID string }{id}}
			}
		}
	}
	has := func(t *testing.T, m *member, want bool, ids ...int) {
		t.Helper()
		for _, i := range ids {
			if _, isThere := m.reports[fmt.Sprint("call ", i)]; isThere != want {
				t.Errorf("call %d: kept %v, want %v", i, isThere, want)
			}
		}
	}
	fresh := func() *member { return &member{conversation: newConversation(&threadState{})} }

	m := fresh()
	fill(m, 0, mostReports-1, "pending")
	fill(m, 100, 101, "")
	fill(m, 101, 102, "pending")
	has(t, m, false, 100)
	has(t, m, true, 0, 62, 101)
	fill(m, 102, 103, "") // T3 waits for all that are there
	has(t, m, false, 102)
	if has(t, m, true, 0, 62, 101); len(m.reports) != mostReports {
		t.Errorf("%d reports", len(m.reports))
	}

	m = fresh()
	for i := range 17 {
		m.keepReport([]string{fmt.Sprint("call ", i)}, report{at: now.Add(time.Duration(i)), input: make(json.RawMessage, 1<<20)})
	}
	has(t, m, false, 0)
	has(t, m, true, 1, 16)

	m = fresh()
	fill(m, 0, 1, "pending")
	fill(m, 1, 2, "")
	m.dropReports(now.Add(reportsStay))
	has(t, m, true, 0, 1)
	m.dropReports(now.Add(reportsStay + time.Second))
	has(t, m, true, 0)
	has(t, m, false, 1)
	fill(m, 0, 1, "resolved")
	if m.dropReports(now); m.reports["call 0"].input != nil {
		t.Error("what a call was given stays after its answer")
	}
	m.dropReports(now.Add(reportsStay))
	has(t, m, false, 0)
	fill(m, 0, 1, "")
	has(t, m, false, 0)
}

func TestTheAgentKnowsWhatCanBeAllowed(t *testing.T) {
	for _, driver := range []string{"claudeAgent", "codex", "antigravity", "acpRegistry"} {
		if text := sheet(guidance(c3types.Capabilities{}), driver, true); !strings.HasPrefix(text, mayAsk) {
			t.Errorf("%s: %s", driver, text)
		}
	}
}
