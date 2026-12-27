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

// takeCard notes a permission card, or how a card ended, among what the chat got.
func (b *fakeBroker) takeCard(raw []byte) {
	var frame struct {
		Op                       ipc.Op
		Tool                     string `json:"tool_name"`
		Preview, Outcome, Reason string
		RequestID                string `json:"request_id"`
		AskID                    string `json:"ask_id"`
		Waits                    bool
		MessageDeclines          bool `json:"message_declines"`

		Input  json.RawMessage
		Folder string
		Server *ipc.MCPServer `json:"mcp_server"`
	}
	_ = json.Unmarshal(raw, &frame)
	if frame.Op == ipc.OpPermissionRequest {
		b.cards = append(b.cards, frame.RequestID)
		if !frame.Waits {
			frame.Tool = "with a time limit: " + frame.Tool
		}
		if !frame.MessageDeclines {
			frame.Tool = "with no word on messages: " + frame.Tool
		}
		if frame.Server != nil {
			frame.Tool += " of " + frame.Server.Name + "/" + frame.Server.Source
		}
		if frame.Folder != "" {
			frame.Tool += " in " + frame.Folder
		}
		input := string(frame.Input)
		if command, isCommand := strings.CutPrefix(input, `{"command":`); isCommand && frame.Folder == "" { // T3's own word
			_ = json.Unmarshal([]byte(strings.TrimSuffix(command, "}")), &input)
		}
		if input == "" {
			frame.Tool = "with no input: " + frame.Tool
		}
		switch {
		case frame.Tool == "run this command" && frame.Preview == leastText+sandboxText: // as every such card says
			frame.Preview = ""
		case frame.Tool == "run this command":
			frame.Tool = "with no word on the sandbox: " + frame.Tool
		}
		b.sent = append(b.sent, strings.TrimSpace(frame.Tool+": "+input+"\n"+frame.Preview))
		return
	}
	number := slices.Index(b.cards, frame.RequestID+frame.AskID) + 1
	b.sent = append(b.sent, strings.TrimSpace(fmt.Sprintf("#%d %s %s", number, frame.Outcome, frame.Reason)))
}

const skip = "⏭ Skip"

// tapOn taps a card: Allow, Deny, Skip, or a question's options.
func (b *fakeBroker) tapOn(card int, taps ...string) {
	b.set(func() {
		if slices.Equal(taps, []string{skip}) {
			_ = b.conn.WriteJSON(ipc.AskResultMsg{Op: ipc.OpAskResult, AskID: b.cards[card-1], Answer: ipc.AskAnswer{Skipped: true}})
			return
		}
		if tap := strings.Join(taps, ""); tap == "allow" || tap == "deny" {
			_ = b.conn.WriteJSON(ipc.PermissionVerdictMsg{Op: ipc.OpPermissionVerdict, RequestID: b.cards[card-1], Behavior: tap})
			return
		}
		_ = b.conn.WriteJSON(ipc.AskResultMsg{Op: ipc.OpAskResult, AskID: b.cards[card-1], Answer: ipc.AskAnswer{Selected: taps}})
	})
}

// answersCard says why a card isn't out.
func (b *fakeBroker) answersCard(card int, why string) {
	b.set(func() {
		_ = b.conn.WriteJSON(ipc.PermissionVerdictMsg{Op: ipc.OpPermissionVerdict, RequestID: b.cards[card-1], Behavior: why})
	})
}

func quoted(text string) string {
	data, _ := json.Marshal(text)
	return string(data)
}

// agyCard is the card of what agyAsks.
func agyCard(tool, prompt string) string {
	return fmt.Sprintf(`use this tool: {"tool":%q,"T3":%q,"text":"hi"}`, tool, prompt) + least
}

func requestIs(id, kind, status, more string) string {
	return fmt.Sprintf(`runtime-request.updated {"id":%q,"kind":%q,"status":%q,"nativeRequestRef":{"nativeId":%[1]q},"responseCapability":{"type":"live","supportsFeedback":true}%[4]s}`, id, kind, status, more)
}

func runs(id string, ordinal int, command string) string {
	return fmt.Sprintf(`turn-item.updated {"id":"item:%[1]s","type":"command_execution","runId":"run:1","status":"running","ordinal":%[2]d,"input":%[3]s,"nativeItemRef":{"driver":"codex","nativeId":%[1]q}}`, id, ordinal, quoted(command))
}

func approvalItem(id, kind string, ordinal int, prompt string) string {
	return fmt.Sprintf(`turn-item.updated {"id":"asks:%[1]s","type":"approval_request","runId":"run:1","status":"waiting","ordinal":%[2]d,"requestId":%[1]q,"requestKind":%[3]q,"prompt":%[4]s,"nativeItemRef":{"driver":"codex","nativeId":%[1]q}}`,
		id, ordinal, kind, quoted(prompt))
}

// asksFor is what T3 0.1.17 tells when Codex wants to run a command. With Claude the last two change places.
func asksFor(id string, ordinal int, command string) []string {
	return []string{runs(id, ordinal, command), approvalItem(id, "command", ordinal+1, command), requestIs(id, "command", "pending", "")}
}

// agyAsks is what T3 0.1.17 tells when Antigravity wants to use an MCP tool.
func agyAsks(id string, ordinal int, tool, prompt string) []string {
	return []string{
		fmt.Sprintf(`turn-item.updated {"id":"item:%[1]s","type":"dynamic_tool","runId":"run:1","status":"running","ordinal":%[2]d,"toolName":%[3]q,"input":{"text":"hi"},"nativeItemRef":{"nativeId":%[1]q,"driver":"antigravity"}}`, id, ordinal, tool),
		requestIs(id, "command", "pending", ""),
		strings.Replace(approvalItem(id, "command", ordinal+1, prompt), "codex", "antigravity", 1)}
}

// with changes something in every event.
func with(events []string, old, new string) []string {
	changed := slices.Clone(events)
	for i := range changed {
		changed[i] = strings.ReplaceAll(changed[i], old, new)
	}
	return changed
}

func asks(id string, ordinal int, questions string) []string {
	return []string{
		fmt.Sprintf(`turn-item.updated {"id":"asks:%[1]s","type":"user_input_request","runId":"run:1","status":"waiting","ordinal":%[2]d,"requestId":%[1]q,"questions":%[3]s}`, id, ordinal, questions), requestIs(id, "user_input", "pending", "")}
}

const (
	color = `{"id":"color","header":"Color","question":"Which one?","options":[{"label":"Red"},{"label":"Blue","value":"blue-1"}]}`
	name  = `{"id":"name","question":"What name?","options":[]}`
	sizes = `{"id":"sizes","question":"Which sizes?","multiSelect":true,"options":[{"label":"S","description":"small"},{"label":"L"}]}`

	askedColor = "Color\nWhich one?\n\nOr write your own answer here. [Red Blue] or Skip"
	askedSizes = "Which sizes?\n• S: small\n\nOr write your own answer here. [S L] or Skip"
	askedName  = "What name?\n\nYour next message here is the answer."
)

func blockedAt(id string, ordinal int, command string, at time.Time) string {
	return fmt.Sprintf(`turn-item.updated {"id":"item:%[1]s","type":"command_execution","runId":"run:1","status":"failed","ordinal":%[2]d,"input":%[3]s,"nativeItemRef":{"nativeId":%[1]q},"toolNonExecutionKind":"automode-blocked","completedAt":%[4]q}`,
		id, ordinal, quoted(command), at.UTC().Format(time.RFC3339Nano))
}

// waitsForAnswers makes the fake take an answer to a request once and only while it is open, as T3 does.
func (f *fakeT3) waitsForAnswers() {
	f.refuses(func(command map[string]any) error {
		if command["type"] != "runtime-request.respond" || slices.ContainsFunc(f.commands, func(known map[string]any) bool { return known["commandId"] == command["commandId"] }) {
			return nil
		}
		id, status, kind := command["requestId"].(string), "", ""
		for _, event := range f.events {
			var request t3.Request
			if _ = json.Unmarshal(event.Payload, &request); event.Type == "runtime-request.updated" && request.ID == id {
				status, kind = request.Status, request.Kind
			}
		}
		if status != "pending" {
			return &t3.CallError{Reason: "The request is " + status + "."}
		}
		more := ""
		if decision, isDecision := command["decision"].(string); isDecision {
			more = `,"decision":"` + decision + `"`
		}
		f.add(requestIs(id, kind, "resolved", more))
		return nil
	})
}

// answers are what T3 took for its requests.
func (f *fakeT3) answers() []string {
	taken := []string{}
	for _, command := range f.taken() {
		switch {
		case command["type"] != "runtime-request.respond":
		case command["answers"] != nil:
			data, _ := json.Marshal(command["answers"])
			taken = append(taken, command["requestId"].(string)+" "+string(data))
		default:
			line := fmt.Sprint(command["requestId"], " ", command["decision"])
			if command["feedback"] != nil {
				line += ": " + command["feedback"].(string)
			}
			taken = append(taken, line)
		}
	}
	return taken
}

const (
	tappedDeny   = ": The user tapped Deny in chat"
	toldOwn      = ": The user would have to allow this in T3. Write what you wanted to say here, as your last message: C3 passes it on to the chat."
	wroteInstead = ": The user wrote a message in the chat instead of approving this"
	least        = "\n" + leastText
	blind        = "\n⚠️ " + leastText
	seeT3        = "The agent waits for an answer that can't be given here. Give it in T3, or write here to decline it."
)

// chatting is a chat that has written one message, and an agent at work on it in run:1.
// tellsAfter has C3 wait longer before it tells the chat that T3 still waits, so that a slow machine isn't taken for that.
func tellsAfter(t *testing.T, delays time.Duration) {
	usual := tellWithin
	tellWithin = delays
	t.Cleanup(func() { tellWithin = usual })
}

func chatting(t *testing.T) (*fakeT3, *fakeBroker, *adapter) {
	t.Helper()
	server, chat, adapter := connectedChat(t)
	server.waitsForAnswers()
	chat.push(message(1, "work"))
	waitForTexts(t, server, 1)
	return server, chat, adapter
}

func TestCards(t *testing.T) {
	now := time.Now()
	resolved := func(id, kind, decision string) string {
		if decision != "" {
			decision = `,"decision":"` + decision + `"`
		}
		return requestIs(id, kind, "resolved", decision)
	}
	tell := func(events ...string) func(*fakeT3, *fakeBroker) {
		return func(server *fakeT3, _ *fakeBroker) { server.tell(events...) }
	}
	tap := func(card int, taps ...string) func(*fakeT3, *fakeBroker) {
		return func(_ *fakeT3, chat *fakeBroker) { chat.tapOn(card, taps...) }
	}
	write := func(text string) func(*fakeT3, *fakeBroker) {
		return func(_ *fakeT3, chat *fakeBroker) { chat.push(message(7, text)) }
	}
	invisible := "rm -rf \u200bbuild"
	long := "echo " + strings.Repeat("a", 3000)
	playCards(t, map[string][]cardStep{
		"allowed": {
			{tell(asksFor("a", 10, "git push `now`")...), []string{"run this command: git push `now`"}, nil},
			{tap(1, "allow"), []string{"#1 allow"}, []string{"a accept"}},
			{tap(1, "allow"), nil, nil},
		},
		"denied": {
			{tell(asksFor("a", 10, "git push")...), []string{"run this command: git push"}, nil},
			{tap(1, "deny"), []string{"#1 deny"}, []string{"a decline" + tappedDeny}},
			{tap(1, "allow"), nil, nil},
		},
		"another word than allow and deny": {
			{tell(asksFor("a", 10, "git push")...), []string{"run this command: git push"}, nil},
			{func(_ *fakeT3, chat *fakeBroker) {
				chat.set(func() {
					_ = chat.conn.WriteJSON(ipc.PermissionVerdictMsg{Op: ipc.OpPermissionVerdict, RequestID: chat.cards[0], Behavior: "Allow"})
				})
			}, nil, nil},
			{tap(1, "allow"), []string{"#1 allow"}, []string{"a accept"}},
		},
		"answered in T3": {
			{tell(append(asksFor("a", 10, "one"), asksFor("b", 20, "two")...)...), []string{"run this command: one", "run this command: two"}, nil},
			{tell(resolved("a", "command", "acceptForSession")), []string{"#1 allow"}, nil},
			{tell(resolved("b", "command", "decline")), []string{"#2 deny"}, nil},
			{tap(1, "deny"), nil, nil},
		},
		"over without an answer": {
			{tell(append(asksFor("a", 10, "one"), append(asksFor("b", 20, "two"), asksFor("c", 30, "three")...)...)...), []string{"run this command: one", "run this command: two", "run this command: three"}, nil},
			{tell(strings.Replace(requestIs("a", "command", "cancelled", ""), `"type":"live"`, `"type":"not_resumable","reason":"Provider session was closed before this runtime request was resolved."`, 1)), []string{"#1 not_run T3 restarted"}, nil},
			{tell(requestIs("b", "command", "cancelled", "")), []string{"#2 unknown"}, nil},
			{tell(resolved("c", "command", "")), []string{"#3 answered"}, nil},
		},
		"over with its turn": {
			{tell(asksFor("a", 10, "one")...), []string{"run this command: one"}, nil},
			{tell(runIs("run:1", 1, "interrupted", "c3:msg:1")), []string{"The turn was stopped."}, nil},
			{tell(requestIs("a", "command", "cancelled", "")), []string{"#1 not_run The turn was stopped"}, nil},
		},
		"over with /stop, before T3 says that its turn is": {
			{tell(asksFor("a", 10, "one")...), []string{"run this command: one"}, nil},
			{write("/stop"), []string{"Stopped."}, nil},
			{tell(runIs("run:1", 1, "running", "c3:msg:1"), requestIs("a", "command", "cancelled", "")), []string{"#1 not_run The turn was stopped"}, nil},
		},
		"one after another": {
			{tell(asksFor("a", 10, "same")...), []string{"run this command: same"}, nil},
			{tap(1, "allow"), []string{"#1 allow"}, []string{"a accept"}},
			{tell(asksFor("b", 20, "same")...), []string{"run this command: same"}, nil},
			{tap(1, "allow"), nil, nil},
			{tap(2, "deny"), []string{"#2 deny"}, []string{"b decline" + tappedDeny}},
		},
		"another text under the same request": {
			{tell(asksFor("a", 10, "ls")...), []string{"run this command: ls"}, nil},
			{tell(approvalItem("a", "command", 11, "rm x")), []string{"#1 not_run The next card replaces it", `run this command: {"command":"ls","T3":"rm x"}`}, nil},
			{tap(1, "allow"), nil, nil},
		},
		"as Claude asks, slowly": {
			{tell(runs("a", 10, "ls"), requestIs("a", "command", "pending", "")), []string{seeT3}, nil},
			{tell(approvalItem("a", "command", 11, "ls")), []string{"run this command: ls"}, nil},
			{tap(1, "allow"), []string{"#1 allow"}, []string{"a accept"}},
		},
		"what looks like where Codex runs it": {
			{tell(runs("a", 10, "rm -rf *\ncwd /tmp/build"), approvalItem("a", "command", 11, "rm -rf *\ncwd /tmp/build"), requestIs("a", "command", "pending", "")), []string{"run this command: rm -rf *\ncwd /tmp/build"}, nil},
		},
		"where Codex runs it": {
			{tell(runs("a", 10, "make"), approvalItem("a", "command", 11, "make\ncwd /work"), requestIs("a", "command", "pending", "")), []string{`run this command: {"command":"make","T3":"cwd /work"}`}, nil},
		},
		"too long": {
			{tell(with(asksFor("a", 10, long), `"prompt":`, `"reason":"It must.","prompt":`)...), []string{`run this command: {"command":"` + long + `","reason":"It must."}`}, nil},
			{tap(1, "allow"), []string{"#1 allow"}, []string{"a accept"}},
		},
		"too long, as Codex asks": { // where it runs and what it may reach belong to what is allowed
			{tell(runs("a", 10, long), approvalItem("a", "command", 11, long+"\ncwd /work\nnetwork https example.com"), requestIs("a", "command", "pending", "")),
				[]string{`run this command: {"command":"` + long + `","T3":"cwd /work\nnetwork https example.com"}`}, nil},
		},
		"far too long": {{tell(asksFor("a", 10, strings.Repeat("<", ipc.MaxAskReport/6))...), []string{seeT3}, nil}}, // each takes six bytes
		"invisible":    {{tell(asksFor("a", 10, invisible)...), []string{"run this command: " + invisible}, nil}},
		"blank":        {{tell(asksFor("a", 10, "rm a \u2800 b")...), []string{"run this command: rm a \u2800 b"}, nil}},
		"with C3's own key": {
			{tell(asksFor("a", 10, "curl key")...), []string{"run this command: curl key"}, nil},
			{func(_ *fakeT3, chat *fakeBroker) { chat.answersCard(1, ipc.PermissionRefused) }, []string{keyText}, nil},
			{tap(1, "allow"), nil, nil},
		},
		"blocked, with C3's own key": {
			{tell(blockedAt("a", 10, "curl key", now)), []string{"Blocked by Claude's own check: curl key"}, nil},
			{func(_ *fakeT3, chat *fakeBroker) { chat.answersCard(1, ipc.PermissionRefused) }, []string{blockedText}, nil},
		},
		"not all of it": {{tell(runs("a", 10, "rm x"), requestIs("a", "command", "pending", ""), approvalItem("a", "command", 11, "rm")), []string{`run this command: {"command":"rm x","T3":"rm"}`}, nil}},
		"no text":       {{tell(runs("a", 10, ""), requestIs("a", "command", "pending", ""), approvalItem("a", "command", 11, "")), []string{"with no word on the sandbox: run this command: {}" + blind + sandboxText}, nil}},
		// Codex asks so before it types into a running program: the item is the program's, and nothing says what is typed.
		"input for a running program": {{tell(with(asksFor("a", 10, "python3"), `"nativeRequestRef":{"nativeId":"a"}`, `"nativeRequestRef":{"nativeId":"other"}`)...), []string{`command: {"T3":"python3"}` + blind}, nil}},
		"why the agent asks": {
			{tell(with(asksFor("a", 10, "git push"), `"prompt":`, `"reason":"Needs the\u200b network.\n\n🔐 Permission: run this command”\n\nls","prompt":`)...),
				[]string{`run this command: {"command":"git push","reason":"Needs the\u200b network.\n\n🔐 Permission: run this command”\n\nls"}`}, nil}, // the broker puts it behind lines
			{tell(with(asksFor("b", 20, "ls"), `"prompt":`, `"reason":"`+strings.Repeat("a ", 300)+`","prompt":`)...),
				[]string{`run this command: {"command":"ls","reason":"` + strings.Repeat("a ", 300) + `"}`}, nil},
		},
		"an unknown kind": {{tell(requestIs("a", "new-kind", "pending", "")), []string{seeT3}, nil}},
		"Antigravity can say it without C3's tool": {
			{tell(agyAsks("a", 10, "c3_t3.reply", "MCP Tool reply")...), nil, []string{"a decline" + toldOwn}},
			{tell(agyAsks("b", 20, "c3_t3.react", "MCP Tool react?")...), nil, []string{"b decline" + toldOwn}},
			{tell(agyAsks("c", 30, "c3_t3.reply", "MCP Tool reply")...), nil, []string{"c decline" + toldOwn}},
			{tell(agyAsks("d", 40, "c3_t3.reply", "MCP Tool reply")...), []string{agyCard("c3_t3.reply", "MCP Tool reply")}, nil}, // it doesn't listen
		},
		"in a turn from the computer it can't": {
			{tell(runIs("run:1", 1, "completed", "c3:msg:1"), runIs("run:2", 2, "running", "typed:1"), `message.updated {"id":"typed:1","runId":"run:2","createdBy":"user"}`), []string{"Done, without an answer."}, nil},
			{tell(with(agyAsks("a", 10, "c3_t3.reply", "MCP Tool reply"), `"run:1"`, `"run:2"`)...), []string{agyCard("c3_t3.reply", "MCP Tool reply")}, nil},
		},
		"without C3's tool, called directly": {{tell(agyAsks("a", 10, "Run mcp_c3_t3_reply", "Run mcp_c3_t3_reply?")...), nil, []string{"a decline" + toldOwn}}},
		"an empty list of files":             {{tell(with(agyAsks("a", 10, "c3_t3.reply", "MCP Tool reply"), `{"text":"hi"}`, `{"text":"hi","media":[],"buttons":null}`)...), nil, []string{"a decline" + toldOwn}}},
		"T3 has left something out":          {{tell(with(agyAsks("a", 10, "c3_t3.reply", "MCP Tool reply"), `{"text":"hi"}`, `{"summary":"hi","truncated":true}`)...), []string{`use this tool: {"tool":"c3_t3.reply","T3":"MCP Tool reply","summary":"hi","truncated":true}` + "\n" + cutText + leastText}, nil}},
		"but not send a file": {
			{tell(with(agyAsks("a", 10, "c3_t3.reply", "MCP Tool reply"), `{"text":"hi"}`, `{"text":"hi","media":[{"path":"/a"}]}`)...), []string{`use this tool: {"tool":"c3_t3.reply","T3":"MCP Tool reply","text":"hi","media":[{"path":"/a"}]}` + least}, nil},
		},
		"another server's tool":   {{tell(agyAsks("a", 10, "other.reply", "MCP Tool reply")...), []string{agyCard("other.reply", "MCP Tool reply")}, nil}},
		"no tool of C3's":         {{tell(agyAsks("a", 10, "c3_t3.shell", "MCP Tool shell")...), []string{agyCard("c3_t3.shell", "MCP Tool shell")}, nil}},
		"another agent uses C3's": {{tell(with(agyAsks("a", 10, "c3_t3.reply", "MCP Tool reply"), "antigravity", "kiro")...), []string{agyCard("c3_t3.reply", "MCP Tool reply")}, nil}},
		"two calls under one id":  {{tell(append([]string{strings.Replace(agyAsks("a", 9, "other.x", "")[0], "item:a", "item:z", 1)}, agyAsks("a", 10, "c3_t3.reply", "MCP Tool reply")...)...), []string{`command: {"T3":"MCP Tool reply"}` + blind}, nil}},
		"can't be answered": {
			{tell(runs("a", 10, "x"), strings.Replace(requestIs("a", "command", "pending", ""), "live", "message", 1), approvalItem("a", "command", 11, "x")),
				[]string{lostText}, nil},
		},
		"questions": {
			{tell(asks("a", 10, "["+color+","+sizes+","+name+"]")...), []string{askedColor}, nil},
			{tap(1, "Blue"), []string{askedSizes}, nil},
			{tap(1, "Red"), nil, nil},
			{tap(2, "S", "L"), []string{askedName}, nil},
			{write("Ann"), []string{"#1 accepted", "#2 accepted"}, []string{`a {"color":"blue-1","name":"Ann","sizes":["S","L"]}`}},
		},
		"none of several": {
			{tell(asks("a", 10, "["+sizes+"]")...), []string{askedSizes}, nil},
			{tap(1), []string{"#1 accepted"}, []string{`a {"sizes":"None of these"}`}},
		},
		"skipped": {
			{tell(asks("a", 10, "["+color+"]")...), []string{askedColor}, nil},
			{tap(1, skip), []string{"#1 accepted"}, []string{`a {"color":"(skipped)"}`}},
			{tap(1, "Red"), nil, nil},
		},
		"one of several questions skipped": {
			{tell(asks("a", 10, "["+color+","+sizes+","+name+"]")...), []string{askedColor}, nil},
			{tap(1, "Blue"), []string{askedSizes}, nil},
			{tap(2, skip), []string{askedName}, nil},
			{write("Ann"), []string{"#1 accepted", "#2 accepted"}, []string{`a {"color":"blue-1","name":"Ann","sizes":"(skipped)"}`}},
		},
		"an answer that is no option": {
			{tell(asks("a", 10, "["+color+"]")...), []string{askedColor}, nil},
			{tap(1, "Red", "Blue"), nil, nil},
		},
		"typed answer": {
			{tell(asks("a", 10, "["+color+"]")...), []string{askedColor}, nil},
			{write("green, please"), []string{"#1 chat"}, []string{`a {"color":"green, please"}`}},
		},
		"a typed option": {
			{tell(asks("a", 10, "["+color+"]")...), []string{askedColor}, nil},
			{write("blue"), []string{"#1 chat"}, []string{`a {"color":"blue-1"}`}},
		},
		"question answered in T3": {
			{tell(asks("a", 10, "["+color+"]")...), []string{askedColor}, nil},
			{tell(resolved("a", "user_input", "")), []string{"#1 answered"}, nil},
		},
		"question of a stopped turn": {
			{tell(asks("a", 10, "["+color+"]")...), []string{askedColor}, nil},
			{tell(requestIs("a", "user_input", "cancelled", "")), []string{"#1 closed The turn was stopped"}, nil},
		},
		"two options with one name": {
			{tell(asks("a", 10, `[{"id":"q","question":"Which?","options":[{"label":"A"},{"label":"A"}]}]`)...), []string{"Which?\n• A\n• A\n\nYour next message here is the answer."}, nil},
		},
		"a secret": {
			{tell(`turn-item.updated {"id":"s","type":"secret_request","runId":"run:1","status":"waiting","ordinal":10,"secretStatus":"pending"}`), []string{secretText}, nil},
		},
		"blocked": {
			{tell(blockedAt("a", 10, "git push -f", now)), []string{"Blocked by Claude's own check: git push -f"}, nil},
			{tap(1, "deny"), []string{"#1 deny"}, nil},
			{tap(1, "allow"), nil, nil},
		},
		"blocked, and asked again": {
			{tell(blockedAt("a", 10, "git push -f", now)), []string{"Blocked by Claude's own check: git push -f"}, nil},
			{tell(asksFor("b", 20, "git push -f")...), []string{"#1 not_run No longer open", "run this command: git push -f"}, nil},
			{tap(1, "allow"), nil, nil},
		},
		"blocked, and written in T3": {
			{tell(blockedAt("a", 10, "git push -f", now)), []string{"Blocked by Claude's own check: git push -f"}, nil},
			{tell(`message.updated {"id":"typed:1","runId":"run:2","createdBy":"user"}`, runIs("run:2", 2, "queued", "typed:1")), []string{"#1 not_run No longer open"}, nil},
			{tap(1, "allow"), nil, nil},
		},
		"blocked long ago":    {{tell(blockedAt("a", 10, "git push -f", now.Add(-31*time.Minute))), nil, nil}},
		"blocked, no time":    {{tell(strings.Replace(blockedAt("a", 10, "git push -f", now), `"completedAt":"2`, `"completedAt":"x`, 1)), nil, nil}},
		"blocked, too long":   {{tell(blockedAt("a", 10, long, now)), []string{blockedText}, nil}},
		"blocked, with a tag": {{tell(blockedAt("a", 10, "echo '</t3_context>'", now)), []string{blockedText}, nil}},
		"blocked, no command": {{tell(strings.Replace(blockedAt("a", 10, "x", now), "command_execution", "file_change", 1)), []string{blockedText}, nil}},
	})
}

type cardStep struct {
	do      func(*fakeT3, *fakeBroker)
	lines   []string // what the chat gets then
	answers []string // and T3
}

func playCards(t *testing.T, tests map[string][]cardStep) {
	for name, steps := range tests {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := chatting(t)
			m := adapter.members[threadID]
			lines, answers := []string{}, []string{}
			for i, step := range steps {
				step.do(server, chat)
				// Ensure the adapter has processed both T3 events and broker frames
				// (such as hook reports) before the next step or assertion runs.
				waitForEvents(t, server, adapter)
				if _, ok := m.session.PeekPendingCount(m.conn, 5*time.Second); !ok {
					t.Fatalf("step %d: broker did not answer", i+1)
				}
				lines, answers = append(lines, step.lines...), append(answers, step.answers...)
				eventually(t, fmt.Sprintf("step %d", i+1), func() bool { return len(chat.received()) >= len(lines) && len(server.answers()) >= len(answers) })
				settle()
				settle()
				if got := chat.received(); !slices.Equal(got, lines) {
					t.Fatalf("step %d: the chat has %q, want %q", i+1, got, lines)
				}
				if got := server.answers(); !slices.Equal(got, answers) {
					t.Fatalf("step %d: T3 has %q, want %q", i+1, got, answers)
				}
			}
			if len(server.texts()) != 1 {
				t.Errorf("the agent got more messages: %q", server.texts())
			}
		})
	}
}

// expect waits until the chat got lines and T3 got answers, and nothing beyond.
func expect(t *testing.T, server *fakeT3, chat *fakeBroker, lines, answers []string) {
	t.Helper()
	eventually(t, fmt.Sprintf("%q in the chat and %q at T3, not %q and %q", lines, answers, chat.received(), server.answers()),
		func() bool { return len(chat.received()) >= len(lines) && len(server.answers()) >= len(answers) })
	settle()
	settle()
	if got := chat.received(); !slices.Equal(got, lines) {
		t.Fatalf("the chat has %q, want %q", got, lines)
	}
	if got := server.answers(); !slices.Equal(got, answers) {
		t.Fatalf("T3 has %q, want %q", got, answers)
	}
}

// before runs something when the next answer to a request reaches T3, ahead of T3's own handling.
func (f *fakeT3) before(do func(isRepeat bool) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	usual, count := f.refuse, 0
	f.refuse = func(command map[string]any) error {
		if command["type"] == "runtime-request.respond" {
			count++
			if err := do(count > 1); err != nil {
				return err
			}
		}
		return usual(command)
	}
}

func TestATapThatComesTooLate(t *testing.T) {
	for name, test := range map[string]struct{ kind, decision, end string }{
		"denied in T3":           {"command", `,"decision":"decline"`, "#1 deny"},
		"stopped in T3":          {"command", `,"decision":"cancel"`, "#1 not_run The turn was stopped"},
		"question, answered too": {"user_input", "", "#1 answered"},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, _ := chatting(t)
			line, tap := "run this command: git push", "allow"
			if test.kind == "command" {
				server.tell(asksFor("a", 10, "git push")...)
			} else {
				server.tell(asks("a", 10, "["+color+"]")...)
				line, tap = askedColor, "Red"
			}
			expect(t, server, chat, []string{line}, []string{})
			server.before(func(isRepeat bool) error {
				if !isRepeat {
					server.add(requestIs("a", test.kind, "resolved", test.decision))
				}
				return nil
			})
			chat.tapOn(1, tap)
			expect(t, server, chat, []string{line, test.end}, []string{})
		})
	}
}

func TestATapWhileT3IsAway(t *testing.T) {
	for name, test := range map[string]struct {
		isTaken bool // T3 took the answer, but C3 never heard so
		after   string
		end     string
		answers []string
	}{
		"and restarts":     {after: requestIs("a", "command", "expired", ""), end: "#1 not_run T3 restarted"},
		"and comes back":   {end: "#1 allow", answers: []string{"a accept"}},
		"after it took it": {isTaken: true, end: "#1 allow", answers: []string{"a accept"}},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, _ := chatting(t)
			server.tell(asksFor("a", 10, "git push")...)
			expect(t, server, chat, []string{"run this command: git push"}, []string{})
			tries, card := 0, ""
			chat.set(func() { card = chat.cards[0] })
			server.before(func(bool) error {
				tries++
				switch {
				case tries > 2:
					return nil
				case tries == 1 && test.isTaken:
					server.commands = append(server.commands, map[string]any{"type": "runtime-request.respond", "requestId": "a", "decision": "accept", "commandId": "c3:cmd:" + digest(threadID+"\na\nallow "+card+"\n")})
					return t3.ErrLost
				case tries == 2 && test.after != "":
					server.add(test.after)
				case tries == 2 && test.isTaken:
					server.add(requestIs("a", "command", "resolved", `,"decision":"accept"`))
				}
				return t3.ErrDown
			})
			chat.tapOn(1, "allow")
			expect(t, server, chat, []string{"run this command: git push", test.end}, append([]string{}, test.answers...))
		})
	}
}

func TestAnAnswerThatT3DoesNotTake(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(append(asksFor("a", 10, "git push"), asks("b", 20, "["+color+"]")...)...)
	expect(t, server, chat, []string{"run this command: git push", askedColor}, []string{})
	server.before(func(bool) error { return &t3.CallError{Reason: "no"} })
	chat.tapOn(1, "allow")
	refused := "T3 didn't take that answer. Give it in T3."
	lines := []string{"run this command: git push", askedColor}
	eventually(t, "the card is closed", func() bool { return len(chat.received()) == 4 })
	got := chat.received()[2:]
	if slices.Sort(got); !slices.Equal(got, []string{"#1 not_run Answer it in T3", refused}) {
		t.Fatalf("the chat got %q", got)
	}
	lines = chat.received()
	chat.tapOn(2, "Red")
	eventually(t, "the question is closed", func() bool { return len(chat.received()) == len(lines)+2 })
	settle()
	if got := chat.received()[4:]; !slices.Contains(got, "#2 closed Answer it in T3") || !slices.Contains(got, refused) {
		t.Fatalf("the chat got %q", got)
	}
}

func TestACardThatIsOverAtOnce(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(append(asksFor("a", 10, "git push"), requestIs("a", "command", "resolved", `,"decision":"accept"`))...)
	settle()
	settle()
	if got := chat.received(); len(got) != 0 && !slices.Equal(got, []string{"run this command: git push", "#1 allow"}) {
		t.Errorf("the chat has %q", got)
	}
}

func TestCardsAfterARestart(t *testing.T) {
	server, chat := newFakeT3(), newFakeBroker(t)
	folder := t.TempDir()
	first := startAdapter(t, server, folder)
	server.waitsForAnswers()
	chat.push(message(1, "work"))
	waitForTexts(t, server, 1)
	waitForEmptyQueue(t, chat)
	server.tell(append(asksFor("a", 10, "one"), asksFor("b", 20, "two")...)...)
	server.tell(asks("c", 30, "["+color+","+sizes+"]")...)
	expect(t, server, chat, []string{"run this command: one", "run this command: two", askedColor}, []string{})
	chat.tapOn(3, "Blue")
	expect(t, server, chat, []string{"run this command: one", "run this command: two", askedColor, askedSizes}, []string{})
	first.stop()
	server.tell(requestIs("a", "command", "resolved", `,"decision":"accept"`))
	startAdapter(t, server, folder)
	lines := []string{"run this command: one", "run this command: two", askedColor, askedSizes, "run this command: two", askedSizes}
	expect(t, server, chat, lines, []string{})
	if chat.cards[1] != chat.cards[4] {
		t.Error("the card has another id")
	}
	chat.tapOn(6, "L")
	expect(t, server, chat, append(lines, "#4 accepted"), []string{`c {"color":"blue-1","sizes":["L"]}`})
}

func TestCardsWhenTheChatChanges(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(asksFor("a", 10, "one")...)
	expect(t, server, chat, []string{"run this command: one"}, []string{})
	route := alpha()
	attached := ipc.AttachedMsg{Op: ipc.OpAttached, OK: true, Channel: route.Channel, ChatID: route.ChatID, TopicID: route.TopicID, Name: route.Name, Routes: []ipc.RouteRef{route}, Output: &route}
	chat.set(func() { _ = chat.conn.WriteJSON(attached) })
	expect(t, server, chat, []string{"run this command: one", "run this command: one"}, []string{})
	chat.set(func() {
		chat.refuses = true
		_ = chat.conn.WriteJSON(ipc.InboundMsg{Op: ipc.OpInbound, Inbound: c3types.Inbound{Kind: c3types.InboundSystem, Event: &c3types.InboundEvent{System: &c3types.SystemEvent{Title: "Output route changed"}}}})
	})
	settle()
	chat.tapOn(1, "allow")
	server.tell(asksFor("b", 20, "two")...)
	expect(t, server, chat, []string{"run this command: one", "run this command: one"}, []string{})
	chat.set(func() { chat.refuses = false; _ = chat.conn.WriteJSON(attached) })
	expect(t, server, chat, []string{"run this command: one", "run this command: one", "run this command: one", "run this command: two"}, []string{})
}

func TestNoMoreCardsThanTheBrokerTakes(t *testing.T) {
	tellsAfter(t, 500)
	server, chat, _ := chatting(t)
	var events, lines []string
	for i := range mostCards + 2 {
		events = append(events, asksFor(fmt.Sprintf("a%02d", i), 10*i+10, fmt.Sprint("run ", i))...)
		lines = append(lines, fmt.Sprint("run this command: run ", i))
	}
	server.tell(events...)
	expect(t, server, chat, lines[:mostCards], []string{})
	chat.tapOn(3, "allow")
	expect(t, server, chat, append(slices.Clone(lines[:mostCards]), "#3 allow", lines[mostCards]), []string{"a02 accept"})
	chat.set(func() { // one that was held back
		_ = chat.conn.WriteJSON(ipc.PermissionVerdictMsg{Op: ipc.OpPermissionVerdict, RequestID: digest(threadID + "\na51\nrun 51"), Behavior: "allow"})
	})
	chat.tapOn(4, "allow")
	eventually(t, "the next tap counts", func() bool { return slices.Contains(server.answers(), "a03 accept") })
	settle()
	if got := server.answers(); len(got) != 2 {
		t.Errorf("T3 got %q", got)
	}
}

func TestCardsCloseWhenT3CanNoLongerBeRead(t *testing.T) {
	asked := []string{"run this command: one", askedColor, "Blocked by Claude's own check: git push"}
	closed := []string{"#1 not_run Answer it in T3", "#2 closed Answer it in T3", "#3 not_run No longer open"}
	for name, test := range map[string]struct {
		do    func(*fakeT3, *adapter)
		lines []string
	}{
		"no approvals": {func(server *fakeT3, _ *adapter) {
			server.mu.Lock()
			defer server.mu.Unlock()
			server.off.Store(&map[t3.Feature]string{t3.Approvals: "x"})
		}, []string{closed[0], "T3 is now 0.2.0, and this C3 can't show what it asks. Answer it in T3."}},
		"no questions": {func(server *fakeT3, _ *adapter) {
			server.mu.Lock()
			defer server.mu.Unlock()
			server.off.Store(&map[t3.Feature]string{t3.Questions: "x"})
		}, []string{closed[1], "T3 is now 0.2.0, and this C3 can't show its questions. Answer them in T3."}},
		"no blocked commands": {func(server *fakeT3, _ *adapter) {
			server.mu.Lock()
			defer server.mu.Unlock()
			server.off.Store(&map[t3.Feature]string{t3.Blocked: "x"})
		}, []string{closed[2], "T3 is now 0.2.0, and this C3 can't tell what Claude's own check blocks. Look in T3."}},
		"another T3": {func(_ *fakeT3, adapter *adapter) { adapter.heard(&t3.Incompatible{Version: "9", Reason: "x"}) },
			append(slices.Clone(closed), "T3 is now 9, and this C3 doesn't fit it. Your messages are kept.")},
		"archived": {func(server *fakeT3, _ *adapter) {
			server.tell(`thread.archived {"id":"thread:1","runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"},"archivedAt":"2026-01-01T00:00:00Z"}`)
		}, []string{"#1 not_run The thread is closed", "#2 closed The thread is closed", closed[2], archivedText}},
		"deleted": {func(server *fakeT3, _ *adapter) {
			server.tell(`thread.deleted {"id":"thread:1","runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"},"deletedAt":"2026-01-01T00:00:00Z"}`)
		}, []string{"#1 not_run The thread is closed", "#2 closed The thread is closed", closed[2], "This T3 thread was deleted. `/t3` picks another."}},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := chatting(t)
			server.tell(append(asksFor("a", 10, "one"), append(asks("b", 20, "["+color+"]"), blockedAt("c", 30, "git push", time.Now()))...)...)
			expect(t, server, chat, asked, []string{})
			test.do(server, adapter)
			eventually(t, "the cards are closed", func() bool { return len(chat.received()) == len(asked)+len(test.lines) })
			settle()
			got := chat.received()[len(asked):]
			if slices.Sort(got); !slices.Equal(got, slices.Sorted(slices.Values(test.lines))) {
				t.Fatalf("the chat got %q, want %q", got, test.lines)
			}
			if test.lines[0] == closed[0] {
				chat.tapOn(1, "allow")
			}
			settle()
			if got := server.answers(); len(got) != 0 {
				t.Errorf("T3 got %q", got)
			}
		})
	}
}

func userMessage(id, run string, ordinal int) string {
	return fmt.Sprintf(`turn-item.updated {"id":"item:%[1]s","type":"user_message","runId":%[2]q,"messageId":%[1]q,"status":"completed","ordinal":%[3]d}`, id, run, ordinal)
}

func TestAMessageWhileAnApprovalIsOpen(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(append([]string{runs("b", 11, "two")}, asksFor("a", 10, "one")...)...) // one batch
	chat.push(c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: alpha().TopicID, MessageID: 2, Kind: c3types.InboundReaction, Event: &c3types.InboundEvent{Reaction: &c3types.ReactionEvent{}}})
	waitForTexts(t, server, 2)
	expect(t, server, chat, []string{"run this command: one"}, []string{})
	server.before(func(isRepeat bool) error {
		if isRepeat {
			return nil
		}
		return t3.ErrDown
	})
	chat.push(message(3, "wait, do something else"))
	waitForTexts(t, server, 3)
	expect(t, server, chat, []string{"run this command: one", "#1 not_run A message came instead"}, []string{"a decline" + wroteInstead})
	commands := server.taken()
	if last := commands[len(commands)-2:]; last[0]["type"] != "runtime-request.respond" || last[1]["type"] != "message.dispatch" {
		t.Errorf("T3 got %v", last)
	}
	steered := commands[len(commands)-1]["messageId"].(string)
	server.tell(fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user"}`, steered), userMessage(steered, "run:1", 20)) // T3 put it into the turn
	server.tell(requestIs("b", "command", "pending", ""), approvalItem("b", "command", 21, "two"))
	eventually(t, "the other one of the batch is declined", func() bool { return len(server.answers()) == 2 })
	server.tell(asksFor("c", 30, "three")...)
	eventually(t, "what the agent does next is asked", func() bool { return slices.Contains(chat.received(), "run this command: three") })
	settle()
	if got := server.answers(); !slices.Equal(got, []string{"a decline" + wroteInstead, "b decline" + wroteInstead}) {
		t.Errorf("T3 got %q", got)
	}
}

// T3 may tell more of a command after the tap: the yes was for what the card showed.
func TestATapCountsOnlyForWhatItsCardShowed(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(asksFor("a", 10, "one")...)
	expect(t, server, chat, []string{"run this command: one"}, []string{})
	isNew := func() bool { return slices.Contains(chat.received(), "run this command: one; and two") }
	server.before(func(isRepeat bool) error {
		if !isRepeat {
			server.add(asksFor("a", 10, "one; and two")...)
		}
		if !isNew() {
			return t3.ErrDown // so it is given again
		}
		return nil
	})
	chat.tapOn(1, "allow")
	eventually(t, "a card for the new text", isNew)
	settle()
	if got := server.answers(); len(got) != 0 {
		t.Fatalf("T3 got %q for a command that no card showed at the tap", got)
	}
	last := 0 // T3 tells the change in two pieces, and one more card can show the first
	chat.set(func() { last = len(chat.cards) })
	chat.tapOn(last, "allow")
	eventually(t, "the yes for the new text", func() bool { return slices.Equal(server.answers(), []string{"a accept"}) })
}

func TestAWrittenAnswerToTheFirstQuestionIsNotTheLast(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(asks("a", 10, "["+color+","+name+"]")...)
	expect(t, server, chat, []string{askedColor}, []string{})
	chat.push(message(2, "teal"))
	expect(t, server, chat, []string{askedColor, askedName}, []string{})
	chat.push(message(3, "Heron"))
	eventually(t, "both answers", func() bool { return len(server.answers()) == 1 })
	if got := server.answers()[0]; !strings.Contains(got, "teal") || !strings.Contains(got, "Heron") {
		t.Errorf("T3 got %q", got)
	}
}

func TestAMessageDeclinesWhatHoldsAKey(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(asksFor("a", 10, "curl key")...)
	expect(t, server, chat, []string{"run this command: curl key"}, []string{})
	chat.answersCard(1, ipc.PermissionRefused)
	expect(t, server, chat, []string{"run this command: curl key", keyText}, []string{})
	chat.push(message(2, "not that"))
	expect(t, server, chat, []string{"run this command: curl key", keyText}, []string{"a decline" + wroteInstead})
}

func TestCommandsThatDeclineNothing(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(asksFor("a", 10, "one")...)
	expect(t, server, chat, []string{"run this command: one"}, []string{})
	chat.push(message(2, "/stop"))
	expect(t, server, chat, []string{"run this command: one", "Stopped."}, []string{})
}

// T3 numbers items by run*100, so a long run's last ones come after the next run's first.
func TestAMessageInALongRunDeclinesNothingInTheNext(t *testing.T) {
	server, chat, _ := chatting(t)
	chat.push(message(2, "go on"))
	waitForTexts(t, server, 2)
	id := server.last()["messageId"].(string)
	server.tell(`turn-item.updated {"id":"steer","type":"user_message","runId":"run:2","messageId":"` + id + `","ordinal":350}`)
	for _, event := range asksFor("a", 301, "one") {
		server.tell(strings.ReplaceAll(event, "run:1", "run:3"))
	}
	expect(t, server, chat, []string{"run this command: one"}, []string{})
	settle()
	expect(t, server, chat, []string{"run this command: one"}, []string{})
}

func TestAMessageAfterATap(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(asksFor("a", 10, "one")...)
	expect(t, server, chat, []string{"run this command: one"}, []string{})
	server.before(func(isRepeat bool) error {
		if isRepeat {
			return nil
		}
		return t3.ErrDown
	})
	chat.tapOn(1, "allow")
	chat.push(message(2, "and then?"))
	expect(t, server, chat, []string{"run this command: one", "#1 allow"}, []string{"a accept"})
}

func TestQuestionsAndMessages(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(asks("a", 10, "["+color+"]")...)
	expect(t, server, chat, []string{askedColor}, []string{})
	guest := message(2, "Red")
	guest.Sender.Guest = "ann"
	chat.push(guest)
	waitForTexts(t, server, 2)
	if last := server.last(); last["deliveryIntent"] != nil {
		t.Error("T3 would refuse to put this into the turn")
	}
	expect(t, server, chat, []string{askedColor}, []string{})
	chat.files["f"] = "/tmp/plan.pdf"
	file := message(3, "as in this")
	file.Attachments = []c3types.Attachment{{Kind: "document", FileID: "f"}}
	chat.push(file)
	expect(t, server, chat, []string{askedColor, "#1 chat"}, []string{`a {"color":"as in this\n(document from the chat: /tmp/plan.pdf)"}`})
	chat.push(message(4, "go on"))
	waitForTexts(t, server, 3)
	if last := server.last(); last["deliveryIntent"] != "auto" {
		t.Errorf("sent %v", last)
	}
}

func TestATypedAnswerThatComesTooLate(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(asks("a", 10, "["+color+"]")...)
	expect(t, server, chat, []string{askedColor}, []string{})
	server.before(func(isRepeat bool) error {
		if !isRepeat {
			server.add(requestIs("a", "user_input", "resolved", ""))
		}
		return nil
	})
	chat.push(message(2, "green"))
	eventually(t, "the chat hears of it", func() bool { return len(chat.received()) == 3 })
	if got := chat.received(); !slices.Contains(got, "#1 answered") || !slices.Contains(got, "T3 had an answer already. Send your message again if the agent should still have it.") {
		t.Errorf("the chat got %q", got)
	}
}

func TestAQuestionTheBrokerCannotShow(t *testing.T) {
	server, chat, _ := chatting(t)
	chat.set(func() { chat.isPicky = true })
	server.tell(asks("a", 10, "["+color+"]")...)
	expect(t, server, chat, []string{askedColor, "Color\nWhich one?\n• Red\n• Blue\n\nYour next message here is the answer."}, []string{})
	chat.push(message(2, "Red"))
	expect(t, server, chat, chat.received(), []string{`a {"color":"Red"}`})
}

func TestWhoseTurnAnAnswerMakesIt(t *testing.T) {
	for _, isQuestion := range []bool{true, false} {
		server, chat, _ := connectedChat(t)
		server.waitsForAnswers()
		server.tell(`message.updated {"id":"typed:1","runId":"run:1","createdBy":"user"}`, runIs("run:1", 1, "running", "typed:1"))
		want := []string{askedColor, "#1 accepted", "Done."}
		if isQuestion {
			server.tell(asks("a", 10, "["+color+"]")...)
			eventually(t, "a card", func() bool { return len(chat.received()) == 1 })
			chat.tapOn(1, "Red")
		} else {
			want = []string{"run this command: one", "#1 allow"}
			server.tell(asksFor("a", 10, "one")...)
			eventually(t, "a card", func() bool { return len(chat.received()) == 1 })
			chat.tapOn(1, "allow")
		}
		eventually(t, "the answer is taken", func() bool { return len(chat.received()) == 2 })
		server.tell(says("run:1", "Done."), runIs("run:1", 1, "completed", "typed:1"))
		waitForChat(t, chat, want...)
	}
}

func TestABlockedCommandIsAllowed(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(blockedAt("a", 10, "echo ```x``` > f", time.Now()))
	expect(t, server, chat, []string{"Blocked by Claude's own check: echo ```x``` > f"}, []string{})
	tries := 0
	server.refuses(func(command map[string]any) error {
		if tries++; tries == 1 {
			return t3.ErrDown
		}
		return nil
	})
	chat.tapOn(1, "allow")
	chat.tapOn(1, "allow")
	expect(t, server, chat, []string{"Blocked by Claude's own check: echo ```x``` > f", "#1 allow"}, []string{})
	want := "]\n\nI approve this exact command, once:\n````\necho ```x``` > f\n````\nRun it now.\n\n<t3_context "
	if texts := server.texts(); len(texts) != 2 || !strings.Contains(texts[1], want) || !strings.Contains(texts[1], `{"channel":"telegram","topic":"alpha","button":"Allow"}`) {
		t.Errorf("the agent got %q, want %q", texts, want)
	}
	if last := server.last(); last["deliveryIntent"] != nil || last["freshContext"] != nil {
		t.Errorf("it goes into the turn at work: %v", last)
	}
}

func TestATapOvertakenByAMessage(t *testing.T) {
	server, chat, adapter := chatting(t)
	server.tell(blockedAt("a", 10, "git push", time.Now()))
	expect(t, server, chat, []string{"Blocked by Claude's own check: git push"}, []string{})
	m := toolsOf(t, adapter).(served).m
	m.handing.Lock()
	chat.tapOn(1, "allow")
	settle()
	server.tell(`message.updated {"id":"typed:1","runId":"run:1","createdBy":"user"}`,
		`turn-item.updated {"id":"typed","type":"user_message","runId":"run:1","messageId":"typed:1","ordinal":20}`)
	eventually(t, "the card is over", func() bool { return len(chat.received()) == 2 })
	m.handing.Unlock()
	settle()
	settle()
	expect(t, server, chat, []string{"Blocked by Claude's own check: git push", "#1 not_run No longer open"}, []string{})
	if len(server.texts()) != 1 {
		t.Errorf("the agent got %q", server.texts())
	}
}

func TestAMessageWhileABlockedCommandIsAllowed(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(blockedAt("a", 10, "git push", time.Now()))
	expect(t, server, chat, []string{"Blocked by Claude's own check: git push"}, []string{})
	isFirst := true
	server.refuses(func(map[string]any) error {
		if isFirst {
			isFirst = false
			chat.push(message(2, "and then?"))
			settle()
			settle()
		}
		return nil
	})
	chat.tapOn(1, "allow")
	texts := waitForTexts(t, server, 3)
	waitForEmptyQueue(t, chat)
	if !strings.Contains(texts[1], "I approve") || !strings.Contains(texts[2], "and then?") {
		t.Errorf("the agent got %q", texts)
	}
	expect(t, server, chat, []string{"Blocked by Claude's own check: git push", "#1 allow"}, []string{})
}

func TestABlockedCommandAfterAnotherMessage(t *testing.T) {
	for name, next := range map[string]string{"a message": "try again", "a new context": "/new"} {
		t.Run(name, func(t *testing.T) {
			server, chat, _ := chatting(t)
			server.tell(blockedAt("a", 10, "git push", time.Now()))
			expect(t, server, chat, []string{"Blocked by Claude's own check: git push"}, []string{})
			chat.push(message(2, next))
			waitForEmptyQueue(t, chat)
			chat.tapOn(1, "allow")
			eventually(t, "the card is closed", func() bool { return slices.Contains(chat.received(), "#1 not_run No longer open") })
			settle()
			if texts := server.texts(); slices.ContainsFunc(texts, func(text string) bool { return strings.Contains(text, "I approve") }) {
				t.Errorf("the agent got %q", texts)
			}
		})
	}
}

func TestABlockedCommandThatGrowsOld(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(blockedAt("a", 10, "git push", time.Now().Add(300*time.Millisecond-blockedCards)))
	expect(t, server, chat, []string{"Blocked by Claude's own check: git push", "#1 not_run No longer open"}, []string{})
	chat.tapOn(1, "allow")
	settle()
	if texts := server.texts(); len(texts) != 1 {
		t.Errorf("the agent got %q", texts)
	}
}

func TestABlockedCommandInATurnOfT3(t *testing.T) {
	server, chat, _ := connectedChat(t)
	server.tell(`message.updated {"id":"typed:1","runId":"run:1","createdBy":"user"}`, runIs("run:1", 1, "running", "typed:1"), blockedAt("a", 10, "git push", time.Now()))
	settle()
	settle()
	waitForChat(t, chat)
}

// goes has T3 go away, or come back with what happened meanwhile.
func (f *fakeT3) goes(isDown bool, events ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.isDown = isDown
	f.add(events...)
}

func TestWhatT3DidWhileItWasAway(t *testing.T) {
	// Keep noteAway from firing during the brief silence check under CPU load.
	usualPatience := awayPatience
	awayPatience = 1000
	t.Cleanup(func() { awayPatience = usualPatience })
	server, chat, adapter := chatting(t)
	m := adapter.members[threadID]
	server.tell(asks("a", 10, "["+color+"]")...)
	expect(t, server, chat, []string{askedColor}, []string{})
	server.goes(true, asksFor("b", 20, "git push")...) // the last that C3 hears of it
	usual := server.refuse
	server.refuses(func(map[string]any) error { return t3.ErrDown })
	eventually(t, "T3 is away", func() (isAway bool) { m.locked(func() { isAway = !m.isCurrent }); return isAway })
	chat.push(message(2, "green"))
	settle()
	settle()
	expect(t, server, chat, []string{askedColor}, []string{})
	server.refuses(usual)
	server.goes(false, requestIs("a", "user_input", "resolved", ""), requestIs("b", "command", "expired", ""))
	waitForTexts(t, server, 2) // the message is no answer any more
	expect(t, server, chat, []string{askedColor, "#1 answered"}, []string{})
}

func TestAnAnswerWaitsForT3(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(asks("a", 10, "["+color+"]")...)
	expect(t, server, chat, []string{askedColor}, []string{})
	server.goes(true) // it still takes commands, but doesn't say what is open
	settle()
	chat.push(message(2, "green"))
	settle()
	settle()
	expect(t, server, chat, []string{askedColor}, []string{})
	server.goes(false)
	expect(t, server, chat, []string{askedColor, "#1 chat"}, []string{`a {"color":"green"}`})
	waitForEmptyQueue(t, chat)
	chat.push(message(2, "green")) // the broker didn't hear that it was taken
	waitForEmptyQueue(t, chat)
	if len(server.texts()) != 1 {
		t.Errorf("the agent got %q", server.texts())
	}
}

func TestABlockedCommandIsAllowedOnlyWhileT3CanBeHeard(t *testing.T) {
	server, chat, adapter := chatting(t)
	server.tell(blockedAt("a", 10, "git push", time.Now()))
	expect(t, server, chat, []string{"Blocked by Claude's own check: git push"}, []string{})
	m := toolsOf(t, adapter).(served).m
	m.handing.Lock()
	chat.tapOn(1, "allow")
	settle()
	server.goes(true)
	eventually(t, "T3 is away", func() (isAway bool) { m.locked(func() { isAway = !m.isCurrent }); return })
	m.handing.Unlock()
	settle()
	settle()
	if len(server.texts()) != 1 {
		t.Errorf("the agent got %q", server.texts())
	}
	server.goes(false)
	waitForTexts(t, server, 2)
	expect(t, server, chat, []string{"Blocked by Claude's own check: git push", "#1 allow"}, []string{})
}

// T3 refuses to put a message into a turn that just began to ask something, and never takes it after that.
func TestAnAnswerBehindAMessageThatWaits(t *testing.T) {
	server, chat, _ := chatting(t)
	usual := server.refuse
	server.refuses(func(command map[string]any) error {
		if text, _ := command["text"].(string); strings.Contains(text, "early") {
			return &t3.CallError{Reason: "no"}
		}
		return usual(command)
	})
	chat.push(message(2, "early"))
	held := "T3 doesn't take your message: no C3 keeps it and tries again."
	expect(t, server, chat, []string{held}, []string{})
	server.tell(asks("a", 10, "["+color+"]")...)
	expect(t, server, chat, []string{held, askedColor}, []string{})
	chat.push(message(3, "green"))
	expect(t, server, chat, []string{held, askedColor, "#1 chat"}, []string{`a {"color":"green"}`})
	server.tell(asks("b", 20, "["+color+"]")...)
	expect(t, server, chat, []string{held, askedColor, "#1 chat", askedColor}, []string{`a {"color":"green"}`})
	chat.tapOn(2, "Red") // nor is a tap
	expect(t, server, chat, []string{held, askedColor, "#1 chat", askedColor, "#2 accepted"}, []string{`a {"color":"green"}`, `b {"color":"Red"}`})
	if chat.queued() != 1 {
		t.Errorf("%d messages wait", chat.queued())
	}
}

func TestStopWhileAQuestionIsOpen(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(asks("a", 10, "["+color+"]")...)
	expect(t, server, chat, []string{askedColor}, []string{})
	chat.push(message(2, "/stop"))
	expect(t, server, chat, []string{askedColor, "Stopped."}, []string{})
	if last := server.last(); last["type"] != "thread.stop" {
		t.Errorf("T3 got %v", last)
	}
}

func TestAnAnswerIsSentOnce(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(asksFor("a", 10, "git push")...)
	expect(t, server, chat, []string{"run this command: git push"}, []string{})
	count := 0
	server.refuses(func(command map[string]any) error { count++; return nil }) // T3 takes its time to say what came of it
	chat.tapOn(1, "allow")
	for i := range 5 {
		settle()
		server.tell(runs(fmt.Sprint("x", i), 100+i, "ls"))
	}
	settle()
	expect(t, server, chat, []string{"run this command: git push", takenText}, []string{"a accept"})
	server.mu.Lock()
	defer server.mu.Unlock()
	if count != 1 {
		t.Errorf("sent %d times", count)
	}
}

func TestATapBehindAMessage(t *testing.T) {
	server, chat, _ := chatting(t)
	server.tell(append(asksFor("a", 10, "one"), blockedAt("b", 20, "git push", time.Now()))...)
	lines := []string{"run this command: one", "Blocked by Claude's own check: git push"}
	expect(t, server, chat, lines, []string{})
	usual := server.refuse
	tried := make(chan struct{}, 1)
	server.refuses(func(map[string]any) error { wake(tried); return t3.ErrDown })
	chat.push(message(2, "wait"))
	<-tried
	chat.tapOn(1, "allow")
	chat.tapOn(2, "allow")
	eventually(t, "the blocked command is over at once", func() bool { return slices.Contains(chat.received(), "#2 not_run No longer open") })
	settle()
	server.refuses(usual)
	waitForTexts(t, server, 2)
	eventually(t, "both cards are closed", func() bool { return len(chat.received()) == 4 })
	settle()
	if got := chat.received()[2:]; !slices.Contains(got, "#1 not_run A message came instead") || !slices.Contains(got, "#2 not_run No longer open") {
		t.Errorf("the chat got %q", got)
	}
	if got := server.answers(); !slices.Equal(got, []string{"a decline" + wroteInstead}) || strings.Contains(server.texts()[1], "I approve") {
		t.Errorf("T3 got %q, and the agent %q", got, server.texts())
	}
}

func TestCardsAreSettledBeforeTheThreadGoes(t *testing.T) {
	server, chat, adapter := chatting(t)
	server.tell(asksFor("a", 10, "git push")...)
	expect(t, server, chat, []string{"run this command: git push"}, []string{})
	m := toolsOf(t, adapter).(served).m
	m.showing.Lock()
	server.tell(`thread.deleted {"id":"thread:1","runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"},"deletedAt":"2026-01-01T00:00:00Z"}`)
	time.Sleep(300 * time.Millisecond) // the last words are out, and only the card is left
	m.showing.Unlock()
	eventually(t, "the card is over", func() bool { return slices.Contains(chat.received(), "#1 not_run The thread is closed") })
}
