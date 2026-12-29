package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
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
		if frame.MessageDeclines {
			frame.Tool = "unexpectedly claims message declines: " + frame.Tool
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
		if tap := strings.Join(taps, ""); tap == "allow" || tap == "allow_session" || tap == "deny" {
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
	toldOwn      = ": " + whyOwn
	wroteInstead = ": The user wrote a message in the chat instead of approving this"
	least        = "\n" + leastText
	blind        = "\n⚠️ " + leastText
	seeT3        = "The agent waits for an answer that can't be given here. Give it in T3, or send /now to decline it."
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
			{tell(resolved("a", "command", "acceptForSession")), []string{"#1 allow_session"}, nil},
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
		"Antigravity without feedback": {
			{tell(with(agyAsks("a", 10, "c3_t3.reply", "MCP Tool reply"), `"supportsFeedback":true`, `"supportsFeedback":false`)...), nil, []string{"a decline"}},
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
	chat.push(message(3, "/now wait, do something else"))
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
	chat.push(message(2, "/now not that"))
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
	if last := server.last(); last["deliveryIntent"] != nil {
		t.Errorf("sent %v", last)
	}
	chat.push(message(5, "/now hurry"))
	waitForTexts(t, server, 4)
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
	chat.push(message(2, "/now wait"))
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

const toldOwnFile = ": " + whyOwnFile

func chattingIn(t *testing.T, folder string) (*fakeT3, *fakeBroker, *adapter) {
	t.Helper()
	server, chat := newFakeT3(), newFakeBroker(t)
	server.folder = folder
	adapter := startAdapter(t, server, t.TempDir())
	server.waitsForAnswers()
	chat.push(message(1, "work"))
	waitForTexts(t, server, 1)
	return server, chat, adapter
}

// agyAsksInput mirrors T3 0.1.17's ACP/Antigravity approval event, where supportsFeedback is false.
func agyAsksInput(id string, ordinal int, driver, tool, prompt string, input any) []string {
	raw, _ := json.Marshal(input)
	return []string{
		fmt.Sprintf(`turn-item.updated {"id":"item:%[1]s","type":"dynamic_tool","runId":"run:1","status":"running","ordinal":%[2]d,"toolName":%[3]q,"input":%s,"nativeItemRef":{"nativeId":%[1]q,"driver":%[5]q}}`, id, ordinal, tool, raw, driver),
		strings.Replace(requestIs(id, "command", "pending", ""), `"supportsFeedback":true`, `"supportsFeedback":false`, 1),
		strings.Replace(approvalItem(id, "command", ordinal+1, prompt), "codex", driver, 1),
	}
}

func withFeedback(events []string) []string {
	return with(events, `"supportsFeedback":false`, `"supportsFeedback":true`)
}

func TestAntigravityOwnFiles(t *testing.T) {
	root := t.TempDir()
	folder := filepath.Join(root, "proj")
	sibling := filepath.Join(root, "proj-other")
	sub := filepath.Join(folder, "sub")
	for _, dir := range []string{folder, sibling, sub} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	writeFile := func(path string) string {
		t.Helper()
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	report := writeFile(filepath.Join(folder, "report.pdf"))
	nested := writeFile(filepath.Join(sub, "notes.txt"))
	outside := writeFile(filepath.Join(sibling, "secret.pdf"))
	var tenFiles []map[string]any
	for i := range 10 {
		p := writeFile(filepath.Join(folder, fmt.Sprintf("f%d.txt", i)))
		tenFiles = append(tenFiles, map[string]any{"kind": "file", "path": p})
	}
	elevenFiles := append(slices.Clone(tenFiles), map[string]any{"kind": "file", "path": report})

	escapeLink := filepath.Join(folder, "escape.pdf")
	insideLink := filepath.Join(folder, "alias.pdf")
	dotdotDir := filepath.Join(folder, "deep")
	if err := os.MkdirAll(dotdotDir, 0o700); err != nil {
		t.Fatal(err)
	}
	dotdotLink := filepath.Join(dotdotDir, "link")
	hasSymlinks := os.Symlink(outside, escapeLink) == nil &&
		os.Symlink(report, insideLink) == nil &&
		os.Symlink(sub, dotdotLink) == nil

	badCutFile := filepath.Join(folder, "a](b.pdf")
	badSpaceParenFile := filepath.Join(folder, "a) (b.pdf")
	if runtime.GOOS != "windows" {
		writeFile(badCutFile)
		writeFile(badSpaceParenFile)
	}
	// Create a symlink-traversal path where EvalSymlinks resolves inside folder
	// (dotdotLink -> sub, then ../report.pdf -> folder/report.pdf) while
	// filepath.Clean drops link/.. lexically to folder/deep/report.pdf (different/nonexistent).
	trickyDotDot := dotdotLink + string(filepath.Separator) + ".." + string(filepath.Separator) + "report.pdf"

	cases := map[string]struct {
		driver, tool     string
		input            any
		setup            func(t *testing.T, server *fakeT3, chat *fakeBroker, adapter *adapter)
		needSymlink      bool
		supportsFeedback bool
		wantDecline      bool
	}{
		"kind file (supportsFeedback false)": {
			driver: "antigravity", tool: "c3_t3.reply",
			input:       map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report}}},
			wantDecline: true,
		},
		"kind file (supportsFeedback true)": {
			driver: "antigravity", tool: "c3_t3.reply",
			input:            map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report}}},
			supportsFeedback: true,
			wantDecline:      true,
		},
		"kind document": {
			driver: "antigravity", tool: "c3_t3.reply",
			input:       map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "document", "path": report}}},
			wantDecline: true,
		},
		"kind empty": {
			driver: "antigravity", tool: "c3_t3.reply",
			input:       map[string]any{"text": "hi", "media": []any{map[string]any{"path": report}}},
			wantDecline: true,
		},
		"direct tool name with question mark": {
			driver: "antigravity", tool: "Run mcp_c3_t3_reply?",
			input:       map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": nested}}},
			wantDecline: true,
		},
		"caption and empty optional fields": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{
				"text": "hi",
				"media": []any{
					map[string]any{"kind": "file", "path": report, "caption": "Q3 report", "url": "", "spoiler": false},
					map[string]any{"kind": "document", "path": nested, "caption": "Notes"},
				},
			},
			wantDecline: true,
		},
		"explicit telegram channel": {
			driver: "antigravity", tool: "c3_t3.reply",
			input:       map[string]any{"text": "hi", "channel": "telegram", "media": []any{map[string]any{"kind": "file", "path": report}}},
			wantDecline: true,
		},
		"exact 10 files cap": {
			driver: "antigravity", tool: "c3_t3.reply",
			input:       map[string]any{"text": "hi", "media": tenFiles},
			wantDecline: true,
		},
		"symlink pointing inside folder": {
			driver: "antigravity", tool: "c3_t3.reply",
			input:       map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": insideLink}}},
			needSymlink: true,
			wantDecline: true,
		},
		"file outside folder": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": outside}}},
		},
		"mixed inside and outside files": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{
				map[string]any{"kind": "file", "path": report},
				map[string]any{"kind": "file", "path": outside},
			}},
		},
		"symlink pointing outside folder": {
			driver: "antigravity", tool: "c3_t3.reply",
			input:       map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": escapeLink}}},
			needSymlink: true,
		},
		"symlink dotdot clean mismatch": {
			driver: "antigravity", tool: "c3_t3.reply",
			input:       map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": trickyDotDot}}},
			needSymlink: true,
		},
		"directory inside folder": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": sub}}},
		},
		"nonexistent path inside folder": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": filepath.Join(folder, "missing.pdf")}}},
		},
		"relative path": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": "report.pdf"}}},
		},
		"empty path": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": ""}}},
		},
		"url only": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "url": "https://example.com/a.pdf"}}},
		},
		"url alongside valid path": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report, "url": "https://example.com/a.pdf"}}},
		},
		"file_id present": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report, "file_id": "abc"}}},
		},
		"spoiler true": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report, "spoiler": true}}},
		},
		"reply_to set on media reply": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "reply_to": 42, "media": []any{map[string]any{"kind": "file", "path": report}}},
		},
		"kind voice": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "voice", "path": report}}},
		},
		"kind audio": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "audio", "path": report}}},
		},
		"kind video": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "video", "path": report}}},
		},
		"kind animation": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "animation", "path": report}}},
		},
		"kind sticker": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "sticker", "path": report}}},
		},
		"kind photo": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "photo", "path": report}}},
		},
		"kind image": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "image", "path": report}}},
		},
		"more than 10 files": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": elevenFiles},
		},
		"buttons present": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{
				"text":    "hi",
				"media":   []any{map[string]any{"kind": "file", "path": report}},
				"buttons": [][]any{{map[string]any{"text": "OK", "data": "ok"}}},
			},
		},
		"truncated input": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{
				"text":      "hi",
				"media":     []any{map[string]any{"kind": "file", "path": report}},
				"truncated": true,
			},
		},
		"shortened T3 summary input": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{
				"summary":   `{"text":"hi","media":[{"kind":"file","path":"..."}]}`,
				"truncated": true,
			},
		},
		"path with newline": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report + "\n"}}},
		},
		"path with carriage return": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report + "\r"}}},
		},
		"path with markdown link separator": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": badCutFile}}},
		},
		"path with paren space paren": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": badSpaceParenFile}}},
		},
		"non-reply tool with media": {
			driver: "antigravity", tool: "c3_t3.ask",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report}}},
		},
		"claude driver": {
			driver: "claudeAgent", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report}}},
		},
		"codex driver": {
			driver: "codex", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report}}},
		},
		"empty project folder": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report}}},
			setup: func(_ *testing.T, _ *fakeT3, _ *fakeBroker, adapter *adapter) {
				m := adapter.members[threadID]
				m.locked(func() { m.Folder = "" })
			},
		},
		"stale WorktreePath mismatch": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report}}},
			setup: func(_ *testing.T, _ *fakeT3, _ *fakeBroker, adapter *adapter) {
				m := adapter.members[threadID]
				m.locked(func() { m.view.thread.WorktreePath = sibling })
			},
		},
		"folder holds C3 state": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report}}},
			setup: func(t *testing.T, _ *fakeT3, _ *fakeBroker, _ *adapter) {
				t.Setenv("XDG_STATE_HOME", filepath.Join(folder, "state"))
			},
		},
		"relative XDG_STATE_HOME fails closed": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report}}},
			setup: func(t *testing.T, _ *fakeT3, _ *fakeBroker, _ *adapter) {
				t.Setenv("XDG_STATE_HOME", "relative/state")
			},
		},
		"guest chat via HasGuests": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report}}},
			setup: func(_ *testing.T, _ *fakeT3, _ *fakeBroker, adapter *adapter) {
				m := adapter.members[threadID]
				_ = m.change(func() { m.chat().HasGuests, m.isChanged = true, true })
			},
		},
		"guest chat via Notice": {
			driver: "antigravity", tool: "c3_t3.reply",
			input: map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report}}},
			setup: func(_ *testing.T, _ *fakeT3, chat *fakeBroker, adapter *adapter) {
				inGuestChat(chat, adapter)
			},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if tc.needSymlink && !hasSymlinks {
				t.Skip("symlinks unavailable")
			}
			server, chat, adapter := chattingIn(t, folder)
			if tc.setup != nil {
				tc.setup(t, server, chat, adapter)
			}
			events := agyAsksInput("a", 10, tc.driver, tc.tool, "MCP Tool reply", tc.input)
			if tc.supportsFeedback {
				events = withFeedback(events)
			}
			server.tell(events...)
			waitForEvents(t, server, adapter)
			if tc.wantDecline {
				want := "a decline"
				if tc.supportsFeedback {
					want += toldOwnFile
				}
				expect(t, server, chat, []string{}, []string{want})
				if !tc.supportsFeedback {
					for _, cmd := range server.taken() {
						if cmd["type"] == "runtime-request.respond" {
							if _, hasFeedback := cmd["feedback"]; hasFeedback {
								t.Fatalf("supportsFeedback:false still sent feedback field: %v", cmd)
							}
						}
					}
				}
				return
			}
			eventually(t, "permission card shown", func() bool { return len(chat.received()) == 1 })
			settle()
			settle()
			if got := server.answers(); len(got) != 0 {
				t.Fatalf("auto-declined unexpectedly: %q", got)
			}
			if got := chat.received(); len(got) != 1 || !strings.HasPrefix(got[0], "use this tool:") {
				t.Fatalf("unexpected chat output: %q", got)
			}
		})
	}
}

func TestHoldsC3State(t *testing.T) {
	folder := folderWith(t, "report.pdf")
	other := t.TempDir()

	t.Run("outside state returns false", func(t *testing.T) {
		t.Setenv("XDG_STATE_HOME", other)
		if holdsC3State(folder) {
			t.Fatal("holdsC3State = true for unrelated state dir, want false")
		}
	})
	t.Run("state inside folder returns true", func(t *testing.T) {
		t.Setenv("XDG_STATE_HOME", filepath.Join(folder, "state"))
		if !holdsC3State(folder) {
			t.Fatal("holdsC3State = false when state lies under folder, want true")
		}
	})
	t.Run("folder inside state returns true", func(t *testing.T) {
		t.Setenv("XDG_STATE_HOME", other)
		nested := filepath.Join(other, "c3", "sub")
		if err := os.MkdirAll(nested, 0o700); err != nil {
			t.Fatal(err)
		}
		if !holdsC3State(nested) {
			t.Fatal("holdsC3State = false when folder lies under state, want true")
		}
	})
	t.Run("relative XDG_STATE_HOME fails closed", func(t *testing.T) {
		t.Setenv("XDG_STATE_HOME", "relative/state")
		if !holdsC3State(folder) {
			t.Fatal("holdsC3State = false for relative state path, want true (fail closed)")
		}
	})
	if runtime.GOOS != "windows" {
		t.Run("missing HOME fails closed", func(t *testing.T) {
			t.Setenv("XDG_STATE_HOME", "")
			t.Setenv("HOME", "")
			if !holdsC3State(folder) {
				t.Fatal("holdsC3State = false when c3dir.State() fails, want true (fail closed)")
			}
		})
	}
}

func TestAntigravityOwnFilesFolderChanged(t *testing.T) {
	t.Run("worktreePath changed after connect keeps permission card for old folder", func(t *testing.T) {
		folderA := folderWith(t, "report.pdf")
		folderB := folderWith(t, "new.pdf")
		oldReport := filepath.Join(folderA, "report.pdf")
		newReport := filepath.Join(folderB, "new.pdf")
		server, chat, adapter := chattingIn(t, folderA)

		// Thread moves to a worktree in T3 after connect.
		server.set(func() {
			server.folder = folderB
			server.projection = fmt.Sprintf(`{"thread":{"id":"thread:1","projectId":"project:1","worktreePath":%q}}`, folderB)
		})
		server.tell(fmt.Sprintf(`thread.metadata-updated {"id":"thread:1","projectId":"project:1","worktreePath":%q,"runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"}}`, folderB))
		waitForThread(t, adapter, "worktree updated", func(thread t3.Thread) bool { return thread.WorktreePath == folderB })

		// File in the OLD folder must keep the permission card (not auto-decline into "(Not sent, as it isn't in the project folder)").
		server.tell(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply",
			map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": oldReport}}})...)
		waitForEvents(t, server, adapter)
		eventually(t, "old-folder file shows permission card", func() bool { return len(chat.received()) == 1 })
		settle()
		if got := server.answers(); len(got) != 0 {
			t.Fatalf("old-folder file auto-declined unexpectedly: %q", got)
		}
		if got := chat.received(); !strings.HasPrefix(got[0], "use this tool:") {
			t.Fatalf("unexpected chat output: %q", got)
		}

		// File in the NEW worktree folder auto-declines and goes out tap-free.
		server.tell(agyAsksInput("b", 20, "antigravity", "c3_t3.reply", "MCP Tool reply",
			map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": newReport}}})...)
		waitForEvents(t, server, adapter)
		eventually(t, "new-folder file auto-declined", func() bool { return slices.Equal(server.answers(), []string{"b decline"}) })
		server.answer("Here it is.\n[📎 new.pdf](" + newReport + ")")
		eventually(t, "new-folder file sent tap-free", func() bool {
			return slices.Contains(chat.received(), fmt.Sprint(" ", []any{map[string]any{"inside": folderB, "kind": "file", "path": newReport}}))
		})
	})

	t.Run("worktreePath cleared refreshes Folder from project", func(t *testing.T) {
		folderA := folderWith(t, "report.pdf")
		folderB := folderWith(t, "other.pdf")
		oldReport := filepath.Join(folderA, "report.pdf")
		server, chat, adapter := chattingIn(t, folderA)

		server.tell(fmt.Sprintf(`thread.metadata-updated {"id":"thread:1","projectId":"project:1","worktreePath":%q,"runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"}}`, folderA))
		waitForThread(t, adapter, "initial worktree", func(thread t3.Thread) bool { return thread.WorktreePath == folderA })

		// Worktree removed; thread now uses project:2 whose folder is folderB.
		server.set(func() { server.folder = folderB })
		server.tell(`thread.metadata-updated {"id":"thread:1","projectId":"project:2","worktreePath":"","runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"}}`)
		waitForThread(t, adapter, "worktree cleared", func(thread t3.Thread) bool { return thread.WorktreePath == "" && thread.ProjectID == "project:2" })

		server.tell(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply",
			map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": oldReport}}})...)
		waitForEvents(t, server, adapter)
		eventually(t, "permission card shown after project change", func() bool { return len(chat.received()) == 1 })
		settle()
		if got := server.answers(); len(got) != 0 {
			t.Fatalf("auto-declined after project change: %q", got)
		}
	})

	t.Run("failed folder refresh fails closed to permission card", func(t *testing.T) {
		folderA := folderWith(t, "report.pdf")
		report := filepath.Join(folderA, "report.pdf")
		server, chat, adapter := chattingIn(t, folderA)

		server.tell(fmt.Sprintf(`thread.metadata-updated {"id":"thread:1","projectId":"project:1","worktreePath":%q,"runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"}}`, folderA))
		waitForThread(t, adapter, "initial worktree", func(thread t3.Thread) bool { return thread.WorktreePath == folderA })

		server.set(func() { server.folderErr = errors.New("projects unavailable") })
		server.tell(`thread.metadata-updated {"id":"thread:1","projectId":"project:1","worktreePath":"","runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"}}`)
		waitForThread(t, adapter, "worktree cleared with error", func(thread t3.Thread) bool { return thread.WorktreePath == "" })

		server.tell(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply",
			map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report}}})...)
		waitForEvents(t, server, adapter)
		eventually(t, "permission card shown on stale folder", func() bool { return len(chat.received()) == 1 })
		settle()
		if got := server.answers(); len(got) != 0 {
			t.Fatalf("auto-declined with stale folder: %q", got)
		}
	})
}

func TestAntigravityOwnFilesLateFileKeepsPostedCard(t *testing.T) {
	folder := t.TempDir()
	late := filepath.Join(folder, "late.pdf")
	server, chat, adapter := chattingIn(t, folder)

	// 1) File does not exist yet -> permission card is posted.
	mediaInput := map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": late}}}
	server.tell(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", mediaInput)...)
	waitForEvents(t, server, adapter)
	eventually(t, "permission card posted", func() bool { return len(chat.received()) == 1 })
	settle()
	if got := server.answers(); len(got) != 0 {
		t.Fatalf("auto-declined before file existed: %q", got)
	}
	cardLine := chat.received()[0]
	if !strings.HasPrefix(cardLine, "use this tool:") {
		t.Fatalf("unexpected card line: %q", cardLine)
	}

	// 2) File appears on disk after the card was posted -> card stays posted (never switches to auto-decline).
	if err := os.WriteFile(late, []byte("report"), 0o600); err != nil {
		t.Fatal(err)
	}
	server.tell(`turn-item.updated {"id":"other:1","type":"assistant_message","runId":"run:1","status":"running","ordinal":15,"text":"still waiting"}`)
	waitForEvents(t, server, adapter)
	settle()
	settle()
	if got := chat.received(); !slices.Equal(got, []string{cardLine}) {
		t.Fatalf("card changed after late file appeared: %q", got)
	}
	if got := server.answers(); len(got) != 0 {
		t.Fatalf("already-posted card auto-declined after late file appeared: %q", got)
	}

	// 3) User taps Allow -> tap() finds the posted card and sends accept (NOT decline).
	chat.tapOn(1, "allow")
	expect(t, server, chat, []string{cardLine, "#1 allow"}, []string{"a accept"})
}

func TestAntigravityOwnFilesTurnAndChatGates(t *testing.T) {
	folder := folderWith(t, "report.pdf")
	report := filepath.Join(folder, "report.pdf")
	mediaInput := map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report}}}

	t.Run("guest turn shows permission card", func(t *testing.T) {
		server, chat := newFakeT3(), newFakeBroker(t)
		server.folder = folder
		adapter := startAdapter(t, server, t.TempDir())
		server.waitsForAnswers()
		chat.push(fromGuest(1, "send report"))
		waitForTexts(t, server, 1)
		server.tell(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", mediaInput)...)
		waitForEvents(t, server, adapter)
		eventually(t, "permission card shown", func() bool { return len(chat.received()) == 1 })
		settle()
		if got := server.answers(); len(got) != 0 {
			t.Fatalf("guest turn auto-declined: %q", got)
		}
	})

	t.Run("board page turn is not auto-declined", func(t *testing.T) {
		m := aMember(t)
		m.Folder = folder
		m.locked(func() { m.syncChats([]ipc.RouteRef{alpha(), board(12)}) })
		m.working.Wait()
		pageMsg := messagePrefix + pageMark + "1" + chatMark("board/12")
		events := append([]string{
			runIs("run:1", 1, "running", pageMsg),
			fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user"}`, pageMsg),
		}, agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", mediaInput)...)
		play(t, m.conversation, made(events...))
		if got := m.canDoWithout(m.items["asks:a"]); got != "" {
			t.Fatalf("board page turn returned %q, want empty", got)
		}
	})

	t.Run("non-owner continuation run shows permission card", func(t *testing.T) {
		server, chat, adapter := chattingIn(t, folder)
		var msg string
		server.set(func() { msg = server.message })
		server.tell(
			says("run:1", "first"),
			runIs("run:1", 1, "completed", msg),
			`run.updated {"id":"run:2","ordinal":2,"status":"running","userMessageId":"`+msg+`","restartContinuationOfRunId":"run:1"}`,
		)
		waitForChat(t, chat, "first")
		server.tell(with(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", mediaInput), `"run:1"`, `"run:2"`)...)
		waitForEvents(t, server, adapter)
		eventually(t, "permission card shown", func() bool { return len(chat.received()) == 2 })
		settle()
		if got := server.answers(); len(got) != 0 {
			t.Fatalf("continuation run auto-declined: %q", got)
		}
		if got := chat.received(); !strings.HasPrefix(got[1], "use this tool:") {
			t.Fatalf("unexpected chat output: %q", got)
		}
	})

	t.Run("web-only thread does not auto-decline media but still declines plain text", func(t *testing.T) {
		m := aMember(t)
		m.ctx = t.Context()
		m.Folder = folder
		m.isKnown, m.isCurrent = true, true
		m.locked(func() { m.syncChats([]ipc.RouteRef{webChat()}) })
		m.working.Wait()
		webMsg := messagePrefix + "1" + chatMark("web/1")
		events := []string{
			runIs("run:1", 1, "running", webMsg),
			fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user"}`, webMsg),
		}
		events = append(events, agyAsksInput("plain", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", map[string]any{"text": "hi"})...)
		events = append(events, agyAsksInput("file", 20, "antigravity", "c3_t3.reply", "MCP Tool reply", mediaInput)...)
		play(t, m.conversation, made(events...))
		if got := m.canDoWithout(m.items["asks:plain"]); got != whyOwn {
			t.Errorf("web plain-text reply got %q, want %q", got, whyOwn)
		}
		if got := m.canDoWithout(m.items["asks:file"]); got != "" {
			t.Errorf("web media reply got %q, want empty", got)
		}
		// withoutCards auto-declines plain-text reply (bare decline when supportsFeedback is false), and leaves media reply for waitsText.
		server := m.server.(*fakeT3)
		server.tell(events...)
		server.waitsForAnswers()
		m.locked(func() { m.withoutCards(start) })
		m.working.Wait()
		if got := server.answers(); !slices.Equal(got, []string{"plain decline"}) {
			t.Errorf("T3 answers = %q, want bare plain decline only", got)
		}
		m.locked(func() {
			r := m.requests["plain"]
			r.Status = "resolved"
			m.requests["plain"] = r
			m.withoutCards(start.Add(tellWithin * m.delay))
		})
		if m.calls["file"] != 0 {
			t.Errorf("withoutCards attempted to auto-decline web media reply: calls=%v", m.calls["file"])
		}
		if len(m.Chats[0].Outbox) != 1 || m.Chats[0].Outbox[0].Text != waitsText {
			t.Errorf("web outbox = %+v, want waitsText", m.Chats[0].Outbox)
		}
	})

	t.Run("muted and lost-chat turns are not auto-declined", func(t *testing.T) {
		m := aMember(t)
		m.Folder = folder
		m.locked(func() { m.syncChats([]ipc.RouteRef{alpha()}) })
		m.working.Wait()
		tgMsg := messagePrefix + "1" + chatMark(routeID(alpha()))
		events := append([]string{
			runIs("run:1", 1, "running", tgMsg),
			fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user"}`, tgMsg),
		}, agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", mediaInput)...)
		play(t, m.conversation, made(events...))
		if got := m.canDoWithout(m.items["asks:a"]); got != whyOwnFile {
			t.Fatalf("baseline got %q, want %q", got, whyOwnFile)
		}
		m.isMuted = true
		if got := m.canDoWithout(m.items["asks:a"]); got != "" {
			t.Errorf("muted got %q, want empty", got)
		}
		m.isMuted = false
		lostMsg := messagePrefix + "2" + chatMark("telegram/-999/9")
		play(t, m.conversation, made(fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user"}`, lostMsg)))
		if got := m.canDoWithout(m.items["asks:a"]); got != "" {
			t.Errorf("lost-chat run got %q, want empty", got)
		}
	})

	t.Run("board-only thread does not auto-decline media", func(t *testing.T) {
		m := aMember(t)
		m.Folder = folder
		m.isKnown, m.isCurrent = true, true
		m.locked(func() { m.syncChats([]ipc.RouteRef{board(12)}) })
		m.working.Wait()
		boardMsg := messagePrefix + "1" + chatMark("board/12")
		events := append([]string{
			runIs("run:1", 1, "running", boardMsg),
			fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user"}`, boardMsg),
		}, agyAsksInput("file", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", mediaInput)...)
		play(t, m.conversation, made(events...))
		if got := m.canDoWithout(m.items["asks:file"]); got != "" {
			t.Fatalf("board-only media reply got %q, want empty", got)
		}
	})

	t.Run("mixedTurn is not auto-declined", func(t *testing.T) {
		m := aMember(t)
		m.Folder = folder
		m.locked(func() { m.syncChats([]ipc.RouteRef{alpha(), webChat()}) })
		m.working.Wait()
		tgMsg := messagePrefix + "1" + chatMark(routeID(alpha()))
		webMsg := messagePrefix + "2" + chatMark("web/1")
		events := []string{
			runIs("run:1", 1, "completed", tgMsg),
			fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user"}`, tgMsg),
			runIs("run:2", 2, "completed", "typed:1"),
			`message.updated {"id":"typed:1","runId":"run:2","createdBy":"user"}`,
			runIs("run:3", 3, "running", "agent:1"),
			`message.updated {"id":"agent:1","runId":"run:3","createdBy":"agent"}`,
		}
		events = append(events, with(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", mediaInput), `"run:1"`, `"run:3"`)...)
		play(t, m.conversation, made(events...))
		m.startedBy["run:3"] = []string{"run:1", "run:2"}
		if got := m.turnOf(m.chat(), "run:3"); got != mixedTurn {
			t.Fatalf("telegram turnOf(run:3) = %v, want mixedTurn", got)
		}
		if got := m.canDoWithout(m.items["asks:a"]); got != "" {
			t.Errorf("single mixedTurn got %q, want empty", got)
		}
		// Even if web also wrote directly into run:3 (so isAsker is true), canSendOwnFiles rejects mixedTurn.
		play(t, m.conversation, made(fmt.Sprintf(`message.updated {"id":%q,"runId":"run:3","createdBy":"user"}`, webMsg)))
		if got := m.canDoWithout(m.items["asks:a"]); got != "" {
			t.Errorf("mixedTurn alongside web chatTurn got %q, want empty", got)
		}
	})

	t.Run("isLeaving chat is not auto-declined", func(t *testing.T) {
		m := aMember(t)
		m.Folder = folder
		m.locked(func() { m.syncChats([]ipc.RouteRef{alpha()}) })
		m.working.Wait()
		tgMsg := messagePrefix + "1" + chatMark(routeID(alpha()))
		events := append([]string{
			runIs("run:1", 1, "running", tgMsg),
			fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user"}`, tgMsg),
		}, agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", mediaInput)...)
		play(t, m.conversation, made(events...))
		m.chat().isLeaving = true
		if got := m.canDoWithout(m.items["asks:a"]); got != "" {
			t.Fatalf("isLeaving Telegram chat got %q, want empty", got)
		}
	})

	t.Run("owner-typed-in-T3 chat turn auto-declines without guests and sends tap-free", func(t *testing.T) {
		server, chat, adapter := chattingIn(t, folder)
		server.tell(`message.updated {"id":"typed:1","runId":"run:1","createdBy":"user","text":"also send the pdf"}`)
		waitForEvents(t, server, adapter)
		server.tell(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", mediaInput)...)
		expect(t, server, chat, []string{}, []string{"a decline"})
		server.answer("Sent.\n[📎 report.pdf](" + report + ")")
		waitForChat(t, chat, "Sent.\n📎 report.pdf", fmt.Sprint(" ", []any{map[string]any{"inside": folder, "kind": "file", "path": report}}))

		// In a guest chat, owner typing in T3 must still keep the permission card.
		gServer, gChat, gAdapter := chattingIn(t, folder)
		inGuestChat(gChat, gAdapter)
		gServer.tell(`message.updated {"id":"typed:1","runId":"run:1","createdBy":"user","text":"also send the pdf"}`)
		gServer.tell(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", mediaInput)...)
		waitForEvents(t, gServer, gAdapter)
		eventually(t, "guest chat keeps permission card", func() bool { return len(gChat.received()) == 1 })
		settle()
		if got := gServer.answers(); len(got) != 0 {
			t.Fatalf("guest chat auto-declined unexpectedly: %q", got)
		}
	})

	t.Run("plain-text reply with reply_to still auto-declines", func(t *testing.T) {
		m := aMember(t)
		m.Folder = folder
		m.locked(func() { m.syncChats([]ipc.RouteRef{alpha()}) })
		m.working.Wait()
		tgMsg := messagePrefix + "1" + chatMark(routeID(alpha()))
		events := append([]string{
			runIs("run:1", 1, "running", tgMsg),
			fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user"}`, tgMsg),
		}, agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", map[string]any{"text": "hi", "reply_to": 42})...)
		play(t, m.conversation, made(events...))
		if got := m.canDoWithout(m.items["asks:a"]); got != whyOwn {
			t.Fatalf("plain-text reply with reply_to got %q, want %q", got, whyOwn)
		}
	})

	t.Run("multi-chat routing and Output redirection", func(t *testing.T) {
		for name, tc := range map[string]struct {
			chats   []ipc.RouteRef
			askers  []string // routes that wrote in run:1
			output  string
			channel string
			want    string
		}{
			"telegram asked, output redirected to web": {
				chats: []ipc.RouteRef{alpha(), webChat()}, askers: []string{routeID(alpha())}, output: "web/1", want: "",
			},
			"web asked, no output redirect": {
				chats: []ipc.RouteRef{alpha(), webChat()}, askers: []string{"web/1"}, output: "", want: "",
			},
			"web asked, output redirected to telegram, no channel": {
				chats: []ipc.RouteRef{alpha(), webChat()}, askers: []string{"web/1"}, output: routeID(alpha()), want: whyOwnFile,
			},
			"web asked, output redirected to telegram, explicit channel web": {
				chats: []ipc.RouteRef{alpha(), webChat()}, askers: []string{"web/1"}, output: routeID(alpha()), channel: "web", want: "",
			},
			"both telegram and web asked, no output redirect": {
				chats: []ipc.RouteRef{alpha(), webChat()}, askers: []string{routeID(alpha()), "web/1"}, output: "", want: "",
			},
			"both telegram and board asked, output redirected to telegram": {
				chats: []ipc.RouteRef{alpha(), board(12)}, askers: []string{routeID(alpha()), "board/12"}, output: routeID(alpha()), want: "",
			},
			"only telegram asked, quiet web attached, no channel": {
				chats: []ipc.RouteRef{alpha(), webChat()}, askers: []string{routeID(alpha())}, output: "", want: whyOwnFile,
			},
			"only telegram asked, quiet web attached, explicit channel web": {
				chats: []ipc.RouteRef{alpha(), webChat()}, askers: []string{routeID(alpha())}, output: "", channel: "web", want: "",
			},
		} {
			t.Run(name, func(t *testing.T) {
				m := aMember(t)
				m.Folder = folder
				m.locked(func() { m.syncChats(tc.chats) })
				m.working.Wait()
				m.Output = tc.output
				var events []string
				for i, route := range tc.askers {
					msgID := fmt.Sprintf("%s%d%s", messagePrefix, i+1, chatMark(route))
					if i == 0 {
						events = append(events, runIs("run:1", 1, "running", msgID))
					}
					events = append(events, fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user"}`, msgID))
				}
				in := map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report}}}
				if tc.channel != "" {
					in["channel"] = tc.channel
				}
				events = append(events, agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", in)...)
				play(t, m.conversation, made(events...))
				if got := m.canDoWithout(m.items["asks:a"]); got != tc.want {
					t.Errorf("canDoWithout = %q, want %q", got, tc.want)
				}
			})
		}
	})
}

func TestAntigravityOwnFilesMostRefusals(t *testing.T) {
	folder := folderWith(t, "report.pdf")
	report := filepath.Join(folder, "report.pdf")
	mediaInput := map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report}}}
	server, chat, adapter := chattingIn(t, folder)
	var answers []string
	for i, id := range []string{"a", "b", "c"} {
		server.tell(agyAsksInput(id, (i+1)*10, "antigravity", "c3_t3.reply", "MCP Tool reply", mediaInput)...)
		waitForEvents(t, server, adapter)
		answers = append(answers, id+" decline")
		expect(t, server, chat, []string{}, answers)
	}
	// Exceeding mostRefusals (3) falls back to showing the Telegram permission card.
	server.tell(agyAsksInput("d", 40, "antigravity", "c3_t3.reply", "MCP Tool reply", mediaInput)...)
	waitForEvents(t, server, adapter)
	eventually(t, "fourth call shows permission card", func() bool { return len(chat.received()) == 1 })
	settle()
	if got := server.answers(); !slices.Equal(got, answers) {
		t.Fatalf("fourth call should not auto-decline: got %q", got)
	}
}

func TestAntigravityOwnFilesFeedbackIsNotDeskTurn(t *testing.T) {
	if isTyped(t3.Message{ID: feedbackPrefix + "a", CreatedBy: "user", Text: whyOwnFile}) {
		t.Fatal("whyOwnFile approval feedback was misread as a desk turn")
	}
	if !isTyped(t3.Message{ID: feedbackPrefix + "a", CreatedBy: "user", Text: "something custom"}) {
		t.Fatal("custom approval feedback should still count as typed in T3")
	}

	// End-to-end (real T3 0.1.17 supportsFeedback:false): bare decline -> Antigravity ends with [📎 ...] -> file goes out tap-free.
	folder := folderWith(t, "report.pdf")
	report := filepath.Join(folder, "report.pdf")
	mediaInput := map[string]any{"text": "Here is the report.", "media": []any{map[string]any{"kind": "file", "path": report}}}
	bServer, bChat, _ := chattingIn(t, folder)
	bServer.tell(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", mediaInput)...)
	expect(t, bServer, bChat, []string{}, []string{"a decline"})
	bServer.answer("Here is the report.\n[📎 report.pdf](" + report + ")")
	waitForChat(t, bChat, "Here is the report.\n📎 report.pdf", fmt.Sprint(" ", []any{map[string]any{"inside": folder, "kind": "file", "path": report}}))

	// End-to-end (supportsFeedback:true): auto-decline with whyOwnFile -> T3 records feedback -> Antigravity ends with [📎 ...] -> file goes out tap-free.
	server, chat, adapter := chattingIn(t, folder)
	server.tell(withFeedback(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", mediaInput))...)
	expect(t, server, chat, []string{}, []string{"a decline" + toldOwnFile})

	server.tell(fmt.Sprintf(`message.updated {"id":"approval-feedback:a","runId":"run:1","createdBy":"user","text":%q}`, whyOwnFile))
	waitForEvents(t, server, adapter)
	m := adapter.members[threadID]
	m.locked(func() {
		if m.isShared(m.chat(), "run:1") {
			t.Error("whyOwnFile feedback made run:1 look shared with the desk")
		}
		if !m.isOwners("run:1") {
			t.Error("whyOwnFile feedback broke isOwners for run:1")
		}
	})
	if toolsOf(t, adapter).Talk().IsTyped {
		t.Error("Talk().IsTyped is true after whyOwnFile feedback")
	}

	server.answer("Here is the report.\n[📎 report.pdf](" + report + ")")
	waitForChat(t, chat, "Here is the report.\n📎 report.pdf", fmt.Sprint(" ", []any{map[string]any{"inside": folder, "kind": "file", "path": report}}))

	// Even in a guest chat, whyOwnFile approval feedback never marks the run as typed in T3 (no stayedText).
	gServer, gChat, gAdapter := chattingIn(t, folder)
	inGuestChat(gChat, gAdapter)
	gServer.tell(fmt.Sprintf(`message.updated {"id":"approval-feedback:a","runId":"run:1","createdBy":"user","text":%q}`, whyOwnFile))
	waitForEvents(t, gServer, gAdapter)
	gServer.answer("All set.")
	waitForChat(t, gChat, "All set.")
}

func TestAntigravityOwnFilesDeniedNeverSentTapFree(t *testing.T) {
	t.Run("denied photo reply blocks [📎 ...] and ![...] and subsequent file auto-decline, allows other file and later run", func(t *testing.T) {
		folder := folderWith(t, "photo.jpg", "other.pdf")
		outsideFolder := folderWith(t, "secret.pdf")
		photo := filepath.Join(folder, "photo.jpg")
		other := filepath.Join(folder, "other.pdf")
		outside := filepath.Join(outsideFolder, "secret.pdf")
		server, chat, adapter := chattingIn(t, folder)

		// Antigravity calls c3_t3.reply with kind: "photo" -> gets a permission card.
		photoInput := map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "photo", "path": photo}}}
		server.tell(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", photoInput)...)
		waitForEvents(t, server, adapter)
		eventually(t, "photo permission card posted", func() bool { return len(chat.received()) == 1 })
		card1 := chat.received()[0]

		// User taps Deny.
		chat.tapOn(1, "deny")
		expect(t, server, chat, []string{card1, "#1 deny"}, []string{"a decline"})

		// If the agent then tries c3_t3.reply with kind: "file" for the same denied path, C3 must NOT auto-decline with whyOwnFile.
		fileInput := map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": photo}}}
		server.tell(agyAsksInput("b", 20, "antigravity", "c3_t3.reply", "MCP Tool reply", fileInput)...)
		waitForEvents(t, server, adapter)
		eventually(t, "second card posted instead of auto-decline", func() bool { return len(chat.received()) == 3 })
		card2 := chat.received()[2]
		chat.tapOn(2, "deny")
		expect(t, server, chat, []string{card1, "#1 deny", card2, "#2 deny"}, []string{"a decline", "b decline"})

		// Agent ends its last message with [📎 photo.jpg], ![photo], an outside file, and a DIFFERENT non-denied project file.
		server.answer("Here.\n![photo](" + photo + ")\n[📎 photo.jpg](" + photo + ")\n[📎 secret.pdf](" + outside + ")\n[📎 other.pdf](" + other + ")")
		wantText := "Here.\n📎 photo.jpg\n📎 secret.pdf\n📎 other.pdf\n(" + notDenied + ": photo.jpg, photo.jpg)\n(" + notHere + ": secret.pdf)"
		wantOther := fmt.Sprint(" ", []any{map[string]any{"inside": folder, "kind": "file", "path": other}})
		waitForChat(t, chat, card1, "#1 deny", card2, "#2 deny", wantText, wantOther)
		for _, line := range chat.received() {
			if strings.Contains(line, `"inside":`) && strings.Contains(line, photo) {
				t.Fatalf("denied photo was sent to Telegram: %q", line)
			}
		}

		// DeniedFiles is pruned once the run is over and the outbox has drained.
		m := adapter.members[threadID]
		eventually(t, "DeniedFiles pruned", func() (empty bool) {
			m.locked(func() { empty = len(m.DeniedFiles) == 0 })
			return empty
		})

		// In a LATER run, the same photo sends normally.
		chat.push(message(2, "ok send the photo now"))
		waitForTexts(t, server, 2)
		server.answer("Sending.\n[📎 photo.jpg](" + photo + ")")
		wantLater := fmt.Sprint(" ", []any{map[string]any{"inside": folder, "kind": "file", "path": photo}})
		waitForChat(t, chat, card1, "#1 deny", card2, "#2 deny", wantText, wantOther, "Sending.\n📎 photo.jpg", wantLater)
	})

	t.Run("denied photo blocks markdown image alone and symlink or hardlink aliases", func(t *testing.T) {
		folder := folderWith(t, "photo.jpg")
		photo := filepath.Join(folder, "photo.jpg")
		sub := filepath.Join(folder, "sub")
		if err := os.MkdirAll(sub, 0o700); err != nil {
			t.Fatal(err)
		}
		dirty := filepath.Join(sub, "..", "photo.jpg")
		sym := filepath.Join(folder, "alias.jpg")
		hard := filepath.Join(folder, "hard.jpg")
		hasSym := os.Symlink(photo, sym) == nil
		hasHard := os.Link(photo, hard) == nil

		m := aMember(t)
		m.server.(*fakeT3).folder, m.Folder = folder, folder
		m.Chats = []*chatState{newChatState(routeID(alpha()))}
		play(t, m.conversation, made(
			runIs("run:1", 1, "running", "message:1"),
			`message.updated {"id":"message:1","runId":"run:1","createdBy":"user"}`,
		))
		m.DeniedFiles = map[string][]string{"run:1": {filepath.Clean(photo)}}

		for name, candidate := range map[string]string{
			"exact image":    photo,
			"dirty relative": dirty,
		} {
			got, _ := goes(m, outgoing{Images: []string{candidate}, Run: "run:1"})
			if len(got.Images) != 0 || len(got.Files) != 0 || got.Text != "("+notDenied+": "+filepath.Base(candidate)+")" {
				t.Errorf("%s: got %+v, want held back as denied", name, got)
			}
		}
		if hasSym {
			got, _ := goes(m, outgoing{Files: []string{sym}, Run: "run:1"})
			if len(got.Files) != 0 || got.Text != "("+notDenied+": alias.jpg)" {
				t.Errorf("symlink alias: got %+v, want held back as denied", got)
			}
		}
		if hasHard {
			got, _ := goes(m, outgoing{Files: []string{hard}, Run: "run:1"})
			if len(got.Files) != 0 || got.Text != "("+notDenied+": hard.jpg)" {
				t.Errorf("hardlink alias: got %+v, want held back as denied", got)
			}
		}
	})

	t.Run("denied reply via user message overtake holds file back", func(t *testing.T) {
		folder := folderWith(t, "photo.jpg")
		photo := filepath.Join(folder, "photo.jpg")
		server, chat, adapter := chattingIn(t, folder)
		var msg1 string
		server.set(func() { msg1 = server.message })

		photoInput := map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "photo", "path": photo}}}
		server.tell(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", photoInput)...)
		waitForEvents(t, server, adapter)
		eventually(t, "photo card posted", func() bool { return len(chat.received()) == 1 })
		cardLine := chat.received()[0]

		// User writes a /now barge-in instead of approving -> makeWay overtakes and declines the reply approval.
		chat.push(message(2, "/now stop, do not send it"))
		waitForTexts(t, server, 2)
		expect(t, server, chat, []string{cardLine, "#1 not_run A message came instead"}, []string{"a decline"})

		// Agent still ends run:1 with [📎 photo.jpg] -> must be held back.
		server.tell(says("run:1", "Done.\n[📎 photo.jpg]("+photo+")"), runIs("run:1", 1, "completed", msg1))
		waitForChat(t, chat, cardLine, "#1 not_run A message came instead", "Done.\n📎 photo.jpg\n("+notDenied+": photo.jpg)")
		settle()
		for _, line := range chat.received() {
			if strings.Contains(line, `"inside":`) {
				t.Fatalf("overtaken-denied file was sent to Telegram: %q", line)
			}
		}
	})

	t.Run("denied truncated reply fails closed for all files in that run", func(t *testing.T) {
		folder := folderWith(t, "report.pdf")
		report := filepath.Join(folder, "report.pdf")
		server, chat, adapter := chattingIn(t, folder)

		// Truncated input on c3_t3.reply -> permission card shown.
		truncInput := map[string]any{"summary": `{"text":"hi","media":[...]}`, "truncated": true}
		server.tell(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", truncInput)...)
		waitForEvents(t, server, adapter)
		eventually(t, "truncated card posted", func() bool { return len(chat.received()) == 1 })
		cardLine := chat.received()[0]

		chat.tapOn(1, "deny")
		expect(t, server, chat, []string{cardLine, "#1 deny"}, []string{"a decline"})

		// Any project file in that run is held back because the denied reply was truncated.
		server.answer("Here.\n[📎 report.pdf](" + report + ")")
		waitForChat(t, chat, cardLine, "#1 deny", "Here.\n📎 report.pdf\n("+notDenied+": report.pdf)")
		settle()
		for _, line := range chat.received() {
			if strings.Contains(line, `"inside":`) {
				t.Fatalf("file was sent after truncated reply denial: %q", line)
			}
		}
	})

	t.Run("denied reply survives adapter restart mid-turn", func(t *testing.T) {
		folder := folderWith(t, "photo.jpg")
		photo := filepath.Join(folder, "photo.jpg")
		stateDir := t.TempDir()
		server, chat := newFakeT3(), newFakeBroker(t)
		server.folder = folder
		server.waitsForAnswers()
		a1 := startAdapter(t, server, stateDir)
		chat.push(message(1, "work"))
		waitForTexts(t, server, 1)

		photoInput := map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "photo", "path": photo}}}
		server.tell(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", photoInput)...)
		waitForEvents(t, server, a1)
		eventually(t, "card posted", func() bool { return len(chat.received()) == 1 })
		cardLine := chat.received()[0]
		chat.tapOn(1, "deny")
		expect(t, server, chat, []string{cardLine, "#1 deny"}, []string{"a decline"})

		// Restart adapter mid-turn before the agent finishes run:1.
		a1.stop()
		a2 := startAdapter(t, server, stateDir)
		m2 := a2.members[threadID]
		eventually(t, "restarted adapter is known", func() (known bool) {
			m2.locked(func() { known = m2.isKnown })
			return known
		})

		server.answer("Here.\n[📎 photo.jpg](" + photo + ")")
		waitForChat(t, chat, cardLine, "#1 deny", "Here.\n📎 photo.jpg\n("+notDenied+": photo.jpg)")
		settle()
		for _, line := range chat.received() {
			if strings.Contains(line, `"inside":`) {
				t.Fatalf("denied photo leaked after restart: %q", line)
			}
		}
	})

	t.Run("denied directly in T3 UI holds back tap-free send", func(t *testing.T) {
		folder := folderWith(t, "photo.jpg")
		photo := filepath.Join(folder, "photo.jpg")
		server, chat, adapter := chattingIn(t, folder)

		photoInput := map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "photo", "path": photo}}}
		server.tell(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", photoInput)...)
		waitForEvents(t, server, adapter)
		eventually(t, "card posted", func() bool { return len(chat.received()) == 1 })
		cardLine := chat.received()[0]

		// User taps Deny directly inside T3 UI (no chat tap).
		server.tell(requestIs("a", "command", "resolved", `,"decision":"decline"`))
		waitForEvents(t, server, adapter)
		expect(t, server, chat, []string{cardLine, "#1 deny"}, []string{})

		server.answer("Here.\n[📎 photo.jpg](" + photo + ")")
		waitForChat(t, chat, cardLine, "#1 deny", "Here.\n📎 photo.jpg\n("+notDenied+": photo.jpg)")
		settle()
		for _, line := range chat.received() {
			if strings.Contains(line, `"inside":`) {
				t.Fatalf("photo denied in T3 UI leaked tap-free: %q", line)
			}
		}
	})

	t.Run("C3 auto-decline still lets project file send including after restart", func(t *testing.T) {
		folder := folderWith(t, "report.pdf")
		report := filepath.Join(folder, "report.pdf")
		stateDir := t.TempDir()
		server, chat := newFakeT3(), newFakeBroker(t)
		server.folder = folder
		server.waitsForAnswers()
		a1 := startAdapter(t, server, stateDir)
		chat.push(message(1, "send report"))
		waitForTexts(t, server, 1)

		fileInput := map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": report}}}
		server.tell(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", fileInput)...)
		waitForEvents(t, server, a1)
		eventually(t, "C3 auto-declines", func() bool { return slices.Equal(server.answers(), []string{"a decline"}) })
		server.tell(requestIs("a", "command", "resolved", `,"decision":"decline"`))
		waitForEvents(t, server, a1)

		// Restart adapter mid-turn so in-memory ownRefusedReq is cleared and snapshot replays resolved/decline.
		a1.stop()
		a2 := startAdapter(t, server, stateDir)
		m2 := a2.members[threadID]
		eventually(t, "restarted adapter is known", func() (known bool) {
			m2.locked(func() { known = m2.isKnown })
			return known
		})

		server.answer("Done.\n[📎 report.pdf](" + report + ")")
		wantFile := fmt.Sprint(" ", []any{map[string]any{"inside": folder, "kind": "file", "path": report}})
		waitForChat(t, chat, "Done.\n📎 report.pdf", wantFile)
	})

	t.Run("blind Antigravity card denied fails closed for that run", func(t *testing.T) {
		folder := folderWith(t, "report.pdf")
		report := filepath.Join(folder, "report.pdf")
		server, chat, adapter := chattingIn(t, folder)

		// Approval arrives without its dynamic_tool item yet (blind card).
		server.tell(
			strings.Replace(requestIs("a", "command", "pending", ""), `"supportsFeedback":true`, `"supportsFeedback":false`, 1),
			strings.Replace(approvalItem("a", "command", 10, "Run tool"), "codex", "antigravity", 1),
		)
		waitForEvents(t, server, adapter)
		eventually(t, "blind card posted", func() bool { return len(chat.received()) == 1 })
		cardLine := chat.received()[0]

		chat.tapOn(1, "deny")
		expect(t, server, chat, []string{cardLine, "#1 deny"}, []string{"a decline"})

		server.answer("Here.\n[📎 report.pdf](" + report + ")")
		waitForChat(t, chat, cardLine, "#1 deny", "Here.\n📎 report.pdf\n("+notDenied+": report.pdf)")
		settle()
		for _, line := range chat.received() {
			if strings.Contains(line, `"inside":`) {
				t.Fatalf("file leaked after blind Antigravity card denial: %q", line)
			}
		}
	})

	t.Run("denying an Antigravity shell command still lets project files send", func(t *testing.T) {
		folder := folderWith(t, "report.pdf")
		report := filepath.Join(folder, "report.pdf")
		server, chat, adapter := chattingIn(t, folder)

		server.tell(
			`turn-item.updated {"id":"item:a","type":"command_execution","runId":"run:1","status":"running","ordinal":10,"input":"rm -rf /tmp/x","nativeItemRef":{"nativeId":"a","driver":"antigravity"}}`,
			strings.Replace(requestIs("a", "command", "pending", ""), `"supportsFeedback":true`, `"supportsFeedback":false`, 1),
			strings.Replace(approvalItem("a", "command", 11, "Run shell command"), "codex", "antigravity", 1),
		)
		waitForEvents(t, server, adapter)
		eventually(t, "command card posted", func() bool { return len(chat.received()) == 1 })
		cardLine := chat.received()[0]

		chat.tapOn(1, "deny")
		expect(t, server, chat, []string{cardLine, "#1 deny"}, []string{"a decline"})

		server.answer("Done.\n[📎 report.pdf](" + report + ")")
		wantFile := fmt.Sprint(" ", []any{map[string]any{"inside": folder, "kind": "file", "path": report}})
		waitForChat(t, chat, cardLine, "#1 deny", "Done.\n📎 report.pdf", wantFile)
	})
}

func TestAntigravityOwnFilesFolderStaleRecovers(t *testing.T) {
	t.Run("transient /api/projects error clears on next non-thread event", func(t *testing.T) {
		folderA := folderWith(t, "old.pdf")
		folderB := folderWith(t, "new.pdf")
		newReport := filepath.Join(folderB, "new.pdf")
		server, chat, adapter := chattingIn(t, folderA)
		m := adapter.members[threadID]

		// Enter worktree folderA, then clear worktree while Folder() fails transiently.
		server.tell(fmt.Sprintf(`thread.metadata-updated {"id":"thread:1","projectId":"project:1","worktreePath":%q,"runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"}}`, folderA))
		waitForThread(t, adapter, "initial worktree", func(thread t3.Thread) bool { return thread.WorktreePath == folderA })

		server.set(func() {
			server.folder = folderB
			server.folderErr = errors.New("projects unavailable")
		})
		server.tell(`thread.metadata-updated {"id":"thread:1","projectId":"project:1","worktreePath":"","runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"}}`)
		waitForThread(t, adapter, "worktree cleared", func(thread t3.Thread) bool { return thread.WorktreePath == "" })
		m.locked(func() {
			if !m.folderStale {
				t.Fatal("folderStale = false after failed refresh, want true")
			}
		})

		// While stale, an approval fails closed to a permission card.
		server.tell(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply",
			map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": newReport}}})...)
		waitForEvents(t, server, adapter)
		eventually(t, "stale card posted", func() bool { return len(chat.received()) == 1 })
		settle()
		if got := server.answers(); len(got) != 0 {
			t.Fatalf("auto-declined while folderStale: %q", got)
		}

		// T3 recovers; NO new thread.* event arrives — only a non-thread approval event!
		server.set(func() { server.folderErr = nil })
		server.tell(agyAsksInput("b", 20, "antigravity", "c3_t3.reply", "MCP Tool reply",
			map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": newReport}}})...)
		waitForEvents(t, server, adapter)
		eventually(t, "folderStale cleared and auto-declined", func() bool {
			return slices.Equal(server.answers(), []string{"b decline"})
		})
		m.locked(func() {
			if m.folderStale {
				t.Error("folderStale stayed true after T3 recovered")
			}
			if m.Folder != folderB {
				t.Errorf("Folder = %q, want %q", m.Folder, folderB)
			}
		})
	})

	t.Run("partsOf clears folderStale and refreshes Folder when findFolder succeeds", func(t *testing.T) {
		folderA := folderWith(t, "a.pdf")
		folderB := folderWith(t, "b.pdf")
		fileB := filepath.Join(folderB, "b.pdf")
		m := aMember(t)
		m.Folder, m.folderStale = folderA, true
		m.server.(*fakeT3).folder = folderB
		m.Chats = []*chatState{newChatState(routeID(alpha()))}
		play(t, m.conversation, made(
			runIs("run:1", 1, "running", "message:1"),
			`message.updated {"id":"message:1","runId":"run:1","createdBy":"user"}`,
		))
		got, inside := goes(m, outgoing{Files: []string{fileB}, Run: "run:1"})
		if inside != folderB || !slices.Equal(got.Files, []string{fileB}) {
			t.Fatalf("partsOf returned %+v in %q, want %q in %q", got, inside, fileB, folderB)
		}
		m.locked(func() {
			if m.folderStale {
				t.Error("folderStale remained true after partsOf succeeded")
			}
			if m.Folder != folderB {
				t.Errorf("Folder = %q, want %q", m.Folder, folderB)
			}
		})
	})
}

func TestAntigravityOwnFilesPlainTextLateToolItemAutoDeclines(t *testing.T) {
	folder := folderWith(t, "report.pdf")
	server, chat, adapter := chattingIn(t, folder)

	// Send ONLY request + approval_request first (without dynamic_tool), so a blind permission card posts.
	events := withFeedback(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", map[string]any{"text": "hi"}))
	server.tell(events[1], events[2])
	waitForEvents(t, server, adapter)
	eventually(t, "blind permission card posted", func() bool { return len(chat.received()) == 1 })
	cardLine := chat.received()[0]
	if got := server.answers(); len(got) != 0 {
		t.Fatalf("auto-declined before dynamic_tool arrived: %q", got)
	}

	// Now the dynamic_tool item for plain-text c3_t3.reply arrives: whyOwn is NOT suppressed by chat.posted,
	// preserving HEAD behavior (card settles and auto-declines).
	server.tell(events[0])
	waitForEvents(t, server, adapter)
	expect(t, server, chat, []string{cardLine, "#1 not_run The next card replaces it"}, []string{"a decline" + toldOwn})
}

func TestAntigravityOwnFilesRefreshSeededFolder(t *testing.T) {
	t.Run("startup seed refreshes persisted stale Folder from project without new thread events", func(t *testing.T) {
		folderA := folderWith(t, "old.pdf")
		folderB := folderWith(t, "new.pdf")
		stateDir := t.TempDir()
		server, chat := newFakeT3(), newFakeBroker(t)
		server.folder = folderA
		server.waitsForAnswers()

		a1 := startAdapter(t, server, stateDir)
		server.tell(`thread.metadata-updated {"id":"thread:1","projectId":"project:1","runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"}}`)
		waitForThread(t, a1, "projectId recorded", func(thread t3.Thread) bool { return thread.ProjectID == "project:1" })
		eventually(t, "sequence saved", func() (saved bool) {
			a1.members[threadID].locked(func() { saved = a1.members[threadID].Sequence >= 2 })
			return saved
		})
		a1.stop()

		// While C3 is stopped, T3's project folder changes to folderB and NO new events are appended.
		server.set(func() { server.folder = folderB })

		// Restart adapter: connect() keeps persisted Folder=folderA, then watch() seeds via errSeeded -> refreshSeededFolder().
		// Follow(after) receives zero thread events, so only refreshSeededFolder() can update m.Folder to folderB.
		a2 := startAdapter(t, server, stateDir)
		m2 := a2.members[threadID]
		eventually(t, "restarted adapter is known", func() (known bool) {
			m2.locked(func() { known = m2.isKnown })
			return known
		})
		m2.locked(func() {
			if m2.Folder != folderB {
				t.Fatalf("Folder after seed = %q, want %q (refreshSeededFolder did not run)", m2.Folder, folderB)
			}
			if m2.folderStale {
				t.Fatal("folderStale = true after successful seed refresh")
			}
		})

		// Verify auto-decline uses folderB, not stale folderA.
		chat.push(message(1, "work"))
		waitForTexts(t, server, 1)
		server.tell(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply",
			map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": filepath.Join(folderA, "old.pdf")}}})...)
		waitForEvents(t, server, a2)
		eventually(t, "stale-folder file keeps permission card", func() bool { return len(chat.received()) == 1 })
		settle()
		if got := server.answers(); len(got) != 0 {
			t.Fatalf("stale-folder file auto-declined: %q", got)
		}

		server.tell(agyAsksInput("b", 20, "antigravity", "c3_t3.reply", "MCP Tool reply",
			map[string]any{"text": "hi", "media": []any{map[string]any{"kind": "file", "path": filepath.Join(folderB, "new.pdf")}}})...)
		waitForEvents(t, server, a2)
		eventually(t, "refreshed-folder file auto-declined", func() bool { return slices.Equal(server.answers(), []string{"b decline"}) })
	})

	t.Run("startup seed refreshes persisted stale Folder from worktreePath without new thread events", func(t *testing.T) {
		folderA := folderWith(t, "old.pdf")
		folderB := folderWith(t, "new.pdf")
		stateDir := t.TempDir()
		server, _ := newFakeT3(), newFakeBroker(t)
		server.folder = folderA
		server.tell(fmt.Sprintf(`thread.metadata-updated {"id":"thread:1","projectId":"project:1","worktreePath":%q,"runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"}}`, folderB))

		// Persist stale Folder=folderA at Sequence=2 (already at the latest event in server).
		store, err := openStore(stateDir)
		if err != nil {
			t.Fatal(err)
		}
		st := store.thread(threadID)
		st.Folder, st.Sequence = folderA, 2
		st.Chats = []*chatState{newChatState(routeID(alpha()))}
		if err := store.save(); err != nil {
			t.Fatal(err)
		}

		a := startAdapter(t, server, stateDir)
		m := a.members[threadID]
		eventually(t, "seeded adapter is known", func() (known bool) {
			m.locked(func() { known = m.isKnown })
			return known
		})
		m.locked(func() {
			if m.Folder != folderB {
				t.Fatalf("Folder after worktree seed = %q, want %q", m.Folder, folderB)
			}
			if m.folderStale {
				t.Fatal("folderStale = true after successful worktree seed refresh")
			}
		})
	})
}

func TestAntigravityPlainTextBoardAndMultiChatNotAutoDeclined(t *testing.T) {
	for name, tc := range map[string]struct {
		chats      []ipc.RouteRef
		askers     []string // routes that wrote into run:1
		output     string
		channel    string
		replyTo    int64
		muted      bool
		mixed      bool
		guestShare bool
		replied    bool
		runSheet   string
		want       string
	}{
		"board channel with reply_to is never auto-declined": {
			chats: []ipc.RouteRef{alpha(), board(12)}, askers: []string{"board/12"}, channel: "board:plan", replyTo: 6, want: "",
		},
		"board asker without channel and with reply_to is never auto-declined": {
			chats: []ipc.RouteRef{alpha(), board(12)}, askers: []string{"board/12"}, replyTo: 6, want: "",
		},
		"board asker without channel or reply_to is never auto-declined": {
			chats: []ipc.RouteRef{board(12)}, askers: []string{"board/12"}, want: "",
		},
		"both telegram and board asked, explicit telegram channel is not auto-declined": {
			chats: []ipc.RouteRef{alpha(), board(12)}, askers: []string{routeID(alpha()), "board/12"}, channel: "telegram", want: "",
		},
		"only telegram asked with quiet board, explicit board channel is not auto-declined": {
			chats: []ipc.RouteRef{alpha(), board(12)}, askers: []string{routeID(alpha())}, channel: "board:plan", want: "",
		},
		"only telegram asked with quiet board, plain telegram reply still auto-declines": {
			chats: []ipc.RouteRef{alpha(), board(12)}, askers: []string{routeID(alpha())}, channel: "telegram", want: whyOwn,
		},
		"telegram asked, output redirected to web, explicit telegram channel is not auto-declined": {
			chats: []ipc.RouteRef{alpha(), webChat()}, askers: []string{routeID(alpha())}, output: "web/1", channel: "telegram", want: "",
		},
		"telegram asked, output redirected to web, explicit web channel auto-declines": {
			chats: []ipc.RouteRef{alpha(), webChat()}, askers: []string{routeID(alpha())}, output: "web/1", channel: "web", want: whyOwn,
		},
		"both telegram and web asked without output redirect is not auto-declined": {
			chats: []ipc.RouteRef{alpha(), webChat()}, askers: []string{routeID(alpha()), "web/1"}, channel: "telegram", want: "",
		},
		"muted thread does not auto-decline plain text": {
			chats: []ipc.RouteRef{alpha()}, askers: []string{routeID(alpha())}, muted: true, want: "",
		},
		"mixedTurn does not auto-decline plain text": {
			chats: []ipc.RouteRef{alpha()}, askers: []string{routeID(alpha())}, mixed: true, want: "",
		},
		"shared guest turn does not auto-decline plain text": {
			chats: []ipc.RouteRef{alpha()}, askers: []string{routeID(alpha())}, guestShare: true, want: "",
		},
		"already replied on direct run is not auto-declined": {
			chats: []ipc.RouteRef{alpha()}, askers: []string{routeID(alpha())}, replied: true, runSheet: sheetReplyDirect, want: "",
		},
		"replied on asked run still auto-declines plain text": {
			chats: []ipc.RouteRef{alpha()}, askers: []string{routeID(alpha())}, replied: true, runSheet: sheetReplyAsked, want: whyOwn,
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := aMember(t)
			m.locked(func() { m.syncChats(tc.chats) })
			m.working.Wait()
			m.Output = tc.output
			m.isMuted = tc.muted
			in := map[string]any{"text": "short reply"}
			if tc.channel != "" {
				in["channel"] = tc.channel
			}
			if tc.replyTo != 0 {
				in["reply_to"] = tc.replyTo
			}
			var events []string
			if tc.mixed {
				tgMsg := messagePrefix + "1" + chatMark(routeID(alpha()))
				events = []string{
					runIs("run:0", 1, "completed", tgMsg),
					fmt.Sprintf(`message.updated {"id":%q,"runId":"run:0","createdBy":"user"}`, tgMsg),
					runIs("run:desk", 2, "completed", "typed:1"),
					`message.updated {"id":"typed:1","runId":"run:desk","createdBy":"user"}`,
					runIs("run:1", 3, "running", "agent:1"),
					`message.updated {"id":"agent:1","runId":"run:1","createdBy":"agent"}`,
				}
			} else {
				for i, route := range tc.askers {
					msgID := fmt.Sprintf("%s%d%s", messagePrefix, i+1, chatMark(route))
					if i == 0 {
						events = append(events, runIs("run:1", 1, "running", msgID))
					}
					events = append(events, fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user"}`, msgID))
				}
				if tc.guestShare {
					m.Chats[0].HasGuests = true
					events = append(events, `message.updated {"id":"typed:1","runId":"run:1","createdBy":"user"}`)
				}
			}
			events = append(events, agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", in)...)
			play(t, m.conversation, made(events...))
			if tc.mixed {
				m.startedBy["run:1"] = []string{"run:0", "run:desk"}
			}
			if tc.runSheet != "" {
				m.setRunSheet("run:1", tc.runSheet)
			}
			if tc.replied {
				m.Chats[0].Replied = "run:1"
			}
			if got := m.canDoWithout(m.items["asks:a"]); got != tc.want {
				t.Errorf("canDoWithout = %q, want %q", got, tc.want)
			}
		})
	}
}

// If C3 auto-declines a plain reply (whyOwn) in a run previously recorded as "direct", it marks
// RunSheet[run] = "asked" so the closing answer C3 just asked Antigravity to write is never
// suppressed if the user later approves a buttons/file reply in that same run.
func TestAntigravityAutoDeclineMarksDirectRunAsked(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	server.set(func() {
		server.providers = `{"instanceId":"agy","driver":"antigravity"}`
	})
	server.waitsForAnswers()
	chat.set(func() { chat.access = ipc.FullAccessKeep })
	server.tell(inT3("full-access", "agy"))
	waitForThread(t, adapter, "Antigravity on full-access", func(thread t3.Thread) bool {
		return thread.ModelSelection.InstanceID == "agy" && thread.RuntimeMode == "full-access"
	})

	chat.push(message(1, "run check"))
	waitForTexts(t, server, 1)
	msg1 := server.last()["messageId"].(string)
	server.tell(
		`provider-thread.updated {"id":"p","driver":"antigravity"}`,
		fmt.Sprintf(`run.updated {"id":"run:1","ordinal":1,"status":"running","userMessageId":%q,"providerThreadId":"p"}`, msg1),
		fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user"}`, msg1),
	)
	eventually(t, "run:1 recorded as direct", func() (ok bool) {
		adapter.members[threadID].locked(func() { ok = adapter.members[threadID].RunSheet["run:1"] == sheetReplyDirect })
		return ok
	})

	// C3 auto-declines plain reply with whyOwn -> upgrades RunSheet["run:1"] to "asked".
	server.tell(withFeedback(agyAsksInput("a", 10, "antigravity", "c3_t3.reply", "MCP Tool reply", map[string]any{"text": "hi"}))...)
	eventually(t, "plain reply auto-declined with whyOwn", func() bool {
		return slices.Contains(server.answers(), "a decline"+toldOwn)
	})
	server.tell(requestIs("a", "command", "resolved", ""))
	waitForEvents(t, server, adapter)
	for _, line := range chat.received() {
		if line != takenText {
			t.Fatalf("unexpected chat message on auto-decline: %q", line)
		}
	}
	adapter.members[threadID].locked(func() {
		if got := adapter.members[threadID].RunSheet["run:1"]; got != sheetReplyAsked {
			t.Errorf("RunSheet[run:1] after whyOwn auto-decline = %q, want %q", got, sheetReplyAsked)
		}
	})

	// User later approves a buttons reply in the same run; closing answer must still be delivered.
	if err := toolsOf(t, adapter).Replying(routeID(alpha()), true)(); err != nil {
		t.Fatal(err)
	}
	server.tell(
		says("run:1", "The full answer is 42."),
		fmt.Sprintf(`run.updated {"id":"run:1","ordinal":1,"status":"completed","userMessageId":%q,"providerThreadId":"p"}`, msg1),
	)
	waitForChat(t, chat, "The full answer is 42.")
}
