package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel/telegram"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mode"
)

type testHost struct {
	server  int
	err     error
	threads map[string]*testThread
}

func (h *testHost) T3Process(context.Context, []int) (int, error) { return h.server, h.err }

func (h *testHost) Capabilities() *c3types.Capabilities {
	caps := (&telegram.Channel{}).Capabilities()
	return &caps
}

func (h *testHost) Thread(_ context.Context, id string) (agentThread, error) {
	if thread := h.threads[id]; thread != nil {
		return thread, nil
	}
	return nil, errors.New("no such thread")
}

// testThread is a thread in a chat turn of a person, connected to the topic "c3", with a broker that accepts everything.
type testThread struct {
	id                   string
	session              adaptercore.Session
	conn                 *ipc.Conn
	isChat, isByOperator bool
	isIdle               bool
	isSilent             bool              // T3 doesn't give its agent the id, or that isn't known
	running              map[string]string // its tool calls, by id
	refusal              string            // the broker's answer to every tool
	proposal             *ipc.Proposal     // the broker's answer to an attach, if it isn't a yes
	onTool               func()            // when a call reached the broker, before its answer

	mu      sync.Mutex
	got     []json.RawMessage // what the broker received
	replies int               // recorded
	tools   []string          // what the calls say of the tools that the agent has, and from which process
}

func newTestThread(t *testing.T, id string) *testThread {
	t.Helper()
	near, far := net.Pipe()
	t.Cleanup(func() { _ = near.Close(); _ = far.Close() })
	thread := &testThread{id: id, session: adaptercore.NewSession("test"), conn: ipc.NewConn(near), isChat: true, isByOperator: true}
	topicID := int64(7)
	topic := ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &topicID, Name: "c3", Group: "main"}
	thread.session.SetRouteState([]ipc.RouteRef{topic}, &topic)
	go func() {
		broker := ipc.NewConn(far)
		for {
			raw, err := broker.ReadFrame()
			if err != nil {
				return
			}
			raw = slices.Clone(raw)
			thread.mu.Lock()
			thread.got = append(thread.got, raw)
			onTool, refusal := thread.onTool, thread.refusal
			thread.mu.Unlock()
			var call ipc.ToolCallReq
			switch op, _ := ipc.PeekOp(raw); op {
			case ipc.OpAttach:
				if onTool != nil {
					onTool()
				}
				if thread.proposal != nil {
					answer, _ := json.Marshal(ipc.AttachedMsg{Op: ipc.OpAttached, NeedsConfirmation: true, Proposal: thread.proposal})
					thread.session.DispatchAttached(answer, nil)
					continue
				}
				answer, _ := json.Marshal(ipc.AttachedMsg{Op: ipc.OpAttached, OK: true, Channel: "telegram", ChatID: -100, TopicID: &topicID, Name: "c3", Group: "main",
					Routes: []ipc.RouteRef{topic}, Output: &topic})
				thread.session.DispatchAttached(answer, nil)
			case ipc.OpRelease:
				answer, _ := json.Marshal(ipc.ReleaseResp{Op: ipc.OpReleaseResult, OK: true})
				thread.session.DispatchReleaseResult(answer, nil)
			case ipc.OpAskRegister:
				if onTool != nil {
					onTool()
				}
				var question ipc.AskRegisterReq
				_ = json.Unmarshal(raw, &question)
				shown, _ := json.Marshal(ipc.AskRegisteredMsg{Op: ipc.OpAskRegistered, AskID: question.AskID, OK: true})
				thread.session.DispatchAskRegistered(shown)
				answer, _ := json.Marshal(ipc.AskResultMsg{Op: ipc.OpAskResult, AskID: question.AskID, Answer: ipc.AskAnswer{Selected: question.Options}})
				thread.session.DispatchAskResult(answer)
			case ipc.OpListTopics:
				list, _ := json.Marshal(ipc.TopicsListMsg{Op: ipc.OpTopicsList, Topics: []ipc.TopicEntry{{ChatID: -100, TopicID: 281, Name: "plans", Group: "main"}}})
				thread.session.DispatchTopicsList(list)
			case ipc.OpRetranscribe:
				var asked ipc.RetranscribeReq
				_ = json.Unmarshal(raw, &asked)
				answer, _ := json.Marshal(ipc.RetranscribeResp{Op: ipc.OpRetranscribeResult, ID: asked.ID, Text: "the words of " + asked.FileID})
				thread.session.DispatchRetranscribeResult(answer)
			case ipc.OpToolCall:
				if onTool != nil {
					onTool()
				}
				_ = json.Unmarshal(raw, &call)
				answer := ipc.ToolResultMsg{Op: ipc.OpToolResult, ID: call.ID, Result: map[string]any{"content": []any{map[string]any{"type": "text", "text": "done in " + id}}}}
				if refusal != "" {
					answer.Result, answer.Error = nil, &ipc.ErrorPayload{Message: refusal}
				}
				line, _ := json.Marshal(answer)
				thread.session.DispatchToolResult(line)
			}
		}
	}()
	return thread
}

func (t *testThread) Session() *adaptercore.Session { return &t.session }
func (t *testThread) Conn() *ipc.Conn               { return t.conn }
func (t *testThread) BrokerProtocol() int           { return ipc.ProtocolVersion }
func (t *testThread) Folder() string                { return "/work" }
func (t *testThread) Talk() talk {
	now := talk{IsByOperator: t.isByOperator, IsTyped: !t.isChat}
	t.session.RouteMu.Lock()
	defer t.session.RouteMu.Unlock()
	for _, route := range t.session.Routes {
		now.Chats = append(now.Chats, talker{chatState: &chatState{Route: routeID(route), Name: route.Name}, IsAsking: t.isChat, IsOpen: t.isChat})
	}
	return now
}
func (t *testThread) IsRunning(context.Context) bool { return !t.isIdle }
func (t *testThread) IsAgentGivenID() bool           { return !t.isSilent }
func (t *testThread) HasToolCall(_ context.Context, id, tool string) bool {
	return tool != "" && t.running[id] == tool
}
func (t *testThread) Attached(context.Context, ipc.AttachedMsg) string { return "Now in Auto." }
func (t *testThread) SetOutput(string) error                           { return nil }
func (t *testThread) NoteTools(hash string, pid int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.tools = append(t.tools, fmt.Sprint(hash, " ", pid))
}
func (t *testThread) DiscardHookReply() {}
func (t *testThread) Replying(_ string, hasText bool) func() error {
	return func() error {
		if !hasText {
			return nil
		}
		t.mu.Lock()
		defer t.mu.Unlock()
		t.replies++
		return nil
	}
}

// seen returns what the broker received and how many replies were recorded.
func (t *testThread) seen() ([]json.RawMessage, int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.got), t.replies
}

func (t *testThread) detached() *testThread {
	t.session.SetRouteState(nil, nil)
	return t
}

func runTool(ctx context.Context, thread *testThread, tool string, args map[string]any) (text string, isError bool) {
	result := run(ctx, thread, tool, args)
	return result.Content[0].(*mcp.TextContent).Text, result.IsError
}

func TestReplyIsRecordedBeforeItsResult(t *testing.T) {
	thread := newTestThread(t, "a")
	if text, failed := runTool(context.Background(), thread, "reply", map[string]any{"text": "hi"}); failed || text != "done in a" {
		t.Fatalf("reply = %q", text)
	}
	if _, replies := thread.seen(); replies != 1 {
		t.Fatalf("%d replies recorded when the agent got the result, want 1", replies)
	}
}

func TestMediaOnlyReplyDoesNotRecordTextReplyExceptOnBoard(t *testing.T) {
	thread := newTestThread(t, "a")
	if _, failed := runTool(context.Background(), thread, "reply", map[string]any{"text": "   ", "media": []any{map[string]any{"path": "/tmp/a.pdf"}}}); failed {
		t.Fatal("media-only Telegram reply failed")
	}
	if _, replies := thread.seen(); replies != 0 {
		t.Fatalf("media-only Telegram reply recorded %d replies, want 0", replies)
	}
	if _, failed := runTool(context.Background(), thread, "reply", map[string]any{"text": "", "media": []any{map[string]any{"path": "/tmp/a.pdf", "caption": "   "}}}); failed {
		t.Fatal("whitespace-caption media reply failed")
	}
	if _, replies := thread.seen(); replies != 0 {
		t.Fatalf("whitespace-caption media reply recorded %d replies, want 0", replies)
	}
	if _, failed := runTool(context.Background(), thread, "reply", map[string]any{"text": "", "media": []any{map[string]any{"path": "/tmp/a.png", "caption": "Here is the chart."}}}); failed {
		t.Fatal("captioned media reply failed")
	}
	if _, replies := thread.seen(); replies != 1 {
		t.Fatalf("captioned media reply recorded %d replies, want 1", replies)
	}

	boardThread := newTestThread(t, "b")
	b := board(12)
	boardThread.session.SetRouteState([]ipc.RouteRef{b}, &b)
	if _, failed := runTool(context.Background(), boardThread, "reply", map[string]any{"text": "", "media": []any{map[string]any{"path": "/tmp/page.html"}}}); failed {
		t.Fatal("board page publish reply failed")
	}
	if _, replies := boardThread.seen(); replies != 1 {
		t.Fatalf("board page publish recorded %d replies, want 1", replies)
	}
}

func TestOnlyAReplyThatWentOutCounts(t *testing.T) {
	thread := newTestThread(t, "a")
	for tool, args := range map[string]map[string]any{
		"react": {"message_id": 1.0, "emoji": "👍"}, "edit_message": {"message_id": 1.0, "text": "x"}, "poll": {"question": "?"},
		"ask": {"question": "?"}, // refused, for want of options
	} {
		runTool(context.Background(), thread, tool, args)
	}
	thread.refusal = "too long"
	if text, failed := runTool(context.Background(), thread, "reply", map[string]any{"text": "hi"}); !failed || !strings.Contains(text, "too long") {
		t.Fatalf("a refused reply = %q", text)
	}
	if _, replies := thread.seen(); replies != 0 {
		t.Fatalf("%d replies recorded, want none", replies)
	}
}

func TestReplyIsRecordedWhenTheAgentStopsWaiting(t *testing.T) {
	thread := newTestThread(t, "a")
	ctx, cancel := context.WithCancel(context.Background())
	thread.onTool = cancel
	runTool(ctx, thread, "reply", map[string]any{"text": "hi"})
	if _, replies := thread.seen(); replies != 1 {
		t.Fatalf("%d replies recorded, want 1", replies)
	}
}

func TestAMessageTypedInT3IsAnsweredThere(t *testing.T) {
	for tool, args := range map[string]map[string]any{
		"reply": {"text": "hi"}, "ask": {"question": "Which?", "options": []any{"A"}}, "poll": {"question": "Which?"}, "edit_message": {"message_id": 1.0, "text": "hi"},
	} {
		thread := newTestThread(t, "a")
		thread.isChat = false
		if text, failed := runTool(context.Background(), thread, tool, args); !failed || !strings.Contains(text, "answer it here") || !strings.Contains(text, "call "+tool+" again") {
			t.Fatalf("%s = %q, want a refusal", tool, text)
		}
		if got, _ := thread.seen(); len(got) != 0 {
			t.Fatalf("the broker received %s", got)
		}
		args["asked_to_send"] = true
		if text, failed := runTool(context.Background(), thread, tool, args); failed {
			t.Fatalf("%s that the user asked for = %q", tool, text)
		}
		got, _ := thread.seen()
		if len(got) != 1 || strings.Contains(string(got[0]), "asked_to_send") {
			t.Fatalf("the broker received %s, want the call without our own argument", got)
		}
	}
}

func TestToolsOfAnUnconnectedThread(t *testing.T) {
	thread := newTestThread(t, "a").detached()
	for _, tool := range agentTools(nil) {
		if tool.Name == "attach" || tool.Name == "topics" {
			continue
		}
		if text, failed := runTool(context.Background(), thread, tool.Name, map[string]any{"text": "hi", "asked_to_send": true}); !failed || text != apartText {
			t.Errorf("%s = %q", tool.Name, text)
		}
	}
	if got, _ := thread.seen(); len(got) != 0 {
		t.Fatalf("the broker received %s", got)
	}
}

func TestAttachConnectsTheThreadToOneTopic(t *testing.T) {
	thread := newTestThread(t, "a").detached()
	text, failed := runTool(context.Background(), thread, "attach", map[string]any{"expr": "c3"})
	if failed || !strings.Contains(text, "Now in Auto.") {
		t.Fatalf("attach = %q", text)
	}
	got, _ := thread.seen()
	var request ipc.AttachReq
	if len(got) != 1 || json.Unmarshal(got[0], &request) != nil || request.Expr != "c3" || request.CWD != "/work" {
		t.Fatalf("the broker received %s", got)
	}
	if last := thread.session.LastAttach; last == nil || last.Expr != "c3" {
		t.Fatalf("remembered %+v, want the topic for a reconnect", last)
	}
	if text, failed := runTool(context.Background(), thread, "detach", nil); failed || thread.session.CurrentTopicName() != "" {
		t.Fatalf("detach = %q", text)
	}
}

func TestAttachIsFinishedWhenTheAgentStopsWaiting(t *testing.T) {
	thread := newTestThread(t, "a").detached()
	ctx, cancel := context.WithCancel(context.Background())
	thread.onTool = cancel
	if text, failed := runTool(ctx, thread, "attach", map[string]any{"expr": "c3"}); failed || !strings.Contains(text, "Now in Auto.") || thread.session.LastAttach == nil {
		t.Fatalf("attach = %q; the thread holds %q and nothing prepared it", text, thread.session.CurrentTopicName())
	}
}

func TestTheListOfTopicsHasOnlyWhatWorksInT3(t *testing.T) {
	thread := newTestThread(t, "a").detached()
	thread.proposal = &ipc.Proposal{Action: "pick_topic", Suggestions: []ipc.PickSuggestion{{Kind: "create", Name: "plans"}}, HasMore: true, WebAvailable: true}
	text, _ := runTool(context.Background(), thread, "attach", nil)
	if !strings.Contains(text, `Create new topic "plans"`) || strings.Contains(text, "web") || strings.Count(text, "`topics` tool") != 1 || !strings.HasSuffix(text, moreTopicsText) {
		t.Errorf("the agent reads %q", text)
	}
}

// It is the tool of the terminals' adapters, and the list helps most before a thread has a chat. It names projects, so only
// a run that an operator began gets it.
func TestTopicsAreListedWithAndWithoutAChat(t *testing.T) {
	session := adaptercore.NewSession("test")
	standalone := session.Tools(nil)["topics"]
	at := slices.IndexFunc(agentTools(nil), func(tool *mcp.Tool) bool { return tool.Name == "topics" })
	if at < 0 || standalone == nil || asJSON(agentTools(nil)[at].InputSchema) != asJSON(standalone.InputSchema) {
		t.Fatalf("the tool isn't that of the other adapters: %v", standalone)
	}
	for name, thread := range map[string]*testThread{"with a chat": newTestThread(t, "a"), "without one": newTestThread(t, "b").detached()} {
		if text, failed := runTool(t.Context(), thread, "topics", nil); failed || !strings.Contains(text, "plans") {
			t.Errorf("%s: %q", name, text)
		}
		if got, replies := thread.seen(); len(got) != 1 || string(got[0]) != `{"op":"list_topics"}` || replies != 0 {
			t.Errorf("%s: the broker received %s", name, got)
		}
	}
	others := newTestThread(t, "c")
	others.isByOperator = false
	if text, failed := runTool(t.Context(), others, "topics", nil); !failed || text != notListedText {
		t.Errorf("another's run gets %q", text)
	}
	if got, _ := others.seen(); len(got) != 0 {
		t.Errorf("another's run asked the broker %s", got)
	}
}

func TestAttachRefusals(t *testing.T) {
	thread := newTestThread(t, "a").detached()
	thread.isByOperator = false
	if text, failed := runTool(context.Background(), thread, "attach", map[string]any{"expr": "c3"}); !failed || text != notOperatorText {
		t.Errorf("attach in another agent's run = %q", text)
	}
	if got, _ := thread.seen(); len(got) != 0 {
		t.Fatalf("the broker received %s", got)
	}
}

func TestOnlyAnOperatorsRunDisconnectsAThread(t *testing.T) {
	thread := newTestThread(t, "a")
	thread.isByOperator = false
	if text, failed := runTool(context.Background(), thread, "detach", nil); !failed || text != notOperatorText {
		t.Errorf("detach = %q", text)
	}
	if got, _ := thread.seen(); len(got) != 0 {
		t.Fatalf("the broker received %s", got)
	}
}

func TestAVoiceNoteIsTranscribedAgain(t *testing.T) {
	thread := newTestThread(t, "one")
	thread.isChat = false // it puts nothing into the chat
	if text, isError := runTool(t.Context(), thread, "retranscribe", map[string]any{"file_id": "voice:1"}); isError || text != "the words of voice:1" {
		t.Errorf("retranscribe = %q (error: %v)", text, isError)
	}
	if text, _ := runTool(t.Context(), newTestThread(t, "two").detached(), "retranscribe", map[string]any{"file_id": "voice:1"}); text != apartText {
		t.Errorf("without a chat it says %q", text)
	}
	if !slices.ContainsFunc(agentTools(nil), func(tool *mcp.Tool) bool { return tool.Name == "retranscribe" }) {
		t.Error("the agent isn't offered the tool")
	}
}

// T3 brings the questions of the agent's own tool to the chat, and what comes from there is no <channel> event.
func TestTheSheetFitsT3(t *testing.T) {
	sheet := guidance(*(&testHost{}).Capabilities())
	if strings.Contains(sheet, "NOT AskUserQuestion") || strings.Contains(sheet, "<channel>") || !strings.Contains(sheet, "or your own question tool") {
		t.Errorf("the sheet:\n%s", sheet)
	}
}

// Antigravity drops a tool whose schema has null in it, and says so only in its log.
func TestNoToolHasNullInItsSchema(t *testing.T) {
	for _, tool := range agentTools((&testHost{}).Capabilities()) {
		if text := asJSON(tool.InputSchema); strings.Contains(text, "null") {
			t.Errorf("%s: %s", tool.Name, text)
		}
	}
}

func TestToolDescriptions(t *testing.T) {
	caps := (&testHost{}).Capabilities()
	for _, tool := range agentTools(caps) {
		if isOwn := tool.Annotations.OpenWorldHint != nil && !*tool.Annotations.OpenWorldHint; isOwn == (tool.Name == "reply") {
			t.Errorf("%s: open-world hint is wrong; only a reply's files can leave the house", tool.Name)
		}
		_, isAsking := tool.InputSchema.(map[string]any)["properties"].(map[string]any)["asked_to_send"]
		if speaks := slices.Contains([]string{"reply", "ask", "poll", "edit_message"}, tool.Name); isAsking != speaks {
			t.Errorf("%s: asked_to_send offered: %v", tool.Name, isAsking)
		}
		_, hasChannel := tool.InputSchema.(map[string]any)["properties"].(map[string]any)["channel"]
		if goesToOne := slices.Contains([]string{"reply", "edit_message", "react", "poll", "stop_poll", "watch", "upload_link"}, tool.Name); hasChannel != goesToOne {
			t.Errorf("%s: channel offered: %v", tool.Name, hasChannel)
		}
		if tool.Annotations.ReadOnlyHint != (tool.Name == "topics") {
			t.Errorf("%s: read-only hint is wrong", tool.Name)
		}
		isAdding := tool.Annotations.DestructiveHint != nil && !*tool.Annotations.DestructiveHint
		if changes := slices.Contains([]string{"edit_message", "stop_poll", "watch", "attach", "detach", "output"}, tool.Name); isAdding == changes {
			t.Errorf("%s: destructive hint is wrong", tool.Name)
		}
		if tool.Name != "reply" {
			continue
		}
		if !strings.HasPrefix(tool.Description, chatRules) || !strings.Contains(tool.Description, crispForChat) || !strings.Contains(tool.Description, guidance(*caps)) {
			t.Errorf("reply's description lacks the rules, crisp protocol, or the sheet:\n%s", tool.Description)
		}
		if length := utf8.RuneCountInString(tool.Description); length > mode.MaxInstructionsRunes {
			t.Errorf("reply's description has %d characters", length)
		}
	}
}

func TestOnlyAnOperatorsRunMakesOrStopsAWatch(t *testing.T) {
	for _, test := range []struct {
		do           any
		isByOperator bool
		isDone       bool
	}{{"add", true, true}, {"stop", true, true}, {"add", false, false}, {"stop", false, false}, {"Add", false, false}, {nil, false, false}, {"list", false, true}, {"read", false, true}} {
		thread := newTestThread(t, "a")
		thread.isByOperator = test.isByOperator
		text, failed := runTool(context.Background(), thread, "watch", map[string]any{"do": test.do})
		if got, _ := thread.seen(); failed == test.isDone || len(got) == 1 != test.isDone || !test.isDone && text != notWatchingText {
			t.Errorf("%v, by an operator: %v: %q, and the broker received %s", test.do, test.isByOperator, text, got)
		} else if test.isDone && !strings.Contains(string(got[0]), `"only_route"`) {
			t.Errorf("%v could reach a chat that the thread got meanwhile: %s", test.do, got[0])
		}
	}
}
