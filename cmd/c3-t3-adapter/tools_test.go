package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/capability"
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
	calls                []string
	refusal              string // the broker's answer to every tool
	onTool               func() // when a tool reached the broker, before its answer

	isDetached bool

	mu      sync.Mutex
	got     []json.RawMessage // what the broker received
	replies int               // recorded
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
			thread.mu.Unlock()
			var call ipc.ToolCallReq
			switch op, _ := ipc.PeekOp(raw); op {
			case ipc.OpAttach:
				answer, _ := json.Marshal(ipc.AttachedMsg{Op: ipc.OpAttached, OK: true, Channel: "telegram", ChatID: -100, TopicID: &topicID, Name: "c3", Group: "main",
					Routes: []ipc.RouteRef{topic}, Output: &topic})
				thread.session.DispatchAttached(answer, nil)
			case ipc.OpToolCall:
				if thread.onTool != nil {
					thread.onTool()
				}
				_ = json.Unmarshal(raw, &call)
				answer := ipc.ToolResultMsg{Op: ipc.OpToolResult, ID: call.ID, Result: map[string]any{"content": []any{map[string]any{"type": "text", "text": "done in " + id}}}}
				if thread.refusal != "" {
					answer.Result, answer.Error = nil, &ipc.ErrorPayload{Message: thread.refusal}
				}
				line, _ := json.Marshal(answer)
				thread.session.DispatchToolResult(line)
			}
		}
	}()
	return thread
}

func (t *testThread) Session() *adaptercore.Session     { return &t.session }
func (t *testThread) Conn() *ipc.Conn                   { return t.conn }
func (t *testThread) BrokerProtocol() int               { return ipc.ProtocolVersion }
func (t *testThread) Folder() string                    { return "/work" }
func (t *testThread) Turn() (isChat, isByOperator bool) { return t.isChat, t.isByOperator }
func (t *testThread) HasToolCall(_ context.Context, id, _ string) bool {
	return slices.Contains(t.calls, id)
}
func (t *testThread) Attached(context.Context, ipc.AttachedMsg) string { return "Now in Auto." }
func (t *testThread) Detached()                                        { t.isDetached = true }
func (t *testThread) Replied() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.replies++
	return nil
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
	result := (&tools{}).run(ctx, thread, tool, args)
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
	thread := newTestThread(t, "a")
	thread.isChat = false
	if text, failed := runTool(context.Background(), thread, "reply", map[string]any{"text": "hi"}); !failed || !strings.Contains(text, "answer it here") {
		t.Fatalf("reply = %q, want a refusal", text)
	}
	if got, _ := thread.seen(); len(got) != 0 {
		t.Fatalf("the broker received %s", got)
	}
	if text, failed := runTool(context.Background(), thread, "reply", map[string]any{"text": "hi", "asked_to_send": true}); failed {
		t.Fatalf("a reply that the user asked for = %q", text)
	}
	got, _ := thread.seen()
	if len(got) != 1 || strings.Contains(string(got[0]), "asked_to_send") {
		t.Fatalf("the broker received %s, want the reply without our own argument", got)
	}
}

func TestToolsOfAnUnconnectedThread(t *testing.T) {
	thread := newTestThread(t, "a").detached()
	for _, tool := range agentTools(nil) {
		if tool.Name == "attach" {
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
	if text, failed := runTool(context.Background(), thread, "detach", nil); failed || thread.session.CurrentTopicName() != "" || !thread.isDetached {
		t.Fatalf("detach = %q", text)
	}
}

func TestAttachRefusals(t *testing.T) {
	thread := newTestThread(t, "a").detached()
	for _, args := range []map[string]any{{"expr": "c3", "add": true}, {"expr": "+c3"}, {"expr": "Web"}, {"target": "web"}, {"name": "web"}, {"expr": "board:plan"}} {
		if text, failed := runTool(context.Background(), thread, "attach", args); !failed || text != oneTopicText {
			t.Errorf("attach %v = %q", args, text)
		}
	}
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
	if text, failed := runTool(context.Background(), thread, "detach", nil); !failed || text != notOperatorText || thread.isDetached {
		t.Errorf("detach = %q", text)
	}
	if got, _ := thread.seen(); len(got) != 0 {
		t.Fatalf("the broker received %s", got)
	}
}

func TestToolDescriptions(t *testing.T) {
	caps := (&testHost{}).Capabilities()
	for _, tool := range agentTools(caps) {
		if tool.Annotations.OpenWorldHint == nil || *tool.Annotations.OpenWorldHint {
			t.Errorf("%s: Codex would review every call", tool.Name)
		}
		isAdding := tool.Annotations.DestructiveHint != nil && !*tool.Annotations.DestructiveHint
		if changes := slices.Contains([]string{"edit_message", "stop_poll", "attach", "detach"}, tool.Name); isAdding == changes {
			t.Errorf("%s: destructive hint is wrong", tool.Name)
		}
		if tool.Name != "reply" {
			continue
		}
		if !strings.HasPrefix(tool.Description, chatRules) || !strings.Contains(tool.Description, capability.GuidanceFor(*caps)) {
			t.Errorf("reply's description lacks the rules or the sheet:\n%s", tool.Description)
		}
		if length := utf8.RuneCountInString(tool.Description); length > mode.MaxInstructionsRunes {
			t.Errorf("reply's description has %d characters", length)
		}
	}
}
