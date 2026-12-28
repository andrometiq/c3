// Package adaptertest checks an adapter's wiring: its real tools and its real broker reader, against a scripted broker.
package adaptertest

import (
	"context"
	"encoding/json"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/testutil"
)

var (
	topicID = int64(281)
	topic   = ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &topicID, Name: "c3", Group: "main"}
	web     = ipc.RouteRef{Channel: "web", ChatID: 42, Name: "web"}
)

// RunSession lists topics, attaches, adds a route, replies, asks (if the adapter has the tool), fetches and detaches through the
// adapter's MCP server. start runs the adapter's broker reader, which must stop when ctx ends.
func RunSession(t *testing.T, server *mcp.Server, s *adaptercore.Session, start func(ctx context.Context)) {
	t.Helper()
	t.Setenv("PATH", t.TempDir()) // no broker to start after the connection ends
	runDir := testutil.ShortTempDir(t)
	t.Setenv("XDG_RUNTIME_DIR", runDir)
	t.Setenv("LOCALAPPDATA", runDir)
	adapterSide, brokerSide := net.Pipe()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	requests := make(chan json.RawMessage, 16)
	answering := make(chan struct{})
	late := make(chan struct{})
	go func() { defer close(answering); answer(ipc.NewConn(brokerSide), requests, late) }()
	t.Cleanup(func() { cancel(); _ = adapterSide.Close(); _ = brokerSide.Close(); close(late); <-answering })
	conn := ipc.NewConn(adapterSide)
	s.PublishConn(conn)
	s.OpenConn(conn)
	s.BrokerVersion.Store(int64(ipc.ProtocolVersion))
	go start(ctx)

	client := connect(t, ctx, server)
	call := func(name string, args map[string]any) string {
		t.Helper()
		text, failed := callTool(t, ctx, client, name, args)
		if failed {
			t.Fatalf("%s failed: %s", name, text)
		}
		return text
	}
	expect := func(text string, want ...string) {
		t.Helper()
		for _, part := range want {
			if !strings.Contains(text, part) {
				t.Fatalf("tool answer lacks %q:\n%s", part, text)
			}
		}
	}
	sent := func(into any) {
		t.Helper()
		select {
		case raw := <-requests:
			if err := json.Unmarshal(raw, into); err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("the broker received nothing")
		}
	}

	call("topics", nil) // the list does not decode; the tool answers all the same
	var topics ipc.ListTopicsReq
	sent(&topics)

	expect(call("attach", map[string]any{"expr": "c3"}), "c3", "1 message(s) for topic \"c3\"")
	var attach ipc.AttachReq
	if sent(&attach); attach.Op != ipc.OpAttach || attach.Expr != "c3" {
		t.Fatalf("attach request=%+v", attach)
	}
	expect(call("attach", map[string]any{"expr": "web", "add": true}), "web")
	if sent(&attach); !attach.Add {
		t.Fatalf("second attach request=%+v, want add", attach)
	}

	if text := call("reply", map[string]any{"text": "hello", "channel": "web"}); text != "sent" {
		t.Fatalf("reply answer=%q, want the broker's text", text)
	}
	var tool ipc.ToolCallReq
	if sent(&tool); tool.Name != "reply" || tool.Args["channel"] != "web" {
		t.Fatalf("tool request=%+v", tool)
	}

	if hasTool(t, ctx, client, "ask") {
		if text := call("ask", map[string]any{"question": "Which?", "options": []string{"A", "B"}}); text != "B" {
			t.Fatalf("ask answer=%q, want the tapped option", text)
		}
		var ask ipc.AskRegisterReq
		if sent(&ask); ask.Question != "Which?" || len(ask.Options) != 2 {
			t.Fatalf("ask request=%+v", ask)
		}
	}

	// -1 is the broker's own "drain everything"; an agent may only ask for that as "all".
	expect(call("fetch_queue", map[string]any{"limit": -1}), "[web] from the web", "[telegram · c3] from the topic", "2 pending")
	var fetch ipc.FetchQueueReq
	if sent(&fetch); fetch.Limit != 3 || fetch.All {
		t.Fatalf("fetch request=%+v, want the default limit", fetch)
	}

	var take ipc.FetchTakeMsg
	if sent(&take); take.Op != ipc.OpFetchTake || len(take.Members) != 2 || take.Members[1] != (ipc.FetchReceiptMember{RecordID: "row 2", Revision: "as shown"}) {
		t.Fatalf("take=%+v, want exactly the two messages that were shown", take)
	}

	// A call that is canceled before the messages came leaves them in the queue.
	callCtx, cancelCall := context.WithCancel(ctx)
	go func() {
		_, _ = client.CallTool(callCtx, &mcp.CallToolParams{Name: "fetch_queue", Arguments: map[string]any{"limit": answeredLate}})
	}()
	sent(&fetch)
	cancelCall()
	for waiting := 1; waiting > 0; time.Sleep(time.Millisecond) {
		if ctx.Err() != nil {
			t.Fatal("the canceled fetch still waits")
		}
		s.FetchMu.Lock()
		waiting = len(s.Fetches)
		s.FetchMu.Unlock()
	}
	late <- struct{}{}
	call("fetch_queue", nil)
	var next ipc.FetchQueueReq
	if sent(&next); next.Op != ipc.OpFetchQueue || next.Ack || !next.Identities {
		t.Fatalf("after a canceled fetch came %+v, want the next fetch and no take", next)
	}
	sent(&take)

	expect(call("detach", map[string]any{"target": "web"}), "web")
	var release ipc.ReleaseReq
	if sent(&release); release.Op != ipc.OpRelease || release.Target != "web" {
		t.Fatalf("release request=%+v", release)
	}
	if text := call("fetch_queue", nil); strings.Contains(text, "[telegram · c3]") {
		t.Fatalf("one held route still tags messages with their origin:\n%s", text)
	}
	sent(&fetch)
	sent(&take)

	s.BrokerVersion.Store(int64(ipc.CompatibleProtocolMax + 1))
	if text, failed := callTool(t, ctx, client, "detach", nil); !failed || !strings.Contains(text, "compatibility window") {
		t.Fatalf("detach at an incompatible broker=%q, want a refusal", text)
	}
	if routes, last := held(s); routes != 1 || last == nil {
		t.Fatalf("a refused detach left %d routes and the replay %+v, want both kept", routes, last)
	}
	s.BrokerVersion.Store(int64(ipc.ProtocolVersion))
	call("detach", nil)
	release = ipc.ReleaseReq{}
	if sent(&release); release.Op != ipc.OpRelease || release.Target != "" {
		t.Fatalf("bare release request=%+v", release)
	}
	if routes, last := held(s); routes != 0 || last != nil {
		t.Fatalf("detach left %d routes and the replay %+v", routes, last)
	}
}

// held returns the number of held routes and the attach that a reconnect would replay.
func held(s *adaptercore.Session) (int, *ipc.AttachReq) {
	s.RouteMu.Lock()
	defer s.RouteMu.Unlock()
	return len(s.Routes), s.LastAttach
}

func connect(t *testing.T, ctx context.Context, server *mcp.Server) *mcp.ClientSession {
	t.Helper()
	clientSide, serverSide := mcp.NewInMemoryTransports()
	go func() { _ = server.Run(ctx, serverSide) }()
	host := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "0"}, nil)
	host.AddSendingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			defer context.AfterFunc(t.Context(), cancel)() // Close waits for open calls, and a failed test leaves some
			return next(ctx, method, req)
		}
	})
	client, err := host.Connect(ctx, clientSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// Tool answers calls as the tool of that name does that server serves.
func Tool(t *testing.T, server *mcp.Server, name string) mcp.ToolHandler {
	t.Helper()
	client := connect(t, t.Context(), server)
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return client.CallTool(ctx, &mcp.CallToolParams{Meta: req.Params.Meta, Name: name, Arguments: req.Params.Arguments})
	}
}

func hasTool(t *testing.T, ctx context.Context, client *mcp.ClientSession, name string) bool {
	t.Helper()
	list, err := client.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	return slices.ContainsFunc(list.Tools, func(tool *mcp.Tool) bool { return tool.Name == name })
}

// callTool returns the tool's text and whether it is a tool error.
func callTool(t *testing.T, ctx context.Context, client *mcp.ClientSession, name string, args map[string]any) (string, bool) {
	t.Helper()
	result, err := client.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	var texts []string
	for _, block := range result.Content {
		if text, ok := block.(*mcp.TextContent); ok {
			texts = append(texts, text.Text)
		}
	}
	return strings.Join(texts, "\n"), result.IsError
}

// answeredLate is the limit of a fetch that the broker answers only once it may.
const answeredLate = 7

// answer plays the broker and passes on each tool's request; a session's identity recovery finds nothing.
func answer(conn *ipc.Conn, requests chan<- json.RawMessage, late <-chan struct{}) {
	for {
		raw, err := conn.ReadFrame()
		if err != nil {
			return
		}
		var reply any
		switch op, _ := ipc.PeekOp(raw); op {
		case ipc.OpRecoverSession:
			_ = conn.WriteJSON(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult})
			continue
		case ipc.OpListTopics:
			reply = map[string]any{"op": ipc.OpTopicsList, "topics": "none"}
		case ipc.OpAttach:
			var req ipc.AttachReq
			_ = json.Unmarshal(raw, &req)
			reply = attached(req.Add)
		case ipc.OpToolCall:
			var req ipc.ToolCallReq
			_ = json.Unmarshal(raw, &req)
			reply = ipc.ToolResultMsg{Op: ipc.OpToolResult, ID: req.ID, Result: map[string]any{
				"content": []any{map[string]any{"type": "text", "text": "sent"}},
			}}
		case ipc.OpAskRegister:
			var req ipc.AskRegisterReq
			_ = json.Unmarshal(raw, &req)
			_ = conn.WriteJSON(ipc.AskRegisteredMsg{Op: ipc.OpAskRegistered, AskID: req.AskID, OK: true})
			reply = ipc.AskResultMsg{Op: ipc.OpAskResult, AskID: req.AskID, Answer: ipc.AskAnswer{Selected: req.Options[1:]}}
		case ipc.OpFetchQueue:
			var req ipc.FetchQueueReq
			_ = json.Unmarshal(raw, &req)
			reply = ipc.FetchQueueResp{Op: ipc.OpFetchQueueResult, ID: req.ID, Remaining: 2, Messages: []c3types.Inbound{
				{Channel: web.Channel, ChatID: web.ChatID, MessageID: 1, Text: "from the web"},
				{Channel: topic.Channel, ChatID: topic.ChatID, TopicID: topic.TopicID, MessageID: 2, Text: "from the topic"},
			}, Members: []ipc.FetchReceiptMember{{RecordID: "row 1", Revision: "as shown"}, {RecordID: "row 2", Revision: "as shown"}}}
			if req.Limit == answeredLate {
				requests <- append(json.RawMessage(nil), raw...)
				<-late
				_ = conn.WriteJSON(reply)
				continue
			}
		case ipc.OpFetchTake:
		case ipc.OpRelease:
			var req ipc.ReleaseReq
			_ = json.Unmarshal(raw, &req)
			if req.Target != "" {
				reply = ipc.ReleaseResp{Op: ipc.OpReleaseResult, OK: true, Routes: []ipc.RouteRef{topic}, Output: &topic}
			}
		default:
			continue
		}
		requests <- append(json.RawMessage(nil), raw...)
		if reply != nil {
			_ = conn.WriteJSON(reply)
		}
	}
}

func attached(added bool) ipc.AttachedMsg {
	msg := ipc.AttachedMsg{
		Op: ipc.OpAttached, OK: true, Channel: topic.Channel, ChatID: topic.ChatID, TopicID: topic.TopicID, Name: topic.Name, Group: topic.Group,
		Routes: []ipc.RouteRef{topic}, Output: &topic, QueuedCount: 1,
		QueuedSummary: []ipc.QueuedItem{{MessageID: 1, Sender: "@owner", Kind: "text", Preview: "held"}},
	}
	if added {
		msg = ipc.AttachedMsg{
			Op: ipc.OpAttached, OK: true, Channel: web.Channel, ChatID: web.ChatID, Name: web.Name,
			Routes: []ipc.RouteRef{topic, web}, Output: &web,
		}
	}
	return msg
}
