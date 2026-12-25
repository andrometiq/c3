package adaptertest

import (
	"context"
	"encoding/json"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/ipc"
)

// toolCases are calls, what the broker must get for each, and what the agent reads after the broker's answer. A case without an
// answer must not reach the broker.
var toolCases = []struct {
	tool, args, request, answer, text string
	failed                            bool
}{
	{tool: "topics", request: `{"op":"list_topics"}`,
		answer: `{"op":"topics_list","topics":[{"chat_id":-100,"topic_id":281,"name":"c3","group":"main"}]}`,
		text:   "known topics:\n  • main/c3 (chat -100, thread 281) — free"},
	{tool: "output", args: `{"target":"web"}`, request: `{"op":"set_output_route","target":"web"}`,
		answer: `{"op":"set_output_route_result","ok":true,"output":{"channel":"web","chat_id":42,"name":"web"}}`,
		text:   "output route → web"},
	{tool: "output", args: `{"target":"dm"}`, request: `{"op":"set_output_route","target":"dm"}`,
		answer: `{"op":"set_output_route_result","err":"not held"}`, text: "not held", failed: true},
	{tool: "retranscribe", args: `{"file_id":"voice","message_id":5}`, request: `{"op":"retranscribe","file_id":"voice","message_id":5}`,
		answer: `{"op":"retranscribe_result","text":"the words"}`, text: "the words"},
	{tool: "retranscribe", args: `{"file_id":"voice"}`, request: `{"op":"retranscribe","file_id":"voice"}`,
		answer: `{"op":"retranscribe_result","err":"no voice"}`, text: "no voice", failed: true},
	{tool: "retranscribe", args: `{"file_id":""}`, text: "retranscribe: file_id is required", failed: true},
	{tool: "react", args: `{"message_id":5,"emoji":"👍"}`, request: `{"op":"tool_call","name":"react","args":{"message_id":5,"emoji":"👍"}}`,
		answer: `{"op":"tool_result","error":{"message":"no such message"}}`, text: "no such message", failed: true},
	{tool: "detach", args: `{"target":"dm"}`, request: `{"op":"release","target":"dm"}`,
		answer: `{"op":"release_result","err":"not held"}`, text: "not held", failed: true},
	{tool: "detach", args: `{"target":"web"}`, request: `{"op":"release","target":"web"}`,
		answer: `{"op":"release_result","ok":true}`, text: "released web; no routes held"},
	{tool: "detach", request: `{"op":"release"}`, answer: `{}`, text: "detached successfully"},
}

// forwardedTools reach the broker under their own name.
var forwardedTools = []string{"reply", "react", "edit_message", "poll", "stop_poll", "download_attachment", "upload_link"}

// RunTools pins, word for word, what the tools answer that every adapter handles the same way. start is that of RunSession; errorLead
// and transcriptLead are the adapter's own words before a refusal and before a new transcript.
func RunTools(t *testing.T, server *mcp.Server, s *adaptercore.Session, start func(ctx context.Context), errorLead, transcriptLead string) {
	t.Helper()
	t.Setenv("PATH", t.TempDir()) // no broker to start after the connection ends
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	client := connect(t, ctx, server)
	check := func(tool, args, text string, failed bool) {
		t.Helper()
		var arguments map[string]any
		if args != "" {
			arguments = decode(t, args)
		}
		if failed {
			text = errorLead + text
		}
		if got, isError := callTool(t, ctx, client, tool, arguments); got != text || isError != failed {
			t.Errorf("%s %s = %q (error %v), want %q (error %v)", tool, args, got, isError, text, failed)
		}
	}

	for _, tool := range append([]string{"topics", "output", "detach"}, forwardedTools...) {
		check(tool, "", "broker reconnecting — retry "+tool+" in a moment", true)
	}
	check("retranscribe", `{"file_id":"voice"}`, "broker reconnecting — retry retranscribe in a moment", true)
	for _, tool := range append([]string{"output", "detach", "retranscribe"}, forwardedTools...) {
		_, err := client.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: "no object"})
		if err == nil || !strings.Contains(err.Error(), "invalid params: ") {
			t.Errorf("%s without an object for its arguments: %v, want invalid params", tool, err)
		}
	}

	adapterSide, brokerSide := net.Pipe()
	requests, answers, done := make(chan map[string]any, 1), make(chan string, 1), make(chan struct{})
	go func() { defer close(done); answerFrom(ctx, ipc.NewConn(brokerSide), requests, answers) }()
	t.Cleanup(func() { cancel(); _ = adapterSide.Close(); _ = brokerSide.Close(); <-done })
	conn := ipc.NewConn(adapterSide)
	s.PublishConn(conn)
	s.OpenConn(conn)
	go start(ctx)

	s.BrokerVersion.Store(int64(ipc.CompatibleProtocolMax + 1))
	for _, tool := range []string{"output", "detach"} {
		check(tool, "", tool+" refused: broker protocol is outside the state-change compatibility window; restart the CLI", true)
	}
	s.BrokerVersion.Store(int64(ipc.ProtocolVersion))

	for _, test := range toolCases {
		if test.tool == "retranscribe" && !test.failed {
			test.text = transcriptLead + test.text
		}
		if test.answer != "" {
			answers <- test.answer
		}
		check(test.tool, test.args, test.text, test.failed)
		if test.answer != "" {
			requireRequest(t, ctx, requests, test.request)
		}
		if test.text == "output route → web" {
			s.RouteMu.Lock()
			if s.OutputRoute == nil || s.OutputRoute.Channel != "web" {
				t.Errorf("the adapter's own output route is %+v, want web", s.OutputRoute)
			}
			s.RouteMu.Unlock()
		}
	}
	for _, tool := range forwardedTools {
		answers <- `{"op":"tool_result","result":{"content":[{"type":"text","text":"done"}]}}`
		check(tool, `{"any":1}`, "done", false)
		requireRequest(t, ctx, requests, `{"op":"tool_call","name":"`+tool+`","args":{"any":1}}`)
	}
}

func decode(t *testing.T, object string) (fields map[string]any) {
	t.Helper()
	if err := json.Unmarshal([]byte(object), &fields); err != nil {
		t.Fatal(err)
	}
	return fields
}

func requireRequest(t *testing.T, ctx context.Context, requests <-chan map[string]any, want string) {
	t.Helper()
	select {
	case got := <-requests:
		if delete(got, "id"); !reflect.DeepEqual(got, decode(t, want)) {
			t.Errorf("the broker got %v, want %s", got, want)
		}
	case <-ctx.Done():
		t.Fatalf("the broker did not get %s", want)
	}
}

// answerFrom plays the broker: each request gets the next answer, under its own id. A session's identity recovery finds nothing.
func answerFrom(ctx context.Context, conn *ipc.Conn, requests chan<- map[string]any, answers <-chan string) {
	for {
		raw, err := conn.ReadFrame()
		if err != nil {
			return
		}
		if op, _ := ipc.PeekOp(raw); op == ipc.OpRecoverSession {
			_ = conn.WriteJSON(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult})
			continue
		}
		var request, answer map[string]any
		_ = json.Unmarshal(raw, &request)
		select {
		case next := <-answers:
			_ = json.Unmarshal([]byte(next), &answer)
		default: // a request that no case expects
		}
		select {
		case requests <- request:
		case <-ctx.Done():
			return
		}
		if answer["op"] == nil {
			continue
		}
		if request["id"] != nil {
			answer["id"] = request["id"]
		}
		_ = conn.WriteJSON(answer)
	}
}
