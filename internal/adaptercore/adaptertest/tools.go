package adaptertest

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/capability"
	"github.com/Andrometiq/c3/internal/channel/telegram"
	webchannel "github.com/Andrometiq/c3/internal/channel/web"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mode"
	"github.com/Andrometiq/c3/internal/mode/modetest"
	"github.com/Andrometiq/c3/internal/termtitle"
	"github.com/Andrometiq/c3/internal/testutil"
)

// Words are what an adapter alone says or does in the tools that all of them handle the same way.
type Words struct {
	Error      string            // before each refusal
	Transcript string            // before a new transcript
	CWD        string            // the session's folder, for the broker
	Note, Last string            // of an attach that worked: before what waits, and at the end
	Detached   string            // to a fetch that finds nothing while no route is held, if not that the queue is empty
	Refuses    map[string]string // by tool, to a broker of another protocol, which gets no request then
	Peeks      string            // more of the request for a fetch that takes nothing
	Advice     string            // of the fetch-queue prompt, after messages that were taken; empty without the prompt
	MostLimit  string            // that the prompt asks for when given 999
}

// NotAttached answers a fetch where the agent has no other sign that no topic is attached.
const NotAttached = "⟦c3 not-attached⟧ This session isn't attached to any topic, so there's nowhere to look — an empty result here means " +
	"\"not attached\", not \"no new mail\". Call `attach` (no args) to pick a topic this session used before."

// toolCases are calls, what the broker must get for each, and what the agent reads after the broker's answer. A case without an
// answer must not reach the broker. {braces} stand for the adapter's Words.
var toolCases = []struct {
	tool, args, request, answer, text string
	failed                            bool
	take                              string // what the broker must get after its answer
	title, replay                     string // of the terminal and after a reconnect, if this changes them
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
		answer: `{"op":"retranscribe_result","text":"the words"}`, text: "{transcript}the words"},
	{tool: "retranscribe", args: `{"file_id":"voice"}`, request: `{"op":"retranscribe","file_id":"voice"}`,
		answer: `{"op":"retranscribe_result","err":"no voice"}`, text: "no voice", failed: true},
	{tool: "retranscribe", args: `{"file_id":""}`, text: "retranscribe: file_id is required", failed: true},
	{tool: "react", args: `{"message_id":5,"emoji":"👍"}`, request: `{"op":"tool_call","name":"react","args":{"message_id":5,"emoji":"👍"}}`,
		answer: `{"op":"tool_result","error":{"message":"no such message"}}`, text: "no such message", failed: true},
	{tool: "detach", args: `{"target":"dm"}`, request: `{"op":"release","target":"dm"}`,
		answer: `{"op":"release_result","err":"not held"}`, text: "not held", failed: true},
	{tool: "detach", args: `{"target":"web"}`, request: `{"op":"release","target":"web"}`,
		answer: `{"op":"release_result","ok":true}`, text: "released web; no routes held"},
	{tool: "detach", request: `{"op":"release"}`, answer: `{}`, text: "detached successfully", title: "\x1b]0;\a"},

	{tool: "fetch_queue", request: `{"op":"fetch_queue","limit":3,"ack":false,"identities":true}`,
		answer: `{"op":"fetch_queue_result"}`, text: "{detached}"},
	{tool: "attach", args: `{"expr":"c3"}`, request: `{"op":"attach","cwd":"{cwd}","expr":"c3"}`,
		answer: `{"op":"attached","ok":true,` + topicJSON + `,"routes":[{` + topicJSON + `}],"output":{` + topicJSON + `},"capabilities":{"channel":"telegram"},
			"queued_count":2,"queued_summary":[{"message_id":1,"sender":"@owner","kind":"text","preview":"held"}]}`,
		text: "attached to \"c3\" (chat -100, thread 281){note}\n\n📨 2 message(s) for topic \"c3\" were held while no session was attached. " +
			"Call `fetch_queue` (limit:3 or \"all\") to retrieve them.\n  • [1] @owner text: held\n  …and 1 more{last}",
		title: "\x1b]0;c3: c3 · main\a", replay: `{"op":"attach","cwd":"{cwd}","expr":"c3"}`},
	{tool: "fetch_queue", args: `{"limit":"2","channel":"c3"}`, request: `{"op":"fetch_queue","channel":"c3","limit":2,"ack":false,"identities":true}`,
		answer: `{"op":"fetch_queue_result","messages":[` + messageJSON + `],"members":[{"record_id":"row","revision":"as shown"}],"remaining":4}`,
		text:   "one\nfrom=@owner\n\n(4 pending for topic \"c3\" — call `fetch_queue`)",
		take:   `{"op":"fetch_take","members":[{"record_id":"row","revision":"as shown"}]}`},
	{tool: "fetch_queue", args: `{"limit":"all","ack":false}`, request: `{"op":"fetch_queue","all":true,"ack":false{peeks}}`,
		answer: `{"op":"fetch_queue_result","messages":[` + messageJSON + `]}`, text: "one\nfrom=@owner"},
	{tool: "fetch_queue", args: `{"limit":999}`, request: `{"op":"fetch_queue","limit":50,"ack":false,"identities":true}`,
		answer: `{"op":"fetch_queue_result"}`, text: "c3 queue is empty"},
	{tool: "fetch_queue", request: `{"op":"fetch_queue","limit":3,"ack":false,"identities":true}`,
		answer: `{"op":"fetch_queue_result","err":"the disk is full"}`, text: "the disk is full", failed: true},

	// Without a target, the topic itself is attached again after a reconnect, not whatever is asked for then.
	{tool: "attach", request: `{"op":"attach","cwd":"{cwd}"}`,
		answer: `{"op":"attached","ok":true,` + topicJSON + `,"routes":[{` + topicJSON + `}],"output":{` + topicJSON + `}}`,
		text:   "attached to \"c3\" (chat -100, thread 281){note}{last}", title: "\x1b]0;c3: c3 · main\a",
		replay: `{"op":"attach","cwd":"{cwd}","channel":"telegram","chat_id":-100,"topic_id":281,"group":"main"}`},
	{tool: "attach", args: `{"expr":"c3"}`, request: `{"op":"attach","cwd":"{cwd}","expr":"c3"}`,
		answer: `{"op":"attached","needs_confirmation":true,"proposal":{"action":"force_steal","name":"c3","holder":{"cli":"codex","pid":7,"cwd":"/work"}}}`,
		text: "Topic \"c3\" is currently held by codex pid 7 (cwd \"/work\"). Re-invoke attach with steal=true to evict that session and take the claim. " +
			"Only do this if the user explicitly confirms."},
	{tool: "attach", args: `{"name":"new"}`, request: `{"op":"attach","cwd":"{cwd}","name":"new"}`,
		answer: `{"op":"attached","needs_confirmation":true,"proposal":{"action":"create","name":"new","group":"main"}}`,
		text: "No mapping for this directory. I'd create a new topic \"new\" in the \"main\" group. To proceed, call attach(name=\"new\", create=true). " +
			"To use an existing topic instead, call attach(topic_id=<n>)."},
	{tool: "attach", args: `{"target":"dm"}`, request: `{"op":"attach","cwd":"{cwd}","target":"dm"}`,
		answer: `{"op":"attached","err":"already held"}`, text: "attach failed: already held"},
	// The user's word to take a route holds once.
	{tool: "attach", args: `{"name":"web","add":true,"steal":true}`, request: `{"op":"attach","cwd":"{cwd}","name":"web","add":true,"steal":true}`,
		answer: `{"op":"attached","ok":true,` + webJSON + `,"routes":[{` + topicJSON + `},{` + webJSON + `}],"output":{` + webJSON + `},"capabilities":{"channel":"web"}}`,
		text:   "attached to \"web\" (on-the-go chat)\nholding: web, c3 · output: web{note}{web}{last}", title: "\x1b]0;c3: web\a",
		replay: `{"op":"attach","cwd":"{cwd}","name":"web","add":true}`},
	{tool: "fetch_queue", args: `{"ack":false}`, request: `{"op":"fetch_queue","limit":3,"ack":false{peeks}}`,
		answer: `{"op":"fetch_queue_result","messages":[` + messageJSON + `]}`, text: "[telegram] one\nfrom=@owner"},
	// A board gives the terminal no title and is not attached again.
	{tool: "attach", args: `{"expr":"+board:plan"}`, request: `{"op":"attach","cwd":"{cwd}","expr":"+board:plan"}`,
		answer: `{"op":"attached","ok":true,` + boardJSON + `,"routes":[{` + topicJSON + `},{` + boardJSON + `}],"output":{` + boardJSON + `},"capabilities":{"channel":"telegram"}}`,
		text:   "attached to \"board:plan\" (live board)\nholding: board:plan, c3 · output: board:plan{note}{last}"},
	{tool: "attach", request: `{"op":"attach","cwd":"{cwd}"}`,
		answer: `{"op":"attached","ok":true,` + boardJSON + `,"routes":[{` + topicJSON + `},{` + boardJSON + `}],"output":{` + boardJSON + `}}`,
		text:   "attached to \"board:plan\" (live board)\nholding: board:plan, c3 · output: board:plan{note}{last}"},
}

const (
	topicJSON   = `"channel":"telegram","chat_id":-100,"topic_id":281,"name":"c3","group":"main"`
	webJSON     = `"channel":"web","chat_id":42,"name":"web"`
	boardJSON   = `"channel":"board","chat_id":1,"name":"board:plan"`
	messageJSON = `{"channel":"telegram","chat_id":-100,"topic_id":281,"message_id":1,"text":"one","sender":{"username":"owner"}}`
)

// forwarded are the tools that reach the broker under their own name.
var forwarded = []string{"reply", "react", "edit_message", "poll", "stop_poll", "download_attachment", "upload_link", "watch"}

// RunTools pins, word for word, what the tools ask of the broker and answer that every adapter handles the same way. start is that
// of RunSession.
func RunTools(t *testing.T, build func() *mcp.Server, s *adaptercore.Session, start func(ctx context.Context), words Words) {
	t.Helper()
	t.Setenv("PATH", t.TempDir()) // no broker to start after the connection ends
	runDir := testutil.ShortTempDir(t)
	t.Setenv("XDG_RUNTIME_DIR", runDir)
	t.Setenv("LOCALAPPDATA", runDir)
	title := CaptureTitle(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	s.HelloAck.Capabilities = &c3types.Capabilities{Channel: "telegram"} // the instructions describe this one
	client := connect(t, ctx, build())
	check := func(tool, args, text string, failed bool) {
		t.Helper()
		var arguments map[string]any
		if args != "" {
			arguments = decode(t, args)
		}
		if failed {
			text = words.Error + text
		}
		if got, isError := callTool(t, ctx, client, tool, arguments); got != text || isError != failed {
			t.Errorf("%s %s = %q (error %v), want %q (error %v)", tool, args, got, isError, text, failed)
		}
	}

	for _, tool := range append([]string{"topics", "output", "detach"}, forwarded...) {
		check(tool, "", "broker reconnecting — retry "+tool+" in a moment", true)
	}
	check("retranscribe", `{"file_id":"voice"}`, "broker reconnecting — retry retranscribe in a moment", true)
	check("attach", "", "broker reconnecting — retry attach in a moment", true)
	check("fetch_queue", "", "broker reconnecting — retry fetch_queue in a moment — nothing was taken from the queue", true)
	check("fetch_queue", `{"ack":false}`, "broker reconnecting — retry fetch_queue in a moment", true)
	for _, tool := range append([]string{"output", "detach", "retranscribe", "attach", "fetch_queue"}, forwarded...) {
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
	fill := strings.NewReplacer("{transcript}", words.Transcript, "{cwd}", words.CWD, "{note}", words.Note, "{last}", words.Last,
		"{detached}", cmp.Or(words.Detached, "c3 queue is empty"), "{peeks}", words.Peeks,
		"{web}", capability.AttachGuidance("telegram", &c3types.Capabilities{Channel: "web"})).Replace

	s.BrokerVersion.Store(int64(ipc.CompatibleProtocolMax + 1))
	for _, tool := range []string{"output", "detach"} {
		check(tool, "", tool+" refused: broker protocol is outside the state-change compatibility window; restart the CLI", true)
	}
	for _, test := range []struct {
		tool, args, request, answer, text string
		failed                            bool
	}{
		{"attach", "", `{"op":"attach","cwd":"{cwd}"}`, `{"op":"attached","err":"too new"}`, "attach failed: too new", false},
		{"fetch_queue", "", `{"op":"fetch_queue","limit":3,"ack":false,"identities":true}`, `{"op":"fetch_queue_result","err":"too new"}`, "too new", true},
		{"fetch_queue", `{"ack":false}`, `{"op":"fetch_queue","limit":3,"ack":false{peeks}}`, `{"op":"fetch_queue_result","err":"too new"}`, "too new", true},
	} {
		if refusal := words.Refuses[test.tool]; refusal != "" && test.args == "" {
			check(test.tool, test.args, refusal, true)
			continue
		}
		answers <- test.answer
		check(test.tool, test.args, test.text, test.failed)
		requireRequest(t, ctx, requests, fill(test.request))
	}
	s.BrokerVersion.Store(int64(ipc.ProtocolVersion))

	replay := "null"
	for _, test := range toolCases {
		if test.answer != "" {
			answers <- test.answer
		}
		title.Reset()
		check(test.tool, test.args, fill(test.text), test.failed)
		if test.answer != "" {
			requireRequest(t, ctx, requests, fill(test.request))
		}
		if test.take != "" {
			requireRequest(t, ctx, requests, test.take)
		}
		if (test.tool == "attach" || test.title != "") && title.String() != test.title {
			t.Errorf("%s %s wrote the title %q, want %q", test.tool, test.args, title, test.title)
		}
		if test.replay != "" {
			replay = fill(test.replay)
		}
		s.RouteMu.Lock()
		kept, _ := json.Marshal(s.LastAttach)
		if test.text == "output route → web" && (s.OutputRoute == nil || s.OutputRoute.Channel != "web") {
			t.Errorf("the adapter's own output route is %+v, want web", s.OutputRoute)
		}
		s.RouteMu.Unlock()
		if !reflect.DeepEqual(decode(t, string(kept)), decode(t, replay)) {
			t.Errorf("%s %s leaves %s to attach again, want %s", test.tool, test.args, kept, replay)
		}
	}
	for _, tool := range forwarded {
		answers <- `{"op":"tool_result","result":{"content":[{"type":"text","text":"done"}]}}`
		check(tool, `{"any":1}`, "done", false)
		requireRequest(t, ctx, requests, `{"op":"tool_call","name":"`+tool+`","args":{"any":1}}`)
	}
	if words.Advice == "" {
		return
	}

	const takesNothing = "(peeked — still queued; run without ack=false to consume.)"
	for _, test := range []struct {
		args                          map[string]string
		request, answer, body, advice string
	}{
		{nil, `"all":true,"ack":false,"identities":true`, `"err":"the disk is full"`, "the disk is full", words.Advice},
		{map[string]string{"limit": " 2 ", "ack": "yes"}, `"limit":2,"ack":false,"identities":true`, ``, "c3 queue is empty", words.Advice},
		{map[string]string{"limit": "999", "ack": " No"}, `"limit":` + words.MostLimit + `,"ack":false` + words.Peeks, ``, "c3 queue is empty", takesNothing},
		{map[string]string{"limit": "ALL", "ack": "0"}, `"all":true,"ack":false` + words.Peeks, ``, "c3 queue is empty", takesNothing},
		{map[string]string{"limit": "0", "ack": "FALSE"}, `"all":true,"ack":false` + words.Peeks, ``, "c3 queue is empty", takesNothing},
	} {
		answers <- strings.TrimSuffix(`{"op":"fetch_queue_result",`+test.answer, ",") + "}"
		result, err := client.GetPrompt(ctx, &mcp.GetPromptParams{Name: "fetch-queue", Arguments: test.args})
		if err != nil {
			t.Fatal(err)
		}
		requireRequest(t, ctx, requests, `{"op":"fetch_queue",`+test.request+`}`)
		text, _ := result.Messages[0].Content.(*mcp.TextContent)
		if want := "📨 C3 queue (via /fetch-queue):\n\n" + test.body + "\n\n" + test.advice; text == nil || text.Text != want ||
			len(result.Messages) != 1 || result.Messages[0].Role != "user" || result.Description != "C3 queued Telegram messages" {
			t.Errorf("prompt %v = %+v with %+v, want %q", test.args, result, text, want)
		}
	}
}

// CaptureTitle collects what the adapter writes to the terminal's title.
func CaptureTitle(t *testing.T) *bytes.Buffer {
	t.Helper()
	t.Setenv("C3_NO_TERMINAL_TITLE", "")
	title := &bytes.Buffer{}
	writer, isTTY := termtitle.SetWriter(title), termtitle.SetIsTTY(func() bool { return true })
	t.Cleanup(func() { termtitle.SetWriter(writer); termtitle.SetIsTTY(isTTY) })
	return title
}

// ToolRequest builds a CallToolRequest whose Arguments are the JSON encoding of args.
func ToolRequest(t *testing.T, name string, args map[string]any) *mcp.CallToolRequest {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal args: %v", err)
	}
	return &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: name, Arguments: raw}}
}

// ResultText returns the text of result's first *mcp.TextContent block.
func ResultText(t *testing.T, result *mcp.CallToolResult) string {
	t.Helper()
	if result == nil || len(result.Content) == 0 {
		t.Fatalf("empty tool result: %+v", result)
	}
	text, ok := result.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("tool content type=%T, want *mcp.TextContent", result.Content[0])
	}
	return text.Text
}

// TextBlocks extracts the Text of every *mcp.TextContent in res.
func TextBlocks(t *testing.T, res *mcp.CallToolResult) []string {
	t.Helper()
	if res == nil {
		t.Fatal("nil CallToolResult")
	}
	var out []string
	for _, c := range res.Content {
		tc, ok := c.(*mcp.TextContent)
		if !ok {
			t.Fatalf("content block is %T, want *mcp.TextContent", c)
		}
		out = append(out, tc.Text)
	}
	return out
}

// RunMultiRouteToolSchemas checks that tools/list exposes the multi-route
// properties, keeps the reply formatting nudge, and leaves send_typing absent.
func RunMultiRouteToolSchemas(t *testing.T, server *mcp.Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	session := connect(t, ctx, server)
	list, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}

	schemas := map[string]string{}
	descriptions := map[string]string{}
	for _, tool := range list.Tools {
		raw, err := json.Marshal(tool.InputSchema)
		if err != nil {
			t.Fatal(err)
		}
		schemas[tool.Name] = string(raw)
		descriptions[tool.Name] = tool.Description
	}
	if _, ok := schemas["output"]; !ok {
		t.Fatal("tools/list missing output")
	}
	for tool, property := range map[string]string{
		"attach": "add", "detach": "target", "output": "target",
		"reply": "channel", "react": "channel", "edit_message": "channel",
		"fetch_queue": "channel",
	} {
		schema, ok := schemas[tool]
		if !ok {
			t.Errorf("tools/list missing %s", tool)
			continue
		}
		if !strings.Contains(schema, "\""+property+"\"") {
			t.Errorf("%s schema missing %q: %s", tool, property, schema)
		}
	}
	if !strings.Contains(descriptions["reply"], "whenever it makes the reply easier to read") {
		t.Errorf("reply description lost formatting nudge: %q", descriptions["reply"])
	}
	if _, ok := schemas["send_typing"]; ok {
		t.Fatal("send_typing must remain absent")
	}
}

// RunInstructionsLimit checks that build produces instructions leading with
// mode.FormatRule, with the whole protocol in them, and fitting within
// mode.MaxInstructionsRunes across all hello-ack shapes, in a 100-character
// working directory.
func RunInstructionsLimit(t *testing.T, build func(ipc.HelloAckMsg) string) {
	t.Helper()
	folder := filepath.Join(t.TempDir(), strings.Repeat("d", 100))
	if err := os.Mkdir(folder, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(folder)
	telegramCaps, webCaps := telegram.New().Capabilities(), webchannel.New().Capabilities()
	for name, ack := range map[string]ipc.HelloAckMsg{
		"connected":     {Capabilities: &telegramCaps},
		"no config":     {Capabilities: &telegramCaps, NoConfig: true},
		"no mapping":    {Capabilities: &telegramCaps, NoMapping: true},
		"web, no topic": {Capabilities: &webCaps, NoMapping: true},
	} {
		out := build(ack)
		if !strings.HasPrefix(out, mode.FormatRule) {
			t.Errorf("%s: instructions start with %.80q; want the format rule", name, out)
		}
		modetest.Check(t, modetest.Standalone, out)
		if length := utf8.RuneCountInString(out); length > mode.MaxInstructionsRunes {
			t.Errorf("%s: instructions are %d characters; want at most %d", name, length, mode.MaxInstructionsRunes)
		}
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
