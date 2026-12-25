package adaptertest

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/queue"
)

const (
	ownerID  = 42
	dmChatID = 7

	askLost = "ask again" // from the answer to a question that a broker restart ended
)

var errUnreachable = errors.New("the chat can't be reached")

// restartableBroker is a real broker, in this process and at the socket that adapters dial, with the topic c3, the web chat and a DM.
type restartableBroker struct {
	*broker.Broker
	server *broker.Server
	shown  chan string // the texts sent to a chat
}

// startBroker must run before the adapter connects: it points every C3 path at folders of the test's own.
func startBroker(t *testing.T) *restartableBroker {
	t.Helper()
	dir, err := os.MkdirTemp("", "c3") // a socket path has little room, too little for t.TempDir
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	t.Setenv("PATH", dir) // no c3-broker to start
	t.Setenv("C3_QUEUE_DIR", filepath.Join(dir, "queue"))
	for _, key := range []string{"XDG_RUNTIME_DIR", "LOCALAPPDATA", "XDG_CONFIG_HOME", "XDG_STATE_HOME"} {
		t.Setenv(key, dir)
	}
	b := &restartableBroker{shown: make(chan string, 16)}
	b.start(t, &mappings.MappingsFile{
		SchemaVersion: 1,
		Allowlist:     &mappings.Allowlist{Users: []int64{ownerID}},
		Channels: map[string]mappings.ChannelConfig{
			"telegram": {
				MasterUserID: ownerID, DMChatID: dmChatID, DefaultGroup: topic.Group, DebounceMS: 1,
				Groups: map[string]mappings.GroupConfig{topic.Group: {ChatID: topic.ChatID}},
				Topics: []mappings.Topic{{ChatID: topic.ChatID, TopicID: topicID, Name: topic.Name, Group: topic.Group}},
			},
			"web": {},
		},
	})
	t.Cleanup(b.stop)
	return b
}

func (b *restartableBroker) start(t *testing.T, config *mappings.MappingsFile) {
	t.Helper()
	b.Broker = broker.New(config, broker.WithInstalledAdapterLookup(func() (buildidentity.Installed, error) {
		return buildidentity.Installed{}, nil
	}))
	for _, name := range []string{"telegram", "web"} {
		if err := b.RegisterChannel(silentChannel{name, b.shown}); err != nil {
			t.Fatal(err)
		}
	}
	path, err := c3dir.SocketPath()
	if err != nil {
		t.Fatal(err)
	}
	if b.server, err = broker.Listen(path, b.Broker); err != nil {
		t.Fatal(err)
	}
}

func (b *restartableBroker) stop() {
	b.server.Stop()
	b.Shutdown()
}

// restart replaces the broker with a new one that knows only what the old one kept on disk.
func (b *restartableBroker) restart(t *testing.T) {
	t.Helper()
	config := b.Mappings()
	b.stop()
	b.start(t, config)
}

// waitForRoutes waits until one connected session holds exactly the wanted routes.
func (b *restartableBroker) waitForRoutes(t *testing.T, ctx context.Context, want ...broker.RouteKey) {
	t.Helper()
	for {
		var held []broker.RouteKey
		for _, stub := range b.Stubs.Snapshot() {
			held = append(held, stub.Routes()...)
		}
		if sameRoutes(held, want) {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the broker has %v held, want %v", held, want)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func sameRoutes(held, want []broker.RouteKey) bool {
	isHeld := map[broker.RouteKey]bool{}
	for _, route := range held {
		isHeld[route] = true
	}
	for _, route := range want {
		if !isHeld[route] {
			return false
		}
	}
	return len(held) == len(want)
}

// StartSession returns the start callback for RunRestart, RunWebRestart, and
// RunConversationRestart: it connects s, runs hello, starts read, and returns
// the built MCP server and s.
func StartSession(t *testing.T, s *adaptercore.Session, hello func() error, read func(context.Context), build func() *mcp.Server) func(context.Context) (*mcp.Server, *adaptercore.Session) {
	t.Helper()
	return func(ctx context.Context) (*mcp.Server, *adaptercore.Session) {
		if err := s.Connect(); err != nil {
			t.Fatal(err)
		}
		if err := hello(); err != nil {
			t.Fatal(err)
		}
		go read(ctx)
		return build(), s
	}
}

// RunWebRestart attaches a session to the web chat alone and restarts the broker. start connects the adapter and starts its reader.
func RunWebRestart(t *testing.T, start func(ctx context.Context) (*mcp.Server, *adaptercore.Session)) {
	t.Helper()
	b := startBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	server, _ := start(ctx)
	client := connect(t, ctx, server)
	webRoute := broker.MakeRouteKey("web", ownerID, nil)
	// The second attach names no target: the adapter then remembers the route itself instead of the words.
	for _, args := range []map[string]any{{"expr": "web"}, nil} {
		if text, failed := callTool(t, ctx, client, "attach", args); failed {
			t.Fatalf("attach failed: %s", text)
		}
	}
	b.waitForRoutes(t, ctx, webRoute)
	b.restart(t)
	b.waitForRoutes(t, ctx, webRoute)
}

// RunRestart attaches a session to the topic and the web chat and restarts the broker while it keeps a message for the topic. The
// message must reach the agent once, and both routes must come back. A question that the old broker had shown must end, for the new
// one can't bring its answer. start is that of RunWebRestart.
func RunRestart(t *testing.T, start func(ctx context.Context) (*mcp.Server, *adaptercore.Session)) {
	t.Helper()
	b := startBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	server, s := start(ctx)
	client := connect(t, ctx, server)
	call := func(name string, args map[string]any) string {
		t.Helper()
		text, failed := callTool(t, ctx, client, name, args)
		if failed {
			t.Fatalf("%s failed: %s", name, text)
		}
		return text
	}
	call("attach", map[string]any{"expr": topic.Name})
	call("attach", map[string]any{"expr": "web", "add": true})
	topicRoute, webRoute := broker.MakeRouteKey(topic.Channel, topic.ChatID, topic.TopicID), broker.MakeRouteKey("web", ownerID, nil)
	b.waitForRoutes(t, ctx, topicRoute, webRoute)
	before := b.Stubs.Snapshot()[0]

	const text = "kept while the broker restarts"
	message := &c3types.Inbound{Channel: topic.Channel, ChatID: topic.ChatID, TopicID: topic.TopicID, MessageID: 5, Text: text}
	b.Workers.Submit(topicRoute, broker.Job{Kind: broker.JobInbound, Inbound: message})
	for held := 0; held == 0; held, _ = b.Queue.Pending(queue.RouteKey{Channel: topic.Channel, ChatID: topic.ChatID, TopicID: topic.TopicID}) {
		if ctx.Err() != nil {
			t.Fatal("the broker did not keep the message")
		}
		time.Sleep(10 * time.Millisecond)
	}

	asked := make(chan string, 1)
	if hasTool(t, ctx, client, "ask") {
		go func() {
			text, _ := callTool(t, ctx, client, "ask", map[string]any{"question": "Which?", "options": []string{"A", "B"}})
			asked <- text
		}()
		for text := ""; !strings.Contains(text, "Which?"); {
			select {
			case text = <-b.shown:
			case <-ctx.Done():
				t.Fatal("the question was not shown")
			}
		}
	} else {
		asked <- askLost
	}

	b.restart(t)
	b.waitForRoutes(t, ctx, topicRoute, webRoute)
	for s.CurrentConn() == nil { // it opens to tools only after the replay
		if ctx.Err() != nil {
			t.Fatal("the new connection never opened")
		}
		time.Sleep(time.Millisecond)
	}
	if text := <-asked; !strings.Contains(text, askLost) {
		t.Errorf("the open question ended with %q, want %q", text, askLost)
	}
	if after := b.Stubs.Snapshot()[0]; after.CLI != s.Name || after.CWD != before.CWD || after.PID != before.PID {
		t.Errorf("after the restart the broker knows %s, process %d in %s; want %s, %d in %s", after.CLI, after.PID, after.CWD, s.Name, before.PID, before.CWD)
	}
	for _, want := range []int{1, 0} {
		if answer := call("fetch_queue", nil); strings.Count(answer, text) != want {
			t.Errorf("fetched %q, want the message %d times", answer, want)
		}
	}
}

// RunConversationRestart attaches a session that has a conversation id and restarts the broker: the new one must learn the id by
// itself, not at the next attach. start is that of RunWebRestart.
func RunConversationRestart(t *testing.T, start func(ctx context.Context) (*mcp.Server, *adaptercore.Session)) {
	t.Helper()
	b := startBroker(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	server, _ := start(ctx)
	if text, failed := callTool(t, ctx, connect(t, ctx, server), "attach", map[string]any{"expr": topic.Name}); failed {
		t.Fatalf("attach failed: %s", text)
	}
	conversation := b.Stubs.Snapshot()[0].StableSessionIDValue()
	if conversation == "" {
		t.Fatal("the broker never learned the conversation")
	}
	b.restart(t)
	for {
		for _, stub := range b.Stubs.Snapshot() {
			if stub.StableSessionIDValue() == conversation {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("the new broker does not know the conversation")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// silentChannel is a channel that accepts everything and passes on only the texts sent. It can't check a topic: a restart must bring
// the routes back while the chat can't be reached.
type silentChannel struct {
	name  string
	shown chan<- string
}

func (c silentChannel) Name() string                              { return c.name }
func (c silentChannel) Start(context.Context, channel.Host) error { return nil }
func (c silentChannel) Stop() error                               { return nil }
func (c silentChannel) Capabilities() c3types.Capabilities {
	return c3types.Capabilities{Channel: c.name, InlineKeyboards: true}
}
func (c silentChannel) SendReply(args c3types.ReplyArgs) (int64, error) {
	select {
	case c.shown <- args.Text:
	default:
	}
	return 1, nil
}
func (c silentChannel) SendTyping(int64, *int64) error { return nil }
func (c silentChannel) EditMessage(args c3types.EditArgs) (*c3types.EditResult, error) {
	return &c3types.EditResult{MessageID: args.MessageID}, nil
}
func (c silentChannel) React(c3types.ReactArgs) error             { return nil }
func (c silentChannel) DownloadAttachment(string) (string, error) { return "", nil }
func (c silentChannel) ValidateTopic(int64, int64) error          { return errUnreachable }
func (c silentChannel) CreateTopic(int64, string) (int64, error)  { return 1, nil }
func (c silentChannel) StopPoll(int64, int64) (*c3types.PollResult, error) {
	return &c3types.PollResult{}, nil
}
