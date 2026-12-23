package adaptertest

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/mappings"
)

const (
	ownerID  = 42
	dmChatID = 7
)

// restartableBroker is a real broker, in this process and at the socket that adapters dial, with the topic c3, the web chat and a DM.
type restartableBroker struct {
	*broker.Broker
	server *broker.Server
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
	b := &restartableBroker{}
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
		if err := b.RegisterChannel(silentChannel(name)); err != nil {
			t.Fatal(err)
		}
	}
	path, err := broker.SocketPath()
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

// silentChannel is a channel that accepts everything and reports nothing.
type silentChannel string

func (c silentChannel) Name() string                              { return string(c) }
func (c silentChannel) Start(context.Context, channel.Host) error { return nil }
func (c silentChannel) Stop() error                               { return nil }
func (c silentChannel) Capabilities() c3types.Capabilities {
	return c3types.Capabilities{Channel: string(c)}
}
func (c silentChannel) SendReply(c3types.ReplyArgs) (int64, error) { return 1, nil }
func (c silentChannel) SendTyping(int64, *int64) error             { return nil }
func (c silentChannel) EditMessage(args c3types.EditArgs) (*c3types.EditResult, error) {
	return &c3types.EditResult{MessageID: args.MessageID}, nil
}
func (c silentChannel) React(c3types.ReactArgs) error             { return nil }
func (c silentChannel) DownloadAttachment(string) (string, error) { return "", nil }
func (c silentChannel) ValidateTopic(int64, int64) error          { return nil }
func (c silentChannel) CreateTopic(int64, string) (int64, error)  { return 1, nil }
func (c silentChannel) StopPoll(int64, int64) (*c3types.PollResult, error) {
	return &c3types.PollResult{}, nil
}
