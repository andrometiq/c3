//go:build linux || darwin

package main

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/queue"
)

type agyIntegrationChannel struct{}

func (*agyIntegrationChannel) Name() string                              { return "telegram" }
func (*agyIntegrationChannel) Start(context.Context, channel.Host) error { return nil }
func (*agyIntegrationChannel) Stop() error                               { return nil }
func (*agyIntegrationChannel) Capabilities() c3types.Capabilities {
	return c3types.Capabilities{Channel: "telegram"}
}
func (*agyIntegrationChannel) SendReply(c3types.ReplyArgs) (int64, error) { return 1, nil }
func (*agyIntegrationChannel) SendTyping(int64, *int64) error             { return nil }
func (*agyIntegrationChannel) EditMessage(args c3types.EditArgs) (*c3types.EditResult, error) {
	return &c3types.EditResult{MessageID: args.MessageID}, nil
}
func (*agyIntegrationChannel) React(c3types.ReactArgs) error             { return nil }
func (*agyIntegrationChannel) DownloadAttachment(string) (string, error) { return "", nil }
func (*agyIntegrationChannel) ValidateTopic(int64, int64) error          { return nil }
func (*agyIntegrationChannel) CreateTopic(int64, string) (int64, error)  { return 1, nil }
func (*agyIntegrationChannel) StopPoll(int64, int64) (*c3types.PollResult, error) {
	return &c3types.PollResult{}, nil
}

func TestAgyNegotiatedDelivery_RealBrokerEndToEnd(t *testing.T) {
	for _, k := range []string{"C3_QUEUE_DIR", "XDG_CONFIG_HOME", "XDG_STATE_HOME"} {
		t.Setenv(k, t.TempDir())
	}
	mf := &mappings.MappingsFile{
		SchemaVersion: 1,
		Channels: map[string]mappings.ChannelConfig{
			"telegram": {
				DefaultGroup: "main",
				Groups:       map[string]mappings.GroupConfig{"main": {ChatID: -100}},
				Topics:       []mappings.Topic{{ChatID: -100, TopicID: 777, Name: "dev", Group: "main"}},
				DebounceMS:   20,
			},
		},
	}
	b := broker.New(mf, broker.WithInstalledAdapterLookup(func() (buildidentity.Installed, error) {
		return buildidentity.Installed{}, nil
	}))
	t.Cleanup(b.Shutdown)
	if err := b.RegisterChannel(&agyIntegrationChannel{}); err != nil {
		t.Fatal(err)
	}

	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	go b.HandleConn(server)

	tdir := t.TempDir()
	tpath := filepath.Join(tdir, "transcript.jsonl")
	if err := os.WriteFile(tpath, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	a := newAdapter()
	a.mcpReady.Store(true)
	a.runCtx = ctx
	a.transcriptPath = tpath
	a.PublishConn(ipc.NewConn(client))

	var mu sync.Mutex
	var delivered []string
	a.pushFn = func(_ context.Context, _ pushEndpoint, text string) error {
		mu.Lock()
		delivered = append(delivered, text)
		mu.Unlock()
		f, err := os.OpenFile(tpath, os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		defer f.Close()
		line, _ := json.Marshal(agyTranscriptLine{Type: "SYSTEM_MESSAGE", Content: text})
		_, err = f.Write(append(line, '\n'))
		return err
	}

	if err := a.hello(); err != nil {
		t.Fatalf("hello err = %v", err)
	}
	if !a.deliveryAccepted.Load() {
		t.Fatal("expected broker to accept agy negotiated delivery")
	}
	go a.brokerReader(ctx)
	go a.deliverLoop(ctx)

	// Claim confirmed route for our agy stub.
	stubs := b.Stubs.Snapshot()
	if len(stubs) != 1 || stubs[0].CLI != "agy" {
		t.Fatalf("expected 1 agy stub, got %+v", stubs)
	}
	stub := stubs[0]
	topic := int64(777)
	key := broker.MakeRouteKey("telegram", -100, &topic)
	b.Routes.Claim(key, stub)
	stub.AddRoute(key)
	stub.MarkRouteConfirmed(key)
	stub.SetOutputRoute(key)
	qKey := queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &topic}

	// 1. Submit inbound BEFORE `c3-agy-adapter register` -> must stay held (pull_only).
	if !b.Workers.Submit(key, broker.Job{
		Kind: broker.JobInbound,
		Inbound: &c3types.Inbound{
			Channel:   "telegram",
			ChatID:    -100,
			TopicID:   &topic,
			MessageID: 801,
			Text:      "held until register",
			Timestamp: time.Now(),
		},
	}) {
		t.Fatal("worker refused inbound job")
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if n, _ := b.Queue.Pending(qKey); n == 1 && stub.RenderRouteFor(key).State == "pull_only" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if n, _ := b.Queue.Pending(qKey); n != 1 {
		t.Fatalf("expected 1 queued message before register, got %d", n)
	}
	if got := stub.RenderRouteFor(key); got.State != "pull_only" {
		t.Fatalf("expected pull_only before register, got %+v", got)
	}

	// 2. Register live push endpoint -> broker receives OpDeliveryReport, rearms
	// immediately, pushes via OpDeliver, receives OpAttemptResult confirmed,
	// retires row, and promotes route state to live_channel!
	reg := a.applyPushRegistration(ctx, pushRegisterReq{
		Op:             "register",
		LSAddress:      "127.0.0.1:46323",
		CSRFToken:      "tok",
		ConversationID: "conv-e2e-1",
	})
	if !reg.OK || !reg.Upgraded {
		t.Fatalf("register failed: %+v", reg)
	}

	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		n, _ := b.Queue.Pending(qKey)
		rr := stub.RenderRouteFor(key)
		if n == 0 && rr.State == "live_channel" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if n, _ := b.Queue.Pending(qKey); n != 0 {
		t.Fatalf("expected broker to retire delivered row after OpAttemptResult confirmed, pending=%d", n)
	}
	if rr := stub.RenderRouteFor(key); rr.State != "live_channel" || rr.Transport != "channel" {
		t.Fatalf("expected RenderRouteFor state=live_channel, got %+v", rr)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(delivered) != 1 || !strings.Contains(delivered[0], "held until register") {
		t.Fatalf("expected 1 delivered message, got %v", delivered)
	}
}
