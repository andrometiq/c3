package broker

import (
	"context"
	"encoding/json"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

type alertCaptureChannel struct {
	name string
	mu   sync.Mutex
	sent []c3types.ReplyArgs
	ch   chan c3types.ReplyArgs
}

func newAlertCaptureChannel(name string) *alertCaptureChannel {
	return &alertCaptureChannel{name: name, ch: make(chan c3types.ReplyArgs, 8)}
}

func (c *alertCaptureChannel) Name() string { return c.name }
func (c *alertCaptureChannel) Capabilities() c3types.Capabilities {
	return c3types.Capabilities{Channel: c.name}
}
func (c *alertCaptureChannel) Start(context.Context, channel.Host) error { return nil }
func (c *alertCaptureChannel) Stop() error                               { return nil }
func (c *alertCaptureChannel) SendReply(args c3types.ReplyArgs) (int64, error) {
	c.mu.Lock()
	c.sent = append(c.sent, args)
	n := int64(len(c.sent))
	c.mu.Unlock()
	c.ch <- args
	return n, nil
}
func (c *alertCaptureChannel) SendTyping(int64, *int64) error { return nil }
func (c *alertCaptureChannel) EditMessage(c3types.EditArgs) (*c3types.EditResult, error) {
	return &c3types.EditResult{}, nil
}
func (c *alertCaptureChannel) React(c3types.ReactArgs) error             { return nil }
func (c *alertCaptureChannel) DownloadAttachment(string) (string, error) { return "", nil }
func (c *alertCaptureChannel) StopPoll(int64, int64) (*c3types.PollResult, error) {
	return &c3types.PollResult{}, nil
}
func (c *alertCaptureChannel) CreateTopic(int64, string) (int64, error) { return 0, nil }
func (c *alertCaptureChannel) ValidateTopic(int64, int64) error         { return nil }

func TestHandleSessionAlert_RoutesRateLimitsAndSkipsBoards(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	b := newTestBroker(t, &mappings.MappingsFile{SchemaVersion: 1})
	defer b.Shutdown()

	chatCh := newAlertCaptureChannel("chat")
	boardCh := newAlertCaptureChannel(channel.BoardChannelName)
	b.RegisterChannel(chatCh)
	b.RegisterChannel(boardCh)

	stub := b.Stubs.Register("agy", 4242, "/work", nil)
	chatKey := RouteKey{Channel: "chat", ChatID: -1001, TopicID: 77, HasTopic: true}
	boardKey := RouteKey{Channel: channel.BoardChannelName, ChatID: 5}

	// Unconfirmed route must NOT receive alerts.
	b.Routes.Claim(chatKey, stub)
	stub.AddRoute(chatKey)
	stub.SetOutputRoute(chatKey)
	raw, _ := json.Marshal(ipc.SessionAlertMsg{
		Op:      ipc.OpSessionAlert,
		Kind:    "quota_reached",
		Message: "should be skipped while unconfirmed",
	})
	b.handleSessionAlert(stub, raw)
	select {
	case got := <-chatCh.ch:
		t.Fatalf("alert sent on unconfirmed route: %+v", got)
	case <-time.After(50 * time.Millisecond):
	}

	// Confirm both routes, make board the output route: alert must still go to
	// the confirmed non-board route and never to board.
	b.Routes.Claim(boardKey, stub)
	stub.AddRoute(boardKey)
	stub.MarkRouteConfirmed(chatKey)
	stub.MarkRouteConfirmed(boardKey)
	stub.SetOutputRoute(boardKey)

	raw, _ = json.Marshal(ipc.SessionAlertMsg{
		Op:      ipc.OpSessionAlert,
		Kind:    "quota_reached",
		Message: "⚠️ Quota reached\x1b[31m — resets in 42m.",
	})
	b.handleSessionAlert(stub, raw)
	select {
	case got := <-chatCh.ch:
		if got.ChatID != -1001 || got.TopicID == nil || *got.TopicID != 77 {
			t.Fatalf("unexpected target route: %+v", got)
		}
		if strings.ContainsRune(got.Text, '\x1b') {
			t.Fatalf("control character leaked into alert text: %q", got.Text)
		}
		if !strings.Contains(got.Text, "resets in 42m") {
			t.Fatalf("unexpected alert text: %q", got.Text)
		}
		if got.Notice != c3types.NoticeWarning {
			t.Fatalf("a session alert's notice kind = %q", got.Notice)
		}
		if !got.DisableLinkPreview {
			t.Fatal("expected DisableLinkPreview on session alert")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for session alert")
	}

	// Board channel must never receive the alert.
	select {
	case got := <-boardCh.ch:
		t.Fatalf("alert leaked onto board channel: %+v", got)
	case <-time.After(40 * time.Millisecond):
	}

	// Immediate second alert of same kind is suppressed by broker safety floor.
	b.handleSessionAlert(stub, raw)
	select {
	case got := <-chatCh.ch:
		t.Fatalf("duplicate alert bypassed broker rate-limit floor: %+v", got)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestBuildHelloAck_AdvertisesSessionAlertCapability(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	b := newTestBroker(t, &mappings.MappingsFile{SchemaVersion: 1})
	defer b.Shutdown()

	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	go b.HandleConn(c1)

	client := ipc.NewConn(c2)
	if err := client.WriteJSON(ipc.HelloMsg{
		Op:              ipc.OpHello,
		CLI:             "agy",
		PID:             9999,
		CWD:             "/work",
		Capabilities:    []string{"fetch_queue", "session_alert:1"},
		ProtocolVersion: ipc.ProtocolVersion,
	}); err != nil {
		t.Fatal(err)
	}
	raw, err := client.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var ack ipc.HelloAckMsg
	if err := json.Unmarshal(raw, &ack); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, capName := range ack.AcceptedCapabilities {
		if capName == "session_alert:1" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("hello_ack AcceptedCapabilities = %v, want session_alert:1", ack.AcceptedCapabilities)
	}
}
