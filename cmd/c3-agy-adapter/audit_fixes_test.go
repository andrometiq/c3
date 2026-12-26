package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestConversationSwitchClearsTranscriptAndRoutesAndSerializesAttach(t *testing.T) {
	origHeadless := agyAncestorCommandLines
	agyAncestorCommandLines = func() [][]string { return nil }
	t.Cleanup(func() { agyAncestorCommandLines = origHeadless })

	client, server := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	serverConn := ipc.NewConn(server)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	a := newAdapter()
	a.runCtx = ctx
	a.PublishConn(ipc.NewConn(client))
	commitHello(a, a.RawConn(), ipc.HelloAckMsg{Op: ipc.OpHelloAck})
	a.CurrentEpoch().Settle()
	a.convID = "conv-old"
	a.transcriptPath = "/tmp/old-conv/transcript.jsonl"
	a.stampAttach(ipc.AttachReq{Op: ipc.OpAttach, Name: "old-topic"})
	a.SetRouteState([]ipc.RouteRef{{Channel: "telegram", ChatID: -100, Name: "old-topic"}}, &ipc.RouteRef{Channel: "telegram", ChatID: -100, Name: "old-topic"})
	go a.brokerReader(ctx)

	type seenFrame struct {
		op ipc.Op
	}
	ops := make(chan seenFrame, 4)
	releaseRecover := make(chan struct{})
	go func() {
		for {
			raw, err := serverConn.ReadFrame()
			if err != nil {
				return
			}
			var hdr struct {
				Op ipc.Op `json:"op"`
			}
			_ = json.Unmarshal(raw, &hdr)
			ops <- seenFrame{op: hdr.Op}
			switch hdr.Op {
			case ipc.OpRecoverSession:
				<-releaseRecover
				_ = serverConn.WriteJSON(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Recovered: false})
			case ipc.OpAttach:
				_ = serverConn.WriteJSON(ipc.AttachedMsg{Op: ipc.OpAttached, OK: true, Name: "new-topic", Channel: "telegram", ChatID: -100})
			}
		}
	}()

	// Switch to conversation B with empty transcript path -> must clear old
	// transcriptPath, clear old LastAttach/routes, and block immediate toolAttach
	// until OpRecoverSession finishes.
	a.updateConversationID("conv-new")

	a.pushMu.Lock()
	gotTranscript := a.transcriptPath
	a.pushMu.Unlock()
	if gotTranscript != "" {
		t.Fatalf("stale transcriptPath survived switch: %q", gotTranscript)
	}
	a.RouteMu.Lock()
	gotAttach, gotTopic := a.LastAttach, a.AttachedTopic
	a.RouteMu.Unlock()
	if gotAttach != nil || gotTopic != "" {
		t.Fatalf("stale route state survived switch: LastAttach=%+v topic=%q", gotAttach, gotTopic)
	}

	attachDone := make(chan *mcp.CallToolResult, 1)
	go func() {
		res, err := a.toolAttach(ctx, &mcp.CallToolRequest{
			Params: &mcp.CallToolParamsRaw{Arguments: []byte(`{"name":"new-topic"}`)},
		})
		if err != nil {
			t.Errorf("toolAttach err: %v", err)
			return
		}
		attachDone <- res
	}()

	select {
	case f := <-ops:
		if f.op != ipc.OpRecoverSession {
			t.Fatalf("expected %s first, got %s", ipc.OpRecoverSession, f.op)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OpRecoverSession")
	}

	// Ensure OpAttach has NOT jumped ahead while OpRecoverSession is still pending.
	select {
	case f := <-ops:
		t.Fatalf("OpAttach raced ahead of OpRecoverSession: %s", f.op)
	case <-time.After(80 * time.Millisecond):
	}

	close(releaseRecover)

	select {
	case f := <-ops:
		if f.op != ipc.OpAttach {
			t.Fatalf("expected %s second, got %s", ipc.OpAttach, f.op)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OpAttach")
	}

	select {
	case res := <-attachDone:
		if res.IsError {
			t.Fatalf("unexpected attach error: %+v", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("toolAttach did not return")
	}
}

func TestApplyPushRegistrationSwitchClearsStaleTranscript(t *testing.T) {
	a := newAdapter()
	a.pushFn = func(context.Context, pushEndpoint, string) error { return nil }
	a.convID = "conv-1"
	a.transcriptPath = "/tmp/conv-1/transcript.jsonl"
	a.stampAttach(ipc.AttachReq{Op: ipc.OpAttach, Name: "topic-a"})

	resp := a.applyPushRegistration(context.Background(), pushRegisterReq{
		Op:             "register",
		LSAddress:      "127.0.0.1:46323",
		CSRFToken:      "tok",
		ConversationID: "conv-2",
	})
	if !resp.OK {
		t.Fatalf("register failed: %+v", resp)
	}
	a.pushMu.Lock()
	tp := a.transcriptPath
	a.pushMu.Unlock()
	if tp != "" {
		t.Fatalf("expected stale transcriptPath cleared on conv switch via register, got %q", tp)
	}
	a.RouteMu.Lock()
	la := a.LastAttach
	a.RouteMu.Unlock()
	if la != nil {
		t.Fatalf("expected stale LastAttach cleared on conv switch via register, got %+v", la)
	}
}

func TestPollDeliveryFetchUpgradeRehellosOnce(t *testing.T) {
	client, server := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	go func() {
		sc := ipc.NewConn(server)
		_, _ = sc.ReadFrame()
		_ = sc.WriteJSON(ipc.HelloAckMsg{
			Op:       ipc.OpHelloAck,
			Delivery: &ipc.DeliveryAcceptance{Version: 1, Modes: []string{"channel"}},
		})
		_, _ = sc.ReadFrame() // initial OpDeliveryReport
	}()

	a := newAdapter()
	a.mcpReady.Store(true)
	a.PublishConn(ipc.NewConn(client))
	if err := a.hello(); err != nil {
		t.Fatalf("hello: %v", err)
	}
	if !a.deliveryAccepted.Load() || a.fetchReceiptAccepted() {
		t.Fatalf("expected channel-only before transcript appears: accepted=%v fetch=%v",
			a.deliveryAccepted.Load(), a.fetchReceiptAccepted())
	}

	// Transcript file appears later (as happens after PreInvocation / register).
	tpath := filepath.Join(t.TempDir(), "transcript_full.jsonl")
	if err := os.WriteFile(tpath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	a.pushMu.Lock()
	a.transcriptPath = tpath
	a.pushMu.Unlock()

	a.pollDeliveryFetchUpgrade()

	// Closing client unblocks reads on server -> verifies idle re-hello fired once.
	_ = server.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	buf := make([]byte, 1)
	if _, err := server.Read(buf); err == nil {
		t.Fatal("expected broker connection to be closed for fetch_receipt re-hello")
	}

	// Subsequent poll must not loop.
	a.deliveryMu.Lock()
	offered := a.deliveryOfferedFetch
	a.deliveryMu.Unlock()
	if !offered {
		t.Fatal("expected deliveryOfferedFetch=true after triggering re-hello")
	}
}

func TestReportDeliveryFactsDoesNotCacheFailedWrite(t *testing.T) {
	client, server := net.Pipe()
	_ = client.Close()
	_ = server.Close()

	a := newAdapter()
	a.deliveryAccepted.Store(true)
	a.PublishConn(ipc.NewConn(client))
	commitHello(a, a.RawConn(), ipc.HelloAckMsg{Op: ipc.OpHelloAck})

	if a.reportDeliveryFacts() {
		t.Fatal("expected reportDeliveryFacts to return false on closed connection")
	}
	a.deliveryMu.Lock()
	cached := a.deliveryLastFactsConn
	a.deliveryMu.Unlock()
	if cached != nil {
		t.Fatal("expected deliveryLastFactsConn to remain nil after failed write")
	}
}

// shortSocketTempDir returns a short temp dir so Unix socket paths stay well
// below Linux (107 bytes) and macOS (103 bytes) sockaddr_un.sun_path limits
// even when test names are long and host PIDs have 7+ digits.
func shortSocketTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "c3u-")
	if err != nil {
		dir, err = os.MkdirTemp("", "c3u-")
		if err != nil {
			t.Fatalf("mkdirtemp: %v", err)
		}
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestTryUpgradeRestartsPushServerOnExecError(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("self-exec is Unix-only")
	}
	t.Setenv("XDG_RUNTIME_DIR", shortSocketTempDir(t))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	a := newAdapter()
	a.runCtx = ctx
	a.startPushServer(ctx)
	a.pushMu.Lock()
	hadLn := a.pushLn != nil
	a.pushMu.Unlock()
	if !hadLn {
		t.Fatal("expected push server to start")
	}

	wire := newUpgradeTestWire(t)
	a.upgrade.wire = wire
	a.upgrade.read = func(string) (buildidentity.Installed, error) {
		return buildidentity.Installed{Build: "new-build", Contract: upgradeContract()}, nil
	}
	a.upgrade.exec = func(string, []string, []string) error {
		return errors.New("simulated exec failure")
	}

	reason := a.tryUpgrade(&ipc.UpgradeHint{Path: "/bin/c3-agy-adapter", Build: "new-build"})
	if reason == "" {
		t.Fatal("expected tryUpgrade to return failure reason")
	}
	a.pushMu.Lock()
	restarted := a.pushLn != nil
	a.pushMu.Unlock()
	if !restarted {
		t.Fatal("expected push control server to be restarted after failed exec")
	}
}

func TestTryUpgradePushControlGuard(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("self-exec is Unix-only")
	}
	t.Setenv("XDG_RUNTIME_DIR", shortSocketTempDir(t))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	a := newAdapter()
	a.runCtx = ctx
	a.startPushServer(ctx)
	a.pushMu.Lock()
	if a.pushLn == nil {
		a.pushMu.Unlock()
		t.Fatal("expected push server to start")
	}
	a.convID = "conv-snap"
	a.push = pushEndpoint{
		lsAddress:      "127.0.0.1:46323",
		csrfToken:      "tok-snap",
		conversationID: "conv-snap",
	}
	a.pushMu.Unlock()

	wire := newUpgradeTestWire(t)
	a.upgrade.wire = wire
	a.upgrade.read = func(string) (buildidentity.Installed, error) {
		return buildidentity.Installed{Build: "new-build", Contract: upgradeContract()}, nil
	}
	var sawClosedListener bool
	a.upgrade.exec = func(_ string, _ []string, _ []string) error {
		a.pushMu.Lock()
		sawClosedListener = a.pushLn == nil && a.pushAcceptDone == nil
		a.pushMu.Unlock()
		return nil
	}

	// Simulate an in-flight push control request (`register` or `pop_ui`).
	a.pushActive.Add(1)
	if reason := a.tryUpgrade(&ipc.UpgradeHint{Path: "/bin/c3-agy-adapter", Build: "new-build"}); reason != "push control request in flight" {
		t.Fatalf("expected push control refusal, got %q", reason)
	}
	a.pushMu.Lock()
	stillListening := a.pushLn != nil
	a.pushMu.Unlock()
	if !stillListening {
		t.Fatal("expected push server to stay open when refused early")
	}
	a.pushActive.Add(-1)

	if reason := a.tryUpgrade(&ipc.UpgradeHint{Path: "/bin/c3-agy-adapter", Build: "new-build"}); reason != "" {
		t.Fatalf("tryUpgrade failed after push control drained: %q", reason)
	}
	if !sawClosedListener {
		t.Fatal("expected push control listener closed before exec/snapshot")
	}
}

func newUpgradeTestWire(t *testing.T) *upgradeTransport {
	t.Helper()
	return &upgradeTransport{
		state: mcp.ServerSessionState{
			InitializeParams:  &mcp.InitializeParams{ProtocolVersion: "2025-03-26"},
			InitializedParams: &mcp.InitializedParams{},
		},
	}
}
