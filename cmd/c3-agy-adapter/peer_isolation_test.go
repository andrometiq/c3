package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// fakeAgyProc sets up <root>/<pid> as an agy process holding the given
// presence targets and optionally owning listening TCP ports on 127.0.0.1.
func fakeAgyProc(t *testing.T, root string, pid int, presenceTargets []string, listenPorts []int) {
	t.Helper()
	fakeProc(t, root, pid, presenceTargets...)
	pidDir := filepath.Join(root, strconv.Itoa(pid))
	if err := os.WriteFile(filepath.Join(pidDir, "comm"), []byte("agy\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if len(listenPorts) == 0 {
		return
	}
	fdDir := filepath.Join(pidDir, "fd")
	netDir := filepath.Join(pidDir, "net")
	if err := os.MkdirAll(netDir, 0o755); err != nil {
		t.Fatal(err)
	}
	var sb strings.Builder
	sb.WriteString("  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n")
	for i, port := range listenPorts {
		inode := 50000 + i
		fdName := strconv.Itoa(200 + i)
		if err := os.Symlink("socket:["+strconv.Itoa(inode)+"]", filepath.Join(fdDir, fdName)); err != nil {
			t.Fatal(err)
		}
		hexPort := strings.ToUpper(strconv.FormatInt(int64(port), 16))
		for len(hexPort) < 4 {
			hexPort = "0" + hexPort
		}
		sb.WriteString("   " + strconv.Itoa(i) + ": 0100007F:" + hexPort + " 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 " + strconv.Itoa(inode) + " 1 0\n")
	}
	if err := os.WriteFile(filepath.Join(netDir, "tcp"), []byte(sb.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}

// Regression test for the multi-session identity-flapping bug: when another
// root conversation (conv-peer) executes turns inside this agy process (for
// example woken via send_message) while the parent agy process still holds
// conv-owner's exclusive presence lock, conv-peer's PreInvocation hooks,
// register calls, and direct conversation updates must NEVER flip a.convID,
// release conv-owner's topic, trigger OpRecoverSession, steal the register
// nudge, or overwrite conv-owner's push endpoint.
func TestForeignPeerInsideSameAgyCannotHijackIdentityOrPush(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("presence locks are read from /proc")
	}
	a, b, _ := newLateLearnAdapter(t)
	a.pushFn = func(context.Context, pushEndpoint, string) error { return nil }
	fakeAgyProc(t, procRoot, os.Getppid(), []string{presenceDir + "conv-owner.lock"}, []int{40001})

	// 1. Learn conv-owner and arm its route + push endpoint.
	a.updateConversationMeta("conv-owner", "/tmp/conv-owner/transcript.jsonl")
	sid, ok := b.nextRecover(t, time.Second)
	if !ok || sid != "conv-owner" {
		t.Fatalf("initial recover = (%q, %v), want conv-owner", sid, ok)
	}
	adaptertest.AnswerRecover(t, &a.Session)
	topic := int64(7001)
	route := ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &topic, Name: "owner-topic"}
	a.SetRouteState([]ipc.RouteRef{route}, &route)
	a.stampAttach(ipc.AttachReq{Op: ipc.OpAttach, Name: "owner-topic"})
	a.registerNudgePending.Store(true)

	// 2. Foreign peer PreInvocation hook must be completely ignored.
	resp, claim := a.handlePopUI(context.Background(), pushRegisterReq{
		Op:             "pop_ui",
		ConversationID: "conv-peer",
		TranscriptPath: "/tmp/conv-peer/transcript.jsonl",
		LSAddress:      "localhost:40001",
		CSRFToken:      "tok-owner",
	})
	a.settleUIClaim(claim, true)
	if !resp.OK || len(resp.Messages) != 0 || len(resp.DisplayMessages) != 0 || len(resp.SystemNotes) != 0 {
		t.Fatalf("foreign pop_ui returned payload: %+v", resp)
	}
	if a.preInvHookSeen.Load() {
		t.Fatal("foreign PreInvocation hook flipped preInvHookSeen")
	}
	if !a.registerNudgePending.Load() {
		t.Fatal("foreign PreInvocation hook consumed owner's registerNudgePending")
	}
	if a.pushArmed() {
		t.Fatal("foreign PreInvocation hook auto-armed push")
	}

	// 3. Arm owner push legitimately, then test foreign peer register rejection.
	regOwn := a.applyPushRegistration(context.Background(), pushRegisterReq{
		Op:             "register",
		LSAddress:      "localhost:40001",
		CSRFToken:      "tok-owner",
		ConversationID: "conv-owner",
	})
	if !regOwn.OK {
		t.Fatalf("owner register refused: %+v", regOwn)
	}

	regPeer := a.applyPushRegistration(context.Background(), pushRegisterReq{
		Op:             "register",
		LSAddress:      "localhost:40001",
		CSRFToken:      "tok-owner",
		ConversationID: "conv-peer",
	})
	if regPeer.OK {
		t.Fatalf("foreign peer register unexpectedly succeeded: %+v", regPeer)
	}

	// 4. Direct updateConversationMeta with foreign peer or anonymous transcript
	// must be ignored as well.
	a.updateConversationMeta("conv-peer", "/tmp/conv-peer/transcript.jsonl")
	a.updateConversationMeta("", "/tmp/anon/transcript.jsonl")

	// 5. Verify zero extra OpRecoverSession frames were emitted and owner state
	// stayed completely intact.
	if extra, ok := b.nextRecover(t, 150*time.Millisecond); ok {
		t.Fatalf("foreign peer triggered spurious recover_session for %q", extra)
	}
	a.pushMu.Lock()
	gotConv, gotTP, gotPush := a.convID, a.transcriptPath, a.push
	a.pushMu.Unlock()
	if gotConv != "conv-owner" || gotTP != "/tmp/conv-owner/transcript.jsonl" || gotPush.conversationID != "conv-owner" {
		t.Fatalf("owner state mutated by foreign peer: conv=%q tp=%q push=%+v", gotConv, gotTP, gotPush)
	}
	if !a.holdsRoute() || a.CurrentTopicName() != "owner-topic" {
		t.Fatalf("owner route disturbed by foreign peer: holds=%v topic=%q", a.holdsRoute(), a.CurrentTopicName())
	}
}

// Foreign peer MCP tool calls (e.g. reply/fetch_queue/attach from conv-peer
// executing inside conv-owner's agy process) must be refused cleanly at the
// MCP middleware boundary without switching identity or touching conv-owner's
// broker connection, whereas a subagent of conv-owner (matching
// root_conversation_id) remains allowed.
func TestMCPMiddlewareRefusesForeignPeerToolCallAndAllowsOwnerSubagent(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("presence locks are read from /proc")
	}
	a, b, _ := newLateLearnAdapter(t)
	fakeAgyProc(t, procRoot, os.Getppid(), []string{presenceDir + "conv-owner.lock"}, nil)
	a.convID = "conv-owner"
	topic := int64(7001)
	route := ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &topic, Name: "owner-topic"}
	a.SetRouteState([]ipc.RouteRef{route}, &route)

	srv := a.buildMCPServer()
	clientT, serverT := mcp.NewInMemoryTransports()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() { _ = srv.Run(ctx, serverT) }()

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "0.0.0"}, nil)
	sess, err := client.Connect(ctx, clientT, nil)
	if err != nil {
		t.Fatalf("client.Connect: %v", err)
	}
	defer sess.Close()

	// 1. Foreign peer calling `reply` must be refused locally with IsError=true.
	foreignRes, err := sess.CallTool(ctx, &mcp.CallToolParams{
		Meta:      mcp.Meta{"antigravity.google/root_conversation_id": "conv-peer", "antigravity.google/conversation_id": "conv-peer"},
		Name:      "reply",
		Arguments: map[string]any{"text": "wrong topic"},
	})
	if err != nil {
		t.Fatalf("foreign CallTool rpc err = %v", err)
	}
	if !foreignRes.IsError {
		t.Fatalf("foreign peer tool call must return IsError=true, got %+v", foreignRes)
	}
	if got := strings.Join(adaptertest.TextBlocks(t, foreignRes), "\n"); !strings.Contains(got, "refused") || !strings.Contains(got, "conv-peer") {
		t.Fatalf("foreign refusal text = %q, want clear refusal naming conv-peer", got)
	}
	// Neither OpRecoverSession nor OpToolCall should have reached the broker.
	select {
	case raw := <-b.Frames:
		t.Fatalf("foreign peer tool call sent frame to broker: %s", raw)
	case <-time.After(120 * time.Millisecond):
	}
	a.pushMu.Lock()
	gotConv := a.convID
	a.pushMu.Unlock()
	if gotConv != "conv-owner" {
		t.Fatalf("foreign peer MCP call changed a.convID to %q", gotConv)
	}

	// 2. Subagent of conv-owner (root_conversation_id == conv-owner) must NOT
	// be refused by the middleware; its call reaches the broker as normal.
	subCallDone := make(chan struct{})
	go func() {
		defer close(subCallDone)
		_, _ = sess.CallTool(ctx, &mcp.CallToolParams{
			Meta:      mcp.Meta{"antigravity.google/root_conversation_id": "conv-owner", "antigravity.google/conversation_id": "sub-123"},
			Name:      "topics",
			Arguments: map[string]any{},
		})
	}()
	select {
	case raw := <-b.Frames:
		if op, _ := ipc.PeekOp(raw); op != ipc.OpListTopics {
			t.Fatalf("subagent call sent op %q, want %q", op, ipc.OpListTopics)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("owner subagent tool call was unexpectedly blocked")
	}
	cancel()
	<-subCallDone
}

// Regression test for inherited ANTIGRAVITY_* startup env when one agy session
// spawns another (for example via tmux without unsetting ANTIGRAVITY_*):
// loadPushEndpointFromEnv, currentConversationID, applyPushRegistration,
// handlePopUI, and restoreUpgrade must reject an LS address or conversation ID
// belonging to another agy process.
func TestInheritedForeignStartupEnvAndUpgradeRestoreRejected(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("procfs ownership checks are Linux-only")
	}
	prevRoot := procRoot
	procRoot = t.TempDir()
	t.Cleanup(func() { procRoot = prevRoot })
	t.Setenv("XDG_STATE_HOME", t.TempDir())

	// Parent agy owns port 40001 and holds conv-own.lock; inherited env carries
	// another agy's port 40002 and conv-other.
	fakeAgyProc(t, procRoot, os.Getppid(), []string{presenceDir + "conv-own.lock"}, []int{40001})
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "localhost:40002")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "other-tok")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "conv-other")

	a := newAdapter()
	a.pushFn = func(context.Context, pushEndpoint, string) error { return nil }
	a.loadPushEndpointFromEnv()
	if a.pushArmed() {
		t.Fatal("loadPushEndpointFromEnv armed foreign inherited LS endpoint")
	}
	if got := a.currentConversationID(); got != "conv-own" {
		t.Fatalf("currentConversationID = %q, want conv-own from presence lock", got)
	}

	// Even before a presence lock exists, a foreign LS port in startup env must
	// not arm push or feed the stale ANTIGRAVITY_CONVERSATION_ID.
	fakeAgyProc(t, procRoot, os.Getppid(), nil, []int{40001})
	b := newAdapter()
	b.pushFn = func(context.Context, pushEndpoint, string) error { return nil }
	b.loadPushEndpointFromEnv()
	if b.pushArmed() {
		t.Fatal("loadPushEndpointFromEnv armed foreign LS port before presence lock")
	}
	if got := b.currentConversationID(); got != "" {
		t.Fatalf("currentConversationID with foreign LS env = %q, want empty", got)
	}
	if resp := b.applyPushRegistration(context.Background(), pushRegisterReq{
		Op: "register", LSAddress: "localhost:40002", CSRFToken: "other-tok", ConversationID: "conv-own",
	}); resp.OK {
		t.Fatalf("register with foreign LS port unexpectedly succeeded: %+v", resp)
	}

	// Registering the parent's own port 40001 succeeds.
	if resp := b.applyPushRegistration(context.Background(), pushRegisterReq{
		Op: "register", LSAddress: "localhost:40001", CSRFToken: "own-tok", ConversationID: "conv-own",
	}); !resp.OK {
		t.Fatalf("register with own LS port refused: %+v", resp)
	}

	// restoreUpgrade discards a foreign conversation's routes/attach AND a
	// foreign LS address so replayLastAttach cannot bind conv-own to conv-other's
	// topic, and handles state.ConvID == "" with foreign state.Push.ConversationID.
	fakeAgyProc(t, procRoot, os.Getppid(), []string{presenceDir + "conv-own.lock"}, []int{40001})
	foreignTopic := int64(7002)
	foreignRoute := ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &foreignTopic, Name: "other-topic"}
	for _, tc := range []struct {
		name   string
		convID string
	}{
		{"foreign convID", "conv-other"},
		{"empty convID with foreign push convID", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := upgradeResumeState{
				Contract: upgradeContract(),
				MCP: mcp.ServerSessionState{
					InitializeParams:  &mcp.InitializeParams{ProtocolVersion: "2025-03-26"},
					InitializedParams: &mcp.InitializedParams{},
				},
				Routes: []ipc.RouteRef{foreignRoute},
				Output: &foreignRoute,
				Attach: &ipc.AttachReq{Op: ipc.OpAttach, Name: "other-topic"},
				ConvID: tc.convID,
				Push: pushEndpointResume{
					LSAddress:      "localhost:40002",
					CSRFToken:      "other-tok",
					ConversationID: "conv-other",
				},
			}
			raw, err := json.Marshal(state)
			if err != nil {
				t.Fatal(err)
			}
			t.Setenv(upgradeResumeEnv, base64.StdEncoding.EncodeToString(raw))
			u := newAdapter()
			u.pushFn = func(context.Context, pushEndpoint, string) error { return nil }
			if _, err := u.restoreUpgrade([]string{"--mcp-resume"}); err != nil {
				t.Fatalf("restoreUpgrade: %v", err)
			}
			if u.pushArmed() {
				t.Fatal("restoreUpgrade retained foreign LS address 40002")
			}
			if u.holdsRoute() {
				t.Fatalf("restoreUpgrade kept foreign route state: topic=%q", u.CurrentTopicName())
			}
			u.RouteMu.Lock()
			gotAttach := u.LastAttach
			u.RouteMu.Unlock()
			if gotAttach != nil {
				t.Fatalf("restoreUpgrade kept foreign lastAttach: %+v", gotAttach)
			}
			u.pushMu.Lock()
			restoredConv := u.convID
			u.pushMu.Unlock()
			if restoredConv != "conv-own" {
				t.Fatalf("restoreUpgrade convID = %q, want conv-own", restoredConv)
			}

			// Next PreInvocation hook carrying the parent's real LS heals live push.
			resp, claim := u.handlePopUI(context.Background(), pushRegisterReq{
				Op: "pop_ui", ConversationID: "conv-own", LSAddress: "localhost:40001", CSRFToken: "own-tok",
			})
			u.settleUIClaim(claim, true)
			if !resp.OK || !u.pushArmed() {
				t.Fatalf("PreInvocation did not heal push after foreign LS discard: resp=%+v armed=%v", resp, u.pushArmed())
			}
			ep, _ := u.pushSnapshot()
			if ep.lsAddress != "localhost:40001" || ep.conversationID != "conv-own" {
				t.Fatalf("healed push endpoint = %+v, want localhost:40001 / conv-own", ep)
			}
		})
	}

	// If an adapter somehow holds a foreign push endpoint when PreInvocation runs
	// without LS credentials, handlePopUI must disarm it to pull-only and allow
	// the register nudge to surface instead of staying armed against the wrong LS.
	c := newAdapter()
	c.pushFn = func(context.Context, pushEndpoint, string) error { return nil }
	ownTopic := int64(7001)
	ownRoute := ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &ownTopic, Name: "own-topic"}
	c.SetRouteState([]ipc.RouteRef{ownRoute}, &ownRoute)
	c.convID = "conv-own"
	c.push = pushEndpoint{lsAddress: "localhost:40002", csrfToken: "other-tok", conversationID: "conv-own"}
	c.registerNudgePending.Store(true)

	respNoLS, claimNoLS := c.handlePopUI(context.Background(), pushRegisterReq{
		Op: "pop_ui", ConversationID: "conv-own",
	})
	c.settleUIClaim(claimNoLS, true)
	if c.pushArmed() {
		t.Fatal("handlePopUI without LS creds left foreign push endpoint armed")
	}
	if len(respNoLS.SystemNotes) != 1 || !strings.Contains(respNoLS.SystemNotes[0], "c3-agy-adapter register") {
		t.Fatalf("expected register nudge after disarming foreign LS, got %+v", respNoLS.SystemNotes)
	}
}
