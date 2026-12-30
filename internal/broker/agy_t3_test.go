package broker

import (
	"bytes"
	"encoding/json"
	"net"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/autohook"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/testutil"
)

func TestAgyT3AttachmentReadOpensForDownloadingThreadOnly(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix socket test")
	}
	isolateAgyPresenceForTest(t)
	f, downloads, dir := newAttachmentFixture(t)
	photo, _ := writeAttachment(t, dir, "AQADagy_t3_photo.jpg")
	other, _ := writeAttachment(t, dir, "AQADagy_t3_other.jpg")

	thread := f.b.Stubs.Register("t3", 4444, "/workspace", struct{}{})
	thread.Thread = "t3-thread-1"
	thread.SetStableSessionID("t3-thread-1")
	claimConfirmed(t, f.b, thread, RouteKey{Channel: "telegram", ChatID: -100, HasTopic: true, TopicID: 77})
	download(t, f, thread, downloads, photo)

	socketPath := listenAuto(t, f)
	read := func(appDataBase, threadID, path string) string {
		t.Helper()
		t.Setenv("T3CODE_THREAD_ID", threadID)
		t.Setenv("ANTIGRAVITY_APP_DATA_DIR", filepath.Join(t.TempDir(), appDataBase))
		args, _ := json.Marshal(map[string]string{"Path": path})
		var out bytes.Buffer
		autohook.RunAgyPreToolUse(strings.NewReader(`{"conversationId":"agy-conv-in-t3","cwd":"/workspace",`+
			`"toolCall":{"id":"call_r","name":"read_file","args":`+string(args)+`}}`), &out, socketPath, dir)
		return out.String()
	}

	if got := read("antigravity-acp", "t3-thread-1", photo); !strings.Contains(got, `"decision":"auto_approve"`) || !strings.Contains(got, "attachment") {
		t.Fatalf("downloading T3 thread read = %q, want attachment auto_approve", got)
	}
	if got := read("antigravity-acp", "t3-thread-1", other); got != autohook.AgyPassThroughOutput {
		t.Fatalf("undownloaded file got %q, want pass-through", got)
	}
	if got := read("antigravity-acp", "t3-thread-2", photo); got != autohook.AgyPassThroughOutput {
		t.Fatalf("other T3 thread got %q, want pass-through", got)
	}
	if got := read("antigravity-cli", "t3-thread-1", photo); got != autohook.AgyPassThroughOutput {
		t.Fatalf("standalone antigravity-cli got %q, want pass-through", got)
	}
}

func TestAgyT3Policy_C3ToolsAllowlistsAndSecurityGates(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix socket test")
	}
	isolateAgyPresenceForTest(t)
	f := newAutoFixture(t)
	// Intentionally keep AgyRelay = false: T3 policy must NOT require standalone agy_relay.
	mf := f.b.Mappings().Clone()
	mf.AutoModeApproval.Enabled = false
	mf.AutoModeApproval.AgyRelay = false
	allowRoot := t.TempDir()
	mf.AutoModeApproval.AgyAllowCommands = []string{"git push", "gh", "make"}
	mf.AutoModeApproval.AgyAllowReadRoots = []string{allowRoot}
	f.b.SetMappings(mf)

	srvPipe, cliPipe := net.Pipe()
	t.Cleanup(func() { _ = srvPipe.Close(); _ = cliPipe.Close() })
	srvConn, cliConn := ipc.NewConn(srvPipe), ipc.NewConn(cliPipe)

	threadRoute := RouteKey{Channel: "telegram", ChatID: -100, HasTopic: true, TopicID: 88}
	thread := f.b.Stubs.Register("t3", 5555, "/workspace", srvConn)
	thread.Thread = "thread-policy-1"
	thread.SetStableSessionID("thread-policy-1")
	thread.canT3Policy.Store(true)

	sock := listenAuto(t, f)
	ws := t.TempDir()
	t.Setenv("T3CODE_THREAD_ID", "thread-policy-1")
	t.Setenv("ANTIGRAVITY_APP_DATA_DIR", "")
	t.Setenv("GEMINI_HOME", t.TempDir())
	t.Setenv("PLUGIN_ROOT", "")

	runHook := func(toolName string, args string) string {
		t.Helper()
		var out bytes.Buffer
		stdin := `{"conversationId":"conv-1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"call_1","name":"` + toolName + `","args":` + args + `}}`
		autohook.RunAgyT3PreToolUse(strings.NewReader(stdin), &out, sock)
		return out.String()
	}

	allowedFile := filepath.Join(allowRoot, "info.txt")
	readArgs, _ := json.Marshal(map[string]string{"Path": allowedFile})
	gitPush := `{"CommandLine":"git push origin master","BypassSandbox":true}`

	// 0. Unconfirmed/unattached route must fail closed for BOTH c3_t3 tools and allowlists (I6).
	thread.t3AgyPolicy.Store(true)
	mfEnabled := f.b.Mappings().Clone()
	mfEnabled.AutoModeApproval.Enabled = true
	f.b.SetMappings(mfEnabled)
	if got := runHook("call_mcp_tool", `{"ServerName":"c3_t3","ToolName":"react","Arguments":{"message_id":1,"emoji":"👍"}}`); got != autohook.AgyPassThroughOutput {
		t.Fatalf("unattached c3_t3 react got %q, want pass-through", got)
	}
	if got := runHook("read_file", string(readArgs)); got != autohook.AgyPassThroughOutput {
		t.Fatalf("unattached allowlisted read got %q, want pass-through", got)
	}
	thread.t3AgyPolicy.Store(false)
	f.b.SetMappings(mf)

	// Confirm the route on the stub.
	claimConfirmed(t, f.b, thread, threadRoute)

	// Drain stub frames (OpT3PolicyAck and OpT3HookReply) asynchronously.
	stubFrames := make(chan []byte, 16)
	go func() {
		for {
			frame, err := cliConn.ReadFrame()
			if err != nil {
				return
			}
			stubFrames <- frame
		}
	}()

	// 1. Non-media c3_t3 tools auto-approve even with auto_mode_approval.enabled == false and t3AgyPolicy == false.
	if got := runHook("call_mcp_tool", `{"ServerName":"c3_t3","ToolName":"react","Arguments":{"message_id":1,"emoji":"👍"}}`); !strings.Contains(got, `"decision":"auto_approve"`) {
		t.Fatalf("c3_t3 react got %q, want auto_approve", got)
	}
	if got := runHook("call_mcp_tool", `{"ServerName":"c3_t3","ToolName":"reply","Arguments":{"text":"done"}}`); !strings.Contains(got, `"decision":"auto_approve"`) {
		t.Fatalf("c3_t3 plain reply got %q, want auto_approve", got)
	}
	// Auto-approving c3_t3.reply notifies the thread stub via OpT3HookReply (I5).
	select {
	case frame := <-stubFrames:
		var msg ipc.T3HookReplyMsg
		if ipc.DecodeStrict(frame, &msg) != nil || msg.Op != ipc.OpT3HookReply {
			t.Fatalf("unexpected stub frame after c3_t3.reply auto-approve: %s", frame)
		}
	case <-time.After(time.Second):
		t.Fatal("expected OpT3HookReply after c3_t3.reply auto-approve")
	}

	// 2. Both BypassSandbox command and agy_allow_read_roots fail closed when Enabled == false (EVEN with t3AgyPolicy == true) OR t3AgyPolicy == false (I6).
	thread.t3AgyPolicy.Store(true)
	if got := runHook("run_command", gitPush); got != autohook.AgyPassThroughOutput {
		t.Fatalf("git push with enabled=false & t3AgyPolicy=true got %q, want pass-through", got)
	}
	if got := runHook("read_file", string(readArgs)); got != autohook.AgyPassThroughOutput {
		t.Fatalf("read with enabled=false & t3AgyPolicy=true got %q, want pass-through", got)
	}
	thread.t3AgyPolicy.Store(false)
	f.b.SetMappings(mfEnabled)
	if got := runHook("run_command", gitPush); got != autohook.AgyPassThroughOutput {
		t.Fatalf("git push with t3AgyPolicy=false got %q, want pass-through", got)
	}
	if got := runHook("read_file", string(readArgs)); got != autohook.AgyPassThroughOutput {
		t.Fatalf("read with t3AgyPolicy=false got %q, want pass-through", got)
	}

	// 3. OpT3Policy{true} from a non-T3 stub is ignored; from T3 stub enables policy and sends OpT3PolicyAck.
	nonT3 := f.b.Stubs.Register("claude", 6666, "/workspace", struct{}{})
	f.b.handleT3Policy(nil, nonT3, mustMarshalJSON(t, ipc.T3PolicyMsg{Op: ipc.OpT3Policy, Seq: 1, AllowAgyPolicy: true}))
	if nonT3.t3AgyPolicy.Load() {
		t.Fatal("non-T3 stub should ignore OpT3Policy")
	}
	f.b.handleT3Policy(srvConn, thread, mustMarshalJSON(t, ipc.T3PolicyMsg{Op: ipc.OpT3Policy, Seq: 7, AllowAgyPolicy: true}))
	select {
	case frame := <-stubFrames:
		var ack ipc.T3PolicyAckMsg
		if ipc.DecodeStrict(frame, &ack) != nil || ack.Op != ipc.OpT3PolicyAck || ack.Seq != 7 || !ack.AllowAgyPolicy {
			t.Fatalf("unexpected ack frame: %s", frame)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for OpT3PolicyAck")
	}

	// 4. Media-carrying c3_t3.reply NEVER auto-approves, even when policy=true and enabled=true (I4).
	mediaReply := `{"ServerName":"c3_t3","ToolName":"reply","Arguments":{"text":"pic","media":[{"kind":"file","path":"/tmp/a.png"}]}}`
	if got := runHook("call_mcp_tool", mediaReply); got != autohook.AgyPassThroughOutput {
		t.Fatalf("media reply with policy=true got %q, want pass-through", got)
	}
	if out, _ := evaluateAgyT3Policy(mfEnabled.AutoModeApprovalSettings(), ipc.AutoDeniedReq{
		AutoCallContext: ipc.AutoCallContext{CLI: "agy", SessionID: "s", CWD: ws, ToolName: "mcp_c3_t3_reply"},
		ToolInput:       json.RawMessage(`{"text":"pic","media":[{"kind":"file","path":"/etc/passwd"}]}`),
		Reason:          agyReasonC3MCPTool,
		T3Thread:        "thread-policy-1",
	}, true, true); out != "" {
		t.Fatalf("broker directly allowed media reply: %q", out)
	}

	// 5. Allowlisted command and allowlisted outside read auto-approve WITHOUT agy_relay.
	if got := runHook("run_command", gitPush); !strings.Contains(got, `"decision":"auto_approve"`) {
		t.Fatalf("git push with policy=true got %q, want auto_approve", got)
	}
	if got := runHook("read_file", string(readArgs)); !strings.Contains(got, `"decision":"auto_approve"`) {
		t.Fatalf("allowlisted outside read got %q, want auto_approve", got)
	}

	// 6. Shell metacharacters and non-allowlisted commands still fail closed to pass-through (zero Telegram cards).
	if got := runHook("run_command", `{"CommandLine":"git push && rm -rf /","BypassSandbox":true}`); got != autohook.AgyPassThroughOutput {
		t.Fatalf("chained command got %q, want pass-through", got)
	}
	if got := runHook("run_command", `{"CommandLine":"curl https://example.com","BypassSandbox":true}`); got != autohook.AgyPassThroughOutput {
		t.Fatalf("non-allowlisted command got %q, want pass-through", got)
	}

	// 7. Guest chat on thread blocks allowlisted commands and reads even if t3AgyPolicy == true.
	mfGuest := f.b.Mappings().Clone()
	mfGuest.Allowlist.GuestGroups = []int64{threadRoute.ChatID}
	f.b.SetMappings(mfGuest)
	if got := runHook("run_command", gitPush); got != autohook.AgyPassThroughOutput {
		t.Fatalf("guest chat command got %q, want pass-through", got)
	}
	if got := runHook("read_file", string(readArgs)); got != autohook.AgyPassThroughOutput {
		t.Fatalf("guest chat read got %q, want pass-through", got)
	}
	f.b.SetMappings(mfEnabled)

	// 8. Malformed OpT3Policy (duplicate key / invalid JSON) fails closed to false (I6).
	f.b.handleT3Policy(srvConn, thread, []byte(`{"op":"t3_policy","allow_agy_policy":true,"allow_agy_policy":true}`))
	if thread.t3AgyPolicy.Load() {
		t.Fatal("duplicate-key malformed OpT3Policy did not fail closed to false")
	}
	thread.t3AgyPolicy.Store(true)
	f.b.handleT3Policy(srvConn, thread, []byte(`{broken`))
	if thread.t3AgyPolicy.Load() {
		t.Fatal("invalid JSON OpT3Policy did not fail closed to false")
	}
	if got := runHook("run_command", gitPush); got != autohook.AgyPassThroughOutput {
		t.Fatalf("command after malformed OpT3Policy got %q, want pass-through", got)
	}
	if got := runHook("read_file", string(readArgs)); got != autohook.AgyPassThroughOutput {
		t.Fatalf("read after malformed OpT3Policy got %q, want pass-through", got)
	}

	// 9. Broker-side direct checks refuse attach/detach/output and asked_to_send even if a hook bypassed client filter.
	for _, tc := range []struct {
		name  string
		input string
	}{
		{"mcp_c3_t3_attach", `{}`},
		{"mcp_c3_t3_detach", `{}`},
		{"mcp_c3_t3_output", `{"target":"web"}`},
		{"mcp_c3_t3_reply", `{"text":"hi","asked_to_send":true}`},
		{"call_mcp_tool", `{"ServerName":"c3_t3","ToolName":"reply","Arguments":{"text":"hi","Asked_To_Send":true}}`},
	} {
		out, _ := evaluateAgyT3Policy(mfEnabled.AutoModeApprovalSettings(), ipc.AutoDeniedReq{
			AutoCallContext: ipc.AutoCallContext{CLI: "agy", SessionID: "s", CWD: ws, ToolName: tc.name},
			ToolInput:       json.RawMessage(tc.input),
			Reason:          agyReasonC3MCPTool,
			T3Thread:        "thread-policy-1",
		}, true, true)
		if out != "" {
			t.Fatalf("broker allowed forbidden %s %s: %q", tc.name, tc.input, out)
		}
	}

	// 10. T3 Antigravity hooks NEVER post standalone Telegram approval cards.
	if cards := f.ch.sent(); len(cards) != 0 {
		t.Fatalf("T3 Antigravity hook posted %d standalone Telegram card(s), want 0", len(cards))
	}
}

type agyPolicyBlockingReplyChannel struct {
	*fakeChannel
	started chan struct{}
	release chan struct{}
}

func (c *agyPolicyBlockingReplyChannel) SendReply(args c3types.ReplyArgs) (int64, error) {
	select {
	case c.started <- struct{}{}:
	default:
	}
	<-c.release
	return c.fakeChannel.SendReply(args)
}

// Reproduces Round-1 I2 over a real Unix socket: OpT3Policy{false} queued behind
// a blocking reply tool call only sends OpT3PolicyAck AFTER t3AgyPolicy is stored
// false, so a caller waiting on the ACK never races ahead of HandleConn.
func TestAgyT3PolicyAckWaitsUntilQueuedToolCallClears(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix socket test")
	}
	isolateAgyPresenceForTest(t)
	mf := mfWithTelegram()
	mf.AutoModeApproval = &mappings.AutoModeApprovalConfig{
		Enabled:          true,
		AgyAllowCommands: []string{"git push"},
	}
	bch := &agyPolicyBlockingReplyChannel{
		fakeChannel: &fakeChannel{},
		started:     make(chan struct{}, 1),
		release:     make(chan struct{}),
	}
	b := brokerWithChannel(t, mf, &fakeChannel{})
	b.chMu.Lock()
	b.channels["telegram"] = &channelRegistration{Channel: bch}
	b.chMu.Unlock()
	t.Cleanup(func() { b.Shutdown() })
	released := false
	releaseOnce := func() {
		if !released {
			released = true
			close(bch.release)
		}
	}
	t.Cleanup(releaseOnce)

	sock := filepath.Join(testutil.ShortTempDir(t), "c3.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			go b.HandleConn(nc)
		}
	}()

	nc, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nc.Close() })
	conn := ipc.NewConn(nc)
	hello := struct {
		ipc.HelloMsg
		Thread string `json:"thread"`
	}{
		HelloMsg: ipc.HelloMsg{
			Op:              ipc.OpHello,
			CLI:             "t3",
			PID:             1234,
			CWD:             "/workspace",
			Capabilities:    []string{ipc.CapabilityThreads, ipc.CapabilityRoutes, ipc.CapabilityT3Policy},
			ProtocolVersion: ipc.ProtocolVersion,
		},
		Thread: "thread-i2",
	}
	if err := conn.WriteJSON(hello); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ReadFrame(); err != nil { // HelloAck
		t.Fatal(err)
	}
	stub := b.sessionAdapter(t3Threads, "thread-i2")
	if stub == nil {
		t.Fatal("thread-i2 stub not registered")
	}
	claimConfirmed(t, b, stub, RouteKey{Channel: "telegram", ChatID: -100, HasTopic: true, TopicID: 7})

	// Enable policy first and verify ACK arrives immediately.
	if err := conn.WriteJSON(ipc.T3PolicyMsg{Op: ipc.OpT3Policy, Seq: 1, AllowAgyPolicy: true}); err != nil {
		t.Fatal(err)
	}
	frame, err := conn.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var ack1 ipc.T3PolicyAckMsg
	if ipc.DecodeStrict(frame, &ack1) != nil || ack1.Op != ipc.OpT3PolicyAck || ack1.Seq != 1 || !ack1.AllowAgyPolicy {
		t.Fatalf("ack1 = %s", frame)
	}

	// Start a blocking reply tool call on HandleConn, then queue OpT3Policy{Seq:2, false}.
	if err := conn.WriteJSON(ipc.ToolCallReq{Op: ipc.OpToolCall, ID: "tc1", Name: "reply", Args: map[string]any{"text": "hi"}}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-bch.started:
	case <-time.After(2 * time.Second):
		t.Fatal("SendReply never started")
	}
	if err := conn.WriteJSON(ipc.T3PolicyMsg{Op: ipc.OpT3Policy, Seq: 2, AllowAgyPolicy: false}); err != nil {
		t.Fatal(err)
	}
	ack2Ch := make(chan ipc.T3PolicyAckMsg, 1)
	go func() {
		for {
			raw, err := conn.ReadFrame()
			if err != nil {
				return
			}
			var ack ipc.T3PolicyAckMsg
			if ipc.DecodeStrict(raw, &ack) == nil && ack.Op == ipc.OpT3PolicyAck && ack.Seq == 2 {
				ack2Ch <- ack
				return
			}
		}
	}()

	// While SendReply blocks, ACK #2 must NOT arrive yet.
	select {
	case got := <-ack2Ch:
		t.Fatalf("OpT3PolicyAck arrived before blocked tool call finished: %+v", got)
	case <-time.After(150 * time.Millisecond):
	}

	// Release SendReply; ACK #2 arrives ONLY after t3AgyPolicy is stored false.
	releaseOnce()
	select {
	case ack2 := <-ack2Ch:
		if ack2.AllowAgyPolicy || stub.t3AgyPolicy.Load() {
			t.Fatalf("after ack2=%+v, stub.t3AgyPolicy=%v (want false)", ack2, stub.t3AgyPolicy.Load())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OpT3PolicyAck #2 after SendReply released")
	}

	// Now a hook request for git push must pass through (not auto_approve).
	ws := t.TempDir()
	t.Setenv("T3CODE_THREAD_ID", "thread-i2")
	t.Setenv("GEMINI_HOME", t.TempDir())
	t.Setenv("PLUGIN_ROOT", "")
	var out bytes.Buffer
	stdin := `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"c1","name":"run_command","args":{"CommandLine":"git push","BypassSandbox":true}}}`
	autohook.RunAgyT3PreToolUse(strings.NewReader(stdin), &out, sock)
	if out.String() != autohook.AgyPassThroughOutput {
		t.Fatalf("hook after OpT3PolicyAck{false} got %q, want pass-through", out.String())
	}
}
