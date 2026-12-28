package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/testutil"
)

func TestIsLoopbackAddress(t *testing.T) {
	good := []string{"localhost:46323", "127.0.0.1:8080", "[::1]:46323", "LOCALHOST:1"}
	for _, a := range good {
		if !isLoopbackAddress(a) {
			t.Errorf("isLoopbackAddress(%q) = false, want true", a)
		}
	}
	bad := []string{"", "localhost", "localhost:0", "localhost:70000", "0.0.0.0:8080", "10.0.0.1:8080", "example.com:443", "http://localhost:8080"}
	for _, a := range bad {
		if isLoopbackAddress(a) {
			t.Errorf("isLoopbackAddress(%q) = true, want false", a)
		}
	}
}

func TestIsSafeConversationID(t *testing.T) {
	good := []string{"00000000-0000-4000-8000-000000000001", "conv_123", "abc"}
	for _, id := range good {
		if !isSafeConversationID(id) {
			t.Errorf("isSafeConversationID(%q) = false, want true", id)
		}
	}
	bad := []string{"", ".", "..", "../escape", "a/b", "a\\b", "--as-user", "-f", "with space", "line\nbreak", strings.Repeat("a", 129)}
	for _, id := range bad {
		if isSafeConversationID(id) {
			t.Errorf("isSafeConversationID(%q) = true, want false", id)
		}
	}
}

func TestResolveAgentAPIExe_IgnoresAgyBinary(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix executable permission test")
	}
	dir := t.TempDir()
	binDir := filepath.Join(dir, "bin")
	if err := os.MkdirAll(binDir, 0755); err != nil {
		t.Fatal(err)
	}
	fakeAgy := filepath.Join(dir, "agy")
	if err := os.WriteFile(fakeAgy, []byte("#!/bin/sh\n"), 0755); err != nil {
		t.Fatal(err)
	}
	fakeAgentAPI := filepath.Join(binDir, "agentapi")
	if err := os.WriteFile(fakeAgentAPI, []byte("#!/bin/sh\n"), 0755); err != nil {
		t.Fatal(err)
	}
	got, err := resolveAgentAPIExe(dir, fakeAgy)
	if err != nil {
		t.Fatalf("resolveAgentAPIExe err = %v", err)
	}
	if got != fakeAgentAPI {
		t.Fatalf("resolveAgentAPIExe = %q, want %q (must ignore agy binary)", got, fakeAgentAPI)
	}
}

func TestDeliverPushRequest_AcksHumanMessageAndSkipsEventAck(t *testing.T) {
	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()

	adapterConn := ipc.NewConn(aSide)
	brokerConn := ipc.NewConn(bSide)

	var mu sync.Mutex
	var delivered []string

	a := newAdapter()
	a.PublishConn(adapterConn)
	commitHello(a, adapterConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
	a.pushFn = func(_ context.Context, ep pushEndpoint, text string) error {
		mu.Lock()
		delivered = append(delivered, ep.conversationID+"|"+text)
		mu.Unlock()
		return nil
	}
	a.push = pushEndpoint{lsAddress: "localhost:46323", csrfToken: "tok", conversationID: "conv-1"}

	// 1. Human message: must deliver and send OpInboundDelivered with Count == Covered.
	ackCh := make(chan ipc.InboundDeliveredMsg, 1)
	go func() {
		raw, err := brokerConn.ReadFrame()
		if err != nil {
			return
		}
		var ack ipc.InboundDeliveredMsg
		if json.Unmarshal(raw, &ack) == nil {
			ackCh <- ack
		}
	}()

	a.deliverPushRequest(context.Background(), pushRequest{
		conn: adapterConn,
		msg: ipc.InboundMsg{
			Op:            ipc.OpInbound,
			Covered:       2,
			DeliveryToken: "tok-123",
			Inbound: c3types.Inbound{
				Channel:   "telegram",
				MessageID: 42,
				Sender:    c3types.Sender{Username: "alice"},
				Text:      "hello agy",
			},
		},
	})

	select {
	case ack := <-ackCh:
		if ack.Op != ipc.OpInboundDelivered || !ack.OK || ack.UpdateID != 42 || ack.Count != 2 || ack.DeliveryToken != "tok-123" {
			t.Fatalf("unexpected ack: %+v", ack)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for OpInboundDelivered ack")
	}

	// 2. Synthesized reaction event: must deliver payload, MUST NOT ack broker.
	a.deliverPushRequest(context.Background(), pushRequest{
		conn: adapterConn,
		msg: ipc.InboundMsg{
			Op:      ipc.OpInbound,
			Covered: 0,
			Inbound: c3types.Inbound{
				Channel:   "telegram",
				Kind:      c3types.InboundReaction,
				MessageID: 43,
				Event: &c3types.InboundEvent{
					Reaction: &c3types.ReactionEvent{
						Actor:     c3types.Sender{Username: "alice"},
						MessageID: 40,
						Added:     []string{"👍"},
					},
				},
			},
		},
	})

	mu.Lock()
	defer mu.Unlock()
	if len(delivered) != 2 {
		t.Fatalf("delivered len = %d, want 2: %v", len(delivered), delivered)
	}
	if !strings.Contains(delivered[0], "[C3 Telegram]") || !strings.Contains(delivered[0], "hello agy") {
		t.Errorf("first delivered text = %q", delivered[0])
	}
	if !strings.Contains(delivered[1], "reacted on message 40") || !strings.Contains(delivered[1], "👍") {
		t.Errorf("event delivered text = %q", delivered[1])
	}
}

func TestDeliverPushRequest_AcksWhatIsShownAfterAFailure(t *testing.T) {
	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()

	adapterConn := ipc.NewConn(aSide)
	brokerConn := ipc.NewConn(bSide)

	failFirst := true
	a := newAdapter()
	a.PublishConn(adapterConn)
	commitHello(a, adapterConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
	a.pushFn = func(_ context.Context, _ pushEndpoint, _ string) error {
		if failFirst {
			failFirst = false
			return errors.New("boom")
		}
		return nil
	}
	a.push = pushEndpoint{lsAddress: "localhost:46323", csrfToken: "tok", conversationID: "conv-1"}

	ackReceived := make(chan []byte, 1)
	go func() {
		raw, err := brokerConn.ReadFrame()
		if err == nil {
			ackReceived <- raw
		}
	}()

	// Older fails → no ack.
	a.deliverPushRequest(context.Background(), pushRequest{
		conn: adapterConn,
		msg: ipc.InboundMsg{
			Op: ipc.OpInbound, Covered: 1, DeliveryToken: "t1",
			Inbound: c3types.Inbound{MessageID: 1, Text: "older"},
		},
	})

	// Newer succeeds → acked, or it would come again with the older one.
	a.deliverPushRequest(context.Background(), pushRequest{
		conn: adapterConn,
		msg: ipc.InboundMsg{
			Op: ipc.OpInbound, Covered: 1, DeliveryToken: "t2",
			Inbound: c3types.Inbound{MessageID: 2, Text: "newer"},
		},
	})

	select {
	case raw := <-ackReceived:
		var ack ipc.InboundDeliveredMsg
		if err := json.Unmarshal(raw, &ack); err != nil || !ack.OK || ack.UpdateID != 2 || ack.DeliveryToken != "t2" {
			t.Fatalf("first ack = %s (%v), want one for the newer message and none for the older", raw, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the message that was shown got no ack")
	}
}

func TestPushControlServer_RegisterRoundTrip(t *testing.T) {
	sockDir := testutil.ShortTempDir(t)
	if err := os.Chmod(sockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sockPath := filepath.Join(sockDir, "agy-push-test.sock")
	t.Setenv("C3_AGY_PUSH_SOCK", sockPath)

	a := newAdapter()
	a.pushFn = func(_ context.Context, _ pushEndpoint, _ string) error { return nil }

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a.startPushServer(ctx)

	// Wait briefly for listener bind.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if fi, err := os.Stat(sockPath); err == nil && fi.Mode()&os.ModeSocket != 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Reject non-loopback address.
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "example.com:443")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "secret-tok")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "conv-abc")
	if err := runRegister(); err == nil {
		t.Fatal("expected runRegister to reject non-loopback address")
	}
	if a.pushArmed() {
		t.Fatal("adapter must stay unarmed after rejected register")
	}

	// Accept valid loopback registration.
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "localhost:46323")
	if err := runRegister(); err != nil {
		t.Fatalf("runRegister failed: %v", err)
	}
	ep, ok := a.pushSnapshot()
	if !ok || ep.lsAddress != "localhost:46323" || ep.csrfToken != "secret-tok" || ep.conversationID != "conv-abc" {
		t.Fatalf("unexpected pushEndpoint: ok=%v ep=%+v", ok, ep)
	}
}

func TestExecAgentAPISendMessage_TokenOnlyInEnvAndDetectsRPCError(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix shell script fixture")
	}
	dir := t.TempDir()
	argvFile := filepath.Join(dir, "argv.txt")
	envFile := filepath.Join(dir, "env.txt")

	okScript := filepath.Join(dir, "agentapi-ok")
	scriptBody := "#!/bin/sh\n" +
		"printf '%s\\n' \"$@\" > " + argvFile + "\n" +
		"printf '%s|%s\\n' \"$ANTIGRAVITY_LS_ADDRESS\" \"$ANTIGRAVITY_CSRF_TOKEN\" > " + envFile + "\n" +
		"echo '{\"response\":{\"sendMessage\":{\"recipientId\":\"c1\",\"content\":\"hi\"}}}'\n"
	if err := os.WriteFile(okScript, []byte(scriptBody), 0755); err != nil {
		t.Fatal(err)
	}

	ep := pushEndpoint{
		lsAddress:      "localhost:46323",
		csrfToken:      "super-secret-csrf",
		conversationID: "c1",
		agentAPIExe:    okScript,
	}
	if err := execAgentAPISendMessage(context.Background(), ep, "[C3 Telegram] hi"); err != nil {
		t.Fatalf("execAgentAPISendMessage ok fixture err = %v", err)
	}
	argvBytes, err := os.ReadFile(argvFile)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(argvBytes), "super-secret-csrf") {
		t.Fatal("CSRF token leaked into argv!")
	}
	envBytes, err := os.ReadFile(envFile)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(envBytes)) != "localhost:46323|super-secret-csrf" {
		t.Fatalf("unexpected env passed to agentapi: %q", string(envBytes))
	}

	// RPC error returned with exit 0 must still fail delivery so broker does not ack.
	errScript := filepath.Join(dir, "agentapi-err")
	if err := os.WriteFile(errScript, []byte("#!/bin/sh\necho '{\"response\":{},\"error\":\"rpc error: unavailable\"}'\n"), 0755); err != nil {
		t.Fatal(err)
	}
	ep.agentAPIExe = errScript
	if err := execAgentAPISendMessage(context.Background(), ep, "[C3 Telegram] hi"); err == nil {
		t.Fatal("expected error when agentapi JSON contains non-empty error field")
	}
}

func TestPreInvocationHook_PopsUserMessageAndSkipsSubagent(t *testing.T) {
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "")
	sockDir := testutil.ShortTempDir(t)
	if err := os.Chmod(sockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sockPath := filepath.Join(sockDir, "agy-push-preinv.sock")
	t.Setenv("C3_AGY_PUSH_SOCK", sockPath)

	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()
	aConn := ipc.NewConn(aSide)
	bConn := ipc.NewConn(bSide)

	a := newAdapter()
	a.PublishConn(aConn)
	commitHello(a, aConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
	a.push = pushEndpoint{lsAddress: "localhost:46323", csrfToken: "tok", conversationID: "main-conv"}

	var wakeTexts []string
	var mu sync.Mutex
	wakeCalled := make(chan struct{}, 1)
	a.pushFn = func(_ context.Context, _ pushEndpoint, text string) error {
		mu.Lock()
		wakeTexts = append(wakeTexts, text)
		mu.Unlock()
		select {
		case wakeCalled <- struct{}{}:
		default:
		}
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a.startPushServer(ctx)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if fi, err := os.Stat(sockPath); err == nil && fi.Mode()&os.ModeSocket != 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 1. Initial hook check-in on main conversation sets preInvHookSeen=true and outputs {}.
	var out1 strings.Builder
	runPreInvocationHook(strings.NewReader(`{"conversationId":"main-conv","rootConversationId":"main-conv"}`), &out1)
	if strings.TrimSpace(out1.String()) != "{}" {
		t.Fatalf("empty pop stdout = %q, want {}", out1.String())
	}
	if !a.preInvHookSeen.Load() {
		t.Fatal("expected preInvHookSeen to be true after check-in")
	}

	// 2. Broker pushes inbound message → adapter sends wake and waits for PreInvocation hook.
	ackCh := make(chan ipc.InboundDeliveredMsg, 1)
	go func() {
		raw, err := bConn.ReadFrame()
		if err != nil {
			return
		}
		var ack ipc.InboundDeliveredMsg
		if json.Unmarshal(raw, &ack) == nil {
			ackCh <- ack
		}
	}()

	doneDeliver := make(chan struct{})
	go func() {
		defer close(doneDeliver)
		a.deliverPushRequest(ctx, pushRequest{
			conn: aConn,
			msg: ipc.InboundMsg{
				Op: ipc.OpInbound, Covered: 1, DeliveryToken: "tok-ui",
				Inbound: c3types.Inbound{Channel: "telegram", MessageID: 77, Sender: c3types.Sender{Username: "alice"}, Text: "visible in TUI"},
			},
		})
	}()

	<-wakeCalled

	// 3. A nested subagent PreInvocation MUST NOT steal the main conversation's message.
	var subOut strings.Builder
	runPreInvocationHook(strings.NewReader(`{"conversationId":"sub-conv","rootConversationId":"main-conv"}`), &subOut)
	if strings.TrimSpace(subOut.String()) != "{}" {
		t.Fatalf("subagent hook must output {}, got %q", subOut.String())
	}

	// 4. Main conversation PreInvocation pops the exact message as userMessage.
	var mainOut strings.Builder
	runPreInvocationHook(strings.NewReader(`{"conversationId":"main-conv","rootConversationId":"main-conv"}`), &mainOut)
	var parsed agyPreInvocationOut
	if err := json.Unmarshal([]byte(mainOut.String()), &parsed); err != nil {
		t.Fatalf("parse hook output %q: %v", mainOut.String(), err)
	}
	if len(parsed.InjectSteps) != 1 || !strings.Contains(parsed.InjectSteps[0].UserMessage, "visible in TUI") {
		t.Fatalf("unexpected injectSteps: %+v", parsed.InjectSteps)
	}

	<-doneDeliver
	select {
	case ack := <-ackCh:
		if !ack.OK || ack.UpdateID != 77 || ack.DeliveryToken != "tok-ui" {
			t.Fatalf("unexpected ack: %+v", ack)
		}
	case <-time.After(time.Second):
		t.Fatal("expected broker ack after PreInvocation popped message")
	}

	mu.Lock()
	if len(wakeTexts) != 1 || !strings.Contains(wakeTexts[0], "Incoming message") {
		t.Fatalf("expected single lightweight wake text, got %v", wakeTexts)
	}
	mu.Unlock()
}

func TestPreInvocationHook_TimeoutFallsBackToDirectAgentAPI(t *testing.T) {
	origTimeout := uiPopWaitTimeout
	uiPopWaitTimeout = 40 * time.Millisecond
	defer func() { uiPopWaitTimeout = origTimeout }()

	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()
	aConn := ipc.NewConn(aSide)
	bConn := ipc.NewConn(bSide)

	a := newAdapter()
	a.PublishConn(aConn)
	commitHello(a, aConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
	a.push = pushEndpoint{lsAddress: "localhost:46323", csrfToken: "tok", conversationID: "main-conv"}
	a.preInvHookSeen.Store(true)

	var sent []string
	a.pushFn = func(_ context.Context, _ pushEndpoint, text string) error {
		sent = append(sent, text)
		return nil
	}

	ackCh := make(chan ipc.InboundDeliveredMsg, 1)
	go func() {
		raw, err := bConn.ReadFrame()
		if err != nil {
			return
		}
		var ack ipc.InboundDeliveredMsg
		if json.Unmarshal(raw, &ack) == nil {
			ackCh <- ack
		}
	}()

	a.deliverPushRequest(context.Background(), pushRequest{
		conn: aConn,
		msg: ipc.InboundMsg{
			Op: ipc.OpInbound, Covered: 1, DeliveryToken: "tok-fb",
			Inbound: c3types.Inbound{Channel: "telegram", MessageID: 88, Text: "fallback body"},
		},
	})

	if len(sent) != 2 || !strings.Contains(sent[1], "fallback body") {
		t.Fatalf("expected wake + direct fallback send, got %v", sent)
	}
	if a.preInvHookSeen.Load() {
		t.Fatal("expected preInvHookSeen to reset false after timeout fallback")
	}
	// Fallback must queue a visible TUI userMessage step for the next
	// PreInvocation (never systemMessage.metadata.user_markdown, which panics
	// agy 1.5.x ScrubInternalFields and drops the entire injectSteps array).
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "")
	sockDir := testutil.ShortTempDir(t)
	if err := os.Chmod(sockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(sockDir, "push-fb.sock")
	t.Setenv("C3_AGY_PUSH_SOCK", sock)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a.startPushServer(ctx)
	waitForSocket(t, sock)

	var out bytes.Buffer
	runPreInvocationHook(strings.NewReader(`{"conversationId":"main-conv","rootConversationId":"main-conv"}`), &out)
	if strings.Contains(out.String(), "user_markdown") || strings.Contains(out.String(), "metadata") {
		t.Fatalf("PreInvocation output must not emit systemMessage.metadata (agy ScrubInternalFields crash): %s", out.String())
	}
	var parsed agyPreInvocationOut
	if err := json.Unmarshal(out.Bytes(), &parsed); err != nil {
		t.Fatalf("invalid PreInvocation display fallback JSON %q: %v", out.String(), err)
	}
	if len(parsed.InjectSteps) != 1 || parsed.InjectSteps[0].SystemMessage != nil || !strings.Contains(parsed.InjectSteps[0].UserMessage, "fallback body") {
		t.Fatalf("expected single visible userMessage step with fallback body, got %+v", parsed.InjectSteps)
	}
	if strings.Contains(parsed.InjectSteps[0].UserMessage, "delivered mid-turn via agentapi") {
		t.Fatalf("TUI userMessage must not expose internal dedup hint: %q", parsed.InjectSteps[0].UserMessage)
	}
	if !strings.Contains(sent[1], "delivered mid-turn via agentapi") {
		t.Fatalf("direct agentapi fallback must carry dedup hint for model: %q", sent[1])
	}
	select {
	case ack := <-ackCh:
		if !ack.OK || ack.UpdateID != 88 {
			t.Fatalf("unexpected ack: %+v", ack)
		}
	case <-time.After(time.Second):
		t.Fatal("expected broker ack after fallback delivery")
	}
}

func TestResolveAndExecAgentAPI_SurvivesStaleSelfUpdateShim(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix shell shim test")
	}
	appDir := t.TempDir()
	binDir := filepath.Join(appDir, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	staleShim := filepath.Join(binDir, "agentapi")
	staleTarget := filepath.Join(appDir, "agy.1700000000.old")
	shimBody := "#!/bin/sh\nexec \"" + staleTarget + "\" agentapi \"$@\"\n"
	if err := os.WriteFile(staleShim, []byte(shimBody), 0o755); err != nil {
		t.Fatal(err)
	}
	if !agentAPIShimTargetMissing(staleShim) {
		t.Fatal("expected staleShim target to be detected as missing")
	}

	// Shell variable expansion in a double-quoted exec line is NOT treated as a
	// missing literal path.
	varShim := filepath.Join(appDir, "agentapi-var")
	if err := os.WriteFile(varShim, []byte("#!/bin/sh\nexec \"/opt/$APP/agy\" agentapi \"$@\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if agentAPIShimTargetMissing(varShim) {
		t.Fatal("shell-expanded exec target must not be flagged as missing")
	}

	// Put a working fake `agy` on PATH that records argv + env.
	pathDir := t.TempDir()
	argvFile := filepath.Join(t.TempDir(), "agy-argv.txt")
	envFile := filepath.Join(t.TempDir(), "agy-env.txt")
	fakeAgy := filepath.Join(pathDir, "agy")
	agyScript := "#!/bin/sh\n" +
		"printf '%s\\n' \"$@\" > " + argvFile + "\n" +
		"printf '%s|%s\\n' \"$ANTIGRAVITY_LS_ADDRESS\" \"$ANTIGRAVITY_CSRF_TOKEN\" > " + envFile + "\n" +
		"echo '{\"response\":{\"sendMessage\":{\"recipientId\":\"c1\"}}}'\n"
	if err := os.WriteFile(fakeAgy, []byte(agyScript), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", pathDir)
	t.Setenv("HOME", t.TempDir())

	// 1. resolveAgentAPIExe skips the stale shim and falls back to `agy` on PATH.
	got, err := resolveAgentAPIExe(appDir, staleShim)
	if err != nil {
		t.Fatalf("resolveAgentAPIExe err = %v", err)
	}
	if got != fakeAgy {
		t.Fatalf("resolveAgentAPIExe = %q, want agy fallback %q", got, fakeAgy)
	}

	// 2. Even if ep.agentAPIExe was registered BEFORE the self-update deleted the
	// target, execAgentAPISendMessage falls back to `agy agentapi send-message`
	// and keeps CSRF token strictly in env.
	ep := pushEndpoint{
		lsAddress:      "localhost:46323",
		csrfToken:      "secret-csrf-123",
		conversationID: "c1",
		appDataDir:     appDir,
		agentAPIExe:    staleShim,
	}
	if err := execAgentAPISendMessage(context.Background(), ep, "[C3 Telegram] after self-update"); err != nil {
		t.Fatalf("execAgentAPISendMessage with stale shim err = %v", err)
	}
	argvBytes, err := os.ReadFile(argvFile)
	if err != nil {
		t.Fatal(err)
	}
	argvLines := strings.Split(strings.TrimSpace(string(argvBytes)), "\n")
	if len(argvLines) < 5 || argvLines[0] != "agentapi" || argvLines[1] != "send-message" || argvLines[2] != "--title=C3" || argvLines[3] != "c1" {
		t.Fatalf("unexpected agy fallback argv: %q", argvLines)
	}
	if strings.Contains(string(argvBytes), "secret-csrf-123") {
		t.Fatal("CSRF token leaked into agy fallback argv")
	}
	envBytes, err := os.ReadFile(envFile)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(envBytes)) != "localhost:46323|secret-csrf-123" {
		t.Fatalf("unexpected env passed to agy fallback: %q", string(envBytes))
	}

	// 3. Runtime exit-127 fallback (e.g. shim exits 127 without a statically
	// detectable exec path) also retries cleanly via `agy agentapi send-message`.
	exit127Shim := filepath.Join(t.TempDir(), "agentapi")
	if err := os.WriteFile(exit127Shim, []byte("#!/bin/sh\nexit 127\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(argvFile)
	ep.agentAPIExe = exit127Shim
	if err := execAgentAPISendMessage(context.Background(), ep, "[C3 Telegram] runtime 127"); err != nil {
		t.Fatalf("execAgentAPISendMessage runtime exit-127 err = %v", err)
	}
	if _, err := os.Stat(argvFile); err != nil {
		t.Fatalf("expected agy fallback invocation after runtime exit 127: %v", err)
	}
}

func TestPreInvocationHook_AutoArmsLivePushWhenEnvPresent(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	a := newAdapter()
	a.pushFn = func(context.Context, pushEndpoint, string) error { return nil }
	topic := int64(281)
	a.SetRouteState([]ipc.RouteRef{{Channel: "telegram", ChatID: -100, TopicID: &topic, Name: "my-topic"}}, nil)
	a.registerNudgePending.Store(true)

	// Invalid (non-loopback) LS env must NOT arm and must preserve the register nudge.
	respBad, claimBad := a.handlePopUI(context.Background(), pushRegisterReq{
		Op:             "pop_ui",
		ConversationID: "conv-1",
		LSAddress:      "example.com:443",
		CSRFToken:      "tok",
	})
	a.settleUIClaim(claimBad, true)
	if a.pushArmed() {
		t.Fatal("non-loopback LS env must not arm live push")
	}
	if len(respBad.SystemNotes) != 1 {
		t.Fatalf("expected register nudge when auto-arm fails, got %+v", respBad.SystemNotes)
	}

	// Valid loopback LS env arms live push silently and suppresses registerNudgeText.
	a.registerNudgePending.Store(true)
	respOK, claimOK := a.handlePopUI(context.Background(), pushRegisterReq{
		Op:             "pop_ui",
		ConversationID: "conv-1",
		LSAddress:      "127.0.0.1:46323",
		CSRFToken:      "tok-secret",
	})
	a.settleUIClaim(claimOK, true)
	if !a.pushArmed() {
		t.Fatal("expected valid LS env on pop_ui to arm live push")
	}
	if len(respOK.SystemNotes) != 0 {
		t.Fatalf("expected register nudge suppressed after hook auto-arm, got %+v", respOK.SystemNotes)
	}

	// End-to-end through runPreInvocationHook over unix socket: arms live push
	// from env and suppresses registerNudgeText with empty {} output.
	sockDir := testutil.ShortTempDir(t)
	if err := os.Chmod(sockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sockPath := filepath.Join(sockDir, "agy-push-autoarm.sock")
	t.Setenv("C3_AGY_PUSH_SOCK", sockPath)
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:46324")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "hook-secret-tok")

	b := newAdapter()
	b.pushFn = func(context.Context, pushEndpoint, string) error { return nil }
	b.SetRouteState([]ipc.RouteRef{{Channel: "telegram", ChatID: -100, TopicID: &topic, Name: "my-topic"}}, nil)
	b.registerNudgePending.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b.startPushServer(ctx)
	waitForSocket(t, sockPath)

	var out bytes.Buffer
	runPreInvocationHook(strings.NewReader(`{"conversationId":"conv-e2e-hook","rootConversationId":"conv-e2e-hook"}`), &out)
	if strings.TrimSpace(out.String()) != "{}" {
		t.Fatalf("auto-armed hook output = %q, want {}", out.String())
	}
	ep, armed := b.pushSnapshot()
	if !armed || ep.lsAddress != "127.0.0.1:46324" || ep.csrfToken != "hook-secret-tok" || ep.conversationID != "conv-e2e-hook" {
		t.Fatalf("hook did not arm push endpoint cleanly: armed=%v ep=%+v", armed, ep)
	}

	// Headless `agy -p` run must NOT auto-arm live push via PreInvocation hook.
	prevAncestors := agyAncestorCommandLines
	agyAncestorCommandLines = func() [][]string { return [][]string{{"/usr/local/bin/agy", "-p", "check"}} }
	t.Cleanup(func() { agyAncestorCommandLines = prevAncestors })
	h := newAdapter()
	h.pushFn = func(context.Context, pushEndpoint, string) error { return nil }
	_, hClaim := h.handlePopUI(context.Background(), pushRegisterReq{
		Op:             "pop_ui",
		ConversationID: "conv-headless",
		LSAddress:      "127.0.0.1:46325",
		CSRFToken:      "tok-headless",
	})
	h.settleUIClaim(hClaim, true)
	if h.pushArmed() {
		t.Fatal("headless agy run must not auto-arm live push via handlePopUI")
	}
}

func TestDeliverTextWithHook_FallbackFailureCleansUpUIDisplayQueue(t *testing.T) {
	a := newAdapter()
	a.pushFn = func(context.Context, pushEndpoint, string) error { return errors.New("rpc down") }
	ep := pushEndpoint{lsAddress: "127.0.0.1:1", csrfToken: "tok", conversationID: "conv-err"}

	if _, err := a.deliverTextWithHook(context.Background(), ep, "[C3 Telegram] failed msg", 99, 10*time.Millisecond); err == nil {
		t.Fatal("expected deliverTextWithHook error")
	}
	a.uiMu.Lock()
	n := len(a.uiDisplayQueue)
	a.uiMu.Unlock()
	if n != 0 {
		t.Fatalf("uiDisplayQueue retained %d item(s) after failed fallback send, want 0", n)
	}

	// If a PreInvocation hook already popped and confirmed dispItem while the
	// direct agentapi send was in flight and later errored, deliverTextWithHook
	// must report viaPreInvocation instead of failing and triggering a duplicate.
	b := newAdapter()
	b.pushFn = func(context.Context, pushEndpoint, string) error {
		resp, claim := b.handlePopUI(context.Background(), pushRegisterReq{Op: "pop_ui", ConversationID: "conv-race"})
		if len(resp.DisplayMessages) != 1 {
			t.Errorf("expected in-flight dispItem to be popped, got %+v", resp.DisplayMessages)
		}
		b.settleUIClaim(claim, true)
		return errors.New("rpc timed out after LS accepted")
	}
	epRace := pushEndpoint{lsAddress: "127.0.0.1:1", csrfToken: "tok", conversationID: "conv-race"}
	via, err := b.deliverTextWithHook(context.Background(), epRace, "[C3 Telegram] raced msg", 100, 10*time.Millisecond)
	if err != nil || via != viaPreInvocation {
		t.Fatalf("deliverTextWithHook = (%q, %v), want (%q, nil) when hook already showed dispItem", via, err, viaPreInvocation)
	}
}

func TestPushControl_StatusAndStartupRaceWarning(t *testing.T) {
	sockDir := testutil.ShortTempDir(t)
	if err := os.Chmod(sockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sockPath := filepath.Join(sockDir, "agy-push-status.sock")
	t.Setenv("C3_AGY_PUSH_SOCK", sockPath)

	a := newAdapter()
	a.pushFn = func(context.Context, pushEndpoint, string) error { return nil }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a.startPushServer(ctx)
	waitForSocket(t, sockPath)

	queryStatus := func() pushRegisterResp {
		t.Helper()
		conn, err := net.DialTimeout("unix", sockPath, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if _, err := conn.Write([]byte(`{"op":"status"}` + "\n")); err != nil {
			t.Fatal(err)
		}
		line, err := bufio.NewReader(conn).ReadBytes('\n')
		if err != nil {
			t.Fatal(err)
		}
		var resp pushRegisterResp
		if err := json.Unmarshal(bytes.TrimSpace(line), &resp); err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// Before MCP notifications/initialized: MCPReady=false, PushArmed=false,
	// and probing status must not mutate a.convID (purely read-only).
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "env-conv-should-not-mutate")
	st := queryStatus()
	if !st.OK || st.MCPReady || st.PushArmed || st.PreInvSeen || st.ConversationID != "" {
		t.Fatalf("initial status = %+v, want OK=true and empty conversation/flags", st)
	}
	a.pushMu.Lock()
	mutatedConv := a.convID
	a.pushMu.Unlock()
	if mutatedConv != "" {
		t.Fatalf("op:status mutated a.convID to %q", mutatedConv)
	}

	// After MCP initialized: MCPReady=true.
	a.mcpReady.Store(true)
	st = queryStatus()
	if !st.OK || !st.MCPReady || st.PushArmed {
		t.Fatalf("post-init status = %+v, want MCPReady=true PushArmed=false", st)
	}

	// Registering without PreInvocation ever firing succeeds with a non-fatal warning.
	regResp := a.applyPushRegistration(ctx, pushRegisterReq{
		Op:             "register",
		LSAddress:      "127.0.0.1:46330",
		CSRFToken:      "tok-race",
		ConversationID: "conv-race-warn",
	})
	if !regResp.OK || regResp.PreInvSeen || !strings.Contains(regResp.Warning, "PreInvocation") {
		t.Fatalf("register without PreInvocation = %+v, want OK=true PreInvSeen=false with warning", regResp)
	}
	if a.preInvHookSeen.Load() {
		t.Fatal("applyPushRegistration must not force preInvHookSeen=true")
	}

	// Status now reports PushArmed=true.
	st = queryStatus()
	if !st.OK || !st.MCPReady || !st.PushArmed || st.ConversationID != "conv-race-warn" {
		t.Fatalf("post-register status = %+v, want PushArmed=true", st)
	}

	// Once PreInvocation has fired, register returns no warning.
	a.preInvHookSeen.Store(true)
	regResp2 := a.applyPushRegistration(ctx, pushRegisterReq{
		Op:             "register",
		LSAddress:      "127.0.0.1:46330",
		CSRFToken:      "tok-clean",
		ConversationID: "conv-race-warn",
	})
	if !regResp2.OK || !regResp2.PreInvSeen || regResp2.Warning != "" {
		t.Fatalf("register after PreInvocation = %+v, want OK=true PreInvSeen=true Warning empty", regResp2)
	}
}

func TestDroppedPushIsLoggedWithoutItsWords(t *testing.T) {
	logs := adaptertest.CaptureLog(t)
	a := &adapter{pushCh: make(chan pushRequest)} // nobody reads it: full
	a.enqueueInboundPush(nil, ipc.InboundMsg{Inbound: c3types.Inbound{MessageID: 7, Text: "my secret"}})
	if got := logs.String(); !strings.Contains(got, "len=9") || strings.Contains(got, "my secret") {
		t.Fatalf("the log is %s", got)
	}
}

// A push that still waits for its turn when a fetch takes its message is not shown too.
func TestFetchedMessageIsNotPushedToo(t *testing.T) {
	a := newAdapter()
	a.push = pushEndpoint{lsAddress: "127.0.0.1:46323", csrfToken: "tok", conversationID: "conv"}
	shown := make(chan string, 2)
	a.pushFn = func(_ context.Context, _ pushEndpoint, text string) error { shown <- text; return nil }
	for _, id := range []string{"fetched", "still queued"} {
		a.enqueueInboundPush(nil, ipc.InboundMsg{RecordIDs: []string{id}, Inbound: c3types.Inbound{Text: id}})
	}
	if a.OnTaken != nil {
		a.OnTaken([]string{"fetched"}, 1)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go a.pushLoop(ctx)
	select {
	case text := <-shown:
		if !strings.Contains(text, "still queued") {
			t.Fatalf("pushed %q, which the fetch took", text)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the message that no fetch took was not pushed")
	}
}
