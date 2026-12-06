package main

import (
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

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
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
	a.publishBrokerConnection(adapterConn)
	a.commitBrokerHello(adapterConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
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

func TestDeliverPushRequest_FailureLatchesBlockUntilCleared(t *testing.T) {
	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()

	adapterConn := ipc.NewConn(aSide)
	brokerConn := ipc.NewConn(bSide)

	failFirst := true
	a := newAdapter()
	a.publishBrokerConnection(adapterConn)
	a.commitBrokerHello(adapterConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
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

	// Older fails → latches pushBlocked, no ack.
	a.deliverPushRequest(context.Background(), pushRequest{
		conn: adapterConn,
		msg: ipc.InboundMsg{
			Op: ipc.OpInbound, Covered: 1, DeliveryToken: "t1",
			Inbound: c3types.Inbound{MessageID: 1, Text: "older"},
		},
	})
	if !a.pushBlocked.Load() {
		t.Fatal("expected pushBlocked to be latched after failure")
	}

	// Newer succeeds while blocked → MUST NOT ack past the failed older message.
	a.deliverPushRequest(context.Background(), pushRequest{
		conn: adapterConn,
		msg: ipc.InboundMsg{
			Op: ipc.OpInbound, Covered: 1, DeliveryToken: "t2",
			Inbound: c3types.Inbound{MessageID: 2, Text: "newer"},
		},
	})

	select {
	case raw := <-ackReceived:
		t.Fatalf("unexpected ack while pushBlocked was latched: %s", raw)
	case <-time.After(150 * time.Millisecond):
	}
}

func TestPushControlServer_RegisterRoundTrip(t *testing.T) {
	sockDir := t.TempDir()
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
	sockDir := t.TempDir()
	sockPath := filepath.Join(sockDir, "agy-push-preinv.sock")
	t.Setenv("C3_AGY_PUSH_SOCK", sockPath)

	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()
	aConn := ipc.NewConn(aSide)
	bConn := ipc.NewConn(bSide)

	a := newAdapter()
	a.publishBrokerConnection(aConn)
	a.commitBrokerHello(aConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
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
	a.publishBrokerConnection(aConn)
	a.commitBrokerHello(aConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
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
	// Fallback must also queue a display-only user_markdown step so the next
	// PreInvocation renders the mid-turn message visibly in the TUI without
	// duplicating it in model context.
	sock := filepath.Join(t.TempDir(), "push-fb.sock")
	t.Setenv("C3_AGY_PUSH_SOCK", sock)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a.startPushServer(ctx)

	var out bytes.Buffer
	runPreInvocationHook(strings.NewReader(`{"conversationId":"main-conv","rootConversationId":"main-conv"}`), &out)
	var parsed agyPreInvocationOut
	if err := json.Unmarshal(out.Bytes(), &parsed); err != nil {
		t.Fatalf("invalid PreInvocation display fallback JSON %q: %v", out.String(), err)
	}
	if len(parsed.InjectSteps) != 1 || parsed.InjectSteps[0].UserMessage != "" || parsed.InjectSteps[0].SystemMessage == nil {
		t.Fatalf("expected single display-only systemMessage step, got %+v", parsed.InjectSteps)
	}
	sm := parsed.InjectSteps[0].SystemMessage
	if sm.SystemMessage != "" {
		t.Fatalf("display-only systemMessage text must be empty (avoid duplicating model context), got %q", sm.SystemMessage)
	}
	md, _ := sm.Metadata["user_markdown"].(string)
	if !strings.Contains(md, "fallback body") {
		t.Fatalf("expected user_markdown to contain fallback body, got %q", md)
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
