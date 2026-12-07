package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/agyhandoff"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/sessionhandoff"
)

const liveTestOwnerKey = "agy_abcdef12_4321_99999"

func setupLiveHandoffDirs(t *testing.T) {
	t.Helper()
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "")
	t.Setenv("ANTIGRAVITY_AGENTAPI_EXE", "")
	restore := agyhandoff.SetDirForTesting(filepath.Join(t.TempDir(), "agy-live"))
	t.Cleanup(restore)
}

func TestHello_ReportsRenderStateByLiveTarget(t *testing.T) {
	cases := []struct {
		name             string
		withTarget       bool
		wantState        string
		wantCannotRender bool
		wantReasonSubstr string
	}{
		{"no live target -> queue_only", false, ipc.RenderQueueOnly, true, "awaiting Antigravity session hook"},
		{"live target ready -> capable", true, ipc.RenderCapable, false, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setupLiveHandoffDirs(t)
			c1, c2 := net.Pipe()
			defer c1.Close()
			defer c2.Close()

			a := newAdapter()
			if tc.withTarget {
				a.liveTarget = &agyLiveTarget{
					ConversationID: "conv-1",
					LSAddress:      "127.0.0.1:41000",
					CSRFToken:      "tok-secret-hello",
					UnixNano:       100,
				}
			}
			a.publishBrokerConnection(ipc.NewConn(c1))
			peer := ipc.NewConn(c2)

			errCh := make(chan error, 1)
			go func() { errCh <- a.hello() }()

			raw, err := peer.ReadFrame()
			if err != nil {
				t.Fatal(err)
			}
			var h ipc.HelloMsg
			if err := json.Unmarshal(raw, &h); err != nil {
				t.Fatal(err)
			}
			if h.RenderState != tc.wantState || h.CannotRenderChannels != tc.wantCannotRender {
				t.Fatalf("hello = (state=%q cannotRender=%v reason=%q), want (state=%q cannotRender=%v)",
					h.RenderState, h.CannotRenderChannels, h.RenderReason, tc.wantState, tc.wantCannotRender)
			}
			if tc.wantReasonSubstr != "" && !strings.Contains(h.RenderReason, tc.wantReasonSubstr) {
				t.Fatalf("RenderReason = %q, want substring %q", h.RenderReason, tc.wantReasonSubstr)
			}
			if err := peer.WriteJSON(ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion}); err != nil {
				t.Fatal(err)
			}
			if err := <-errCh; err != nil {
				t.Fatalf("hello failed: %v", err)
			}
		})
	}
}

func TestWatchForAgyHandoff_DiscoversEndpointAndRecoversAndSwitchesConversation(t *testing.T) {
	setupLiveHandoffDirs(t)
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	a := newAdapter()
	a.ownerKey = liveTestOwnerKey
	a.handoffUnresolvedInterval = 15 * time.Millisecond
	a.handoffResolvedInterval = 20 * time.Millisecond
	a.publishBrokerConnection(ipc.NewConn(c1))
	a.markCurrentIdentityEpochReady()
	a.publishedRoute = ipc.RenderRoute{State: ipc.RenderQueueOnly, Reason: agyRenderReasonAwaitingHook}

	frames := make(chan []byte, 16)
	peer := ipc.NewConn(c2)
	go func() {
		for {
			raw, err := peer.ReadFrame()
			if err != nil {
				return
			}
			frames <- raw
			if op, _ := ipc.PeekOp(raw); op == ipc.OpRecoverSession {
				respRaw, _ := json.Marshal(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Recovered: false})
				a.dispatchRecoverSessionResult(respRaw)
			}
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go a.watchForAgyHandoff(ctx)

	// Hook writes initial endpoint + sessionhandoff.
	if err := sessionhandoff.Write(liveTestOwnerKey, sessionhandoff.Entry{
		StableSessionID: "conv-first",
		CWD:             "/proj/one",
		UnixNano:        1000,
	}); err != nil {
		t.Fatal(err)
	}
	if err := agyhandoff.Write(liveTestOwnerKey, agyhandoff.LiveEndpoint{
		ConversationID: "conv-first",
		LSAddress:      "127.0.0.1:41111",
		CSRFToken:      "tok-first",
		UnixNano:       1000,
	}); err != nil {
		t.Fatal(err)
	}

	var sawRenderCapable, sawFirstRecover bool
	deadline := time.After(3 * time.Second)
	for !(sawRenderCapable && sawFirstRecover) {
		select {
		case raw := <-frames:
			op, _ := ipc.PeekOp(raw)
			switch op {
			case ipc.OpRenderState:
				var rs ipc.RenderStateMsg
				_ = json.Unmarshal(raw, &rs)
				if rs.State == ipc.RenderCapable {
					sawRenderCapable = true
				}
			case ipc.OpRecoverSession:
				var req ipc.RecoverSessionReq
				_ = json.Unmarshal(raw, &req)
				if req.StableSessionID == "conv-first" {
					sawFirstRecover = true
				}
			}
		case <-deadline:
			t.Fatalf("timed out waiting for render_state=%v recover=%v", sawRenderCapable, sawFirstRecover)
		}
	}

	// Hook updates to a second conversation ID mid-session.
	if err := agyhandoff.Write(liveTestOwnerKey, agyhandoff.LiveEndpoint{
		ConversationID: "conv-second",
		LSAddress:      "127.0.0.1:41111",
		CSRFToken:      "tok-second",
		UnixNano:       2000,
	}); err != nil {
		t.Fatal(err)
	}

	deadline = time.After(3 * time.Second)
	for {
		select {
		case raw := <-frames:
			if op, _ := ipc.PeekOp(raw); op == ipc.OpRecoverSession {
				var req ipc.RecoverSessionReq
				_ = json.Unmarshal(raw, &req)
				if req.StableSessionID == "conv-second" {
					return
				}
			}
		case <-deadline:
			t.Fatal("timed out waiting for OpRecoverSession on conversation switch")
		}
	}
}

func TestHandleInbound_SuccessAcksAndEventDoesNotAck(t *testing.T) {
	setupLiveHandoffDirs(t)
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	a := newAdapter()
	a.conn = ipc.NewConn(c1)
	a.brokerVersion.Store(int64(ipc.ProtocolVersion))
	a.liveTarget = &agyLiveTarget{
		ConversationID: "conv-live",
		LSAddress:      "127.0.0.1:42000",
		CSRFToken:      "tok-secret-abc",
		UnixNano:       100,
	}

	var injectedTexts []string
	a.injectRunner = func(_ context.Context, target agyLiveTarget, text string) error {
		injectedTexts = append(injectedTexts, text)
		return nil
	}

	frames := make(chan []byte, 4)
	peer := ipc.NewConn(c2)
	go func() {
		for {
			raw, err := peer.ReadFrame()
			if err != nil {
				return
			}
			frames <- raw
		}
	}()

	// 1. Human text message with attachment and pending nudge -> injected + acked.
	a.handleInbound(context.Background(), &ipc.InboundMsg{
		Op: ipc.OpInbound,
		Inbound: c3types.Inbound{
			Channel:   "telegram",
			ChatID:    -100,
			MessageID: 77,
			Sender:    c3types.Sender{Username: "alice"},
			Text:      "check this log",
			Attachments: []c3types.Attachment{
				{Kind: "document", FileID: "file-123", Name: "app.log"},
			},
		},
		Covered:       2,
		Pending:       3,
		DeliveryToken: "dtok-77",
	})

	select {
	case raw := <-frames:
		var ack ipc.InboundDeliveredMsg
		if err := json.Unmarshal(raw, &ack); err != nil {
			t.Fatal(err)
		}
		if ack.Op != ipc.OpInboundDelivered || !ack.OK || ack.UpdateID != 77 || ack.Count != 2 || ack.DeliveryToken != "dtok-77" {
			t.Fatalf("unexpected ack: %+v", ack)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected OpInboundDelivered after successful live push")
	}
	if len(injectedTexts) != 1 ||
		!strings.Contains(injectedTexts[0], "[Telegram]") ||
		!strings.Contains(injectedTexts[0], "check this log") ||
		!strings.Contains(injectedTexts[0], "file-123") ||
		!strings.Contains(injectedTexts[0], "3 pending") {
		t.Fatalf("unexpected injected prompt: %q", injectedTexts)
	}

	// 2. Synthesized channel event -> injected with poll content, NEVER acked.
	a.handleInbound(context.Background(), &ipc.InboundMsg{
		Op: ipc.OpInbound,
		Inbound: c3types.Inbound{
			Channel:   "telegram",
			ChatID:    -100,
			MessageID: 88,
			Kind:      c3types.InboundPollResult,
			Event: &c3types.InboundEvent{
				PollResult: &c3types.PollResult{
					Question:    "Ship it?",
					TotalVoters: 2,
					Options:     []c3types.PollOptionTally{{Text: "Yes", VoterCount: 2}},
					IsClosed:    true,
				},
			},
		},
		Covered: 1,
	})
	if len(injectedTexts) != 2 || !strings.Contains(injectedTexts[1], "Ship it?") {
		t.Fatalf("unexpected event prompt: %q", injectedTexts)
	}
	select {
	case raw := <-frames:
		t.Fatalf("synthesized event must NEVER emit an ack frame, got: %s", raw)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestHandleInbound_FailureRetriesNewerHandoffAndDowngradesOnPersistentFailure(t *testing.T) {
	t.Run("retry succeeds when newer handoff exists", func(t *testing.T) {
		setupLiveHandoffDirs(t)
		c1, c2 := net.Pipe()
		defer c1.Close()
		defer c2.Close()

		a := newAdapter()
		a.ownerKey = liveTestOwnerKey
		a.conn = ipc.NewConn(c1)
		a.brokerVersion.Store(int64(ipc.ProtocolVersion))
		a.liveTarget = &agyLiveTarget{
			ConversationID: "conv-1",
			LSAddress:      "127.0.0.1:41001",
			CSRFToken:      "tok-old",
			UnixNano:       100,
		}
		// Write newer endpoint before the first call fails.
		if err := agyhandoff.Write(liveTestOwnerKey, agyhandoff.LiveEndpoint{
			ConversationID: "conv-1",
			LSAddress:      "127.0.0.1:41002",
			CSRFToken:      "tok-new",
			UnixNano:       200,
		}); err != nil {
			t.Fatal(err)
		}

		var calls atomic.Int32
		a.injectRunner = func(_ context.Context, target agyLiveTarget, _ string) error {
			n := calls.Add(1)
			if n == 1 {
				return errors.New("stale port")
			}
			if target.LSAddress != "127.0.0.1:41002" || target.CSRFToken != "tok-new" {
				t.Errorf("retry did not use refreshed endpoint: %+v", target)
			}
			return nil
		}

		frames := make(chan []byte, 4)
		peer := ipc.NewConn(c2)
		go func() {
			for {
				raw, err := peer.ReadFrame()
				if err != nil {
					return
				}
				frames <- raw
			}
		}()

		a.handleInbound(context.Background(), &ipc.InboundMsg{
			Op:            ipc.OpInbound,
			Inbound:       c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: 91, Text: "retry me"},
			Covered:       1,
			DeliveryToken: "dtok-91",
		})
		if calls.Load() != 2 {
			t.Fatalf("inject calls = %d, want 2", calls.Load())
		}
		select {
		case raw := <-frames:
			var ack ipc.InboundDeliveredMsg
			_ = json.Unmarshal(raw, &ack)
			if ack.Op != ipc.OpInboundDelivered || ack.UpdateID != 91 {
				t.Fatalf("expected ack after retry, got %s", raw)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("missing ack after retry success")
		}
	})

	t.Run("persistent failure does not ack and downgrades to queue_only", func(t *testing.T) {
		setupLiveHandoffDirs(t)
		sink := captureProtoLog(t)
		c1, c2 := net.Pipe()
		defer c1.Close()
		defer c2.Close()

		a := newAdapter()
		a.ownerKey = liveTestOwnerKey
		a.conn = ipc.NewConn(c1)
		a.brokerVersion.Store(int64(ipc.ProtocolVersion))
		a.publishedRoute = ipc.RenderRoute{State: ipc.RenderCapable}
		a.liveTarget = &agyLiveTarget{
			ConversationID: "conv-1",
			LSAddress:      "127.0.0.1:41001",
			CSRFToken:      "tok-super-secret-do-not-log",
			UnixNano:       100,
		}
		a.injectRunner = func(_ context.Context, _ agyLiveTarget, _ string) error {
			return errors.New("connection refused")
		}

		frames := make(chan []byte, 4)
		peer := ipc.NewConn(c2)
		go func() {
			for {
				raw, err := peer.ReadFrame()
				if err != nil {
					return
				}
				frames <- raw
			}
		}()

		a.handleInbound(context.Background(), &ipc.InboundMsg{
			Op:            ipc.OpInbound,
			Inbound:       c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: 92, Text: "hold me"},
			Covered:       1,
			DeliveryToken: "dtok-92",
		})

		select {
		case raw := <-frames:
			var rs ipc.RenderStateMsg
			if err := json.Unmarshal(raw, &rs); err != nil {
				t.Fatal(err)
			}
			if rs.Op != ipc.OpRenderState || rs.State != ipc.RenderQueueOnly {
				t.Fatalf("expected OpRenderState queue_only downgrade, got %s", raw)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("expected OpRenderState downgrade frame on failure")
		}
		// Ensure NO OpInboundDelivered arrived.
		select {
		case raw := <-frames:
			t.Fatalf("failed inject must NOT ack, got extra frame: %s", raw)
		case <-time.After(100 * time.Millisecond):
		}
		if strings.Contains(sink.String(), "tok-super-secret-do-not-log") {
			t.Fatalf("CSRF token leaked into adapter logs")
		}
	})
}

func TestExecAgentAPISendMessage_EnvOnlyAndJSONErrorCheck(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell script test helper")
	}

	dir := t.TempDir()
	recordFile := filepath.Join(dir, "invoked.txt")
	fakeAgy := filepath.Join(dir, "agy")
	script := `#!/bin/sh
set -eu
{
  printf 'ARGC=%d\n' "$#"
  for arg in "$@"; do
    printf 'ARG=%s\n' "$arg"
  done
  printf 'LS=%s\n' "${ANTIGRAVITY_LS_ADDRESS:-}"
  printf 'CSRF=%s\n' "${ANTIGRAVITY_CSRF_TOKEN:-}"
} > "` + recordFile + `"
case "${FAKE_AGY_MODE:-ok}" in
  ok)
    echo '{"ok":true,"error":""}'
    exit 0
    ;;
  json_err)
    echo '{"error":"server rejected tok-very-secret"}'
    exit 0
    ;;
  stderr_err)
    echo '{"error":"stderr failure"}' >&2
    exit 0
    ;;
  exit_fail)
    echo 'fatal error with tok-very-secret' >&2
    exit 1
    ;;
esac
`
	if err := os.WriteFile(fakeAgy, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}

	target := agyLiveTarget{
		ConversationID: "conv-exec-1",
		LSAddress:      "127.0.0.1:45678",
		CSRFToken:      "tok-very-secret",
		AgentAPIExe:    fakeAgy,
	}

	t.Run("success passes secret in env only", func(t *testing.T) {
		t.Setenv("FAKE_AGY_MODE", "ok")
		if err := execAgentAPISendMessage(context.Background(), target, "[Telegram] hi there"); err != nil {
			t.Fatalf("execAgentAPISendMessage failed: %v", err)
		}
		raw, err := os.ReadFile(recordFile)
		if err != nil {
			t.Fatal(err)
		}
		rec := string(raw)
		for _, want := range []string{
			"ARGC=5",
			"ARG=agentapi",
			"ARG=send-message",
			"ARG=--title=C3",
			"ARG=conv-exec-1",
			"ARG=[Telegram] hi there",
			"LS=127.0.0.1:45678",
			"CSRF=tok-very-secret",
		} {
			if !strings.Contains(rec, want) {
				t.Fatalf("invocation record missing %q:\n%s", want, rec)
			}
		}
		for _, line := range strings.Split(rec, "\n") {
			if strings.HasPrefix(line, "ARG=") && strings.Contains(line, "tok-very-secret") {
				t.Fatalf("CSRF token leaked into argv: %s", line)
			}
		}
	})

	t.Run("exit 0 with json error fails and redacts secret", func(t *testing.T) {
		t.Setenv("FAKE_AGY_MODE", "json_err")
		err := execAgentAPISendMessage(context.Background(), target, "hi")
		if err == nil {
			t.Fatal("expected error for JSON error field")
		}
		if strings.Contains(err.Error(), "tok-very-secret") {
			t.Fatalf("error leaked CSRF token: %v", err)
		}
	})

	t.Run("exit 0 with stderr json error fails", func(t *testing.T) {
		t.Setenv("FAKE_AGY_MODE", "stderr_err")
		if err := execAgentAPISendMessage(context.Background(), target, "hi"); err == nil {
			t.Fatal("expected error for stderr JSON error field")
		}
	})

	t.Run("non-zero exit fails and redacts secret", func(t *testing.T) {
		t.Setenv("FAKE_AGY_MODE", "exit_fail")
		err := execAgentAPISendMessage(context.Background(), target, "hi")
		if err == nil {
			t.Fatal("expected error for non-zero exit")
		}
		if strings.Contains(err.Error(), "tok-very-secret") {
			t.Fatalf("error leaked CSRF token: %v", err)
		}
	})
}
