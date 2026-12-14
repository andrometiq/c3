package main

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
)

func TestClassifyAgyQuotaError_ResilientAndFalsePositiveSafe(t *testing.T) {
	positives := []struct {
		name      string
		line      string
		wantExact string
		wantReset bool
	}{
		{
			name:      "actual agy errorreport 429 with reset duration",
			line:      `E1213 16:37:58.353316 13480 errorreport.go:287] agent executor error: generating and executing: transport error (ResourceExhausted, HTTP 429): Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 53m9s.: RESOURCE_EXHAUSTED (code 429): Individual quota reached.`,
			wantExact: "⚠️ Antigravity quota/rate limit reached — resets in 53m9s.",
			wantReset: true,
		},
		{
			name:      "reworded prose with only gRPC ResourceExhausted",
			line:      `E1215 09:00:01.000000 42 executor.go:99] turn halted: ResourceExhausted — please wait`,
			wantExact: "⚠️ Antigravity quota/rate limit reached — session paused until limits reset.",
			wantReset: false,
		},
		{
			name:      "reworded prose with HTTP/1.1 429 and retry after",
			line:      `E1215 09:00:01.000000 42 client.go:55] streamGenerateContent failed with HTTP/1.1 429; retry after 12m30s`,
			wantExact: "⚠️ Antigravity quota/rate limit reached — resets in 12m30s.",
			wantReset: true,
		},
		{
			name:      "milliseconds unit not misparsed as minutes",
			line:      `E1215 09:00:01.000000 42 client.go:55] HTTP 429 retry after 500ms`,
			wantExact: "⚠️ Antigravity quota/rate limit reached — resets in 500ms.",
			wantReset: true,
		},
		{
			name:      "months or mb not misparsed as minutes",
			line:      `E1215 09:00:01.000000 42 client.go:55] HTTP 429 resets in 2 months`,
			wantExact: "⚠️ Antigravity quota/rate limit reached — session paused until limits reset.",
			wantReset: false,
		},
		{
			name:      "structured JSON error log with status_code field and clock reset time",
			line:      `{"level":"error","status_code":429,"msg":"model request failed, resets at 3:00 PM UTC"}`,
			wantExact: "⚠️ Antigravity quota/rate limit reached — resets at 3:00 PM UTC.",
			wantReset: true,
		},
		{
			name:      "structured JSON error log with escaped status_code and clock reset time",
			line:      `{"level":"error","msg":"model request failed: \"status_code\": 429, resets at 3:00 PM UTC"}`,
			wantExact: "⚠️ Antigravity quota/rate limit reached — resets at 3:00 PM UTC.",
			wantReset: true,
		},
		{
			name:      "clock reset time does not swallow trailing lowercase words",
			line:      `E1215 09:00:01.000000 42 errorreport.go:287] HTTP 429 resets at 14:30 please wait`,
			wantExact: "⚠️ Antigravity quota/rate limit reached — resets at 14:30.",
			wantReset: true,
		},
		{
			name:      "ISO-8601 reset time with fractional seconds preserved",
			line:      `E1215 09:00:01.000000 42 errorreport.go:287] RESOURCE_EXHAUSTED resets at 2026-12-14T16:30:00.123Z`,
			wantExact: "⚠️ Antigravity quota/rate limit reached — resets at 2026-12-14T16:30:00.123Z.",
			wantReset: true,
		},
		{
			name:      "wording-only fallback with generation context",
			line:      `W1215 09:00:01.000000 42 executor.go:12] generating failed: weekly usage limit exceeded; try again in 2 hours 10 mins`,
			wantExact: "⚠️ Antigravity quota/rate limit reached — resets in 2 hours 10 mins.",
			wantReset: true,
		},
		{
			name:      "capacity exhausted fallback without reset time",
			line:      `ERROR: agent executor error: model capacity exhausted for current tier`,
			wantExact: "⚠️ Antigravity quota/rate limit reached — session paused until limits reset.",
			wantReset: false,
		},
	}

	for _, tc := range positives {
		t.Run("match/"+tc.name, func(t *testing.T) {
			alert, ok := classifyAgyQuotaError(tc.line)
			if !ok {
				t.Fatalf("expected match for %q", tc.line)
			}
			if alert.Message != tc.wantExact {
				t.Fatalf("alert.Message = %q, want %q", alert.Message, tc.wantExact)
			}
			if alert.HasReset != tc.wantReset {
				t.Fatalf("alert.HasReset = %v, want %v", alert.HasReset, tc.wantReset)
			}
		})
	}

	negatives := []struct {
		name string
		line string
	}{
		{
			name: "user prompt echoed in input_loop info line",
			line: `I1214 21:05:06.353190 10615 input_loop.go:145] HandleUserInput called with text: "when agy gives Individual quota reached. Resets in 53m9s. RESOURCE_EXHAUSTED HTTP 429"`,
		},
		{
			name: "non-fatal background writeTrajectoryAcls 429",
			line: `I1213 15:59:40.563739 553186 http_helpers.go:1076] Failed to make code assist backend request (https://example.invalid/v1internal:writeTrajectoryAcls): RESOURCE_EXHAUSTED code 429`,
		},
		{
			name: "non-fatal quota_manager refresh info line",
			line: `I1214 21:06:31.020784 143 quota_manager.go:74] doRefreshQuota: starting reload (force=false)`,
		},
		{
			name: "startup unauthenticated token source error",
			line: `E1214 20:59:48.400626 82 errorreport.go:287] error getting token source: You are not logged into Antigravity.`,
		},
		{
			name: "network unreachable while laptop asleep",
			line: `E1213 15:43:45.760739 532506 errorreport.go:287] Post "https://example.invalid/v1internal:fetchAvailableModels": connect: network is unreachable`,
		},
		{
			name: "unrelated third-party MCP API rate limit without generation context",
			line: `W1214 21:10:00.000000 99 mcp.go:44] GitHub API rate limit exceeded`,
		},
		{
			name: "unrelated parenthesized 429 in warning line",
			line: `W1214 21:10:00.000000 99 parser.go:12] skipped item (429) in list`,
		},
		{
			name: "bare JSON status line without error context",
			line: `    "status": "RESOURCE_EXHAUSTED"`,
		},
	}

	for _, tc := range negatives {
		t.Run("ignore/"+tc.name, func(t *testing.T) {
			if alert, ok := classifyAgyQuotaError(tc.line); ok {
				t.Fatalf("unexpected false positive %+v for %q", alert, tc.line)
			}
		})
	}
}

func TestQuotaLogTailer_EOFSplitLinesTruncationRotationAndIgnoredContinuations(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "cli-20261214_210000.log")
	initial := "I1214 21:00:00.000000 1 server.go:1] Starting language server process with pid 7777\n" +
		"E1214 21:00:01.000000 1 errorreport.go:287] transport error (ResourceExhausted, HTTP 429): Resets in 50m\n"
	if err := os.WriteFile(logPath, []byte(initial), 0o600); err != nil {
		t.Fatal(err)
	}

	var tailer quotaLogTailer
	if !tailer.attach(logPath) {
		t.Fatal("attach failed")
	}
	// Historical error written before attach must NOT replay.
	if alerts, ok := tailer.poll(); !ok || len(alerts) != 0 {
		t.Fatalf("poll after EOF attach = (%+v, %v), want empty", alerts, ok)
	}

	appendLine := func(s string) {
		t.Helper()
		f, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteString(s); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		_ = f.Close()
	}

	// Multi-line continuation of an ignored info record (e.g. writeTrajectoryAcls
	// or multi-line user input) must NOT false-positive on continuation lines.
	appendLine("I1214 21:02:00.000000 1 http_helpers.go:1076] Failed to make code assist backend request (writeTrajectoryAcls): {\n" +
		"  \"error\": \"transport error: HTTP 429 RESOURCE_EXHAUSTED\"\n" +
		"}\n")
	if alerts, ok := tailer.poll(); !ok || len(alerts) != 0 {
		t.Fatalf("ignored multi-line record fired false alert: (%+v, %v)", alerts, ok)
	}

	// Oversized partial line (> quotaWatchMaxCarryBytes) must be discarded cleanly
	// rather than stripping its HandleUserInput head and classifying the tail headless.
	appendLine("I1214 21:03:00.000000 1 input_loop.go:145] HandleUserInput: " + strings.Repeat("x", quotaWatchMaxCarryBytes+128))
	if alerts, ok := tailer.poll(); !ok || len(alerts) != 0 {
		t.Fatalf("oversized partial line emitted early: (%+v, %v)", alerts, ok)
	}
	appendLine(" error: transport error HTTP 429 RESOURCE_EXHAUSTED Resets in 5m\n")
	if alerts, ok := tailer.poll(); !ok || len(alerts) != 0 {
		t.Fatalf("tail of oversized HandleUserInput line fired false alert: (%+v, %v)", alerts, ok)
	}

	// Split real error line across two ticks still matches cleanly.
	appendLine("E1214 21:05:00.000000 1 errorreport.go:287] transport error (ResourceExhausted, ")
	if alerts, ok := tailer.poll(); !ok || len(alerts) != 0 {
		t.Fatalf("partial line emitted early: (%+v, %v)", alerts, ok)
	}
	appendLine("HTTP 429): Resets in 44m10s\n")
	alerts, ok := tailer.poll()
	if !ok || len(alerts) != 1 || !strings.Contains(alerts[0].Message, "resets in 44m10s") {
		t.Fatalf("completed split line = (%+v, %v)", alerts, ok)
	}

	// selectPreferredQuotaAlert keeps the reset-bearing alert even if a generic
	// trailing RESOURCE_EXHAUSTED line appeared in the same tick.
	picked := selectPreferredQuotaAlert([]quotaAlert{
		{Message: "with reset 44m10s", HasReset: true},
		{Message: "generic trailing", HasReset: false},
	})
	if picked.Message != "with reset 44m10s" {
		t.Fatalf("selectPreferredQuotaAlert = %+v, want reset-bearing alert", picked)
	}

	// File truncation resets offset to 0 and detects fresh error.
	truncated := "E1214 21:10:00.000000 1 errorreport.go:287] HTTP 429 Resets in 19m\n"
	if err := os.WriteFile(logPath, []byte(truncated), 0o600); err != nil {
		t.Fatal(err)
	}
	alerts, ok = tailer.poll()
	if !ok || len(alerts) != 1 || !strings.Contains(alerts[0].Message, "resets in 19m") {
		t.Fatalf("after truncation = (%+v, %v)", alerts, ok)
	}

	// Same-path inode replacement (even with larger file size) resets offset to 0.
	rotatedTmp := filepath.Join(dir, "rotated.tmp")
	rotatedBody := strings.Repeat("I1214 21:11:00.000000 1 ok.go:1] pad\n", 10) +
		"E1214 21:11:01.000000 1 errorreport.go:287] HTTP 429 Resets in 7m\n"
	if err := os.WriteFile(rotatedTmp, []byte(rotatedBody), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(rotatedTmp, logPath); err != nil {
		t.Fatal(err)
	}
	alerts, ok = tailer.poll()
	if !ok || len(alerts) != 1 || !strings.Contains(alerts[0].Message, "resets in 7m") {
		t.Fatalf("after inode rotation = (%+v, %v)", alerts, ok)
	}

	// Multi-line glog E-record continuation inherits error context, while I-record continuation stays ignored.
	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString("I1214 21:12:00.000000 1 input_loop.go:145] HandleUserInput called with text:\nResourceExhausted (HTTP 429) Resets in 5m\n")
	_, _ = f.WriteString("E1214 21:12:01.000000 1 errorreport.go:287] request failed:\nResourceExhausted (HTTP 429) Resets in 20m\n")
	_ = f.Close()
	alerts, ok = tailer.poll()
	if !ok || len(alerts) != 1 || !strings.Contains(alerts[0].Message, "resets in 20m") {
		t.Fatalf("multiline error continuation = (%+v, %v), want exactly 1 alert for 20m", alerts, ok)
	}
}

func TestQuotaAlertTracker_CooldownReAlertAndMixedVersionReset(t *testing.T) {
	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()
	aConn := ipc.NewConn(aSide)
	bConn := ipc.NewConn(bSide)

	received := make(chan ipc.SessionAlertMsg, 8)
	go func() {
		for {
			raw, err := bConn.ReadFrame()
			if err != nil {
				return
			}
			var msg ipc.SessionAlertMsg
			if json.Unmarshal(raw, &msg) == nil && msg.Op == ipc.OpSessionAlert {
				received <- msg
			}
		}
	}()

	a := newAdapter()
	a.publishBrokerConnection(aConn)
	// Without session_alert:1 capability, adapter must NOT emit OpSessionAlert.
	a.commitBrokerHello(aConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
	t0 := time.Date(2026, 12, 14, 16, 0, 0, 0, time.UTC)
	if a.emitQuotaAlert(t0, quotaAlert{Message: "blocked by old broker"}) {
		t.Fatal("emitted quota alert when broker did not advertise session_alert:1")
	}

	// Enable session_alert:1 capability.
	a.commitBrokerHello(aConn, ipc.HelloAckMsg{
		Op:                   ipc.OpHelloAck,
		ProtocolVersion:      ipc.ProtocolVersion,
		AcceptedCapabilities: []string{"session_alert:1"},
	})

	// 1. First error fires immediately.
	if !a.emitQuotaAlert(t0, quotaAlert{Message: "alert 1"}) {
		t.Fatal("first quota alert did not send")
	}
	got1 := <-received
	if got1.Kind != "quota_reached" || got1.Message != "alert 1" {
		t.Fatalf("unexpected alert 1: %+v", got1)
	}

	// 2. Burst retries within cooldown are suppressed.
	if a.emitQuotaAlert(t0.Add(2*time.Second), quotaAlert{Message: "burst"}) {
		t.Fatal("burst retry bypassed cooldown")
	}
	if a.emitQuotaAlert(t0.Add(2*time.Minute), quotaAlert{Message: "retry"}) {
		t.Fatal("retry within cooldown bypassed cooldown")
	}

	// 3. New human inbound arriving after last alert arms re-alert once floor (15s) passed.
	a.noteUserInboundForQuotaAlert()
	if a.emitQuotaAlert(t0.Add(5*time.Second), quotaAlert{Message: "too soon"}) {
		t.Fatal("re-alert bypassed 15s inbound floor")
	}
	if !a.emitQuotaAlert(t0.Add(30*time.Second), quotaAlert{Message: "alert after ping"}) {
		t.Fatal("re-alert after new user inbound did not fire")
	}
	got2 := <-received
	if got2.Message != "alert after ping" {
		t.Fatalf("unexpected alert 2: %+v", got2)
	}

	// 4. Subsequent retry without another user inbound stays suppressed until full cooldown.
	if a.emitQuotaAlert(t0.Add(3*time.Minute), quotaAlert{Message: "suppressed"}) {
		t.Fatal("retry after re-alert bypassed cooldown")
	}
	if !a.emitQuotaAlert(t0.Add(30*time.Second+quotaAlertCooldown), quotaAlert{Message: "after cooldown"}) {
		t.Fatal("alert after full cooldown did not fire")
	}
	got3 := <-received
	if got3.Message != "after cooldown" {
		t.Fatalf("unexpected alert 3: %+v", got3)
	}

	// 5. Reconnecting to an older broker clears sessionAlertSupported atomically.
	a.retireBrokerConnection()
	if _, ok := a.sessionAlertConn(); ok {
		t.Fatal("sessionAlertConn remained true after retireBrokerConnection")
	}
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	legacyConn := ipc.NewConn(c1)
	a.publishBrokerConnection(legacyConn)
	if _, ok := a.sessionAlertConn(); ok {
		t.Fatal("sessionAlertConn true before hello commit on new conn")
	}
	a.commitBrokerHello(legacyConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
	if a.emitQuotaAlert(t0.Add(time.Hour), quotaAlert{Message: "must not reach legacy broker"}) {
		t.Fatal("emitted quota alert after reconnecting to broker without session_alert:1")
	}
}

func TestDiscoverAgyLogFile_HeaderAndProc(t *testing.T) {
	logDir := filepath.Join(t.TempDir(), "log")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		t.Fatal(err)
	}
	// PID prefix boundary test: pid 72 must NOT match pid 7265.
	p1 := filepath.Join(logDir, "cli-20261214_200000.log")
	p2 := filepath.Join(logDir, "cli-20261214_205948.log")
	if err := os.WriteFile(p1, []byte("I1214 20:00:00.000000 1 server.go:1] Starting language server process with pid 7265\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p2, []byte("I1214 20:59:48.000000 1 server.go:1] Starting language server process with pid 72\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	if got := discoverAgyLogFileByHeader(72, logDir); got != p2 {
		t.Fatalf("discoverAgyLogFileByHeader(72) = %q, want %q", got, p2)
	}
	if got := discoverAgyLogFileByHeader(7265, logDir); got != p1 {
		t.Fatalf("discoverAgyLogFileByHeader(7265) = %q, want %q", got, p1)
	}
	if got := discoverAgyLogFileByHeader(9999, logDir); got != "" {
		t.Fatalf("discoverAgyLogFileByHeader(9999) = %q, want empty", got)
	}

	if runtime.GOOS != "windows" {
		root := t.TempDir()
		pidDir := filepath.Join(root, "7265")
		fdDir := filepath.Join(pidDir, "fd")
		if err := os.MkdirAll(fdDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(pidDir, "comm"), []byte("agy\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(p1, filepath.Join(fdDir, "1")); err != nil {
			t.Fatal(err)
		}
		if got := discoverAgyLogFileFromProc(root, 7265); got != p1 {
			t.Fatalf("discoverAgyLogFileFromProc = %q, want %q", got, p1)
		}
	}
}
