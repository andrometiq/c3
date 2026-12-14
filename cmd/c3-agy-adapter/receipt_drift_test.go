package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"log"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type safeLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *safeLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *safeLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func appendDriftLine(t *testing.T, path, line string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString(line + "\n")
	if closeErr := f.Close(); err != nil || closeErr != nil {
		t.Fatalf("append: %v %v", err, closeErr)
	}
}

func TestReceiptDrift_ThreeConsecutivePreInvocationMissesTriggerAndPublish(t *testing.T) {
	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()
	aConn := ipc.NewConn(aSide)
	bConn := ipc.NewConn(bSide)

	frames := make(chan []byte, 8)
	go func() {
		for {
			raw, err := bConn.ReadFrame()
			if err != nil {
				return
			}
			frames <- raw
		}
	}()

	a := newAdapter()
	a.mcpReady.Store(true)
	a.publishBrokerConnection(aConn)
	a.commitBrokerHello(aConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
	a.deliveryAccepted.Store(true)
	a.setReceiptHostVersion("1.9.42")

	var logs safeLogBuffer
	prevLog := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(prevLog) })

	// Two consecutive grew-but-missed viaPreInvocation observations do not alarm.
	a.recordLiveReceiptOutcome(viaPreInvocation, receiptObservation{grew: true}, true)
	a.recordLiveReceiptOutcome(viaPreInvocation, receiptObservation{grew: true}, true)
	if a.receiptDriftHost() != "" {
		t.Fatal("alarmed before three consecutive misses")
	}

	// Non-growth miss resets the streak.
	a.recordLiveReceiptOutcome(viaPreInvocation, receiptObservation{grew: false}, true)
	a.recordLiveReceiptOutcome(viaPreInvocation, receiptObservation{grew: true}, true)
	a.recordLiveReceiptOutcome(viaPreInvocation, receiptObservation{grew: true}, true)
	if a.receiptDriftHost() != "" {
		t.Fatal("non-consecutive misses triggered drift")
	}

	// Transport error resets the streak.
	a.recordLiveReceiptOutcome("", receiptObservation{}, false)
	a.recordLiveReceiptOutcome(viaPreInvocation, receiptObservation{grew: true}, true)
	a.recordLiveReceiptOutcome(viaPreInvocation, receiptObservation{grew: true}, true)
	if a.receiptDriftHost() != "" {
		t.Fatal("transport failure did not reset streak")
	}

	// Confirmed receipt resets the streak and logs first record once.
	a.recordLiveReceiptOutcome(viaPreInvocation, receiptObservation{grew: true, record: "USER_INPUT"}, false)
	a.deliveryMu.Lock()
	consec := a.receiptDiagnostics.Consecutive
	firstRec := a.receiptDiagnostics.FirstRecord
	a.deliveryMu.Unlock()
	if consec != 0 || firstRec != "USER_INPUT" {
		t.Fatalf("after confirm: Consecutive=%d FirstRecord=%q, want 0 and USER_INPUT", consec, firstRec)
	}
	wantFirst := "first delivery confirmed by record=USER_INPUT (host 1.9.42)"
	if strings.Count(logs.String(), wantFirst) != 1 {
		t.Fatalf("expected single first-record log, got %q", logs.String())
	}

	// Build two misses, then a fetch confirmation (GENERIC) MUST preserve Consecutive.
	a.recordLiveReceiptOutcome(viaPreInvocation, receiptObservation{grew: true}, true)
	a.recordLiveReceiptOutcome(viaPreInvocation, receiptObservation{grew: true}, true)
	a.deliveryMu.Lock()
	a.receiptConfirmed("GENERIC")
	consecAfterFetch := a.receiptDiagnostics.Consecutive
	a.deliveryMu.Unlock()
	if consecAfterFetch != 2 {
		t.Fatalf("fetch confirm altered live Consecutive=%d, want 2", consecAfterFetch)
	}

	hint := ipc.ReceiptShapeHint("1.9.42")
	if strings.Contains(logs.String(), hint) {
		t.Fatal("drift hint logged after only two misses")
	}

	// Third miss triggers drift and logs the hint exactly once.
	a.recordLiveReceiptOutcome(viaPreInvocation, receiptObservation{grew: true}, true)
	if got := a.receiptDriftHost(); got != "1.9.42" {
		t.Fatalf("receiptDriftHost() = %q, want 1.9.42", got)
	}
	if strings.Count(logs.String(), hint) != 1 {
		t.Fatalf("expected single drift hint log, got %q", logs.String())
	}

	// Fourth miss does not duplicate the hint log.
	a.recordLiveReceiptOutcome(viaPreInvocation, receiptObservation{grew: true}, true)
	if strings.Count(logs.String(), hint) != 1 {
		t.Fatalf("duplicate drift hint logged: %q", logs.String())
	}

	// publishReceiptDrift emits diagnostic-only OpDeliveryReport (no "live" field) once per conn.
	a.publishReceiptDrift()
	var raw []byte
	select {
	case raw = <-frames:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for drift DeliveryReport")
	}
	var report ipc.DeliveryReportMsg
	if err := json.Unmarshal(raw, &report); err != nil || report.Op != ipc.OpDeliveryReport || report.ReceiptShapeDrift != "1.9.42" {
		t.Fatalf("unexpected drift report: %s (err=%v)", raw, err)
	}
	var fields map[string]json.RawMessage
	_ = json.Unmarshal(raw, &fields)
	if _, hasLive := fields["live"]; hasLive {
		t.Fatalf("diagnostic-only drift report unexpectedly included live field: %s", raw)
	}

	// Second publish on same conn is deduped.
	a.publishReceiptDrift()
	select {
	case extra := <-frames:
		t.Fatalf("unexpected duplicate drift frame on same conn: %s", extra)
	case <-time.After(80 * time.Millisecond):
	}
}

func TestReceiptDrift_AgentAPIMissNeverIncrementsDrift(t *testing.T) {
	tpath := filepath.Join(t.TempDir(), "transcript_full.jsonl")
	if err := os.WriteFile(tpath, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	prevWait := receiptWaitBudget
	receiptWaitBudget = 30 * time.Millisecond
	t.Cleanup(func() { receiptWaitBudget = prevWait })

	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()
	aConn := ipc.NewConn(aSide)
	bConn := ipc.NewConn(bSide)
	go func() {
		for {
			if _, err := bConn.ReadFrame(); err != nil {
				return
			}
		}
	}()

	a := newAdapter()
	a.mcpReady.Store(true)
	a.publishBrokerConnection(aConn)
	a.commitBrokerHello(aConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
	a.deliveryAccepted.Store(true)
	a.setReceiptHostVersion("1.9.42")
	a.transcriptPath = tpath
	a.push = pushEndpoint{lsAddress: "127.0.0.1:46323", csrfToken: "tok", conversationID: "conv-agentapi"}
	// Simulate mid-turn agentapi delivery where tool steps grow the transcript
	// without recording SYSTEM_MESSAGE before receiptWaitBudget expires.
	a.pushFn = func(_ context.Context, _ pushEndpoint, _ string) error {
		appendDriftLine(t, tpath, `{"type":"TOOL_STEP","status":"DONE","content":"unrelated tool output"}`)
		return nil
	}

	for i := 1; i <= 5; i++ {
		a.executeDeliver(context.Background(), ipc.DeliverMsg{
			Op:         ipc.OpDeliver,
			Token:      "tok-" + string(rune('0'+i)),
			Transport:  "channel",
			DeadlineMS: 5000,
			Inbound:    c3types.Inbound{Channel: "telegram", MessageID: int64(100 + i), Text: "mid-turn msg"},
		})
	}

	a.deliveryMu.Lock()
	diag := a.receiptDiagnostics
	a.deliveryMu.Unlock()
	if diag.Consecutive != 0 || diag.Drift {
		t.Fatalf("agentapi misses incremented drift diagnostics: %+v", diag)
	}
}

func TestReceiptDrift_PreInvocationExecuteDeliverEndToEnd(t *testing.T) {
	tpath := filepath.Join(t.TempDir(), "transcript_full.jsonl")
	if err := os.WriteFile(tpath, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	prevHookWait := hookReceiptWait
	hookReceiptWait = 30 * time.Millisecond
	t.Cleanup(func() { hookReceiptWait = prevHookWait })

	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()
	aConn := ipc.NewConn(aSide)
	bConn := ipc.NewConn(bSide)
	results := make(chan ipc.AttemptResultMsg, 4)
	go func() {
		for {
			raw, err := bConn.ReadFrame()
			if err != nil {
				return
			}
			var res ipc.AttemptResultMsg
			if json.Unmarshal(raw, &res) == nil && res.Op == ipc.OpAttemptResult {
				results <- res
			}
		}
	}()

	a := newAdapter()
	a.mcpReady.Store(true)
	a.publishBrokerConnection(aConn)
	a.commitBrokerHello(aConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
	a.deliveryAccepted.Store(true)
	a.setReceiptHostVersion("1.10.0")
	a.preInvHookSeen.Store(true)
	a.transcriptPath = tpath
	a.push = pushEndpoint{lsAddress: "127.0.0.1:46323", csrfToken: "tok", conversationID: "conv-hook-drift"}

	// Each wake triggers a PreInvocation pop_ui + ui_shown, and writes an
	// unrecognized record shape to the transcript so the file grows without
	// matching USER_INPUT/SYSTEM_MESSAGE.
	a.pushFn = func(_ context.Context, _ pushEndpoint, _ string) error {
		go func() {
			_, claim := a.handlePopUI(context.Background(), pushRegisterReq{
				Op:             "pop_ui",
				ConversationID: "conv-hook-drift",
			})
			appendDriftLine(t, tpath, `{"type":"FUTURE_USER_STEP","content":"message_id=999"}`)
			a.settleUIClaim(claim, true)
		}()
		return nil
	}

	for i := 1; i <= 3; i++ {
		a.executeDeliver(context.Background(), ipc.DeliverMsg{
			Op:         ipc.OpDeliver,
			Token:      "tok-h-" + string(rune('0'+i)),
			Transport:  "channel",
			DeadlineMS: 5000,
			Inbound:    c3types.Inbound{Channel: "telegram", MessageID: int64(900 + i), Text: "hello"},
		})
		select {
		case res := <-results:
			if res.Outcome != "failed" {
				t.Fatalf("attempt %d outcome = %q, want failed", i, res.Outcome)
			}
		case <-time.After(time.Second):
			t.Fatalf("attempt %d timed out waiting for AttemptResult", i)
		}
	}

	if got := a.receiptDriftHost(); got != "1.10.0" {
		t.Fatalf("expected drift after 3 viaPreInvocation misses, got host=%q", got)
	}
}

func TestReceiptDrift_LegacyRenderStateAndHelloAndSessionReset(t *testing.T) {
	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()
	aConn := ipc.NewConn(aSide)
	bConn := ipc.NewConn(bSide)

	frames := make(chan []byte, 4)
	go func() {
		for {
			raw, err := bConn.ReadFrame()
			if err != nil {
				return
			}
			frames <- raw
		}
	}()

	a := newAdapter()
	a.publishBrokerConnection(aConn)
	a.commitBrokerHello(aConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
	// Legacy mode: deliveryAccepted == false.
	a.deliveryMu.Lock()
	a.receiptDiagnostics = receiptDiagnostics{HostVersion: "1.8.3", FirstRecord: "USER_INPUT", Consecutive: 3, Drift: true}
	a.deliveryMu.Unlock()

	a.publishReceiptDrift()
	var raw []byte
	select {
	case raw = <-frames:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for legacy RenderState drift frame")
	}
	var state ipc.RenderStateMsg
	if err := json.Unmarshal(raw, &state); err != nil || state.Op != ipc.OpRenderState || state.State != "" || state.ReceiptShapeDrift != "1.8.3" {
		t.Fatalf("unexpected legacy drift frame: %s (err=%v)", raw, err)
	}

	// OpHello carries ReceiptShapeDrift onto a fresh connection.
	hSide, hPeer := net.Pipe()
	defer hSide.Close()
	defer hPeer.Close()
	a.publishBrokerConnection(ipc.NewConn(hSide))
	helloSeen := make(chan ipc.HelloMsg, 1)
	go func() {
		peer := ipc.NewConn(hPeer)
		f, err := peer.ReadFrame()
		if err != nil {
			return
		}
		var h ipc.HelloMsg
		_ = json.Unmarshal(f, &h)
		helloSeen <- h
		_ = peer.WriteJSON(ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
	}()
	if err := a.hello(); err != nil {
		t.Fatalf("hello err = %v", err)
	}
	gotHello := <-helloSeen
	if gotHello.ReceiptShapeDrift != "1.8.3" {
		t.Fatalf("HelloMsg.ReceiptShapeDrift = %q, want 1.8.3", gotHello.ReceiptShapeDrift)
	}

	// Conversation switch resets drift diagnostics while retaining HostVersion.
	a.convID = "conv-1"
	a.updateConversationMeta("conv-2", "")
	a.deliveryMu.Lock()
	afterSwitch := a.receiptDiagnostics
	a.deliveryMu.Unlock()
	if afterSwitch.Drift || afterSwitch.Consecutive != 0 || afterSwitch.FirstRecord != "" {
		t.Fatalf("conversation switch leaked prior diagnostics: %+v", afterSwitch)
	}
	if afterSwitch.HostVersion != "1.8.3" {
		t.Fatalf("conversation switch lost HostVersion: %q", afterSwitch.HostVersion)
	}
}

func TestReceiptHostVersion_FromInitializeAndWireFallback(t *testing.T) {
	t.Run("from MCP initialize ClientInfo", func(t *testing.T) {
		a := newAdapter()
		serverTx, clientTx := mcp.NewInMemoryTransports()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		session, err := a.buildMCPServer().Connect(ctx, serverTx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		client := mcp.NewClient(&mcp.Implementation{Name: "antigravity-cli", Version: "1.7.99"}, nil)
		peer, err := client.Connect(ctx, clientTx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer peer.Close()

		a.deliveryMu.Lock()
		got := a.receiptDiagnostics.HostVersion
		a.deliveryMu.Unlock()
		if got != "1.7.99" {
			t.Fatalf("HostVersion = %q, want 1.7.99", got)
		}
	})

	t.Run("fallback from upgrade wire InitializeParams", func(t *testing.T) {
		a := newAdapter()
		a.upgrade.wire = &upgradeTransport{
			state: mcp.ServerSessionState{
				InitializeParams: &mcp.InitializeParams{
					ProtocolVersion: "2025-03-26",
					ClientInfo:      &mcp.Implementation{Name: "antigravity-cli", Version: "1.8.0"},
				},
				InitializedParams: &mcp.InitializedParams{},
			},
		}
		a.deliveryMu.Lock()
		a.receiptDiagnostics.Drift = true
		a.deliveryMu.Unlock()
		if got := a.receiptDriftHost(); got != "1.8.0" {
			t.Fatalf("receiptDriftHost() = %q, want 1.8.0 from wire fallback", got)
		}
	})
}

func TestReceiptDrift_CarriesAcrossSelfExecUpgradeAndOlderResumeFallback(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("self-exec is Unix-only")
	}

	t.Run("carries receiptDiagnostics across tryUpgrade and restoreUpgrade", func(t *testing.T) {
		a := newAdapter()
		a.upgrade.wire = newUpgradeTestWire(t)
		a.upgrade.read = func(path string) (buildidentity.Installed, error) {
			return buildidentity.Installed{Path: path, Build: "next-build", Contract: upgradeContract()}, nil
		}
		a.deliveryMu.Lock()
		a.receiptDiagnostics = receiptDiagnostics{
			HostVersion: "1.9.12",
			FirstRecord: "USER_INPUT",
			Consecutive: 3,
			Drift:       true,
		}
		a.deliveryMu.Unlock()

		var execEnv []string
		a.upgrade.exec = func(_ string, _, env []string) error {
			execEnv = env
			return nil
		}
		if reason := a.tryUpgrade(&ipc.UpgradeHint{Path: "/usr/local/bin/c3-agy-adapter", Build: "next-build"}); reason != "" {
			t.Fatalf("tryUpgrade refused: %s", reason)
		}
		var encoded string
		for _, kv := range execEnv {
			if v, ok := strings.CutPrefix(kv, upgradeResumeEnv+"="); ok {
				encoded = v
			}
		}
		if encoded == "" {
			t.Fatal("missing C3_MCP_RESUME_STATE")
		}

		t.Setenv(upgradeResumeEnv, encoded)
		resumed := newAdapter()
		if _, err := resumed.restoreUpgrade([]string{"--mcp-resume"}); err != nil {
			t.Fatalf("restoreUpgrade err = %v", err)
		}
		resumed.deliveryMu.Lock()
		got := resumed.receiptDiagnostics
		resumed.deliveryMu.Unlock()
		want := receiptDiagnostics{HostVersion: "1.9.12", FirstRecord: "USER_INPUT", Consecutive: 3, Drift: true}
		if got != want {
			t.Fatalf("resumed receiptDiagnostics = %+v, want %+v", got, want)
		}
	})

	t.Run("older resume payload recovers HostVersion from MCP InitializeParams", func(t *testing.T) {
		state := upgradeResumeState{
			Contract: upgradeContract(),
			MCP: mcp.ServerSessionState{
				InitializeParams: &mcp.InitializeParams{
					ProtocolVersion: "2025-03-26",
					ClientInfo:      &mcp.Implementation{Name: "antigravity-cli", Version: "1.6.5"},
				},
				InitializedParams: &mcp.InitializedParams{},
			},
		}
		raw, err := json.Marshal(state)
		if err != nil {
			t.Fatal(err)
		}
		t.Setenv(upgradeResumeEnv, base64.StdEncoding.EncodeToString(raw))
		a := newAdapter()
		if _, err := a.restoreUpgrade([]string{"--mcp-resume"}); err != nil {
			t.Fatal(err)
		}
		a.deliveryMu.Lock()
		got := a.receiptDiagnostics.HostVersion
		a.deliveryMu.Unlock()
		if got != "1.6.5" {
			t.Fatalf("HostVersion = %q, want 1.6.5", got)
		}
	})
}

func TestFetchReceiptConfirm_RecordsFirstRecordAndPreservesConsecutive(t *testing.T) {
	dir := t.TempDir()
	fullPath := filepath.Join(dir, "transcript_full.jsonl")
	if err := os.WriteFile(fullPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()
	aConn := ipc.NewConn(aSide)
	bConn := ipc.NewConn(bSide)
	go func() {
		for {
			if _, err := bConn.ReadFrame(); err != nil {
				return
			}
		}
	}()

	a := newAdapter()
	a.publishBrokerConnection(aConn)
	a.commitBrokerHello(aConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
	a.setReceiptHostVersion("1.9.5")
	a.deliveryMu.Lock()
	a.receiptDiagnostics.Consecutive = 2
	const rev = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	members := []ipc.FetchReceiptMember{{RecordID: "rec-1", Revision: rev}}
	trailer := ipc.FetchReceiptStart + "\ngroup lease-fetch-1\nmember rec-1 " + rev + "\n" + ipc.FetchReceiptEnd
	a.deliveryFetchObservers = map[string]*agyFetchObserver{
		"lease-fetch-1": {
			conn:     aConn,
			path:     fullPath,
			token:    "lease-fetch-1",
			members:  members,
			offset:   0,
			deadline: time.Now().Add(time.Minute),
		},
	}
	a.deliveryMu.Unlock()

	entryBytes, _ := json.Marshal(agyTranscriptLine{
		Type:    "GENERIC",
		Status:  "DONE",
		Content: "result\n\n" + trailer,
	})
	appendDriftLine(t, fullPath, string(entryBytes))

	a.pollFetchReceipts()

	a.deliveryMu.Lock()
	diag := a.receiptDiagnostics
	a.deliveryMu.Unlock()
	if diag.FirstRecord != "GENERIC" {
		t.Fatalf("FirstRecord = %q, want GENERIC", diag.FirstRecord)
	}
	if diag.Consecutive != 2 {
		t.Fatalf("Consecutive = %d, want 2 (fetch confirm must preserve live streak)", diag.Consecutive)
	}
}
