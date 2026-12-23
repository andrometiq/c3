package main

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func isolateReconnectTest(t *testing.T) {
	t.Helper()
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("C3_AGY_CWD", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	prevRoot := procRoot
	procRoot = t.TempDir()
	t.Cleanup(func() { procRoot = prevRoot })
	origHeadless := agyAncestorCommandLines
	agyAncestorCommandLines = func() [][]string { return nil }
	t.Cleanup(func() { agyAncestorCommandLines = origHeadless })
}

func TestRecoverBroker_SwitchedConversationWhileDisconnectedSkipsStaleReplay(t *testing.T) {
	t.Run("convID switched while disconnected with stale lastAttachStableID", func(t *testing.T) {
		isolateReconnectTest(t)

		clientSide, serverSide := net.Pipe()
		t.Cleanup(func() { _ = clientSide.Close(); _ = serverSide.Close() })

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)

		a := newAdapter()
		a.runCtx = ctx
		a.connectBrokerFn = func() error {
			a.publishBrokerConnection(ipc.NewConn(clientSide))
			return nil
		}

		// Attach was recorded for conv-a, then conversation switched to conv-b
		// while disconnected (leaving a stale stamped LastAttach).
		topicA := int64(281)
		routeA := ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &topicA, Name: "topic-a", Group: "main"}
		a.SetRouteState([]ipc.RouteRef{routeA}, &routeA)
		a.rememberAttachForIdentity(ipc.AttachReq{Op: ipc.OpAttach, CWD: "/work", TopicID: &topicA, Group: "main"}, "conv-a")
		a.pushMu.Lock()
		a.convID = "conv-b"
		a.pushMu.Unlock()

		frames := make(chan []byte, 8)
		serverConn := ipc.NewConn(serverSide)
		go func() {
			// 1. Handshake
			raw, err := serverConn.ReadFrame()
			if err != nil {
				return
			}
			frames <- raw
			_ = serverConn.WriteJSON(ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
			// 2. Subsequent frames
			for {
				f, err := serverConn.ReadFrame()
				if err != nil {
					return
				}
				frames <- f
				if op, _ := ipc.PeekOp(f); op == ipc.OpRecoverSession {
					_ = serverConn.WriteJSON(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Recovered: false})
				}
			}
		}()

		if !a.recoverBroker(ctx) {
			t.Fatal("recoverBroker returned false")
		}
		go a.brokerReader(ctx)

		// First frame is Hello.
		rawHello := <-frames
		if op, _ := ipc.PeekOp(rawHello); op != ipc.OpHello {
			t.Fatalf("first frame = %q, want hello", op)
		}

		// Next frame MUST be OpRecoverSession for conv-b (NO stale OpAttach replay!).
		select {
		case raw := <-frames:
			op, _ := ipc.PeekOp(raw)
			if op != ipc.OpRecoverSession {
				t.Fatalf("second frame = %q (%s), want recover_session (stale attach must NOT replay)", op, raw)
			}
			var req ipc.RecoverSessionReq
			if err := json.Unmarshal(raw, &req); err != nil || req.StableSessionID != "conv-b" {
				t.Fatalf("recover_session = %+v (err=%v), want StableSessionID=conv-b", req, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for switch recover_session")
		}

		// Stale LastAttach, stamp, and routes must be cleared.
		a.RouteMu.Lock()
		la, stamp, topic := a.LastAttach, a.lastAttachStableID, a.AttachedTopic
		a.RouteMu.Unlock()
		if la != nil || stamp != "" || topic != "" {
			t.Fatalf("stale attach/route survived switch reconnect: LastAttach=%+v stamp=%q topic=%q", la, stamp, topic)
		}
	})

	t.Run("presence lock moved while disconnected skips replay and adopts new convID", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("presence locks are Linux-only")
		}
		isolateReconnectTest(t)

		// Parent agy presence lock moved to conv-b while broker was down.
		fakeProc(t, procRoot, os.Getppid(), presenceDir+"conv-b.lock")

		clientSide, serverSide := net.Pipe()
		t.Cleanup(func() { _ = clientSide.Close(); _ = serverSide.Close() })

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)

		a := newAdapter()
		a.runCtx = ctx
		a.connectBrokerFn = func() error {
			a.publishBrokerConnection(ipc.NewConn(clientSide))
			return nil
		}

		a.convID = "conv-a"
		convATranscript := filepath.Join(t.TempDir(), "conv-a-transcript.jsonl")
		if err := os.WriteFile(convATranscript, []byte("{}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		a.transcriptPath = convATranscript
		a.deliveryMu.Lock()
		a.receiptDiagnostics = receiptDiagnostics{HostVersion: "1.9.42", Consecutive: 3, Drift: true}
		a.deliveryMu.Unlock()
		topicA := int64(281)
		routeA := ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &topicA, Name: "topic-a", Group: "main"}
		a.SetRouteState([]ipc.RouteRef{routeA}, &routeA)
		a.rememberAttachForIdentity(ipc.AttachReq{Op: ipc.OpAttach, CWD: "/work", TopicID: &topicA, Group: "main"}, "conv-a")

		frames := make(chan []byte, 8)
		serverConn := ipc.NewConn(serverSide)
		go func() {
			raw, err := serverConn.ReadFrame()
			if err != nil {
				return
			}
			frames <- raw
			_ = serverConn.WriteJSON(ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
			for {
				f, err := serverConn.ReadFrame()
				if err != nil {
					return
				}
				frames <- f
				if op, _ := ipc.PeekOp(f); op == ipc.OpRecoverSession {
					_ = serverConn.WriteJSON(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Recovered: false})
				}
			}
		}()

		if !a.recoverBroker(ctx) {
			t.Fatal("recoverBroker returned false")
		}
		go a.brokerReader(ctx)

		helloRaw := <-frames
		var helloMsg ipc.HelloMsg
		if err := json.Unmarshal(helloRaw, &helloMsg); err != nil {
			t.Fatalf("unmarshal hello: %v", err)
		}
		if helloMsg.ReceiptShapeDrift != "" {
			t.Fatalf("OpHello leaked previous conversation's ReceiptShapeDrift=%q after disconnected switch", helloMsg.ReceiptShapeDrift)
		}
		if offer := ipc.ParseDeliveryOffer(helloMsg.Delivery); offer == nil || offer.Fetch != "consume" {
			t.Fatalf("OpHello leaked previous conversation's transcript into DeliveryOffer.Fetch: %+v", offer)
		}
		select {
		case raw := <-frames:
			var req ipc.RecoverSessionReq
			if err := json.Unmarshal(raw, &req); err != nil || req.Op != ipc.OpRecoverSession || req.StableSessionID != "conv-b" {
				t.Fatalf("expected recover_session for conv-b without stale replay, got %s", raw)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for conv-b recover_session")
		}

		a.pushMu.Lock()
		gotConv, gotTP := a.convID, a.transcriptPath
		a.pushMu.Unlock()
		if gotConv != "conv-b" || gotTP != "" {
			t.Fatalf("expected convID=conv-b and cleared transcriptPath, got conv=%q tp=%q", gotConv, gotTP)
		}
	})
}

func TestRecoverBroker_ToolAttachAndLateLearnWaitBehindReplayEpoch(t *testing.T) {
	isolateReconnectTest(t)

	clientSide, serverSide := net.Pipe()
	t.Cleanup(func() { _ = clientSide.Close(); _ = serverSide.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	a := newAdapter()
	a.runCtx = ctx
	a.learnRecoverArmed.Store(true)
	a.convID = "conv-same"
	topicA := int64(301)
	a.rememberAttachForIdentity(ipc.AttachReq{Op: ipc.OpAttach, CWD: "/work", TopicID: &topicA, Group: "main"}, "conv-same")
	a.connectBrokerFn = func() error {
		a.publishBrokerConnection(ipc.NewConn(clientSide))
		return nil
	}

	serverConn := ipc.NewConn(serverSide)
	helloAckSent := make(chan struct{})
	releaseReplayRead := make(chan struct{})
	type wireFrame struct {
		op  ipc.Op
		raw []byte
	}
	frames := make(chan wireFrame, 8)
	releaseRecoverResp := make(chan struct{})

	go func() {
		// 1. Read OpHello and reply OpHelloAck.
		raw, err := serverConn.ReadFrame()
		if err != nil {
			return
		}
		op, _ := ipc.PeekOp(raw)
		frames <- wireFrame{op: op, raw: raw}
		_ = serverConn.WriteJSON(ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
		close(helloAckSent)

		// Pause reading while replayLastAttachOn(conn) attempts to write its
		// replayed attach onto the unbuffered net.Pipe(), giving the test a
		// deterministic window to invoke toolAttach and recoverLearnedConversation
		// while epoch.ready is still false.
		<-releaseReplayRead

		for {
			f, err := serverConn.ReadFrame()
			if err != nil {
				return
			}
			fop, _ := ipc.PeekOp(f)
			frames <- wireFrame{op: fop, raw: f}
			switch fop {
			case ipc.OpRecoverSession:
				<-releaseRecoverResp
				_ = serverConn.WriteJSON(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Recovered: false})
			case ipc.OpAttach:
				var req ipc.AttachReq
				_ = json.Unmarshal(f, &req)
				if !req.Replay {
					_ = serverConn.WriteJSON(ipc.AttachedMsg{Op: ipc.OpAttached, OK: true, Name: req.Name, Channel: "telegram", ChatID: -100})
				}
			}
		}
	}()

	recoverDone := make(chan bool, 1)
	go func() {
		recoverDone <- a.recoverBroker(ctx)
	}()

	// Wait until OpHelloAck has been delivered and recoverBroker is inside replayLastAttachOn.
	select {
	case f := <-frames:
		if f.op != ipc.OpHello {
			t.Fatalf("first frame = %q, want hello", f.op)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OpHello")
	}
	<-helloAckSent

	// Wait briefly for helloWithReady(false) to finish and enter replayLastAttachOn.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if a.brokerVersion.Load() == int64(ipc.ProtocolVersion) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	// Epoch must still be NOT ready while replayLastAttachOn is in flight.
	if a.currentIdentityEpoch().ready.Load() {
		t.Fatal("epoch.ready became true before replayLastAttachOn completed")
	}

	// Late-learn recovery called during replay must NOT race replay.
	a.recoverLearnedConversation("conv-same")

	// Start a concurrent toolAttach while replayLastAttachOn is blocked writing.
	attachDone := make(chan *mcp.CallToolResult, 1)
	go func() {
		res, err := a.toolAttach(ctx, newRecoveryAttachReq(t, map[string]any{"name": "manual-topic"}))
		if err != nil {
			t.Errorf("toolAttach err: %v", err)
			return
		}
		attachDone <- res
	}()

	// Let toolAttach enter awaitCurrentIdentityEpoch before releasing replay.
	time.Sleep(40 * time.Millisecond)
	close(releaseReplayRead)

	// Frame 2 MUST be the replayed attach (Replay: true).
	select {
	case f := <-frames:
		if f.op != ipc.OpAttach {
			t.Fatalf("frame 2 = %q (%s), want replayed attach", f.op, f.raw)
		}
		var req ipc.AttachReq
		if err := json.Unmarshal(f.raw, &req); err != nil || !req.Replay {
			t.Fatalf("frame 2 was not Replay=true attach: %s", f.raw)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for replayed attach")
	}

	// recoverBroker completes and returns so brokerReader can read responses.
	select {
	case ok := <-recoverDone:
		if !ok {
			t.Fatal("recoverBroker returned false")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("recoverBroker did not return after replay")
	}
	go a.brokerReader(ctx)

	// Frame 3 MUST be OpRecoverSession from async refireRecoverOnReconnect.
	select {
	case f := <-frames:
		if f.op != ipc.OpRecoverSession {
			t.Fatalf("frame 3 = %q (%s), want recover_session before toolAttach", f.op, f.raw)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OpRecoverSession")
	}

	// toolAttach must STILL be waiting while OpRecoverSession is unanswered.
	select {
	case f := <-frames:
		t.Fatalf("toolAttach raced ahead of OpRecoverSession with %q (%s)", f.op, f.raw)
	case <-time.After(80 * time.Millisecond):
	}

	// Answer OpRecoverSession -> now frame 4 MUST be toolAttach's manual attach!
	close(releaseRecoverResp)
	select {
	case f := <-frames:
		if f.op != ipc.OpAttach {
			t.Fatalf("frame 4 = %q (%s), want manual attach", f.op, f.raw)
		}
		var req ipc.AttachReq
		if err := json.Unmarshal(f.raw, &req); err != nil || req.Replay || req.Name != "manual-topic" {
			t.Fatalf("frame 4 = %+v, want manual-topic non-replay attach", req)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for manual toolAttach frame")
	}

	select {
	case res := <-attachDone:
		if res.IsError {
			t.Fatalf("toolAttach failed: %+v", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("toolAttach did not return")
	}

	// Verify toolAttach stamped lastAttachStableID with conv-same.
	a.RouteMu.Lock()
	gotStamp := a.lastAttachStableID
	a.RouteMu.Unlock()
	if gotStamp != "conv-same" {
		t.Fatalf("lastAttachStableID = %q, want conv-same", gotStamp)
	}
}

func TestUpgradeResumeRoundTrip_PreservesAttachStableID(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("self-exec is Unix-only")
	}
	isolateReconnectTest(t)

	a := newAdapter()
	a.upgrade.wire = newUpgradeTestWire(t)
	a.upgrade.read = func(path string) (buildidentity.Installed, error) {
		return buildidentity.Installed{Path: path, Build: "next-build", Contract: upgradeContract()}, nil
	}
	tid := int64(515)
	route := ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &tid, Name: "dev", Group: "main"}
	a.SetRouteState([]ipc.RouteRef{route}, &route)
	a.convID = "conv-stamp-1"
	a.rememberAttachForIdentity(ipc.AttachReq{Op: ipc.OpAttach, CWD: "/work", TopicID: &tid, Group: "main"}, "conv-stamp-1")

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
	resumed.RouteMu.Lock()
	gotStamp := resumed.lastAttachStableID
	gotAttach := resumed.LastAttach
	resumed.RouteMu.Unlock()
	if gotStamp != "conv-stamp-1" || gotAttach == nil || gotAttach.TopicID == nil || *gotAttach.TopicID != tid {
		t.Fatalf("restored attach provenance mismatch: stamp=%q attach=%+v", gotStamp, gotAttach)
	}
}

func TestRecoverBroker_PostReplaySwitchOrdersOldRecoverBeforeNew(t *testing.T) {
	runCase := func(t *testing.T, window string) {
		t.Helper()
		isolateReconnectTest(t)

		clientSide, serverSide := net.Pipe()
		t.Cleanup(func() { _ = clientSide.Close(); _ = serverSide.Close() })

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)

		a := newAdapter()
		a.runCtx = ctx
		a.convID = "conv-a"
		topicA := int64(612)
		routeA := ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &topicA, Name: "topic-a", Group: "main"}
		a.SetRouteState([]ipc.RouteRef{routeA}, &routeA)
		a.rememberAttachForIdentity(ipc.AttachReq{Op: ipc.OpAttach, CWD: "/work", TopicID: &topicA, Group: "main"}, "conv-a")

		a.publishBrokerConnection(ipc.NewConn(clientSide))
		conn := a.rawCurrentConn()

		var recoverOrder []string
		var orderMu sync.Mutex
		secondRecoverDone := make(chan struct{})
		serverConn := ipc.NewConn(serverSide)
		go func() {
			for {
				f, err := serverConn.ReadFrame()
				if err != nil {
					return
				}
				op, _ := ipc.PeekOp(f)
				if op == ipc.OpRecoverSession {
					var req ipc.RecoverSessionReq
					_ = json.Unmarshal(f, &req)
					orderMu.Lock()
					recoverOrder = append(recoverOrder, req.StableSessionID)
					count := len(recoverOrder)
					orderMu.Unlock()
					if req.StableSessionID == "conv-a" {
						_ = serverConn.WriteJSON(ipc.RecoverSessionResp{
							Op: ipc.OpRecoverSessionResult, Recovered: true,
							Channel: "telegram", ChatID: -100, TopicID: &topicA, Name: "topic-a", Group: "main",
						})
					} else {
						_ = serverConn.WriteJSON(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Recovered: false})
					}
					if count == 2 {
						close(secondRecoverDone)
					}
				}
			}
		}()

		replayedFor, switchedTo := a.replayLastAttachOn(conn)
		if replayedFor != "conv-a" || switchedTo != "" {
			t.Fatalf("replayLastAttachOn = (%q, %q), want (conv-a, \"\")", replayedFor, switchedTo)
		}

		if window == "windowA" {
			// Window A: switch happens after replayLastAttachOn unlocked RouteMu
			// but before markBrokerHelloReady clears connHelloPending.
			a.updateConversationMeta("conv-b", "")
			ep := a.markBrokerHelloReadyForReplay(conn, replayedFor)
			go a.brokerReader(ctx)
			a.refireRecoverForOnReconnect(ctx, ep, replayedFor, switchedTo)
		} else {
			// Window B: markBrokerHelloReady runs, then switch happens before
			// refireRecoverForOnReconnect's goroutine runs fireRecoverOnEpoch.
			ep := a.markBrokerHelloReadyForReplay(conn, replayedFor)
			go a.brokerReader(ctx)
			a.updateConversationMeta("conv-b", "")
			a.refireRecoverForOnReconnect(ctx, ep, replayedFor, switchedTo)
		}

		select {
		case <-secondRecoverDone:
		case <-time.After(3 * time.Second):
			orderMu.Lock()
			got := append([]string(nil), recoverOrder...)
			orderMu.Unlock()
			t.Fatalf("%s: timed out waiting for ordered recoveries; got %v", window, got)
		}
		// Wait for the current (conv-b) epoch to finish settling before asserting final state.
		select {
		case <-a.currentIdentityEpoch().gate:
		case <-time.After(2 * time.Second):
			t.Fatalf("%s: timed out waiting for conv-b epoch to settle", window)
		}
		orderMu.Lock()
		got := append([]string(nil), recoverOrder...)
		orderMu.Unlock()
		if len(got) != 2 || got[0] != "conv-a" || got[1] != "conv-b" {
			t.Fatalf("%s: recover order = %v, want [conv-a conv-b]", window, got)
		}
		a.RouteMu.Lock()
		la, stamp := a.LastAttach, a.lastAttachStableID
		a.RouteMu.Unlock()
		if la != nil || stamp != "" {
			t.Fatalf("%s: conv-b inherited stale attach/stamp: la=%+v stamp=%q", window, la, stamp)
		}
		if a.registerNudgePending.Load() {
			t.Fatalf("%s: conv-b inherited registerNudgePending=true from superseded conv-a", window)
		}
	}

	t.Run("windowA before markBrokerHelloReady", func(t *testing.T) { runCase(t, "windowA") })
	t.Run("windowB after markBrokerHelloReady", func(t *testing.T) { runCase(t, "windowB") })

	// Window A + concurrent toolAttach: toolAttach must wait for BOTH conv-a
	// replay recovery AND conv-b switch recovery before writing OpAttach(topic-b).
	t.Run("windowA concurrent toolAttach waits behind conv-b switch", func(t *testing.T) {
		isolateReconnectTest(t)

		clientSide, serverSide := net.Pipe()
		t.Cleanup(func() { _ = clientSide.Close(); _ = serverSide.Close() })

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)

		a := newAdapter()
		a.runCtx = ctx
		a.convID = "conv-a"
		topicA := int64(612)
		topicB := int64(613)
		a.rememberAttachForIdentity(ipc.AttachReq{Op: ipc.OpAttach, CWD: "/work", TopicID: &topicA, Group: "main"}, "conv-a")

		a.publishBrokerConnection(ipc.NewConn(clientSide))
		conn := a.rawCurrentConn()

		var seq []string
		var seqMu sync.Mutex
		convARecoverSeen := make(chan struct{})
		releaseConvA := make(chan struct{})
		allDone := make(chan struct{})

		serverConn := ipc.NewConn(serverSide)
		go func() {
			for {
				f, err := serverConn.ReadFrame()
				if err != nil {
					return
				}
				op, _ := ipc.PeekOp(f)
				switch op {
				case ipc.OpAttach:
					var req ipc.AttachReq
					_ = json.Unmarshal(f, &req)
					seqMu.Lock()
					if req.Replay {
						seq = append(seq, "attach-replay")
					} else {
						seq = append(seq, "attach:"+req.Name)
					}
					seqMu.Unlock()
					if !req.Replay {
						_ = serverConn.WriteJSON(ipc.AttachedMsg{
							Op: ipc.OpAttached, Channel: "telegram", ChatID: -100, TopicID: &topicB, Name: req.Name, Group: "main",
						})
						close(allDone)
					}
				case ipc.OpRecoverSession:
					var req ipc.RecoverSessionReq
					_ = json.Unmarshal(f, &req)
					seqMu.Lock()
					seq = append(seq, "recover:"+req.StableSessionID)
					seqMu.Unlock()
					if req.StableSessionID == "conv-a" {
						close(convARecoverSeen)
						<-releaseConvA
						_ = serverConn.WriteJSON(ipc.RecoverSessionResp{
							Op: ipc.OpRecoverSessionResult, Recovered: true,
							Channel: "telegram", ChatID: -100, TopicID: &topicA, Name: "topic-a", Group: "main",
						})
					} else {
						_ = serverConn.WriteJSON(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Recovered: false})
					}
				}
			}
		}()

		replayedFor, switchedTo := a.replayLastAttachOn(conn)
		a.updateConversationMeta("conv-b", "")
		ep := a.markBrokerHelloReadyForReplay(conn, replayedFor)
		go a.brokerReader(ctx)
		a.refireRecoverForOnReconnect(ctx, ep, replayedFor, switchedTo)

		select {
		case <-convARecoverSeen:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for conv-a recover")
		}
		attachDone := make(chan error, 1)
		go func() {
			_, err := a.toolAttach(ctx, newRecoveryAttachReq(t, map[string]any{"name": "topic-b"}))
			attachDone <- err
		}()
		time.Sleep(25 * time.Millisecond)
		close(releaseConvA)

		select {
		case <-allDone:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for toolAttach after Window A switch")
		}
		if err := <-attachDone; err != nil {
			t.Fatalf("toolAttach err = %v", err)
		}
		seqMu.Lock()
		got := append([]string(nil), seq...)
		seqMu.Unlock()
		want := []string{"attach-replay", "recover:conv-a", "recover:conv-b", "attach:topic-b"}
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("wire order = %v, want %v", got, want)
		}
	})

	// Window B where conv-b switch recover errors: conv-a's replayed route must
	// still be cleared before sending conv-b's recover so conv-b never leaks topic-a.
	t.Run("windowB switch error still clears replayed conv-a routes", func(t *testing.T) {
		isolateReconnectTest(t)

		clientSide, serverSide := net.Pipe()
		t.Cleanup(func() { _ = clientSide.Close(); _ = serverSide.Close() })

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)

		a := newAdapter()
		a.runCtx = ctx
		a.convID = "conv-a"
		topicA := int64(614)
		a.rememberAttachForIdentity(ipc.AttachReq{Op: ipc.OpAttach, CWD: "/work", TopicID: &topicA, Group: "main"}, "conv-a")

		a.publishBrokerConnection(ipc.NewConn(clientSide))
		conn := a.rawCurrentConn()

		serverConn := ipc.NewConn(serverSide)
		go func() {
			for {
				f, err := serverConn.ReadFrame()
				if err != nil {
					return
				}
				op, _ := ipc.PeekOp(f)
				if op == ipc.OpRecoverSession {
					var req ipc.RecoverSessionReq
					_ = json.Unmarshal(f, &req)
					if req.StableSessionID == "conv-a" {
						_ = serverConn.WriteJSON(ipc.RecoverSessionResp{
							Op: ipc.OpRecoverSessionResult, Recovered: true,
							Channel: "telegram", ChatID: -100, TopicID: &topicA, Name: "topic-a", Group: "main",
						})
					} else {
						_ = serverConn.WriteJSON(ipc.RecoverSessionResp{
							Op: ipc.OpRecoverSessionResult, Err: "broker busy",
						})
					}
				}
			}
		}()

		replayedFor, switchedTo := a.replayLastAttachOn(conn)
		ep := a.markBrokerHelloReadyForReplay(conn, replayedFor)
		go a.brokerReader(ctx)
		a.updateConversationMeta("conv-b", "")
		a.refireRecoverForOnReconnect(ctx, ep, replayedFor, switchedTo)

		select {
		case <-a.currentIdentityEpoch().gate:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for conv-b error switch epoch")
		}
		if topic := a.CurrentTopicName(); topic != "" {
			t.Fatalf("conv-b leaked topic %q after Window B recover error", topic)
		}
		if a.registerNudgePending.Load() {
			t.Fatal("conv-b leaked registerNudgePending after Window B recover error")
		}
	})

	// Superseded non-replay epoch (replayedFor == "") must NOT send trailing
	// OpRecoverSession("conv-a") after conv-b already switched.
	t.Run("superseded non-replay epoch does not send stale recover", func(t *testing.T) {
		isolateReconnectTest(t)

		clientSide, serverSide := net.Pipe()
		t.Cleanup(func() { _ = clientSide.Close(); _ = serverSide.Close() })

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)

		a := newAdapter()
		a.runCtx = ctx
		a.convID = "conv-a"
		a.publishBrokerConnection(ipc.NewConn(clientSide))
		conn := a.rawCurrentConn()

		var recovered []string
		var mu sync.Mutex
		convBDone := make(chan struct{})
		serverConn := ipc.NewConn(serverSide)
		go func() {
			for {
				f, err := serverConn.ReadFrame()
				if err != nil {
					return
				}
				if op, _ := ipc.PeekOp(f); op == ipc.OpRecoverSession {
					var req ipc.RecoverSessionReq
					_ = json.Unmarshal(f, &req)
					mu.Lock()
					recovered = append(recovered, req.StableSessionID)
					mu.Unlock()
					_ = serverConn.WriteJSON(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Recovered: false})
					if req.StableSessionID == "conv-b" {
						close(convBDone)
					}
				}
			}
		}()

		epOld := a.markBrokerHelloReadyForReplay(conn, "")
		go a.brokerReader(ctx)
		a.updateConversationMeta("conv-b", "")
		select {
		case <-convBDone:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for conv-b switch recover")
		}
		// Now run the delayed non-replay reconnect recovery for superseded epOld.
		a.fireRecoverOnEpoch(ctx, epOld, "conv-a", "/work", false)
		time.Sleep(30 * time.Millisecond)

		mu.Lock()
		got := append([]string(nil), recovered...)
		mu.Unlock()
		if len(got) != 1 || got[0] != "conv-b" {
			t.Fatalf("superseded non-replay epoch sent stale recover: got %v, want [conv-b]", got)
		}
	})
}
