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
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type recordingMCPConn struct {
	mu      sync.Mutex
	writes  []jsonrpc.Message
	failErr error
}

func (c *recordingMCPConn) Read(ctx context.Context) (jsonrpc.Message, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (c *recordingMCPConn) Write(_ context.Context, msg jsonrpc.Message) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failErr != nil {
		return c.failErr
	}
	c.writes = append(c.writes, msg)
	return nil
}

func (c *recordingMCPConn) Close() error      { return nil }
func (c *recordingMCPConn) SessionID() string { return "" }

func (c *recordingMCPConn) snapshot() []jsonrpc.Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]jsonrpc.Message, len(c.writes))
	copy(out, c.writes)
	return out
}

type batch2cMCPTransport struct {
	conn mcp.Connection
}

func (t *batch2cMCPTransport) Connect(context.Context) (mcp.Connection, error) {
	return t.conn, nil
}

// unreadConn is a host that doesn't read.
type unreadConn struct{ mcp.Connection }

func (unreadConn) Write(ctx context.Context, _ jsonrpc.Message) error { <-ctx.Done(); return ctx.Err() }

func TestNotifyGivesUpOnAHostThatDoesNotRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		transport := newNotifyTransport(&batch2cMCPTransport{conn: unreadConn{}})
		if _, err := transport.Connect(t.Context()); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		start := time.Now()
		if err := transport.Notify(ctx, "notifications/message", nil); err == nil || time.Since(start) != 15*time.Second {
			t.Errorf("%v after %v, want an error after 15 s", err, time.Since(start))
		}
	})
}

func TestUpgradeNotice_HeldUntilMCPInitializedAndRetriedOnNotifyError(t *testing.T) {
	a := newAdapter()
	rec := &recordingMCPConn{}
	a.transport = newNotifyTransport(&batch2cMCPTransport{conn: rec})
	if _, err := a.transport.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	var pushed []string
	var pushMu sync.Mutex
	pushDone := make(chan struct{}, 1)
	a.push = pushEndpoint{lsAddress: "127.0.0.1:46323", csrfToken: "tok", conversationID: "conv-up"}
	a.pushFn = func(_ context.Context, _ pushEndpoint, text string) error {
		pushMu.Lock()
		pushed = append(pushed, text)
		pushMu.Unlock()
		select {
		case pushDone <- struct{}{}:
		default:
		}
		return nil
	}

	// Non-matching events must not be held.
	if a.holdUpgradeNotice(ipc.InboundMsg{Inbound: c3types.Inbound{Kind: c3types.InboundMessage, Text: "hi"}}) {
		t.Fatal("held non-system inbound")
	}
	if a.holdUpgradeNotice(ipc.InboundMsg{Inbound: c3types.Inbound{
		Kind:  c3types.InboundSystem,
		Event: &c3types.InboundEvent{System: &c3types.SystemEvent{Source: "c3-broker", Title: "Other", Message: "ignore"}},
	}}) {
		t.Fatal("held unrelated system event")
	}

	const noticeText = "C3 was updated to next. Reconnect c3 to switch."
	held := a.holdUpgradeNotice(ipc.InboundMsg{Inbound: c3types.Inbound{
		Kind: c3types.InboundSystem,
		Event: &c3types.InboundEvent{System: &c3types.SystemEvent{
			Source:  "c3-broker",
			Title:   "C3 adapter update",
			Message: noticeText,
		}},
	}})
	if !held {
		t.Fatal("expected C3 adapter update notice to be held")
	}

	// Before MCP initialization: must stay held and emit nothing.
	a.flushUpgradeNotice()
	if got := rec.snapshot(); len(got) != 0 {
		t.Fatalf("emitted notice before MCP initialization: %+v", got)
	}

	// Ready, but Notify fails: notice must NOT be cleared so it retries later.
	a.mcpReady.Store(true)
	rec.mu.Lock()
	rec.failErr = errors.New("stdout temporarily unavailable")
	rec.mu.Unlock()
	a.flushUpgradeNotice()
	a.upgrade.noticeMu.Lock()
	stillHeld := a.upgrade.notice
	a.upgrade.noticeMu.Unlock()
	if stillHeld != noticeText {
		t.Fatalf("notice cleared after failed Notify: got %q, want %q", stillHeld, noticeText)
	}

	// Notify succeeds: emits once, clears notice, and pushes text when push is armed.
	rec.mu.Lock()
	rec.failErr = nil
	rec.mu.Unlock()
	a.flushUpgradeNotice()
	a.flushUpgradeNotice()

	writes := rec.snapshot()
	if len(writes) != 1 {
		t.Fatalf("expected exactly 1 notification write, got %d", len(writes))
	}
	req, ok := writes[0].(*jsonrpc.Request)
	if !ok || req.Method != "notifications/message" {
		t.Fatalf("unexpected notification frame: %#v", writes[0])
	}
	var params struct {
		Level  string `json:"level"`
		Logger string `json:"logger"`
		Data   string `json:"data"`
	}
	if err := json.Unmarshal(req.Params, &params); err != nil {
		t.Fatalf("unmarshal params: %v", err)
	}
	if params.Level != "warning" || params.Logger != "c3" || params.Data != noticeText {
		t.Fatalf("unexpected notification params: %+v", params)
	}
	select {
	case <-pushDone:
	case <-time.After(2 * time.Second):
		t.Fatal("expected armed push to receive upgrade notice")
	}
	pushMu.Lock()
	defer pushMu.Unlock()
	if len(pushed) != 1 || !strings.Contains(pushed[0], noticeText) {
		t.Fatalf("unexpected pushed notices: %v", pushed)
	}
}

func TestDeliveryReadinessGate_GatedUntilMCPInitialized(t *testing.T) {
	tpath := filepath.Join(t.TempDir(), "transcript_full.jsonl")
	if err := os.WriteFile(tpath, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()
	aConn := ipc.NewConn(aSide)
	bConn := ipc.NewConn(bSide)

	a := newAdapter()
	a.PublishConn(aConn)
	a.transcriptPath = tpath
	a.push = pushEndpoint{lsAddress: "127.0.0.1:46323", csrfToken: "tok", conversationID: "conv-gate"}
	a.pushFn = func(context.Context, pushEndpoint, string) error { return nil }

	// Pre-init assertions: even with push armed and transcript readable, live
	// delivery and fetch_receipt remain gated on host MCP initialization.
	if got := a.deliveryHostReason(); got != "host MCP initialization pending" {
		t.Fatalf("deliveryHostReason = %q, want host MCP initialization pending", got)
	}
	if facts := a.deliveryFacts(); facts.Channel.Eligible || facts.Channel.Reason != "host MCP initialization pending" {
		t.Fatalf("pre-init deliveryFacts = %+v", facts)
	}
	if a.deliveryFetchEligible() {
		t.Fatal("deliveryFetchEligible() = true before MCP initialized")
	}

	helloCh := make(chan ipc.HelloMsg, 1)
	reportCh := make(chan ipc.DeliveryReportMsg, 4)
	attemptCh := make(chan ipc.AttemptResultMsg, 2)
	go func() {
		raw, err := bConn.ReadFrame()
		if err != nil {
			return
		}
		var hello ipc.HelloMsg
		_ = json.Unmarshal(raw, &hello)
		helloCh <- hello
		_ = bConn.WriteJSON(ipc.HelloAckMsg{
			Op:                   ipc.OpHelloAck,
			ProtocolVersion:      ipc.ProtocolVersion,
			AcceptedCapabilities: []string{"event_push_renders:1"},
			Delivery:             &ipc.DeliveryAcceptance{Version: 1, Modes: []string{"channel"}},
		})
		for {
			f, err := bConn.ReadFrame()
			if err != nil {
				return
			}
			op, _ := ipc.PeekOp(f)
			switch op {
			case ipc.OpDeliveryReport:
				var rep ipc.DeliveryReportMsg
				if ipc.StrictJSON(f, &rep) == nil {
					reportCh <- rep
				}
			case ipc.OpAttemptResult:
				var res ipc.AttemptResultMsg
				if ipc.StrictJSON(f, &res) == nil {
					attemptCh <- res
				}
			}
		}
	}()

	if err := a.hello(); err != nil {
		t.Fatalf("hello: %v", err)
	}
	hello := <-helloCh
	if !hello.CannotRenderChannels || hello.RenderState != ipc.RenderQueueOnly || hello.RenderReason != "host MCP initialization pending" {
		t.Fatalf("pre-init hello advertised live delivery: %+v", hello)
	}
	offer := ipc.ParseDeliveryOffer(hello.Delivery)
	if offer == nil || offer.Live.Channel.Eligible || offer.Fetch != "consume" {
		t.Fatalf("pre-init offer = %+v, want ineligible + Fetch=consume", offer)
	}
	pin0 := <-reportCh
	if pin0.Live.Channel.Eligible || pin0.Live.Channel.Reason != "host MCP initialization pending" {
		t.Fatalf("pre-init pin0 report = %+v", pin0)
	}

	// Pre-init handleDeliver must fail immediately instead of delivering.
	deliverRaw, _ := json.Marshal(ipc.DeliverMsg{
		Op: ipc.OpDeliver, Token: "tok-preinit", Transport: "channel", DeadlineMS: 5000,
		Inbound: c3types.Inbound{Channel: "telegram", MessageID: 71, Text: "too early"},
	})
	a.handleDeliver(deliverRaw)
	select {
	case res := <-attemptCh:
		if res.Token != "tok-preinit" || res.Outcome != "failed" || res.Reason != "host MCP initialization pending" {
			t.Fatalf("unexpected pre-init attempt_result: %+v", res)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for pre-init handleDeliver refusal")
	}

	// Queue an incompatible-build upgrade notice before MCP handshake completes.
	const upNotice = "C3 was updated to next. Reconnect c3."
	a.holdUpgradeNotice(ipc.InboundMsg{Inbound: c3types.Inbound{
		Kind: c3types.InboundSystem,
		Event: &c3types.InboundEvent{System: &c3types.SystemEvent{
			Source: "c3-broker", Title: "C3 adapter update", Message: upNotice,
		}},
	}})

	// Drive real MCP handshake over in-memory transport:
	// 1. initialize alone must NOT unlock readiness or flush upgrade notice.
	// 2. notifications/initialized unlocks readiness, publishes DeliveryReport,
	//    and flushes the held upgrade notice.
	clientT, serverT := mcp.NewInMemoryTransports()
	a.transport = newNotifyTransport(serverT)
	srv := a.buildMCPServer()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Run(ctx, a.transport)
	}()
	host, err := clientT.Connect(ctx)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	defer func() {
		cancel()
		_ = host.Close()
		<-done
	}()

	id, err := jsonrpc.MakeID(float64(1))
	if err != nil {
		t.Fatal(err)
	}
	initReq := &jsonrpc.Request{
		ID:     id,
		Method: "initialize",
		Params: json.RawMessage(`{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test-host","version":"1.0.0"}}`),
	}
	if err := host.Write(ctx, initReq); err != nil {
		t.Fatal(err)
	}
	initResp, err := host.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if resp, ok := initResp.(*jsonrpc.Response); !ok || resp.Error != nil {
		t.Fatalf("unexpected initialize response: %#v", initResp)
	}
	if a.mcpInitialized() || a.deliveryFacts().Channel.Eligible {
		t.Fatal("initialize alone must not mark MCP ready")
	}

	if err := host.Write(ctx, &jsonrpc.Request{Method: "notifications/initialized"}); err != nil {
		t.Fatal(err)
	}

	// Broker should automatically receive the ready OpDeliveryReport.
	select {
	case rep := <-reportCh:
		if !rep.Live.Channel.Eligible || !rep.Live.Channel.EventPushRenders {
			t.Fatalf("post-initialized DeliveryReport = %+v, want eligible", rep)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for post-initialized OpDeliveryReport")
	}
	if !a.deliveryFetchEligible() {
		t.Fatal("expected deliveryFetchEligible=true after notifications/initialized")
	}

	// Host should receive the flushed upgrade notice notification.
	readCtx, readCancel := context.WithTimeout(ctx, 2*time.Second)
	defer readCancel()
	msg, err := host.Read(readCtx)
	if err != nil {
		t.Fatalf("waiting for flushed upgrade notice: %v", err)
	}
	notif, ok := msg.(*jsonrpc.Request)
	if !ok || notif.Method != "notifications/message" || !strings.Contains(string(notif.Params), upNotice) {
		t.Fatalf("unexpected host notification after initialized: %#v", msg)
	}
}

func TestPendingRecoverNotice_DeferredLiveRepeekAndFallback(t *testing.T) {
	t.Run("once-only and epoch-scoped", func(t *testing.T) {
		a := newAdapter()
		if txt, ok := a.takePendingRecoverNotice(); ok || txt != "" {
			t.Fatalf("empty take = (%q, %v)", txt, ok)
		}
		a.setPendingRecoverNoticeForConvEpoch("stored-1", a.convEpoch.Load())
		if txt, ok := a.takePendingRecoverNotice(); !ok || txt != "stored-1" {
			t.Fatalf("first take = (%q, %v)", txt, ok)
		}
		if txt, ok := a.takePendingRecoverNotice(); ok || txt != "" {
			t.Fatalf("second take = (%q, %v)", txt, ok)
		}

		// Notice survives a same-conversation broker reconnect (Epoch
		// changes, conversation epoch does NOT — e.g. fetch-upgrade re-hello
		// between startup recovery and Turn 1).
		a.setPendingRecoverNoticeForConvEpoch("survives-reconnect", a.convEpoch.Load())
		conn := a.RawConn()
		a.PublishConn(conn)
		a.OpenConn(conn)
		if txt, ok := a.takePendingRecoverNotice(); !ok || txt != "survives-reconnect" {
			t.Fatalf("same-conversation reconnect dropped recover notice: (%q, %v)", txt, ok)
		}

		// Notice from an older conversation epoch is dropped on conversation
		// switch, and a late set for the old conversation epoch is ignored.
		oldConvEpoch := a.convEpoch.Load()
		a.setPendingRecoverNoticeForConvEpoch("stale-old", oldConvEpoch)
		a.advanceConvEpoch()
		if txt, ok := a.takePendingRecoverNotice(); ok || txt != "" {
			t.Fatalf("stale conversation notice leaked: (%q, %v)", txt, ok)
		}
		a.setPendingRecoverNoticeForConvEpoch("late-from-old-conv", oldConvEpoch)
		if txt, ok := a.takePendingRecoverNotice(); ok || txt != "" {
			t.Fatalf("late write from old conversation epoch stored: (%q, %v)", txt, ok)
		}
	})

	t.Run("attached flushes with live re-peek and unattached preserves stored text", func(t *testing.T) {
		aSide, bSide := net.Pipe()
		defer aSide.Close()
		defer bSide.Close()
		aConn := ipc.NewConn(aSide)
		bConn := ipc.NewConn(bSide)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		a := newAdapter()
		a.runCtx = ctx
		a.PublishConn(aConn)
		commitHello(a, aConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
		rec := &recordingMCPConn{}
		a.transport = newNotifyTransport(&batch2cMCPTransport{conn: rec})
		if _, err := a.transport.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		go a.brokerReader(ctx)

		peekCount := 0
		var peekMu sync.Mutex
		go func() {
			for {
				raw, err := bConn.ReadFrame()
				if err != nil {
					return
				}
				var fq ipc.FetchQueueReq
				if json.Unmarshal(raw, &fq) == nil && fq.Op == ipc.OpFetchQueue {
					peekMu.Lock()
					peekCount++
					peekMu.Unlock()
					if fq.Ack {
						t.Errorf("live re-peek must set Ack=false")
					}
					_ = bConn.WriteJSON(ipc.FetchQueueResp{
						Op:        ipc.OpFetchQueueResult,
						ID:        fq.ID,
						Messages:  []c3types.Inbound{{MessageID: 1, Text: "a"}},
						Remaining: 2,
					})
				}
			}
		}()

		// 1. Attached to topic: live re-peek replaces stale stored text with live count (1+2 = 3).
		tid := int64(55)
		route := ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &tid, Name: "dev"}
		a.SetRouteState([]ipc.RouteRef{route}, &route)
		a.setPendingRecoverNoticeForConvEpoch("stale-at-recover", a.convEpoch.Load())
		a.flushPendingRecoverNotice()

		writes := rec.snapshot()
		if len(writes) != 1 {
			t.Fatalf("expected 1 notice write, got %d", len(writes))
		}
		req := writes[0].(*jsonrpc.Request)
		if !strings.Contains(string(req.Params), "3 held messages") || !strings.Contains(string(req.Params), "dev") {
			t.Fatalf("expected live re-peeked count of 3, got %s", string(req.Params))
		}

		// 2. Unattached (e.g. after conversation switch): must skip peek and preserve stored text!
		a.SetRouteState(nil, nil)
		unattachedText := renderIdentitySwitchUnattachedNotice("dev", true)
		a.setPendingRecoverNoticeForConvEpoch(unattachedText, a.convEpoch.Load())
		a.flushPendingRecoverNotice()

		peekMu.Lock()
		gotPeeks := peekCount
		peekMu.Unlock()
		if gotPeeks != 1 {
			t.Fatalf("unattached flush unexpectedly ran peekPendingCount (count=%d, want 1)", gotPeeks)
		}
		writes = rec.snapshot()
		if len(writes) != 2 {
			t.Fatalf("expected 2 notice writes, got %d", len(writes))
		}
		var unattachedParams struct {
			Data string `json:"data"`
		}
		if err := json.Unmarshal(writes[1].(*jsonrpc.Request).Params, &unattachedParams); err != nil {
			t.Fatalf("unmarshal unattached params: %v", err)
		}
		if unattachedParams.Data != unattachedText {
			t.Fatalf("unattached notice not preserved verbatim: got %q, want %q", unattachedParams.Data, unattachedText)
		}
	})
}

func TestConversationSwitch_DefersUnattachedNoticeReleasedAndUnknown(t *testing.T) {
	origHeadless := agyAncestorCommandLines
	agyAncestorCommandLines = func() [][]string { return nil }
	t.Cleanup(func() { agyAncestorCommandLines = origHeadless })

	for _, tc := range []struct {
		name     string
		resp     ipc.RecoverSessionResp
		wantSub  string
		wantGone string
	}{
		{
			name:    "broker processed switch unattached",
			resp:    ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Recovered: false},
			wantSub: `released topic "old-topic"; this conversation is not attached`,
		},
		{
			name:    "broker returned error on switch",
			resp:    ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Err: "broker busy"},
			wantSub: `topic "old-topic" state is unknown; this session is not attached`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			aSide, bSide := net.Pipe()
			defer aSide.Close()
			defer bSide.Close()
			aConn := ipc.NewConn(aSide)
			bConn := ipc.NewConn(bSide)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			a := newAdapter()
			a.runCtx = ctx
			a.PublishConn(aConn)
			commitHello(a, aConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
			a.convID = "conv-old"
			tid := int64(11)
			route := ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &tid, Name: "old-topic"}
			a.SetRouteState([]ipc.RouteRef{route}, &route)
			// Pre-existing notice for old-conv must be dropped on switch.
			a.setPendingRecoverNoticeForConvEpoch("old-conv-stale-banner", a.convEpoch.Load())
			go a.brokerReader(ctx)

			go func() {
				raw, err := bConn.ReadFrame()
				if err != nil {
					return
				}
				var req ipc.RecoverSessionReq
				if json.Unmarshal(raw, &req) == nil && req.Op == ipc.OpRecoverSession {
					_ = bConn.WriteJSON(tc.resp)
				}
			}()

			a.updateConversationMeta("conv-new", "")
			epoch := a.CurrentEpoch()
			select {
			case <-epoch.Gate:
			case <-time.After(2 * time.Second):
				t.Fatal("switch recovery did not settle")
			}

			got, ok := a.takePendingRecoverNotice()
			if !ok || !strings.Contains(got, tc.wantSub) {
				t.Fatalf("pending switch notice = (%q, %v), want substring %q", got, ok, tc.wantSub)
			}
		})
	}
}

func TestDispatchAttached_RefreshesCapabilitiesAndToolAttachDedupesGuidance(t *testing.T) {
	origHeadless := agyAncestorCommandLines
	agyAncestorCommandLines = func() [][]string { return nil }
	t.Cleanup(func() { agyAncestorCommandLines = origHeadless })
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	prevRoot := procRoot
	procRoot = t.TempDir()
	t.Cleanup(func() { procRoot = prevRoot })

	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()
	aConn := ipc.NewConn(aSide)
	bConn := ipc.NewConn(bSide)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	a := newAdapter()
	a.runCtx = ctx
	a.PublishConn(aConn)
	commitHello(a, aConn, ipc.HelloAckMsg{
		Op:              ipc.OpHelloAck,
		ProtocolVersion: ipc.ProtocolVersion,
		Capabilities:    &c3types.Capabilities{Channel: "telegram", RichText: true},
	})
	_ = a.buildInstructions() // records InstructionsChannel = "telegram"
	go a.brokerReader(ctx)

	webCaps := &c3types.Capabilities{Channel: "web", RichText: true}
	tgCaps := &c3types.Capabilities{Channel: "telegram", RichText: true}
	responses := []ipc.AttachedMsg{
		{Op: ipc.OpAttached, OK: true, Channel: "telegram", Name: "dev", Capabilities: tgCaps},
		{Op: ipc.OpAttached, OK: true, Channel: "web", Name: "web", Capabilities: webCaps},
	}
	go func() {
		for _, resp := range responses {
			if _, err := bConn.ReadFrame(); err != nil {
				return
			}
			_ = bConn.WriteJSON(resp)
		}
	}()

	// 1. Same channel as InstructionsChannel ("telegram"): guidance must NOT repeat.
	res1, err := a.toolAttach(ctx, &mcp.CallToolRequest{
		Params: &mcp.CallToolParamsRaw{Arguments: []byte(`{"name":"dev"}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	text1 := adaptertest.TextBlocks(t, res1)[0]
	if strings.Contains(text1, "CHANNEL CAPABILITIES (telegram)") {
		t.Fatalf("toolAttach duplicated init channel guidance:\n%s", text1)
	}

	// 2. Different channel ("web"): guidance IS appended AND helloAck.Capabilities refreshes!
	res2, err := a.toolAttach(ctx, &mcp.CallToolRequest{
		Params: &mcp.CallToolParamsRaw{Arguments: []byte(`{"expr":"+web"}`)},
	})
	if err != nil {
		t.Fatal(err)
	}
	text2 := adaptertest.TextBlocks(t, res2)[0]
	if !strings.Contains(text2, "CHANNEL CAPABILITIES (web)") {
		t.Fatalf("toolAttach omitted guidance for switched channel:\n%s", text2)
	}
	if got := a.Capabilities().Channel; got != "web" {
		t.Fatalf("onAttached did not refresh helloAck.Capabilities: got %q, want web", got)
	}
}

func TestInstructionsAndAskToolDescriptionSafetyParity(t *testing.T) {
	a := newAdapter()
	a.HelloAck = ipc.HelloAckMsg{Capabilities: &c3types.Capabilities{Channel: "telegram"}}
	instr := a.buildInstructions()
	for _, want := range []string{
		"Relay C3 adapter update system notices to the user verbatim.",
		"download_attachment",
		"read_file",
		"PreToolUse",
	} {
		if !strings.Contains(instr, want) {
			t.Fatalf("buildInstructions missing %q:\n%s", want, instr)
		}
	}
	a.RouteMu.Lock()
	initCh := a.InstructionsChannel
	a.RouteMu.Unlock()
	if initCh != "telegram" {
		t.Fatalf("InstructionsChannel = %q, want telegram", initCh)
	}

	srv := a.buildMCPServer()
	ct, st := mcp.NewInMemoryTransports()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() { _ = srv.Run(ctx, st) }()

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "0.0.0"}, nil)
	sess, err := client.Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	list, err := sess.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var askDesc string
	for _, tool := range list.Tools {
		if tool.Name == "ask" {
			askDesc = tool.Description
		}
	}
	if !strings.Contains(askDesc, "does NOT authorize") {
		t.Fatalf("ask tool description missing non-authorization safety caveat: %q", askDesc)
	}
}

func TestDeliveryRehello_RateLimitedAndIdleGated(t *testing.T) {
	newConnPair := func(t *testing.T) (*ipc.Conn, net.Conn) {
		t.Helper()
		c1, c2 := net.Pipe()
		t.Cleanup(func() { _ = c1.Close(); _ = c2.Close() })
		return ipc.NewConn(c1), c2
	}

	a := newAdapter()
	conn1, peer1 := newConnPair(t)
	a.PublishConn(conn1)
	commitHello(a, conn1, ipc.HelloAckMsg{Op: ipc.OpHelloAck})

	off := ipc.DeliveryLive{}
	on := ipc.DeliveryLive{Channel: ipc.DeliveryEligibility{Eligible: true}}
	now := time.Now()

	// Unchanged unavailable facts do not reconnect.
	a.pollDeliveryRehello(off, now)
	if a.deliveryRehello.closing {
		t.Fatal("unchanged unavailable facts triggered re-hello")
	}

	// While a legacy push is in flight, eligibility gain stays pending and waits.
	a.pushInFlight.Store(1)
	a.pollDeliveryRehello(on, now)
	if a.deliveryRehello.closing || !a.deliveryRehello.pending {
		t.Fatalf("re-hello did not wait for in-flight push: %+v", a.deliveryRehello)
	}
	a.pushInFlight.Store(0)

	// Once idle, pending re-hello fires and closes the connection.
	a.pollDeliveryRehello(on, now)
	if !a.deliveryRehello.closing {
		t.Fatal("pending re-hello did not fire once idle")
	}
	_ = peer1.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	buf := make([]byte, 1)
	if _, err := peer1.Read(buf); err == nil {
		t.Fatal("expected broker connection closed on re-hello")
	}
	first := a.deliveryRehello.last

	// After reconnect (closing cleared), flapping within 10s must be rate-limited.
	conn2, _ := newConnPair(t)
	a.PublishConn(conn2)
	commitHello(a, conn2, ipc.HelloAckMsg{Op: ipc.OpHelloAck})
	a.deliveryMu.Lock()
	a.deliveryRehello.closing = false
	a.deliveryMu.Unlock()

	for i := 1; i < 10; i++ {
		a.pollDeliveryRehello(off, now.Add(time.Duration(i)*time.Second))
		a.pollDeliveryRehello(on, now.Add(time.Duration(i)*time.Second))
		if a.deliveryRehello.closing || a.deliveryRehello.last != first {
			t.Fatalf("flapping at +%ds bypassed 10s throttle", i)
		}
	}
	// At +10s, coalesced transition fires once.
	a.pollDeliveryRehello(on, now.Add(deliveryRehelloInterval))
	if !a.deliveryRehello.closing || a.deliveryRehello.last != now.Add(deliveryRehelloInterval) {
		t.Fatalf("coalesced transition did not fire after cooldown: %+v", a.deliveryRehello)
	}

	// Same unchanged fact later must never loop.
	conn3, _ := newConnPair(t)
	a.PublishConn(conn3)
	commitHello(a, conn3, ipc.HelloAckMsg{Op: ipc.OpHelloAck})
	a.deliveryMu.Lock()
	a.deliveryRehello.closing = false
	a.deliveryMu.Unlock()
	a.pollDeliveryRehello(on, now.Add(time.Minute))
	if a.deliveryRehello.closing {
		t.Fatal("unchanged fact retried re-hello")
	}

	// pollDeliveryFetchUpgrade respects the 10s rate limit too.
	tpath := filepath.Join(t.TempDir(), "transcript_full.jsonl")
	if err := os.WriteFile(tpath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	a.mcpReady.Store(true)
	a.deliveryAccepted.Store(true)
	a.transcriptPath = tpath
	a.deliveryMu.Lock()
	a.deliveryOfferedFetch = false
	a.deliveryFetchAccepted = false
	a.deliveryRehello.closing = false
	a.deliveryRehello.last = now.Add(time.Minute)
	a.deliveryMu.Unlock()

	// Within 10s of last re-hello -> throttled.
	a.pollDeliveryFetchUpgrade(now.Add(time.Minute + 5*time.Second))
	a.deliveryMu.Lock()
	throttledOffered := a.deliveryOfferedFetch
	a.deliveryMu.Unlock()
	if throttledOffered {
		t.Fatal("pollDeliveryFetchUpgrade bypassed 10s throttle")
	}

	// At +10s -> allowed and sets closing latch.
	a.pollDeliveryFetchUpgrade(now.Add(time.Minute + deliveryRehelloInterval))
	a.deliveryMu.Lock()
	afterCooldownOffered := a.deliveryOfferedFetch
	afterCooldownClosing := a.deliveryRehello.closing
	a.deliveryMu.Unlock()
	if !afterCooldownOffered || !afterCooldownClosing {
		t.Fatalf("pollDeliveryFetchUpgrade did not fire after cooldown: offered=%v closing=%v",
			afterCooldownOffered, afterCooldownClosing)
	}

	// Nil broker connection during idle re-hello must NOT latch closing or offeredFetch.
	a.DropConn()
	a.deliveryMu.Lock()
	a.deliveryOfferedFetch = false
	a.deliveryRehello.closing = false
	a.deliveryMu.Unlock()
	a.pollDeliveryFetchUpgrade(now.Add(2 * time.Minute))
	a.deliveryMu.Lock()
	nilOffered := a.deliveryOfferedFetch
	nilClosing := a.deliveryRehello.closing
	a.deliveryMu.Unlock()
	if nilOffered || nilClosing {
		t.Fatalf("pollDeliveryFetchUpgrade mutated state with nil conn: offered=%v closing=%v",
			nilOffered, nilClosing)
	}
}

func TestDeliveryFacts_NoLockOrderInversionWithWireMu(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	// Drain writes from acceptDelivery/reportDeliveryFacts so WriteJSON doesn't block.
	go func() {
		peer := ipc.NewConn(c2)
		for {
			if _, err := peer.ReadFrame(); err != nil {
				return
			}
		}
	}()

	a := newAdapter()
	a.upgrade.wire = &upgradeTransport{}
	a.PublishConn(ipc.NewConn(c1))
	a.deliveryAccepted.Store(true)
	a.mcpReady.Store(false)

	// Hold wire.mu (matching tryUpgrade / withUpgradeRehelloIdle) and concurrently
	// invoke reportDeliveryFacts and acceptDelivery while acquiring deliveryMu
	// under wire.mu. If reportDeliveryFacts or acceptDelivery called deliveryFacts
	// while holding deliveryMu, this would ABBA-deadlock deterministically.
	a.upgrade.wire.mu.Lock()
	doneReport := make(chan struct{})
	go func() {
		defer close(doneReport)
		a.reportDeliveryFacts()
	}()
	doneAccept := make(chan struct{})
	go func() {
		defer close(doneAccept)
		offer := a.deliveryOfferFor(ipc.DeliveryLive{}, false)
		a.acceptDelivery(a.CurrentConn(), offer, ipc.HelloAckMsg{
			Op:       ipc.OpHelloAck,
			Delivery: &ipc.DeliveryAcceptance{Version: 1, Modes: []string{"channel"}},
		})
	}()

	// Give goroutines a moment to enter mcpInitialized() -> wire.mu.Lock(), then
	// verify we can acquire deliveryMu without deadlocking.
	time.Sleep(25 * time.Millisecond)
	acquired := make(chan struct{})
	go func() {
		a.deliveryMu.Lock()
		a.deliveryMu.Unlock()
		close(acquired)
	}()
	select {
	case <-acquired:
	case <-time.After(2 * time.Second):
		a.upgrade.wire.mu.Unlock()
		t.Fatal("ABBA deadlock: deliveryMu was held while waiting on upgrade.wire.mu")
	}
	a.upgrade.wire.mu.Unlock()

	for name, ch := range map[string]chan struct{}{"reportDeliveryFacts": doneReport, "acceptDelivery": doneAccept} {
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
			t.Fatalf("%s did not complete after wire.mu release", name)
		}
	}
}

func TestUpgradeDefersOnUIDisplayQueueAndSwitchPrunesStaleState(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("self-exec is Unix-only")
	}
	a := newAdapter()
	a.convID = "conv-old"
	a.upgrade.wire = &upgradeTransport{
		state: mcp.ServerSessionState{
			InitializeParams:  &mcp.InitializeParams{ProtocolVersion: "2025-03-26"},
			InitializedParams: &mcp.InitializedParams{},
		},
	}
	a.upgrade.read = func(path string) (buildidentity.Installed, error) {
		return buildidentity.Installed{Path: path, Build: "next", Contract: upgradeContract()}, nil
	}
	a.upgrade.exec = func(string, []string, []string) error { return nil }
	hint := &ipc.UpgradeHint{Path: "/bin/c3-agy-adapter", Build: "next"}

	// Pending display item blocks self-exec upgrade.
	a.enqueueUIDisplay("conv-old", "delivered via agentapi")
	if reason := a.tryUpgrade(hint); !strings.Contains(reason, "PreInvocation") {
		t.Fatalf("tryUpgrade with pending uiDisplayQueue = %q, want PreInvocation deferral", reason)
	}

	// Also queue an unclaimed old uiPendingItem, a claimed old display item,
	// a new-conv display item, and a stale fetch observer.
	a.enqueueUIItem("conv-old", "stale pending")
	claimedDisp := a.enqueueUIDisplay("conv-old", "currently claimed")
	a.uiMu.Lock()
	claimedDisp.claim = make(chan struct{})
	a.uiMu.Unlock()
	a.deliveryMu.Lock()
	a.deliveryFetchObservers = map[string]*agyFetchObserver{
		"lease-stale": {token: "lease-stale"},
	}
	a.deliveryMu.Unlock()

	// Switching to conv-new clears fetch observers and prunes unclaimed old items,
	// while keeping the actively claimed display item until settleUIClaim finishes.
	a.beginConversationSwitch("conv-new")

	if got := a.pendingFetchObserverCount(); got != 0 {
		t.Fatalf("stale fetch observers survived switch: %d", got)
	}
	a.uiMu.Lock()
	gotPending := len(a.uiQueue)
	gotDisplay := len(a.uiDisplayQueue)
	keptClaimed := gotDisplay == 1 && a.uiDisplayQueue[0] == claimedDisp
	a.uiMu.Unlock()
	if gotPending != 0 {
		t.Fatalf("unclaimed old uiQueue items survived switch: %d", gotPending)
	}
	if !keptClaimed {
		t.Fatalf("expected only claimed display item to remain (len=%d)", gotDisplay)
	}

	// Settle the claimed display item with shown=false after switching to conv-new:
	// stale display item for conv-old must be dropped so tryUpgrade is not stalled,
	// AND must NOT set popped=true (removeUIDisplayIfUnpopped must report false).
	a.pushMu.Lock()
	a.convID = "conv-new"
	a.pushMu.Unlock()
	poppedCh := make(chan bool, 1)
	go func() {
		poppedCh <- a.removeUIDisplayIfUnpopped(claimedDisp)
	}()
	time.Sleep(15 * time.Millisecond)
	a.settleUIClaim(&uiClaim{display: []*uiDisplayItem{claimedDisp}}, false)
	if popped := <-poppedCh; popped {
		t.Fatal("stale !shown display item reported popped=true to removeUIDisplayIfUnpopped")
	}
	a.uiMu.Lock()
	remainingAfterStaleFail := len(a.uiDisplayQueue)
	a.uiMu.Unlock()
	if remainingAfterStaleFail != 0 {
		t.Fatalf("stale conv-old display item remained after shown=false settle: %d", remainingAfterStaleFail)
	}
	if reason := a.tryUpgrade(hint); reason != "" {
		t.Fatalf("tryUpgrade still blocked after switch pruning and stale claim settle: %q", reason)
	}
}
