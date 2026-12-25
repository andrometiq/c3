package main

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestFetchReceipt_TranscriptFullConfirmationAndPartialLineSafety(t *testing.T) {
	dir := t.TempDir()
	compactPath := filepath.Join(dir, "transcript.jsonl")
	fullPath := filepath.Join(dir, "transcript_full.jsonl")
	if err := os.WriteFile(compactPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fullPath, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()
	aConn := ipc.NewConn(aSide)
	bConn := ipc.NewConn(bSide)

	a := newAdapter()
	a.mcpReady.Store(true)
	a.PublishConn(aConn)
	a.transcriptPath = compactPath

	if got := a.fetchTranscriptPath(); got != fullPath {
		t.Fatalf("fetchTranscriptPath() = %q, want %q", got, fullPath)
	}

	// Perform hello with readable transcript -> should offer Fetch="receipt".
	const rev = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	const leaseTok = "lease-agy-1"
	trailer := ipc.FetchReceiptStart + "\ngroup " + leaseTok + "\nmember rec-1 " + rev + "\n" + ipc.FetchReceiptEnd

	pin0Ch := make(chan ipc.DeliveryReportMsg, 1)
	attemptCh := make(chan ipc.AttemptResultMsg, 1)
	go func() {
		// 1. OpHello
		raw, err := bConn.ReadFrame()
		if err != nil {
			return
		}
		var hello ipc.HelloMsg
		_ = json.Unmarshal(raw, &hello)
		offer := ipc.ParseDeliveryOffer(hello.Delivery)
		if offer == nil || offer.Fetch != "receipt" {
			t.Errorf("expected Fetch=receipt offer when transcript exists, got %+v", offer)
		}
		_ = bConn.WriteJSON(ipc.HelloAckMsg{
			Op:                   ipc.OpHelloAck,
			ProtocolVersion:      ipc.ProtocolVersion,
			AcceptedCapabilities: []string{"event_push_renders:1", "intake_metadata:1"},
			Delivery:             &ipc.DeliveryAcceptance{Version: 1, Modes: []string{"channel", "fetch_receipt"}},
		})
		// 2. Pin 0 DeliveryReport
		if f, err := bConn.ReadFrame(); err == nil {
			var rep ipc.DeliveryReportMsg
			if ipc.StrictJSON(f, &rep) == nil {
				pin0Ch <- rep
			}
		}
		// 3. OpFetchQueue with Lease=true -> reply FetchQueueResp with trailer
		if f, err := bConn.ReadFrame(); err == nil {
			var fq ipc.FetchQueueReq
			if json.Unmarshal(f, &fq) == nil && fq.Op == ipc.OpFetchQueue {
				if string(fq.Lease) != "true" {
					t.Errorf("expected Lease=true on negotiated fetch, got %q", string(fq.Lease))
				}
				_ = bConn.WriteJSON(ipc.FetchQueueResp{
					Op:             ipc.OpFetchQueueResult,
					ID:             fq.ID,
					Messages:       []c3types.Inbound{{Channel: "telegram", MessageID: 901, Text: "leased hello"}},
					LeaseToken:     leaseTok,
					Members:        []ipc.FetchReceiptMember{{RecordID: "rec-1", Revision: rev}},
					ReceiptTrailer: trailer,
				})
			}
		}
		// 4. OpAttemptResult after transcript_full.jsonl records the tool result
		if f, err := bConn.ReadFrame(); err == nil {
			var res ipc.AttemptResultMsg
			if ipc.StrictJSON(f, &res) == nil {
				attemptCh <- res
			}
		}
	}()

	if err := a.hello(); err != nil {
		t.Fatalf("hello err = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go a.brokerReader(ctx)

	select {
	case rep := <-pin0Ch:
		if len(rep.Accepted) != 2 || rep.Accepted[0] != "channel" || rep.Accepted[1] != "fetch_receipt" {
			t.Fatalf("unexpected pin0 accepted modes: %+v", rep.Accepted)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for pin0 report")
	}

	res, err := adaptertest.Tool(t, a.buildMCPServer(), "fetch_queue")(ctx, &mcp.CallToolRequest{
		Params: &mcp.CallToolParamsRaw{Arguments: []byte(`{"limit":3,"ack":true}`)},
	})
	if err != nil {
		t.Fatalf("fetch_queue err = %v", err)
	}
	blocks := adaptertest.TextBlocks(t, res)
	if len(blocks) != 1 || !strings.Contains(blocks[0], "leased hello") || !strings.Contains(blocks[0], trailer) {
		t.Fatalf("expected fetched text + receipt trailer, got %v", blocks)
	}
	if a.pendingFetchObserverCount() != 1 {
		t.Fatalf("expected 1 pending fetch observer, got %d", a.pendingFetchObserverCount())
	}

	// Simulate partial line write (no trailing newline) -> must NOT confirm yet.
	entryBytes, _ := json.Marshal(agyTranscriptLine{
		Type:    "GENERIC",
		Status:  "DONE",
		Content: "Created At: 2026-12-06\nCompleted At: 2026-12-06\n" + blocks[0],
	})
	half := len(entryBytes) / 2
	if err := os.WriteFile(fullPath, entryBytes[:half], 0o600); err != nil {
		t.Fatal(err)
	}
	a.pollFetchReceipts()
	if a.pendingFetchObserverCount() != 1 {
		t.Fatal("partial line should not confirm or advance past incomplete record")
	}

	// Complete the line with trailing newline -> poll confirms and notifies broker!
	f, err := os.OpenFile(fullPath, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write(append(entryBytes[half:], '\n'))
	_ = f.Close()

	a.pollFetchReceipts()

	select {
	case got := <-attemptCh:
		if got.Op != ipc.OpAttemptResult || got.Token != leaseTok || got.Outcome != "confirmed" {
			t.Fatalf("unexpected fetch attempt_result: %+v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for OpAttemptResult confirmation")
	}
	if a.pendingFetchObserverCount() != 0 {
		t.Fatalf("expected 0 pending fetch observers after confirmation, got %d", a.pendingFetchObserverCount())
	}
}

func TestConversationSwitchNotifiesBroker(t *testing.T) {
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
	go a.brokerReader(ctx)

	gotRecover := make(chan ipc.RecoverSessionReq, 1)
	go func() {
		raw, err := bConn.ReadFrame()
		if err != nil {
			return
		}
		var req ipc.RecoverSessionReq
		if json.Unmarshal(raw, &req) == nil && req.Op == ipc.OpRecoverSession {
			gotRecover <- req
			_ = bConn.WriteJSON(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Recovered: false})
		}
	}()

	a.updateConversationMeta("conv-new", "")
	select {
	case req := <-gotRecover:
		if req.StableSessionID != "conv-new" {
			t.Fatalf("got StableSessionID=%q, want conv-new", req.StableSessionID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected conversation switch to send OpRecoverSession")
	}
}
