package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

func TestDeliveryNegotiation_HelloPin0AndRegisterUpgradeWithoutReconnect(t *testing.T) {
	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()
	aConn := ipc.NewConn(aSide)
	bConn := ipc.NewConn(bSide)

	a := newAdapter()
	a.mcpReady.Store(true)
	a.publishBrokerConnection(aConn)
	a.pushFn = func(_ context.Context, _ pushEndpoint, _ string) error { return nil }

	frames := make(chan []byte, 4)
	go func() {
		// 1. Read OpHello from adapter
		raw, err := bConn.ReadFrame()
		if err != nil {
			return
		}
		frames <- raw
		// 2. Reply HelloAck with channel acceptance + event_push_renders:1
		_ = bConn.WriteJSON(ipc.HelloAckMsg{
			Op:                   ipc.OpHelloAck,
			ProtocolVersion:      ipc.ProtocolVersion,
			AcceptedCapabilities: []string{"event_push_renders:1"},
			Delivery:             &ipc.DeliveryAcceptance{Version: 1, Modes: []string{"channel", "inbox"}},
		})
		// 3. Read Pin 0 DeliveryReport + subsequent post-register DeliveryReport
		for range 2 {
			f, err := bConn.ReadFrame()
			if err != nil {
				return
			}
			frames <- f
		}
	}()

	if err := a.hello(); err != nil {
		t.Fatalf("hello err = %v", err)
	}
	if !a.deliveryAccepted.Load() {
		t.Fatal("expected deliveryAccepted=true after channel acceptance")
	}

	// Verify OpHello carried Build, ResumeContract, and DeliveryOffer.
	var hello ipc.HelloMsg
	if err := json.Unmarshal(<-frames, &hello); err != nil {
		t.Fatal(err)
	}
	if hello.Build == "" || hello.ResumeContract == "" || len(hello.Delivery) == 0 {
		t.Fatalf("hello missing build/contract/delivery: %+v", hello)
	}
	offer := ipc.ParseDeliveryOffer(hello.Delivery)
	if offer == nil || offer.Receipts != "transcript" || offer.Fetch != "consume" || offer.Live.Channel.Eligible {
		t.Fatalf("unexpected initial offer: %+v", offer)
	}

	// Verify Pin 0 DeliveryReport activated channel mode with channel currently ineligible.
	var pin0 ipc.DeliveryReportMsg
	if err := ipc.StrictJSON(<-frames, &pin0); err != nil {
		t.Fatalf("pin0 decode err = %v", err)
	}
	if pin0.Op != ipc.OpDeliveryReport || len(pin0.Accepted) != 1 || pin0.Accepted[0] != "channel" || pin0.Live.Channel.Eligible {
		t.Fatalf("unexpected pin0 report: %+v", pin0)
	}

	// Now register live push endpoint: should emit updated DeliveryReport over the
	// SAME broker connection without dropping the socket!
	resp := a.applyPushRegistration(context.Background(), pushRegisterReq{
		Op:             "register",
		LSAddress:      "127.0.0.1:46323",
		CSRFToken:      "secret-tok",
		ConversationID: "conv-neg-1",
	})
	if !resp.OK || !resp.Upgraded {
		t.Fatalf("expected OK + Upgraded via delivery_report, got %+v", resp)
	}
	if a.currentConn() != aConn {
		t.Fatal("negotiated register should not close/replace broker connection")
	}

	var liveReport ipc.DeliveryReportMsg
	select {
	case raw := <-frames:
		if err := ipc.StrictJSON(raw, &liveReport); err != nil {
			t.Fatalf("live report decode err = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for post-register DeliveryReport")
	}
	if liveReport.Op != ipc.OpDeliveryReport || !liveReport.Live.Channel.Eligible || !liveReport.Live.Channel.EventPushRenders {
		t.Fatalf("unexpected post-register delivery report: %+v", liveReport)
	}
}

func TestNegotiatedDeliver_ConfirmsAndHandlesFailure(t *testing.T) {
	t.Run("confirmed with transcript receipt", func(t *testing.T) {
		aSide, bSide := net.Pipe()
		defer aSide.Close()
		defer bSide.Close()
		aConn := ipc.NewConn(aSide)
		bConn := ipc.NewConn(bSide)

		tpath := filepath.Join(t.TempDir(), "transcript.jsonl")
		if err := os.WriteFile(tpath, nil, 0o600); err != nil {
			t.Fatal(err)
		}

		a := newAdapter()
		a.mcpReady.Store(true)
		a.publishBrokerConnection(aConn)
		a.commitBrokerHello(aConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
		a.deliveryAccepted.Store(true)
		a.push = pushEndpoint{lsAddress: "127.0.0.1:46323", csrfToken: "tok", conversationID: "conv-d1"}
		a.transcriptPath = tpath

		a.pushFn = func(_ context.Context, _ pushEndpoint, text string) error {
			// Simulate Antigravity flushing the injected message to transcript.jsonl.
			f, err := os.OpenFile(tpath, os.O_APPEND|os.O_WRONLY, 0o600)
			if err != nil {
				return err
			}
			defer f.Close()
			line, _ := json.Marshal(agyTranscriptLine{Type: "SYSTEM_MESSAGE", Content: text})
			_, err = f.Write(append(line, '\n'))
			return err
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go a.deliverLoop(ctx)

		raw, _ := json.Marshal(ipc.DeliverMsg{
			Op:         ipc.OpDeliver,
			Token:      "tok-neg-1",
			Transport:  "channel",
			DeadlineMS: 5000,
			Inbound:    c3types.Inbound{Channel: "telegram", MessageID: 501, Text: "negotiated hello"},
		})
		a.handleDeliver(raw)

		frame, err := bConn.ReadFrame()
		if err != nil {
			t.Fatalf("ReadFrame err = %v", err)
		}
		var res ipc.AttemptResultMsg
		if err := ipc.StrictJSON(frame, &res); err != nil {
			t.Fatalf("AttemptResultMsg decode err = %v", err)
		}
		if res.Op != ipc.OpAttemptResult || res.Token != "tok-neg-1" || res.Outcome != "confirmed" {
			t.Fatalf("unexpected attempt_result: %+v", res)
		}
	})

	t.Run("failed when agentapi push errors", func(t *testing.T) {
		aSide, bSide := net.Pipe()
		defer aSide.Close()
		defer bSide.Close()
		aConn := ipc.NewConn(aSide)
		bConn := ipc.NewConn(bSide)

		a := newAdapter()
		a.mcpReady.Store(true)
		a.publishBrokerConnection(aConn)
		a.commitBrokerHello(aConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
		a.deliveryAccepted.Store(true)
		a.push = pushEndpoint{lsAddress: "127.0.0.1:46323", csrfToken: "tok", conversationID: "conv-d2"}
		a.pushFn = func(_ context.Context, _ pushEndpoint, _ string) error {
			return errors.New("ls unreachable")
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go a.deliverLoop(ctx)

		raw, _ := json.Marshal(ipc.DeliverMsg{
			Op:         ipc.OpDeliver,
			Token:      "tok-neg-fail",
			Transport:  "channel",
			DeadlineMS: 5000,
			Inbound:    c3types.Inbound{Channel: "telegram", MessageID: 502, Text: "fail me"},
		})
		a.handleDeliver(raw)

		frame, err := bConn.ReadFrame()
		if err != nil {
			t.Fatalf("ReadFrame err = %v", err)
		}
		var res ipc.AttemptResultMsg
		if err := ipc.StrictJSON(frame, &res); err != nil {
			t.Fatalf("AttemptResultMsg decode err = %v", err)
		}
		if res.Outcome != "failed" || !strings.Contains(res.Reason, "ls unreachable") {
			t.Fatalf("expected failed attempt_result, got %+v", res)
		}
	})

	t.Run("handleDeliveryState records broker RenderRoute", func(t *testing.T) {
		a := newAdapter()
		a.deliveryAccepted.Store(true)
		tid := int64(777)
		raw, _ := json.Marshal(ipc.RenderStateMsg{
			Op:          ipc.OpRenderState,
			Channel:     "telegram",
			ChatID:      -100,
			TopicID:     &tid,
			RenderRoute: ipc.RenderRoute{State: "live_channel", Transport: "channel"},
		})
		a.handleDeliveryState(raw)
		a.deliveryMu.Lock()
		got := a.renderRoute
		a.deliveryMu.Unlock()
		if got.State != "live_channel" || got.Transport != "channel" {
			t.Fatalf("renderRoute = %+v, want live_channel", got)
		}
	})
}
