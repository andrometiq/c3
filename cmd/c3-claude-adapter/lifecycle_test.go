package main

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
)

// TestDispatch_SetsDispatchedFlag confirms the disarm signal fires on
// the first MCP request. This is the integration point: without the
// flag flip, the watchdog has no way to know Claude Code is actually
// talking to us.
//
// Post-SDK-migration the flip happens via a receiving middleware
// registered in buildMCPServer. We exercise the full pipeline by
// connecting an in-memory client/server pair and issuing a ping; the
// middleware must observe the call before it reaches any handler.
func TestDispatch_SetsDispatchedFlag(t *testing.T) {
	isolateAdapterTest(t)
	a := newAdapter()
	if a.dispatched.Load() {
		t.Fatal("dispatched should start false")
	}

	srv := a.buildMCPServer()
	clientT, serverT := newInMemoryTransports()
	a.notifyTx = newNotifyTransport(serverT)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	srvDone := make(chan error, 1)
	go func() { srvDone <- srv.Run(ctx, a.notifyTx) }()

	client := newTestClient()
	sess, err := client.Connect(ctx, clientT, nil)
	if err != nil {
		t.Fatalf("client.Connect: %v", err)
	}
	defer sess.Close()

	// Ping is the cheapest method that flows through the dispatch
	// pipeline — middleware must mark the adapter as dispatched before
	// the SDK reaches its built-in ping handler.
	if err := sess.Ping(ctx, nil); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if !a.dispatched.Load() {
		t.Fatal("Dispatch middleware did not set dispatched flag after ping")
	}
}

// TestReplayLastAttach_ResendsLastAttachWithReplayFlag verifies the
// `--resume` re-attach path: after a broker reconnect the adapter
// must re-send its last successful AttachReq with Replay=true so the
// broker can re-grant the claim without firing a fresh welcome
// message. TODO #19(d) — maintainer 2026-05-18.
//
// We don't need a real broker; net.Pipe gives us an in-memory peer
// from which we can read the frame the adapter writes.
func TestReplayLastAttach_ResendsLastAttachWithReplayFlag(t *testing.T) {
	isolateAdapterTest(t)
	a := newAdapter()

	pipeA, pipeB := net.Pipe()
	defer pipeA.Close()
	defer pipeB.Close()

	a.ConnMu.Lock()
	a.Conn = ipc.NewConn(pipeA)
	a.ConnMu.Unlock()

	tid := int64(914)
	a.stampAttach(ipc.AttachReq{
		Op:      ipc.OpAttach,
		CWD:     "/projects/c3",
		Name:    "c3",
		TopicID: &tid,
		Group:   "main",
	})

	peer := ipc.NewConn(pipeB)
	done := make(chan struct{})
	var raw []byte
	var readErr error
	go func() {
		defer close(done)
		raw, readErr = peer.ReadFrame()
	}()

	a.replayLastAttach()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("replayLastAttach did not write a frame within 2s")
	}
	if readErr != nil {
		t.Fatalf("read frame: %v", readErr)
	}

	op, err := ipc.PeekOp(raw)
	if err != nil {
		t.Fatalf("peek op: %v", err)
	}
	if op != ipc.OpAttach {
		t.Fatalf("op=%q, want %q", op, ipc.OpAttach)
	}
	var got ipc.AttachReq
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal AttachReq: %v", err)
	}
	if !got.Replay {
		t.Errorf("replayLastAttach must set Replay=true; got %+v", got)
	}
	if got.Name != "c3" || got.CWD != "/projects/c3" || got.Group != "main" {
		t.Errorf("replayed AttachReq lost user fields: %+v", got)
	}
	if got.TopicID == nil || *got.TopicID != 914 {
		t.Errorf("replayed AttachReq lost TopicID: %+v", got)
	}
}

// TestReplayLastAttach_NoopWithoutPriorAttach is the guard for the
// pre-attach-recovery case: an adapter that reconnects before the
// user ever attached must not blast garbage at the broker. The early-
// return on `LastAttach == nil` should keep the wire silent.
func TestReplayLastAttach_NoopWithoutPriorAttach(t *testing.T) {
	isolateAdapterTest(t)
	a := newAdapter()
	pipeA, pipeB := net.Pipe()
	defer pipeA.Close()
	defer pipeB.Close()
	a.ConnMu.Lock()
	a.Conn = ipc.NewConn(pipeA)
	a.ConnMu.Unlock()

	peer := ipc.NewConn(pipeB)
	gotFrame := make(chan struct{}, 1)
	go func() {
		if _, err := peer.ReadFrame(); err == nil {
			gotFrame <- struct{}{}
		}
	}()

	a.replayLastAttach()

	select {
	case <-gotFrame:
		t.Fatal("replayLastAttach wrote a frame despite LastAttach == nil")
	case <-time.After(200 * time.Millisecond):
		// Expected — wire stayed silent.
	}
}
