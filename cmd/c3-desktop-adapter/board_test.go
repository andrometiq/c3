package main

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/testutil"
)

var (
	boardTestTopicID = int64(281)
	boardTestTopic   = ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &boardTestTopicID, Name: "c3", Group: "main"}
	boardTestBoard   = ipc.RouteRef{Channel: channel.BoardChannelName, ChatID: 1, Name: "board:plan"}
)

func TestRecoveredBoardOutputIsNeverReplayedAsDM(t *testing.T) {
	t.Setenv("C3_DESKTOP_SESSION", "desktop-board-session")
	t.Setenv("C3_DESKTOP_CWD", t.TempDir())
	adaptertest.RunRecoveredBoardOutput(t, func() (*adaptercore.Session, func(context.Context)) {
		a := newAdapter()
		return &a.Session, func(ctx context.Context) { a.fireRecover(ctx, "session-board", "/projects/c3") }
	})
}

// The broker restarts under a Desktop session that already attached once: the
// adapter replays its remembered attach and then registers its session id
// again, so the broker can restore the board without an explicit attach.
func TestDesktopRecoversAfterBrokerRestart(t *testing.T) {
	t.Setenv("PATH", t.TempDir()) // nothing to spawn as a broker
	runDir := testutil.ShortTempDir(t)
	t.Setenv("XDG_RUNTIME_DIR", runDir)
	t.Setenv("LOCALAPPDATA", runDir)
	t.Setenv("C3_DESKTOP_SESSION", "desktop-board-session")
	t.Setenv("C3_DESKTOP_CWD", "/projects/c3")
	sockPath, err := c3dir.SocketPath()
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatal(err)
	}
	a := newAdapter()
	adapterSide, oldBroker := net.Pipe()
	a.ConnMu.Lock()
	a.Conn = ipc.NewConn(adapterSide)
	a.ConnMu.Unlock()
	a.RememberAttach(ipc.AttachReq{Op: ipc.OpAttach, CWD: "/projects/c3", Expr: "c3"})
	a.RecoverStarted.Store(true) // the first explicit attach registered this session
	ctx, cancel := context.WithCancel(context.Background())
	go a.brokerReader(ctx)

	_ = oldBroker.Close()
	_ = listener.(*net.UnixListener).SetDeadline(time.Now().Add(5 * time.Second))
	accepted, err := listener.Accept()
	if err != nil {
		t.Fatalf("the adapter never reconnected: %v", err)
	}
	t.Cleanup(func() { cancel(); _ = accepted.Close(); _ = listener.Close() })
	_ = accepted.SetDeadline(time.Now().Add(5 * time.Second))
	restarted := ipc.NewConn(accepted)
	read := func(want ipc.Op, into any) {
		t.Helper()
		raw, err := restarted.ReadFrame()
		if err != nil {
			t.Fatalf("waiting for %s: %v", want, err)
		}
		if op, _ := ipc.PeekOp(raw); op != want {
			t.Fatalf("frame %s, want %s: %s", op, want, raw)
		}
		_ = json.Unmarshal(raw, into)
	}
	var hello ipc.HelloMsg
	read(ipc.OpHello, &hello)
	if err := restarted.WriteJSON(ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion}); err != nil {
		t.Fatal(err)
	}
	var replay ipc.AttachReq
	read(ipc.OpAttach, &replay)
	if !replay.Replay || replay.Expr != "c3" {
		t.Fatalf("replay=%+v, want the remembered topic attach", replay)
	}
	if err := restarted.WriteJSON(ipc.AttachedMsg{Op: ipc.OpAttached, OK: true, Channel: "telegram", ChatID: -100, TopicID: &boardTestTopicID, Name: "c3",
		Routes: []ipc.RouteRef{boardTestTopic}, Output: &boardTestTopic}); err != nil {
		t.Fatal(err)
	}
	var recoverReq ipc.RecoverSessionReq
	read(ipc.OpRecoverSession, &recoverReq)
	if recoverReq.StableSessionID != "desktop-board-session" {
		t.Fatalf("recover=%+v, want this process's session id", recoverReq)
	}
	if err := restarted.WriteJSON(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Recovered: true, Channel: "telegram", ChatID: -100,
		TopicID: &boardTestTopicID, Name: "c3", Group: "main", Routes: []ipc.RouteRef{boardTestTopic, boardTestBoard}, Output: &boardTestTopic}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		a.RouteMu.Lock()
		_, holdsBoard := a.RouteNames[adaptercore.RouteKeyFor(boardTestBoard.Channel, boardTestBoard.ChatID, nil)]
		a.RouteMu.Unlock()
		if holdsBoard {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the board was not held again after the restart")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
