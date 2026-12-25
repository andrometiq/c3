package main

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/sessionhandoff"
)

var (
	boardTestTopicID = int64(281)
	boardTestTopic   = ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &boardTestTopicID, Name: "c3"}
	boardTestBoard   = ipc.RouteRef{Channel: channel.BoardChannelName, ChatID: 1, Name: "board:plan"}
)

func TestRecoveredBoardOutputIsNeverReplayedAsDM(t *testing.T) {
	isolateAdapterTest(t)
	a := newAdapter()
	adapterSide, brokerSide := net.Pipe()
	t.Cleanup(func() { _ = adapterSide.Close(); _ = brokerSide.Close() })
	a.ConnMu.Lock()
	a.Conn = ipc.NewConn(adapterSide)
	a.ConnMu.Unlock()
	peer := ipc.NewConn(brokerSide)

	done := make(chan recoverOutcome, 1)
	go func() {
		done <- a.fireRecover(context.Background(), sessionhandoff.Entry{StableSessionID: "stable-board", CWD: "/projects/c3"})
	}()
	if _, err := peer.ReadFrame(); err != nil {
		t.Fatalf("read recover request: %v", err)
	}
	resp, _ := json.Marshal(ipc.RecoverSessionResp{
		Op: ipc.OpRecoverSessionResult, Recovered: true, Channel: channel.BoardChannelName, ChatID: 1, Name: "board:plan",
		Routes: []ipc.RouteRef{boardTestTopic, boardTestBoard}, Output: &boardTestBoard,
	})
	a.DispatchRecovered(resp)
	if outcome := <-done; !outcome.recovered {
		t.Fatalf("recover outcome=%+v, want recovered", outcome)
	}
	a.RouteMu.Lock()
	remembered, routes := a.LastAttach, len(a.Routes)
	a.RouteMu.Unlock()
	if remembered != nil {
		t.Fatalf("a recovered board output was remembered as %+v (a fresh broker would get a DM attach)", remembered)
	}
	if routes != 2 {
		t.Fatalf("routes after recovery=%d, want the topic and the board", routes)
	}
}

// After a broker restart the adapter replays only its topic; the broker
// re-claims the session's boards beside it without a recovery and reports the
// whole set, which the adapter's snapshot takes on.
func TestQuietBoardReclaimUpdatesTheHeldSet(t *testing.T) {
	isolateAdapterTest(t)
	a := newAdapter()
	a.holdRoutes([]ipc.RouteRef{boardTestTopic}, &boardTestTopic)
	broker := newRecoveryBroker(t, a)
	register := func(resp []byte) {
		t.Helper()
		a.recoverFired.Store(false)
		done := make(chan recoverOutcome, 1)
		go func() {
			done <- a.fireRecover(context.Background(), sessionhandoff.Entry{StableSessionID: "stable-board", CWD: "/projects/c3"})
		}()
		if op, ok := broker.nextOp(t, 5*time.Second); !ok || op != ipc.OpRecoverSession {
			t.Fatalf("no recovery was asked for (op=%q ok=%v)", op, ok)
		}
		a.DispatchRecovered(resp)
		if outcome := <-done; !outcome.registered || outcome.recovered {
			t.Fatalf("recover outcome=%+v, want only registered", outcome)
		}
	}
	resp, _ := json.Marshal(ipc.RecoverSessionResp{
		Op: ipc.OpRecoverSessionResult, Routes: []ipc.RouteRef{boardTestTopic, boardTestBoard}, Output: &boardTestTopic,
	})
	register(resp)
	a.RouteMu.Lock()
	routes, output := len(a.Routes), a.OutputRoute
	a.RouteMu.Unlock()
	if routes != 2 || output == nil || output.Channel != boardTestTopic.Channel {
		t.Fatalf("held set after a quiet re-claim: %d routes, output %+v; want the topic and the board, output the topic", routes, output)
	}
	// A plain not-recovered answer (no routes) leaves the snapshot alone.
	empty, _ := json.Marshal(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult})
	register(empty)
	a.RouteMu.Lock()
	routes = len(a.Routes)
	a.RouteMu.Unlock()
	if routes != 2 {
		t.Fatalf("an empty answer changed the held set to %d routes", routes)
	}
}
