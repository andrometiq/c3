package main

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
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
	adaptertest.RunRecoveredBoardOutput(t, func() (*adaptercore.Session, func(context.Context)) {
		a := newAdapter()
		return &a.Session, func(ctx context.Context) {
			if outcome := a.fireRecover(ctx, sessionhandoff.Entry{StableSessionID: "stable-board", CWD: "/projects/c3"}); !outcome.recovered {
				t.Fatalf("recover outcome=%+v, want recovered", outcome)
			}
		}
	})
}

// After a broker restart the adapter replays only its topic; the broker
// re-claims the session's boards beside it without a recovery and reports the
// whole set, which the adapter's snapshot takes on.
func TestQuietBoardReclaimUpdatesTheHeldSet(t *testing.T) {
	isolateAdapterTest(t)
	a := newAdapter()
	a.holdRoutes([]ipc.RouteRef{boardTestTopic}, &boardTestTopic)
	broker := adaptertest.NewPipeBroker(t, &a.Session)
	register := func(resp []byte) {
		t.Helper()
		a.recoverFired.Store(false)
		done := make(chan recoverOutcome, 1)
		go func() {
			done <- a.fireRecover(context.Background(), sessionhandoff.Entry{StableSessionID: "stable-board", CWD: "/projects/c3"})
		}()
		if op, ok := broker.NextOp(t, 5*time.Second); !ok || op != ipc.OpRecoverSession {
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
