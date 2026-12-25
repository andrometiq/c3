package main

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
)

var (
	boardTestTopicID = int64(281)
	boardTestTopic   = ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &boardTestTopicID, Name: "c3", Group: "main"}
	boardTestBoard   = ipc.RouteRef{Channel: channel.BoardChannelName, ChatID: 1, Name: "board:plan"}
)

// collectedConn wires a to a pipe whose frames the returned func drains.
func collectedConn(t *testing.T, a *adapter) func() []ipc.AttachReq {
	t.Helper()
	adapterSide, brokerSide := net.Pipe()
	t.Cleanup(func() { _ = adapterSide.Close(); _ = brokerSide.Close() })
	a.ConnMu.Lock()
	a.Conn = ipc.NewConn(adapterSide)
	a.ConnMu.Unlock()
	frames := make(chan ipc.AttachReq, 8)
	go func() {
		peer := ipc.NewConn(brokerSide)
		for {
			raw, err := peer.ReadFrame()
			if err != nil {
				close(frames)
				return
			}
			var req ipc.AttachReq
			_ = json.Unmarshal(raw, &req)
			frames <- req
		}
	}()
	return func() []ipc.AttachReq {
		var got []ipc.AttachReq
		for {
			select {
			case req := <-frames:
				got = append(got, req)
			case <-time.After(100 * time.Millisecond):
				return got
			}
		}
	}
}

func TestBoardAttachIsNeverRememberedForReplay(t *testing.T) {
	title := adaptertest.CaptureTitle(t)
	a := newAdapter()
	adaptertest.AttachDummyConn(t, &a.Session)
	adaptertest.CallAttachSync(t, &a.Session, a.toolAttach, map[string]any{"expr": "c3"}, ipc.AttachedMsg{
		Op: ipc.OpAttached, OK: true, Channel: "telegram", ChatID: -100, TopicID: &boardTestTopicID, Name: "c3",
		Routes: []ipc.RouteRef{boardTestTopic}, Output: &boardTestTopic,
	}, nil)
	titled := title.String()
	for _, args := range []map[string]any{{"expr": "+board:plan"}, {}} {
		adaptertest.CallAttachSync(t, &a.Session, a.toolAttach, args, ipc.AttachedMsg{
			Op: ipc.OpAttached, OK: true, Channel: channel.BoardChannelName, ChatID: 1, Name: "board:plan",
			Routes: []ipc.RouteRef{boardTestTopic, boardTestBoard}, Output: &boardTestBoard,
		}, nil)
	}
	a.RouteMu.Lock()
	remembered := a.LastAttach
	a.RouteMu.Unlock()
	if remembered == nil || remembered.Expr != "c3" || titled == "" || title.String() != titled {
		t.Fatalf("remembered=%+v title=%q (was %q), want the topic attach and its title", remembered, title.String(), titled)
	}

	// The replay re-adds every held route but boards, whichever is output.
	frames := collectedConn(t, a)
	for _, output := range []ipc.RouteRef{boardTestTopic, boardTestBoard} {
		a.SetRouteState([]ipc.RouteRef{boardTestTopic, boardTestBoard}, &output)
		a.ReplayAttach(a.CurrentConn())
		replays := frames()
		if len(replays) != 1 || replays[0].TopicID == nil || *replays[0].TopicID != boardTestTopicID || !replays[0].Replay {
			t.Fatalf("output %s: replay frames=%+v, want only the topic", output.Name, replays)
		}
	}

	// A release that leaves a board as output keeps the title; a topic still held is replayed, a board alone is not.
	for _, left := range [][]ipc.RouteRef{{boardTestTopic, boardTestBoard}, {boardTestBoard}} {
		ch := make(chan ipc.ToolResultMsg, 1)
		a.PendingMu.Lock()
		a.Pending["release_result"] = ch
		a.PendingMu.Unlock()
		raw, _ := json.Marshal(ipc.ReleaseResp{Op: ipc.OpReleaseResult, OK: true, Routes: left, Output: &boardTestBoard})
		a.onReleased(raw)
		<-ch
		a.ReplayAttach(a.CurrentConn())
		if replays := frames(); len(replays) != len(left)-1 {
			t.Fatalf("held %+v: replay frames=%+v, want %d", left, replays, len(left)-1)
		}
	}
	a.RouteMu.Lock()
	remembered = a.LastAttach
	a.RouteMu.Unlock()
	if remembered != nil || title.String() != titled {
		t.Fatalf("after a release to a board output: remembered=%+v title=%q", remembered, title.String())
	}
}

func TestRecoveredBoardOutputIsNeverReplayedAsDM(t *testing.T) {
	adaptertest.RunRecoveredBoardOutput(t, func() (*adaptercore.Session, func(context.Context)) {
		a := newAdapter()
		return &a.Session, func(ctx context.Context) { a.fireRecover(ctx, a.CurrentConn(), "thread-board", "/projects/c3") }
	})
}
