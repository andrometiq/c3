package main

import (
	"context"
	"encoding/json"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/capability"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

var (
	boardTestTopicID = int64(281)
	boardTestTopic   = ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &boardTestTopicID, Name: "c3", Group: "main"}
	boardTestBoard   = ipc.RouteRef{Channel: channel.BoardChannelName, ChatID: 1, Name: "board:plan"}
)

func boardAttachTurn(t *testing.T, a *adapter, args map[string]any, resp ipc.AttachedMsg) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan string, 1)
	go func() {
		result, _ := a.toolAttach(ctx, newAttachReq(t, args))
		text := ""
		if result != nil && len(result.Content) == 1 {
			if content, ok := result.Content[0].(*mcp.TextContent); ok {
				text = content.Text
			}
		}
		done <- text
	}()
	drivePendingAttached(t, a, resp)
	select {
	case text := <-done:
		return text
	case <-ctx.Done():
		t.Fatal("toolAttach did not return")
	}
	return ""
}

// TestBoardAttachRepeatsNoChannelGuidance: a board attach carries the output
// channel's manifest, whose guidance the agent already has.
func TestBoardAttachRepeatsNoChannelGuidance(t *testing.T) {
	titleScope(t)
	a := newAdapterWithDummyConn(t)
	telegram := c3types.Capabilities{Channel: "telegram", RichText: true, InlineKeyboards: true}
	a.initGuidanceChannel = telegram.Channel
	guidance := capability.GuidanceFor(telegram)
	board := boardAttachTurn(t, a, map[string]any{"expr": "+board:plan"}, ipc.AttachedMsg{
		Op: ipc.OpAttached, OK: true, Channel: channel.BoardChannelName, ChatID: 1, Name: "board:plan", Capabilities: &telegram,
		Routes: []ipc.RouteRef{boardTestTopic, boardTestBoard}, Output: &boardTestTopic,
	})
	if board == "" || strings.Contains(board, guidance) {
		t.Fatalf("board attach result repeats the output channel's guidance:\n%s", board)
	}
	web := c3types.Capabilities{Channel: "web", RichText: true}
	switched := boardAttachTurn(t, a, map[string]any{"expr": "web"}, ipc.AttachedMsg{
		Op: ipc.OpAttached, OK: true, Channel: "web", ChatID: 42, Name: "web", Capabilities: &web,
	})
	if !strings.Contains(switched, capability.GuidanceFor(web)) {
		t.Fatalf("a switch to another channel lacks its guidance:\n%s", switched)
	}
}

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
	title := titleScope(t)
	a := newAdapterWithDummyConn(t)
	boardAttachTurn(t, a, map[string]any{"expr": "c3"}, ipc.AttachedMsg{
		Op: ipc.OpAttached, OK: true, Channel: "telegram", ChatID: -100, TopicID: &boardTestTopicID, Name: "c3",
		Routes: []ipc.RouteRef{boardTestTopic}, Output: &boardTestTopic,
	})
	titled := title.String()
	for _, args := range []map[string]any{{"expr": "+board:plan"}, {}} {
		boardAttachTurn(t, a, args, ipc.AttachedMsg{
			Op: ipc.OpAttached, OK: true, Channel: channel.BoardChannelName, ChatID: 1, Name: "board:plan",
			Routes: []ipc.RouteRef{boardTestTopic, boardTestBoard}, Output: &boardTestBoard,
		})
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
	a := newAdapter()
	adapterSide, brokerSide := net.Pipe()
	t.Cleanup(func() { _ = adapterSide.Close(); _ = brokerSide.Close() })
	conn := ipc.NewConn(adapterSide)
	a.ConnMu.Lock()
	a.Conn = conn
	a.ConnMu.Unlock()
	peer := ipc.NewConn(brokerSide)

	done := make(chan struct{})
	go func() {
		a.fireRecover(context.Background(), conn, "thread-board", "/projects/c3")
		close(done)
	}()
	if _, err := peer.ReadFrame(); err != nil {
		t.Fatalf("read recover request: %v", err)
	}
	resp, _ := json.Marshal(ipc.RecoverSessionResp{
		Op: ipc.OpRecoverSessionResult, Recovered: true, Channel: channel.BoardChannelName, ChatID: 1, Name: "board:plan",
		Routes: []ipc.RouteRef{boardTestTopic, boardTestBoard}, Output: &boardTestBoard,
	})
	a.DispatchRecovered(resp)
	<-done
	a.RouteMu.Lock()
	remembered, routes := a.LastAttach, len(a.Routes)
	a.RouteMu.Unlock()
	if remembered != nil || routes != 2 {
		t.Fatalf("remembered=%+v routes=%d, want nothing remembered and both routes held", remembered, routes)
	}
}
