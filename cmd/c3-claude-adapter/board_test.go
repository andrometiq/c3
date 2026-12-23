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
	"github.com/Andrometiq/c3/internal/sessionhandoff"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

var (
	boardTestTopicID = int64(281)
	boardTestTopic   = ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &boardTestTopicID, Name: "c3"}
	boardTestBoard   = ipc.RouteRef{Channel: channel.BoardChannelName, ChatID: 1, Name: "board:plan"}
)

// boardAttachTurn runs one attach tool call with args and answers it with resp.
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
	isolateAdapterTest(t)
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

func TestBoardAttachIsNeverRememberedForReplay(t *testing.T) {
	isolateAdapterTest(t)
	title := titleScope(t)
	a := newAdapterWithDummyConn(t)
	boardAttachTurn(t, a, map[string]any{"expr": "c3"}, ipc.AttachedMsg{
		Op: ipc.OpAttached, OK: true, Channel: "telegram", ChatID: -100, TopicID: &boardTestTopicID, Name: "c3",
		Routes: []ipc.RouteRef{boardTestTopic}, Output: &boardTestTopic,
	})
	titled := title.String()
	if titled == "" {
		t.Fatal("a topic attach set no title")
	}
	// An explicit board attach, then a bare attach the broker answered from a board output.
	for _, args := range []map[string]any{{"expr": "+board:plan"}, {}} {
		boardAttachTurn(t, a, args, ipc.AttachedMsg{
			Op: ipc.OpAttached, OK: true, Channel: channel.BoardChannelName, ChatID: 1, Name: "board:plan",
			Routes: []ipc.RouteRef{boardTestTopic, boardTestBoard}, Output: &boardTestBoard,
		})
	}
	a.RouteMu.Lock()
	remembered := a.LastAttach
	a.RouteMu.Unlock()
	if remembered == nil || remembered.Expr != "c3" {
		t.Fatalf("remembered=%+v, want the topic attach", remembered)
	}
	if title.String() != titled {
		t.Fatalf("a board attach retitled the terminal: %q", title.String())
	}
}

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
