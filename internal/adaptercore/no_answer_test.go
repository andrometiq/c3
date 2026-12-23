package adaptercore

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
)

// A call that the broker took and did not answer in time may have been carried out.
func TestACallWithoutAnAnswerInTimeCountsAsUnanswered(t *testing.T) {
	for name, call := range map[string]func(context.Context, *Session, *ipc.Conn) *mcp.CallToolResult{
		"a tool": func(ctx context.Context, s *Session, conn *ipc.Conn) *mcp.CallToolResult {
			return s.CallTool(ctx, conn, "reply", nil)
		},
		"attach": func(ctx context.Context, s *Session, conn *ipc.Conn) *mcp.CallToolResult {
			_, failed := s.Attach(ctx, conn, ipc.AttachReq{Op: ipc.OpAttach, Name: "c3"}, nil)
			return failed
		},
	} {
		for _, isCanceled := range []bool{false, true} {
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					s := NewSession("test")
					conn, broker := brokerPipe(t)
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					done := start(func() *mcp.CallToolResult { return call(ctx, &s, conn) })
					var request map[string]any
					read(t, broker, &request)
					if isCanceled {
						cancel()
					}
					if result := <-done; !result.IsError || !errors.Is(result.GetError(), ErrNoAnswer) {
						t.Fatalf("canceled %v: %q, error %v", isCanceled, resultTexts(t, result), result.GetError())
					}
				})
			})
		}
	}
}

func TestAnAttachedBoardIsNotTheOneToReplay(t *testing.T) {
	s := NewSession("test")
	conn, broker := brokerPipe(t)
	done := attach(t, context.Background(), &s, conn, broker, "board:plan")
	board := ipc.RouteRef{Channel: channel.BoardChannelName, ChatID: 1, Name: "plan"}
	s.DispatchAttached(frame(t, ipc.AttachedMsg{OK: true, Channel: board.Channel, Name: "plan", Routes: []ipc.RouteRef{board}, Output: &board}), nil)
	<-done
	if s.LastAttach != nil {
		t.Fatalf("remembered %+v", s.LastAttach)
	}
}

// The first of two attaches succeeds after the second took its place, and the second is refused.
func TestAReplacedAttachThatSucceedsIsTheOneToReplay(t *testing.T) {
	s := NewSession("test")
	conn, broker := brokerPipe(t)
	first := attach(t, context.Background(), &s, conn, broker, "c3")
	second := attach(t, context.Background(), &s, conn, broker, "other")
	s.DispatchAttached(frame(t, ipc.AttachedMsg{OK: true, Channel: "telegram", Name: "c3", Routes: []ipc.RouteRef{testTopic}, Output: &testTopic}), nil)
	s.DispatchAttached(frame(t, ipc.AttachedMsg{Err: "held by another"}), nil)
	<-first
	<-second
	if s.LastAttach == nil || s.LastAttach.Name != "c3" {
		t.Fatalf("remembered %+v, want the attach that succeeded", s.LastAttach)
	}
}
