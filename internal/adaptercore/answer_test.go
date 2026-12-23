package adaptercore

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/ipc"
)

// Only the broker's own refusal is sure to have done nothing. A host may tell its agent so.
func TestACallTellsWhetherTheBrokerAnswered(t *testing.T) {
	question := map[string]any{"question": "Which?", "options": []any{"A"}}
	for name, test := range map[string]struct {
		ask      bool
		answer   func(t *testing.T, s *Session, id string, cancel func())
		isMissed bool
	}{
		"refused": {false, func(t *testing.T, s *Session, id string, _ func()) {
			s.DispatchToolResult(frame(t, ipc.ToolResultMsg{ID: id, Error: &ipc.ErrorPayload{Code: -32000, Message: "no route"}}))
		}, false},
		"the broker's worker is stuck": {false, func(t *testing.T, s *Session, id string, _ func()) {
			s.DispatchToolResult(frame(t, ipc.ToolResultMsg{ID: id, Error: &ipc.ErrorPayload{Code: ipc.CodeNoAnswer, Message: "no answer"}}))
		}, true},
		"the broker went": {false, func(_ *testing.T, s *Session, _ string, _ func()) { s.WakePendingWithErr("gone") }, true},
		"the caller left": {false, func(_ *testing.T, _ *Session, _ string, cancel func()) { cancel() }, true},
		"ask refused": {true, func(t *testing.T, s *Session, id string, _ func()) {
			s.DispatchAskRegistered(frame(t, ipc.AskRegisteredMsg{AskID: id, Err: "no route"}))
		}, false},
		"ask, the broker went": {true, func(_ *testing.T, s *Session, _ string, _ func()) { s.WakeAsks("gone") }, true},
		"ask, the broker went after showing it": {true, func(t *testing.T, s *Session, id string, _ func()) {
			s.AskMu.Lock()
			shown := s.AskRegistrations[id]
			s.AskMu.Unlock()
			s.DispatchAskRegistered(frame(t, ipc.AskRegisteredMsg{AskID: id, OK: true}))
			for len(shown) != 0 {
				time.Sleep(time.Millisecond)
			}
			s.WakeAsks("gone")
		}, true},
		"ask, the caller left": {true, func(_ *testing.T, _ *Session, _ string, cancel func()) { cancel() }, true},
	} {
		t.Run(name, func(t *testing.T) {
			s := NewSession("test")
			conn, broker := brokerPipe(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := start(func() *mcp.CallToolResult {
				if test.ask {
					return s.Ask(ctx, conn, question, 5*time.Second, 5*time.Second)
				}
				return s.CallTool(ctx, conn, "reply", nil)
			})
			var request struct {
				ID    string `json:"id"`
				AskID string `json:"ask_id"`
			}
			read(t, broker, &request)
			test.answer(t, &s, request.ID+request.AskID, cancel)
			result := <-done
			if !result.IsError || errors.Is(result.GetError(), ErrNoAnswer) != test.isMissed {
				t.Fatalf("%q, error %v; want no answer: %v", resultTexts(t, result), result.GetError(), test.isMissed)
			}
		})
	}
}
