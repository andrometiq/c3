package main

import (
	"context"
	"encoding/json"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/ipc"
)

func askRequest(t *testing.T, question string, options []string) *mcp.CallToolRequest {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"question": question, "options": options})
	if err != nil {
		t.Fatalf("marshal args: %v", err)
	}
	return &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Arguments: raw}}
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return raw
}

// The owner may take minutes to answer; only the broker's own word that the
// question is shown has the short limit.
func TestAskWaitsItsOwnTimeForTheAnswer(t *testing.T) {
	isolateAdapterTest(t)
	previous := askAnswerTimeout
	askAnswerTimeout = 30 * time.Millisecond
	t.Cleanup(func() { askAnswerTimeout = previous })
	adapterSide, brokerSide := net.Pipe()
	t.Cleanup(func() { _ = adapterSide.Close(); _ = brokerSide.Close() })
	a := newAdapter()
	a.Conn = ipc.NewConn(adapterSide)
	go func() {
		raw, err := ipc.NewConn(brokerSide).ReadFrame()
		if err != nil {
			return
		}
		var req ipc.AskRegisterReq
		_ = json.Unmarshal(raw, &req)
		registered, _ := json.Marshal(ipc.AskRegisteredMsg{AskID: req.AskID, OK: true})
		a.DispatchAskRegistered(registered)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	result, err := a.toolAsk(ctx, askRequest(t, "Which?", []string{"A"}))
	if err != nil || result.IsError || !strings.Contains(adaptertest.ResultText(t, result), "timed out") {
		t.Fatalf("result=%+v err=%v, want the notice that nobody answered", result, err)
	}
}
