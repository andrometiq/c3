package main

import (
	"context"
	"encoding/json"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/ipc"
)

func callAskTool(t *testing.T, a *adapter, args map[string]any) *mcp.CallToolResult {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.toolAsk(context.Background(), &mcp.CallToolRequest{
		Params: &mcp.CallToolParamsRaw{Name: "ask", Arguments: raw},
	})
	if err != nil {
		t.Fatalf("toolAsk returned unexpected error: %v", err)
	}
	return res
}

func firstText(t *testing.T, res *mcp.CallToolResult) string {
	t.Helper()
	if res == nil || len(res.Content) == 0 {
		return ""
	}
	tc, ok := res.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("expected TextContent, got %T", res.Content[0])
	}
	return tc.Text
}

func TestToolAsk_TimeoutAndReconnectWake(t *testing.T) {
	origAns := askAnswerTimeout
	askAnswerTimeout = 60 * time.Millisecond
	defer func() { askAnswerTimeout = origAns }()

	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()

	aConn := ipc.NewConn(aSide)
	bConn := ipc.NewConn(bSide)

	a := newAdapter()
	a.publishBrokerConnection(aConn)
	a.commitBrokerHello(aConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})

	go func() {
		raw, err := bConn.ReadFrame()
		if err != nil {
			return
		}
		var req ipc.AskRegisterReq
		_ = json.Unmarshal(raw, &req)
		regRaw, _ := json.Marshal(ipc.AskRegisteredMsg{Op: ipc.OpAskRegistered, AskID: req.AskID, OK: true})
		a.DispatchAskRegistered(regRaw)
	}()

	res := callAskTool(t, a, map[string]any{
		"question": "Pick one",
		"options":  []string{"A", "B"},
	})
	if res.IsError || !strings.Contains(firstText(t, res), "timed out") {
		t.Fatalf("timeout got isError=%v text=%q", res.IsError, firstText(t, res))
	}

	// Broker disconnect wakes pending ask cleanly.
	askAnswerTimeout = 5 * time.Second
	done := make(chan *mcp.CallToolResult, 1)
	go func() {
		raw, err := bConn.ReadFrame()
		if err != nil {
			return
		}
		var req ipc.AskRegisterReq
		_ = json.Unmarshal(raw, &req)
		regRaw, _ := json.Marshal(ipc.AskRegisteredMsg{Op: ipc.OpAskRegistered, AskID: req.AskID, OK: true})
		a.DispatchAskRegistered(regRaw)
		time.Sleep(20 * time.Millisecond)
		a.wakePendingWithErr("broker reconnect")
	}()
	go func() {
		done <- callAskTool(t, a, map[string]any{
			"question": "Still there?",
			"options":  []string{"Yes"},
		})
	}()

	select {
	case res := <-done:
		if !res.IsError || !strings.Contains(firstText(t, res), "broker reconnect") {
			t.Fatalf("wake got isError=%v text=%q", res.IsError, firstText(t, res))
		}
	case <-time.After(time.Second):
		t.Fatal("toolAsk did not wake on broker reconnect")
	}
}
