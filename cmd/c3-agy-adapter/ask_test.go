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

func TestToolAsk_Validation(t *testing.T) {
	a := newAdapter()
	cases := []struct {
		name string
		args map[string]any
		want string
	}{
		{"missing question", map[string]any{"options": []string{"A"}}, "question is required"},
		{"free_text rejected", map[string]any{"question": "Why?", "free_text": true}, "not yet supported"},
		{"allow_other rejected", map[string]any{"question": "Pick", "options": []string{"A"}, "allow_other": true}, "not yet supported"},
		{"empty options", map[string]any{"question": "Pick", "options": []string{}}, "at least one option"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := callAskTool(t, a, tc.args)
			if !res.IsError || !strings.Contains(firstText(t, res), tc.want) {
				t.Fatalf("got isError=%v text=%q, want error containing %q", res.IsError, firstText(t, res), tc.want)
			}
		})
	}
}

func TestToolAsk_SingleAndMultiSelectRoundTrip(t *testing.T) {
	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()

	aConn := ipc.NewConn(aSide)
	bConn := ipc.NewConn(bSide)

	a := newAdapter()
	a.publishBrokerConnection(aConn)
	a.commitBrokerHello(aConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})

	// Single-select
	go func() {
		raw, err := bConn.ReadFrame()
		if err != nil {
			return
		}
		var req ipc.AskRegisterReq
		_ = json.Unmarshal(raw, &req)
		regRaw, _ := json.Marshal(ipc.AskRegisteredMsg{Op: ipc.OpAskRegistered, AskID: req.AskID, OK: true})
		a.dispatchAskRegistered(regRaw)
		resRaw, _ := json.Marshal(ipc.AskResultMsg{
			Op:     ipc.OpAskResult,
			AskID:  req.AskID,
			Answer: ipc.AskAnswer{Selected: []string{"Ship it"}},
		})
		a.dispatchAskResult(resRaw)
	}()

	res := callAskTool(t, a, map[string]any{
		"question": "Deploy now?",
		"options":  []string{"Ship it", "Wait"},
	})
	if res.IsError || firstText(t, res) != "Ship it" {
		t.Fatalf("single-select got isError=%v text=%q", res.IsError, firstText(t, res))
	}

	// Multi-select
	go func() {
		raw, err := bConn.ReadFrame()
		if err != nil {
			return
		}
		var req ipc.AskRegisterReq
		_ = json.Unmarshal(raw, &req)
		regRaw, _ := json.Marshal(ipc.AskRegisteredMsg{Op: ipc.OpAskRegistered, AskID: req.AskID, OK: true})
		a.dispatchAskRegistered(regRaw)
		resRaw, _ := json.Marshal(ipc.AskResultMsg{
			Op:     ipc.OpAskResult,
			AskID:  req.AskID,
			Answer: ipc.AskAnswer{Selected: []string{"Alpha", "Beta"}},
		})
		a.dispatchAskResult(resRaw)
	}()

	res = callAskTool(t, a, map[string]any{
		"question": "Which targets?",
		"options":  []string{"Alpha", "Beta", "Gamma"},
		"multi":    true,
	})
	if res.IsError || firstText(t, res) != "Selected:\n• Alpha\n• Beta" {
		t.Fatalf("multi-select got isError=%v text=%q", res.IsError, firstText(t, res))
	}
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
		a.dispatchAskRegistered(regRaw)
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
		a.dispatchAskRegistered(regRaw)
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
