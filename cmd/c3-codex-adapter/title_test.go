package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/termtitle"
)

// titleScope swaps termtitle's package
// writer + isTTY probe for the lifetime of the test. Forces tty=true
// and clears C3_NO_TERMINAL_TITLE so production gating reduces to a
// no-op.
func titleScope(t *testing.T) *bytes.Buffer {
	t.Helper()
	t.Setenv("C3_NO_TERMINAL_TITLE", "")
	var buf bytes.Buffer
	prevW := termtitle.SetWriter(&buf)
	prevTTY := termtitle.SetIsTTY(func() bool { return true })
	t.Cleanup(func() {
		termtitle.SetWriter(prevW)
		termtitle.SetIsTTY(prevTTY)
	})
	return &buf
}

// drivePendingAttached mirrors onAttached without a real broker.
// Polls for pending["attached"] registration to avoid a fixed sleep.
func drivePendingAttached(t *testing.T, a *adapter, msg ipc.AttachedMsg) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		a.PendingMu.Lock()
		_, ok := a.Pending["attached"]
		a.PendingMu.Unlock()
		if ok {
			raw, err := json.Marshal(msg)
			if err != nil {
				t.Fatalf("marshal attached response: %v", err)
			}
			a.DispatchAttached(raw, nil)
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("pending['attached'] never registered")
}

// newAdapterWithDummyConn wires the adapter to one end of net.Pipe and
// drains the other end so toolAttach's WriteJSON doesn't block.
func newAdapterWithDummyConn(t *testing.T) *adapter {
	t.Helper()
	a := newAdapter()
	pipeA, pipeB := net.Pipe()
	a.ConnMu.Lock()
	a.Conn = ipc.NewConn(pipeA)
	a.ConnMu.Unlock()
	t.Cleanup(func() {
		_ = pipeA.Close()
		_ = pipeB.Close()
	})
	go func() {
		buf := make([]byte, 4096)
		for {
			if _, err := pipeB.Read(buf); err != nil {
				return
			}
		}
	}()
	return a
}

// newAttachReq builds an mcp.CallToolRequest whose Params.Arguments is
// the JSON encoding of args. Matches the SDK raw-arg handler contract.
func newAttachReq(t *testing.T, args map[string]any) *mcp.CallToolRequest {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatalf("marshal args: %v", err)
	}
	return &mcp.CallToolRequest{
		Params: &mcp.CallToolParamsRaw{
			Name:      "attach",
			Arguments: raw,
		},
	}
}

func callToolAttachSync(t *testing.T, a *adapter, resp ipc.AttachedMsg) *mcp.CallToolResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	req := newAttachReq(t, map[string]any{"name": "foo"})
	done := make(chan *mcp.CallToolResult, 1)
	go func() {
		result, _ := a.toolAttach(ctx, req)
		done <- result
	}()
	drivePendingAttached(t, a, resp)
	select {
	case result := <-done:
		return result
	case <-ctx.Done():
		t.Fatal("toolAttach did not return in time")
	}
	return nil
}

func attachResultText(t *testing.T, result *mcp.CallToolResult) string {
	t.Helper()
	if result == nil || len(result.Content) == 0 {
		t.Fatalf("toolAttach result = %+v", result)
	}
	content, ok := result.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("content[0] is %T, want *mcp.TextContent", result.Content[0])
	}
	return content.Text
}
