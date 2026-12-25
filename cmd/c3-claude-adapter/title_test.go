package main

import (
	"context"
	"encoding/json"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

// drivePendingAttached pumps a synthetic OpAttached response into the
// adapter's pending["attached"] channel so toolAttach returns. Mirrors
// brokerReader's onAttached helper without requiring a real
// broker conn. Polls for the registration to avoid a fixed sleep.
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
			a.onAttached(raw)
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("pending['attached'] never registered")
}

// newAdapterWithDummyConn returns an adapter wired to one end of a
// net.Pipe so toolAttach's WriteJSON to the broker succeeds. The other
// end is drained in a goroutine to keep the writer from blocking.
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

// newAttachReq builds a mcp.CallToolRequest with the supplied args
// encoded as Params.Arguments (json.RawMessage), matching the SDK's
// raw-arg handler contract that toolAttach already uses.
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

// callToolAttachSync invokes toolAttach in a goroutine, drives the
// pending channel with the supplied response, and returns when
// toolAttach returns. Ensures the title-emit (if any) has flushed
// before the test reads the buffer.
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

// ── tests ───────────────────────────────────────────────────────────────────

func TestToolAttach_WebResultIncludesSpokenReplyGuidance(t *testing.T) {
	isolateAdapterTest(t)
	for _, test := range []struct {
		name     string
		initCaps *c3types.Capabilities
	}{
		{name: "after telegram initialize", initCaps: &c3types.Capabilities{Channel: "telegram", RichText: true}},
		{name: "after unknown initialize"},
	} {
		t.Run(test.name, func(t *testing.T) {
			a := newAdapterWithDummyConn(t)
			a.HelloAck.Capabilities = test.initCaps
			_ = a.buildInstructions()
			result := callToolAttachSync(t, a, ipc.AttachedMsg{
				Op:      ipc.OpAttached,
				OK:      true,
				Channel: "web",
				Name:    "web",
				Capabilities: &c3types.Capabilities{
					Channel: "web", RichText: true, SpokenReplies: true,
				},
			})
			if result.IsError {
				t.Fatalf("toolAttach returned an error: %q", resultText(t, result))
			}
			text := resultText(t, result)
			for _, want := range []string{"CHANNEL CAPABILITIES (web):", "Spoken replies: POSSIBLE", "WHILE VOICE IS ON"} {
				if !strings.Contains(text, want) {
					t.Errorf("attach web result missing %q:\n%s", want, text)
				}
			}
		})
	}
}
