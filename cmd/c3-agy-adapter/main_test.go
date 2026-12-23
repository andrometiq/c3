package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// textBlocks extracts the Text of every *mcp.TextContent in a CallToolResult,
// so the assertions below don't depend on block ordering helpers.
func textBlocks(t *testing.T, res *mcp.CallToolResult) []string {
	t.Helper()
	if res == nil {
		t.Fatal("nil CallToolResult")
	}
	var out []string
	for _, c := range res.Content {
		tc, ok := c.(*mcp.TextContent)
		if !ok {
			t.Fatalf("content block is %T, want *mcp.TextContent", c)
		}
		out = append(out, tc.Text)
	}
	return out
}

// TestStopPollDescriptionHonesty locks finding 4 (updated for live-push agy):
// poll-close events arrive automatically only once live push is armed via
// `c3-agy-adapter register`; while pull-only, synthesized channel events are
// never queued and cannot be recovered via fetch_queue, so stop_poll must
// accurately qualify both modes and still point at stop_poll as deterministic.
func TestStopPollDescriptionHonesty(t *testing.T) {
	a := newAdapter()
	srv := a.buildMCPServer()
	if srv == nil {
		t.Fatal("buildMCPServer returned nil")
	}

	clientT, serverT := mcp.NewInMemoryTransports()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() { _ = srv.Run(ctx, serverT) }()

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "0.0.0"}, nil)
	sess, err := client.Connect(ctx, clientT, nil)
	if err != nil {
		t.Fatalf("client.Connect: %v", err)
	}
	defer sess.Close()

	listResult, err := sess.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	var desc string
	found := false
	for _, tool := range listResult.Tools {
		if tool.Name == "stop_poll" {
			desc = tool.Description
			found = true
			break
		}
	}
	if !found {
		t.Fatal("stop_poll tool not registered")
	}
	if !strings.Contains(desc, "live push") {
		t.Errorf("stop_poll description should explain when poll-close events arrive automatically (live push armed): %q", desc)
	}
	if !strings.Contains(desc, "fetch_queue") {
		t.Errorf("stop_poll description should reference fetch_queue when explaining pull-only fallback: %q", desc)
	}
	if !strings.Contains(desc, "pull-only") {
		t.Errorf("stop_poll description should state pull-only fallback behavior: %q", desc)
	}
}
