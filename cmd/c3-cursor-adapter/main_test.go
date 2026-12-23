package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestParseFetchLimitStr(t *testing.T) {
	cases := []struct {
		in        string
		wantLimit int
		wantAll   bool
	}{
		{"", 0, true},
		{"all", 0, true},
		{"ALL", 0, true},
		{"5", 5, false},
		{" 3 ", 3, false},
		{"999", 50, false},
		{"0", 0, true},
		{"nope", 0, true},
	}
	for _, c := range cases {
		gotL, gotA := parseFetchLimitStr(c.in)
		if gotL != c.wantLimit || gotA != c.wantAll {
			t.Errorf("parseFetchLimitStr(%q) = (%d,%v), want (%d,%v)",
				c.in, gotL, gotA, c.wantLimit, c.wantAll)
		}
	}
}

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

// TestStopPollDescriptionHonesty checks that stop_poll matches pull-only
// behavior: poll-close events are not pushed here and instead queue as text
// messages for fetch_queue, while stop_poll closes an open poll early.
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
	if strings.Contains(desc, "arrive automatically") {
		t.Errorf("stop_poll description still promises auto-arrival (pull-only host cannot render events): %q", desc)
	}
	if !strings.Contains(desc, "fetch_queue") {
		t.Errorf("stop_poll description should reference fetch_queue when setting honest expectations: %q", desc)
	}
	if !strings.Contains(desc, "pull-only") {
		t.Errorf("stop_poll description should state this host is pull-only: %q", desc)
	}
}
