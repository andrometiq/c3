package main

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/mcptools"
)

// TestStopPollDescriptionHonesty checks that stop_poll qualifies both modes:
// poll-close events arrive automatically once live push is armed via
// `c3-agy-adapter register`, and while pull-only they are queued as text
// messages for fetch_queue.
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

// TestServedToolsMatchAgyToolList pins the tools c3-agy-adapter actually serves
// to mcptools.AgyTools so Antigravity's hook/policy allowlist cannot drift from
// the adapter.
func TestServedToolsMatchAgyToolList(t *testing.T) {
	a := newAdapter()
	srv := a.buildMCPServer()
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

	list, err := sess.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	served := make([]string, 0, len(list.Tools))
	for _, tool := range list.Tools {
		served = append(served, tool.Name)
	}
	want := mcptools.AgyTools()
	slices.Sort(served)
	slices.Sort(want)
	if !slices.Equal(served, want) {
		t.Fatalf("served tools = %v, want mcptools.AgyTools() = %v", served, want)
	}
}
