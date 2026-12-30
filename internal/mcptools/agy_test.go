package mcptools

import "testing"

func TestAgyTools_ClosedExactSet(t *testing.T) {
	tools := AgyTools()
	if len(tools) == 0 {
		t.Fatal("AgyTools() is empty")
	}
	seen := make(map[string]bool, len(tools))
	for _, name := range tools {
		if name == "" {
			t.Fatal("AgyTools() contains empty name")
		}
		if seen[name] {
			t.Fatalf("AgyTools() contains duplicate %q", name)
		}
		seen[name] = true
		if !IsAgyTool(name) {
			t.Fatalf("IsAgyTool(%q) = false, want true", name)
		}
	}
	if !IsAgyTool("watch") {
		t.Fatal("IsAgyTool(\"watch\") = false, want true")
	}

	for _, bad := range []string{"", "watc", "watch2", "watch_extra", "watch*", "mcp_c3_c3_watch", "WATCH", "unknown"} {
		if IsAgyTool(bad) {
			t.Fatalf("IsAgyTool(%q) = true, want false", bad)
		}
	}

	// Mutating the returned slice must not change the closed set.
	first := tools[0]
	tools[0] = "tampered"
	if IsAgyTool("tampered") || !IsAgyTool(first) {
		t.Fatal("mutating AgyTools() slice altered IsAgyTool results")
	}
}

func TestAgyT3Tools_ClosedExactSetExcludesRouting(t *testing.T) {
	tools := AgyT3Tools()
	if len(tools) == 0 {
		t.Fatal("AgyT3Tools() is empty")
	}
	seen := make(map[string]bool, len(tools))
	for _, name := range tools {
		if name == "" || seen[name] {
			t.Fatalf("invalid or duplicate tool %q", name)
		}
		seen[name] = true
		if !IsAgyT3Tool(name) {
			t.Fatalf("IsAgyT3Tool(%q) = false, want true", name)
		}
	}
	if !IsAgyT3Tool("topics") {
		t.Fatal("IsAgyT3Tool(\"topics\") = false, want true: it only lists")
	}
	for _, excluded := range []string{"attach", "detach", "output", "fetch_queue", "", "REPLY", "reply_extra", "mcp_c3_t3_reply"} {
		if IsAgyT3Tool(excluded) {
			t.Fatalf("IsAgyT3Tool(%q) = true, want false", excluded)
		}
	}
	first := tools[0]
	tools[0] = "tampered"
	if IsAgyT3Tool("tampered") || !IsAgyT3Tool(first) {
		t.Fatal("mutating AgyT3Tools() slice altered IsAgyT3Tool results")
	}
}
