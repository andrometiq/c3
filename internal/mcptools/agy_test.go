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
