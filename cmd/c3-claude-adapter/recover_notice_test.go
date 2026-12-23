package main

import (
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/ipc"
)

// TestRenderRecoverNotice_SurfacesBacklogPreview covers BUG #2: a recovered
// resume that carries a backlog preview (QueuedSummary) must actively SURFACE
// the held messages (sender + kind + preview + total) and instruct the agent to
// drain the rest via fetch_queue — not just a bare count. And it must survive
// the deferred-notice (setPending → takePending) path the resume idle gap relies
// on (channel frames in the idle gap are dropped by Claude Code).
func TestRenderRecoverNotice_SurfacesBacklogPreview(t *testing.T) {
	isolateAdapterTest(t)
	resp := ipc.RecoverSessionResp{
		Recovered: true, Name: "c3", QueuedCount: 3,
		QueuedSummary: []ipc.QueuedItem{
			{MessageID: 1, Sender: "@k", Kind: "text", Preview: "deploy the thing"},
			{MessageID: 2, Sender: "@k", Kind: "voice", Preview: "(voice)"},
		},
	}
	out := renderRecoverNotice(resp)
	// The count is worded at-resume (§3c) — fetch_queue's Remaining is the live count.
	for _, want := range []string{"deploy the thing", "@k", "voice", "fetch_queue", "and 1 more", "at resume"} {
		if !strings.Contains(out, want) {
			t.Fatalf("recover notice missing %q:\n%s", want, out)
		}
	}
	// The preview must survive the deferred-notice flush path.
	a := &adapter{}
	a.setPendingRecoverNotice(out)
	got, ok := a.takePendingRecoverNotice()
	if !ok || !strings.Contains(got, "deploy the thing") {
		t.Fatalf("flushed deferred notice lost the backlog preview: ok=%v\n%s", ok, got)
	}
}

// TestTakePendingRecoverNotice covers the deferred-CLI-notice logic (task #47):
// the notice must emit at most once, and — with the pendingRecoverTTL drop
// REMOVED — it must persist until the first take however long it waited (the
// flush's live re-peek makes a stale count impossible, so the old minutes-late
// drop was a silent-loss-of-awareness bug).
func TestTakePendingRecoverNotice(t *testing.T) {
	isolateAdapterTest(t)
	a := &adapter{}

	// Nothing pending → no emit.
	if text, ok := a.takePendingRecoverNotice(); ok || text != "" {
		t.Fatalf("empty: got (%q, %v), want (\"\", false)", text, ok)
	}

	// Fresh pending → returned exactly once, then cleared.
	a.setPendingRecoverNotice("hello")
	if text, ok := a.takePendingRecoverNotice(); !ok || text != "hello" {
		t.Fatalf("fresh: got (%q, %v), want (\"hello\", true)", text, ok)
	}
	if text, ok := a.takePendingRecoverNotice(); ok || text != "" {
		t.Fatalf("second take must not re-emit: got (%q, %v), want (\"\", false)", text, ok)
	}

	// A notice that has waited a long time is STILL returned (no TTL drop).
	a.setPendingRecoverNotice("late")
	if text, ok := a.takePendingRecoverNotice(); !ok || text != "late" {
		t.Fatalf("long-delayed notice must still emit (no TTL): got (%q, %v), want (\"late\", true)", text, ok)
	}
}
