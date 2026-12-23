package main

import (
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/c3types"
)

// TestAdviseBrokerDown_FrameRenders proves the D5 advisory actually renders as a
// visible Claude channel frame — it reuses the broker's InboundSystem shape, so
// buildClaudeChannelFrame's System case must produce non-empty content.
func TestAdviseBrokerDown_FrameRenders(t *testing.T) {
	isolateAdapterTest(t)
	in := &c3types.Inbound{
		Channel: "c3",
		Kind:    c3types.InboundSystem,
		Event: &c3types.InboundEvent{System: &c3types.SystemEvent{
			Source: "c3", Level: "warn", Title: "C3 broker unreachable", Message: "inbound is down",
		}},
	}
	frame := buildClaudeChannelFrame(in)
	content, ok := frame["content"].(string)
	if !ok || strings.TrimSpace(content) == "" {
		t.Fatalf("system-event frame content = %v; want a non-empty string so the advisory is visible", frame["content"])
	}
}
