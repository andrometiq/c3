package main

import (
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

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
			a := newAdapter()
			adaptertest.AttachDummyConn(t, &a.Session)
			a.HelloAck.Capabilities = test.initCaps
			_ = a.buildInstructions()
			result := adaptertest.CallAttachSync(t, &a.Session, a.toolAttach, map[string]any{"name": "foo"}, ipc.AttachedMsg{
				Op:      ipc.OpAttached,
				OK:      true,
				Channel: "web",
				Name:    "web",
				Capabilities: &c3types.Capabilities{
					Channel: "web", RichText: true, SpokenReplies: true,
				},
			}, a.onAttached)
			if result.IsError {
				t.Fatalf("toolAttach returned an error: %q", adaptertest.ResultText(t, result))
			}
			text := adaptertest.ResultText(t, result)
			for _, want := range []string{"CHANNEL CAPABILITIES (web):", "Spoken replies: POSSIBLE", "WHILE VOICE IS ON"} {
				if !strings.Contains(text, want) {
					t.Errorf("attach web result missing %q:\n%s", want, text)
				}
			}
		})
	}
}
