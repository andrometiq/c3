package main

import (
	"testing"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/ipc"
)

func TestInstructionsLeadWithTheFormatRuleAndFit(t *testing.T) {
	isolateAdapterTest(t)
	adaptertest.RunInstructionsLimit(t, func(ack ipc.HelloAckMsg) string {
		// The longest live-route preamble.
		a := &adapter{crossSession: &crossSessionTransport{}}
		a.HelloAck = ack
		a.renderRoute = a.crossSessionProbeLocked("no Claude Code host identified in the process tree")
		return a.buildInstructions()
	})
}
