package main

import (
	"testing"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/ipc"
)

func TestInstructionsLeadWithTheFormatRuleAndFit(t *testing.T) {
	adaptertest.RunInstructionsLimit(t, func(ack ipc.HelloAckMsg) string {
		a := &adapter{}
		a.HelloAck = ack
		return a.buildInstructions()
	})
}
