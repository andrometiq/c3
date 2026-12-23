package main

import (
	"context"
	"testing"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/ipc"
)

func TestToolsReachBrokerAndReturnItsAnswers(t *testing.T) {
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("C3_AGY_CWD", t.TempDir())
	a := newAdapter()
	adaptertest.RunSession(t, a.buildMCPServer(), &a.Session, &a.brokerVersion, func(ctx context.Context, conn *ipc.Conn) {
		a.bmu.Lock()
		a.conn = conn
		a.bmu.Unlock()
		go a.brokerReader(ctx)
	})
}
