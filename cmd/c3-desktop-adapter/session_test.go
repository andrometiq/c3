package main

import (
	"context"
	"testing"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/ipc"
)

func TestToolsReachBrokerAndReturnItsAnswers(t *testing.T) {
	t.Setenv("C3_DESKTOP_SESSION", "desktop-session")
	t.Setenv("C3_DESKTOP_CWD", t.TempDir())
	a := newAdapter()
	adaptertest.RunSession(t, a.buildMCPServer(), &a.Session, &a.brokerVersion, func(ctx context.Context, conn *ipc.Conn) {
		a.bmu.Lock()
		a.conn = conn
		a.bmu.Unlock()
		go a.brokerReader(ctx)
	})
}
