package main

import (
	"context"
	"testing"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/ipc"
)

func TestToolsReachBrokerAndReturnItsAnswers(t *testing.T) {
	t.Setenv("C3_ALLOW_HEADLESS_ATTACH", "1")
	for _, key := range []string{"CURSOR_CONVERSATION_ID", "CURSOR_AGENT_CONVERSATION_ID", "CURSOR_CHAT_ID"} {
		t.Setenv(key, "")
	}
	t.Setenv("C3_CURSOR_CWD", t.TempDir())
	a := newAdapter()
	adaptertest.RunSession(t, a.buildMCPServer(), func(ctx context.Context, conn *ipc.Conn) {
		a.bmu.Lock()
		a.conn = conn
		a.bmu.Unlock()
		a.brokerVersion.Store(int64(ipc.ProtocolVersion))
		go a.brokerReader(ctx)
	})
}
