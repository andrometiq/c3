package main

import (
	"context"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/ipc"
)

func TestToolsReachBrokerAndReturnItsAnswers(t *testing.T) {
	isolateAdapterTest(t)
	a := newAdapter()
	adaptertest.RunSession(t, a.buildMCPServer(), &a.Session, &a.brokerVersion, func(ctx context.Context, conn *ipc.Conn) {
		a.bmu.Lock()
		a.conn = conn
		a.bmu.Unlock()
		go a.brokerReader(ctx)
	})
}

// startSession connects an adapter as run does.
func startSession(t *testing.T) func(ctx context.Context) (*mcp.Server, *adaptercore.Session) {
	t.Helper()
	a := newAdapter()
	return func(ctx context.Context) (*mcp.Server, *adaptercore.Session) {
		if err := a.connectBroker(); err != nil {
			t.Fatal(err)
		}
		if err := a.hello(); err != nil {
			t.Fatal(err)
		}
		go a.brokerReader(ctx)
		return a.buildMCPServer(), &a.Session
	}
}

func TestBrokerRestartKeepsAWebSessionOnTheWebChat(t *testing.T) {
	isolateAdapterTest(t)
	adaptertest.RunWebRestart(t, startSession(t))
}
