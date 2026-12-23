package main

import (
	"context"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/ipc"
)

// sessionAdapter is an adapter whose environment names no conversation.
func sessionAdapter(t *testing.T) *adapter {
	t.Helper()
	t.Setenv("GROK_HOME", t.TempDir())
	t.Setenv("GROK_SESSION_ID", "")
	t.Setenv("C3_GROK_SESSION_ID", "")
	t.Setenv("C3_GROK_CWD", t.TempDir())
	return newAdapter()
}

func TestToolsReachBrokerAndReturnItsAnswers(t *testing.T) {
	a := sessionAdapter(t)
	adaptertest.RunSession(t, a.buildMCPServer(), &a.Session, &a.brokerVersion, func(ctx context.Context, conn *ipc.Conn) {
		a.bmu.Lock()
		a.conn = conn
		a.bmu.Unlock()
		go a.brokerReader(ctx)
	})
}

// startSession connects an adapter as run does.
func startSession(t *testing.T) func(ctx context.Context) (*mcp.Server, *adaptercore.Session) {
	a := sessionAdapter(t)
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
	adaptertest.RunWebRestart(t, startSession(t))
}
