package main

import (
	"context"
	"os"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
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

func TestServesTheSameWords(t *testing.T) {
	a := sessionAdapter(t)
	t.Setenv("C3_GROK_CWD", "/work")
	adaptertest.RunServed(t, a.buildMCPServer, &a.HelloAck, &a.dispatched,
		adaptertest.Variant{Name: "in a conversation", Set: func() { t.Setenv("GROK_SESSION_ID", "conversation") }})
}

func TestToolsReachBrokerAndReturnItsAnswers(t *testing.T) {
	a := sessionAdapter(t)
	adaptertest.RunSession(t, a.buildMCPServer(), &a.Session, a.brokerReader)
}

func TestToolsAnswerWordForWord(t *testing.T) {
	a := sessionAdapter(t)
	adaptertest.RunTools(t, a.buildMCPServer, &a.Session, a.brokerReader, adaptertest.Words{CWD: os.Getenv("C3_GROK_CWD")})
	if a.forwardEpoch.Load() == 0 {
		t.Error("fetches that emptied the queue did not count")
	}
}

// startSession connects an adapter as run does.
func startSession(t *testing.T) func(ctx context.Context) (*mcp.Server, *adaptercore.Session) {
	a := sessionAdapter(t)
	return func(ctx context.Context) (*mcp.Server, *adaptercore.Session) {
		if err := a.Connect(); err != nil {
			t.Fatal(err)
		}
		if err := a.hello(); err != nil {
			t.Fatal(err)
		}
		go a.brokerReader(ctx)
		return a.buildMCPServer(), &a.Session
	}
}

func TestBrokerRestartKeepsRoutesAndMessages(t *testing.T) {
	adaptertest.RunRestart(t, startSession(t))
}

func TestBrokerRestartKeepsAWebSessionOnTheWebChat(t *testing.T) {
	adaptertest.RunWebRestart(t, startSession(t))
}

func TestBrokerRestartKeepsTheConversation(t *testing.T) {
	start := startSession(t)
	t.Setenv("GROK_SESSION_ID", "conversation")
	adaptertest.RunConversationRestart(t, start)
}
