package main

import (
	"context"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
)

// sessionAdapter is an adapter whose environment names no conversation.
func sessionAdapter(t *testing.T) *adapter {
	t.Helper()
	t.Setenv("C3_ALLOW_HEADLESS_ATTACH", "1")
	for _, key := range []string{"CURSOR_CONVERSATION_ID", "CURSOR_AGENT_CONVERSATION_ID", "CURSOR_CHAT_ID"} {
		t.Setenv(key, "")
	}
	t.Setenv("C3_CURSOR_CWD", t.TempDir())
	return newAdapter()
}

func TestToolsReachBrokerAndReturnItsAnswers(t *testing.T) {
	a := sessionAdapter(t)
	adaptertest.RunSession(t, a.buildMCPServer(), &a.Session, a.brokerReader)
}

func TestToolsAnswerWordForWord(t *testing.T) {
	a := sessionAdapter(t)
	adaptertest.RunTools(t, a.buildMCPServer(), &a.Session, a.brokerReader, "Error: ", "re-transcribed: Fresh transcript: ")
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
	t.Setenv("CURSOR_CONVERSATION_ID", "conversation")
	adaptertest.RunConversationRestart(t, start)
}
