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
	t.Setenv("C3_DESKTOP_SESSION", "desktop-session")
	t.Setenv("C3_DESKTOP_CWD", t.TempDir())
	return newAdapter()
}

func TestServesTheSameWords(t *testing.T) {
	a := sessionAdapter(t)
	adaptertest.RunServed(t, a.buildMCPServer, &a.HelloAck, &a.dispatched)
}

func TestToolsReachBrokerAndReturnItsAnswers(t *testing.T) {
	a := sessionAdapter(t)
	adaptertest.RunSession(t, a.buildMCPServer(), &a.Session, a.brokerReader)
}

func TestToolsAnswerWordForWord(t *testing.T) {
	a := sessionAdapter(t)
	adaptertest.RunTools(t, a.buildMCPServer, &a.Session, a.brokerReader, adaptertest.Words{
		Error: "Error: ", Transcript: "re-transcribed: Fresh transcript: ", CWD: os.Getenv("C3_DESKTOP_CWD"),
		Detached: adaptertest.NotAttached, MostLimit: "999", Peeks: `,"identities":true`,
		Advice: "Read these and respond or act as needed — use the `reply` tool to answer on Telegram.",
	})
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
