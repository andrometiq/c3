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
	t.Setenv("C3_DCODE_CWD", t.TempDir())
	return newAdapter()
}

func TestServesTheSameWords(t *testing.T) {
	a := sessionAdapter(t)
	t.Setenv("C3_DCODE_CWD", "/work")
	adaptertest.RunServed(t, a.buildMCPServer, &a.HelloAck, &a.dispatched,
		adaptertest.Variant{Name: "live", Set: func() { a.eventPath = "/run/events.sock" }})
}

func TestToolsReachBrokerAndReturnItsAnswers(t *testing.T) {
	a := sessionAdapter(t)
	adaptertest.RunSession(t, a.buildMCPServer(), &a.Session, a.brokerReader)
}

func TestToolsAnswerWordForWord(t *testing.T) {
	a := sessionAdapter(t)
	adaptertest.RunTools(t, a.buildMCPServer, &a.Session, a.brokerReader, adaptertest.Words{
		Error: "Error: ", Transcript: "re-transcribed: Fresh transcript: ", CWD: os.Getenv("C3_DCODE_CWD"),
		Refuses: map[string]string{
			"attach":      "attach refused: broker protocol is outside the state-change compatibility window; restart the CLI",
			"fetch_queue": "fetch_queue refused: broker protocol is outside the state-change compatibility window; restart the CLI (peek with ack=false still works)",
		},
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
