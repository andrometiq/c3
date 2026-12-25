package main

import (
	"context"
	"os"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/ipc"
)

// sessionAdapter is an adapter whose environment names no conversation.
func sessionAdapter(t *testing.T) *adapter {
	t.Helper()
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("C3_AGY_CWD", t.TempDir())
	return newAdapter()
}

func TestServesTheSameWords(t *testing.T) {
	a := sessionAdapter(t)
	t.Setenv("C3_AGY_CWD", "/work")
	adaptertest.RunServed(t, a.buildMCPServer, &a.HelloAck, &a.dispatched,
		adaptertest.Variant{Name: "resumed", Set: func() { a.upgrade.resumed = true }})
}

func TestToolsReachBrokerAndReturnItsAnswers(t *testing.T) {
	a := sessionAdapter(t)
	adaptertest.RunSession(t, a.buildMCPServer(), &a.Session, a.brokerReader)
}

func TestToolsAnswerWordForWord(t *testing.T) {
	a := sessionAdapter(t)
	adaptertest.RunTools(t, a.buildMCPServer, &a.Session, a.brokerReader, adaptertest.Words{
		Error: "Error: ", Transcript: "re-transcribed: Fresh transcript: ", CWD: os.Getenv("C3_AGY_CWD"),
		Last: "\n\nLive push is not armed yet for this session. Run `c3-agy-adapter register` once (with BypassSandbox=true only if sandbox is enabled) to enable automatic inbound delivery.",
	})
}

func TestDetachForgetsTheConversationOfTheAttach(t *testing.T) {
	a, _ := newRecoveryAdapter(t)
	a.BrokerVersion.Store(int64(ipc.ProtocolVersion))
	a.lastAttachStableID = "conversation"
	result, err := adaptertest.Tool(t, a.buildMCPServer(), "detach")(t.Context(), &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{}})
	if err != nil || result.IsError || a.lastAttachStableID != "" {
		t.Errorf("detach: %+v, %v; the attach was of %q", result, err, a.lastAttachStableID)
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

// commitHello keeps ack as the answer to a hello on conn, and opens conn.
func commitHello(a *adapter, conn *ipc.Conn, ack ipc.HelloAckMsg) bool {
	if a.AcceptHello(conn, ack) != nil {
		return false
	}
	a.OpenConn(conn)
	return true
}

// stampAttach stores req as the last attach, made in the current conversation.
func (a *adapter) stampAttach(req ipc.AttachReq) { a.stampAttachFor(req, a.knownConversationID()) }

func (a *adapter) stampAttachFor(req ipc.AttachReq, stableID string) {
	a.RouteMu.Lock()
	defer a.RouteMu.Unlock()
	a.stampAttachLocked(req, stableID)
}
