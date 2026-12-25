package main

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"testing"
	"testing/synctest"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/ipc"
)

func TestServesTheSameWords(t *testing.T) {
	isolateAdapterTest(t)
	a := newAdapter()
	adaptertest.RunServed(t, a.buildMCPServer, &a.HelloAck, &a.dispatched,
		adaptertest.Variant{Name: "resumed", Set: func() { a.upgrade.resumed = true }})
}

func TestToolsReachBrokerAndReturnItsAnswers(t *testing.T) {
	isolateAdapterTest(t)
	a := newAdapter()
	adaptertest.RunSession(t, a.buildMCPServer(), &a.Session, a.brokerReader)
}

func TestToolsAnswerWordForWord(t *testing.T) {
	isolateAdapterTest(t)
	a := newAdapter()
	cwd, _ := os.Getwd()
	adaptertest.RunTools(t, a.buildMCPServer, &a.Session, a.brokerReader, adaptertest.Words{
		CWD:  cwd,
		Note: "\n\nLive route: queue-only (host not detected). Permission relay: unavailable. Use fetch_queue to retrieve held messages.\n\n",
	})
}

func TestDetachForgetsTheConversationOfTheAttach(t *testing.T) {
	isolateAdapterTest(t)
	a := newAdapter()
	newRecoveryBroker(t, a)
	a.BrokerVersion.Store(int64(ipc.ProtocolVersion))
	a.lastAttachStableID = "conversation"
	result, err := adaptertest.Tool(t, a.buildMCPServer(), "detach")(t.Context(), &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{}})
	if err != nil || result.IsError || a.lastAttachStableID != "" {
		t.Errorf("detach: %+v, %v; the attach was of %q", result, err, a.lastAttachStableID)
	}
}

// startSession connects an adapter as run does.
func startSession(t *testing.T) func(ctx context.Context) (*mcp.Server, *adaptercore.Session) {
	t.Helper()
	a := newAdapter()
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
	isolateAdapterTest(t)
	adaptertest.RunRestart(t, startSession(t))
}

func TestBrokerRestartKeepsAWebSessionOnTheWebChat(t *testing.T) {
	isolateAdapterTest(t)
	adaptertest.RunWebRestart(t, startSession(t))
}

func TestToolsGetANewConnectionOnlyAfterTheReplay(t *testing.T) {
	isolateAdapterTest(t)
	synctest.Test(t, func(t *testing.T) {
		client, server := net.Pipe()
		defer client.Close()
		defer server.Close()
		broker := ipc.NewConn(server)
		a := newAdapter()
		a.Dial = func() error { a.PublishConn(ipc.NewConn(client)); return nil }
		a.stampAttach(ipc.AttachReq{Op: ipc.OpAttach, Name: "c3"})
		go a.recoverBroker(t.Context())
		if _, err := broker.ReadFrame(); err != nil {
			t.Fatal(err)
		}
		if err := broker.WriteJSON(ipc.HelloAckMsg{Op: ipc.OpHelloAck, ConnID: 1, ProtocolVersion: ipc.ProtocolVersion}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // the replay is being written
		if a.CurrentConn() != nil {
			t.Error("a tool could reach the broker before the replay")
		}
		raw, err := broker.ReadFrame()
		var replay ipc.AttachReq
		if err != nil || json.Unmarshal(raw, &replay) != nil || replay.Op != ipc.OpAttach || !replay.Replay {
			t.Fatalf("frame=%s err=%v, want the replay", raw, err)
		}
		synctest.Wait()
		if a.CurrentConn() == nil {
			t.Error("tools have no connection after the replay")
		}
	})
}

// stampAttach stores req as the last attach, made in the conversation that is known best: the settled one, or the terminal's.
func (a *adapter) stampAttach(req ipc.AttachReq) {
	stableID := ""
	if current, settled := a.currentStableIdentity(); settled {
		stableID = current.StableSessionID
	} else if terminal, found := a.reconnectTerminalHandoff(); found {
		stableID = terminal.StableSessionID
	}
	a.stampAttachFor(req, stableID)
}

func (a *adapter) stampAttachFor(req ipc.AttachReq, stableID string) {
	a.RouteMu.Lock()
	defer a.RouteMu.Unlock()
	a.stampAttachLocked(req, stableID)
}
