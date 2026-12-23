package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/peercred"
	"github.com/Andrometiq/c3/internal/spawn"
	"github.com/Andrometiq/c3/internal/t3"
)

// The two ends of the socket between mcp, which T3 starts for each agent, and run. A connection carries one
// call, a line each way. So mcp outlives a restart of run without noticing, and a connection that ends early
// says which call was cut off.

// toolCall is mcp's line. It doesn't say who is calling: run asks the kernel. Without a tool it only asks for
// the capabilities.
type toolCall struct {
	Tool   string          `json:"tool,omitempty"`
	Args   json.RawMessage `json:"args,omitempty"`
	CallID string          `json:"call_id,omitempty"` // the agent's own id of the call, checked with T3
}

// toolAnswer is run's line.
type toolAnswer struct {
	Result       *mcp.CallToolResult   `json:"result,omitempty"`
	Capabilities *c3types.Capabilities `json:"capabilities,omitempty"`
}

const (
	notRunningText = "Nothing was done: C3 isn't running right now. Write your answer here."
	cutOffText     = "C3 stopped during this call, so it may or may not have been done. Don't do it again; write here what you wanted to say."
)

// socketFolder is where both ends look, whatever environment they were started with: Codex passes none of XDG's on.
func socketFolder() (string, error) {
	path, err := broker.SocketPath()
	if err != nil {
		return "", err
	}
	return broker.ValidateOrCreatePrivateDir(filepath.Join(filepath.Dir(path), "c3"))
}

// listenForTools opens run's end of the socket.
func listenForTools() (net.Listener, error) {
	folder, err := socketFolder()
	if err != nil {
		return nil, err
	}
	path := filepath.Join(folder, "t3.sock")
	if other, err := net.Dial("unix", path); err == nil {
		_ = other.Close()
		return nil, errors.New("another c3-t3-adapter is running")
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return net.Listen("unix", path)
}

// serveTools answers agents' calls until ctx ends.
func serveTools(ctx context.Context, listener net.Listener, host host) error {
	return (&tools{host, "/proc"}).listen(ctx, listener)
}

func (t *tools) listen(ctx context.Context, listener net.Listener) error {
	defer context.AfterFunc(ctx, func() { _ = listener.Close() })()
	for {
		connection, err := listener.Accept()
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case errors.Is(err, net.ErrClosed):
			return err
		case err != nil: // too many open files
			log.Printf("tools: %v", err)
			time.Sleep(100 * time.Millisecond)
		default:
			go t.serve(ctx, connection)
		}
	}
}

func (t *tools) serve(ctx context.Context, connection net.Conn) {
	defer connection.Close()
	accepted, err := t.proc.Uptime()
	if err != nil {
		log.Printf("tools: %v", err) // identify then refuses the call
	}
	reader := bufio.NewReader(connection)
	line, err := reader.ReadBytes('\n') // half a line is a call that was never made
	var request toolCall
	if err != nil || json.Unmarshal(line, &request) != nil {
		return
	}
	answer := toolAnswer{Capabilities: t.host.Capabilities()}
	if request.Tool != "" {
		waiting, stop := context.WithCancel(ctx)
		defer stop()
		go func() {
			_, _ = reader.ReadByte() // mcp sends no more, so this ends with the connection
			stop()
		}()
		answer = toolAnswer{Result: t.call(waiting, connection, accepted, request)}
	}
	if ctx.Err() == nil { // else what became of the call isn't known; mcp says so when the connection ends
		_ = json.NewEncoder(connection).Encode(answer)
	}
}

// exchange makes one call on a connection of its own. isSent is false when run certainly did nothing.
func exchange(ctx context.Context, request toolCall) (answer toolAnswer, isSent bool, err error) {
	folder, err := socketFolder()
	if err != nil {
		return answer, false, err
	}
	line, err := json.Marshal(request)
	if err != nil {
		return answer, false, err
	}
	connection, err := (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(folder, "t3.sock"))
	if err != nil {
		return answer, false, err
	}
	defer connection.Close()
	defer context.AfterFunc(ctx, func() { _ = connection.Close() })()
	if err := peercred.VerifySameUser(connection); err != nil {
		return answer, false, err
	}
	if _, err := connection.Write(append(line, '\n')); err != nil {
		return answer, false, err // without its end the line counts for nothing
	}
	err = json.NewDecoder(connection).Decode(&answer)
	return answer, true, err
}

// startBroker starts C3's broker if it isn't running, for after a reboot nothing else may; the broker then
// starts run. T3 waits for this program, so it doesn't wait for them.
func startBroker() {
	if conn, err := dialBroker(); err == nil {
		_ = conn.Close()
	} else if t3.IsOn() {
		if err := spawn.Detached(exec.Command("c3-broker")); err != nil {
			log.Printf("mcp: C3's broker didn't start: %v", err)
		}
	}
}

// runEntry is `c3-t3-adapter mcp`: the MCP server that T3 gives each agent. It passes the calls on to run and
// knows nothing else.
func runEntry(ctx context.Context, transport mcp.Transport) error {
	asking, stop := context.WithTimeout(ctx, 2*time.Second)
	about, _, err := exchange(asking, toolCall{})
	stop()
	if err != nil {
		log.Printf("mcp: starting without C3: %v", err)
	}
	server := mcp.NewServer(&mcp.Implementation{Name: "c3", Version: buildidentity.Current()}, &mcp.ServerOptions{Instructions: chatRules})
	for _, tool := range agentTools(about.Capabilities) {
		server.AddTool(tool, func(ctx context.Context, request *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			callID, _ := request.Params.Meta["callId"].(string) // Codex's name for it
			answer, isSent, err := exchange(ctx, toolCall{tool.Name, request.Params.Arguments, callID})
			switch {
			case !isSent:
				log.Printf("mcp: %s not sent: %v", tool.Name, err)
				return adaptercore.ErrorResult(notRunningText), nil
			case err != nil || answer.Result == nil:
				log.Printf("mcp: %s cut off: %v", tool.Name, err)
				return adaptercore.ErrorResult(cutOffText), nil
			}
			return answer.Result, nil
		})
	}
	return server.Run(ctx, transport)
}
