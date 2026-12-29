package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/c3dir"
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
	CallID string          `json:"call_id,omitempty"` // the agent's own id of the call, which run checks with T3
	Tools  string          `json:"tools,omitempty"`   // the toolsHash of the tools that the agent has
}

// toolAnswer is run's line.
type toolAnswer struct {
	Result       *mcp.CallToolResult   `json:"result,omitempty"`
	Capabilities *c3types.Capabilities `json:"capabilities,omitempty"`
}

const (
	notRunningText = "Nothing was done: C3 isn't running right now. Write your answer here."

	callLimit     = 4 << 20 // of a call's line, whose text goes to a chat
	callTimeLimit = 10 * time.Second
)

// socketFolder is where both ends look, whatever environment they were started with: Codex passes none of XDG's on.
func socketFolder() (string, error) {
	path, err := c3dir.SocketPath()
	if err != nil {
		return "", err
	}
	return c3dir.ValidateOrCreatePrivateDir(filepath.Join(filepath.Dir(path), "c3"))
}

// listenForTools opens run's end of the socket, unless another run has it. release closes it and lets the next
// run start.
func listenForTools() (listener net.Listener, release func(), err error) {
	folder, err := socketFolder()
	if err != nil {
		return nil, nil, err
	}
	// A busy run may not answer on the socket, and two that start at once both find nobody there. The lock tells.
	lock, err := c3dir.AcquireSingleton(filepath.Join(folder, "t3.pid"))
	if err != nil {
		return nil, nil, fmt.Errorf("another c3-t3-adapter is running: %w", err)
	}
	path := filepath.Join(folder, "t3.sock")
	if err = os.Remove(path); err == nil || errors.Is(err, os.ErrNotExist) {
		if listener, err = net.Listen("unix", path); err == nil {
			return listener, sync.OnceFunc(func() { _ = listener.Close(); lock.Release() }), nil
		}
	}
	lock.Release()
	return nil, nil, err
}

// serveTools answers agents' calls until ctx ends and the last one is done.
func serveTools(ctx context.Context, listener net.Listener, host host) error {
	return newTools(host, "/proc").listen(ctx, listener)
}

func (t *tools) listen(ctx context.Context, listener net.Listener) error {
	var calls sync.WaitGroup
	defer calls.Wait()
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
			calls.Go(func() { t.serve(ctx, connection) })
		}
	}
}

func (t *tools) serve(ctx context.Context, connection net.Conn) {
	defer connection.Close()
	defer context.AfterFunc(ctx, func() { _ = connection.Close() })()
	accepted, err := t.proc.Uptime()
	if err != nil {
		log.Printf("tools: %v", err) // identify then refuses the call
	}
	_ = connection.SetReadDeadline(time.Now().Add(callTimeLimit))
	line, err := bufio.NewReader(io.LimitReader(connection, callLimit)).ReadBytes('\n') // half a line is a call that was never made
	var request toolCall
	if err != nil || json.Unmarshal(line, &request) != nil {
		return
	}
	answer := toolAnswer{Capabilities: t.host.Capabilities()}
	if request.Tool != "" {
		_ = connection.SetReadDeadline(time.Time{})
		waiting, stop := context.WithCancel(ctx)
		defer stop()
		go func() {
			_, _ = connection.Read(make([]byte, 1)) // mcp sends no more, so this ends with the connection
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
	server := mcp.NewServer(&mcp.Implementation{Name: "c3", Version: buildidentity.Current()}, &mcp.ServerOptions{Instructions: chatRules + "\n\n" + crispForChat})
	for _, tool := range agentTools(about.Capabilities) {
		server.AddTool(tool, func(ctx context.Context, request *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			callID, _ := request.Params.Meta["callId"].(string) // Codex's name for it, then Claude Code's
			if callID == "" {
				callID, _ = request.Params.Meta["claudecode/toolUseId"].(string)
			}
			answer, isSent, err := exchange(ctx, toolCall{tool.Name, request.Params.Arguments, callID, toolsHash()})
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
