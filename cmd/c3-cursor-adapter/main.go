// c3-cursor-adapter is the Cursor Agent CLI MCP server that bridges Cursor's MCP stdio
// protocol to the C3 broker over $XDG_RUNTIME_DIR/c3.sock.
//
// Outbound tools (attach, reply, …) are broker-forwarded like the Codex/Grok
// adapters. Since Cursor does not support async push that starts a turn, inbound
// Telegram messages are retrieved via the `fetch_queue` tool.
//
// MCP wire layer: github.com/modelcontextprotocol/go-sdk.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mode"
)

const (
	// adapterName MUST match the MCP server key in the Cursor mcp.json
	// (plugin.json / mcp_config.json mcpServers.c3).
	adapterName    = "c3"
	adapterVersion = "0.1.0"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "c3-cursor-adapter: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	// Persistent adapter log at $XDG_STATE_HOME/c3/adapter.log.
	adaptercore.OpenLog("c3-cursor-adapter", "adapter.log", " cli=cursor")
	if hostid.StandsDownForT3() {
		return adaptercore.StandDown()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	a := newAdapter()
	a.runCtx = ctx
	adaptercore.CancelOnSignal(cancel)

	if err := a.Greet(a.hello); err != nil {
		return err
	}

	srv := a.buildMCPServer()
	a.transport = adaptercore.NewNotifyTransport(&mcp.StdioTransport{}, 0)

	go a.brokerReader(ctx)
	go a.dispatched.CancelIfSilent(ctx, cancel, "host")
	// Resume auto-attach: register stable session id + re-claim last topic.
	// Prepare synchronously so the MCP server cannot expose attach while
	// RecoverStarted still says there is no identity question.
	a.trySessionRecover(ctx)

	return adaptercore.Ended(srv.Run(ctx, a.transport))
}

type adapter struct {
	adaptercore.Session

	transport *adaptercore.NotifyTransport

	runCtx context.Context

	dispatched adaptercore.HostHeard
}

func newAdapter() *adapter {
	a := &adapter{
		Session: adaptercore.NewSession("cursor"),
	}
	a.ErrorPrefix = "Error: "
	a.TranscriptLead = "re-transcribed: Fresh transcript: "
	a.SaysNotAttached = true
	return a
}

func cursorCWD() string {
	if cwd := os.Getenv("C3_CURSOR_CWD"); cwd != "" {
		return cwd
	}
	cwd, _ := os.Getwd()
	return cwd
}

func (a *adapter) hello() error {
	return a.Hello(ipc.HelloMsg{
		CLI: "cursor", PID: os.Getpid(), CWD: cursorCWD(),
		Capabilities:         []string{"fetch_queue"},
		CannotRenderChannels: true,
	})
}

func (a *adapter) brokerReader(ctx context.Context) {
	a.ReadBroker(ctx, func(_ *ipc.Conn, op ipc.Op, raw []byte) bool {
		if op != ipc.OpInbound {
			return false
		}
		var msg ipc.InboundMsg
		if err := json.Unmarshal(raw, &msg); err != nil {
			return true
		}
		if msg.Inbound.Kind == c3types.InboundSystem {
			a.transport.ShowSystem(&msg.Inbound)
		} else {
			// Cursor is a pull-only host (CannotRenderChannels). The broker
			// still pushes synthesized channel EVENTS (poll_result /
			// reaction / callback) live to a claimed holder — see
			// internal/broker/worker.go, where the held-in-queue path is
			// gated to non-events — and events are NEVER queued, so they
			// are not recoverable via fetch_queue. We do not render events
			// here (this is not an event-rendering feature); log the drop
			// so it is visible in debugging. Rare, so unrate-limited is fine.
			log.Printf("cursor: dropped non-system inbound push (kind=%q message_id=%d) — this pull-only host cannot render channel-event pushes", msg.Inbound.Kind, msg.Inbound.MessageID)
		}
		return true
	}, a.recoverBroker)
}

func (a *adapter) recoverBroker(ctx context.Context) bool {
	reconnect := func() error { return a.Reconnect(a.hello) }
	if !a.KeepReconnecting(ctx, reconnect, a.transport.ShowBrokerDown) {
		return false
	}
	a.trySessionRecover(ctx)
	return true
}

const headlessRule = " A headless run must not attach unless the operator explicitly allowed it."

const headlessAttachDisabledMessage = "attach is disabled for a non-interactive cursor-agent run (headless review/tool run); set C3_ALLOW_HEADLESS_ATTACH=1 to allow"

// cursorAncestorCommandLines is replaceable in tests. Where the parents can't be
// read there are none.
var cursorAncestorCommandLines = func() [][]string {
	return hostid.PlatformProcReaders().ParentCommandLines(os.Getpid())
}

// headlessCursorRun reports a Cursor parent carrying a non-interactive output
// flag. The returned command line is bounded for safe, single-line logging.
func headlessCursorRun() (bool, string) {
	for _, arguments := range cursorAncestorCommandLines() {
		if len(arguments) == 0 {
			continue
		}
		command := filepath.Base(arguments[0])
		if command != "cursor-agent" && command != "cursor" {
			continue
		}
		for _, argument := range arguments[1:] {
			if argument != "--print" && argument != "-p" && argument != "--output-format" && !strings.HasPrefix(argument, "--output-format=") {
				continue
			}
			commandLine := strings.Join(arguments, " ")
			if len(commandLine) > 200 {
				commandLine = commandLine[:200]
			}
			return true, commandLine
		}
	}
	return false, ""
}

// resolveCursorSessionID returns the first non-empty candidate env Cursor may
// expose for a stable conversation/chat id. Empty means skip auto-recover.
func resolveCursorSessionID() string {
	for _, key := range []string{
		"CURSOR_CONVERSATION_ID",
		"CURSOR_AGENT_CONVERSATION_ID",
		"CURSOR_CHAT_ID",
	} {
		if v := strings.TrimSpace(os.Getenv(key)); v != "" {
			return v
		}
	}
	return ""
}

// trySessionRecover registers the conversation with a new broker connection, which
// brings its topics back. Off this goroutine: the reader must stay free to read the
// answer.
func (a *adapter) trySessionRecover(ctx context.Context) {
	sid := resolveCursorSessionID()
	if sid == "" {
		log.Printf("recover-session: no Cursor session id yet — skip auto-attach (will register id on first attach)")
		return
	}
	// Mark the identity question OPEN before firing, so an attach arriving in the
	// same instant waits for the answer instead of racing it.
	a.RecoverStarted.Store(true)
	go a.fireRecover(ctx, sid, cursorCWD())
}

func (a *adapter) fireRecover(ctx context.Context, stableID, cwd string) {
	epoch := a.CurrentEpoch()
	if os.Getenv("C3_ALLOW_HEADLESS_ATTACH") != "1" {
		if headless, commandLine := headlessCursorRun(); headless {
			log.Printf("recover-session: %s; command_line=%q", headlessAttachDisabledMessage, commandLine)
			epoch.Settle()
			return
		}
	}
	resp, _ := a.Recover(ctx, epoch, stableID, cwd)
	if notice := a.RenderRecoverNotice(resp, "C3: auto-attached to %q (resumed session).",
		"Inbound Telegram messages are held in C3's durable queue; call `fetch_queue` to read them."); notice != "" {
		a.transport.Show("recovery", "info", notice)
	}
}

func (a *adapter) buildMCPServer() *mcp.Server {
	srv := mcp.NewServer(&mcp.Implementation{Name: adapterName, Version: adapterVersion}, &mcp.ServerOptions{
		Instructions: a.buildInstructions(),
		Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}, Logging: &mcp.LoggingCapabilities{}},
	})
	srv.AddReceivingMiddleware(a.dispatched.Middleware)
	a.registerTools(srv)
	srv.AddPrompt(adaptercore.FetchPrompt("the agent", a.FetchText, 50, "Read these and respond or act as needed — use the `reply` tool to answer on Telegram (Telegram mode + crisp mode are default once attached; switch to CLI mode if the user asks)."))
	return srv
}

func (a *adapter) buildInstructions() string {
	a.InstructionsChannel = a.Capabilities().Channel
	var head string
	switch {
	case a.HelloAck.NoConfig:
		head = adaptercore.NotSetUp("Cursor")
	case a.HelloAck.NoMapping:
		head = adaptercore.NoSavedTopic(cursorCWD()) + " Inbound Telegram messages are held in C3's durable queue; call `fetch_queue` (or the `/fetch-queue` / `/c3-fetch` slash command) to read them."
	default:
		head = "C3 connected. Use `attach` to claim a Telegram topic, `fetch_queue` to read held/new inbound, `reply` to send. Cursor doesn't render unsolicited MCP notifications today — call `fetch_queue`, or use the `/fetch-queue` MCP prompt / `/c3-fetch` slash command to drop the queue into the turn."
	}
	return mode.FormatRule + "\n\n" + head + headlessRule + mode.Combined(a.Capabilities())
}

func (a *adapter) toolAttach(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	if os.Getenv("C3_ALLOW_HEADLESS_ATTACH") != "1" {
		if headless, commandLine := headlessCursorRun(); headless {
			log.Printf("attach: %s; command_line=%q", headlessAttachDisabledMessage, commandLine)
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: headlessAttachDisabledMessage}},
				IsError: true,
			}, nil
		}
	}
	cwd := cursorCWD()
	return a.AttachTool(cwd, func(bare bool) (*ipc.Conn, error) {
		// Asked for once per connection. One that is under way already must be
		// answered before the attach is sent, for the attach is answered from it.
		if sid := resolveCursorSessionID(); sid != "" {
			a.RecoverStarted.Store(true)
			a.fireRecover(ctx, sid, cwd)
		}
		return a.AwaitIdentity(ctx, bare)
	}, nil)(ctx, req)
}

func (a *adapter) registerTools(srv *mcp.Server) {
	tools := a.Tools(a.toolAttach)
	tools["attach"].Reword(" Expr ", headlessRule+" Expr ")
	tools["stop_poll"].Description = adaptercore.StopPollPullOnlyDescription
	adaptercore.ServeTools(srv, tools)
}
