// c3-dcode-adapter is the dcode (deepagents-code) MCP server that bridges
// dcode's MCP stdio protocol to the C3 broker over its per-user runtime
// socket.
//
// Outbound tools (attach, reply, …) are broker-forwarded exactly like the
// reference Claude Code adapter. Inbound has two paths:
//
//  1. LIVE PUSH (preferred): dcode's external-event Unix socket. When the TUI
//     is launched with DEEPAGENTS_CODE_EXTERNAL_EVENT_SOCKET=1 it listens on
//     <runtime>/deepagents/events-<tui-pid>.sock and accepts newline-JSON
//     events; {"kind":"prompt"} enters the conversation as literal user text
//     (never parsed as a slash/shell command — mode "normal", detect_mode
//     false), and the {"ok":true} reply line is the landing confirmation.
//     The adapter looks up the socket in c3dir.UserRuntime()
//     ($XDG_RUNTIME_DIR, which dcode strips from MCP servers' sanitized env,
//     or /run/user/$UID) for an ancestor pid via PlatformProcReaders().Ancestors.
//  2. PULL-ONLY fallback: no event socket (flag off) → hello carries
//     cannot_render_channels=true and inbound waits in the durable queue for
//     the fetch_queue tool, like the other pull-only adapters.
//
// No stable session id is exposed to MCP children by dcode, so recover_session
// is deliberately skipped — fail closed rather than guess (docs/ADAPTERS.md).
//
// MCP wire layer: github.com/modelcontextprotocol/go-sdk.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mode"
)

const (
	// adapterName MUST match the MCP server key in ~/.deepagents/.mcp.json
	// (mcpServers.c3) — not the binary name. See docs/ADAPTERS.md §"The
	// adapter owns its MCP surface".
	adapterName    = "c3"
	adapterVersion = "0.1.0"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "c3-dcode-adapter: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	// Persistent adapter log at $XDG_STATE_HOME/c3/dcode-adapter.log.
	adaptercore.OpenLog("c3-dcode-adapter", "dcode-adapter.log", " cli=dcode")
	if hostid.StandsDownForT3() {
		return adaptercore.StandDown()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	a := newAdapter()
	adaptercore.CancelOnSignal(cancel)

	a.eventPath = resolveEventSocketPath()
	if a.eventPath != "" {
		log.Printf("dcode: event socket found at %s — live push enabled", a.eventPath)
	} else {
		log.Printf("dcode: no event socket (launch dcode with DEEPAGENTS_CODE_EXTERNAL_EVENT_SOCKET=1 for live push; looks in $XDG_RUNTIME_DIR (stripped by dcode) or /run/user/$UID, so Linux only) — pull-only via fetch_queue")
	}

	if err := a.Greet(a.hello); err != nil {
		return err
	}

	srv := a.buildMCPServer()
	a.transport = adaptercore.NewNotifyTransport(&mcp.StdioTransport{}, 0)

	go a.brokerReader(ctx)
	go a.dispatched.CancelIfSilent(ctx, cancel, "host")

	return adaptercore.Ended(srv.Run(ctx, a.transport))
}

// ---------------------------------------------------------------------------
// Event-socket bind (dcode TUI → adapter)
// ---------------------------------------------------------------------------

// resolveEventSocketPath locates the dcode TUI's external-event socket.
//
// dcode binds <runtime>/deepagents/events-<pid>.sock (pid = the TUI process)
// when DEEPAGENTS_CODE_EXTERNAL_EVENT_SOCKET is truthy. The adapter is a
// direct child of that process, but dcode spawns MCP servers with a
// SANITIZED environment (HOME/PATH/USER/SHELL/TERM/LOGNAME only — see mcp
// client stdio get_default_environment), so XDG_RUNTIME_DIR must be resolved
// independently (c3dir.UserRuntime; not C3's own /tmp/c3-$UID, which dcode
// never uses) and the owning TUI pid found among our ancestors.
// Returns "" when no ancestor's socket exists — the adapter then
// runs pull-only. dcode opens its socket before it starts its MCP servers, so
// any other socket, even the only live one, is another window's: a message sent
// there would be typed into that window and acknowledged.
func resolveEventSocketPath() string {
	if p := strings.TrimSpace(os.Getenv("C3_DCODE_EVENT_SOCK")); p != "" {
		if fi, err := os.Stat(p); err == nil && fi.Mode()&os.ModeSocket != 0 {
			return p
		}
	}
	runtimeDir := c3dir.UserRuntime()
	if runtimeDir == "" {
		return ""
	}
	dir := filepath.Join(runtimeDir, "deepagents")
	for _, pid := range hostid.PlatformProcReaders().Ancestors(os.Getpid()) {
		p := filepath.Join(dir, fmt.Sprintf("events-%d.sock", pid))
		if fi, err := os.Stat(p); err == nil && fi.Mode()&os.ModeSocket != 0 {
			return p
		}
	}
	return ""
}

// ---------------------------------------------------------------------------
// Adapter state
// ---------------------------------------------------------------------------

type adapter struct {
	adaptercore.Session

	transport *adaptercore.NotifyTransport

	// eventPath is the dcode TUI's external-event socket ("" = pull-only).
	eventPath string

	dispatched adaptercore.HostHeard

	// emu serializes event-socket connections (one in-flight inject at a time).
	emu sync.Mutex
}

func newAdapter() *adapter {
	a := &adapter{
		Session: adaptercore.NewSession("dcode"),
	}
	a.ErrorPrefix = "Error: "
	a.TranscriptLead = "re-transcribed: Fresh transcript: "
	return a
}

func (a *adapter) hello() error {
	return a.Hello(ipc.HelloMsg{
		CLI: "dcode", PID: os.Getpid(), CWD: adapterCWD(),
		Capabilities:         []string{"fetch_queue"},
		CannotRenderChannels: a.eventPath == "",
	})
}

func adapterCWD() string {
	if cwd := os.Getenv("C3_DCODE_CWD"); cwd != "" {
		return cwd
	}
	cwd, _ := os.Getwd()
	return cwd
}

func (a *adapter) brokerReader(ctx context.Context) {
	a.ReadBroker(ctx, func(_ *ipc.Conn, op ipc.Op, raw []byte) bool {
		if op != ipc.OpInbound {
			return false
		}
		var msg ipc.InboundMsg
		if err := json.Unmarshal(raw, &msg); err == nil {
			a.handleInbound(ctx, &msg)
		}
		return true
	}, a.recoverBroker)
}

// handleInbound renders one broker push. With a live event socket the message
// is injected into the dcode TUI as a literal user prompt and acked only
// after the TUI confirms landing ({"ok":true}). Without one (pull-only) a
// system advisory still renders as an MCP log notification, ordinary pushes
// are logged-and-dropped (the broker already knows this holder cannot render
// — cannot_render_channels — so human messages stay queued), and events are
// logged per the agy precedent.
func (a *adapter) handleInbound(ctx context.Context, msg *ipc.InboundMsg) {
	kind := "text"
	if msg.Inbound.IsEvent() {
		kind = string(msg.Inbound.Kind)
	} else if len(msg.Inbound.Attachments) > 0 && msg.Inbound.Attachments[0].Kind != "" {
		kind = msg.Inbound.Attachments[0].Kind
	}

	if msg.Inbound.Kind == c3types.InboundSystem {
		a.transport.ShowSystem(&msg.Inbound)
		return
	}

	if a.eventPath == "" {
		// Pull-only: the broker never marks this holder's human inbound as
		// delivered (cannot_render_channels), so ordinary messages stay in the
		// durable queue for fetch_queue. Synthesized events are NEVER queued
		// and not recoverable — log the drop visibly (agy precedent).
		log.Printf("dcode: dropped non-system inbound push (kind=%q message_id=%d) — pull-only host cannot render channel-event pushes; human messages remain in the durable queue for fetch_queue", kind, msg.Inbound.MessageID)
		return
	}

	text := a.OriginTag(&msg.Inbound) + renderInjectedPrompt(msg)
	if err := a.injectPrompt(ctx, text); err != nil {
		// Landing NOT confirmed → do NOT ack. The message stays queued as
		// backlog (recoverable via fetch_queue).
		log.Printf("inject FAIL kind=%s message_id=%d: %v — NOT acked, stays queued — %s",
			kind, msg.Inbound.MessageID, err, adaptercore.InboundSummary(&msg.Inbound))
		return
	}
	log.Printf("injected kind=%s message_id=%d covered=%d pending=%d",
		kind, msg.Inbound.MessageID, msg.Covered, msg.Pending)

	// Ack only after confirmed landing, never for a synthesized EVENT (an
	// event covers zero stored lines; acking one would consume a real queued
	// message the event never delivered). Count echoes Covered so a merged
	// batch of N lines consumes exactly N. Token echoed unchanged. The
	// covered>=1 guard is the adapter-side first line; the broker double-guards
	// (drops Count<1) — same gating as the codex/grok adapters.
	if msg.Inbound.IsEvent() || msg.Covered < 1 {
		return
	}
	// Inbound_delivered is a destructive op: an incompatible broker dialect
	// refuses it with an uncorrelated error frame — skip the write outside
	// the compatibility window so the refusal stays quiet and the line stays
	// queued (protocol-version section of docs/ADAPTERS.md).
	if !ipc.ProtocolStateChangesCompatible(int(a.BrokerVersion.Load())) {
		log.Printf("inbound_delivered skipped: broker protocol outside the state-change compatibility window — line stays queued")
		return
	}
	if conn := a.CurrentConn(); conn != nil {
		_ = conn.WriteJSON(ipc.InboundDeliveredMsg{
			Op: ipc.OpInboundDelivered, UpdateID: msg.Inbound.MessageID, OK: true,
			Count: msg.Covered, DeliveryToken: msg.DeliveryToken,
		})
	}
}

// injectPrompt writes one {"kind":"prompt"} line to the dcode TUI's
// external-event socket and waits for the {"ok":true} ack — that ack IS the
// landing confirmation, so a nil return means the TUI accepted the event
// into its conversation queue. Any failure returns non-nil and the caller
// must NOT ack the broker: a later fetch_queue drain may double-deliver,
// which is the accepted safe direction (loss is not). The TUI closes an
// idle client connection after 60s, so a fresh connection per inject is
// also the lifetime model that avoids racing that timeout.
func (a *adapter) injectPrompt(ctx context.Context, text string) error {
	if strings.TrimSpace(text) == "" {
		return errors.New("empty inject text")
	}
	a.emu.Lock()
	defer a.emu.Unlock()

	d := net.Dialer{Timeout: 5 * time.Second}
	conn, err := d.DialContext(ctx, "unix", a.eventPath)
	if err != nil {
		return fmt.Errorf("dial event socket: %w", err)
	}
	defer conn.Close()

	// Bound the whole exchange; cancellation closes the conn via AfterFunc.
	promptCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	stop := context.AfterFunc(promptCtx, func() { _ = conn.Close() })
	defer stop()

	payload, err := json.Marshal(map[string]any{
		"kind":           "prompt",
		"payload":        text,
		"correlation_id": fmt.Sprintf("c3-inject-%d", time.Now().UnixNano()),
	})
	if err != nil {
		return err
	}
	if _, err := conn.Write(append(payload, '\n')); err != nil {
		return fmt.Errorf("write event: %w", err)
	}

	// The ack line is definitive: {"ok":true} = landed, anything else (NACK,
	// timeout, conn loss) = not confirmed → caller does not ack the broker.
	br := bufio.NewReader(conn)
	line, err := br.ReadString('\n')
	if err != nil {
		return fmt.Errorf("read ack: %w", err)
	}
	var ack struct {
		OK    bool   `json:"ok"`
		Error string `json:"error,omitempty"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &ack); err != nil {
		return fmt.Errorf("parse ack %q: %w", line, err)
	}
	if !ack.OK {
		return fmt.Errorf("event rejected: %s", ack.Error)
	}
	return nil
}

func (a *adapter) recoverBroker(ctx context.Context) bool {
	return a.KeepReconnecting(ctx, func() error { return a.Reconnect(a.hello) }, a.transport.ShowBrokerDown)
}

func (a *adapter) buildMCPServer() *mcp.Server {
	srv := mcp.NewServer(&mcp.Implementation{Name: adapterName, Version: adapterVersion}, &mcp.ServerOptions{
		Instructions: a.buildInstructions(),
		Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}, Logging: &mcp.LoggingCapabilities{}},
	})
	srv.AddReceivingMiddleware(a.dispatched.Middleware)
	a.registerTools(srv)
	return srv
}

func (a *adapter) buildInstructions() string {
	a.InstructionsChannel = a.Capabilities().Channel
	var head string
	switch {
	case a.HelloAck.NoConfig:
		head = adaptercore.NotSetUp("dcode")
	case a.HelloAck.NoMapping:
		head = adaptercore.NoSavedTopic(adapterCWD()) + " Inbound Telegram messages are held in C3's durable queue; call `fetch_queue` to read them."
	default:
		if a.eventPath != "" {
			head = "C3 connected with LIVE inbound: messages arrive in this conversation automatically as user turns prefixed with their channel, such as [Telegram] or [Web]. Use `attach` to claim a topic, `reply` to send. Messages that arrive while detached wait in the durable queue — `fetch_queue` drains them."
		} else {
			head = "C3 connected (pull-only: launch dcode with DEEPAGENTS_CODE_EXTERNAL_EVENT_SOCKET=1 for live inbound). Use `attach` to claim a Telegram topic, `fetch_queue` to read held/new inbound, `reply` to send. Call `fetch_queue` when you see a 'new Telegram message' nudge or periodically."
		}
	}
	return mode.FormatRule + "\n\n" + head + mode.Combined(a.Capabilities())
}

func (a *adapter) toolAttach(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return a.AttachTool(adapterCWD(), func(bool) (*ipc.Conn, error) {
		if !ipc.ProtocolStateChangesCompatible(int(a.BrokerVersion.Load())) {
			return nil, errors.New("attach refused: broker protocol is outside the state-change compatibility window; restart the CLI")
		}
		return a.CurrentConn(), nil
	}, nil)(ctx, req)
}

func (a *adapter) toolFetchQueue(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return a.FetchTool(func(ctx context.Context, fq ipc.FetchQueueReq) (string, error) {
		// fetch_queue(ack=true) is destructive: refuse locally outside the
		// broker's compatibility window rather than round-tripping a refusal.
		if fq.Ack && !ipc.ProtocolStateChangesCompatible(int(a.BrokerVersion.Load())) {
			return "", errors.New("fetch_queue refused: broker protocol is outside the state-change compatibility window; restart the CLI (peek with ack=false still works)")
		}
		return a.FetchText(ctx, fq)
	})(ctx, req)
}

// stopPollModeNote tailors the stop_poll description to the inbound mode.
// Live mode: poll-close events are injected into the conversation, so
// stop_poll is the early read. Pull-only: the broker converts poll-close
// events into durable text messages for fetch_queue, and stop_poll closes
// an open poll early.
func stopPollModeNote(eventPath string) string {
	if eventPath != "" {
		return " Poll-close events also arrive in the conversation automatically (best-effort); this tool is the deterministic way to read the tally on demand."
	}
	return " This host is pull-only, so poll-close results are queued as text messages for `fetch_queue`. Use stop_poll to close an open poll early and read the tally now."
}

func (a *adapter) registerTools(srv *mcp.Server) {
	tools := a.Tools(a.toolAttach)
	tools["attach"].Description = adaptercore.AttachRouteDescription
	tools["stop_poll"].Description = "Force-close a poll you sent and read its final aggregate tally (counts per option + total voters). Pass the `message_id` returned when you sent the poll." + stopPollModeNote(a.eventPath)
	if a.eventPath == "" {
		tools["fetch_queue"].Description += " This host is currently pull-only — call fetch_queue periodically."
	}
	tools["fetch_queue"].Handler = a.toolFetchQueue
	adaptercore.ServeTools(srv, tools)
}

// ---------------------------------------------------------------------------
// Rendering
// ---------------------------------------------------------------------------

// renderInjectedPrompt formats one broker push as the literal user text
// injected into the dcode conversation. The body uses the shared queued
// renderer (sender, message_id, reply context, compact attachments) so live
// and fetch_queue readbacks render identically; the channel's name in front
// ([Telegram], [Web]) lets the agent (and the human reading the TUI) tell pushed
// channel input from typed input. A pending-backlog nudge is appended when the broker reports
// more queued lines than this push covered.
func renderInjectedPrompt(msg *ipc.InboundMsg) string {
	var b strings.Builder
	channelName := msg.Inbound.Channel
	if channelName == "" {
		channelName = "unknown" // as OriginTag has it
	}
	b.WriteString("[" + strings.ToUpper(channelName[:1]) + channelName[1:] + "] ")
	if msg.Inbound.IsEvent() {
		// Events carry their payload in Event, not Text — render the payload
		// so the tally/reaction/callback reaches the agent, then the shared
		// metadata line (sender, message_id, event=kind).
		b.WriteString(adaptercore.RenderEventContent(&msg.Inbound))
		if meta := adaptercore.EventMetaLine(&msg.Inbound); meta != "" {
			b.WriteString("\n" + meta)
		}
	} else {
		b.WriteString(c3types.RenderQueuedInbound(&msg.Inbound))
	}
	if msg.Pending > 0 {
		b.WriteString(fmt.Sprintf("\n(%d pending — call `fetch_queue`)", msg.Pending))
	}
	return b.String()
}
