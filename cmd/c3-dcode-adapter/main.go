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
//     The adapter finds the socket by walking /proc ancestors of its own pid
//     (dcode spawns MCP servers with a sanitized env, so XDG_RUNTIME_DIR is
//     NOT inherited and the pid walk is the reliable bind).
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
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mcptools"
	"github.com/Andrometiq/c3/internal/mode"
	"github.com/Andrometiq/c3/internal/osutil"
	"github.com/Andrometiq/c3/internal/termtitle"
)

const (
	// adapterName MUST match the MCP server key in ~/.deepagents/.mcp.json
	// (mcpServers.c3) — not the binary name. See docs/ADAPTERS.md §"The
	// adapter owns its MCP surface".
	adapterName    = "c3"
	adapterVersion = "0.1.0"

	idleStartupTimeout = 60 * time.Second // mirror cmd/c3-claude-adapter behavior
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "c3-dcode-adapter: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	// Persistent adapter log at $XDG_STATE_HOME/c3/dcode-adapter.log.
	if path, err := setupAdapterLog(); err == nil {
		fmt.Fprintf(os.Stderr, "c3-dcode-adapter: log file %s\n", path)
	}
	if hostid.StandsDownForT3() {
		return adaptercore.StandDown()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	a := newAdapter()
	installSignalHandlers(cancel)

	a.eventPath = resolveEventSocketPath()
	if a.eventPath != "" {
		log.Printf("dcode: event socket found at %s — live push enabled", a.eventPath)
	} else {
		log.Printf("dcode: no event socket (launch dcode with DEEPAGENTS_CODE_EXTERNAL_EVENT_SOCKET=1 for live push; requires /proc, i.e. Linux) — pull-only via fetch_queue")
	}

	if err := a.Connect(); err != nil {
		log.Printf("adapter: exit pid=%d reason=connect-broker err=%v", os.Getpid(), err)
		return fmt.Errorf("connect broker: %w", err)
	}
	if err := a.hello(); err != nil {
		log.Printf("adapter: exit pid=%d reason=hello err=%v", os.Getpid(), err)
		return fmt.Errorf("hello: %w", err)
	}

	srv := a.buildMCPServer()
	a.transport = newLogNotifyTransport(&mcp.StdioTransport{})

	go a.brokerReader(ctx)
	go a.idleStartupWatchdog(ctx, cancel)

	err := srv.Run(ctx, a.transport)
	switch {
	case err == nil:
		log.Printf("adapter: exit pid=%d reason=stdin-eof (clean)", os.Getpid())
		return nil
	case errors.Is(err, context.Canceled) || errors.Is(err, io.EOF):
		log.Printf("adapter: exit pid=%d reason=context-canceled-or-eof (signal or idle-startup) (clean)", os.Getpid())
		return nil
	default:
		log.Printf("adapter: exit pid=%d reason=mcp-error err=%v", os.Getpid(), err)
		return err
	}
}

func installSignalHandlers(cancel context.CancelFunc) {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, append([]os.Signal{syscall.SIGTERM, syscall.SIGINT}, osutil.ReloadSignals()...)...)
	go func() {
		sig := <-ch
		log.Printf("adapter: received signal=%v pid=%d", sig, os.Getpid())
		cancel()
	}()
}

func setupAdapterLog() (string, error) {
	state := os.Getenv("XDG_STATE_HOME")
	if state == "" {
		home, _ := os.UserHomeDir()
		state = filepath.Join(home, ".local", "state")
	}
	dir := filepath.Join(state, "c3")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	path := filepath.Join(dir, "dcode-adapter.log")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return "", err
	}
	log.SetOutput(io.MultiWriter(f, os.Stderr))
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	log.Printf("adapter: started pid=%d cli=dcode", os.Getpid())
	return path, nil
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
// independently (same deterministic probe order as the broker's own
// runtimeDir: XDG_RUNTIME_DIR if an existing dir, then /run/user/$UID,
// then /tmp/c3-$UID) and the owning TUI pid found by walking /proc
// ancestors. Returns "" when no ancestor's socket exists — the adapter then
// runs pull-only. dcode opens its socket before it starts its MCP servers, so
// any other socket, even the only live one, is another window's: a message sent
// there would be typed into that window and acknowledged.
func resolveEventSocketPath() string {
	if p := strings.TrimSpace(os.Getenv("C3_DCODE_EVENT_SOCK")); p != "" {
		if fi, err := os.Stat(p); err == nil && fi.Mode()&os.ModeSocket != 0 {
			return p
		}
	}
	runtimeDir, err := dcodeRuntimeDir()
	if err != nil {
		return ""
	}
	dir := filepath.Join(runtimeDir, "deepagents")
	for _, pid := range ancestorPIDs(os.Getpid()) {
		p := filepath.Join(dir, fmt.Sprintf("events-%d.sock", pid))
		if fi, err := os.Stat(p); err == nil && fi.Mode()&os.ModeSocket != 0 {
			return p
		}
	}
	return ""
}

// dcodeRuntimeDir mirrors broker.runtimeDir's deterministic probe order
// without importing the unexported symbol: XDG_RUNTIME_DIR when it names an
// existing directory, then an unconditional /run/user/$UID probe, then no
// fallback (dcode's own default_unix_socket_path uses the temp dir, not
// /tmp/c3-$UID, when XDG_RUNTIME_DIR is unset — that env is always set in a
// real desktop session, so the probe pair covers real hosts and tests).
func dcodeRuntimeDir() (string, error) {
	if x := os.Getenv("XDG_RUNTIME_DIR"); x != "" {
		if st, err := os.Stat(x); err == nil && st.IsDir() {
			return x, nil
		}
	}
	canonical := fmt.Sprintf("/run/user/%d", os.Getuid())
	if st, err := os.Stat(canonical); err == nil && st.IsDir() {
		return canonical, nil
	}
	return "", fmt.Errorf("no runtime directory (XDG_RUNTIME_DIR unset and %s missing)", canonical)
}

func ancestorPIDs(start int) []int {
	out := []int{}
	pid := start
	for i := 0; i < 32 && pid > 1; i++ {
		out = append(out, pid)
		ppid, err := parentPID(pid)
		if err != nil || ppid <= 0 || ppid == pid {
			break
		}
		pid = ppid
	}
	return out
}

func parentPID(pid int) (int, error) {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, err
	}
	s := string(b)
	rparen := strings.LastIndex(s, ")")
	if rparen < 0 || rparen+2 >= len(s) {
		return 0, fmt.Errorf("parse stat")
	}
	fields := strings.Fields(s[rparen+2:])
	if len(fields) < 2 {
		return 0, fmt.Errorf("stat fields")
	}
	return strconv.Atoi(fields[1])
}

// ---------------------------------------------------------------------------
// Adapter state
// ---------------------------------------------------------------------------

type adapter struct {
	adaptercore.Session

	initGuidanceChannel string // the channel whose guidance the instructions carry

	transport *logNotifyTransport

	// eventPath is the dcode TUI's external-event socket ("" = pull-only).
	eventPath string

	dispatched atomic.Bool

	// emu serializes event-socket connections (one in-flight inject at a time).
	emu sync.Mutex
}

func newAdapter() *adapter {
	a := &adapter{
		Session: adaptercore.NewSession("dcode"),
	}
	a.ErrorPrefix = "Error: "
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
		a.handleSystemInbound(&msg.Inbound)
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
		// backlog (recoverable via fetch_queue). Log the content so it is not
		// invisible.
		log.Printf("inject FAIL kind=%s message_id=%d: %v — NOT acked, stays queued — CONTENT: %s",
			kind, msg.Inbound.MessageID, err, adaptercore.InboundContentSummary(&msg.Inbound))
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

func (a *adapter) handleSystemInbound(in *c3types.Inbound) {
	if in.Event == nil || in.Event.System == nil {
		return
	}
	sys := in.Event.System
	body := fmt.Sprintf("⚠️ [%s] %s: %s", sys.Level, sys.Title, sys.Message)
	a.notify("system", "warning", body)
	log.Printf("system inbound: %s", body)
}

func (a *adapter) recoverBroker(ctx context.Context) bool {
	return a.KeepReconnecting(ctx, func() error { return a.Reconnect(a.hello) }, a.warnBrokerDown)
}

func (a *adapter) notify(kind, level, text string) {
	if a.transport != nil {
		adaptercore.ShowNotice(a.transport.Notify, kind, level, text)
	}
}

func (a *adapter) warnBrokerDown(text string) {
	a.notify("broker-down", "warning", "⚠️ SYSTEM: "+text)
}

func (a *adapter) idleStartupWatchdog(ctx context.Context, cancel context.CancelFunc) {
	timer := time.NewTimer(idleStartupTimeout)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return
	case <-timer.C:
		if !a.dispatched.Load() {
			log.Printf("adapter: idle-startup timeout pid=%d (no MCP frame in %v) — exiting so host can respawn",
				os.Getpid(), idleStartupTimeout)
			cancel()
		}
	}
}

func (a *adapter) buildMCPServer() *mcp.Server {
	opts := &mcp.ServerOptions{
		Instructions: a.buildInstructions(),
		Capabilities: &mcp.ServerCapabilities{
			Tools:   &mcp.ToolCapabilities{ListChanged: false},
			Logging: &mcp.LoggingCapabilities{},
		},
	}
	srv := mcp.NewServer(&mcp.Implementation{
		Name:    adapterName,
		Version: adapterVersion,
	}, opts)

	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			a.dispatched.Store(true)
			return next(ctx, method, req)
		}
	})

	a.registerTools(srv)
	return srv
}

func (a *adapter) buildInstructions() string {
	a.initGuidanceChannel = a.Capabilities().Channel
	var head string
	switch {
	case a.HelloAck.NoConfig:
		head = "C3 not yet configured. Run `c3-broker setup` from a shell to provide your Telegram bot token, DM chat id, and at least one group chat id, then restart this dcode session."
	case a.HelloAck.NoMapping:
		head = fmt.Sprintf("No saved C3 topic for this session (cwd %q). Call `attach` with no argument for a picker: list it for the user (never guess), then `attach` with the chosen `topic_id` or `name`. Or `attach(name=\"<name>\")`. Inbound Telegram messages are held in C3's durable queue; call `fetch_queue` to read them.", adapterCWD())
	default:
		if a.eventPath != "" {
			head = "C3 connected with LIVE inbound: messages arrive in this conversation automatically as user turns prefixed with their channel, such as [Telegram] or [Web]. Use `attach` to claim a topic, `reply` to send. Messages that arrive while detached wait in the durable queue — `fetch_queue` drains them."
		} else {
			head = "C3 connected (pull-only: launch dcode with DEEPAGENTS_CODE_EXTERNAL_EVENT_SOCKET=1 for live inbound). Use `attach` to claim a Telegram topic, `fetch_queue` to read held/new inbound, `reply` to send. Call `fetch_queue` when you see a 'new Telegram message' nudge or periodically."
		}
	}
	return mode.FormatRule + "\n\n" + head + mode.Combined(a.Capabilities())
}

func (a *adapter) toolForward(name string) mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args, err := adaptercore.DecodeArgs(req.Params.Arguments)
		if err != nil {
			return nil, fmt.Errorf("invalid params: %w", err)
		}
		return a.CallTool(ctx, a.CurrentConn(), name, args), nil
	}
}

func (a *adapter) toolAttach(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args, err := adaptercore.DecodeArgs(req.Params.Arguments)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	cwd := adapterCWD()
	if !ipc.ProtocolStateChangesCompatible(int(a.BrokerVersion.Load())) {
		return a.ToolError("attach refused: broker protocol is outside the state-change compatibility window; restart the CLI"), nil
	}
	attachReq := adaptercore.ParseAttachArgs(args, cwd)

	attached, failed := a.Attach(ctx, a.CurrentConn(), attachReq, nil)
	if failed != nil {
		return failed, nil
	}
	// A board is never shown as the title.
	if attached.OK && attached.Channel != channel.BoardChannelName {
		termtitle.EmitAttach(&attached)
	}
	backlog := adaptercore.RenderBacklogSummary(attached.QueuedCount, attached.QueuedSummary, attached.Name)
	return adaptercore.TextResult(adaptercore.AttachText(attached, "", backlog, a.initGuidanceChannel)), nil
}

func (a *adapter) toolTopics(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	ch := make(chan ipc.ToolResultMsg, 1)
	a.PendingMu.Lock()
	a.Pending["topics_list"] = ch
	a.PendingMu.Unlock()
	conn := a.CurrentConn()
	if conn == nil {
		a.PendingMu.Lock()
		delete(a.Pending, "topics_list")
		a.PendingMu.Unlock()
		return a.ToolError("broker reconnecting — retry topics in a moment"), nil
	}
	if err := conn.WriteJSON(ipc.ListTopicsReq{Op: ipc.OpListTopics}); err != nil {
		a.PendingMu.Lock()
		delete(a.Pending, "topics_list")
		a.PendingMu.Unlock()
		return a.ToolError("broker write: " + err.Error()), nil
	}
	select {
	case <-ctx.Done():
		return a.ToolError("canceled"), nil
	case <-time.After(120 * time.Second):
		return a.ToolError("topics timeout"), nil
	case res := <-ch:
		list, _ := res.Result["_topics_list"].(ipc.TopicsListMsg)
		return adaptercore.TextResult(ipc.FormatTopics(&list)), nil
	}
}

func (a *adapter) toolDetach(ctx context.Context, call *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args := map[string]any{}
	if call != nil {
		var err error
		args, err = adaptercore.DecodeArgs(call.Params.Arguments)
		if err != nil {
			return nil, fmt.Errorf("invalid params: %w", err)
		}
	}
	target, _ := args["target"].(string)
	conn := a.CurrentConn()
	return a.Detach(ctx, conn, int(a.BrokerVersion.Load()), target, func() error {
		if err := a.ReleaseAll(conn, nil); err != nil {
			return err
		}
		termtitle.Clear()
		return nil
	}), nil
}

func (a *adapter) toolSetOutput(ctx context.Context, call *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args, err := adaptercore.DecodeArgs(call.Params.Arguments)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	target, _ := args["target"].(string)
	conn := a.CurrentConn()
	if conn == nil {
		return a.ToolError("broker reconnecting — retry output in a moment"), nil
	}
	if !ipc.ProtocolStateChangesCompatible(int(a.BrokerVersion.Load())) {
		return a.ToolError("output refused: broker protocol is outside the state-change compatibility window; restart the CLI"), nil
	}
	ch := make(chan ipc.ToolResultMsg, 1)
	a.PendingMu.Lock()
	a.Pending["set_output_route_result"] = ch
	a.PendingMu.Unlock()
	if err := conn.WriteJSON(ipc.SetOutputRouteReq{Op: ipc.OpSetOutputRoute, Target: target}); err != nil {
		a.PendingMu.Lock()
		delete(a.Pending, "set_output_route_result")
		a.PendingMu.Unlock()
		return a.ToolError("broker write: " + err.Error()), nil
	}
	res, waitErr := mcptools.WaitRouteResult(ctx, a.RouteResultTimeout, ch, func() bool {
		return a.AbandonPending("set_output_route_result", ch)
	})
	if waitErr != nil {
		if errors.Is(waitErr, mcptools.ErrRouteResultTimeout) {
			return a.ToolError(waitErr.Error()), nil
		}
		return a.ToolError("canceled"), nil
	}
	if res.Error != nil {
		return a.ToolError(res.Error.Message), nil
	}
	resp, _ := res.Result["_set_output"].(ipc.SetOutputRouteResp)
	if resp.Err != "" {
		return a.ToolError(resp.Err), nil
	}
	return adaptercore.TextResult(ipc.FormatSetOutputRoute(resp)), nil
}

func (a *adapter) toolFetchQueue(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args, err := adaptercore.DecodeArgs(req.Params.Arguments)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	fq := ipc.FetchQueueReq{Op: ipc.OpFetchQueue, ID: strconv.FormatUint(a.NextID.Add(1), 10), Ack: true}
	if v, ok := args["channel"].(string); ok {
		fq.Channel = v
	}
	if v, ok := args["ack"].(bool); ok {
		fq.Ack = v
	}
	// fetch_queue(ack=true) is destructive: refuse locally outside the
	// broker's compatibility window rather than round-tripping a refusal.
	if fq.Ack && !ipc.ProtocolStateChangesCompatible(int(a.BrokerVersion.Load())) {
		return a.ToolError("fetch_queue refused: broker protocol is outside the state-change compatibility window; restart the CLI (peek with ack=false still works)"), nil
	}
	fq.Limit, fq.All = mcptools.ParseFetchLimit(args["limit"])

	ch := make(chan ipc.FetchQueueResp, 1)
	a.FetchMu.Lock()
	a.Fetches[fq.ID] = ch
	a.FetchMu.Unlock()
	defer func() { a.FetchMu.Lock(); delete(a.Fetches, fq.ID); a.FetchMu.Unlock() }()

	conn := a.CurrentConn()
	if conn == nil {
		return a.ToolError("broker reconnecting — retry fetch_queue in a moment"), nil
	}
	if err := conn.WriteJSON(fq); err != nil {
		return a.ToolError("broker write: " + err.Error()), nil
	}
	select {
	case <-ctx.Done():
		return a.ToolError("canceled"), nil
	case <-time.After(120 * time.Second):
		return a.ToolError("fetch_queue timeout"), nil
	case resp := <-ch:
		if resp.Err != "" {
			return a.ToolError(resp.Err), nil
		}
		return adaptercore.TextResult(adaptercore.RenderFetchedMessages(resp.Messages, resp.Remaining, a.CurrentTopicName(), a.OriginTag)), nil
	}
}

func (a *adapter) toolRetranscribe(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args, err := adaptercore.DecodeArgs(req.Params.Arguments)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	fileID, _ := args["file_id"].(string)
	if fileID == "" {
		return a.ToolError("retranscribe: file_id is required"), nil
	}
	rt := ipc.RetranscribeReq{Op: ipc.OpRetranscribe, ID: strconv.FormatUint(a.NextID.Add(1), 10), FileID: fileID}
	if v, ok := args["message_id"].(float64); ok {
		rt.MessageID = int64(v)
	}
	ch := make(chan ipc.RetranscribeResp, 1)
	a.RetranscribeMu.Lock()
	a.Retranscribes[rt.ID] = ch
	a.RetranscribeMu.Unlock()
	defer func() { a.RetranscribeMu.Lock(); delete(a.Retranscribes, rt.ID); a.RetranscribeMu.Unlock() }()

	conn := a.CurrentConn()
	if conn == nil {
		return a.ToolError("broker reconnecting — retry retranscribe in a moment"), nil
	}
	if err := conn.WriteJSON(rt); err != nil {
		return a.ToolError("broker write: " + err.Error()), nil
	}
	select {
	case <-ctx.Done():
		return a.ToolError("canceled"), nil
	case <-time.After(120 * time.Second):
		return a.ToolError("retranscribe timeout"), nil
	case resp := <-ch:
		if resp.Err != "" {
			return a.ToolError(resp.Err), nil
		}
		return adaptercore.TextResult("re-transcribed: Fresh transcript: " + resp.Text), nil
	}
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
	caps := a.Capabilities()
	liveNote := ""
	if a.eventPath == "" {
		liveNote = " This host is currently pull-only — call fetch_queue periodically."
	}
	tools := []struct {
		tool    *mcp.Tool
		handler mcp.ToolHandler
	}{
		{
			tool: &mcp.Tool{
				Name:        "attach",
				Description: "Attach this session to a route (Telegram topic, DM, web, or +board:<name>). Pass `expr` (empty=re-attach this session's own topic or show a picker, 'dm'=DM, '<int>'=topic id, 'create <name>' or '-y <name>'=create, '<other>'=name) or structured args (`target='dm'`, `name`, `topic_id`, `group`, `create=true`, `steal=true` after confirmed force_steal). Prefix with `+` (e.g. `+web`, `+c3`) or pass `add=true` to add a route and make it output instead of switching. Expr `+board:<name>` makes or re-holds a live board for this session only; the result gives its link and rules. A board doesn't become the output while you hold another route.",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"expr":            map[string]any{"type": "string"},
						"target":          map[string]any{"type": "string"},
						"name":            map[string]any{"type": "string"},
						"topic_id":        map[string]any{"type": "integer"},
						"group":           map[string]any{"type": "string"},
						"create":          map[string]any{"type": "boolean"},
						"steal":           map[string]any{"type": "boolean"},
						"add":             map[string]any{"type": "boolean"},
						"policy_rejected": map[string]any{"type": "boolean"},
					},
				},
			},
			handler: a.toolAttach,
		},
		{
			tool: &mcp.Tool{
				Name:        "topics",
				Description: "List known Telegram topics + claim state.",
				InputSchema: map[string]any{"type": "object", "properties": map[string]any{}},
			},
			handler: a.toolTopics,
		},
		{
			tool: &mcp.Tool{
				Name:        "fetch_queue",
				Description: "Retrieve inbound Telegram messages held in the durable queue for the attached topic (messages that arrived while no session was attached, or that a live push didn't confirm). `limit` is how many oldest messages to pull (default 3; or pass the string \"all\" to drain everything). `ack` (default true) consumes them (advances the cursor); ack=false peeks without consuming. Drain all at once for bulk catch-up, or pull in small batches (default 3) to process carefully one group at a time. Returns full content (text/transcript, sender, attachments with file_id) plus how many remain." + liveNote,
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"limit":   map[string]any{"description": "integer (default 3, max 50) or the string \"all\""},
						"ack":     map[string]any{"type": "boolean", "default": true},
						"channel": mcptools.ChannelSelectorProp(),
					},
				},
			},
			handler: a.toolFetchQueue,
		},
		{
			tool: &mcp.Tool{
				Name:        "retranscribe",
				Description: "Re-run speech-to-text on a voice message by file_id (downloading the audio if not cached) and return the fresh transcript. Use this after a '[voice transcription failed]' message once the STT provider is healthy again — the audio is saved, so the user never has to resend. Optional `message_id` refreshes the stored transcript when that message is still queued.",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"file_id":    map[string]any{"type": "string"},
						"message_id": map[string]any{"type": "integer"},
					},
					"required": []string{"file_id"},
				},
			},
			handler: a.toolRetranscribe,
		},
		{
			tool: &mcp.Tool{
				Name:        "reply",
				Description: "Send a Telegram reply to the currently-attached topic. Reply text is MARKDOWN (**bold**): never write HTML tags such as <b>, users see them as raw text. Use what the channel's formatting list allows (CHANNEL CAPABILITIES, or the last attach result) whenever it makes the reply easier to read; keep one-line answers plain. Attach media via the `media` array: kind=\"file\" delivers the ORIGINAL bytes (PDFs, logs); kind=\"photo\" is a COMPRESSED in-chat preview; also video/audio/voice/animation. Each item is sent as its own message after the text.",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"text":     mcptools.MarkdownTextProp(),
						"reply_to": map[string]any{"type": "integer"},
						"media":    mcptools.ReplyMediaSchema(caps),
						"buttons":  mcptools.ReplyButtonsSchema(),
						"channel":  mcptools.ChannelSelectorProp(),
					},
					"required": []string{"text"},
				},
			},
			handler: a.toolForward("reply"),
		},
		{
			tool: &mcp.Tool{
				Name:        "react",
				Description: "Set a single-emoji reaction on a Telegram message. To react to a message you sent with a `channel` override, pass the SAME `channel` — message ids are per-route.",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"message_id": map[string]any{"type": "integer"},
						"emoji":      map[string]any{"type": "string"},
						"channel":    mcptools.ChannelSelectorProp(),
					},
					"required": []string{"message_id", "emoji"},
				},
			},
			handler: a.toolForward("react"),
		},
		{
			tool: &mcp.Tool{
				Name:        "edit_message",
				Description: "Edit a previously-sent Telegram message. The new text is MARKDOWN (**bold**): never write HTML tags such as <b>, users see them as raw text. To edit a message you sent with a `channel` override, pass the SAME `channel` — message ids are per-route.",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"message_id": map[string]any{"type": "integer"},
						"text":       mcptools.MarkdownTextProp(),
						"channel":    mcptools.ChannelSelectorProp(),
					},
					"required": []string{"message_id", "text"},
				},
			},
			handler: a.toolForward("edit_message"),
		},
		{
			tool: &mcp.Tool{
				Name:        "poll",
				Description: "Send a Telegram poll to the attached topic. Provide a `question` and 2+ `options`. `anonymous` (default true) and `multiple` (default false) tune the poll.",
				InputSchema: mcptools.PollToolSchema(),
			},
			handler: a.toolForward("poll"),
		},
		{
			tool: &mcp.Tool{
				Name:        "stop_poll",
				Description: "Force-close a poll you sent and read its final aggregate tally (counts per option + total voters). Pass the `message_id` returned when you sent the poll." + stopPollModeNote(a.eventPath),
				InputSchema: mcptools.StopPollToolSchema(),
			},
			handler: a.toolForward("stop_poll"),
		},
		{
			tool: &mcp.Tool{
				Name:        "download_attachment",
				Description: "Download a Telegram, board, or upload file; returns path.",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"file_id": map[string]any{"type": "string"},
					},
					"required": []string{"file_id"},
				},
			},
			handler: a.toolForward("download_attachment"),
		},
		{
			tool: &mcp.Tool{
				Name:        "upload_link",
				Description: mcptools.UploadLinkDescription,
				InputSchema: mcptools.UploadLinkToolSchema(),
			},
			handler: a.toolForward("upload_link"),
		},
		{
			tool: &mcp.Tool{
				Name:        "detach",
				Description: "Bare releases all held routes. `target=<web|telegram|board:<name>|topic-name>` releases only that held route; if it was output, output falls back to the most recently added remaining route.",
				InputSchema: map[string]any{"type": "object", "properties": map[string]any{
					"target": map[string]any{"type": "string"},
				}},
			},
			handler: a.toolDetach,
		},
		{
			tool: &mcp.Tool{
				Name:        "output",
				Description: "Set which HELD route your `reply` tool sends to (your output route). Only a route you currently hold can become the output route.",
				InputSchema: mcptools.OutputToolSchema(),
			},
			handler: a.toolSetOutput,
		},
	}
	for _, t := range tools {
		srv.AddTool(t.tool, t.handler)
	}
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
