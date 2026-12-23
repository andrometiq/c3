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
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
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
	// adapterName MUST match the MCP server key in the Cursor mcp.json
	// (plugin.json / mcp_config.json mcpServers.c3).
	adapterName    = "c3"
	adapterVersion = "0.1.0"

	idleStartupTimeout = 60 * time.Second // mirror cmd/c3-claude-adapter behavior
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "c3-cursor-adapter: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	// Persistent adapter log at $XDG_STATE_HOME/c3/adapter.log.
	if path, err := setupAdapterLog(); err == nil {
		fmt.Fprintf(os.Stderr, "c3-cursor-adapter: log file %s\n", path)
	}
	if hostid.StandsDownForT3() {
		return adaptercore.StandDown()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	a := newAdapter()
	a.runCtx = ctx
	installSignalHandlers(cancel)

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
	// Resume auto-attach: register stable session id + re-claim last topic.
	// Prepare synchronously so the MCP server cannot expose attach while
	// RecoverStarted still says there is no identity question.
	a.trySessionRecover(ctx)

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
	path := filepath.Join(dir, "adapter.log")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return "", err
	}
	log.SetOutput(io.MultiWriter(f, os.Stderr))
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	log.Printf("adapter: started pid=%d cli=cursor", os.Getpid())
	return path, nil
}

type adapter struct {
	adaptercore.Session

	initGuidanceChannel string // the channel whose guidance the instructions carry

	transport *logNotifyTransport

	runCtx context.Context

	dispatched atomic.Bool
}

func newAdapter() *adapter {
	a := &adapter{
		Session: adaptercore.NewSession("cursor"),
	}
	a.ErrorPrefix = "Error: "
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
			a.handleSystemInbound(&msg.Inbound)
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
	reconnect := func() error { return a.Reconnect(a.hello) }
	if !a.KeepReconnecting(ctx, reconnect, a.warnBrokerDown) {
		return false
	}
	a.trySessionRecover(ctx)
	return true
}

func (a *adapter) notify(kind, level, text string) {
	if a.transport != nil {
		adaptercore.ShowNotice(a.transport.Notify, kind, level, text)
	}
}

func (a *adapter) warnBrokerDown(text string) {
	a.notify("broker-down", "warning", "⚠️ SYSTEM: "+text)
}

const headlessAttachDisabledMessage = "attach is disabled for a non-interactive cursor-agent run (headless review/tool run); set C3_ALLOW_HEADLESS_ATTACH=1 to allow"

// cursorAncestorCommandLines is replaceable in tests. Production reads at most four
// parents from Linux procfs; an unreadable procfs yields no ancestors.
var cursorAncestorCommandLines = func() [][]string {
	if runtime.GOOS != "linux" {
		return nil
	}
	var commandLines [][]string
	processID := os.Getpid()
	for depth := 0; depth < 4; depth++ {
		processStat, err := os.ReadFile("/proc/" + strconv.Itoa(processID) + "/stat")
		if err != nil {
			break
		}
		closingParenthesis := strings.LastIndexByte(string(processStat), ')')
		if closingParenthesis < 0 {
			break
		}
		fields := strings.Fields(string(processStat[closingParenthesis+1:]))
		if len(fields) < 2 {
			break
		}
		parentPID, err := strconv.Atoi(fields[1])
		if err != nil || parentPID <= 1 || parentPID == processID {
			break
		}
		commandLine, err := os.ReadFile("/proc/" + strconv.Itoa(parentPID) + "/cmdline")
		if err == nil && len(commandLine) > 0 {
			arguments := strings.Split(strings.TrimRight(string(commandLine), "\x00"), "\x00")
			if len(arguments) > 0 && arguments[0] != "" {
				commandLines = append(commandLines, arguments)
			}
		}
		processID = parentPID
	}
	return commandLines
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
	if resp, ok := a.Recover(ctx, epoch, stableID, cwd); ok {
		a.notify("recovery", "info", adaptercore.RenderRecoverNotice(resp, "C3: auto-attached to %q (resumed session).",
			"Inbound Telegram messages are held in C3's durable queue; call `fetch_queue` to read them."))
	}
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
	a.registerPrompts(srv)
	return srv
}

// registerPrompts declares C3's MCP prompts. Cursor Agent CLI (and the IDE)
// can surface MCP prompts as slash commands — `fetch-queue` drains the durable
// queue in one deterministic step and injects the messages into the turn, with
// no "please check my messages" sentence and no tool-call reasoning turn.
// Name is kebab-case and distinct from the underscore `fetch_queue` TOOL.
func (a *adapter) registerPrompts(srv *mcp.Server) {
	srv.AddPrompt(&mcp.Prompt{
		Name:        "fetch-queue",
		Title:       "Fetch C3 queue",
		Description: "Pull inbound Telegram messages held in C3's durable queue for the attached topic and drop them straight into the chat — a one-keystroke alternative to asking the agent to call fetch_queue. Drains everything by default; pass limit=N for the N oldest, or ack=false to peek without consuming.",
		Arguments: []*mcp.PromptArgument{
			{Name: "limit", Description: "How many oldest messages to pull: a number, or \"all\" (default)."},
			{Name: "ack", Description: "\"false\" to peek without consuming (leaves them queued). Default \"true\" — drain."},
		},
	}, a.promptFetchQueue)
}

// promptFetchQueue backs the fetch-queue MCP prompt / slash command. Defaults
// to draining the whole queue; limit narrows it and ack=false peeks.
func (a *adapter) promptFetchQueue(ctx context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
	limit, all := 0, true // default: drain all
	ack := true
	if req != nil && req.Params != nil {
		if v, ok := req.Params.Arguments["limit"]; ok {
			limit, all = parseFetchLimitStr(v)
		}
		if v, ok := req.Params.Arguments["ack"]; ok {
			v = strings.TrimSpace(v)
			ack = !(strings.EqualFold(v, "false") || v == "0" || strings.EqualFold(v, "no"))
		}
	}

	body, _ := a.doFetchQueue(ctx, ack, limit, all, "")
	text := "📨 C3 queue (via /fetch-queue):\n\n" + body
	if ack {
		text += "\n\nRead these and respond or act as needed — use the `reply` tool to answer on Telegram (Telegram mode + crisp mode are default once attached; switch to CLI mode if the user asks)."
	} else {
		text += "\n\n(peeked — still queued; run without ack=false to consume.)"
	}

	return &mcp.GetPromptResult{
		Description: "C3 queued Telegram messages",
		Messages: []*mcp.PromptMessage{
			{Role: "user", Content: &mcp.TextContent{Text: text}},
		},
	}, nil
}

func (a *adapter) buildInstructions() string {
	a.initGuidanceChannel = a.Capabilities().Channel
	var head string
	switch {
	case a.HelloAck.NoConfig:
		head = "C3 not yet configured. Run `c3-broker setup` from a shell to provide your Telegram bot token, DM chat id, and at least one group chat id, then restart this Cursor session."
	case a.HelloAck.NoMapping:
		cwd := os.Getenv("C3_CURSOR_CWD")
		if cwd == "" {
			cwd, _ = os.Getwd()
		}
		head = fmt.Sprintf("No saved C3 topic for this session (cwd %q). Call `attach` with no argument for a picker: list it for the user (never guess), then `attach` with the chosen `topic_id` or `name`. Or `attach(name=\"<name>\")`. Inbound Telegram messages are held in C3's durable queue; call `fetch_queue` (or the `/fetch-queue` / `/c3-fetch` slash command) to read them.", cwd)
	default:
		head = "C3 connected. Use `attach` to claim a Telegram topic, `fetch_queue` to read held/new inbound, `reply` to send. Cursor doesn't render unsolicited MCP notifications today — call `fetch_queue`, or use the `/fetch-queue` MCP prompt / `/c3-fetch` slash command to drop the queue into the turn."
	}
	return mode.FormatRule + "\n\n" + head + " A headless run must not attach unless the operator explicitly allowed it." + mode.Combined(a.Capabilities())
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
	if os.Getenv("C3_ALLOW_HEADLESS_ATTACH") != "1" {
		if headless, commandLine := headlessCursorRun(); headless {
			log.Printf("attach: %s; command_line=%q", headlessAttachDisabledMessage, commandLine)
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: headlessAttachDisabledMessage}},
				IsError: true,
			}, nil
		}
	}
	args, err := adaptercore.DecodeArgs(req.Params.Arguments)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	cwd := cursorCWD()
	attachReq := adaptercore.ParseAttachArgs(args, cwd)

	// Register stable session id before attach. fireRecover is a no-op when a
	// recover already fired on this connection (its CompareAndSwap), so this is
	// safe to call unconditionally — but a no-op RETURN is not an answer: the
	// recover that DID fire may still be in flight, and the attach below is
	// ANSWERED from the identity it is carrying. Wait for the identity question
	// to be settled before the attach goes on the wire.
	sid := resolveCursorSessionID()
	if sid != "" {
		a.RecoverStarted.Store(true)
		a.fireRecover(ctx, sid, cwd)
	}
	conn, err := a.AwaitIdentity(ctx, adaptercore.IsBareAttachReq(attachReq))
	if err != nil {
		if errors.Is(err, adaptercore.ErrIdentityUnsettled) {
			return a.ToolError(err.Error()), nil
		}
		return a.ToolError("canceled"), nil
	}

	// Use the connection that answered the epoch we just waited on. Reading the
	// latest connection here would let an old waiter adopt a freshly reconnected
	// broker before that broker learned this session's stable identity.
	attached, failed := a.Attach(ctx, conn, attachReq, nil)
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
	ack := true
	if v, ok := args["ack"].(bool); ok {
		ack = v
	}
	limit, all := mcptools.ParseFetchLimit(args["limit"])
	channel, _ := args["channel"].(string)
	text, isErr := a.doFetchQueue(ctx, ack, limit, all, channel)
	if isErr {
		return a.ToolError(text), nil
	}
	return adaptercore.TextResult(text), nil
}

// doFetchQueue runs one fetch_queue broker round-trip and returns the rendered
// text. Shared by the `fetch_queue` TOOL and the `fetch-queue` PROMPT so both
// consume the queue identically. isErr distinguishes a broker/transport failure
// from a successful fetch (which may legitimately be "queue is empty").
func (a *adapter) doFetchQueue(ctx context.Context, ack bool, limit int, all bool, channel string) (text string, isErr bool) {
	fq := ipc.FetchQueueReq{
		Op:      ipc.OpFetchQueue,
		ID:      strconv.FormatUint(a.NextID.Add(1), 10),
		Channel: channel,
		Ack:     ack,
		Limit:   limit,
		All:     all,
	}

	ch := make(chan ipc.FetchQueueResp, 1)
	a.FetchMu.Lock()
	a.Fetches[fq.ID] = ch
	a.FetchMu.Unlock()
	defer func() { a.FetchMu.Lock(); delete(a.Fetches, fq.ID); a.FetchMu.Unlock() }()

	conn := a.CurrentConn()
	if conn == nil {
		return "broker reconnecting — retry fetch_queue in a moment", true
	}
	if err := conn.WriteJSON(fq); err != nil {
		return "broker write: " + err.Error(), true
	}
	select {
	case <-ctx.Done():
		return "canceled", true
	case <-time.After(120 * time.Second):
		return "fetch_queue timeout", true
	case resp := <-ch:
		if resp.Err != "" {
			return resp.Err, true
		}
		if len(resp.Messages) == 0 && a.CurrentTopicName() == "" {
			return "⟦c3 not-attached⟧ This session isn't attached to any topic, so there's nowhere to look — an empty result here means \"not attached\", not \"no new mail\". Call `attach` (no args) to pick a topic this session used before.", false
		}
		return adaptercore.RenderFetchedMessages(resp.Messages, resp.Remaining, a.CurrentTopicName(), a.OriginTag), false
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

func (a *adapter) registerTools(srv *mcp.Server) {
	caps := a.Capabilities()
	tools := []struct {
		tool    *mcp.Tool
		handler mcp.ToolHandler
	}{
		{
			tool: &mcp.Tool{
				Name:        "attach",
				Description: "Attach this session to a Telegram topic. Empty = silently re-attach this session's own topic, or (first time) show a picker. Prefix a target with `+` (e.g. expr `+web`, `+c3`) to ADD it to your held routes and make it the output route, instead of switching (the default). Structured: `add=true`. `target='dm'` for DM. `name='X'` for a topic name. `topic_id=N` to claim a known thread. `create=true` to confirm creation. `steal=true` only after user-confirmed force_steal. A headless run must not attach unless the operator explicitly allowed it. Expr `+board:<name>` makes or re-holds a live board that only this session can hold; the result gives its link and the rules for answering on it. A board doesn't become the output while you hold another route.",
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
				Description: "Retrieve inbound Telegram messages held in the durable queue for the attached topic (messages that arrived while no session was attached, or that a live push didn't confirm). `limit` is how many oldest messages to pull (default 3; or pass the string \"all\" to drain everything). `ack` (default true) consumes them (advances the cursor); ack=false peeks without consuming. Drain all at once for bulk catch-up, or pull in small batches (default 3) to process carefully one group at a time. Returns full content (text/transcript, sender, attachments with file_id) plus how many remain.",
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
				Description: "Force-close a poll you sent and read its final tally (counts per option and total voters). Pass the `message_id` returned when you sent the poll. This host is pull-only, so poll-close results are queued as text messages for `fetch_queue`. Use stop_poll to close an open poll early and read the tally now.",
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

// parseFetchLimitStr parses the `limit` argument of the fetch-queue PROMPT,
// whose arguments arrive as strings. Empty or "all" ⇒ drain everything (the
// slash-command default); a positive integer ⇒ that many oldest; anything else
// falls back to draining all.
func parseFetchLimitStr(s string) (limit int, all bool) {
	s = strings.TrimSpace(s)
	if s == "" || strings.EqualFold(s, "all") {
		return 0, true
	}
	if n, err := strconv.Atoi(s); err == nil && n > 0 {
		if n > 50 {
			n = 50
		}
		return n, false
	}
	return 0, true
}
