// c3-codex-adapter is the Codex MCP server that bridges Codex's MCP stdio
// protocol to the C3 broker over its per-user runtime socket (for example,
// $XDG_RUNTIME_DIR/c3.sock or the validated /tmp/c3-$UID/c3.sock fallback).
//
// Spec §4.4. The adapter:
//
//  1. On stdin: accept JSON-RPC 2.0 requests from Codex (initialize, tools/list,
//     tools/call, ping, notifications/initialized).
//  2. On the broker socket: connect, send hello, listen for inbound /
//     tool_result / topics_list frames. A FRESH session starts UNATTACHED —
//     attaching is explicit (a bare attach shows a picker). A RESUMED
//     conversation re-claims the topic IT ITSELF last held, keyed on its own
//     Codex thread id (recover.go); it never guesses one from the cwd.
//  3. For tools/call: route adapter-local tools (`attach`, `topics`,
//     `fetch_queue`, `retranscribe`, `codex_forward`) directly; forward all
//     other tools to the broker. Backlog is read on demand via `fetch_queue`
//     (the broker's durable per-route queue is the single source of truth) —
//     there is no in-memory inbound buffer in the adapter.
//  4. For broker-side ipc.OpInbound frames:
//     - Emit a `notifications/message` log notification (cheap; future-proofs
//     for when Codex starts surfacing them — issues #18056/#17543/#15299),
//     carrying a "N pending — call fetch_queue" nudge when the broker reports
//     remaining backlog, so a stuck item resurfaces without a re-attach.
//     - When C3_CODEX_REMOTE_BRIDGE=1 (set by the codex launcher), forward
//     to the Codex app-server via WebSocket so the inbound becomes a
//     real Codex turn.
//
// Spec §4.4.5 env contract from launcher → adapter:
//
//	C3_ATTACH_NAME              topic name inferred from cwd (vestigial — the
//	                            adapter no longer auto-attaches; bare attach
//	                            shows a picker)
//	C3_CODEX_REMOTE_BRIDGE      "1" iff launcher started us; gates forwarding
//	C3_CODEX_CWD                absolute cwd; used for thread/list filtering
//	C3_CODEX_APP_SERVER_WS      ws://host:port of the Codex app-server; also the
//	                            source of this session's identity (recover.go)
//	C3_CODEX_THREAD_ID          optional operator pin: names this session's Codex
//	                            thread for BOTH the forwarder and session
//	                            recovery, and is the escape hatch when Codex
//	                            can't say which thread runs this adapter
//	C3_CODEX_ALLOW_MANUAL_FORWARD  debug bypass for split-brain guard
//
// MCP wire layer: github.com/modelcontextprotocol/go-sdk (v1.6.0+).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mode"
	"github.com/Andrometiq/c3/internal/termtitle"
)

const (
	// adapterName MUST match the mcp_servers.<key>.* registration the
	// launcher writes into Codex's config (cmd/codex/main.go uses
	// `c3_codex`). Codex's channel/notification dispatch keys on this
	// name; using a different one (e.g. the binary name) silently
	// drops channel frames the same way Claude Code does
	// (see cmd/c3-claude-adapter/main.go's same comment).
	adapterName    = "c3_codex"
	adapterVersion = "0.1.0"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "c3-codex-adapter: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	if hostid.StandsDownForT3() {
		return adaptercore.StandDown()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	adaptercore.CancelOnSignal(cancel)

	a := newAdapter()
	if err := a.Greet(a.hello); err != nil {
		return err
	}
	// Start recovery before the MCP server can dispatch its first attach.
	a.ensureSessionRecoverForConn(ctx, a.CurrentConn())

	// No startup auto-attach: a FRESH Codex session starts UNATTACHED and
	// attaches explicitly (a bare attach shows a picker). The old cwd-inferred
	// C3_ATTACH_NAME auto-attach was a silent cwd-guess bind — the exact
	// mis-target class this redesign closes (spec §2). The launcher still sets
	// C3_ATTACH_NAME, but the adapter no longer consumes it (vestigial), and it
	// must never be revived: a cwd describes how a session was STARTED, so two
	// sessions started alike share it forever.
	//
	// A RESUMED conversation is a different case and does re-attach silently —
	// but only to the topic that conversation itself last held, keyed on its own
	// Codex thread id. The startup path above starts that (recover.go) before MCP
	// traffic is exposed; it is identity, not inference, and it recovers nothing
	// when the identity is not certain.

	srv := a.buildMCPServer()
	a.transport = adaptercore.NewNotifyTransport(&mcp.StdioTransport{}, 0)

	go a.brokerReader(ctx)
	go a.dispatched.CancelIfSilent(ctx, cancel, "Codex")

	return adaptercore.Ended(srv.Run(ctx, a.transport))
}

type adapter struct {
	adaptercore.Session

	// transport wraps the stdio transport to expose Notify for the
	// `notifications/message` log frame the SDK's Log API would normally
	// emit but with our own shape (no level filtering).
	transport *adaptercore.NotifyTransport

	// releaseVersion prevents an in-flight recovery from undoing a detach.
	releaseVersion uint64 // guarded by RouteMu

	// dispatched is set the first time the SDK routes a method through the
	// receiving middleware — i.e. Codex has sent at least one MCP frame.
	dispatched adaptercore.HostHeard

	// ── session recovery (recover.go) ───────────────────────────────────────
	// recoverEpoch binds one broker connection to its identity-settlement gate and
	// cancellation scope. It is prepared before a tool can use that connection, so
	// attach can never observe a fresh conn with the previous conn's closed gate.
	// Guarded by rcmu.
	rcmu         sync.Mutex
	recoverEpoch *sessionRecoverEpoch

	// threadID caches this session's resolved Codex thread id — the stable
	// identity. Resolved at most once per process (a session cannot become a
	// different conversation), so a reconnect re-registers without another
	// app-server round trip. Guarded by tidmu.
	tidmu    sync.Mutex
	threadID string

	renderPublishMu sync.Mutex
	publishedRoute  ipc.RenderRoute // guarded by renderPublishMu; empty means legacy capable

	// deliveryMu serializes transport completion with destructive fetch requests.
	// deliveryStateMu also protects invalidation on the broker reader: fetched
	// record identities can obsolete a buffered batch without relying on frames.
	deliveryMu        sync.Mutex
	deliveryStateMu   sync.Mutex
	forwards          map[*codexForwardState]struct{}
	deliveryUncertain bool
	queueUnsupported  bool
	forwardCh         chan codexForwardReq
	// Diagnostic/one-shot notice only. Broker tokens make acknowledgements exact;
	// a failed earlier message never suppresses a later successful token's ack.
	recoveryNoticeSent atomic.Bool
}

// codexForwardReq is one inbound queued for the serial Codex-forward goroutine.
// conn is captured at ENQUEUE time (handleInbound) — not resolved at completion —
// so a broker reconnect+reattach during the up-to-15s forward can't make the ack
// land on a route this stub no longer holds (M2 hazard b).
type codexForwardReq struct {
	inbound   c3types.Inbound
	originTag string
	covered   int
	pending   int
	token     string
	conn      *ipc.Conn
	state     *codexForwardState
}

type codexForwardState struct {
	ids      []string
	route    adaptercore.RouteKey
	obsolete bool
}

func newAdapter() *adapter {
	a := &adapter{
		Session:   adaptercore.NewSession("codex"),
		forwardCh: make(chan codexForwardReq, 256),
	}
	a.OnTaken = a.onTaken
	// Preserve submission order without suppressing unrelated delivery acks.
	go a.codexForwardLoop()
	return a
}

func (a *adapter) hello() error {
	a.renderPublishMu.Lock()
	defer a.renderPublishMu.Unlock()
	cwd := os.Getenv("C3_CODEX_CWD")
	if cwd == "" {
		cwd, _ = os.Getwd()
	}
	route := a.codexRenderRoute()
	if err := a.Hello(ipc.HelloMsg{
		CLI: "codex", PID: os.Getpid(), CWD: cwd,
		Capabilities: []string{"log-notification", "fetch_queue", "ws-forwarder"},
		RenderState:  route.State, RenderReason: route.Reason,
	}); err != nil {
		return err
	}
	a.publishedRoute = route
	go a.publishCodexRenderRoute() // catch transitions that occurred during hello
	return nil
}

func (a *adapter) brokerReader(ctx context.Context) {
	// Startup and reconnect start the recovery themselves; this is for a connection
	// that a test installed.
	a.ensureSessionRecoverForConn(ctx, a.CurrentConn())
	a.ReadBroker(ctx, func(_ *ipc.Conn, op ipc.Op, raw []byte) bool {
		switch op {
		case ipc.OpInbound:
			a.handleInbound(raw)
		case ipc.OpReleaseResult:
			a.onReleased(raw)
		case ipc.OpFetchQueueResult:
			a.DispatchFetchQueueResult(raw)
		default:
			return false
		}
		return true
	}, a.recoverBroker)
}

func (a *adapter) reconnectBroker(ctx context.Context) error {
	lost := a.RawConn()
	a.DropConn()
	a.retireSessionRecoverForConn(lost)
	return a.Reconnect(func() error {
		// The connection's recovery epoch opens before a tool can use it, so an
		// attach waits for the thread to be registered on it.
		conn := a.RawConn()
		a.prepareSessionRecoverForConn(ctx, conn)
		if err := a.hello(); err != nil {
			a.retireSessionRecoverForConn(conn)
			return err
		}
		a.ensureSessionRecoverForConn(ctx, conn)
		return nil
	})
}

func (a *adapter) recoverBroker(ctx context.Context) bool {
	return a.KeepReconnecting(ctx, func() error { return a.reconnectBroker(ctx) }, a.transport.ShowBrokerDown)
}

// applyReleaseLocked replaces only route-owned state with the broker's surviving
// set. The shared code forgets the attach to replay once no route but boards is left.
func (a *adapter) applyReleaseLocked(routes []ipc.RouteRef, output *ipc.RouteRef) {
	a.releaseVersion++
	if output != nil && output.Channel != channel.BoardChannelName {
		cwd := ""
		if a.LastAttach != nil {
			cwd = a.LastAttach.CWD
		}
		a.RememberAttachLocked(adaptercore.RememberedIdentityReq(cwd, output.Channel, output.ChatID, output.TopicID, output.Group))
	}
	if len(routes) == 0 {
		a.ClearRouteStateLocked()
	} else {
		a.SetRouteStateLocked(routes, output)
	}
	a.deliveryStateMu.Lock()
	defer a.deliveryStateMu.Unlock()
	for state := range a.forwards {
		if _, held := a.RouteNames[state.route]; !held {
			state.obsolete = true
		}
	}
	if len(routes) == 0 {
		a.clearForwardBlocked()
	}
}

// handleInbound: emit a lightweight "new message — call fetch_queue" nudge +
// (if remote-bridge) WS-forward. The in-memory ring is RETIRED — the broker's
// durable queue is the single source of truth; Codex polls it via fetch_queue.
func (a *adapter) handleInbound(raw []byte) {
	var msg ipc.InboundMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		return
	}

	// A broker frame already in transit can arrive after release. Check and
	// register its delivery under the same lock as detach's invalidation.
	a.RouteMu.Lock()
	key := adaptercore.RouteKeyFor(msg.Inbound.Channel, msg.Inbound.ChatID, msg.Inbound.TopicID)
	if _, held := a.RouteNames[key]; a.releaseVersion > 0 && key.Channel != "" && !held {
		a.RouteMu.Unlock()
		return
	}
	if !codexForwardingAllowed() {
		a.RouteMu.Unlock()
		a.nudgeFetchQueue(msg)
		return
	}

	req := codexForwardReq{
		inbound: msg.Inbound, covered: msg.Covered, pending: msg.Pending,
		originTag: a.OriginTagLocked(&msg.Inbound), token: msg.DeliveryToken, conn: a.CurrentConn(),
		state: &codexForwardState{ids: msg.RecordIDs, route: key},
	}
	a.deliveryStateMu.Lock()
	if a.forwards == nil {
		a.forwards = make(map[*codexForwardState]struct{})
	}
	a.forwards[req.state] = struct{}{}
	a.deliveryStateMu.Unlock()
	a.RouteMu.Unlock()
	select {
	case a.forwardCh <- req:
	default:
		a.deliveryStateMu.Lock()
		delete(a.forwards, req.state)
		a.latchForwardBlocked("forward queue full; message held")
		a.deliveryStateMu.Unlock()
	}
}

// nudgeFetchQueue also covers arrivals already in flight when delivery becomes pull-only.
func (a *adapter) nudgeFetchQueue(msg ipc.InboundMsg) {
	// I6: the true pending count is msg.Pending + msg.Covered. The broker stamps
	// Pending = lines queued AFTER the covered ones, and Covered = the lines THIS
	// push added (still queued until confirmed acceptance). Hardcoding 1 undercounted a debounced
	// merge / existing backlog. Floor at 1 (this push delivered at least itself).
	pendingCount := msg.Pending + msg.Covered
	if pendingCount < 1 {
		pendingCount = 1
	}
	if a.transport != nil {
		// Name the topic (§5) so a stale/wrong nudge is human-distinguishable.
		route := a.CurrentTopicName()
		notice := "c3: new Telegram message"
		if route != "" {
			notice += fmt.Sprintf(" for topic %q", route)
		}
		notice += " — call `fetch_queue` to read it. " + adaptercore.PendingNudge(pendingCount, route)
		if err := a.transport.Notify(context.Background(), "notifications/message", map[string]any{
			"data": notice,
		}); err != nil {
			// D4 (adapter-ipc-4): the broker already DURABLY QUEUED this inbound
			// before pushing it to us, so the content is never lost — it stays in
			// the queue until fetch_queue(ack=true) consumes it. The nudge is
			// best-effort; a notify failure is logged (without its words) so a
			// delivery problem is visible and recoverable from adapter.log, and the
			// agent can still call fetch_queue to drain the durable copy.
			thread := "-"
			if msg.Inbound.TopicID != nil {
				thread = strconv.FormatInt(*msg.Inbound.TopicID, 10)
			}
			log.Printf("notify FAIL chan=%s chat=%d thread=%s msg=%d: %v — content durably queued; call fetch_queue. %s",
				msg.Inbound.Channel, msg.Inbound.ChatID, thread, msg.Inbound.MessageID, err,
				adaptercore.InboundSummary(&msg.Inbound))
		}
	}
}

func codexForwardingAllowed() bool {
	return os.Getenv("C3_CODEX_QUEUE_BIN") != "" ||
		os.Getenv("C3_CODEX_REMOTE_BRIDGE") == "1" ||
		os.Getenv("C3_CODEX_ALLOW_MANUAL_FORWARD") == "1"
}

// codexForwardLoop submits serially. Destructive fetch waits for the in-flight
// attempt, then invalidates exactly the broker records it consumed. An uncertain
// acceptance remains held; later successful tokens can still be acknowledged.
func (a *adapter) codexForwardLoop() {
	for req := range a.forwardCh {
		a.deliveryMu.Lock()
		a.deliverCodex(req)
		a.deliveryMu.Unlock()
	}
}

func (a *adapter) deliverCodex(req codexForwardReq) {
	a.deliveryStateMu.Lock()
	obsolete := req.state != nil && req.state.obsolete
	uncertain := a.deliveryUncertain || a.queueUnsupported
	a.deliveryStateMu.Unlock()
	if obsolete || uncertain {
		a.deliveryStateMu.Lock()
		delete(a.forwards, req.state)
		a.deliveryStateMu.Unlock()
		if uncertain && !obsolete && !req.inbound.IsEvent() {
			a.nudgeFetchQueue(ipc.InboundMsg{Inbound: req.inbound, Covered: req.covered, Pending: req.pending})
		}
		return
	}
	cfg := a.codexForwardConfig()
	var err error
	if cfg.ThreadID == "" {
		err = errCodexIdentityUnpinned
	} else {
		err = forwardInboundToCodexAppServerWithPrefix(context.Background(), &req.inbound, req.originTag, cfg)
	}
	a.deliveryStateMu.Lock()
	defer a.deliveryStateMu.Unlock()
	delete(a.forwards, req.state)
	// Completion and invalidation share one lock: obsolete failures cannot
	// reinstate a recovered latch, and obsolete successes cannot acknowledge.
	if req.state != nil && req.state.obsolete {
		return
	}
	if errors.Is(err, errCodexQueueUnsupported) {
		a.queueUnsupported = true
		go a.publishCodexRenderRoute()
		a.latchForwardBlocked(err.Error())
	}
	if errors.Is(err, errCodexIdentityUnpinned) || err == nil {
		go a.publishCodexRenderRoute()
	}
	if req.inbound.IsEvent() {
		if err != nil {
			log.Printf("codex event delivery failed kind=%s: %v", req.inbound.Kind, err)
		}
		return
	}
	if err != nil {
		log.Printf("codex delivery held id=%d: %v", req.inbound.MessageID, err)
		a.latchForwardBlocked(err.Error())
		return
	}
	if req.conn != nil && req.covered >= 1 {
		_ = req.conn.WriteJSON(ipc.InboundDeliveredMsg{
			Op: ipc.OpInboundDelivered, UpdateID: req.inbound.MessageID, OK: true,
			Count: req.covered, DeliveryToken: req.token,
		})
	}
}

// latchForwardBlocked emits one best-effort recovery notice per failure period.
// Backlog announcements do not consume this notice, and it never gates an ack.
func (a *adapter) latchForwardBlocked(reason string) {
	if !a.recoveryNoticeSent.CompareAndSwap(false, true) {
		return // already latched this session — the one-shot nudge already fired
	}
	notice := "c3: live message forwarding interrupted (" + reason + ") — call `fetch_queue` to read held messages on the attached routes."
	a.forwardStatusNotice(notice)
	if a.transport == nil {
		return
	}
	if err := a.transport.Notify(context.Background(), "notifications/message", map[string]any{
		"data": notice,
	}); err != nil {
		log.Printf("codex recoveryNoticeSent recovery nudge FAIL (%s): %v — content durably queued; call fetch_queue to drain", reason, err)
	}
}

func (a *adapter) clearForwardBlocked() {
	if a.recoveryNoticeSent.CompareAndSwap(true, false) {
		log.Printf("codex recovery notice rearmed")
	}
}

// Queue a best-effort operational notice. The delivery loop skips it while
// pull-only is latched; the separate MCP log notification remains the fallback.
func (a *adapter) forwardStatusNotice(text string) {
	if text == "" || !codexForwardingAllowed() {
		return
	}
	in := c3types.Inbound{Kind: c3types.InboundSystem, Event: &c3types.InboundEvent{
		System: &c3types.SystemEvent{Source: "c3", Level: "info", Message: text},
	}}
	select {
	case a.forwardCh <- codexForwardReq{inbound: in}:
	default:
		log.Printf("codex status notice could not be queued; durable messages retained")
	}
}

func (a *adapter) onReleased(raw []byte) {
	a.DispatchReleaseResult(raw, func(resp ipc.ReleaseResp) {
		a.applyReleaseLocked(resp.Routes, resp.Output)
		if resp.Output == nil {
			termtitle.Clear()
		} else if resp.Output.Channel != channel.BoardChannelName {
			termtitle.EmitAttach(&ipc.AttachedMsg{OK: true, Name: resp.Output.Name, Group: resp.Output.Group})
		}
	})
}

// ─── MCP server wiring (modelcontextprotocol/go-sdk) ────────────────────────

// buildMCPServer constructs the SDK-backed MCP server with Codex-specific
// initialize fields, registers all tools, and installs the receiving
// middleware that disarms the idle-startup watchdog on first frame.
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
		Version: markedVersion, // how the adapter recognises its own thread (recover.go)
	}, opts)

	srv.AddReceivingMiddleware(a.dispatched.Middleware, func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if recovered := a.learnThreadID(req); recovered != nil {
				select {
				case <-recovered:
				case <-ctx.Done(): // the owner stopped the call: it must not go out now
					return nil, ctx.Err()
				}
			}
			return next(ctx, method, req)
		}
	})

	a.registerTools(srv)
	return srv
}

func (a *adapter) buildInstructions() string {
	caps := a.Capabilities()
	a.InstructionsChannel = caps.Channel

	var head string
	switch {
	case a.HelloAck.NoConfig:
		head = adaptercore.NotSetUp("Codex")
	case a.CurrentTopicName() != "":
		head = fmt.Sprintf("C3 attached to topic %q. Use `reply` to send and `fetch_queue` to recover held messages.", a.CurrentTopicName())
	case a.HelloAck.NoMapping:
		cwd := os.Getenv("C3_CODEX_CWD")
		if cwd == "" {
			cwd, _ = os.Getwd()
		}
		head = adaptercore.NoSavedTopic(cwd) + " Inbound Telegram messages are held in C3's durable queue; call `fetch_queue` to read them."
	default:
		head = "C3 connected. Use `attach` to claim a Telegram topic, `fetch_queue` to recover held inbound, and `reply` to send."
	}
	if codexForwardingAllowed() {
		head += " Live delivery is enabled. Codex queues inbound during active work for a subsequent turn. Do not fetch_queue concurrently with healthy live delivery; use it when a recovery notice requests it, or when delivery has been reported pull-only, fetch_queue periodically."
	} else {
		head += " Live delivery is NOT configured: topic attachment alone does not wake Codex. Start with the C3 launcher, or configure native queue delivery for this exact session."
	}
	return mode.FormatRule + "\n\n" + head + mode.Combined(caps)
}

func (a *adapter) registerTools(srv *mcp.Server) {
	tools := a.Tools(a.toolAttach)
	tools["attach"].Description = "Attach this Codex session to a Telegram topic or the web route. Either pass `expr` (the raw selector string the broker parses, including 'web') or structured args. Prefix a target with `+` (e.g. expr `+web`, `+c3`) to ADD it to your held routes and make it the output route, instead of switching (the default). Structured: `add=true`. Same proposal-flow semantics as Claude Code's attach. If your CLI host's policy layer rejects this call (e.g. Codex approvals_reviewer=auto_review surfacing 'unacceptable risk rejection'), re-invoke with `policy_rejected=true` so the user sees the actionable next-step (tenant admin approval) rather than a silent failure. Expr `+board:<name>` makes or re-holds a live board that only this session can hold; the result gives its link and the rules for answering on it. A board doesn't become the output while you hold another route."
	tools["detach"].Handler = a.toolDetach
	tools["fetch_queue"].Handler = a.toolFetchQueue
	adaptercore.ServeTools(srv, tools)
	srv.AddTool(&mcp.Tool{
		Name:        "codex_forward",
		Description: "Inspect the configured Codex delivery transport and pinned conversation. Supplied endpoint/thread must match the current configuration; this tool cannot rebind a live topic to another conversation.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"app_server_ws": map[string]any{"type": "string"},
				"thread_id":     map[string]any{"type": "string"},
			},
		},
	}, a.toolCodexForward)
}

func (a *adapter) toolAttach(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	cwd := os.Getenv("C3_CODEX_CWD")
	if cwd == "" {
		cwd, _ = os.Getwd()
	}
	return a.AttachTool(cwd, func(bare bool) (*ipc.Conn, error) {
		return a.awaitIdentitySettled(ctx, bare)
	}, func() string {
		if codexForwardingAllowed() && a.codexForwardConfig().ThreadID == "" {
			return errCodexIdentityUnpinned.Error()
		}
		return ""
	})(ctx, req)
}

// toolDetach is the detach tool.
func (a *adapter) toolDetach(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return a.DetachTool(func() { a.applyReleaseLocked(nil, nil) })(ctx, req)
}

func (a *adapter) toolFetchQueue(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return a.FetchTool(a.fetchQueue)(ctx, req)
}

// fetchQueue keeps live delivery out while a fetch takes messages.
func (a *adapter) fetchQueue(ctx context.Context, fq ipc.FetchQueueReq) (string, error) {
	if fq.Ack {
		a.deliveryMu.Lock()
		defer a.deliveryMu.Unlock()
		if ctx.Err() != nil {
			return "", errors.New("canceled")
		}
	}
	text, err := a.FetchText(ctx, fq)
	if errors.Is(err, adaptercore.ErrMaybeTaken) {
		a.stopUncertainFetch()
		return "", fmt.Errorf("%w; live delivery paused until restart because fetch outcome is unknown", err)
	}
	return text, err
}

func (a *adapter) stopUncertainFetch() {
	a.deliveryStateMu.Lock()
	defer a.deliveryStateMu.Unlock()
	a.deliveryUncertain = true
	go a.publishCodexRenderRoute()
	a.latchForwardBlocked("destructive fetch outcome unknown; live delivery paused until restart")
}

// onTaken keeps the messages that a fetch takes from being submitted as well.
func (a *adapter) onTaken(recordIDs []string, remaining int) {
	a.deliveryStateMu.Lock()
	defer a.deliveryStateMu.Unlock()
	mixed := false
	for state := range a.forwards {
		n := 0
		for _, id := range state.ids {
			if slices.Contains(recordIDs, id) {
				n++
			}
		}
		if n > 0 {
			state.obsolete = true
		}
		if n > 0 && n < len(state.ids) {
			mixed = true
		}
	}
	// A plugin-processed merged payload cannot safely be split here.
	// Keep its surviving durable sources for pull instead of resubmitting
	// the already fetched portion.
	if mixed {
		a.latchForwardBlocked("part of a merged batch was fetched; fetch_queue to read the remaining sources")
	}
	if remaining == 0 {
		a.clearForwardBlocked()
	}
}

func (a *adapter) toolCodexForward(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args, err := adaptercore.DecodeArgs(req.Params.Arguments)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	if !codexForwardingAllowed() {
		return adaptercore.ErrorResult(
			"codex_forward refused: requires C3_CODEX_REMOTE_BRIDGE=1 (set by the codex launcher) or C3_CODEX_ALLOW_MANUAL_FORWARD=1 (debug). Split-brain guard."), nil
	}
	cfg := a.codexForwardConfig()
	if ws, _ := args["app_server_ws"].(string); ws != "" && ws != cfg.WSURL {
		return adaptercore.ErrorResult("requested endpoint differs from the configured session; restart with the intended C3 configuration"), nil
	}
	if thread, _ := args["thread_id"].(string); thread != "" && thread != cfg.ThreadID {
		return adaptercore.ErrorResult("requested thread differs from this adapter's pinned conversation"), nil
	}
	transport := "websocket"
	if cfg.QueueBin != "" {
		transport = "native queue"
	} else if cfg.WSURL == "" {
		return adaptercore.ErrorResult("no delivery endpoint configured"), nil
	}
	a.deliveryStateMu.Lock()
	if a.queueUnsupported {
		transport = "pull-only (thread/queue/add unsupported)"
	}
	if a.deliveryUncertain {
		transport = "pull-only (fetch outcome unknown; restart required)"
	}
	a.deliveryStateMu.Unlock()
	if cfg.ThreadID == "" {
		transport = "pull-only (conversation identity unresolved)"
	}
	return adaptercore.TextResult(fmt.Sprintf("C3 delivery: %s; thread=%s; topic=%s; recovery_notice_sent=%t", transport, cfg.ThreadID, a.CurrentTopicName(), a.recoveryNoticeSent.Load())), nil
}
