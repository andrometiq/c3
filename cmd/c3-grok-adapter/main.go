// c3-grok-adapter is the Grok Build MCP server that bridges Grok's MCP stdio
// protocol to the C3 broker over $XDG_RUNTIME_DIR/c3.sock.
//
// Live Telegram inject REQUIRES Grok leader mode ([cli] use_leader = true).
// On broker inbound the adapter registers as a leader ACP client and issues
// session/prompt against the TUI's session id (see docs/GROK-INJECT.md).
//
// Outbound tools (attach, reply, …) are broker-forwarded like the Claude/Grok
// adapters. Grok parity on the tool surface; detach included.
//
// MCP wire layer: github.com/modelcontextprotocol/go-sdk.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mode"
)

const (
	// adapterName MUST match the MCP server key in the Grok plugin
	// (.mcp.json / config.toml mcp_servers.c3).
	adapterName    = "c3"
	adapterVersion = "0.1.0"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "c3-grok-adapter: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	// Persistent adapter log at $XDG_STATE_HOME/c3/adapter.log. The Grok MCP
	// host owns (and may discard) our stderr, and several failure-path
	// contracts below promise adapter.log recoverability (the broker-down
	// advisory body, the recovery nudge-fail line) — this tee is what
	// makes those hold.
	adaptercore.OpenLog("c3-grok-adapter", "adapter.log", " cli=grok")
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
	go a.dispatched.CancelIfSilent(ctx, cancel, "Grok")
	// Resume auto-attach: register stable session id + re-claim last topic.
	// Prepare synchronously so the MCP server cannot expose attach while
	// RecoverStarted still says there is no identity question.
	a.trySessionRecover(ctx)

	err := srv.Run(ctx, a.transport)
	// Process exit is NOT a detach — deliberately NO OpRelease here (or in the
	// signal handler). The broker treats OpRelease as an explicit user detach:
	// handleRelease releases the claim AND tombstones the session attachment so
	// a later resume of the same session stays unattached (its doc-comment says
	// the process-exit path must NOT call it). Sending it on every exit made the
	// resume-recovery feature self-defeating — each quit-without-detach wiped
	// the recorded attachment — and, via the single-live-session sid fallback in
	// resolveGrokSessionID, an abandoned adapter spawn's idle-watchdog exit could
	// tombstone a LIVE session's mapping. Claude/codex parity: OpRelease is sent
	// only by the explicit `detach` tool; the broker's conn-drop + PID-liveness
	// reaping releases dead holders on its own.
	if a.leader != nil {
		a.leader.Close()
	}
	return adaptercore.Ended(err)
}

type adapter struct {
	adaptercore.Session

	// transport wraps the stdio transport to expose Notify for the
	// `notifications/message` log frame the SDK's Log API would normally
	// emit but with our own shape (no level filtering).
	transport *adaptercore.NotifyTransport

	// dispatched is set the first time the SDK routes a method through the
	// receiving middleware — i.e. Grok has sent at least one MCP frame.
	dispatched adaptercore.HostHeard

	// forwardCh feeds the SINGLE serial Grok-forward goroutine (grokForwardLoop,
	// started in newAdapter), so messages reach the TUI in queue order.
	forwardCh chan grokForwardReq

	// recoveryNoticeSent holds back further notices that a message could not be
	// shown, until fetch_queue has emptied the queue.
	recoveryNoticeSent atomic.Bool

	// forwardEpoch is bumped by onTaken whenever fetch_queue empties the
	// queue. Each grokForwardReq captures the epoch at ENQUEUE time (handleInbound);
	// the loop skips any non-event req from an older epoch: that drain delivered its
	// content to the agent, so injecting it would duplicate it.
	forwardEpoch atomic.Uint64

	// leader is the long-lived Grok leader ACP client used for live inject.
	// REQUIRED — without leader mode, inbound stays in the durable queue.
	leader *leaderClient

	// Session-resume recover (OpRecoverSession).
	runCtx context.Context
}

// grokForwardReq is one inbound queued for the serial Grok-forward goroutine.
// conn is captured at ENQUEUE time (handleInbound) — not resolved at completion —
// so a broker reconnect+reattach during the up-to-15s forward can't make the ack
// land on a route this stub no longer holds (M2 hazard b). epoch is likewise
// captured at enqueue time (see forwardEpoch).
type grokForwardReq struct {
	inbound   c3types.Inbound
	originTag string
	covered   int
	token     string
	conn      *ipc.Conn
	epoch     uint64
}

func newAdapter() *adapter {
	cwd, _ := os.Getwd()
	if v := os.Getenv("C3_GROK_CWD"); v != "" {
		cwd = v
	}
	a := &adapter{
		Session:   adaptercore.NewSession("grok"),
		forwardCh: make(chan grokForwardReq, 256),
		leader: &leaderClient{
			sessionID: resolveGrokSessionID(),
			cwd:       cwd,
			sockPath:  leaderSocketPath(),
		},
	}
	a.OnTaken = a.onTaken
	// Single serial inject consumer — order-preserving acks (M2).
	go a.grokForwardLoop()
	return a
}

func (a *adapter) hello() error {
	cwd := os.Getenv("C3_GROK_CWD")
	if cwd == "" {
		cwd, _ = os.Getwd()
	}
	return a.Hello(ipc.HelloMsg{
		CLI: "grok", PID: os.Getpid(), CWD: cwd,
		Capabilities: []string{"leader-inject", "fetch_queue"},
	})
}

func (a *adapter) brokerReader(ctx context.Context) {
	a.ReadBroker(ctx, func(_ *ipc.Conn, op ipc.Op, raw []byte) bool {
		switch op {
		case ipc.OpInbound:
			a.handleInbound(raw)
		default:
			return false
		}
		return true
	}, a.recoverBroker)
}

func (a *adapter) recoverBroker(ctx context.Context) bool {
	reconnect := func() error { return a.Reconnect(a.hello) }
	if !a.KeepReconnecting(ctx, reconnect, a.transport.ShowBrokerDown) {
		return false
	}
	a.refireRecoverOnReconnect(ctx)
	return true
}

// handleInbound enqueues the inbound for serial leader inject (session/prompt).
// On success the inject loop acks OpInboundDelivered so the broker consumes the
// durable queue line. On failure the message stays queued for fetch_queue recovery.
func (a *adapter) handleInbound(raw []byte) {
	var msg ipc.InboundMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		return
	}
	req := grokForwardReq{
		inbound: msg.Inbound, covered: msg.Covered, token: msg.DeliveryToken,
		originTag: a.OriginTag(&msg.Inbound), conn: a.CurrentConn(), epoch: a.forwardEpoch.Load(),
	}
	select {
	case a.forwardCh <- req:
	default:
		log.Printf("grok inject queue full — skipping live inject for inbound id=%d (fetch_queue recovery)", msg.Inbound.MessageID)
		a.noteForwardFailure("inject queue full")
	}
}

// eventInjectBudget bounds the WHOLE inject attempt (retries included) for a
// best-effort channel event. Events ride the same single serial consumer as
// durable messages, so waiting out a long agent turn on a never-acked event
// would head-of-line-block real durable traffic behind a busy TUI. An event
// that can't land inside this budget is dropped — by design it has no durable
// copy broker-side (worker.go forces Covered=0 and never queues events), so
// there is nothing to recover.
const eventInjectBudget = 10 * time.Second

// grokForwardLoop is the SINGLE consumer of forwardCh. It injects each inbound
// as a Grok turn via the leader ACP client (session/prompt), strictly in enqueue
// order, and is the ONLY path that sends OpInboundDelivered.
//
// Mid-turn: Inject drains the previous turn first, then session/prompt so a
// Telegram follow-up becomes the NEXT user message after the agent is free.
// A definite busy JSON-RPC error (TUI-originated turn we did not start) retries
// until the session is idle. A message that fails stays queued; the ack of a later
// one can't touch it, because the broker removes exactly what the acked push covered.
func (a *adapter) grokForwardLoop() {
	for req := range a.forwardCh {
		// Events (poll_result/reaction/callback/system) are not durable queue
		// lines — inject best-effort under a short budget, never ack a consume.
		// Rendered with the event-aware formatter: formatInboundTurnText reads
		// only Text/Attachments (both empty on an event), so routing events
		// through it injected the literal "(empty Telegram message)" and
		// discarded the entire payload (poll tally / reaction diff / callback
		// data). Events skip the epoch check too: they were never queued, so a
		// drain neither delivers nor consumes them.
		if req.inbound.IsEvent() {
			if a.leader != nil {
				text := req.originTag + formatEventTurnText(&req.inbound)
				evCtx, cancel := context.WithTimeout(a.baseCtx(), eventInjectBudget)
				if err := a.injectWithRetry(evCtx, text, req.inbound.MessageID); err != nil {
					log.Printf("grok event inject dropped kind=%s id=%d: %v (best-effort — events are never queued broker-side)",
						req.inbound.Kind, req.inbound.MessageID, err)
				}
				cancel()
			}
			continue
		}

		if req.epoch != a.forwardEpoch.Load() {
			// Enqueued before fetch_queue emptied the queue: that drain delivered
			// its content to the agent. Injecting it would duplicate it.
			log.Printf("grok forward skip inbound id=%d: stale epoch (queue re-synced by fetch_queue drain)", req.inbound.MessageID)
			continue
		}

		text := req.originTag + formatInboundTurnText(&req.inbound)
		err := a.injectWithRetry(a.baseCtx(), text, req.inbound.MessageID)
		if err != nil {
			if errors.Is(err, errInjectUncertain) {
				// Landed-but-unconfirmed is NOT a plain failure: the prompt was
				// written and may have reached the agent (see the Inject
				// contract). Still never ack — held-as-backlog / a later
				// fetch_queue double-delivery is the accepted safe direction;
				// consuming a possibly-undelivered line is not.
				log.Printf("grok leader inject UNCERTAIN for inbound id=%d: %v — prompt may have landed; NOT acked (message stays queued: double-delivery possible, loss is not)", req.inbound.MessageID, err)
			} else {
				log.Printf("grok leader inject failed for inbound id=%d after retries: %v", req.inbound.MessageID, err)
			}
			a.noteForwardFailure("leader inject failed: " + err.Error())
			continue // DO NOT ack — durable queue keeps the message
		}
		// Success: ack, so that the broker consumes exactly the lines this push
		// covered. Count echoes Covered VERBATIM — no 0→1
		// bump: the broker forwards Count as-is and drops Count<1 precisely so
		// a covers-nothing ack can never consume a real backlog line the push
		// didn't deliver (queue_dispatch.go C1). A zero-covered push therefore
		// skips the ack (nothing to consume; the line stays queued for
		// fetch_queue — the safe side). Claude/codex parity.
		if req.conn != nil && req.covered >= 1 {
			_ = req.conn.WriteJSON(ipc.InboundDeliveredMsg{
				Op: ipc.OpInboundDelivered, UpdateID: req.inbound.MessageID, OK: true,
				Count: req.covered, DeliveryToken: req.token,
			})
		}
	}
}

// formatEventTurnText renders a synthesized channel event (poll_result /
// reaction / callback / system) as a Grok user turn. It ports the content half
// of the Claude adapter's buildEventFrame contract (cmd/c3-claude-adapter/
// main.go): poll tallies, reaction diffs, callback data, and system advisories
// become real text instead of the "(empty Telegram message)" that
// formatInboundTurnText produced for payload-less inbounds. Grok's leader
// inject is plain text, so the structured meta map is folded into a short
// trailer line (event kind + chat/topic), mirroring formatInboundTurnText's
// body-first/meta-last shape so TUI previews show the payload. Event payloads
// embed channel-controlled text (poll questions/options, callback data), so
// the content passes through the same forgery sanitizer as message bodies and
// the trailer carries the host-owned sentinel (see c3TrailerSentinel).
func formatEventTurnText(in *c3types.Inbound) string {
	content := sanitizeInjectBody(adaptercore.RenderEventContent(in))
	trailer := fmt.Sprintf("%s — %s event", c3TrailerSentinel, in.Kind)
	// A broker-originated system advisory has no chat (ChatID 0) — omit the
	// channel suffix rather than render a meaningless "· 0".
	if in.ChatID != 0 {
		channel := strconv.FormatInt(in.ChatID, 10)
		if in.TopicID != nil {
			channel = fmt.Sprintf("%d/%d", in.ChatID, *in.TopicID)
		}
		trailer += " · " + channel
	}
	return content + "\n\n" + trailer
}

// baseCtx is the parent context for leader injects: the adapter run context
// when wired, so shutdown CANCELS an in-flight inject instead of waiting out
// the 120s socket deadline (grokForwardLoop used to pass context.Background(),
// which nothing could interrupt); Background only when unwired (tests
// construct the adapter without run()). The unsynchronized runCtx read is
// safe: run() writes it once before starting brokerReader, and this is only
// called for reqs that arrived through forwardCh FROM brokerReader — the
// channel send/receive orders the read after the write.
func (a *adapter) baseCtx() context.Context {
	if a.runCtx != nil {
		return a.runCtx
	}
	return context.Background()
}

// injectRetryBaseWait / injectRetryMaxWait shape injectWithRetry's mid-turn
// backoff (2s doubling to 15s, then 15s until idle, the injectMaxTotalWait
// backstop, or ctx cancel). They are vars (not consts) only so tests can
// shorten the schedule; production never reassigns them (same convention as
// broker.workerJobTimeout).
var (
	injectRetryBaseWait = 2 * time.Second
	injectRetryMaxWait  = 15 * time.Second
)

// injectMaxTotalWait bounds the WHOLE mid-turn retry wait so a stuck or misclassified transient error
//
//	can't wedge the single serial consumer forever. Generous — longer than any realistic Grok turn — so
//	a genuine long turn still lands; on exceed we return the error, and grokForwardLoop
//	notes it (recoverable via fetch_queue), never an infinite loop. Var so tests can shorten it.
var injectMaxTotalWait = 10 * time.Minute

// injectWithRetry retries session/prompt when Grok is mid-turn. Transient
// errors (turn in flight / busy) wait until the session is idle — a working
// turn often lasts longer than a fixed attempt budget, and giving up left
// Telegram follow-ups stuck in the durable queue instead of becoming the next
// user message. Other errors fail fast, including errInjectUncertain, which
// must NEVER be retried: the prompt may already have landed, so a retry could
// double-deliver into the TUI (see the Inject contract in leader.go).
// injectMaxTotalWait is the backstop: a stuck or misclassified transient error
// returns instead of retrying forever (the single serial consumer would wedge).
func (a *adapter) injectWithRetry(ctx context.Context, text string, msgID int64) error {
	if a.leader == nil {
		return errLeaderUnavailable
	}
	var last error
	wait := injectRetryBaseWait
	start := time.Now()
	// Unbounded attempts are intentional — a real long turn may outlast any
	// attempt budget — but the wall-clock backstop below guarantees return.
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		last = a.leader.Inject(ctx, text)
		if last == nil {
			if attempt > 1 {
				log.Printf("grok inject id=%d succeeded on attempt %d", msgID, attempt)
			}
			return nil
		}
		if !isTransientInjectErr(last) {
			return last
		}
		if time.Since(start)+wait >= injectMaxTotalWait {
			log.Printf("grok inject id=%d giving up after mid-turn retries: %v", msgID, last)
			return last
		}
		log.Printf("grok inject id=%d attempt %d: %v — retry in %v (mid-turn/busy)", msgID, attempt, last, wait)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		if wait < injectRetryMaxWait {
			wait *= 2
			if wait > injectRetryMaxWait {
				wait = injectRetryMaxWait
			}
		}
	}
}

func isTransientInjectErr(err error) bool {
	if err == nil {
		return false
	}
	// An UNCERTAIN inject may already have landed — retrying could
	// double-deliver into the TUI, so it is never transient (the durable
	// queue keeps the message instead).
	if errors.Is(err, errInjectUncertain) {
		return false
	}
	s := strings.ToLower(err.Error())
	// Grok host phrases for "can't start a new turn yet".
	for _, p := range []string{
		"turninflight",
		"turn in flight",
		"already running",
		"turn has not finished",
		"in progress",
		"busy",
		"try again",
		"not finished",
	} {
		if strings.Contains(s, p) {
			return true
		}
	}
	return false
}

// noteForwardFailure tells the agent, once until the queue has been drained, that
// a message could not be shown — a forward FAILURE (grokForwardLoop) or a forwardCh
// buffer-full DROP (handleInbound) — and waits for fetch_queue. The notice is
// best-effort; the content is durably queued regardless, so a Notify failure is
// logged, not fatal.
func (a *adapter) noteForwardFailure(reason string) {
	if !a.recoveryNoticeSent.CompareAndSwap(false, true) {
		return
	}
	if a.transport == nil {
		return
	}
	// Name the topic (§5) so a stale/wrong nudge is human-distinguishable.
	target := "pending Telegram messages"
	if route := a.CurrentTopicName(); route != "" {
		target = fmt.Sprintf("pending Telegram messages for topic %q", route)
	}
	if err := a.transport.Notify(context.Background(), "notifications/message", map[string]any{
		"data": "c3: live Telegram inject interrupted (" + reason + ") — call `fetch_queue` to read " + target + ". C3 Grok requires leader mode (`[cli] use_leader = true`).",
	}); err != nil {
		log.Printf("grok recovery nudge FAIL (%s): %v — content durably queued; call fetch_queue to drain", reason, err)
	}
}

// onTaken follows a fetch_queue(ack=true). If it left nothing queued, what still
// waits in forwardCh has reached the agent by it, and the next failure is worth a
// notice again.
func (a *adapter) onTaken(_ []string, remaining int) {
	if remaining == 0 {
		a.forwardEpoch.Add(1)
		a.recoveryNoticeSent.Store(false)
	}
}

// ─── MCP server wiring (modelcontextprotocol/go-sdk) ────────────────────────

// buildMCPServer constructs the SDK-backed MCP server with Grok-specific
// initialize fields, registers all tools, and installs the receiving
// middleware that disarms the idle-startup watchdog on first frame.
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
	leaderNote := "\n\nGrok C3 REQUIRES leader mode for live Telegram inject: set `[cli] use_leader = true` in ~/.grok/config.toml (or launch with `--leader`). Without a leader socket, inbound messages stay in the durable queue — call `fetch_queue` to drain them."
	sid := resolveGrokSessionID()
	if sid != "" {
		leaderNote += fmt.Sprintf(" Bound session id: %s.", sid)
	} else {
		leaderNote += " No session id resolved yet (C3_GROK_SESSION_ID / active_sessions.json); live inject will fail until the TUI session is visible."
	}
	var head string
	switch {
	case a.HelloAck.NoConfig:
		head = adaptercore.NotSetUp("Grok")
	case a.HelloAck.NoMapping:
		cwd := os.Getenv("C3_GROK_CWD")
		if cwd == "" {
			cwd, _ = os.Getwd()
		}
		head = adaptercore.NoSavedTopic(cwd)
	default:
		head = "C3 connected. Use `attach` to claim a Telegram topic, `reply` to send to Telegram. Live inbound is injected as a normal user turn via the Grok leader (session/prompt). Use `fetch_queue` only for backlog recovery."
	}
	return mode.FormatRule + "\n\n" + head + leaderNote + mode.Combined(a.Capabilities())
}

func (a *adapter) registerTools(srv *mcp.Server) {
	adaptercore.ServeTools(srv, a.Tools(a.toolAttach))
}

func (a *adapter) toolAttach(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	cwd := os.Getenv("C3_GROK_CWD")
	if cwd == "" {
		cwd, _ = os.Getwd()
	}
	return a.AttachTool(cwd, func(bare bool) (*ipc.Conn, error) {
		// Bind stable session id before attach so broker records session attachment
		// for silent resume, and inject targets the right Grok session.
		a.bindSessionIDForAttach(cwd)
		return a.ensureStableSessionRegistered(ctx, bare)
	}, nil)(ctx, req)
}
