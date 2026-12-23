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
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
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
	// adapterName MUST match the MCP server key in the Grok plugin
	// (.mcp.json / config.toml mcp_servers.c3).
	adapterName    = "c3"
	adapterVersion = "0.1.0"

	idleStartupTimeout = 60 * time.Second // mirror cmd/c3-claude-adapter behavior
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
	// advisory body, the forwardBlocked nudge-fail line) — this tee is what
	// makes those hold. Same content policy as the broker (DEBUGGING.md):
	// metadata only on success, content on failure. Mirrors the Claude
	// adapter's setupAdapterLog.
	if path, err := setupAdapterLog(); err == nil {
		fmt.Fprintf(os.Stderr, "c3-grok-adapter: log file %s\n", path)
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

// installSignalHandlers cancels ctx on SIGTERM/SIGINT/SIGHUP so run() logs the
// exit reason (Claude-adapter parity). It deliberately does NOT send OpRelease:
// a signal is a process exit, not a user detach — see the comment in run().
// The broker's conn-drop + PID-liveness path reaps this holder's claims.
func installSignalHandlers(cancel context.CancelFunc) {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, append([]os.Signal{syscall.SIGTERM, syscall.SIGINT}, osutil.ReloadSignals()...)...)
	go func() {
		sig := <-ch
		log.Printf("adapter: received signal=%v pid=%d", sig, os.Getpid())
		cancel()
	}()
}

// setupAdapterLog opens $XDG_STATE_HOME/c3/adapter.log (append, 0600) and tees
// stdlib log there + stderr. Same file as the Claude adapter (one shared
// adapter log); the started line carries cli=grok so interleaved lines stay
// attributable.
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
	log.Printf("adapter: started pid=%d cli=grok", os.Getpid())
	return path, nil
}

// idleStartupWatchdog cancels ctx if Grok never sends an MCP frame within
// idleStartupTimeout. Grok's MCP host may abandon a spawned adapter
// without driving stdin (similar to Claude Code on `--resume`); the
// watchdog lets us exit cleanly rather than hold a broker conn forever.
func (a *adapter) idleStartupWatchdog(ctx context.Context, cancel context.CancelFunc) {
	timer := time.NewTimer(idleStartupTimeout)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return
	case <-timer.C:
		if !a.dispatched.Load() {
			log.Printf("adapter: idle-startup timeout pid=%d (no MCP frame in %v) — exiting so Grok can respawn",
				os.Getpid(), idleStartupTimeout)
			cancel()
		}
	}
}

type adapter struct {
	adaptercore.Session

	initGuidanceChannel string // the channel whose guidance the instructions carry

	// transport wraps the stdio transport to expose Notify for the
	// `notifications/message` log frame the SDK's Log API would normally
	// emit but with our own shape (no level filtering).
	transport *logNotifyTransport

	// dispatched is set the first time the SDK routes a method through the
	// receiving middleware — i.e. Grok has sent at least one MCP frame.
	dispatched atomic.Bool

	// forwardCh feeds the SINGLE serial Grok-forward goroutine (grokForwardLoop,
	// started in newAdapter). Enqueueing here instead of spawning a goroutine per
	// inbound is the M2 loss fix: the broker's OpInboundDelivered consume is
	// count-off-HEAD (worker.go handleConsume → Queue.Consume(n); MessageID only
	// logged), so an ack is only safe when acks arrive in queue order, head-first,
	// and never while an earlier message is undelivered. Serial processing gives
	// in-order; the forwardBlocked latch gives never-ack-past-a-gap.
	forwardCh chan grokForwardReq

	// forwardBlocked latches true the instant an undelivered gap opens at/near the
	// queue head — a leader inject FAILURE in grokForwardLoop OR a forwardCh
	// buffer-full DROP in handleInbound. While set, the loop stops acking so no
	// later count-off-head ack can Consume an undelivered head message. It is NOT
	// process-lifetime: a full fetch_queue(ack=true) drain (Remaining==0) re-syncs
	// the queue head and clearForwardBlocked re-arms per-message acking. The old
	// never-cleared latch froze acks forever after ONE inject hiccup, so every
	// later live-handled message stayed queued and re-delivered to the next
	// session (2026-07-10 double-delivery incident, task #43).
	forwardBlocked atomic.Bool

	// forwardEpoch is bumped by clearForwardBlocked on every full-drain re-sync.
	// Each grokForwardReq captures the epoch at ENQUEUE time (handleInbound); the
	// loop skips — no inject, no ack — any non-event req from an older epoch: its
	// durable queue line was already consumed AND delivered to the agent by the
	// very fetch_queue drain that bumped the epoch, so re-injecting would
	// duplicate content and acking would Consume a NEWER post-drain line off the
	// head (silent loss). The loop re-checks the epoch at ACK time too, closing
	// the window where a drain completes while an inject is in flight.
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
// captured at enqueue time; a full-drain re-sync (clearForwardBlocked) bumps the
// adapter's forwardEpoch, marking every earlier req stale — its queue line was
// consumed + delivered by that drain, so the loop must neither re-inject nor ack
// it (see forwardEpoch).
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
	if !a.KeepReconnecting(ctx, reconnect, a.warnBrokerDown) {
		return false
	}
	a.refireRecoverOnReconnect(ctx)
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
		log.Printf("grok inject queue full — skipping live inject for inbound id=%d; latching forwardBlocked (fetch_queue recovery)", msg.Inbound.MessageID)
		a.latchForwardBlocked("inject queue full")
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
// until the session is idle. The forwardBlocked latch fires only after a
// non-retryable failure, and holds until a full fetch_queue(ack=true) drain
// re-syncs the queue head (clearForwardBlocked) — NOT for the process lifetime,
// which froze acks forever after one hiccup (task #43).
//
// M2: count-off-HEAD acks require serial, head-first delivery and never-ack-past-gap.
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
			// Enqueued before a full-drain re-sync (clearForwardBlocked): the
			// fetch_queue drain already consumed this message's queue line AND
			// delivered its content to the agent. Re-injecting would duplicate
			// the content into the TUI; acking would Consume a NEWER post-drain
			// line off the head (silent loss). Skip entirely — held-not-lost.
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
			a.latchForwardBlocked("leader inject failed: " + err.Error())
			continue // DO NOT ack — durable queue keeps the message
		}
		if a.forwardBlocked.Load() || req.epoch != a.forwardEpoch.Load() {
			// Delivered live, but either an earlier gap is still undelivered
			// (forwardBlocked) or a full drain re-synced the head while this
			// inject was in flight (epoch re-check) — an ack now would Consume
			// a line this inject did not deliver. Skip: the message stays
			// queued / was already drained — a benign duplicate, never loss.
			continue
		}
		// Success AND head-synced: safe to ack so the broker Consumes exactly
		// the lines this push covered. Count echoes Covered VERBATIM — no 0→1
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
//	a genuine long turn still lands; on exceed we return the error, and grokForwardLoop latches
//	forwardBlocked (recoverable via fetch_queue), never an infinite loop. Var so tests can shorten it.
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

// latchForwardBlocked marks the Grok forward path blocked when an undelivered
// gap opens at the queue head — either a forward FAILURE (grokForwardLoop) or a
// forwardCh buffer-full DROP (handleInbound). It is idempotent and
// concurrency-safe: both callers race through CompareAndSwap, and only the
// goroutine that wins the false→true transition proceeds. While latched,
// grokForwardLoop stops acking so no later count-off-head ack consumes the
// undelivered head message (the loss vector this closes). The latch holds until
// a full fetch_queue(ack=true) drain re-syncs the queue head — the exact action
// the nudge below prompts — at which point clearForwardBlocked re-arms acking.
//
// On the transition it fires exactly ONE fetch_queue recovery nudge so the agent
// drains the durable backlog even in bridge mode — where the steady-state nudge in
// handleInbound is intentionally suppressed (it would race the forward's ack). This
// restores the "fetch_queue as source of truth" fallback the design assumes without
// waiting for a session restart. The nudge is best-effort; the content is durably
// queued regardless, so a Notify failure is logged, not fatal.
func (a *adapter) latchForwardBlocked(reason string) {
	if !a.forwardBlocked.CompareAndSwap(false, true) {
		return // already latched this session — the one-shot nudge already fired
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
		log.Printf("grok forwardBlocked recovery nudge FAIL (%s): %v — content durably queued; call fetch_queue to drain", reason, err)
	}
}

// clearForwardBlocked re-arms per-message acking after the durable queue has
// been FULLY re-synced: a fetch_queue(ack=true) that left Remaining==0 consumed
// every queued line and delivered its content to the agent, so no undelivered
// gap can sit at/near the head anymore. This is the un-latch half of
// latchForwardBlocked — without it, ONE inject failure froze acking for the
// process lifetime, so every later message the session handled live stayed
// queued and re-delivered wholesale to the next session that claimed the topic
// (the 2026-07-10 double-delivery incident, task #43).
//
// The epoch bump invalidates reqs still sitting in forwardCh from before the
// drain: their lines were consumed + delivered by that very drain, so the loop
// must neither re-inject them (duplicate) nor ack them (the ack would Consume a
// NEWER post-drain line off the head — loss). Bump-then-clear ordering matters:
// an enqueue or in-flight inject racing the two writes degrades to
// held-as-backlog (skipped / unacked), never to an over-consume.
//
// Called on EVERY full ack-drain, latched or not — the epoch bump also narrows
// the pre-existing fetch-vs-forward race where a drain lands while a healthy
// forward is mid-inject.
func (a *adapter) clearForwardBlocked() {
	a.forwardEpoch.Add(1)
	if a.forwardBlocked.CompareAndSwap(true, false) {
		log.Printf("grok forwardBlocked cleared: durable queue fully drained (fetch_queue ack=true, remaining=0) — live inject acks re-enabled")
	}
}

// ─── MCP server wiring (modelcontextprotocol/go-sdk) ────────────────────────

// buildMCPServer constructs the SDK-backed MCP server with Grok-specific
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
		head = "C3 not yet configured. Run `c3-broker setup` from a shell to provide your Telegram bot token, DM chat id, and at least one group chat id, then restart this Grok session."
	case a.HelloAck.NoMapping:
		cwd := os.Getenv("C3_GROK_CWD")
		if cwd == "" {
			cwd, _ = os.Getwd()
		}
		head = fmt.Sprintf("No saved C3 topic for this session (cwd %q). Call `attach` with no argument for a picker: list it for the user (never guess), then `attach` with the chosen `topic_id` or `name`. Or `attach(name=\"<name>\")`.", cwd)
	default:
		head = "C3 connected. Use `attach` to claim a Telegram topic, `reply` to send to Telegram. Live inbound is injected as a normal user turn via the Grok leader (session/prompt). Use `fetch_queue` only for backlog recovery."
	}
	return mode.FormatRule + "\n\n" + head + leaderNote + mode.Combined(a.Capabilities())
}

// registerTools adds all adapter tools to srv (user-facing tools + the
// `grok_forward` debug tool).
func (a *adapter) registerTools(srv *mcp.Server) {
	caps := a.Capabilities()
	tools := []struct {
		tool    *mcp.Tool
		handler mcp.ToolHandler
	}{
		{
			tool: &mcp.Tool{
				Name:        "attach",
				Description: "Attach this session to a Telegram topic. Empty = silently re-attach this session's own topic, or (first time) show a picker. Prefix a target with `+` (e.g. expr `+web`, `+c3`) to ADD it to your held routes and make it the output route, instead of switching (the default). Structured: `add=true`. `target='dm'` for DM. `name='X'` for a topic name. `topic_id=N` to claim a known thread. `create=true` to confirm creation. `steal=true` only after user-confirmed force_steal. Expr `+board:<name>` makes or re-holds a live board that only this session can hold; the result gives its link and the rules for answering on it. A board doesn't become the output while you hold another route.",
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
		// NOTE: `send_typing` is intentionally NOT registered as an agent tool
		// (P5 / spec R3). The typing indicator is relayed PROGRAMMATICALLY by
		// the broker's per-route RouteWorker (a ticker armed on inbound delivery
		// once the session is in Telegram mode), never by an LLM tool call. The
		// broker dispatch still HANDLES a `send_typing` op (legacy-in-flight
		// callers + the validate_topic piggyback) and the channel keeps its
		// SendTyping method — only the agent-facing tool is gone.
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
				Description: "Force-close a poll you sent and read its final aggregate tally (counts per option + total voters). Pass the `message_id` returned when you sent the poll. Aggregate results also arrive automatically as a message when a poll closes; stop_poll is the deterministic early read.",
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

func (a *adapter) toolAttach(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args, err := adaptercore.DecodeArgs(req.Params.Arguments)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	cwd := os.Getenv("C3_GROK_CWD")
	if cwd == "" {
		cwd, _ = os.Getwd()
	}
	// Bind stable session id before attach so broker records session attachment
	// for silent resume, and inject targets the right Grok session.
	a.bindSessionIDForAttach(cwd)
	attachReq := adaptercore.ParseAttachArgs(args, cwd)
	conn, err := a.ensureStableSessionRegistered(ctx, adaptercore.IsBareAttachReq(attachReq))
	if err != nil {
		if errors.Is(err, adaptercore.ErrIdentityUnsettled) {
			return adaptercore.ErrorResult(err.Error()), nil
		}
		return adaptercore.ErrorResult("canceled"), nil
	}

	attached, failed := a.Attach(ctx, conn, attachReq, nil)
	if failed != nil {
		return failed, nil
	}
	// A board is never shown as the title.
	if attached.OK && attached.Channel != channel.BoardChannelName {
		// Track the resolved topic name for the fetch_queue nudges (§5).
		// Side-effect surface: OSC-0 title-bar escape to stderr
		// for the currently-attached topic, so the terminal tab
		// names the topic this session is bound to.
		// Cross-CLI parity with the Claude adapter; same gates
		// (tty + C3_NO_TERMINAL_TITLE). See internal/termtitle.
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
		return adaptercore.ErrorResult("broker reconnecting — retry topics in a moment"), nil
	}
	if err := conn.WriteJSON(ipc.ListTopicsReq{Op: ipc.OpListTopics}); err != nil {
		a.PendingMu.Lock()
		delete(a.Pending, "topics_list")
		a.PendingMu.Unlock()
		return adaptercore.ErrorResult("broker write: " + err.Error()), nil
	}
	select {
	case <-ctx.Done():
		return adaptercore.ErrorResult("canceled"), nil
	case res := <-ch:
		list, _ := res.Result["_topics_list"].(ipc.TopicsListMsg)
		return adaptercore.TextResult(ipc.FormatTopics(&list)), nil
	}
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
	fq.Limit, fq.All = mcptools.ParseFetchLimit(args["limit"])

	ch := make(chan ipc.FetchQueueResp, 1)
	a.FetchMu.Lock()
	a.Fetches[fq.ID] = ch
	a.FetchMu.Unlock()
	defer func() { a.FetchMu.Lock(); delete(a.Fetches, fq.ID); a.FetchMu.Unlock() }()

	conn := a.CurrentConn()
	if conn == nil {
		return adaptercore.ErrorResult("broker reconnecting — retry fetch_queue in a moment"), nil
	}
	if err := conn.WriteJSON(fq); err != nil {
		return adaptercore.ErrorResult("broker write: " + err.Error()), nil
	}
	select {
	case <-ctx.Done():
		return adaptercore.ErrorResult("canceled"), nil
	case <-time.After(120 * time.Second):
		return adaptercore.ErrorResult("fetch_queue timeout"), nil
	case resp := <-ch:
		if resp.Err != "" {
			return adaptercore.ErrorResult(resp.Err), nil
		}
		// A FULL ack-drain (Remaining==0) re-syncs the durable queue head:
		// everything queued was just consumed and returned to the agent, so the
		// forwardBlocked undelivered-gap latch can be safely released and
		// per-message live-inject acks resume (see clearForwardBlocked).
		if fq.Ack && resp.Remaining == 0 {
			a.clearForwardBlocked()
		}
		return adaptercore.TextResult(adaptercore.RenderFetchedMessages(resp.Messages, resp.Remaining, a.CurrentTopicName(), a.OriginTag)), nil
	}
}

// toolRetranscribe forwards a retranscribe request and returns the transcript.
func (a *adapter) toolRetranscribe(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args, err := adaptercore.DecodeArgs(req.Params.Arguments)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	fileID, _ := args["file_id"].(string)
	if fileID == "" {
		return adaptercore.ErrorResult("retranscribe: file_id is required"), nil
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
		return adaptercore.ErrorResult("broker reconnecting — retry retranscribe in a moment"), nil
	}
	if err := conn.WriteJSON(rt); err != nil {
		return adaptercore.ErrorResult("broker write: " + err.Error()), nil
	}
	select {
	case <-ctx.Done():
		return adaptercore.ErrorResult("canceled"), nil
	case <-time.After(120 * time.Second):
		return adaptercore.ErrorResult("retranscribe timeout"), nil
	case resp := <-ch:
		if resp.Err != "" {
			return adaptercore.ErrorResult(resp.Err), nil
		}
		return adaptercore.TextResult(resp.Text), nil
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
		return adaptercore.ErrorResult("broker reconnecting — retry output in a moment"), nil
	}
	if !ipc.ProtocolStateChangesCompatible(int(a.BrokerVersion.Load())) {
		return adaptercore.ErrorResult("output refused: broker protocol is outside the state-change compatibility window; restart the CLI"), nil
	}
	ch := make(chan ipc.ToolResultMsg, 1)
	a.PendingMu.Lock()
	a.Pending["set_output_route_result"] = ch
	a.PendingMu.Unlock()
	if err := conn.WriteJSON(ipc.SetOutputRouteReq{Op: ipc.OpSetOutputRoute, Target: target}); err != nil {
		a.PendingMu.Lock()
		delete(a.Pending, "set_output_route_result")
		a.PendingMu.Unlock()
		return adaptercore.ErrorResult("broker write: " + err.Error()), nil
	}
	res, waitErr := mcptools.WaitRouteResult(ctx, a.RouteResultTimeout, ch, func() bool {
		return a.AbandonPending("set_output_route_result", ch)
	})
	if waitErr != nil {
		if errors.Is(waitErr, mcptools.ErrRouteResultTimeout) {
			return adaptercore.ErrorResult(waitErr.Error()), nil
		}
		return adaptercore.ErrorResult("canceled"), nil
	}
	if res.Error != nil {
		return adaptercore.ErrorResult(res.Error.Message), nil
	}
	resp, _ := res.Result["_set_output"].(ipc.SetOutputRouteResp)
	if resp.Err != "" {
		return adaptercore.ErrorResult(resp.Err), nil
	}
	return adaptercore.TextResult(ipc.FormatSetOutputRoute(resp)), nil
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
