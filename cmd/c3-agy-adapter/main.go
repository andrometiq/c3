// c3-agy-adapter is the Antigravity CLI MCP server that bridges Antigravity's MCP stdio
// protocol to the C3 broker over $XDG_RUNTIME_DIR/c3.sock.
//
// Outbound tools (attach, reply, ask, …) are broker-forwarded like the
// Claude/Codex/Grok adapters. Live inbound delivery uses Antigravity's
// `agentapi send-message` + PreInvocation hook (with broker-negotiated
// `live_channel` + `fetch_receipt`, falling back to `fetch_queue` while
// pull-only before `c3-agy-adapter register`), plus zero-drop self-exec
// upgrades across compatible builds.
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
	"log/slog"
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
	"github.com/Andrometiq/c3/internal/buildidentity"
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
	// adapterName MUST match the MCP server key in the Antigravity plugin
	// (plugin.json / mcp_config.json mcpServers.c3).
	adapterName    = "c3"
	adapterVersion = "0.1.0"

	idleStartupTimeout = 60 * time.Second // mirror cmd/c3-claude-adapter behavior
	livePeekTimeout    = 2 * time.Second  // bounds live held-count re-peek on first tools/call
)

func main() {
	if len(os.Args) >= 2 {
		switch os.Args[1] {
		case "register":
			if err := runRegister(); err != nil {
				fmt.Fprintf(os.Stderr, "c3-agy-adapter register: %v\n", err)
				os.Exit(1)
			}
			return
		case "preinvocation-hook":
			runPreInvocationHook(os.Stdin, os.Stdout)
			return
		}
	}
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "c3-agy-adapter: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	if os.Getenv("C3_DEBUG") == "1" {
		slog.SetLogLoggerLevel(slog.LevelDebug)
	}
	// Persistent adapter log at $XDG_STATE_HOME/c3/adapter.log.
	if path, err := setupAdapterLog(); err == nil {
		fmt.Fprintf(os.Stderr, "c3-agy-adapter: log file %s\n", path)
	}
	if hostid.StandsDownForT3() {
		return adaptercore.StandDown()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	a := newAdapter()
	a.runCtx = ctx
	installSignalHandlers(cancel)

	baseTx, err := upgradeStdio(a)
	if err != nil {
		log.Printf("adapter: upgrade stdio unavailable (%v) — using standard stdio", err)
		baseTx = &mcp.StdioTransport{}
	}
	a.transport = newLogNotifyTransport(baseTx)

	resumeOpts, err := a.restoreUpgrade(os.Args[1:])
	if err != nil {
		log.Printf("adapter: exit pid=%d reason=resume-failed err=%v", os.Getpid(), err)
		return fmt.Errorf("restore upgrade state: %w", err)
	}
	if !a.upgrade.resumed {
		if headless, cmdline := headlessAgyRun(); headless {
			log.Printf("agy: headless run detected (%q) — skipping startup push auto-arm", cmdline)
		} else {
			a.loadPushEndpointFromEnv()
		}
	}
	a.startPushServer(ctx)
	go a.pushLoop(ctx)
	go a.deliverLoop(ctx)
	go a.upgradePollLoop(ctx)

	if err := a.Connect(); err != nil {
		log.Printf("adapter: exit pid=%d reason=connect-broker err=%v", os.Getpid(), err)
		return fmt.Errorf("connect broker: %w", err)
	}
	if err := a.hello(); err != nil {
		log.Printf("adapter: exit pid=%d reason=hello err=%v", os.Getpid(), err)
		return fmt.Errorf("hello: %w", err)
	}

	srv := a.buildMCPServer()

	go a.brokerReader(ctx)
	go a.idleStartupWatchdog(ctx, cancel)
	// Resume auto-attach: register stable session id + re-claim last topic.
	// Prepare synchronously so the MCP server cannot expose attach while
	// RecoverStarted still says there is no identity question.
	if a.upgrade.resumed {
		a.replayLastAttach()
	}
	a.trySessionRecover(ctx)
	a.armLateLearnRecovery()
	go a.presenceWatchLoop(ctx)
	go a.quotaWatchLoop(ctx)

	err = a.runMCP(ctx, srv, resumeOpts)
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
	log.Printf("adapter: started pid=%d cli=agy", os.Getpid())
	return path, nil
}

type recoverNotice struct {
	text      string
	convEpoch uint64
}

type adapter struct {
	adaptercore.Session

	transport *logNotifyTransport

	// replayEpoch is the epoch whose recovery belongs to a replayed attach, for as
	// long as its connection lasts; guarded by ConnMu.
	replayEpoch *adaptercore.Epoch

	// recoverMu lets one recovery at a time ask the broker and act on the answer.
	recoverMu sync.Mutex

	// learnRecoverArmed opens once startup's trySessionRecover has run. From
	// then on, a conversation id learned late (presence lock, hook, register)
	// runs the recovery startup skipped; before it, startup reads a.convID itself.
	learnRecoverArmed atomic.Bool
	runCtx            context.Context

	lastAttachStableID  string // the conversation LastAttach was made in; guarded by RouteMu
	initGuidanceChannel string

	pnmu                 sync.Mutex
	pendingRecoverNotice recoverNotice
	convEpoch            atomic.Uint64

	dispatched  atomic.Bool
	mcpReady    atomic.Bool
	quotaAlerts quotaAlertTracker

	pushMu            sync.Mutex
	push              pushEndpoint
	pushLn            net.Listener
	pushAcceptDone    chan struct{}
	convID            string
	transcriptPath    string
	pushCh            chan pushRequest
	pushInFlight      atomic.Int64
	pushActive        atomic.Int64
	pushFn            func(ctx context.Context, ep pushEndpoint, text string) error
	pushBlocked       atomic.Bool
	helloCannotRender atomic.Bool

	deliveryAccepted       atomic.Bool
	liveScanMu             sync.Mutex
	deliveryPublishMu      sync.Mutex
	deliveryMu             sync.Mutex
	receiptDiagnostics     receiptDiagnostics // deliveryMu
	receiptDriftSent       *ipc.Conn          // deliveryMu
	deliveryLastFacts      ipc.DeliveryLive
	deliveryLastFactsConn  *ipc.Conn
	deliveryEventPushCap   bool
	deliveryOfferedFetch   bool
	deliveryFetchAccepted  bool
	deliveryFetchObservers map[string]*agyFetchObserver
	deliveryFetchPreparing int
	deliveryRoutes         map[adaptercore.RouteKey]ipc.RenderRoute
	renderRoute            ipc.RenderRoute
	deliveryRehello        deliveryRehelloState
	activeDeliveries       map[string]struct{}
	deliverCh              chan ipc.DeliverMsg

	upgrade adapterUpgrade

	uiMu           sync.Mutex
	uiQueue        []*uiPendingItem
	uiDisplayQueue []*uiDisplayItem
	preInvHookSeen atomic.Bool
	// registerNudgePending is set when the broker re-attaches this session on
	// its own (a recovery, not an attach the agent made) and cleared once a
	// PreInvocation hook has told the agent to re-arm live push (see
	// registerNudgeText).
	registerNudgePending atomic.Bool
}

func newAdapter() *adapter {
	a := &adapter{
		Session:   adaptercore.NewSession("agy"),
		pushCh:    make(chan pushRequest, pushQueueSize),
		deliverCh: make(chan ipc.DeliverMsg, deliverQueueSize),
	}
	a.ErrorPrefix = "Error: "
	return a
}

// adapterCWD returns the workspace directory to report to the broker.
// Antigravity spawns plugin MCP servers with cwd inside the plugin folder, so
// prefer explicit C3_AGY_CWD, then the parent agy process's cwd, and
// finally os.Getwd().
func adapterCWD() string {
	if cwd := strings.TrimSpace(os.Getenv("C3_AGY_CWD")); cwd != "" {
		return cwd
	}
	if cwd := ownerProcessCWD(); cwd != "" {
		return cwd
	}
	cwd, _ := os.Getwd()
	return cwd
}

func (a *adapter) hello() error {
	conn, err := a.greetBroker()
	if err != nil {
		return err
	}
	a.OpenConn(conn)
	return nil
}

// greetBroker says hello on a new connection and keeps the answer. The caller opens
// the connection for tools.
func (a *adapter) greetBroker() (*ipc.Conn, error) {
	pushReady := a.pushArmed() && a.mcpInitialized()
	renderState := ipc.RenderQueueOnly
	renderReason := "awaiting c3-agy-adapter register"
	if reason := a.deliveryHostReason(); reason != "" {
		renderReason = reason
	} else if pushReady {
		renderState = ipc.RenderCapable
		renderReason = "agentapi send-message"
	}
	helloFacts := a.deliveryFacts()
	helloFetch := a.deliveryFetchEligible()
	offer := a.deliveryOfferFor(helloFacts, helloFetch)
	conn, ack, err := a.ExchangeHello(ipc.HelloMsg{
		CLI:                  "agy",
		PID:                  os.Getpid(),
		CWD:                  adapterCWD(),
		Build:                buildidentity.Current(),
		ResumeContract:       upgradeContract(),
		UpgradeDisabled:      a.upgrade.disabled.Load(),
		ReceiptShapeDrift:    a.receiptDriftHost(),
		Capabilities:         []string{"fetch_queue", "event_push_renders:1", "intake_metadata:1", "session_alert:1"},
		Delivery:             offer,
		CannotRenderChannels: !pushReady,
		RenderState:          renderState,
		RenderReason:         renderReason,
	})
	if err != nil {
		return nil, err
	}
	if err := a.AcceptHello(conn, ack); err != nil {
		return nil, err
	}
	a.helloCannotRender.Store(!pushReady)
	a.acceptDelivery(conn, offer, ack)
	a.deliveryMu.Lock()
	a.deliveryRehello.facts = helloFacts
	a.deliveryRehello.fetch = helloFetch
	a.deliveryRehello.pending = false
	a.deliveryRehello.closing = false
	a.deliveryMu.Unlock()
	a.acceptUpgrade(ack.Upgrade)
	return conn, nil
}

// openReplayedConn lets tools use conn. When an attach was replayed on it, the
// connection's one recovery is kept for replayedFor, the conversation that held the
// routes: a conversation switch waits for that before it registers its own.
func (a *adapter) openReplayedConn(conn *ipc.Conn, replayedFor string) *adaptercore.Epoch {
	epoch := a.CurrentEpoch()
	if replayedFor != "" && epoch.Conn == conn {
		epoch.Asked.Store(true)
		a.ConnMu.Lock()
		a.replayEpoch = epoch
		a.ConnMu.Unlock()
	}
	a.OpenConn(conn)
	return epoch
}

func (a *adapter) brokerReader(ctx context.Context) {
	a.ReadBroker(ctx, a.handleBrokerFrame, a.recoverBroker)
}

func (a *adapter) handleBrokerFrame(conn *ipc.Conn, op ipc.Op, raw []byte) bool {
	switch op {
	case ipc.OpReleaseResult:
		a.onReleased(raw)
	case ipc.OpDeliver:
		a.handleDeliver(raw)
	case ipc.OpRenderState:
		a.handleDeliveryState(raw)
	case ipc.OpInbound:
		var msg ipc.InboundMsg
		if err := json.Unmarshal(raw, &msg); err != nil || a.holdUpgradeNotice(msg) {
			return true
		}
		if msg.Inbound.Kind == c3types.InboundSystem {
			a.handleSystemInbound(&msg.Inbound)
			return true
		}
		if !msg.Inbound.IsEvent() {
			a.noteUserInboundForQuotaAlert()
		}
		if a.pushArmed() && a.mcpInitialized() {
			a.enqueueInboundPush(conn, msg)
		} else {
			// Pull-only fallback before `c3-agy-adapter register` arms
			// live push (or before host MCP initialization completes):
			// human messages stay in the broker's durable queue for
			// fetch_queue; synthesized events are logged visibly.
			log.Printf("agy: dropped non-system inbound push (kind=%q message_id=%d) — live push not ready (armed=%v mcp_ready=%v)", msg.Inbound.Kind, msg.Inbound.MessageID, a.pushArmed(), a.mcpInitialized())
		}
	default:
		return false
	}
	return true
}

func (a *adapter) handleSystemInbound(in *c3types.Inbound) {
	if in.Event == nil || in.Event.System == nil {
		return
	}
	sys := in.Event.System
	body := fmt.Sprintf("⚠️ [%s] %s: %s", sys.Level, sys.Title, sys.Message)
	a.notify("system", "warning", body)
	if ep, ok := a.pushSnapshot(); ok {
		go func() {
			if err := a.deliverText(context.Background(), ep, body); err != nil {
				log.Printf("system inbound push failed: %v", err)
			}
		}()
	}
	log.Printf("system inbound: %s", body)
}

func (a *adapter) recoverBroker(ctx context.Context) bool {
	a.upgrade.reconnecting.Store(true)
	defer a.finishUpgradeRecovery()
	return a.KeepReconnecting(ctx, func() error { return a.reconnectBroker(ctx) }, a.warnBrokerDown)
}

func (a *adapter) reconnectBroker(ctx context.Context) error {
	a.RecoverStarted.Store(true)
	return a.Reconnect(func() error {
		// Reconcile any conversation switch that occurred while disconnected before
		// building OpHello so stale ReceiptShapeDrift and wrong-conversation
		// fetch_receipt offers are never advertised on the new connection.
		a.reconcileDisconnectedConversation()
		conn, err := a.greetBroker()
		if err != nil {
			return err
		}
		a.pushBlocked.Store(false)
		// The connection opens only after the replay, so toolAttach,
		// recoverLearnedConversation, and conversation switches cannot race ahead.
		replayedFor, switchedTo := a.replayLastAttachOn(conn)
		epoch := a.openReplayedConn(conn, replayedFor)
		a.refireRecoverOnReconnect(ctx, epoch, replayedFor, switchedTo)
		return nil
	})
}

func (a *adapter) notify(kind, level, text string) {
	if a.transport != nil {
		adaptercore.ShowNotice(a.transport.Notify, kind, level, text)
	}
}

func (a *adapter) warnBrokerDown(text string) {
	a.notify("broker-down", "warning", "⚠️ SYSTEM: "+text)
}

func (a *adapter) trySessionRecover(ctx context.Context) {
	if headless, cmdline := headlessAgyRun(); headless {
		log.Printf("recover-session: %s; command_line=%q", headlessAttachDisabledMessage, cmdline)
		a.CurrentEpoch().Settle()
		return
	}
	sid := a.currentConversationID()
	if sid == "" {
		log.Printf("recover-session: no Antigravity session id yet — skip auto-attach (will register id on first attach)")
		return
	}
	cwd := adapterCWD()
	// Mark the identity question OPEN before firing, so an attach arriving in the
	// same instant waits for the answer instead of racing it.
	a.RecoverStarted.Store(true)
	go a.fireRecover(ctx, sid, cwd)
}

// armLateLearnRecovery lets a conversation id learned from now on run the
// recovery startup could not, and catches an id that arrived (over the push
// socket) while startup was still deciding: nothing else would recover it,
// since the presence watcher then sees it as already known. fireRecover's
// per-connection claim keeps a concurrent learn from sending a second one.
func (a *adapter) armLateLearnRecovery() {
	a.learnRecoverArmed.Store(true)
	if a.RecoverStarted.Load() {
		return
	}
	a.pushMu.Lock()
	cid := a.convID
	a.pushMu.Unlock()
	a.recoverLearnedConversation(cid)
}

// recoverLearnedConversation runs the resume recovery that startup skipped
// because this adapter did not know its conversation yet. Antigravity starts
// MCP servers before a conversation is chosen (`agy`, then `/resume`), so the id
// arrives later: from the presence lock, a hook, or `register`. Without this the
// reopened conversation never re-claimed its topic. fireRecover's per-connection
// guard keeps it to one registration per broker connection.
func (a *adapter) recoverLearnedConversation(cid string) {
	if cid == "" || !a.learnRecoverArmed.Load() || a.runCtx == nil {
		return
	}
	if headless, _ := headlessAgyRun(); headless {
		return
	}
	epoch := a.CurrentEpoch()
	if epoch.Conn == nil || !epoch.Ready.Load() {
		// No usable broker connection: the reconnect path re-fires with a.convID.
		return
	}
	cwd := adapterCWD()
	log.Printf("recover-session: pid=%d conversation %s learned after startup — registering it and re-claiming its topic", os.Getpid(), cid)
	a.RecoverStarted.Store(true)
	go a.fireRecover(a.runCtx, cid, cwd)
}

func (a *adapter) refireRecoverOnReconnect(ctx context.Context, epoch *adaptercore.Epoch, replayedFor, switchedTo string) {
	if headless, cmdline := headlessAgyRun(); headless {
		log.Printf("recover-session: %s; command_line=%q", headlessAttachDisabledMessage, cmdline)
		epoch.Settle()
		return
	}
	cwd := adapterCWD()
	if replayedFor != "" {
		a.RecoverStarted.Store(true)
		go func() {
			a.fireRecoverOnEpoch(ctx, epoch, replayedFor, cwd, true)
		}()
		return
	}
	sid := a.currentConversationID()
	if sid == "" {
		sid = switchedTo
	}
	if sid == "" {
		// This freshly connected broker has no identity to learn. Answer its
		// epoch rather than making an attach wait for a recovery nobody will fire.
		epoch.Settle()
		return
	}
	a.RecoverStarted.Store(true)
	go func() {
		a.fireRecoverOnEpoch(ctx, epoch, sid, cwd, false)
	}()
}

func (a *adapter) fireRecover(ctx context.Context, stableID, cwd string) {
	a.fireRecoverOnEpoch(ctx, a.CurrentEpoch(), stableID, cwd, false)
}

func (a *adapter) fireRecoverOnEpoch(ctx context.Context, epoch *adaptercore.Epoch, stableID, cwd string, alreadyClaimed bool) {
	a.recoverMu.Lock()
	defer a.recoverMu.Unlock()
	if stableID == "" {
		return
	}
	if !alreadyClaimed {
		if !epoch.Ready.Load() || !a.IsCurrentEpoch(epoch) {
			return
		}
		if !epoch.Asked.CompareAndSwap(false, true) {
			return
		}
	}
	// The CAS winner (or replay reservation owner) OWNS the identity question,
	// so it answers it on EVERY exit path below — recovered, registered,
	// refused, write-failed, timed out. A session that could not be identified
	// is a settled answer ("nobody"), not a session that blocks attaches until
	// a budget expires: a hung attach is a worse failure than an unidentified
	// one. (The CAS loser deliberately does NOT settle — the winner is still
	// working, and letting the loser answer for it is the exact
	// entry-read-as-completion mistake this guards against.)
	defer epoch.Settle()
	if alreadyClaimed {
		// Window A (LIFO: runs BEFORE Settle closes epoch.Gate): if the
		// conversation switched between replayLastAttachOn and
		// openReplayedConn, install the new switch epoch before opening
		// epoch.Gate so any waiting toolAttach/download_attachment chases the
		// new epoch instead of racing onto conn under replayedFor.
		defer func() {
			if cur := a.knownConversationID(); cur != "" && cur != stableID && a.IsCurrentEpoch(epoch) {
				a.beginConversationSwitch(cur)
			}
		}()
	}

	startConvEpoch := a.convEpoch.Load()
	resp, err := a.AskRecovery(ctx, epoch.Conn, stableID, cwd, func(resp ipc.RecoverSessionResp) {
		a.holdRecoveredLocked(resp, cwd, stableID)
	})
	switch {
	case errors.Is(err, adaptercore.ErrRecoverNotSent):
		// NOTHING WAS SENT — so nothing was registered, and holding the
		// once-per-connection guard here wedges the session permanently: the
		// broker never learns this session's stable id, and every subsequent
		// attach is recorded against nothing. Release it so a later attempt can
		// actually fire.
		//
		// Releasing does not re-open the identity gate (deliberately — see
		// identitySettled): with no broker connection, toolAttach itself answers
		// "broker reconnecting — retry attach in a moment", so no attach can be
		// answered in this window anyway, and the reconnect path re-fires.
		epoch.Asked.Store(false)
		log.Printf("recover-session: %v — guard released for a later attempt", err)
	case err != nil:
		log.Printf("recover-session: %v", err)
	case !resp.Recovered:
		log.Printf("recover-session: session=%s registered (no prior attachment to re-claim)", stableID)
	default:
		if cur := a.knownConversationID(); cur != "" && cur != stableID {
			log.Printf("recover-session: ignoring recovered route for superseded session=%s (active=%s)", stableID, cur)
			return
		}
		log.Printf("recover-session: auto-attached to %q (queued=%d)", resp.Name, resp.QueuedCount)
		if text := renderAgyRecoverNotice(resp, a.pushArmed()); text != "" {
			a.setPendingRecoverNoticeForConvEpoch(text, startConvEpoch)
		}
		a.pushRecoverNotice(resp)
	}
}

// beginConversationSwitch opens a fresh identity epoch synchronously on the
// current broker connection before spawning the broker OpRecoverSession RPC,
// so any immediate toolAttach on the new conversation waits for the switch
// recovery to finish instead of racing OpAttach ahead of OpRecoverSession.
func (a *adapter) beginConversationSwitch(newConvID string) {
	if newConvID == "" {
		return
	}
	// Clear the previous conversation's remembered attach and route state
	// immediately so a failed/timed-out/unattached switch can never leak the
	// old conversation's topic onto reconnect or --mcp-resume. Its pending
	// register nudge goes too: it was about the old conversation's recovery,
	// and only a recovery of the new one may set it again.
	a.RouteMu.Lock()
	oldTopic := a.AttachedTopic
	a.LastAttach = nil
	a.lastAttachStableID = ""
	a.ClearRouteStateLocked()
	a.RouteMu.Unlock()
	a.registerNudgePending.Store(false)
	a.resetReceiptDiagnostics()
	a.clearFetchObserversForSwitch()
	a.pruneStaleUIQueuesForSwitch(newConvID)
	switchConvEpoch := a.advanceConvEpoch()
	conn := a.CurrentConn()
	if a.runCtx == nil || conn == nil {
		return
	}
	if headless, _ := headlessAgyRun(); headless {
		return
	}
	epoch := adaptercore.NewEpoch(conn)
	epoch.Ready.Store(true)
	epoch.Asked.Store(true)
	var waitPrev <-chan struct{}
	var isReplaced bool
	a.ReplaceEpoch(func(old *adaptercore.Epoch) *adaptercore.Epoch {
		if old.Conn != conn || a.HelloPending == conn || !old.Ready.Load() {
			return nil
		}
		isReplaced = true
		if a.replayEpoch != nil && a.replayEpoch.Conn == conn {
			// Window B: wait, across consecutive switches too, for the replayed
			// conversation's OpRecoverSession to land on the broker before
			// sending OpRecoverSession for newConvID.
			waitPrev = a.replayEpoch.Gate
		}
		if old != a.replayEpoch { // that one is settled by its own recovery
			old.Settle()
		}
		return epoch
	})
	if !isReplaced {
		return
	}
	a.RecoverStarted.Store(true)
	go a.onConversationSwitch(newConvID, oldTopic, epoch, switchConvEpoch, waitPrev)
}

// onConversationSwitch updates the broker's stable session identity when
// Antigravity switches to a different conversation on the same adapter process
// (matching Claude Code's /clear and /resume identity-switch behavior).
func (a *adapter) onConversationSwitch(newConvID, oldTopic string, epoch *adaptercore.Epoch, convEpoch uint64, waitPrev <-chan struct{}) {
	defer epoch.Settle()
	if waitPrev != nil {
		if a.runCtx != nil {
			select {
			case <-waitPrev:
			case <-a.runCtx.Done():
				return
			}
		} else {
			<-waitPrev
		}
	}
	cwd := adapterCWD()
	a.recoverMu.Lock()
	defer a.recoverMu.Unlock()
	conn := epoch.Conn
	if conn == nil || a.CurrentConn() != conn || !a.IsCurrentEpoch(epoch) {
		return
	}
	// Re-clear state once we hold recoverMu and own the current epoch: while
	// this switch waited on waitPrev or recoverMu, brokerReader may have
	// dispatched an older conversation's replayed OpAttached or
	// OpRecoverSessionResult (setting routes and registerNudgePending).
	a.RouteMu.Lock()
	if oldTopic == "" && a.AttachedTopic != "" {
		oldTopic = a.AttachedTopic
	}
	a.LastAttach = nil
	a.lastAttachStableID = ""
	a.ClearRouteStateLocked()
	a.RouteMu.Unlock()
	a.registerNudgePending.Store(false)
	resp, err := a.AskRecovery(a.runCtx, conn, newConvID, cwd, func(resp ipc.RecoverSessionResp) {
		if cur := a.knownConversationID(); cur != "" && cur != newConvID {
			a.holdRecoveredLocked(resp, cwd, newConvID) // the next switch clears it
			return
		}
		a.LastAttach = nil
		a.lastAttachStableID = ""
		if !resp.Recovered {
			a.ClearRouteStateLocked()
			a.registerNudgePending.Store(false)
			return
		}
		a.holdRecoveredLocked(resp, cwd, newConvID)
	})
	if a.runCtx.Err() != nil {
		return
	}
	if err != nil {
		log.Printf("agy: conversation switch recover failed (conv=%s): %v", newConvID, err)
		a.setPendingRecoverNoticeForConvEpoch(renderIdentitySwitchUnattachedNotice(oldTopic, false), convEpoch)
		return
	}
	if cur := a.knownConversationID(); cur != "" && cur != newConvID {
		log.Printf("agy: ignoring switch recovery result for superseded conversation=%s (active=%s)", newConvID, cur)
		return
	}
	if resp.Recovered {
		log.Printf("agy: switched conversation=%s -> auto-attached to %q (queued=%d)", newConvID, resp.Name, resp.QueuedCount)
		if text := renderAgyRecoverNotice(resp, a.pushArmed()); text != "" {
			a.setPendingRecoverNoticeForConvEpoch(text, convEpoch)
		}
		a.pushRecoverNotice(resp)
	} else {
		a.setPendingRecoverNoticeForConvEpoch(renderIdentitySwitchUnattachedNotice(oldTopic, true), convEpoch)
		log.Printf("agy: switched conversation=%s registered (no prior attachment)", newConvID)
	}
}

func renderIdentitySwitchUnattachedNotice(oldTopic string, released bool) string {
	if released {
		if oldTopic == "" {
			return "session switched conversations — the previous topic was released; this conversation is not attached. Use attach to claim a topic."
		}
		return fmt.Sprintf(
			"session switched conversations — released topic %q; this conversation is not attached. Use attach to claim a topic.",
			oldTopic,
		)
	}
	if oldTopic == "" {
		return "session switched conversations — previous topic state is unknown; this session is not attached. Use attach to claim a topic."
	}
	return fmt.Sprintf("session switched conversations — topic %q state is unknown; this session is not attached. Use attach to claim a topic.", oldTopic)
}

func renderAgyRecoverNotice(resp ipc.RecoverSessionResp, pushArmed bool) string {
	tail := "Run `c3-agy-adapter register` once to arm live push, or call `fetch_queue` to read held messages."
	if pushArmed {
		tail = "Live push active."
	}
	return adaptercore.RenderRecoverNotice(resp, "C3: auto-attached to %q (resumed session).", tail)
}

func (a *adapter) setPendingRecoverNotice(text string) {
	a.setPendingRecoverNoticeForConvEpoch(text, a.convEpoch.Load())
}

func (a *adapter) setPendingRecoverNoticeForConvEpoch(text string, convEpoch uint64) {
	if text == "" {
		return
	}
	a.pnmu.Lock()
	if convEpoch == a.convEpoch.Load() {
		a.pendingRecoverNotice = recoverNotice{text: text, convEpoch: convEpoch}
	}
	a.pnmu.Unlock()
}

// advanceConvEpoch increments the conversation-switch epoch and drops any
// deferred recover notice belonging to an earlier conversation. Unlike
// adaptercore.Epoch, convEpoch stays unchanged across same-conversation broker
// reconnects (for example fetch-upgrade or idle re-hello before Turn 1).
func (a *adapter) advanceConvEpoch() uint64 {
	next := a.convEpoch.Add(1)
	a.pnmu.Lock()
	if a.pendingRecoverNotice.text != "" && a.pendingRecoverNotice.convEpoch != next {
		a.pendingRecoverNotice = recoverNotice{}
	}
	a.pnmu.Unlock()
	return next
}

// takePendingRecoverNotice atomically clears and returns the pending notice
// when one is set for the current conversation epoch. Once-only: a second take
// returns ("", false). A notice from a previous conversation is dropped so
// text from an old conversation never renders into a new one.
func (a *adapter) takePendingRecoverNotice() (string, bool) {
	a.pnmu.Lock()
	notice := a.pendingRecoverNotice
	a.pendingRecoverNotice = recoverNotice{}
	a.pnmu.Unlock()
	if notice.text == "" {
		return "", false
	}
	if notice.convEpoch != a.convEpoch.Load() {
		log.Printf("recover-session: dropped stale pending recover notice from previous conversation epoch")
		return "", false
	}
	return notice.text, true
}

func (a *adapter) dropPendingRecoverNoticeOnEpochChange() {
	a.pnmu.Lock()
	if a.pendingRecoverNotice.text != "" && a.pendingRecoverNotice.convEpoch != a.convEpoch.Load() {
		a.pendingRecoverNotice = recoverNotice{}
	}
	a.pnmu.Unlock()
}

func renderAgyResumeReattachFrame(name string, n int, pushArmed bool) string {
	if n <= 0 {
		if pushArmed {
			return fmt.Sprintf("C3: re-attached to %q (resumed session). Live push active.", name)
		}
		return fmt.Sprintf("C3: re-attached to %q (resumed session). Run `c3-agy-adapter register` once to arm live push, or call `fetch_queue` to read held messages.", name)
	}
	noun := "message"
	if n > 1 {
		noun = "messages"
	}
	return fmt.Sprintf("C3: re-attached to %q (resumed session) — %d held %s. Surface them to the user now — call `fetch_queue` — before continuing with the user's request.", name, n, noun)
}

// flushPendingRecoverNotice emits the deferred recover/switch notice once on
// tools/call. When attached to a topic it live re-peeks the held count so the
// number is accurate at flush time; when unattached (such as after an
// unattached conversation switch) it skips the re-peek and preserves the stored
// notice verbatim.
func (a *adapter) flushPendingRecoverNotice() {
	stored, ok := a.takePendingRecoverNotice()
	if !ok {
		return
	}
	name := a.CurrentTopicName()
	if name != "" {
		if n, ok := a.PeekPendingCount(a.CurrentConn(), livePeekTimeout); ok {
			a.notify("recovery", "info", renderAgyResumeReattachFrame(name, n, a.pushArmed()))
			return
		}
	}
	a.notify("recovery", "info", stored)
}

// stampAttachLocked stores the last successful attach request for
// replay on reconnect and stamps it with the stable conversation id governing
// that attach, so a conversation switch during a broker disconnect never
// replays a stale route onto the new conversation.
func (a *adapter) stampAttachLocked(req ipc.AttachReq, stableID string) {
	if stableID != "" {
		if cur := a.knownConversationID(); cur != "" && cur != stableID {
			return
		}
	}
	a.RememberAttachLocked(req)
	a.lastAttachStableID = stableID
}

// resolveReconnectConversationID resolves the live conversation identity in
// priority order: parent agy's live presence lock, adapter's tracked convID,
// then owner SessionStart handoff. Never call while holding RouteMu.
func (a *adapter) resolveReconnectConversationID() (convID, transcriptPath string) {
	if pID := ownerPresenceConversationID(); pID != "" {
		return pID, ""
	}
	if cid := a.knownConversationID(); cid != "" {
		return cid, ""
	}
	if hID, tp := readOwnerHandoffConversationID(startupParentPID); hID != "" {
		return hID, tp
	}
	return "", ""
}

// adoptReconnectedConversation updates convID/push/transcriptPath when
// reconnect detects that the open conversation changed while disconnected,
// without firing a duplicate beginConversationSwitch (the caller owns
// reconnect recovery on the new epoch).
func (a *adapter) adoptReconnectedConversation(cid, tpath string) {
	if cid == "" {
		return
	}
	a.pushMu.Lock()
	prev := a.convID
	switched := prev != "" && prev != cid
	a.convID = cid
	if a.push.lsAddress != "" {
		a.push.conversationID = cid
	}
	if switched {
		a.transcriptPath = tpath
	} else if tpath != "" && a.transcriptPath == "" {
		a.transcriptPath = tpath
	}
	a.pushMu.Unlock()
}

// reconcileDisconnectedConversation detects if Antigravity switched
// conversations while the broker was disconnected (via parent presence lock or
// handoff) and clears stale attach, route, transcript, and receipt-drift state
// before OpHello is constructed on reconnect.
func (a *adapter) reconcileDisconnectedConversation() string {
	presenceCID := ownerPresenceConversationID()
	handoffCID, handoffTP := "", ""
	if presenceCID == "" {
		handoffCID, handoffTP = readOwnerHandoffConversationID(startupParentPID)
	}
	a.RouteMu.Lock()
	prevConv := a.knownConversationID()
	liveCID, liveTP := presenceCID, ""
	if liveCID == "" {
		liveCID = prevConv
	}
	if liveCID == "" {
		liveCID, liveTP = handoffCID, handoffTP
	}
	stamp := a.lastAttachStableID
	stampMismatch := liveCID != "" && stamp != "" && stamp != liveCID
	convSwitched := liveCID != "" && prevConv != "" && prevConv != liveCID
	if stampMismatch || convSwitched {
		log.Printf("recover-session: disconnected conversation switch reconciled before hello (stamp=%q prev=%q live=%q)", stamp, prevConv, liveCID)
		a.LastAttach = nil
		a.lastAttachStableID = ""
		a.ClearRouteStateLocked()
		a.RouteMu.Unlock()
		a.registerNudgePending.Store(false)
		a.resetReceiptDiagnostics()
		a.clearFetchObserversForSwitch()
		a.adoptReconnectedConversation(liveCID, liveTP)
		a.pruneStaleUIQueuesForSwitch(liveCID)
		a.advanceConvEpoch()
		return liveCID
	}
	a.RouteMu.Unlock()
	return ""
}

func (a *adapter) replayLastAttach() string {
	_, switchedTo := a.replayLastAttachOn(a.CurrentConn())
	return switchedTo
}

// replayLastAttachOn sends the remembered attach request onto conn only when
// the live conversation still matches its provenance stamp (and has not
// switched while disconnected). Holding RouteMu across the write prevents a
// concurrent switch from recovering the new identity and then having a stale
// replay appended behind it. Returns replayedFor (the conversation id whose
// attach was replayed, if any) and switchedTo (the new conversation id when a
// switch was detected and replay was skipped).
func (a *adapter) replayLastAttachOn(conn *ipc.Conn) (replayedFor, switchedTo string) {
	presenceCID := ownerPresenceConversationID()
	handoffCID, handoffTP := "", ""
	if presenceCID == "" {
		handoffCID, handoffTP = readOwnerHandoffConversationID(startupParentPID)
	}

	a.RouteMu.Lock()
	prevConv := a.knownConversationID()
	liveCID, liveTP := presenceCID, ""
	if liveCID == "" {
		liveCID = prevConv
	}
	if liveCID == "" {
		liveCID, liveTP = handoffCID, handoffTP
	}
	stamp := a.lastAttachStableID
	stampMismatch := liveCID != "" && stamp != "" && stamp != liveCID
	convSwitched := liveCID != "" && prevConv != "" && prevConv != liveCID
	if stampMismatch || convSwitched {
		log.Printf("recover-session: skipped attach replay (stamp=%q prev=%q live=%q)", stamp, prevConv, liveCID)
		a.LastAttach = nil
		a.lastAttachStableID = ""
		a.ClearRouteStateLocked()
		a.RouteMu.Unlock()
		a.registerNudgePending.Store(false)
		a.resetReceiptDiagnostics()
		a.clearFetchObserversForSwitch()
		a.adoptReconnectedConversation(liveCID, liveTP)
		a.pruneStaleUIQueuesForSwitch(liveCID)
		a.advanceConvEpoch()
		return "", liveCID
	}
	if cwd := adapterCWD(); a.LastAttach != nil && cwd != "" {
		a.LastAttach.CWD = cwd
	}
	if a.ReplayAttachLocked(conn) {
		replayedFor = liveCID
		if replayedFor == "" {
			replayedFor = stamp
		}
	}
	a.RouteMu.Unlock()
	return replayedFor, ""
}

func (a *adapter) onReleased(raw []byte) {
	a.DispatchReleaseResult(raw, func(resp ipc.ReleaseResp) {
		a.SetRouteStateLocked(resp.Routes, resp.Output)
		if len(resp.Routes) == 0 {
			a.registerNudgePending.Store(false)
		}
	})
}

// holdRecoveredLocked stores what the broker claimed on its own for conversation
// stableID.
func (a *adapter) holdRecoveredLocked(resp ipc.RecoverSessionResp, cwd, stableID string) {
	if routes, output, ok := adaptercore.RecoveredRoutes(resp); ok {
		a.SetRouteStateLocked(routes, output)
	}
	// Set the register nudge here, with the routes, so an answer that arrives
	// after the recovery's own wait gave up still tells the next turn to arm push
	// — unless live push is already armed.
	if resp.Recovered && !a.pushArmed() {
		a.registerNudgePending.Store(true)
	}
	if req, ok := adaptercore.RecoveredAttach(resp, cwd); ok {
		a.stampAttachLocked(req, stableID)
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
	instructions := ""
	if !a.upgrade.resumed {
		instructions = a.buildInstructions()
	}
	opts := &mcp.ServerOptions{
		Instructions: instructions,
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
			defer a.upgradeNotificationDone(method)
			a.dispatched.Store(true)
			if method == "initialize" && req != nil {
				if params, ok := req.GetParams().(*mcp.InitializeParams); ok && params != nil && params.ClientInfo != nil {
					a.setReceiptHostVersion(params.ClientInfo.Version)
				}
			}
			if method == "notifications/initialized" {
				a.mcpReady.Store(true)
				go func() {
					a.reportDeliveryFacts()
					a.flushUpgradeNotice()
				}()
			}
			if a.resumedInitialized(method) {
				return nil, nil
			}
			if req != nil {
				if params, ok := req.GetParams().(*mcp.CallToolParamsRaw); ok && params != nil && params.Meta != nil {
					metaCID := ""
					if cid, ok := params.Meta["antigravity.google/root_conversation_id"].(string); ok && strings.TrimSpace(cid) != "" {
						metaCID = strings.TrimSpace(cid)
					} else if cid, ok := params.Meta["antigravity.google/conversation_id"].(string); ok && strings.TrimSpace(cid) != "" {
						metaCID = strings.TrimSpace(cid)
					}
					if metaCID != "" {
						if ownerCID, disagrees := ownerConversationDisagrees(metaCID); disagrees {
							log.Printf("agy: pid=%d refused C3 MCP tool %q from foreign conversation %s (parent agy owns %s)", os.Getpid(), params.Name, metaCID, ownerCID)
							return a.ToolError(fmt.Sprintf("C3 tool %q refused: conversation %s is running inside another Antigravity process whose active session is %s; use C3 tools only from that conversation's own Antigravity window", params.Name, metaCID, ownerCID)), nil
						}
						a.updateConversationID(metaCID)
					}
				}
			}
			if method == "tools/call" {
				a.flushPendingRecoverNotice()
			}
			return next(ctx, method, req)
		}
	})

	a.registerTools(srv)
	return srv
}

// attachmentReadNote tells the agent how to view an attachment. C3's
// PreToolUse hook auto-approves read_file for a file downloaded by this session.
const attachmentReadNote = "\n\nAttachments: `download_attachment` with the file_id, then `read_file` the exact path it returns (images render). C3's PreToolUse hook pre-approves that `read_file` for this session and its subagents; if it still asks, download once more, then tell the user it needs their approval. Voice notes from the STT inbox always ask."

func (a *adapter) buildInstructions() string {
	caps := a.Capabilities()
	a.RouteMu.Lock()
	a.initGuidanceChannel = caps.Channel
	a.RouteMu.Unlock()

	var head string
	switch {
	case a.HelloAck.NoConfig:
		head = "C3 not yet configured. Run `c3-broker setup` from a shell to provide your Telegram bot token, DM chat id, and at least one group chat id, then restart this Antigravity session."
	case a.HelloAck.NoMapping:
		cwd := adapterCWD()
		head = fmt.Sprintf("No saved C3 topic for this session (cwd %q). Call `attach` with no argument for a picker: list it for the user (never guess), then `attach` with the chosen `topic_id` or `name`. Or `attach(name=\"<name>\")`. Live inbound Telegram/web messages arrive automatically once push is armed (run `c3-agy-adapter register` once after attaching — pass BypassSandbox=true only if sandbox is enabled — if `attach` says live push is not armed yet); `fetch_queue` drains any held backlog.", cwd)
	default:
		head = "C3 connected. Use `attach` to claim a Telegram topic, `reply` to send, and `ask` for blocking Telegram button questions. Live inbound messages arrive automatically once push is armed (run `c3-agy-adapter register` once after attaching — pass BypassSandbox=true only if sandbox is enabled — if `attach` says live push is not armed yet); `fetch_queue` drains any held backlog."
	}
	return mode.FormatRule + "\n\n" + head + "\n\nRelay C3 adapter update system notices to the user verbatim." + attachmentReadNote + mode.Combined(caps)
}

func (a *adapter) toolForward(name string) mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args, err := adaptercore.DecodeArgs(req.Params.Arguments)
		if err != nil {
			return nil, fmt.Errorf("invalid params: %w", err)
		}
		conn := a.CurrentConn()
		if name == "download_attachment" {
			// The broker records a download for the conversation it is told
			// about, so a pending recovery or conversation switch settles
			// first (as attach does), and the call goes on the connection that
			// settled it.
			conn, err = a.AwaitIdentity(ctx, false)
			if err != nil && !errors.Is(err, adaptercore.ErrIdentityUnsettled) { // else the hello has not finished
				return a.ToolError("canceled"), nil
			}
		}
		return a.CallTool(ctx, conn, name, args), nil
	}
}

func (a *adapter) toolAttach(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	if headless, cmdline := headlessAgyRun(); headless {
		log.Printf("attach: %s; command_line=%q", headlessAttachDisabledMessage, cmdline)
		return a.ToolError(headlessAttachDisabledMessage), nil
	}
	args, err := adaptercore.DecodeArgs(req.Params.Arguments)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	cwd := adapterCWD()
	attachReq := adaptercore.ParseAttachArgs(args, cwd)

	// Register stable session id before attach. fireRecover is a no-op when a
	// recover already fired on this connection (its CompareAndSwap), so this is
	// safe to call unconditionally — but a no-op RETURN is not an answer: the
	// recover that DID fire may still be in flight, and the attach below is
	// ANSWERED from the identity it is carrying. Wait for the identity question
	// to be settled before the attach goes on the wire.
	sid := a.currentConversationID()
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
	attachStableID, _ := a.resolveReconnectConversationID()
	if attachStableID == "" {
		attachStableID = sid
	}

	// Use the connection that answered the epoch we just waited on. Reading the
	// latest connection here would let an old waiter adopt a freshly reconnected
	// broker before that broker learned this session's stable identity.
	attached, failed := a.Attach(ctx, conn, attachReq, func(attached ipc.AttachedMsg) {
		a.stampAttachLocked(adaptercore.ResolvedAttachReq(attachReq, attached), attachStableID)
	})
	if failed != nil {
		return failed, nil
	}
	// A board is never shown as the title.
	if attached.OK && attached.Channel != channel.BoardChannelName {
		termtitle.EmitAttach(&attached)
	}
	a.RouteMu.Lock()
	instructionsChannel := a.initGuidanceChannel
	a.RouteMu.Unlock()
	text := adaptercore.AttachText(attached, "", a.renderDeliveryBacklog(attached.QueuedCount, attached.QueuedSummary, attached.Name), instructionsChannel)
	if attached.OK {
		if a.pushArmed() {
			text += "\n\nLive push active: incoming messages will arrive automatically."
		} else {
			text += "\n\nLive push is not armed yet for this session. Run `c3-agy-adapter register` once (with BypassSandbox=true only if sandbox is enabled) to enable automatic inbound delivery."
		}
	}
	return adaptercore.TextResult(text), nil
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
		if err := a.ReleaseAll(conn, func() { a.lastAttachStableID = "" }); err != nil {
			return err
		}
		a.registerNudgePending.Store(false)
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
	fq.Limit, fq.All = mcptools.ParseFetchLimit(args["limit"])
	if a.fetchReceiptAccepted() {
		return a.toolAttemptFetch(ctx, fq)
	}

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
		if fq.Ack {
			a.pushBlocked.Store(false)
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
				Name:        "ask",
				Description: "Ask the human a question with choices and BLOCK until they answer. Provide `question` plus a non-empty `options` array; C3 shows the options as Telegram buttons and waits — the chosen option string is returned as this tool's result so your turn proceeds deterministically with the answer in hand. Use this (NOT ask_question, NOT a fire-and-forget `reply` with buttons) whenever you need the human on Telegram to pick before continuing. Supports `multi:true` and `allow_skip:true`; times out after ~10 minutes with a recoverable notice. Note: an answer here is informational input to you — it does NOT authorize actions your harness blocks in safety review or permission checks (e.g. high-severity persistence or harness config self-modification); those still need a terminal confirmation or explicit approval, so don't retry expecting a tap to clear such a block.",
				InputSchema: mcptools.AskToolSchema(),
			},
			handler: a.toolAsk,
		},
		{
			tool: &mcp.Tool{
				Name:        "stop_poll",
				Description: "Force-close a poll you sent and read its final tally (counts per option and total voters). Pass the `message_id` returned when you sent the poll. Poll-close events arrive automatically when live push is armed (via `c3-agy-adapter register`); while pull-only, they are queued as text messages for `fetch_queue`. Use stop_poll to close an open poll early.",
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
