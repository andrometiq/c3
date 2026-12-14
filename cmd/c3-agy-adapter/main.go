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
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/capability"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mcptools"
	"github.com/Andrometiq/c3/internal/mode"
	"github.com/Andrometiq/c3/internal/osutil"
	"github.com/Andrometiq/c3/internal/spawn"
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

	if err := a.connectBroker(); err != nil {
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
	// recoverStarted still says there is no identity question.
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

type routeKey struct {
	channel  string
	chatID   int64
	topicID  int64
	hasTopic bool
}

type recoverNotice struct {
	text      string
	convEpoch uint64
}

type adapter struct {
	transport *logNotifyTransport

	bmu sync.Mutex
	// connHelloPending is the production-published connection whose HelloAck
	// has not yet been validated. currentConn hides it from ordinary tools while
	// hello uses rawCurrentConn for the handshake. Direct test-installed conns do
	// not set this field and remain usable by default.
	connHelloPending      *ipc.Conn
	conn                  *ipc.Conn
	epoch                 *identityEpoch
	sessionAlertSupported bool
	// connectBrokerFn is an optional dial seam used by reconnect-path tests to
	// inject an in-memory broker connection while driving recoverBroker. Nil in
	// production.
	connectBrokerFn func() error

	pmu     sync.Mutex
	pending map[string]chan ipc.ToolResultMsg
	nextID  atomic.Uint64
	// routeResultTimeout is a test seam; zero selects mcptools.RouteResultTimeout.
	routeResultTimeout time.Duration

	fqmu      sync.Mutex
	fqPending map[string]chan ipc.FetchQueueResp
	rtmu      sync.Mutex
	rtPending map[string]chan ipc.RetranscribeResp

	askmu         sync.Mutex
	askRegPending map[string]chan ipc.AskRegisteredMsg
	askPending    map[string]chan ipc.AskResultMsg

	recoverMu sync.Mutex
	rsmu      sync.Mutex
	rsPending chan ipc.RecoverSessionResp

	// recoverStarted records that recovery has begun. The current per-connection
	// identitySettled epoch says whether that registration has finished.
	recoverStarted atomic.Bool
	// learnRecoverArmed opens once startup's trySessionRecover has run. From
	// then on, a conversation id learned late (presence lock, hook, register)
	// runs the recovery startup skipped; before it, startup reads a.convID itself.
	learnRecoverArmed atomic.Bool
	runCtx            context.Context

	helloAck      ipc.HelloAckMsg
	brokerVersion atomic.Int64

	amu                 sync.Mutex
	lastAttach          *ipc.AttachReq
	lastAttachStableID  string
	attachedTopic       string
	routes              []ipc.RouteRef
	outputRoute         *ipc.RouteRef
	routeNames          map[routeKey]string
	initGuidanceChannel string

	pnmu                 sync.Mutex
	pendingRecoverNotice recoverNotice
	convEpoch            atomic.Uint64

	brokerDownAdvised atomic.Bool
	dispatched        atomic.Bool
	mcpReady          atomic.Bool
	quotaAlerts       quotaAlertTracker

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
	deliveryRoutes         map[routeKey]ipc.RenderRoute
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

// identityEpoch pairs one broker connection with the answer to the identity
// question asked on that connection. Neither field changes after construction:
// an old recovery can therefore settle only its own gate, never a gate opened
// by a reconnect.
type identityEpoch struct {
	conn *ipc.Conn
	gate chan struct{}

	// replayStableID is set (before ready turns true) when this epoch owns the
	// OpRecoverSession for a replayed OpAttach on conn, so a concurrent
	// conversation switch waits for it instead of sending OpRecoverSession for
	// the new conversation first. replayGate carries that same replay gate
	// across consecutive switches on conn (conv-a -> conv-b -> conv-c) until
	// the replay recovery settles.
	replayStableID string
	replayGate     <-chan struct{}

	recoverFired atomic.Bool
	ready        atomic.Bool
	settleOnce   sync.Once
}

func newAdapter() *adapter {
	return &adapter{
		pending:       map[string]chan ipc.ToolResultMsg{},
		fqPending:     map[string]chan ipc.FetchQueueResp{},
		rtPending:     map[string]chan ipc.RetranscribeResp{},
		askRegPending: map[string]chan ipc.AskRegisteredMsg{},
		askPending:    map[string]chan ipc.AskResultMsg{},
		pushCh:        make(chan pushRequest, pushQueueSize),
		deliverCh:     make(chan ipc.DeliverMsg, deliverQueueSize),
	}
}

func (a *adapter) connectBroker() error {
	sockPath, err := broker.SocketPath()
	if err != nil {
		return fmt.Errorf("resolve broker socket: %w", err)
	}
	for attempt := 0; attempt < 50; attempt++ {
		c, err := net.Dial("unix", sockPath)
		if err == nil {
			a.publishBrokerConnection(ipc.NewConn(c))
			return nil
		}
		if attempt == 0 {
			_ = spawnBroker()
		}
		time.Sleep(200 * time.Millisecond)
	}
	return fmt.Errorf("could not reach broker at %s after 10s", sockPath)
}

func spawnBroker() error {
	return spawn.Detached(exec.Command("c3-broker"))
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
	return a.helloWithReady(true)
}

func (a *adapter) helloWithReady(markEpochReady bool) error {
	conn := a.rawCurrentConn()
	if conn == nil {
		return errors.New("broker connection unavailable during hello")
	}
	cwd := adapterCWD()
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
	if err := conn.WriteJSON(ipc.HelloMsg{
		Op:                   ipc.OpHello,
		CLI:                  "agy",
		PID:                  os.Getpid(),
		CWD:                  cwd,
		Build:                buildidentity.Current(),
		ResumeContract:       upgradeContract(),
		UpgradeDisabled:      a.upgrade.disabled.Load(),
		ReceiptShapeDrift:    a.receiptDriftHost(),
		Capabilities:         []string{"fetch_queue", "event_push_renders:1", "intake_metadata:1", "session_alert:1"},
		Delivery:             offer,
		CannotRenderChannels: !pushReady,
		RenderState:          renderState,
		RenderReason:         renderReason,
		ProtocolVersion:      ipc.ProtocolVersion,
	}); err != nil {
		return err
	}
	raw, err := conn.ReadFrame()
	if err != nil {
		return err
	}
	var ack ipc.HelloAckMsg
	if err := json.Unmarshal(raw, &ack); err != nil {
		return err
	}
	if ack.Op != ipc.OpHelloAck {
		return fmt.Errorf("unexpected broker hello response op %q", ack.Op)
	}
	// Version disagreement is logged, never fatal — see ipc.ProtocolVersion.
	if w := ipc.AdapterProtocolWarning("agy", ack.ProtocolVersion); w != "" {
		log.Print(w)
	}
	if !a.commitBrokerHelloState(conn, ack, markEpochReady) {
		return errors.New("broker connection changed during hello")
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
	return nil
}

func (a *adapter) currentConn() *ipc.Conn {
	a.bmu.Lock()
	defer a.bmu.Unlock()
	if a.conn != nil && a.connHelloPending == a.conn {
		return nil
	}
	return a.conn
}

// rawCurrentConn is reserved for the Hello handshake. Ordinary broker traffic
// must use currentConn so it cannot overtake HelloAck validation.
func (a *adapter) rawCurrentConn() *ipc.Conn {
	a.bmu.Lock()
	defer a.bmu.Unlock()
	return a.conn
}

// currentIdentityEpoch returns the epoch for the currently published broker
// connection. Bare test adapters sometimes install conn directly; treating that
// as a fresh epoch keeps those fixtures faithful to a real connection publish.
func (a *adapter) currentIdentityEpoch() *identityEpoch {
	a.bmu.Lock()
	defer a.bmu.Unlock()
	if a.epoch == nil || a.epoch.conn != a.conn {
		a.epoch = &identityEpoch{conn: a.conn, gate: make(chan struct{})}
		a.epoch.ready.Store(true) // direct/test-installed conn is already usable
	}
	return a.epoch
}

func (a *adapter) isCurrentIdentityEpoch(epoch *identityEpoch) bool {
	a.bmu.Lock()
	defer a.bmu.Unlock()
	if a.epoch == nil || a.epoch.conn != a.conn {
		a.epoch = &identityEpoch{conn: a.conn, gate: make(chan struct{})}
		a.epoch.ready.Store(true)
	}
	return a.epoch == epoch
}

// publishBrokerConnection opens its recovery epoch before making the connection
// visible. An attach that wakes from an older epoch can then only write to its
// captured old connection; it cannot silently adopt this one.
func (a *adapter) publishBrokerConnection(conn *ipc.Conn) {
	a.bmu.Lock()
	a.epoch = &identityEpoch{conn: conn, gate: make(chan struct{})}
	a.conn = conn
	a.connHelloPending = conn
	a.sessionAlertSupported = false
	a.bmu.Unlock()
}

func (a *adapter) markCurrentIdentityEpochReady() {
	a.markBrokerHelloReady(a.rawCurrentConn())
}

func (a *adapter) markBrokerHelloReady(conn *ipc.Conn) bool {
	return a.markBrokerHelloReadyForReplay(conn, "") != nil
}

func (a *adapter) markBrokerHelloReadyForReplay(conn *ipc.Conn, replayedFor string) *identityEpoch {
	a.bmu.Lock()
	defer a.bmu.Unlock()
	if conn == nil || a.conn != conn {
		return nil
	}
	ep := a.epoch
	if replayedFor != "" && ep != nil && ep.conn == conn {
		ep.replayStableID = replayedFor
		ep.recoverFired.Store(true)
	}
	a.markBrokerHelloReadyLocked(conn)
	return ep
}

func (a *adapter) commitBrokerHello(conn *ipc.Conn, ack ipc.HelloAckMsg) bool {
	return a.commitBrokerHelloState(conn, ack, true)
}

func (a *adapter) commitBrokerHelloState(conn *ipc.Conn, ack ipc.HelloAckMsg, markEpochReady bool) bool {
	a.bmu.Lock()
	defer a.bmu.Unlock()
	if conn == nil || a.conn != conn {
		return false
	}
	a.helloAck = ack
	a.brokerVersion.Store(int64(ipc.PeerProtocolVersion(ack.ProtocolVersion)))
	a.sessionAlertSupported = slices.Contains(ack.AcceptedCapabilities, "session_alert:1")
	if markEpochReady {
		a.markBrokerHelloReadyLocked(conn)
	}
	return true
}

func (a *adapter) markBrokerHelloReadyLocked(conn *ipc.Conn) {
	if a.connHelloPending == conn {
		a.connHelloPending = nil
	}
	if a.epoch != nil && a.epoch.conn == conn {
		a.epoch.ready.Store(true)
	}
}

// retireBrokerConnection replaces a lost connection with an already-answered
// unavailable epoch. Wake old waiters promptly; their captured recovery owns
// only the old gate and cannot affect a later reconnect's epoch.
func (a *adapter) retireBrokerConnection() {
	a.bmu.Lock()
	oldConn := a.conn
	oldEpoch := a.epoch
	down := &identityEpoch{gate: make(chan struct{})}
	down.ready.Store(true)
	down.settleOnce.Do(func() { close(down.gate) })
	a.epoch = down
	a.conn = nil
	a.connHelloPending = nil
	a.sessionAlertSupported = false
	a.bmu.Unlock()
	a.deliveryMu.Lock()
	a.deliveryRehello.closing = false
	a.deliveryMu.Unlock()
	if oldConn != nil {
		_ = oldConn.Close()
	}
	if oldEpoch != nil {
		a.settleIdentity(oldEpoch)
	}
}

func (a *adapter) brokerReader(ctx context.Context) {
	for {
		conn := a.currentConn()
		if conn == nil {
			return
		}
		raw, err := conn.ReadFrame()
		if err != nil {
			log.Printf("broker read err: %v — recovering", err)
			if !a.recoverBroker(ctx) {
				log.Printf("broker recovery aborted")
				return
			}
			continue
		}
		op, err := ipc.PeekOp(raw)
		if err != nil {
			continue
		}
		switch op {
		case ipc.OpToolResult:
			a.dispatchToolResult(raw)
		case ipc.OpAttached:
			a.dispatchAttached(raw)
		case ipc.OpReleaseResult:
			a.dispatchReleaseResult(raw)
		case ipc.OpSetOutputRouteResult:
			a.dispatchSetOutputRouteResult(raw)
		case ipc.OpTopicsList:
			a.dispatchTopicsList(raw)
		case ipc.OpFetchQueueResult:
			a.dispatchFetchQueueResult(raw)
		case ipc.OpRetranscribeResult:
			a.dispatchRetranscribeResult(raw)
		case ipc.OpRecoverSessionResult:
			a.dispatchRecoverSessionResult(raw)
		case ipc.OpAskRegistered:
			a.dispatchAskRegistered(raw)
		case ipc.OpAskResult:
			a.dispatchAskResult(raw)
		case ipc.OpDeliver:
			a.handleDeliver(raw)
		case ipc.OpRenderState:
			a.handleDeliveryState(raw)
		case ipc.OpInbound:
			var msg ipc.InboundMsg
			if err := json.Unmarshal(raw, &msg); err == nil {
				if a.holdUpgradeNotice(msg) {
					continue
				}
				if msg.Inbound.Kind == c3types.InboundSystem {
					a.handleSystemInbound(&msg.Inbound)
				} else {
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
				}
			}
		case ipc.OpError:
			var errMsg ipc.ErrorMsg
			_ = json.Unmarshal(raw, &errMsg)
			a.failPendingRouteResults(errMsg.Err)
			log.Printf("broker error: %s", errMsg.Err)
		default:
			// An op this build does not know — normally a NEWER broker (mixed
			// versions are routine after `c3 update`; see ipc.ProtocolVersion).
			// Skipping it is correct: unknown ops are additive by contract. Log
			// it so the skip is VISIBLE — a silent drop is the worst failure
			// mode there is.
			log.Printf("agy: ignoring unknown op %q from broker (this adapter speaks protocol v%d — the broker may be a newer c3 build; restart this CLI to match)", op, ipc.ProtocolVersion)
		}
	}
}

func (a *adapter) handleSystemInbound(in *c3types.Inbound) {
	if in.Event == nil || in.Event.System == nil {
		return
	}
	sys := in.Event.System
	body := fmt.Sprintf("⚠️ [%s] %s: %s", sys.Level, sys.Title, sys.Message)
	if a.transport != nil {
		_ = a.transport.Notify(context.Background(), "notifications/message", map[string]any{
			"level":  "warning",
			"logger": "c3",
			"data":   body,
		})
	}
	if ep, ok := a.pushSnapshot(); ok {
		go func() {
			if err := a.deliverText(context.Background(), ep, body); err != nil {
				log.Printf("system inbound push failed: %v", err)
			}
		}()
	}
	log.Printf("system inbound: %s", body)
}

func (a *adapter) reconnectBroker() (*ipc.Conn, error) {
	a.recoverStarted.Store(true)
	a.wakePendingWithErr("broker reconnect — request canceled")
	a.retireBrokerConnection()

	connect := a.connectBroker
	if a.connectBrokerFn != nil {
		connect = a.connectBrokerFn
	}
	if err := connect(); err != nil {
		return nil, err
	}
	// Reconcile any conversation switch that occurred while disconnected before
	// building OpHello so stale ReceiptShapeDrift and wrong-conversation
	// fetch_receipt offers are never advertised on the new connection.
	a.reconcileDisconnectedConversation()

	conn := a.rawCurrentConn()
	// Keep connHelloPending set and epoch.ready == false until recoverBroker
	// finishes replayLastAttachOn(conn), so toolAttach, recoverLearnedConversation,
	// and conversation switches cannot race ahead of replay.
	if err := a.helloWithReady(false); err != nil {
		a.retireBrokerConnection()
		return nil, err
	}
	return conn, nil
}

const recoverBrokerAdviseAfter = 6

func (a *adapter) recoverBroker(ctx context.Context) bool {
	const (
		base       = 500 * time.Millisecond
		maxBackoff = 30 * time.Second
	)
	a.upgrade.reconnecting.Store(true)
	backoff := base
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			log.Printf("broker recovery canceled (ctx done): %v", err)
			a.finishUpgradeRecovery()
			return false
		}
		conn, err := a.reconnectBroker()
		if err == nil {
			log.Printf("broker reconnected (attempt %d)", attempt)
			a.pushBlocked.Store(false)
			a.clearBrokerDownAdvisory()
			replayedFor, switchedTo := a.replayLastAttachOn(conn)
			ep := a.markBrokerHelloReadyForReplay(conn, replayedFor)
			a.refireRecoverForOnReconnect(ctx, ep, replayedFor, switchedTo)
			a.finishUpgradeRecovery()
			return true
		}
		log.Printf("broker reconnect attempt %d failed: %v (retry in %v)", attempt, err, backoff)
		if attempt >= recoverBrokerAdviseAfter {
			a.adviseBrokerDown(attempt)
		}
		select {
		case <-ctx.Done():
			log.Printf("broker recovery canceled mid-backoff: %v", ctx.Err())
			a.finishUpgradeRecovery()
			return false
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

func (a *adapter) adviseBrokerDown(attempt int) {
	if !a.brokerDownAdvised.CompareAndSwap(false, true) {
		return
	}
	if a.transport == nil {
		return
	}
	sysev := &c3types.SystemEvent{
		Source:  "c3",
		Level:   "warn",
		Title:   "C3 broker unreachable",
		Message: fmt.Sprintf("C3 lost its connection to the broker and could not reconnect after %d attempts. Inbound Telegram messages will NOT arrive until this recovers. Your phone messages won't reach this session meanwhile.", attempt),
	}
	body := "⚠️ SYSTEM: " + sysev.Message
	if err := a.transport.Notify(context.Background(), "notifications/message", map[string]any{
		"level":  "warning",
		"logger": "c3",
		"data":   body,
	}); err != nil {
		log.Printf("broker-down advisory notify failed: %v — %s", err, body)
	}
	log.Printf("broker-down advisory surfaced (attempt %d)", attempt)
}

func (a *adapter) clearBrokerDownAdvisory() {
	a.brokerDownAdvised.Store(false)
}

const (
	// recoverRespTimeout bounds the wait for the broker's RecoverSessionResp
	// (was an inline literal at the one call site).
	recoverRespTimeout = 8 * time.Second
)

// recoverSettleBudget bounds how long a bare attach waits for the recovery
// round-trip to FINISH before refusing with a retryable answer. Deliberately
// longer than
// recoverRespTimeout so it is a genuine backstop rather than the normal exit:
// every ordinary failure inside fireRecover (write error, broker error, response
// timeout) settles the gate by itself well inside this window, so reaching this
// budget means the recovery goroutine is wedged. An explicit attach keeps
// waiting for that already-bounded attempt rather than racing it. A var (not a
// const) so tests can shorten it.
var recoverSettleBudget = recoverRespTimeout + 2*time.Second

var errIdentityStillResolving = errors.New("identity still resolving; retry attach")

func (a *adapter) trySessionRecover(ctx context.Context) {
	if headless, cmdline := headlessAgyRun(); headless {
		log.Printf("recover-session: %s; command_line=%q", headlessAttachDisabledMessage, cmdline)
		a.markIdentitySettled()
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
	a.recoverStarted.Store(true)
	go a.fireRecover(ctx, sid, cwd)
}

// armLateLearnRecovery lets a conversation id learned from now on run the
// recovery startup could not, and catches an id that arrived (over the push
// socket) while startup was still deciding: nothing else would recover it,
// since the presence watcher then sees it as already known. fireRecover's
// per-connection claim keeps a concurrent learn from sending a second one.
func (a *adapter) armLateLearnRecovery() {
	a.learnRecoverArmed.Store(true)
	if a.recoverStarted.Load() {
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
	epoch := a.currentIdentityEpoch()
	if epoch.conn == nil || !epoch.ready.Load() {
		// No usable broker connection: the reconnect path re-fires with a.convID.
		return
	}
	cwd := adapterCWD()
	log.Printf("recover-session: pid=%d conversation %s learned after startup — registering it and re-claiming its topic", os.Getpid(), cid)
	a.recoverStarted.Store(true)
	go a.fireRecover(a.runCtx, cid, cwd)
}

func (a *adapter) refireRecoverOnReconnect(ctx context.Context) {
	a.refireRecoverForOnReconnect(ctx, a.currentIdentityEpoch(), "", "")
}

func (a *adapter) refireRecoverForOnReconnect(ctx context.Context, epoch *identityEpoch, replayedFor, switchedTo string) {
	if epoch == nil {
		epoch = a.currentIdentityEpoch()
	}
	if headless, cmdline := headlessAgyRun(); headless {
		log.Printf("recover-session: %s; command_line=%q", headlessAttachDisabledMessage, cmdline)
		a.settleIdentity(epoch)
		return
	}
	cwd := adapterCWD()
	if replayedFor != "" {
		a.recoverStarted.Store(true)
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
		a.settleIdentity(epoch)
		return
	}
	a.recoverStarted.Store(true)
	go func() {
		a.fireRecoverOnEpoch(ctx, epoch, sid, cwd, false)
	}()
}

// identityGate returns the channel that closes when this session's identity
// question has been answered, creating it on first use. Lazy so an adapter built
// as a bare struct literal (as several tests do) behaves like one from
// newAdapter instead of waiting on a nil channel forever.
func (a *adapter) identityGate() chan struct{} {
	return a.currentIdentityEpoch().gate
}

func (a *adapter) markIdentitySettled() {
	a.settleIdentity(a.currentIdentityEpoch())
}

func (a *adapter) settleIdentity(epoch *identityEpoch) {
	if epoch != nil {
		epoch.settleOnce.Do(func() { close(epoch.gate) })
	}
}

// awaitIdentitySettled blocks until this session's identity question has been
// ANSWERED. Returns immediately when no recovery was ever started. A canceled
// caller aborts. At the settle budget a bare attach is refused because its
// answer depends on identity; an explicit target keeps waiting for the bounded
// recovery attempt and is never raced against a late recover frame.
func (a *adapter) awaitIdentitySettled(ctx context.Context, bare bool) error {
	_, err := a.awaitCurrentIdentityEpoch(ctx, bare)
	return err
}

// awaitCurrentIdentityEpoch waits for the current connection's recovery answer
// and returns that immutable conn+gate pair. If a reconnect replaces it while
// waiting, the old answer is deliberately not enough: chase the new epoch.
func (a *adapter) awaitCurrentIdentityEpoch(ctx context.Context, bare bool) (*identityEpoch, error) {
	epoch := a.currentIdentityEpoch()
	if !a.recoverStarted.Load() {
		if !epoch.ready.Load() {
			return nil, errIdentityStillResolving
		}
		return epoch, nil
	}
	return a.awaitIdentityEpoch(ctx, bare, epoch)
}

// awaitIdentityEpoch is split out so the epoch handoff is directly testable.
func (a *adapter) awaitIdentityEpoch(ctx context.Context, bare bool, epoch *identityEpoch) (*identityEpoch, error) {
	for {
		if err := waitForIdentityEpoch(ctx, bare, epoch.gate); err != nil {
			return nil, err
		}
		if a.isCurrentIdentityEpoch(epoch) {
			return epoch, nil
		}
		epoch = a.currentIdentityEpoch()
	}
}

func waitForIdentityEpoch(ctx context.Context, bare bool, gate <-chan struct{}) error {
	select {
	case <-gate:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(recoverSettleBudget):
		if bare {
			return errIdentityStillResolving
		}
		log.Printf("recover-session: identity still resolving after %v — explicit target will wait for recovery to settle before it is sent", recoverSettleBudget)
	}
	select {
	case <-gate:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *adapter) fireRecover(ctx context.Context, stableID, cwd string) {
	a.fireRecoverOnEpoch(ctx, a.currentIdentityEpoch(), stableID, cwd, false)
}

func (a *adapter) fireRecoverOnEpoch(ctx context.Context, epoch *identityEpoch, stableID, cwd string, alreadyClaimed bool) {
	a.recoverMu.Lock()
	defer a.recoverMu.Unlock()
	if stableID == "" || epoch == nil {
		if alreadyClaimed {
			a.settleIdentity(epoch)
		}
		return
	}
	if !alreadyClaimed {
		if !epoch.ready.Load() || !a.isCurrentIdentityEpoch(epoch) {
			return
		}
		if !epoch.recoverFired.CompareAndSwap(false, true) {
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
	defer a.settleIdentity(epoch)
	if alreadyClaimed && epoch.replayStableID != "" {
		// Window A (LIFO: runs BEFORE settleIdentity closes epoch.gate): if the
		// conversation switched between replayLastAttachOn and
		// markBrokerHelloReady, install the new switch epoch before opening
		// epoch.gate so any waiting toolAttach/download_attachment chases the
		// new epoch instead of racing onto conn under replayedFor.
		defer func() {
			if cur := a.knownConversationID(); cur != "" && cur != epoch.replayStableID && a.isCurrentIdentityEpoch(epoch) {
				a.beginConversationSwitch(cur)
			}
		}()
	}

	startConvEpoch := a.convEpoch.Load()
	respCh := make(chan ipc.RecoverSessionResp, 1)
	a.rsmu.Lock()
	a.rsPending = respCh
	a.rsmu.Unlock()
	defer func() {
		a.rsmu.Lock()
		if a.rsPending == respCh {
			a.rsPending = nil
		}
		a.rsmu.Unlock()
	}()

	conn := epoch.conn
	if conn == nil {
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
		epoch.recoverFired.Store(false)
		log.Printf("recover-session: no broker connection — nothing sent; releasing the once-per-connection guard so a later attempt can register this session")
		return
	}
	req := ipc.RecoverSessionReq{Op: ipc.OpRecoverSession, StableSessionID: stableID, CWD: cwd}
	if err := conn.WriteJSON(req); err != nil {
		// Same as conn == nil: the request never reached the broker, so the guard
		// must not stay set on a recovery that did not happen.
		epoch.recoverFired.Store(false)
		log.Printf("recover session write failed: %v (nothing sent — guard released for a later attempt)", err)
		return
	}
	select {
	case <-ctx.Done():
	case <-time.After(recoverRespTimeout):
		log.Printf("recover session timed out")
	case resp := <-respCh:
		if resp.Err != "" {
			log.Printf("recover session failed: %s", resp.Err)
			return
		}
		if !resp.Recovered {
			log.Printf("recover-session: session=%s registered (no prior attachment to re-claim)", stableID)
			return
		}
		if cur := a.knownConversationID(); cur != "" && cur != stableID {
			log.Printf("recover-session: ignoring recovered route for superseded session=%s (active=%s)", stableID, cur)
			return
		}
		if resp.Channel != channel.BoardChannelName { // a topic-less board would replay as a DM attach
			a.rememberAttachForIdentity(rememberedIdentityReq(cwd, resp.ChatID, resp.TopicID, resp.Group), stableID)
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
	a.amu.Lock()
	oldTopic := a.attachedTopic
	a.lastAttach = nil
	a.lastAttachStableID = ""
	a.clearRouteStateLocked()
	a.amu.Unlock()
	a.registerNudgePending.Store(false)
	a.resetReceiptDiagnostics()
	a.clearFetchObserversForSwitch()
	a.pruneStaleUIQueuesForSwitch(newConvID)
	switchConvEpoch := a.advanceConvEpoch()
	conn := a.currentConn()
	if a.runCtx == nil || conn == nil {
		return
	}
	if headless, _ := headlessAgyRun(); headless {
		return
	}
	epoch := &identityEpoch{conn: conn, gate: make(chan struct{})}
	epoch.ready.Store(true)
	epoch.recoverFired.Store(true)
	var waitPrev <-chan struct{}
	a.bmu.Lock()
	if a.conn == conn && a.connHelloPending != conn && (a.epoch == nil || a.epoch.conn != conn || a.epoch.ready.Load()) {
		old := a.epoch
		if old != nil && old.conn == conn {
			if old.replayStableID != "" {
				// Window B: keep old.gate open and wait for the replayed
				// conversation's OpRecoverSession to land on the broker before
				// sending OpRecoverSession for newConvID.
				waitPrev = old.gate
			} else if old.replayGate != nil {
				waitPrev = old.replayGate
			}
		}
		epoch.replayGate = waitPrev
		a.epoch = epoch
		a.bmu.Unlock()
		if old != nil && (old.conn != conn || old.replayStableID == "") {
			a.settleIdentity(old)
		}
	} else {
		a.bmu.Unlock()
		a.settleIdentity(epoch)
		return
	}
	a.recoverStarted.Store(true)
	go a.onConversationSwitch(newConvID, oldTopic, epoch, switchConvEpoch, waitPrev)
}

// onConversationSwitch updates the broker's stable session identity when
// Antigravity switches to a different conversation on the same adapter process
// (matching Claude Code's /clear and /resume identity-switch behavior).
func (a *adapter) onConversationSwitch(newConvID, oldTopic string, epoch *identityEpoch, convEpoch uint64, waitPrev <-chan struct{}) {
	defer a.settleIdentity(epoch)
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
	conn := epoch.conn
	if conn == nil || a.currentConn() != conn || !a.isCurrentIdentityEpoch(epoch) {
		return
	}
	// Re-clear state once we hold recoverMu and own the current epoch: while
	// this switch waited on waitPrev or recoverMu, brokerReader may have
	// dispatched an older conversation's replayed OpAttached or
	// OpRecoverSessionResult (setting routes and registerNudgePending).
	a.amu.Lock()
	if oldTopic == "" && a.attachedTopic != "" {
		oldTopic = a.attachedTopic
	}
	a.lastAttach = nil
	a.lastAttachStableID = ""
	a.clearRouteStateLocked()
	a.amu.Unlock()
	a.registerNudgePending.Store(false)
	respCh := make(chan ipc.RecoverSessionResp, 1)
	a.rsmu.Lock()
	a.rsPending = respCh
	a.rsmu.Unlock()
	defer func() {
		a.rsmu.Lock()
		if a.rsPending == respCh {
			a.rsPending = nil
		}
		a.rsmu.Unlock()
	}()
	req := ipc.RecoverSessionReq{Op: ipc.OpRecoverSession, StableSessionID: newConvID, CWD: cwd}
	if err := conn.WriteJSON(req); err != nil {
		log.Printf("agy: conversation switch recover write failed: %v", err)
		a.setPendingRecoverNoticeForConvEpoch(renderIdentitySwitchUnattachedNotice(oldTopic, false), convEpoch)
		return
	}
	select {
	case <-a.runCtx.Done():
	case <-time.After(recoverRespTimeout):
		log.Printf("agy: conversation switch recover timed out (conv=%s)", newConvID)
		a.setPendingRecoverNoticeForConvEpoch(renderIdentitySwitchUnattachedNotice(oldTopic, false), convEpoch)
	case resp := <-respCh:
		if resp.Err != "" {
			log.Printf("agy: conversation switch recover failed: %s", resp.Err)
			a.setPendingRecoverNoticeForConvEpoch(renderIdentitySwitchUnattachedNotice(oldTopic, false), convEpoch)
			return
		}
		if cur := a.knownConversationID(); cur != "" && cur != newConvID {
			log.Printf("agy: ignoring switch recovery result for superseded conversation=%s (active=%s)", newConvID, cur)
			return
		}
		if resp.Recovered {
			if resp.Channel != channel.BoardChannelName {
				a.rememberAttachForIdentity(rememberedIdentityReq(cwd, resp.ChatID, resp.TopicID, resp.Group), newConvID)
			} else {
				a.amu.Lock()
				a.lastAttach = nil
				a.lastAttachStableID = ""
				a.amu.Unlock()
			}
			log.Printf("agy: switched conversation=%s -> auto-attached to %q (queued=%d)", newConvID, resp.Name, resp.QueuedCount)
			if text := renderAgyRecoverNotice(resp, a.pushArmed()); text != "" {
				a.setPendingRecoverNoticeForConvEpoch(text, convEpoch)
			}
			a.pushRecoverNotice(resp)
		} else {
			a.amu.Lock()
			a.lastAttach = nil
			a.lastAttachStableID = ""
			a.clearRouteStateLocked()
			a.amu.Unlock()
			a.registerNudgePending.Store(false)
			a.setPendingRecoverNoticeForConvEpoch(renderIdentitySwitchUnattachedNotice(oldTopic, true), convEpoch)
			log.Printf("agy: switched conversation=%s registered (no prior attachment)", newConvID)
		}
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
	name := resp.Name
	if name == "" {
		return ""
	}
	if resp.QueuedCount > 0 {
		noun := "message"
		if resp.QueuedCount != 1 {
			noun = "messages"
		}
		var sb strings.Builder
		fmt.Fprintf(&sb, "C3: auto-attached to %q (resumed session). ~%d %s held — call fetch_queue (limit:\"all\") to drain:",
			name, resp.QueuedCount, noun)
		for _, it := range resp.QueuedSummary {
			preview := it.Preview
			if preview == "" {
				preview = "(" + it.Kind + ")"
			}
			fmt.Fprintf(&sb, "\n  • [%d] %s %s: %s", it.MessageID, it.Sender, it.Kind, preview)
		}
		return sb.String()
	}
	if pushArmed {
		return fmt.Sprintf("C3: auto-attached to %q (resumed session). Live push active.", name)
	}
	return fmt.Sprintf("C3: auto-attached to %q (resumed session). Run `c3-agy-adapter register` once to arm live push, or call `fetch_queue` to read held messages.", name)
}

func (a *adapter) emitRecoverNotice(text string) {
	if a.transport == nil || text == "" {
		return
	}
	_ = a.transport.Notify(context.Background(), "notifications/message", map[string]any{
		"level":  "info",
		"logger": "c3",
		"data":   text,
	})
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
// identityEpoch, convEpoch stays unchanged across same-conversation broker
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

// peekPendingCount performs a non-destructive (Ack=false) fetch_queue
// round-trip to learn the live held count on the recovered route.
func (a *adapter) peekPendingCount(timeout time.Duration) (int, bool) {
	fq := ipc.FetchQueueReq{Op: ipc.OpFetchQueue, ID: strconv.FormatUint(a.nextID.Add(1), 10), Ack: false}
	ch := make(chan ipc.FetchQueueResp, 1)
	a.fqmu.Lock()
	a.fqPending[fq.ID] = ch
	a.fqmu.Unlock()
	defer func() { a.fqmu.Lock(); delete(a.fqPending, fq.ID); a.fqmu.Unlock() }()

	conn := a.currentConn()
	if conn == nil {
		return 0, false
	}
	if err := conn.WriteJSON(fq); err != nil {
		return 0, false
	}
	select {
	case <-time.After(timeout):
		return 0, false
	case resp := <-ch:
		if resp.Err != "" {
			return 0, false
		}
		return len(resp.Messages) + resp.Remaining, true
	}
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
	name := a.currentTopicName()
	if name != "" {
		if n, ok := a.peekPendingCount(livePeekTimeout); ok {
			a.emitRecoverNotice(renderAgyResumeReattachFrame(name, n, a.pushArmed()))
			return
		}
	}
	a.emitRecoverNotice(stored)
}

func (a *adapter) rememberAttach(req ipc.AttachReq) {
	a.rememberAttachForIdentity(req, a.knownConversationID())
}

// rememberAttachForIdentity stores the last successful attach request for
// replay on reconnect and stamps it with the stable conversation id governing
// that attach, so a conversation switch during a broker disconnect never
// replays a stale route onto the new conversation.
func (a *adapter) rememberAttachForIdentity(req ipc.AttachReq, stableID string) {
	a.amu.Lock()
	defer a.amu.Unlock()
	if stableID != "" {
		if cur := a.knownConversationID(); cur != "" && cur != stableID {
			return
		}
	}
	cp := req
	cp.Steal = false
	a.lastAttach = &cp
	a.lastAttachStableID = stableID
}

func routeKeyFor(channel string, chatID int64, topicID *int64) routeKey {
	key := routeKey{channel: channel, chatID: chatID}
	if topicID != nil {
		key.topicID = *topicID
		key.hasTopic = true
	}
	return key
}

func cloneRouteRef(route ipc.RouteRef) ipc.RouteRef {
	copy := route
	if route.TopicID != nil {
		topicID := *route.TopicID
		copy.TopicID = &topicID
	}
	return copy
}

func cloneRouteRefs(routes []ipc.RouteRef) []ipc.RouteRef {
	cloned := make([]ipc.RouteRef, 0, len(routes))
	for _, route := range routes {
		cloned = append(cloned, cloneRouteRef(route))
	}
	return cloned
}

func (a *adapter) setRouteState(routes []ipc.RouteRef, output *ipc.RouteRef) {
	a.amu.Lock()
	defer a.amu.Unlock()
	a.routes = cloneRouteRefs(routes)
	a.routeNames = make(map[routeKey]string, len(routes))
	for _, route := range routes {
		a.routeNames[routeKeyFor(route.Channel, route.ChatID, route.TopicID)] = route.Name
	}
	a.outputRoute = nil
	a.attachedTopic = ""
	if output != nil {
		copy := cloneRouteRef(*output)
		a.outputRoute = &copy
		a.attachedTopic = ipc.FormatRouteRef(copy)
	}
}

func (a *adapter) setOutputRouteState(output *ipc.RouteRef) {
	a.amu.Lock()
	routes := cloneRouteRefs(a.routes)
	a.amu.Unlock()
	a.setRouteState(routes, output)
}

func (a *adapter) clearRouteStateLocked() {
	a.attachedTopic = ""
	a.routes = nil
	a.outputRoute = nil
	a.routeNames = nil
}

func (a *adapter) originTag(in *c3types.Inbound) string {
	a.amu.Lock()
	defer a.amu.Unlock()
	if len(a.routes) <= 1 {
		return ""
	}
	channel := strings.ToLower(in.Channel)
	if channel == "" {
		channel = "unknown"
	}
	if channel == "telegram" {
		if name := a.routeNames[routeKeyFor(in.Channel, in.ChatID, in.TopicID)]; name != "" {
			return "[telegram · " + name + "] "
		}
	}
	return "[" + channel + "] "
}

func (a *adapter) currentTopicName() string {
	a.amu.Lock()
	defer a.amu.Unlock()
	return a.attachedTopic
}

func isBareAttachReq(req ipc.AttachReq) bool {
	return req.Expr == "" && req.Target == "" && req.Name == "" && req.TopicID == nil && !req.Create
}

func rememberedIdentityReq(cwd string, chatID int64, topicID *int64, group string) ipc.AttachReq {
	req := ipc.AttachReq{Op: ipc.OpAttach, CWD: cwd}
	if topicID == nil {
		req.Target = "dm"
		return req
	}
	tid := *topicID
	req.TopicID = &tid
	req.Group = group
	req.ChatID = chatID
	return req
}

func resolvedAttachReq(req ipc.AttachReq, attached ipc.AttachedMsg) ipc.AttachReq {
	if !isBareAttachReq(req) {
		return req
	}
	return rememberedIdentityReq(req.CWD, attached.ChatID, attached.TopicID, attached.Group)
}

// resolveReconnectConversationID resolves the live conversation identity in
// priority order: parent agy's live presence lock, adapter's tracked convID,
// then owner SessionStart handoff. Never call while holding amu.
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
	a.amu.Lock()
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
		a.lastAttach = nil
		a.lastAttachStableID = ""
		a.clearRouteStateLocked()
		a.amu.Unlock()
		a.registerNudgePending.Store(false)
		a.resetReceiptDiagnostics()
		a.clearFetchObserversForSwitch()
		a.adoptReconnectedConversation(liveCID, liveTP)
		a.pruneStaleUIQueuesForSwitch(liveCID)
		a.advanceConvEpoch()
		return liveCID
	}
	a.amu.Unlock()
	return ""
}

func (a *adapter) replayLastAttach() string {
	_, switchedTo := a.replayLastAttachOn(a.currentConn())
	return switchedTo
}

// replayLastAttachOn sends the remembered attach request onto conn only when
// the live conversation still matches its provenance stamp (and has not
// switched while disconnected). Holding amu across the write prevents a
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

	a.amu.Lock()
	prevConv := a.knownConversationID()
	liveCID, liveTP := presenceCID, ""
	if liveCID == "" {
		liveCID = prevConv
	}
	if liveCID == "" {
		liveCID, liveTP = handoffCID, handoffTP
	}
	req := a.lastAttach
	stamp := a.lastAttachStableID
	stampMismatch := liveCID != "" && stamp != "" && stamp != liveCID
	convSwitched := liveCID != "" && prevConv != "" && prevConv != liveCID
	if stampMismatch || convSwitched {
		log.Printf("recover-session: skipped attach replay (stamp=%q prev=%q live=%q)", stamp, prevConv, liveCID)
		a.lastAttach = nil
		a.lastAttachStableID = ""
		a.clearRouteStateLocked()
		a.amu.Unlock()
		a.registerNudgePending.Store(false)
		a.resetReceiptDiagnostics()
		a.clearFetchObserversForSwitch()
		a.adoptReconnectedConversation(liveCID, liveTP)
		a.pruneStaleUIQueuesForSwitch(liveCID)
		a.advanceConvEpoch()
		return "", liveCID
	}
	if req == nil {
		a.amu.Unlock()
		return "", ""
	}
	if conn != nil {
		replay := *req
		replay.Replay = true
		if cwd := adapterCWD(); cwd != "" {
			replay.CWD = cwd
		}
		if err := conn.WriteJSON(replay); err != nil {
			a.amu.Unlock()
			log.Printf("replay attach failed: %v", err)
			return "", ""
		}
		var topicID int64
		if req.TopicID != nil {
			topicID = *req.TopicID
		}
		log.Printf("replayed attach (expr=%q target=%q name=%q topic_id=%d)", req.Expr, req.Target, req.Name, topicID)
		replayedFor = liveCID
		if replayedFor == "" {
			replayedFor = stamp
		}
	}
	a.amu.Unlock()
	return replayedFor, ""
}

func (a *adapter) abandonPendingRouteResult(key string, ch chan ipc.ToolResultMsg) bool {
	a.pmu.Lock()
	defer a.pmu.Unlock()
	current, ok := a.pending[key]
	if !ok {
		return false
	}
	if current != ch {
		return true
	}
	delete(a.pending, key)
	return true
}

func (a *adapter) failPendingRouteResults(message string) {
	if message == "" {
		message = "broker error"
	}
	var waiters []chan ipc.ToolResultMsg
	a.pmu.Lock()
	for _, key := range []string{string(ipc.OpReleaseResult), string(ipc.OpSetOutputRouteResult)} {
		if ch, ok := a.pending[key]; ok {
			delete(a.pending, key)
			waiters = append(waiters, ch)
		}
	}
	a.pmu.Unlock()
	for _, ch := range waiters {
		ch <- ipc.ToolResultMsg{Error: &ipc.ErrorPayload{Code: -32000, Message: message}}
	}
}

func (a *adapter) wakePendingWithErr(msg string) {
	a.pmu.Lock()
	pending := a.pending
	a.pending = map[string]chan ipc.ToolResultMsg{}
	a.pmu.Unlock()
	for _, ch := range pending {
		select {
		case ch <- ipc.ToolResultMsg{Error: &ipc.ErrorPayload{Code: -32000, Message: msg}}:
		default:
		}
	}
	a.wakePendingAskWithErr(msg)
}

func (a *adapter) dispatchToolResult(raw []byte) {
	var msg ipc.ToolResultMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		return
	}
	a.pmu.Lock()
	ch, ok := a.pending[msg.ID]
	delete(a.pending, msg.ID)
	a.pmu.Unlock()
	if ok {
		ch <- msg
	}
}

func (a *adapter) dispatchAttached(raw []byte) {
	var msg ipc.AttachedMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		return
	}
	if msg.OK {
		routes, output := msg.Routes, msg.Output
		if len(routes) == 0 && msg.Channel != "" {
			legacy := ipc.RouteRef{Channel: msg.Channel, ChatID: msg.ChatID, TopicID: msg.TopicID, Name: msg.Name, Group: msg.Group}
			routes, output = []ipc.RouteRef{legacy}, &legacy
		}
		a.setRouteState(routes, output)
		if msg.Capabilities != nil {
			a.bmu.Lock()
			a.helloAck.Capabilities = msg.Capabilities
			a.bmu.Unlock()
		}
	}
	a.pmu.Lock()
	ch, ok := a.pending["attached"]
	delete(a.pending, "attached")
	a.pmu.Unlock()
	if ok {
		ch <- ipc.ToolResultMsg{Result: map[string]any{"_attached": msg}}
	} else if !msg.OK && msg.Err != "" {
		log.Printf("replay attach rejected by broker: %s", msg.Err)
	}
}

func (a *adapter) dispatchReleaseResult(raw []byte) {
	var resp ipc.ReleaseResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		return
	}
	a.pmu.Lock()
	ch, ok := a.pending["release_result"]
	delete(a.pending, "release_result")
	a.pmu.Unlock()
	if ok {
		if resp.OK {
			a.setRouteState(resp.Routes, resp.Output)
			if len(resp.Routes) == 0 {
				a.registerNudgePending.Store(false)
			}
		}
		ch <- ipc.ToolResultMsg{Result: map[string]any{"_release": resp}}
	}
}

func (a *adapter) dispatchSetOutputRouteResult(raw []byte) {
	var resp ipc.SetOutputRouteResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		return
	}
	a.pmu.Lock()
	ch, ok := a.pending["set_output_route_result"]
	delete(a.pending, "set_output_route_result")
	a.pmu.Unlock()
	if ok {
		if resp.OK && resp.Output != nil {
			a.setOutputRouteState(resp.Output)
		}
		ch <- ipc.ToolResultMsg{Result: map[string]any{"_set_output": resp}}
	}
}

func (a *adapter) dispatchTopicsList(raw []byte) {
	var msg ipc.TopicsListMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		return
	}
	a.pmu.Lock()
	ch, ok := a.pending["topics_list"]
	delete(a.pending, "topics_list")
	a.pmu.Unlock()
	if ok {
		ch <- ipc.ToolResultMsg{Result: map[string]any{"_topics_list": msg}}
	}
}

func (a *adapter) dispatchFetchQueueResult(raw []byte) {
	var resp ipc.FetchQueueResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		return
	}
	a.fqmu.Lock()
	ch, ok := a.fqPending[resp.ID]
	delete(a.fqPending, resp.ID)
	a.fqmu.Unlock()
	if ok {
		ch <- resp
	}
}

func (a *adapter) dispatchRetranscribeResult(raw []byte) {
	var resp ipc.RetranscribeResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		return
	}
	a.rtmu.Lock()
	ch, ok := a.rtPending[resp.ID]
	delete(a.rtPending, resp.ID)
	a.rtmu.Unlock()
	if ok {
		ch <- resp
	}
}

func (a *adapter) dispatchRecoverSessionResult(raw []byte) {
	var resp ipc.RecoverSessionResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		return
	}
	if resp.Recovered {
		routes, output := resp.Routes, resp.Output
		if len(routes) == 0 && resp.Channel != "" {
			legacy := ipc.RouteRef{Channel: resp.Channel, ChatID: resp.ChatID, TopicID: resp.TopicID, Name: resp.Name, Group: resp.Group}
			routes, output = []ipc.RouteRef{legacy}, &legacy
		}
		a.setRouteState(routes, output)
		// The broker re-attached this session on its own. Set the register
		// nudge here, with the routes, so an answer that arrives after the
		// recovery's own wait gave up still tells the next turn to arm push —
		// unless live push is already armed.
		if !a.pushArmed() {
			a.registerNudgePending.Store(true)
		}
	} else if len(resp.Routes) > 0 {
		// Not a recovery, but the broker re-claimed recorded boards beside a
		// replayed attach (after a broker restart) and reports the whole set.
		a.setRouteState(resp.Routes, resp.Output)
	}
	a.rsmu.Lock()
	ch := a.rsPending
	a.rsmu.Unlock()
	if ch == nil {
		return
	}
	select {
	case ch <- resp:
	default:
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
							return toolErrorResult(fmt.Sprintf("C3 tool %q refused: conversation %s is running inside another Antigravity process whose active session is %s; use C3 tools only from that conversation's own Antigravity window", params.Name, metaCID, ownerCID)), nil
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
const attachmentReadNote = "\n\nAttachments: to view a photo or file someone sent, call `download_attachment` with its file_id, then `read_file` on the exact path it returns (images render). C3's PreToolUse hook auto-approves that `read_file` for this session and its subagents. If `read_file` still asks for permission (for example after C3 restarted), call `download_attachment` once more (it is served from the cache); if it still asks, tell the user it needs their approval. A voice note served from the STT inbox, and hosts without C3's hooks or on Windows, always ask."

func (a *adapter) buildInstructions() string {
	caps := a.capsOrDefault()
	a.amu.Lock()
	a.initGuidanceChannel = caps.Channel
	a.amu.Unlock()

	var head string
	switch {
	case a.helloAck.NoConfig:
		head = "C3 not yet configured. Run `c3-broker setup` from a shell to provide your Telegram bot token, DM chat id, and at least one group chat id, then restart this Antigravity session."
	case a.helloAck.NoMapping:
		cwd := adapterCWD()
		head = fmt.Sprintf("No saved C3 topic for this session (cwd %q). Call the `attach` tool with no argument: the broker returns a picker of suggested topics — list them for the user and let them choose (never guess), then re-invoke `attach` with the chosen `topic_id` or `name`. Or attach a specific topic directly with `attach(name=\"<name>\")`. Live inbound Telegram/web messages arrive automatically once push is armed (run `c3-agy-adapter register` once after attaching — pass BypassSandbox=true only if sandbox is enabled — if `attach` says live push is not armed yet); `fetch_queue` drains any held backlog.", cwd)
	default:
		head = "C3 connected. Use `attach` to claim a Telegram topic, `reply` to send, and `ask` for blocking Telegram button questions. Live inbound messages arrive automatically once push is armed (run `c3-agy-adapter register` once after attaching — pass BypassSandbox=true only if sandbox is enabled — if `attach` says live push is not armed yet); `fetch_queue` drains any held backlog."
	}
	return head + "\n\nRelay C3 adapter update system notices to the user verbatim." + attachmentReadNote + mode.Combined(caps)
}

func (a *adapter) capsOrDefault() c3types.Capabilities {
	a.bmu.Lock()
	defer a.bmu.Unlock()
	if a.helloAck.Capabilities != nil {
		return *a.helloAck.Capabilities
	}
	return c3types.Capabilities{}
}

func (a *adapter) toolForward(name string) mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args, err := decodeArgs(req.Params.Arguments)
		if err != nil {
			return nil, fmt.Errorf("invalid params: %w", err)
		}
		conn := a.currentConn()
		if name == "download_attachment" {
			// The broker records a download for the conversation it is told
			// about, so a pending recovery or conversation switch settles
			// first (as attach does), and the call goes on the connection that
			// settled it.
			epoch, err := a.awaitCurrentIdentityEpoch(ctx, false)
			switch {
			case err == nil:
				conn = epoch.conn
			case errors.Is(err, errIdentityStillResolving):
				conn = nil // the broker hello has not finished
			default:
				return toolErrorResult("canceled"), nil
			}
		}
		id := strconv.FormatUint(a.nextID.Add(1), 10)
		ch := make(chan ipc.ToolResultMsg, 1)
		a.pmu.Lock()
		a.pending[id] = ch
		a.pmu.Unlock()
		defer func() { a.pmu.Lock(); delete(a.pending, id); a.pmu.Unlock() }()

		if conn == nil {
			return toolErrorResult("broker reconnecting — retry " + name + " in a moment"), nil
		}
		if err := conn.WriteJSON(ipc.ToolCallReq{Op: ipc.OpToolCall, ID: id, Name: name, Args: args}); err != nil {
			return toolErrorResult("broker write: " + err.Error()), nil
		}
		select {
		case <-ctx.Done():
			return toolErrorResult("canceled"), nil
		case <-time.After(120 * time.Second):
			return toolErrorResult(name + " timeout"), nil
		case res := <-ch:
			if res.Error != nil {
				return toolErrorResult(res.Error.Message), nil
			}
			return mapResult(res.Result), nil
		}
	}
}

func (a *adapter) toolAttach(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	if headless, cmdline := headlessAgyRun(); headless {
		log.Printf("attach: %s; command_line=%q", headlessAttachDisabledMessage, cmdline)
		return toolErrorResult(headlessAttachDisabledMessage), nil
	}
	args, err := decodeArgs(req.Params.Arguments)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	cwd := adapterCWD()
	attachReq := ipc.AttachReq{Op: ipc.OpAttach, CWD: cwd}
	if v, ok := args["expr"].(string); ok {
		attachReq.Expr = v
	}
	if v, ok := args["target"].(string); ok {
		attachReq.Target = v
	}
	if v, ok := args["name"].(string); ok {
		attachReq.Name = v
	}
	if v, ok := args["group"].(string); ok {
		attachReq.Group = v
	}
	if v, ok := args["create"].(bool); ok {
		attachReq.Create = v
	}
	if v, ok := args["steal"].(bool); ok {
		attachReq.Steal = v
	}
	if v, ok := args["add"].(bool); ok {
		attachReq.Add = v
	}
	if v, ok := args["policy_rejected"].(bool); ok {
		attachReq.PolicyRejected = v
	}
	if v, ok := args["topic_id"]; ok {
		switch x := v.(type) {
		case float64:
			id := int64(x)
			attachReq.TopicID = &id
		case int64:
			attachReq.TopicID = &x
		}
	}

	// Register stable session id before attach. fireRecover is a no-op when a
	// recover already fired on this connection (its CompareAndSwap), so this is
	// safe to call unconditionally — but a no-op RETURN is not an answer: the
	// recover that DID fire may still be in flight, and the attach below is
	// ANSWERED from the identity it is carrying. Wait for the identity question
	// to be settled before the attach goes on the wire.
	sid := a.currentConversationID()
	if sid != "" {
		a.recoverStarted.Store(true)
		a.fireRecover(ctx, sid, cwd)
	}
	epoch, err := a.awaitCurrentIdentityEpoch(ctx, isBareAttachReq(attachReq))
	if err != nil {
		if errors.Is(err, errIdentityStillResolving) {
			return toolErrorResult(err.Error()), nil
		}
		return toolErrorResult("canceled"), nil
	}
	attachStableID, _ := a.resolveReconnectConversationID()
	if attachStableID == "" {
		attachStableID = sid
	}

	ch := make(chan ipc.ToolResultMsg, 1)
	a.pmu.Lock()
	a.pending["attached"] = ch
	a.pmu.Unlock()

	// Use the connection that answered the epoch we just waited on. Reading the
	// latest connection here would let an old waiter adopt a freshly reconnected
	// broker before that broker learned this session's stable identity.
	conn := epoch.conn
	if conn == nil {
		a.pmu.Lock()
		delete(a.pending, "attached")
		a.pmu.Unlock()
		return toolErrorResult("broker reconnecting — retry attach in a moment"), nil
	}

	if err := conn.WriteJSON(attachReq); err != nil {
		a.pmu.Lock()
		delete(a.pending, "attached")
		a.pmu.Unlock()
		return toolErrorResult("broker write: " + err.Error()), nil
	}
	select {
	case <-ctx.Done():
		return toolErrorResult("canceled"), nil
	case res := <-ch:
		attached, _ := res.Result["_attached"].(ipc.AttachedMsg)
		// A board is never remembered for replay or shown as the title: recovery restores it.
		if attached.OK && attached.Channel != channel.BoardChannelName {
			a.rememberAttachForIdentity(resolvedAttachReq(attachReq, attached), attachStableID)
			termtitle.EmitAttach(&attached)
		}
		text := ipc.FormatAttached(&attached)
		if attached.OK && attached.Capabilities != nil {
			attachedChannel := attached.Capabilities.Channel
			if attachedChannel == "" {
				attachedChannel = attached.Channel
			}
			a.amu.Lock()
			initCh := a.initGuidanceChannel
			a.amu.Unlock()
			if initCh == "" || attachedChannel != initCh {
				text += "\n\n" + capability.GuidanceFor(*attached.Capabilities)
			}
		}
		if summary := a.renderDeliveryBacklog(attached.QueuedCount, attached.QueuedSummary, attached.Name); summary != "" {
			text += "\n\n" + summary
		}
		if attached.OK {
			if a.pushArmed() {
				text += "\n\nLive push active: incoming messages will arrive automatically."
			} else {
				text += "\n\nLive push is not armed yet for this session. Run `c3-agy-adapter register` once (with BypassSandbox=true only if sandbox is enabled) to enable automatic inbound delivery."
			}
		}
		return toolTextResult(text), nil
	}
}

func (a *adapter) toolTopics(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	ch := make(chan ipc.ToolResultMsg, 1)
	a.pmu.Lock()
	a.pending["topics_list"] = ch
	a.pmu.Unlock()
	conn := a.currentConn()
	if conn == nil {
		a.pmu.Lock()
		delete(a.pending, "topics_list")
		a.pmu.Unlock()
		return toolErrorResult("broker reconnecting — retry topics in a moment"), nil
	}
	if err := conn.WriteJSON(ipc.ListTopicsReq{Op: ipc.OpListTopics}); err != nil {
		a.pmu.Lock()
		delete(a.pending, "topics_list")
		a.pmu.Unlock()
		return toolErrorResult("broker write: " + err.Error()), nil
	}
	select {
	case <-ctx.Done():
		return toolErrorResult("canceled"), nil
	case res := <-ch:
		list, _ := res.Result["_topics_list"].(ipc.TopicsListMsg)
		return toolTextResult(ipc.FormatTopics(&list)), nil
	}
}

func (a *adapter) toolDetach(ctx context.Context, call *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args := map[string]any{}
	if call != nil {
		var err error
		args, err = decodeArgs(call.Params.Arguments)
		if err != nil {
			return nil, fmt.Errorf("invalid params: %w", err)
		}
	}
	target, _ := args["target"].(string)
	conn := a.currentConn()
	if conn == nil {
		return toolErrorResult("broker reconnecting — retry detach in a moment"), nil
	}
	if !ipc.ProtocolStateChangesCompatible(int(a.brokerVersion.Load())) {
		return toolErrorResult("detach refused: broker protocol is outside the state-change compatibility window; restart the CLI"), nil
	}
	releaseReq := ipc.ReleaseReq{Op: ipc.OpRelease, Target: target}
	if target != "" {
		ch := make(chan ipc.ToolResultMsg, 1)
		a.pmu.Lock()
		a.pending["release_result"] = ch
		a.pmu.Unlock()
		if err := conn.WriteJSON(releaseReq); err != nil {
			a.pmu.Lock()
			delete(a.pending, "release_result")
			a.pmu.Unlock()
			return toolErrorResult("broker write: " + err.Error()), nil
		}
		res, waitErr := mcptools.WaitRouteResult(ctx, a.routeResultTimeout, ch, func() bool {
			return a.abandonPendingRouteResult("release_result", ch)
		})
		if waitErr != nil {
			if errors.Is(waitErr, mcptools.ErrRouteResultTimeout) {
				return toolErrorResult(waitErr.Error()), nil
			}
			return toolErrorResult("canceled"), nil
		}
		if res.Error != nil {
			return toolErrorResult(res.Error.Message), nil
		}
		resp, _ := res.Result["_release"].(ipc.ReleaseResp)
		if resp.Err != "" {
			return toolErrorResult(resp.Err), nil
		}
		return toolTextResult(ipc.FormatRelease(target, resp)), nil
	}
	if err := conn.WriteJSON(releaseReq); err != nil {
		return toolErrorResult("broker write: " + err.Error()), nil
	}
	a.amu.Lock()
	a.lastAttach = nil
	a.lastAttachStableID = ""
	a.clearRouteStateLocked()
	a.amu.Unlock()
	a.registerNudgePending.Store(false)
	termtitle.Clear()
	return toolTextResult("detached successfully"), nil
}

func (a *adapter) toolSetOutput(ctx context.Context, call *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args, err := decodeArgs(call.Params.Arguments)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	target, _ := args["target"].(string)
	conn := a.currentConn()
	if conn == nil {
		return toolErrorResult("broker reconnecting — retry output in a moment"), nil
	}
	if !ipc.ProtocolStateChangesCompatible(int(a.brokerVersion.Load())) {
		return toolErrorResult("output refused: broker protocol is outside the state-change compatibility window; restart the CLI"), nil
	}
	ch := make(chan ipc.ToolResultMsg, 1)
	a.pmu.Lock()
	a.pending["set_output_route_result"] = ch
	a.pmu.Unlock()
	if err := conn.WriteJSON(ipc.SetOutputRouteReq{Op: ipc.OpSetOutputRoute, Target: target}); err != nil {
		a.pmu.Lock()
		delete(a.pending, "set_output_route_result")
		a.pmu.Unlock()
		return toolErrorResult("broker write: " + err.Error()), nil
	}
	res, waitErr := mcptools.WaitRouteResult(ctx, a.routeResultTimeout, ch, func() bool {
		return a.abandonPendingRouteResult("set_output_route_result", ch)
	})
	if waitErr != nil {
		if errors.Is(waitErr, mcptools.ErrRouteResultTimeout) {
			return toolErrorResult(waitErr.Error()), nil
		}
		return toolErrorResult("canceled"), nil
	}
	if res.Error != nil {
		return toolErrorResult(res.Error.Message), nil
	}
	resp, _ := res.Result["_set_output"].(ipc.SetOutputRouteResp)
	if resp.Err != "" {
		return toolErrorResult(resp.Err), nil
	}
	return toolTextResult(ipc.FormatSetOutputRoute(resp)), nil
}

func (a *adapter) toolFetchQueue(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args, err := decodeArgs(req.Params.Arguments)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	fq := ipc.FetchQueueReq{Op: ipc.OpFetchQueue, ID: strconv.FormatUint(a.nextID.Add(1), 10), Ack: true}
	if v, ok := args["channel"].(string); ok {
		fq.Channel = v
	}
	if v, ok := args["ack"].(bool); ok {
		fq.Ack = v
	}
	fq.Limit, fq.All = parseFetchLimit(args["limit"])
	if a.fetchReceiptAccepted() {
		return a.toolAttemptFetch(ctx, fq)
	}

	ch := make(chan ipc.FetchQueueResp, 1)
	a.fqmu.Lock()
	a.fqPending[fq.ID] = ch
	a.fqmu.Unlock()
	defer func() { a.fqmu.Lock(); delete(a.fqPending, fq.ID); a.fqmu.Unlock() }()

	conn := a.currentConn()
	if conn == nil {
		return toolErrorResult("broker reconnecting — retry fetch_queue in a moment"), nil
	}
	if err := conn.WriteJSON(fq); err != nil {
		return toolErrorResult("broker write: " + err.Error()), nil
	}
	select {
	case <-ctx.Done():
		return toolErrorResult("canceled"), nil
	case <-time.After(120 * time.Second):
		return toolErrorResult("fetch_queue timeout"), nil
	case resp := <-ch:
		if resp.Err != "" {
			return toolErrorResult(resp.Err), nil
		}
		if fq.Ack {
			a.pushBlocked.Store(false)
		}
		return toolTextResult(a.renderFetchedMessages(resp.Messages, resp.Remaining, a.currentTopicName())), nil
	}
}

func (a *adapter) toolRetranscribe(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args, err := decodeArgs(req.Params.Arguments)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	fileID, _ := args["file_id"].(string)
	if fileID == "" {
		return toolErrorResult("retranscribe: file_id is required"), nil
	}
	rt := ipc.RetranscribeReq{Op: ipc.OpRetranscribe, ID: strconv.FormatUint(a.nextID.Add(1), 10), FileID: fileID}
	if v, ok := args["message_id"].(float64); ok {
		rt.MessageID = int64(v)
	}
	ch := make(chan ipc.RetranscribeResp, 1)
	a.rtmu.Lock()
	a.rtPending[rt.ID] = ch
	a.rtmu.Unlock()
	defer func() { a.rtmu.Lock(); delete(a.rtPending, rt.ID); a.rtmu.Unlock() }()

	conn := a.currentConn()
	if conn == nil {
		return toolErrorResult("broker reconnecting — retry retranscribe in a moment"), nil
	}
	if err := conn.WriteJSON(rt); err != nil {
		return toolErrorResult("broker write: " + err.Error()), nil
	}
	select {
	case <-ctx.Done():
		return toolErrorResult("canceled"), nil
	case <-time.After(120 * time.Second):
		return toolErrorResult("retranscribe timeout"), nil
	case resp := <-ch:
		if resp.Err != "" {
			return toolErrorResult(resp.Err), nil
		}
		return toolTextResult("re-transcribed: Fresh transcript: " + resp.Text), nil
	}
}

func (a *adapter) registerTools(srv *mcp.Server) {
	caps := a.capsOrDefault()
	tools := []struct {
		tool    *mcp.Tool
		handler mcp.ToolHandler
	}{
		{
			tool: &mcp.Tool{
				Name:        "attach",
				Description: "Attach this session to a Telegram topic. Empty = silently re-attach this session's own topic, or (first time) show a picker. Prefix a target with `+` (e.g. expr `+web`, `+c3`) to ADD it to your held routes and make it the output route, instead of switching (the default). Structured: `add=true`. `target='dm'` for DM. `name='X'` for a topic name. `topic_id=N` to claim a known thread. `create=true` to confirm creation. `steal=true` only after user-confirmed force_steal. Expr `+board:<name>` makes or re-holds a live board that only this session can hold; the result gives its link and the rules for answering on it.",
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
				Description: "Send a Telegram reply to the currently-attached topic. The `text` is markdown — use formatting (lists, tables, code blocks, bold, block quotes) whenever it makes the reply easier to read; keep one-line answers plain. Attach media via the `media` array: kind=\"file\" delivers the ORIGINAL bytes (PDFs, logs); kind=\"photo\" is a COMPRESSED in-chat preview; also video/audio/voice/animation. Each item is sent as its own message after the text.",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"text":     map[string]any{"type": "string"},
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
				Description: "Edit a previously-sent Telegram message. To edit a message you sent with a `channel` override, pass the SAME `channel` — message ids are per-route.",
				InputSchema: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"message_id": map[string]any{"type": "integer"},
						"text":       map[string]any{"type": "string"},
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
				Description: "Force-close a poll you sent and read its final aggregate tally (counts per option + total voters). Pass the `message_id` returned when you sent the poll. Poll-close events arrive automatically when live push is armed (via `c3-agy-adapter register`); while pull-only, channel events are not queued and cannot be recovered via `fetch_queue`, so stop_poll is always the deterministic way to read the tally.",
				InputSchema: mcptools.StopPollToolSchema(),
			},
			handler: a.toolForward("stop_poll"),
		},
		{
			tool: &mcp.Tool{
				Name:        "download_attachment",
				Description: "Download a Telegram file by file_id; returns the local path.",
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
				Name:        "detach",
				Description: "Bare = release ALL your routes. `target=<web|telegram|topic-name>` releases just that one held route; if it was your output route, output falls back to your most-recently-added remaining route.",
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

// parseFetchLimit normalizes the `limit` tool argument into (limit, all). The
// agent may pass "all" (drain everything, case-insensitive), a JSON number, OR a
// numeric STRING like "5" (some MCP clients serialize an integer field as a
// string). A parseable numeric value is honored and clamped to [1,50]; "all"
// sets All; anything unparseable (or absent) yields the spec default of 3. It
// NEVER returns a negative Limit — the broker worker treats a negative limit as
// the consume-ALL sentinel (internal/broker/queue_dispatch.go), so clamping here
// is what protects the durable queue from a stray limit:-1 draining it. Pure +
// unit-tested. (Parity with the Grok/Claude adapters' parseFetchLimit.)
func parseFetchLimit(v any) (limit int, all bool) {
	return mcptools.ParseFetchLimit(v)
}

func renderBacklogSummary(count int, items []ipc.QueuedItem, route string) string {
	if count <= 0 {
		return ""
	}
	var sb strings.Builder
	if route != "" {
		fmt.Fprintf(&sb, "📨 %d message(s) for topic %q were held while no session was attached. Call `fetch_queue` (limit:3 or \"all\") to retrieve them.", count, route)
	} else {
		fmt.Fprintf(&sb, "📨 %d message(s) were held while no session was attached. Call `fetch_queue` (limit:3 or \"all\") to retrieve them.", count)
	}
	for _, it := range items {
		preview := it.Preview
		if preview == "" {
			preview = "(" + it.Kind + ")"
		}
		fmt.Fprintf(&sb, "\n  • [%d] %s %s: %s", it.MessageID, it.Sender, it.Kind, preview)
	}
	if count > len(items) {
		fmt.Fprintf(&sb, "\n  …and %d more", count-len(items))
	}
	return sb.String()
}

func pendingNudge(n int, route string) string {
	if route != "" {
		return fmt.Sprintf("(%d pending for topic %q — call `fetch_queue`)", n, route)
	}
	return fmt.Sprintf("(%d pending — call `fetch_queue`)", n)
}

func renderFetchedMessages(msgs []c3types.Inbound, remaining int, route string) string {
	if len(msgs) == 0 {
		return "c3 queue is empty"
	}
	blocks := make([]string, 0, len(msgs))
	for i := range msgs {
		blocks = append(blocks, renderQueuedInbound(&msgs[i]))
	}
	out := strings.Join(blocks, "\n\n")
	// #55 (2026-07-24): the per-message attachment block is trimmed to kind +
	// file_id; the "how to open it" instruction is shown ONCE per batch.
	if c3types.InboundsHaveAttachment(msgs) {
		out = c3types.AttachmentFetchHint + "\n\n" + out
	}
	if remaining > 0 {
		out += "\n\n" + pendingNudge(remaining, route)
	}
	return out
}

func (a *adapter) renderFetchedMessages(msgs []c3types.Inbound, remaining int, route string) string {
	if len(msgs) == 0 {
		return renderFetchedMessages(msgs, remaining, route)
	}
	blocks := make([]string, 0, len(msgs))
	for i := range msgs {
		blocks = append(blocks, a.originTag(&msgs[i])+c3types.RenderQueuedInbound(&msgs[i]))
	}
	out := strings.Join(blocks, "\n\n")
	if c3types.InboundsHaveAttachment(msgs) {
		out = c3types.AttachmentFetchHint + "\n\n" + out
	}
	if remaining > 0 {
		out += "\n\n" + pendingNudge(remaining, route)
	}
	return out
}

// renderQueuedInbound renders one queued message for fetch_queue output in the
// trimmed form approved 2026-07-24 (task #55): bare message text, then a compact
// metadata line (sender, message_id, reply context, kind+file_id attachment
// reference). The shared c3types renderer keeps this byte-identical across every
// adapter.
func renderQueuedInbound(in *c3types.Inbound) string {
	return c3types.RenderQueuedInbound(in)
}

func decodeArgs(raw json.RawMessage) (map[string]any, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return map[string]any{}, nil
	}
	var args map[string]any
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, err
	}
	if args == nil {
		args = map[string]any{}
	}
	return args, nil
}

func toolErrorResult(msg string) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		Content: []mcp.Content{
			&mcp.TextContent{
				Text: "Error: " + msg,
			},
		},
		IsError: true,
	}
}

func toolTextResult(text string) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		Content: []mcp.Content{
			&mcp.TextContent{
				Text: text,
			},
		},
	}
}

// mapResult converts a broker-returned result map into a CallToolResult. The
// broker always returns the standard MCP shape
// `{"content":[{"type":"text","text":…}]}` (internal/broker/dispatch.go mcpText)
// — never a top-level "text" key — so we translate each content element into an
// SDK text block. The JSON-encoded dump is kept ONLY as the true fallback for
// when "content" is absent or malformed. (Parity with the Grok/Claude adapters'
// toolResultFromMap.)
func mapResult(result map[string]any) *mcp.CallToolResult {
	if result == nil {
		return toolTextResult("")
	}
	if contentRaw, ok := result["content"]; ok {
		if items, ok := contentRaw.([]any); ok {
			var blocks []mcp.Content
			for _, item := range items {
				m, ok := item.(map[string]any)
				if !ok {
					continue
				}
				text, _ := m["text"].(string)
				blocks = append(blocks, &mcp.TextContent{Text: text})
			}
			if len(blocks) > 0 {
				return &mcp.CallToolResult{Content: blocks}
			}
		}
	}
	// Fallback: JSON-encode the whole result map.
	enc, err := json.Marshal(result)
	if err != nil {
		return toolErrorResult("marshal result: " + err.Error())
	}
	return toolTextResult(string(enc))
}
