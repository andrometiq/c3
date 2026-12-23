package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/spawn"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Bump upgradeContractEpoch and update the hashes whenever cached capabilities,
// tool names, schemas, or descriptions require a real MCP reconnect.
// TestUpgradeToolContract pins upgradeToolContract to the SDK tools/list output.
const upgradeContractEpoch = "2"
const upgradeToolContract = "6633b950147f3867b32463baae852e82c9e27e567bf3b843cb0b0811fa3a7392"
const upgradeContractMarker = "C3_MCP_CONTRACT_V1:a915581e9f5cfb2bf42f121ffc67feec047cd3082bff34702c3f3f503721b569:"

func upgradeContract() string {
	return strings.TrimSuffix(strings.TrimPrefix(upgradeContractMarker, "C3_MCP_CONTRACT_V1:"), ":")
}

const (
	upgradeResumeEnv    = "C3_MCP_RESUME_STATE"
	upgradeDrainTimeout = 30 * time.Second
	upgradeRetryDelay   = 15 * time.Second
	upgradeMaxTries     = 3
)

type adapterUpgrade struct {
	reconnecting atomic.Bool
	reported     bool
	waitingHello bool
	noticeMu     sync.Mutex
	notice       string
	mu           sync.Mutex
	wire         *upgradeTransport
	hint         *ipc.UpgradeHint
	deadline     time.Time
	retryAt      time.Time
	tries        int
	disabled     atomic.Bool
	quiescing    atomic.Bool
	resumed      bool
	exec         func(string, []string, []string) error
	read         func(string) (buildidentity.Installed, error)
}

type pushEndpointResume struct {
	LSAddress      string `json:"ls_address,omitempty"`
	CSRFToken      string `json:"csrf_token,omitempty"`
	ConversationID string `json:"conversation_id,omitempty"`
	AppDataDir     string `json:"app_data_dir,omitempty"`
	AgentAPIExe    string `json:"agentapi_exe,omitempty"`
}

type upgradeResumeState struct {
	Receipts             receiptDiagnostics     `json:"receipts,omitempty"`
	Contract             string                 `json:"contract"`
	MCP                  mcp.ServerSessionState `json:"mcp"`
	Routes               []ipc.RouteRef         `json:"routes,omitempty"`
	Output               *ipc.RouteRef          `json:"output,omitempty"`
	Attach               *ipc.AttachReq         `json:"attach,omitempty"`
	AttachStableID       string                 `json:"attach_stable_id,omitempty"`
	Guidance             string                 `json:"guidance,omitempty"`
	ConvID               string                 `json:"conv_id,omitempty"`
	TranscriptPath       string                 `json:"transcript_path,omitempty"`
	Push                 pushEndpointResume     `json:"push,omitempty"`
	PreInvHookSeen       bool                   `json:"pre_inv_hook_seen,omitempty"`
	RegisterNudgePending bool                   `json:"register_nudge_pending,omitempty"`
	UnreapedChildren     []int                  `json:"unreaped_children,omitempty"`
}

func (a *adapter) restoreUpgrade(args []string) (*mcp.ServerSessionOptions, error) {
	resume := false
	for _, arg := range args {
		if arg == "--mcp-resume" {
			resume = true
		}
	}
	if !resume {
		return nil, nil
	}
	encoded := os.Getenv(upgradeResumeEnv)
	_ = os.Unsetenv(upgradeResumeEnv)
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, err
	}
	var state upgradeResumeState
	if err = json.Unmarshal(raw, &state); err != nil {
		return nil, fmt.Errorf("invalid MCP resume state: %w", err)
	}
	spawn.Adopt(state.UnreapedChildren)
	if state.Contract != upgradeContract() || state.MCP.InitializeParams == nil || state.MCP.InitializedParams == nil {
		return nil, fmt.Errorf("incompatible MCP resume state")
	}
	convID := state.ConvID
	transcriptPath := state.TranscriptPath
	push := pushEndpoint{
		lsAddress:      state.Push.LSAddress,
		csrfToken:      state.Push.CSRFToken,
		conversationID: state.Push.ConversationID,
		appDataDir:     state.Push.AppDataDir,
		agentAPIExe:    state.Push.AgentAPIExe,
	}
	foreignConv := false
	checkCID := convID
	if checkCID == "" {
		checkCID = push.conversationID
	}
	if checkCID == "" {
		checkCID = state.AttachStableID
	}
	if ownerCID, disagrees := ownerConversationDisagrees(checkCID); disagrees {
		log.Printf("agy: upgrade restore discarded foreign conv_id=%s (parent agy owns %s)", checkCID, ownerCID)
		foreignConv = true
		convID = ownerCID
		transcriptPath = ""
		if push.lsAddress != "" {
			push.conversationID = ownerCID
		} else {
			push.conversationID = ""
		}
	} else if push.conversationID != "" && push.conversationID != convID {
		if ownerCID, disagrees := ownerConversationDisagrees(push.conversationID); disagrees {
			log.Printf("agy: upgrade restore discarded foreign push conv_id=%s (parent agy owns %s)", push.conversationID, ownerCID)
			push.conversationID = ownerCID
		}
	}
	if push.lsAddress != "" && ownerLSAddressDisagrees(push.lsAddress) {
		log.Printf("agy: upgrade restore discarded foreign ls_address=%s (parent agy pid=%d) — will re-arm on next PreInvocation or register", push.lsAddress, startupParentPID)
		push = pushEndpoint{}
	}
	if !foreignConv {
		a.SetRouteState(state.Routes, state.Output)
		a.RouteMu.Lock()
		a.LastAttach = state.Attach
		a.lastAttachStableID = state.AttachStableID
		a.RouteMu.Unlock()
	}
	a.RouteMu.Lock()
	a.initGuidanceChannel = state.Guidance
	a.RouteMu.Unlock()
	receipts := state.Receipts
	if receipts.HostVersion == "" && state.MCP.InitializeParams.ClientInfo != nil {
		receipts.HostVersion = ipc.ReceiptHostVersion(state.MCP.InitializeParams.ClientInfo.Version)
	}
	if foreignConv {
		receipts = receiptDiagnostics{HostVersion: receipts.HostVersion}
	}
	a.deliveryMu.Lock()
	a.receiptDiagnostics = receipts
	a.receiptDriftSent = nil
	a.deliveryMu.Unlock()
	a.pushMu.Lock()
	a.convID = convID
	a.transcriptPath = transcriptPath
	a.push = push
	a.pushMu.Unlock()
	if !foreignConv && state.RegisterNudgePending && !a.pushArmed() {
		a.registerNudgePending.Store(true)
	}
	a.preInvHookSeen.Store(state.PreInvHookSeen)
	a.upgrade.resumed = true
	a.dispatched.Store(true)
	a.mcpReady.Store(true)
	if a.upgrade.wire != nil {
		a.upgrade.wire.state = state.MCP
	}
	log.Printf("agy adapter resumed after upgrade (build %s, push_armed=%v)", buildidentity.Current(), a.pushArmed())
	return &mcp.ServerSessionOptions{State: &state.MCP}, nil
}

func (a *adapter) acceptUpgrade(hint *ipc.UpgradeHint) {
	if hint == nil || hint.Build == buildidentity.Current() || a.upgrade.disabled.Load() {
		a.upgrade.mu.Lock()
		a.upgrade.hint = nil
		a.upgrade.quiescing.Store(false)
		a.upgrade.mu.Unlock()
		return
	}
	u := &a.upgrade
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.hint == nil || u.hint.Build != hint.Build {
		u.tries = 0
	}
	u.reported = false
	u.waitingHello = false
	u.hint = hint
	u.deadline = time.Now().Add(upgradeDrainTimeout)
	u.retryAt = time.Time{}
	u.quiescing.Store(true)
}

func (a *adapter) upgradePollLoop(ctx context.Context) {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-tick.C:
			a.publishReceiptDrift()
			a.flushUpgradeNotice()
			a.reportDeliveryFacts()
			a.pollFetchReceipts()
			if !a.deliveryAccepted.Load() {
				a.pollDeliveryRehello(a.deliveryFacts(), now, a.deliveryFetchEligible())
			} else {
				a.pollDeliveryFetchUpgrade(now)
			}
			a.pollUpgrade(now)
		}
	}
}

func (a *adapter) pollUpgrade(now time.Time) {
	u := &a.upgrade
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.hint == nil || u.waitingHello {
		return
	}
	if !u.retryAt.IsZero() {
		if !now.Before(u.retryAt) {
			a.withUpgradeRehelloIdle(func() {
				if c := a.currentConn(); c != nil {
					u.waitingHello = true
					u.quiescing.Store(true)
					if u.wire != nil {
						u.wire.resumeReads = make(chan struct{})
					}
					_ = c.Close()
				}
			})
		}
		return
	}
	if !u.reported {
		if a.reportDeliveryFacts() {
			u.reported = true
		}
	}
	reason := a.tryUpgrade(u.hint)
	if reason == "" {
		u.hint = nil
		return
	}
	if now.Before(u.deadline) && !u.disabled.Load() {
		return
	}
	log.Printf("agy upgrade postponed: %s", reason)
	u.tries++
	u.quiescing.Store(false)
	a.reportDeliveryFacts()
	if u.tries >= upgradeMaxTries || u.disabled.Load() {
		u.disabled.Store(true)
		u.retryAt = now
		return
	}
	u.retryAt = now.Add(upgradeRetryDelay)
}

func (a *adapter) tryUpgrade(hint *ipc.UpgradeHint) string {
	u := &a.upgrade
	if u.reconnecting.Load() {
		return "broker recovery in flight"
	}
	if !upgradeSupported || u.wire == nil {
		return "self-exec unsupported"
	}
	if !a.recoverMu.TryLock() {
		return "session recovery in flight"
	}
	defer a.recoverMu.Unlock()
	if a.activeDeliveryCount() != 0 || a.pendingFetchObserverCount() != 0 {
		return "negotiated delivery in flight"
	}
	if len(a.pushCh) != 0 || a.pushInFlight.Load() != 0 {
		return "legacy push in flight"
	}
	if a.pushActive.Load() != 0 {
		return "push control request in flight"
	}
	if a.pendingAskCount() != 0 {
		return "blocking ask in flight"
	}
	a.uiMu.Lock()
	uiBusy := len(a.uiQueue) != 0 || len(a.uiDisplayQueue) != 0
	a.uiMu.Unlock()
	if uiBusy {
		return "PreInvocation delivery pending"
	}
	u.wire.mu.Lock()
	defer u.wire.mu.Unlock()
	if u.wire.busy() {
		return "MCP request, partial frame or stdout write in flight"
	}
	if u.wire.state.InitializeParams == nil || u.wire.state.InitializedParams == nil {
		return "host initialization pending"
	}

	read := u.read
	if read == nil {
		read = buildidentity.Read
	}
	installed, err := read(hint.Path)
	if err != nil || installed.Build != hint.Build || installed.Contract != upgradeContract() {
		u.disabled.Store(true)
		return "installed binary or MCP contract changed"
	}

	// Close our push control listener and wait for its accept loop to exit
	// BEFORE snapshotting push/conversation/route state, so no concurrent
	// `register` or `pop_ui` can mutate state after the snapshot is taken, and
	// the resumed binary can re-bind agy-push-<ppid>.sock immediately.
	closedPush := a.closePushServerForExec()
	restartPush := closedPush
	defer func() {
		if restartPush && a.runCtx != nil && a.runCtx.Err() == nil {
			a.startPushServer(a.runCtx)
		}
	}()
	if a.pushActive.Load() != 0 {
		return "push control request in flight"
	}
	a.bmu.Lock()
	epoch := a.epoch
	a.bmu.Unlock()
	if epoch != nil && epoch.recoverFired.Load() {
		select {
		case <-epoch.gate:
		default:
			return "session identity settlement pending"
		}
	}

	a.RouteMu.Lock()
	routes, output, lastAttach, attachStableID, guidance := adaptercore.CloneRouteRefs(a.Routes), a.OutputRoute, a.LastAttach, a.lastAttachStableID, a.initGuidanceChannel
	a.RouteMu.Unlock()
	a.deliveryMu.Lock()
	receipts := a.receiptDiagnostics
	a.deliveryMu.Unlock()
	if receipts.HostVersion == "" && u.wire.state.InitializeParams != nil && u.wire.state.InitializeParams.ClientInfo != nil && u.wire.state.InitializeParams.ClientInfo.Version != "" {
		receipts.HostVersion = ipc.ReceiptHostVersion(u.wire.state.InitializeParams.ClientInfo.Version)
	}
	a.pushMu.Lock()
	convID, tpath, ep := a.convID, a.transcriptPath, a.push
	a.pushMu.Unlock()

	state := upgradeResumeState{
		Receipts:       receipts,
		Contract:       upgradeContract(),
		MCP:            u.wire.state,
		Routes:         routes,
		Output:         output,
		Attach:         lastAttach,
		AttachStableID: attachStableID,
		Guidance:       guidance,
		ConvID:         convID,
		TranscriptPath: tpath,
		Push: pushEndpointResume{
			LSAddress:      ep.lsAddress,
			CSRFToken:      ep.csrfToken,
			ConversationID: ep.conversationID,
			AppDataDir:     ep.appDataDir,
			AgentAPIExe:    ep.agentAPIExe,
		},
		PreInvHookSeen:       a.preInvHookSeen.Load(),
		RegisterNudgePending: a.registerNudgePending.Load(),
	}

	children, release := spawn.HoldForExec()
	defer release()
	state.UnreapedChildren = children

	raw, err := json.Marshal(state)
	if err != nil {
		return "resume state encoding failed"
	}
	env := make([]string, 0, len(os.Environ())+1)
	for _, value := range os.Environ() {
		if !strings.HasPrefix(value, upgradeResumeEnv+"=") {
			env = append(env, value)
		}
	}
	env = append(env, upgradeResumeEnv+"="+base64.StdEncoding.EncodeToString(raw))

	args := []string{hint.Path}
	for _, arg := range os.Args[1:] {
		if arg != "--mcp-resume" {
			args = append(args, arg)
		}
	}
	args = append(args, "--mcp-resume")

	execFn := u.exec
	if execFn == nil {
		execFn = upgradeExec
	}
	log.Printf("agy adapter upgrade: exec %s (build %s)", hint.Path, hint.Build)
	if err := execFn(hint.Path, args, env); err != nil {
		u.disabled.Store(true)
		return "exec failed: " + err.Error()
	}
	restartPush = false
	return ""
}

func (a *adapter) withUpgradeRehelloIdle(action func()) bool {
	if a.upgrade.reconnecting.Load() {
		return false
	}
	if !a.recoverMu.TryLock() {
		return false
	}
	defer a.recoverMu.Unlock()
	if a.activeDeliveryCount() != 0 || a.pendingFetchObserverCount() != 0 || len(a.pushCh) != 0 || a.pushInFlight.Load() != 0 || a.pendingAskCount() != 0 {
		return false
	}
	if wire := a.upgrade.wire; wire != nil {
		wire.mu.Lock()
		defer wire.mu.Unlock()
		if wire.busy() {
			return false
		}
	}
	if action != nil {
		action()
	}
	return true
}

func (a *adapter) finishUpgradeRecovery() {
	a.upgrade.reconnecting.Store(false)
	if wire := a.upgrade.wire; wire != nil {
		wire.mu.Lock()
		defer wire.mu.Unlock()
		if wire.resumeReads != nil {
			close(wire.resumeReads)
			wire.resumeReads = nil
		}
	}
}

func (a *adapter) upgradeNotificationDone(method string) {
	if a.upgrade.wire != nil && method == "notifications/initialized" {
		a.upgrade.wire.notificationDone()
	}
}

func (a *adapter) resumedInitialized(method string) bool {
	return a.upgrade.resumed && method == "notifications/initialized"
}

func (a *adapter) runMCP(ctx context.Context, server *mcp.Server, opts *mcp.ServerSessionOptions) error {
	session, err := server.Connect(ctx, a.transport, opts)
	if err != nil {
		return err
	}
	if opts != nil {
		a.mcpReady.Store(true)
	}
	stop := context.AfterFunc(ctx, func() { _ = session.Close() })
	defer stop()
	defer session.Close()
	return session.Wait()
}

// Upgrade notices use the existing system-event path, but wait for MCP
// readiness if hello preceded initialization. No extra timer is needed:
// notifications/initialized and upgradePollLoop flush once ready.
func (a *adapter) holdUpgradeNotice(in ipc.InboundMsg) bool {
	if in.Inbound.Kind != c3types.InboundSystem || in.Inbound.Event == nil || in.Inbound.Event.System == nil {
		return false
	}
	event := in.Inbound.Event.System
	if event.Source != "c3-broker" || event.Title != "C3 adapter update" {
		return false
	}
	a.upgrade.noticeMu.Lock()
	a.upgrade.notice = event.Message
	a.upgrade.noticeMu.Unlock()
	return true
}

func (a *adapter) flushUpgradeNotice() {
	if !a.mcpInitialized() || a.transport == nil {
		return
	}
	a.upgrade.noticeMu.Lock()
	defer a.upgrade.noticeMu.Unlock()
	if a.upgrade.notice == "" {
		return
	}
	msg := a.upgrade.notice
	if a.transport.Notify(context.Background(), "notifications/message", map[string]any{
		"level":  "warning",
		"logger": "c3",
		"data":   msg,
	}) == nil {
		a.upgrade.notice = ""
		if ep, ok := a.pushSnapshot(); ok {
			go func() {
				if err := a.deliverText(context.Background(), ep, "[C3] "+msg); err != nil {
					log.Printf("upgrade notice push failed: %v", err)
				}
			}()
		}
	}
}
