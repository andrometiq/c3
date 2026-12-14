package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/proctree"
)

const (
	pushQueueSize      = 64
	uiDisplayQueueMax  = 32
	pushExecTimeout    = 30 * time.Second
	pushUpgradeTimeout = 3 * time.Second
	pushControlTimeout = 5 * time.Second
	// preInvHookTimeout bounds the hook's dial + pop_ui round trip. The hook
	// runs before every model invocation, but an answering adapter replies in
	// well under a millisecond and an absent one refuses the dial at once, so
	// the bound only matters for a busy adapter: give it room, inside the
	// 5-second timeout `c3-broker install-agy` sets on the hook.
	preInvHookTimeout = 2 * time.Second
	// uiShownAckTimeout is how long the adapter holds messages it handed to a
	// hook waiting for the hook's word that it wrote them to agy. Longer than
	// the hook's own budget, so a hook that read the answer can always confirm.
	uiShownAckTimeout = 3 * time.Second
)

// uiPopWaitTimeout bounds how long deliverPushRequest waits for Antigravity's
// PreInvocation hook to pop a queued userMessage after waking the session.
// A var (not const) so tests can shorten it.
var uiPopWaitTimeout = 8 * time.Second

// receiptWaitBudget bounds post-delivery transcript.jsonl confirmation.
var receiptWaitBudget = 1500 * time.Millisecond

// preInvRecoverWait bounds how long handlePopUI waits for an in-flight
// session recovery (triggered when PreInvocation is the first hook to learn the
// conversation id) before checking registerNudgePending. Local Unix socket
// recovery normally finishes in a few milliseconds; waiting briefly lets Turn 1
// inject registerNudgeText immediately instead of staying pull-only.
var preInvRecoverWait = 500 * time.Millisecond

// pushEndpoint holds the in-memory Antigravity language-server coordinates used
// to inject inbound C3 messages via `agentapi send-message`. The CSRF token
// stays in memory only — never written to disk, never passed in argv, never logged.
type pushEndpoint struct {
	lsAddress      string
	csrfToken      string
	conversationID string
	appDataDir     string
	agentAPIExe    string
}

type uiPendingItem struct {
	convID string
	text   string
	// poppedCh closes (and popped turns true) once a PreInvocation hook has
	// written the message to agy as a userMessage step, never earlier.
	poppedCh chan struct{}
	popped   bool
	// claim is non-nil while a hook holds the message: handed out by pop_ui,
	// not yet confirmed shown. It closes when the claim ends either way.
	claim chan struct{}
}

// uiClaim is what one pop_ui handed to one hook connection, settled by the
// hook's "ui_shown" confirmation or its absence.
type uiClaim struct {
	items   []*uiPendingItem
	display []*uiDisplayItem
	nudge   bool
}

func (c *uiClaim) empty() bool {
	return c == nil || (len(c.items) == 0 && len(c.display) == 0 && !c.nudge)
}

// uiDisplayItem holds a message that already reached the model via direct
// agentapi <SYSTEM_MESSAGE> (for example mid-turn while tools were running)
// so the next PreInvocation hook can render it visibly in the TUI as a real
// userMessage step (avoiding systemMessage.metadata.user_markdown, which
// triggers a ScrubInternalFields panic in agy 1.5.x that drops injectSteps).
type uiDisplayItem struct {
	convID   string
	markdown string
	popped   bool
	claim    chan struct{}
}

type pushRequest struct {
	conn *ipc.Conn
	msg  ipc.InboundMsg
}

type pushRegisterReq struct {
	Op             string `json:"op"`
	LSAddress      string `json:"ls_address,omitempty"`
	CSRFToken      string `json:"csrf_token,omitempty"`
	ConversationID string `json:"conversation_id,omitempty"`
	AppDataDir     string `json:"app_data_dir,omitempty"`
	TranscriptPath string `json:"transcript_path,omitempty"`
	AgentAPIExe    string `json:"agentapi_exe,omitempty"`
}

type pushRegisterResp struct {
	OK              bool     `json:"ok"`
	ConversationID  string   `json:"conversation_id,omitempty"`
	Upgraded        bool     `json:"upgraded,omitempty"`
	AttachedTopic   string   `json:"attached_topic,omitempty"`
	MCPReady        bool     `json:"mcp_ready,omitempty"`
	PushArmed       bool     `json:"push_armed,omitempty"`
	PreInvSeen      bool     `json:"pre_inv_seen,omitempty"`
	Warning         string   `json:"warning,omitempty"`
	Messages        []string `json:"messages,omitempty"`
	DisplayMessages []string `json:"display_messages,omitempty"`
	// SystemNotes are instructions for the agent, injected as system steps
	// before any message (today only registerNudgeText).
	SystemNotes []string `json:"system_notes,omitempty"`
	Error       string   `json:"error,omitempty"`
}

// agyPushSocketDir is <runtime dir>/c3, created or accepted only as this
// user's private (0700, non-symlink) directory: a directory someone else can
// write to would let them stand in for the socket the hook and `register`
// dial.
func agyPushSocketDir() (string, error) {
	base, err := agyRuntimeDir()
	if err != nil {
		return "", err
	}
	return privateSocketDir(filepath.Join(base, "c3"))
}

func agyPushSocketPathForPID(pid int) (string, error) {
	if override := strings.TrimSpace(os.Getenv("C3_AGY_PUSH_SOCK")); override != "" {
		return override, nil
	}
	dir, err := agyPushSocketDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, fmt.Sprintf("agy-push-%d.sock", pid)), nil
}

func agentAPIBaseName() string {
	if runtime.GOOS == "windows" {
		return "agentapi.exe"
	}
	return "agentapi"
}

func agyBaseName() string {
	if runtime.GOOS == "windows" {
		return "agy.exe"
	}
	return "agy"
}

func isAgyBinary(exe string) bool {
	base := strings.ToLower(filepath.Base(strings.TrimSpace(exe)))
	return base == "agy" || base == "agy.exe"
}

func isExecutableFile(p string) bool {
	if p == "" {
		return false
	}
	fi, err := os.Stat(p)
	if err != nil || fi.IsDir() {
		return false
	}
	if runtime.GOOS != "windows" && fi.Mode()&0111 == 0 {
		return false
	}
	return true
}

const maxAgentAPIShimBytes = 4 * 1024

// agentAPIShimTargetMissing detects a stale Antigravity `bin/agentapi` shell
// shim whose `exec "<target>" agentapi "$@"` line points at a deleted binary
// (for example `/home/u/.local/bin/agy.<ts>.old` removed after a background
// agy self-update). Only small `#!` scripts on Unix are inspected.
func agentAPIShimTargetMissing(path string) bool {
	if runtime.GOOS == "windows" || path == "" {
		return false
	}
	fi, err := os.Stat(path)
	if err != nil || !fi.Mode().IsRegular() || fi.Size() == 0 || fi.Size() > maxAgentAPIShimBytes {
		return false
	}
	raw, err := os.ReadFile(path)
	if err != nil || !bytes.HasPrefix(raw, []byte("#!")) {
		return false
	}
	for _, line := range strings.Split(string(raw), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		rest, ok := strings.CutPrefix(trimmed, "exec ")
		if !ok {
			continue
		}
		rest = strings.TrimSpace(rest)
		var target string
		singleQuoted := false
		switch {
		case strings.HasPrefix(rest, `"`):
			if end := strings.IndexByte(rest[1:], '"'); end > 0 {
				target = rest[1 : 1+end]
			}
		case strings.HasPrefix(rest, `'`):
			if end := strings.IndexByte(rest[1:], '\''); end > 0 {
				target = rest[1 : 1+end]
				singleQuoted = true
			}
		default:
			if fields := strings.Fields(rest); len(fields) > 0 {
				target = fields[0]
			}
		}
		if !singleQuoted && strings.ContainsAny(target, "$`\\") {
			continue
		}
		if filepath.IsAbs(target) {
			if _, err := os.Stat(target); errors.Is(err, os.ErrNotExist) {
				return true
			}
		}
	}
	return false
}

// resolveAgyFallbackExe locates the `agy` CLI binary so send-message can fall
// back to `agy agentapi send-message` when the standalone `bin/agentapi` shim
// is missing or broken after a background agy self-update.
func resolveAgyFallbackExe() string {
	if p, err := exec.LookPath(agyBaseName()); err == nil && isExecutableFile(p) {
		return p
	}
	if runtime.GOOS != "windows" {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			cand := filepath.Join(home, ".local", "bin", "agy")
			if isExecutableFile(cand) {
				return cand
			}
		}
	}
	return ""
}

// resolveAgentAPIExe finds the standalone `agentapi` binary. Antigravity CLI
// sets ANTIGRAVITY_AGENTAPI_EXE to the `agy` binary in some builds, so we
// prefer a healthy `<appDataDir>/bin/agentapi` or `~/.gemini/antigravity-cli/bin/agentapi`
// shim first (skipping shims whose exec target was deleted by a background
// self-update), and fall back to `agy` (invoked as `agy agentapi send-message`)
// only when no usable standalone `agentapi` binary is available.
func resolveAgentAPIExe(appDataDir, explicitExe string) (string, error) {
	wantBase := strings.ToLower(agentAPIBaseName())
	isUsableAgentAPI := func(p string) bool {
		return isExecutableFile(p) && !agentAPIShimTargetMissing(p)
	}

	if explicitExe = strings.TrimSpace(explicitExe); explicitExe != "" {
		if strings.ToLower(filepath.Base(explicitExe)) == wantBase && isUsableAgentAPI(explicitExe) {
			return explicitExe, nil
		}
	}
	if appDataDir = strings.TrimSpace(appDataDir); appDataDir != "" {
		cand := filepath.Join(appDataDir, "bin", agentAPIBaseName())
		if isUsableAgentAPI(cand) {
			return cand, nil
		}
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		for _, sub := range []string{"antigravity-cli", "antigravity"} {
			cand := filepath.Join(home, ".gemini", sub, "bin", agentAPIBaseName())
			if isUsableAgentAPI(cand) {
				return cand, nil
			}
		}
	}
	if p, err := exec.LookPath(agentAPIBaseName()); err == nil && !agentAPIShimTargetMissing(p) {
		return p, nil
	}
	if agyExe := resolveAgyFallbackExe(); agyExe != "" {
		return agyExe, nil
	}
	return "", fmt.Errorf("agentapi binary not found (checked app data dir, ~/.gemini/antigravity-cli/bin, PATH, agy fallback)")
}

func isLoopbackAddress(addr string) bool {
	host, portStr, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil || host == "" || portStr == "" {
		return false
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func isSafeConversationID(id string) bool {
	return proctree.IsSafeAgyConversationID(id)
}

func (a *adapter) pushArmed() bool {
	a.pushMu.Lock()
	defer a.pushMu.Unlock()
	return a.push.lsAddress != "" && a.push.csrfToken != "" && a.push.conversationID != "" && (a.push.agentAPIExe != "" || a.pushFn != nil)
}

func (a *adapter) pushSnapshot() (pushEndpoint, bool) {
	a.pushMu.Lock()
	defer a.pushMu.Unlock()
	ok := a.push.lsAddress != "" && a.push.csrfToken != "" && a.push.conversationID != "" && (a.push.agentAPIExe != "" || a.pushFn != nil)
	return a.push, ok
}

func (a *adapter) knownConversationID() string {
	a.pushMu.Lock()
	defer a.pushMu.Unlock()
	if a.convID != "" {
		return a.convID
	}
	return a.push.conversationID
}

func (a *adapter) currentConversationID() string {
	a.pushMu.Lock()
	cid := a.convID
	if cid == "" {
		cid = a.push.conversationID
	}
	a.pushMu.Unlock()
	if cid != "" {
		return cid
	}
	if pID := ownerPresenceConversationID(); pID != "" {
		a.updateConversationMeta(pID, "")
		return pID
	}
	if hID, tp := readOwnerHandoffConversationID(startupParentPID); hID != "" {
		a.updateConversationMeta(hID, tp)
		return hID
	}
	if envID := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID")); envID != "" && isSafeConversationID(envID) {
		if lsAddr := strings.TrimSpace(os.Getenv("ANTIGRAVITY_LS_ADDRESS")); lsAddr != "" && ownerLSAddressDisagrees(lsAddr) {
			return ""
		}
		return envID
	}
	return ""
}

func (a *adapter) updateConversationID(cid string) {
	a.updateConversationMeta(cid, "")
}

func (a *adapter) updateConversationMeta(cid, tpath string) {
	cid = strings.TrimSpace(cid)
	tpath = strings.TrimSpace(tpath)
	if !isSafeConversationID(cid) {
		cid = ""
	}
	if cid == "" && tpath == "" {
		return
	}
	if cid != "" {
		if ownerCID, disagrees := ownerConversationDisagrees(cid); disagrees {
			log.Printf("agy: pid=%d ignoring foreign conversation_id=%s (parent agy owns %s)", os.Getpid(), cid, ownerCID)
			return
		}
	} else if ownerPresenceConversationID() != "" {
		// Never let an anonymous call overwrite transcriptPath when the parent
		// agy already has an identified foreground conversation.
		return
	}
	a.pushMu.Lock()
	prev := a.convID
	if cid == "" && prev != "" {
		a.pushMu.Unlock()
		return
	}
	switched := cid != "" && prev != "" && prev != cid
	if cid != "" {
		a.convID = cid
		if a.push.lsAddress != "" {
			a.push.conversationID = cid
		}
	}
	if switched {
		// Always reset transcriptPath on a conversation switch so a switch with
		// empty tpath never keeps scanning the previous conversation's transcript.
		a.transcriptPath = tpath
	} else if tpath != "" {
		a.transcriptPath = tpath
	}
	a.pushMu.Unlock()
	if cid != "" && prev != cid {
		log.Printf("agy: pid=%d active conversation_id updated to %s", os.Getpid(), cid)
		if switched {
			a.beginConversationSwitch(cid)
		} else {
			a.recoverLearnedConversation(cid)
		}
	}
}

func (a *adapter) currentTranscriptPath(ep pushEndpoint) string {
	a.pushMu.Lock()
	tp := a.transcriptPath
	a.pushMu.Unlock()
	if tp != "" {
		return tp
	}
	return transcriptPathFor(ep.appDataDir, ep.conversationID)
}

func (a *adapter) loadPushEndpointFromEnv() {
	lsAddr := strings.TrimSpace(os.Getenv("ANTIGRAVITY_LS_ADDRESS"))
	token := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CSRF_TOKEN"))
	convID := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID"))
	if ownerCID, disagrees := ownerConversationDisagrees(convID); disagrees {
		log.Printf("agy: ignoring inherited startup env ANTIGRAVITY_CONVERSATION_ID=%s (parent agy owns %s)", convID, ownerCID)
		return
	}
	if lsAddr != "" && ownerLSAddressDisagrees(lsAddr) {
		log.Printf("agy: ignoring inherited startup env (ls=%s does not belong to parent agy pid=%d)", lsAddr, startupParentPID)
		return
	}
	if convID != "" && isSafeConversationID(convID) {
		a.pushMu.Lock()
		a.convID = convID
		a.pushMu.Unlock()
	}
	if lsAddr == "" || token == "" || convID == "" {
		return
	}
	if !isLoopbackAddress(lsAddr) || !isSafeConversationID(convID) {
		return
	}
	exe, err := resolveAgentAPIExe(os.Getenv("ANTIGRAVITY_APP_DATA_DIR"), os.Getenv("ANTIGRAVITY_AGENTAPI_EXE"))
	if err != nil {
		log.Printf("agy: env has LS credentials but %v — staying pull-only", err)
		return
	}
	a.pushMu.Lock()
	a.push = pushEndpoint{
		lsAddress:      lsAddr,
		csrfToken:      token,
		conversationID: convID,
		appDataDir:     strings.TrimSpace(os.Getenv("ANTIGRAVITY_APP_DATA_DIR")),
		agentAPIExe:    exe,
	}
	a.pushMu.Unlock()
	log.Printf("agy: live push armed from startup env (conv=%s ls=%s)", convID, lsAddr)
}

func (a *adapter) startPushServer(ctx context.Context) {
	sockPath, err := agyPushSocketPathForPID(startupParentPID)
	if err != nil {
		log.Printf("agy: push control socket disabled: %v", err)
		return
	}
	if err := os.MkdirAll(filepath.Dir(sockPath), 0700); err != nil {
		log.Printf("agy: push control socket mkdir failed: %v", err)
		return
	}
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		log.Printf("agy: push control socket listen %s failed: %v", sockPath, err)
		return
	}
	_ = os.Chmod(sockPath, 0600)
	ownedStat, _ := os.Stat(sockPath)
	acceptDone := make(chan struct{})
	a.pushMu.Lock()
	a.pushLn = ln
	a.pushAcceptDone = acceptDone
	a.pushMu.Unlock()
	log.Printf("agy: push control socket listening at %s", sockPath)

	go func() {
		<-ctx.Done()
		_ = ln.Close()
		removeOwnedSocket(sockPath, ownedStat)
	}()

	go func() {
		defer close(acceptDone)
		for {
			conn, err := ln.Accept()
			if err != nil {
				if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
					return
				}
				continue
			}
			a.pushActive.Add(1)
			go func(c net.Conn) {
				defer a.pushActive.Add(-1)
				a.handlePushControlConn(ctx, c)
			}(conn)
		}
	}()
}

func (a *adapter) closePushServerForExec() bool {
	a.pushMu.Lock()
	ln := a.pushLn
	done := a.pushAcceptDone
	a.pushLn = nil
	a.pushAcceptDone = nil
	a.pushMu.Unlock()
	if ln != nil {
		_ = ln.Close()
	}
	if done != nil {
		<-done
	}
	return ln != nil
}

func removeOwnedSocket(path string, owned os.FileInfo) {
	if owned == nil {
		return
	}
	if cur, err := os.Stat(path); err == nil && os.SameFile(cur, owned) {
		_ = os.Remove(path)
	}
}

func (a *adapter) handlePushControlConn(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(pushControlTimeout))

	if err := verifyPeerSameUser(conn); err != nil {
		log.Printf("agy: rejected push control connection: %v", err)
		writePushControlResp(conn, pushRegisterResp{OK: false, Error: "unauthorized peer"})
		return
	}

	br := bufio.NewReader(io.LimitReader(conn, 64*1024))
	line, err := br.ReadBytes('\n')
	if err != nil && len(line) == 0 {
		return
	}
	var req pushRegisterReq
	if err := json.Unmarshal(bytes.TrimSpace(line), &req); err != nil {
		writePushControlResp(conn, pushRegisterResp{OK: false, Error: "invalid json"})
		return
	}
	if req.Op == "status" {
		writePushControlResp(conn, pushRegisterResp{
			OK:             true,
			ConversationID: a.knownConversationID(),
			AttachedTopic:  a.currentTopicName(),
			MCPReady:       a.mcpInitialized(),
			PushArmed:      a.pushArmed(),
			PreInvSeen:     a.preInvHookSeen.Load(),
		})
		return
	}
	if err := verifyPeerCred(conn); err != nil {
		log.Printf("agy: rejected push control connection (op=%q): %v", req.Op, err)
		writePushControlResp(conn, pushRegisterResp{OK: false, Error: "unauthorized peer"})
		return
	}
	switch req.Op {
	case "register":
		resp := a.applyPushRegistration(ctx, req)
		writePushControlResp(conn, resp)
	case "pop_ui":
		resp, claim := a.handlePopUI(ctx, req)
		writePushControlResp(conn, resp)
		if !claim.empty() {
			a.settleUIClaim(claim, awaitUIShown(conn, br))
		}
	default:
		writePushControlResp(conn, pushRegisterResp{OK: false, Error: fmt.Sprintf("unsupported op %q", req.Op)})
	}
}

// awaitUIShown reads the hook's confirmation that it wrote the popped steps to
// its stdout for agy. Anything else (EOF, a timeout, a dead hook) means the
// messages were not shown.
func awaitUIShown(conn net.Conn, br *bufio.Reader) bool {
	_ = conn.SetReadDeadline(time.Now().Add(uiShownAckTimeout))
	line, err := br.ReadBytes('\n')
	if err != nil && len(line) == 0 {
		return false
	}
	var ack pushRegisterReq
	return json.Unmarshal(bytes.TrimSpace(line), &ack) == nil && ack.Op == "ui_shown"
}

func writePushControlResp(conn net.Conn, resp pushRegisterResp) {
	raw, err := json.Marshal(resp)
	if err != nil {
		return
	}
	_, _ = conn.Write(append(raw, '\n'))
}

func (a *adapter) applyPushRegistration(ctx context.Context, req pushRegisterReq) pushRegisterResp {
	lsAddr := strings.TrimSpace(req.LSAddress)
	token := strings.TrimSpace(req.CSRFToken)
	convID := strings.TrimSpace(req.ConversationID)

	if !isLoopbackAddress(lsAddr) {
		return pushRegisterResp{OK: false, Error: "invalid or non-loopback ANTIGRAVITY_LS_ADDRESS"}
	}
	if token == "" {
		return pushRegisterResp{OK: false, Error: "missing ANTIGRAVITY_CSRF_TOKEN"}
	}
	if !isSafeConversationID(convID) {
		return pushRegisterResp{OK: false, Error: "invalid ANTIGRAVITY_CONVERSATION_ID"}
	}
	if ownerCID, disagrees := ownerConversationDisagrees(convID); disagrees {
		log.Printf("agy: pid=%d rejected register for foreign conversation %s (parent agy owns %s)", os.Getpid(), convID, ownerCID)
		return pushRegisterResp{
			OK:    false,
			Error: fmt.Sprintf("conversation %s does not match this Antigravity process's active conversation %s", convID, ownerCID),
		}
	}
	if ownerLSAddressDisagrees(lsAddr) {
		log.Printf("agy: pid=%d rejected register for foreign ls_address=%s (parent agy pid=%d)", os.Getpid(), lsAddr, startupParentPID)
		return pushRegisterResp{
			OK:    false,
			Error: fmt.Sprintf("ANTIGRAVITY_LS_ADDRESS %s does not belong to this Antigravity process", lsAddr),
		}
	}

	var exe string
	if a.pushFn == nil {
		var err error
		exe, err = resolveAgentAPIExe(req.AppDataDir, req.AgentAPIExe)
		if err != nil {
			return pushRegisterResp{OK: false, Error: err.Error()}
		}
	}

	a.pushMu.Lock()
	prevConv := a.convID
	switched := prevConv != "" && prevConv != convID
	a.convID = convID
	if switched {
		a.transcriptPath = ""
	}
	a.push = pushEndpoint{
		lsAddress:      lsAddr,
		csrfToken:      token,
		conversationID: convID,
		appDataDir:     strings.TrimSpace(req.AppDataDir),
		agentAPIExe:    exe,
	}
	a.pushMu.Unlock()
	a.pushBlocked.Store(false)
	a.registerNudgePending.Store(false)
	if switched {
		a.beginConversationSwitch(convID)
	} else if prevConv == "" {
		a.recoverLearnedConversation(convID)
	}

	log.Printf("agy: pid=%d registered live push endpoint (conv=%s ls=%s)", os.Getpid(), convID, lsAddr)

	upgraded := false
	if a.deliveryAccepted.Load() {
		if a.mcpInitialized() && a.reportDeliveryFacts() {
			upgraded = true
			log.Printf("agy: push now armed — published live delivery_report without reconnect")
		}
	} else if a.helloCannotRender.Load() && a.mcpInitialized() {
		if conn := a.currentConn(); conn != nil {
			log.Printf("agy: push now armed — reconnecting broker to upgrade from pull-only to live push")
			_ = conn.Close()
			deadline := time.Now().Add(pushUpgradeTimeout)
			tick := time.NewTicker(25 * time.Millisecond)
			defer tick.Stop()
		waitUpgrade:
			for time.Now().Before(deadline) {
				if !a.helloCannotRender.Load() && a.currentConn() != nil {
					upgraded = true
					break
				}
				select {
				case <-ctx.Done():
					break waitUpgrade
				case <-tick.C:
				}
			}
		}
	}

	preInvSeen := a.preInvHookSeen.Load()
	warning := ""
	if !preInvSeen {
		log.Printf("agy: pid=%d registered live push before PreInvocation hook fired (conv=%s) — Turn 1 likely raced Antigravity MCP/plugin startup", os.Getpid(), convID)
		warning = "Antigravity Turn 1 started before plugins/MCP finished initializing (PreInvocation hook not seen) — MCP tools may be blocked until one CLI turn runs."
	}

	return pushRegisterResp{
		OK:             true,
		ConversationID: convID,
		Upgraded:       upgraded,
		AttachedTopic:  a.currentTopicName(),
		MCPReady:       a.mcpInitialized(),
		PushArmed:      a.pushArmed(),
		PreInvSeen:     preInvSeen,
		Warning:        warning,
	}
}

func (a *adapter) mcpInitialized() bool {
	if a.mcpReady.Load() {
		return true
	}
	if a.upgrade.wire != nil {
		a.upgrade.wire.mu.Lock()
		ready := a.upgrade.wire.state.InitializedParams != nil
		a.upgrade.wire.mu.Unlock()
		if ready {
			a.mcpReady.Store(true)
			return true
		}
	}
	return false
}

func (a *adapter) enqueueInboundPush(conn *ipc.Conn, msg ipc.InboundMsg) {
	if a.pushCh == nil {
		return
	}
	select {
	case a.pushCh <- pushRequest{conn: conn, msg: msg}:
	default:
		// Queue saturated: latch blocked so later messages cannot ack past this
		// dropped line in the broker's FIFO durable queue.
		a.pushBlocked.Store(true)
		log.Printf("agy: push queue full — dropped kind=%s message_id=%d (stays queued for fetch_queue) CONTENT: %s",
			inboundKindLabel(&msg.Inbound), msg.Inbound.MessageID, inboundContentSummary(&msg.Inbound))
	}
}

func (a *adapter) pushLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case req := <-a.pushCh:
			a.deliverPushRequest(ctx, req)
		}
	}
}

// discardForeignPushEndpoint clears a.push if its lsAddress is positively
// owned by another agy process (for example if startup inherited an outer
// agy's LS before the parent bound its own listener), returning true if it
// disarmed live push so the broker can be notified and the hook can re-arm or
// nudge cleanly.
func (a *adapter) discardForeignPushEndpoint() bool {
	a.pushMu.Lock()
	lsAddr := a.push.lsAddress
	a.pushMu.Unlock()
	if lsAddr == "" || !ownerLSAddressDisagrees(lsAddr) {
		return false
	}
	a.pushMu.Lock()
	cleared := false
	if a.push.lsAddress == lsAddr {
		a.push = pushEndpoint{}
		cleared = true
	}
	a.pushMu.Unlock()
	if cleared {
		log.Printf("agy: pid=%d cleared foreign push endpoint ls=%s (parent agy pid=%d)", os.Getpid(), lsAddr, startupParentPID)
		a.reportDeliveryFacts()
	}
	return cleared
}

// handlePopUI hands a PreInvocation hook the messages queued for its
// conversation. They are claimed, not delivered: only the hook's "ui_shown"
// confirmation (settleUIClaim) makes them delivered. A hook that names no
// conversation gets nothing (an unknown identity never matches), and neither
// does a message queued without one. If the hook carried language-server
// credentials from its environment and live push is not armed yet, handlePopUI
// arms live push silently before checking the register nudge.
func (a *adapter) handlePopUI(ctx context.Context, req pushRegisterReq) (pushRegisterResp, *uiClaim) {
	cid := strings.TrimSpace(req.ConversationID)
	if ownerCID, disagrees := ownerConversationDisagrees(cid); disagrees {
		log.Printf("agy: pid=%d ignoring foreign PreInvocation hook for conv=%s (parent agy owns %s)", os.Getpid(), cid, ownerCID)
		return pushRegisterResp{OK: true, ConversationID: ownerCID}, &uiClaim{}
	}
	hasLS := strings.TrimSpace(req.LSAddress) != "" && strings.TrimSpace(req.CSRFToken) != ""
	if cid != "" && a.preInvHookSeen.CompareAndSwap(false, true) {
		log.Printf("agy: pid=%d conv=%s PreInvocation hook active (has_ls=%v; visible TUI userMessage delivery enabled)", os.Getpid(), cid, hasLS)
	}
	a.updateConversationMeta(req.ConversationID, req.TranscriptPath)
	a.discardForeignPushEndpoint()

	// If PreInvocation was the first signal to learn this conversation (before
	// presenceWatchLoop's 2-poll debounce), wait briefly for the newly spawned
	// recovery RPC to settle so registerNudgePending is visible on Turn 1.
	if !a.pushArmed() && !a.holdsRoute() && a.recoverStarted.Load() {
		if epoch := a.currentIdentityEpoch(); epoch != nil && epoch.gate != nil {
			timer := time.NewTimer(preInvRecoverWait)
			select {
			case <-epoch.gate:
			case <-timer.C:
			case <-ctx.Done():
			}
			timer.Stop()
		}
	}

	if headless, _ := headlessAgyRun(); !headless && !a.pushArmed() && hasLS && cid != "" {
		armCtx, armCancel := context.WithTimeout(ctx, time.Second)
		regResp := a.applyPushRegistration(armCtx, pushRegisterReq{
			Op:             "register",
			LSAddress:      req.LSAddress,
			CSRFToken:      req.CSRFToken,
			ConversationID: cid,
			AppDataDir:     req.AppDataDir,
			AgentAPIExe:    req.AgentAPIExe,
		})
		armCancel()
		if regResp.OK {
			a.registerNudgePending.Store(false)
			log.Printf("agy: pid=%d conv=%s live push auto-armed via PreInvocation hook (upgraded=%v)", os.Getpid(), cid, regResp.Upgraded)
		} else {
			log.Printf("agy: pid=%d conv=%s PreInvocation hook auto-arm skipped: %s", os.Getpid(), cid, regResp.Error)
		}
	}

	claim := &uiClaim{}
	var msgs, displayMsgs []string
	if cid != "" {
		a.uiMu.Lock()
		for _, it := range a.uiQueue {
			if it.popped || it.claim != nil || it.convID == "" || it.convID != cid {
				continue
			}
			it.claim = make(chan struct{})
			claim.items = append(claim.items, it)
			msgs = append(msgs, it.text)
		}
		for _, it := range a.uiDisplayQueue {
			if it.popped || it.claim != nil || it.convID == "" || it.convID != cid {
				continue
			}
			it.claim = make(chan struct{})
			claim.display = append(claim.display, it)
			displayMsgs = append(displayMsgs, it.markdown)
		}
		a.uiMu.Unlock()
	}

	var notes []string
	a.pushMu.Lock()
	ownCID := a.convID
	a.pushMu.Unlock()
	nudgeMatchesConv := cid == "" || ownCID == "" || cid == ownCID
	if nudgeMatchesConv && !a.pushArmed() && a.holdsRoute() && a.registerNudgePending.CompareAndSwap(true, false) {
		notes = append(notes, registerNudgeText)
		claim.nudge = true
	}

	if len(msgs) > 0 || len(displayMsgs) > 0 || len(notes) > 0 {
		log.Printf("agy: pid=%d conv=%s pop_ui claimed msgs=%d display=%d notes=%d",
			os.Getpid(), cid, len(msgs), len(displayMsgs), len(notes))
	}

	return pushRegisterResp{
		OK:              true,
		ConversationID:  a.currentConversationID(),
		Messages:        msgs,
		DisplayMessages: displayMsgs,
		SystemNotes:     notes,
	}, claim
}

// settleUIClaim ends a pop_ui claim. Shown: the messages are delivered (their
// waiters confirm them). Not shown: everything goes back as it was, so the
// next hook, or the direct agentapi fallback, delivers it; nothing is lost.
func (a *adapter) settleUIClaim(c *uiClaim, shown bool) {
	if c.empty() {
		return
	}
	curConv := a.knownConversationID()
	a.uiMu.Lock()
	for _, it := range c.items {
		if shown {
			it.popped = true
			close(it.poppedCh)
			a.uiQueue = withoutUIItem(a.uiQueue, it)
		}
		if it.claim != nil {
			close(it.claim)
			it.claim = nil
		}
	}
	for _, it := range c.display {
		stale := it.convID != "" && curConv != "" && it.convID != curConv
		if shown {
			it.popped = true
		}
		if shown || stale {
			a.uiDisplayQueue = withoutUIDisplayItem(a.uiDisplayQueue, it)
		}
		if it.claim != nil {
			close(it.claim)
			it.claim = nil
		}
	}
	a.uiMu.Unlock()
	nudgeCount := 0
	if c.nudge {
		nudgeCount = 1
	}
	if shown {
		log.Printf("agy: pid=%d pop_ui confirmed ui_shown msgs=%d display=%d notes=%d",
			os.Getpid(), len(c.items), len(c.display), nudgeCount)
		return
	}
	if c.nudge {
		a.registerNudgePending.Store(true)
	}
	log.Printf("agy: pid=%d PreInvocation hook did not confirm showing msgs=%d display=%d notes=%d — kept for the next hook or the direct fallback",
		os.Getpid(), len(c.items), len(c.display), nudgeCount)
}

func withoutUIItem(queue []*uiPendingItem, item *uiPendingItem) []*uiPendingItem {
	for i, it := range queue {
		if it == item {
			return append(queue[:i], queue[i+1:]...)
		}
	}
	return queue
}

func withoutUIDisplayItem(queue []*uiDisplayItem, item *uiDisplayItem) []*uiDisplayItem {
	for i, it := range queue {
		if it == item {
			return append(queue[:i], queue[i+1:]...)
		}
	}
	return queue
}

// pruneStaleUIQueuesForSwitch drops unclaimed uiDisplayQueue items belonging
// to previous conversations (and unclaimed uiQueue items when no delivery/push
// goroutine is actively awaiting them) so unpoppable old-conversation entries
// cannot stall self-exec upgrades after an in-process conversation switch.
// Items currently claimed by an active PreInvocation hook remain until
// settleUIClaim finishes with them.
func (a *adapter) pruneStaleUIQueuesForSwitch(newConvID string) {
	prunePending := a.activeDeliveryCount() == 0 && a.pushInFlight.Load() == 0
	a.uiMu.Lock()
	defer a.uiMu.Unlock()
	if prunePending && len(a.uiQueue) > 0 {
		kept := a.uiQueue[:0]
		for _, it := range a.uiQueue {
			if it.claim != nil || it.convID == newConvID {
				kept = append(kept, it)
			}
		}
		clear(a.uiQueue[len(kept):])
		a.uiQueue = kept
	}
	if len(a.uiDisplayQueue) > 0 {
		kept := a.uiDisplayQueue[:0]
		for _, it := range a.uiDisplayQueue {
			if it.claim != nil || it.convID == newConvID {
				kept = append(kept, it)
			}
		}
		clear(a.uiDisplayQueue[len(kept):])
		a.uiDisplayQueue = kept
	}
}

// registerNudgeText is told to the agent once after each re-attach the broker
// made on its own (a recovery), on the next turn, when the session holds a
// route but live push is not armed. Antigravity does not give its
// language-server credentials to MCP servers (the agent's shell has them), so
// a reopened session stays pull-only until the agent runs `register`; it never
// calls attach itself, so the plugin rule "register after attach" would not
// fire.
const registerNudgeText = "C3: this session is attached to a C3 chat again, but live push is not armed in this Antigravity process (it was reopened). Run `c3-agy-adapter register` once via run_command (pass BypassSandbox: true only if sandbox is enabled) so inbound messages arrive automatically, then call C3's fetch_queue tool (limit: \"all\") if messages are held."

// holdsRoute reports whether this adapter currently holds at least one route.
func (a *adapter) holdsRoute() bool {
	a.amu.Lock()
	defer a.amu.Unlock()
	return len(a.routes) > 0 || a.attachedTopic != ""
}

func (a *adapter) enqueueUIDisplay(convID, text string) *uiDisplayItem {
	md := strings.TrimSpace(text)
	if md == "" {
		return nil
	}
	if cur := a.knownConversationID(); cur != "" && convID != "" && cur != convID {
		return nil
	}
	item := &uiDisplayItem{convID: convID, markdown: md}
	a.uiMu.Lock()
	a.uiDisplayQueue = append(a.uiDisplayQueue, item)
	for len(a.uiDisplayQueue) > uiDisplayQueueMax {
		evicted := false
		for i, it := range a.uiDisplayQueue {
			if it.claim == nil {
				a.uiDisplayQueue = append(a.uiDisplayQueue[:i], a.uiDisplayQueue[i+1:]...)
				evicted = true
				break
			}
		}
		if !evicted {
			break
		}
	}
	a.uiMu.Unlock()
	return item
}

// removeUIDisplayIfUnpopped removes item from a.uiDisplayQueue unless a hook
// has already shown it. While a hook holds item it waits for that claim to
// settle so an in-flight display is never raced.
func (a *adapter) removeUIDisplayIfUnpopped(item *uiDisplayItem) bool {
	if item == nil {
		return false
	}
	for {
		a.uiMu.Lock()
		if item.popped {
			a.uiMu.Unlock()
			return true
		}
		if claim := item.claim; claim != nil {
			a.uiMu.Unlock()
			<-claim
			continue
		}
		a.uiDisplayQueue = withoutUIDisplayItem(a.uiDisplayQueue, item)
		a.uiMu.Unlock()
		return false
	}
}

func (a *adapter) enqueueUIItem(convID, text string) *uiPendingItem {
	item := &uiPendingItem{
		convID:   convID,
		text:     text,
		poppedCh: make(chan struct{}),
	}
	a.uiMu.Lock()
	a.uiQueue = append(a.uiQueue, item)
	a.uiMu.Unlock()
	return item
}

// removeUIItemIfUnpopped removes item from a.uiQueue unless a hook has
// already shown it. Returns true if item was ALREADY shown (caller must NOT
// fall back and double-deliver). While a hook holds the item it waits for that
// claim to end (bounded by uiShownAckTimeout) instead of racing it.
func (a *adapter) removeUIItemIfUnpopped(item *uiPendingItem) bool {
	for {
		a.uiMu.Lock()
		if item.popped {
			a.uiMu.Unlock()
			return true
		}
		if claim := item.claim; claim != nil {
			a.uiMu.Unlock()
			<-claim
			continue
		}
		a.uiQueue = withoutUIItem(a.uiQueue, item)
		a.uiMu.Unlock()
		return false
	}
}

func (a *adapter) deliverPushRequest(ctx context.Context, req pushRequest) {
	a.pushInFlight.Add(1)
	defer a.pushInFlight.Add(-1)

	ep, ok := a.pushSnapshot()
	if !ok {
		log.Printf("agy: push endpoint unavailable — skipping kind=%s message_id=%d (stays queued)",
			inboundKindLabel(&req.msg.Inbound), req.msg.Inbound.MessageID)
		return
	}
	text := a.originTag(&req.msg.Inbound) + renderPushedInbound(&req.msg)
	// The full transcript, as executeDeliver reads: the receipt is required
	// on the hook route, and transcript.jsonl may truncate a step.
	tpath := fullTranscriptPathFor(a.currentTranscriptPath(ep))
	preOffset, hadTranscript := transcriptFileSize(tpath)
	marker := receiptMarker(&req.msg, text)

	via, err := a.deliverTextWithHook(ctx, ep, text, req.msg.Inbound.MessageID, uiPopWaitTimeout)
	if err != nil {
		a.recordLiveReceiptOutcome("", receiptObservation{}, false)
		a.pushBlocked.Store(true)
		log.Printf("agy: push FAIL kind=%s message_id=%d: %v — NOT acked, stays queued — CONTENT: %s",
			inboundKindLabel(&req.msg.Inbound), req.msg.Inbound.MessageID, err, inboundContentSummary(&req.msg.Inbound))
		return
	}

	receiptStatus, shown, obs, expired := observeReceiptOutcome(ctx, via, tpath, preOffset, hadTranscript, marker, hookReceiptWait, &a.liveScanMu)
	a.recordLiveReceiptOutcome(via, obs, expired)
	if !shown {
		a.pushBlocked.Store(true)
		log.Printf("agy: push NOT SHOWN kind=%s message_id=%d: the hook wrote it but agy recorded no such step — NOT acked, stays queued — CONTENT: %s",
			inboundKindLabel(&req.msg.Inbound), req.msg.Inbound.MessageID, inboundContentSummary(&req.msg.Inbound))
		return
	}
	log.Printf("agy: pushed kind=%s message_id=%d covered=%d pending=%d conv=%s via=%s receipt=%s",
		inboundKindLabel(&req.msg.Inbound), req.msg.Inbound.MessageID, req.msg.Covered, req.msg.Pending, ep.conversationID, via, receiptStatus)

	if req.msg.Inbound.IsEvent() || req.msg.Covered < 1 {
		return
	}
	if a.pushBlocked.Load() {
		log.Printf("agy: push ack suppressed (queue blocked by earlier failure) message_id=%d — call fetch_queue to clear",
			req.msg.Inbound.MessageID)
		return
	}
	if !ipc.ProtocolStateChangesCompatible(int(a.brokerVersion.Load())) {
		log.Printf("agy: inbound_delivered skipped: broker protocol outside compatibility window — line stays queued")
		return
	}
	if req.conn != nil {
		_ = req.conn.WriteJSON(ipc.InboundDeliveredMsg{
			Op:            ipc.OpInboundDelivered,
			UpdateID:      req.msg.Inbound.MessageID,
			OK:            true,
			Count:         req.msg.Covered,
			DeliveryToken: req.msg.DeliveryToken,
		})
	}
}

func (a *adapter) deliverText(ctx context.Context, ep pushEndpoint, text string) error {
	if strings.TrimSpace(text) == "" {
		return errors.New("empty push text")
	}
	if a.pushFn != nil {
		return a.pushFn(ctx, ep, text)
	}
	return execAgentAPISendMessage(ctx, ep, text)
}

func isExitStatus127(err error) bool {
	var ee *exec.ExitError
	return errors.As(err, &ee) && ee.ExitCode() == 127
}

func runAgentAPICommand(ctx context.Context, exe, lsAddr, csrfToken, convID, text string) (error, bool) {
	runCtx, cancel := context.WithTimeout(ctx, pushExecTimeout)
	defer cancel()

	var cmd *exec.Cmd
	if isAgyBinary(exe) {
		cmd = exec.CommandContext(runCtx, exe, "agentapi", "send-message", "--title=C3", convID, text)
	} else {
		cmd = exec.CommandContext(runCtx, exe, "send-message", "--title=C3", convID, text)
	}
	cmd.Env = withAgentAPIEnv(os.Environ(), lsAddr, csrfToken)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	if err != nil {
		retryable := errors.Is(err, os.ErrNotExist) || isExitStatus127(err)
		detail := strings.TrimSpace(stdout.String())
		if s := strings.TrimSpace(stderr.String()); s != "" {
			if detail != "" {
				detail += "; " + s
			} else {
				detail = s
			}
		}
		if detail != "" {
			return fmt.Errorf("agentapi send-message: %w (%s)", err, detail), retryable
		}
		return fmt.Errorf("agentapi send-message: %w", err), retryable
	}

	if out := bytes.TrimSpace(stdout.Bytes()); len(out) > 0 {
		var resp struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(out, &resp) == nil && resp.Error != "" {
			return fmt.Errorf("agentapi rpc error: %s", resp.Error), false
		}
	}
	return nil, false
}

func resolveAgentAPIFallback(appDataDir, currentExe string) string {
	if cand, err := resolveAgentAPIExe(appDataDir, ""); err == nil && cand != "" && cand != currentExe {
		return cand
	}
	if agyExe := resolveAgyFallbackExe(); agyExe != "" && agyExe != currentExe {
		return agyExe
	}
	return ""
}

func execAgentAPISendMessage(ctx context.Context, ep pushEndpoint, text string) error {
	exe := ep.agentAPIExe
	if agentAPIShimTargetMissing(exe) {
		if fb := resolveAgentAPIFallback(ep.appDataDir, exe); fb != "" {
			log.Printf("agy: pid=%d agentapi shim %q target missing — using %q", os.Getpid(), exe, fb)
			exe = fb
		}
	}
	err, retryable := runAgentAPICommand(ctx, exe, ep.lsAddress, ep.csrfToken, ep.conversationID, text)
	if err == nil || !retryable {
		return err
	}
	// A background agy self-update can leave ~/.gemini/antigravity-cli/bin/agentapi
	// pointing at a deleted agy.<ts>.old binary (exit 127 / ENOENT). Retry once
	// via a newly resolved agentapi or `agy agentapi send-message`.
	fallback := resolveAgentAPIFallback(ep.appDataDir, exe)
	if fallback == "" {
		return err
	}
	log.Printf("agy: pid=%d agentapi %q unavailable (%v) — retrying via %q", os.Getpid(), exe, err, fallback)
	retryErr, _ := runAgentAPICommand(ctx, fallback, ep.lsAddress, ep.csrfToken, ep.conversationID, text)
	return retryErr
}

func withAgentAPIEnv(base []string, lsAddr, csrfToken string) []string {
	out := make([]string, 0, len(base)+2)
	for _, kv := range base {
		if strings.HasPrefix(kv, "ANTIGRAVITY_LS_ADDRESS=") || strings.HasPrefix(kv, "ANTIGRAVITY_CSRF_TOKEN=") {
			continue
		}
		out = append(out, kv)
	}
	out = append(out,
		"ANTIGRAVITY_LS_ADDRESS="+lsAddr,
		"ANTIGRAVITY_CSRF_TOKEN="+csrfToken,
	)
	return out
}

func inboundKindLabel(in *c3types.Inbound) string {
	if in.IsEvent() {
		return string(in.Kind)
	}
	if len(in.Attachments) > 0 {
		return string(in.Attachments[0].Kind)
	}
	return "text"
}

func renderPushedInbound(msg *ipc.InboundMsg) string {
	var b strings.Builder
	chLabel := "Telegram"
	if ch := strings.TrimSpace(msg.Inbound.Channel); ch != "" && !strings.EqualFold(ch, "telegram") {
		chLabel = ch
	}
	if msg.Inbound.IsEvent() {
		b.WriteString("[C3 " + chLabel + "] " + renderEventContent(&msg.Inbound))
		if meta := eventMetaLine(&msg.Inbound); meta != "" {
			b.WriteString("\n" + meta)
		}
	} else {
		if c3types.InboundsHaveAttachment([]c3types.Inbound{msg.Inbound}) {
			b.WriteString("[C3 " + chLabel + "] " + c3types.RenderQueuedInbound(&msg.Inbound))
			b.WriteString("\n" + c3types.AttachmentFetchHint)
		} else {
			b.WriteString("[C3 " + chLabel + "] " + c3types.RenderQueuedInbound(&msg.Inbound))
		}
	}
	if msg.Pending > 0 {
		fmt.Fprintf(&b, "\n(%d pending — call `fetch_queue`)", msg.Pending)
	}
	return b.String()
}

func renderEventContent(in *c3types.Inbound) string {
	ev := in.Event
	switch {
	case ev != nil && ev.PollResult != nil:
		pr := ev.PollResult
		var b strings.Builder
		fmt.Fprintf(&b, "Poll results: %q — %d vote", pr.Question, pr.TotalVoters)
		if pr.TotalVoters != 1 {
			b.WriteString("s")
		}
		parts := make([]string, 0, len(pr.Options))
		for _, o := range pr.Options {
			parts = append(parts, fmt.Sprintf("%s:%d", o.Text, o.VoterCount))
		}
		if len(parts) > 0 {
			b.WriteString(" — ")
			b.WriteString(strings.Join(parts, " "))
		}
		if pr.IsClosed {
			b.WriteString(" (closed)")
		}
		return b.String()
	case ev != nil && ev.Reaction != nil:
		r := ev.Reaction
		var b strings.Builder
		fmt.Fprintf(&b, "%s reacted on message %d", eventSenderLabel(r.Actor), r.MessageID)
		if len(r.Added) > 0 {
			fmt.Fprintf(&b, " — added %s", strings.Join(r.Added, " "))
		}
		if len(r.Removed) > 0 {
			fmt.Fprintf(&b, " — removed %s", strings.Join(r.Removed, " "))
		}
		return b.String()
	case ev != nil && ev.Callback != nil:
		cb := ev.Callback
		return fmt.Sprintf("%s pressed a button (data=%q) on message %d", eventSenderLabel(cb.Actor), cb.Data, cb.MessageID)
	default:
		return fmt.Sprintf("(%s event)", in.Kind)
	}
}

func eventSenderLabel(s c3types.Sender) string {
	if s.Username != "" {
		return "@" + s.Username
	}
	if s.UserID != 0 {
		return "user " + strconv.FormatInt(s.UserID, 10)
	}
	return "someone"
}

func eventMetaLine(in *c3types.Inbound) string {
	var meta []string
	switch {
	case in.Sender.Username != "":
		meta = append(meta, "from=@"+in.Sender.Username)
	case in.Sender.UserID != 0:
		meta = append(meta, fmt.Sprintf("from=uid=%d", in.Sender.UserID))
	}
	if in.MessageID != 0 {
		meta = append(meta, fmt.Sprintf("message_id=%d", in.MessageID))
	}
	meta = append(meta, "event="+string(in.Kind))
	return strings.Join(meta, " ")
}

func inboundContentSummary(in *c3types.Inbound) string {
	var parts []string
	switch {
	case in.Sender.Username != "":
		parts = append(parts, "from=@"+in.Sender.Username)
	case in.Sender.UserID != 0:
		parts = append(parts, fmt.Sprintf("from=uid=%d", in.Sender.UserID))
	}
	if in.Text != "" {
		parts = append(parts, fmt.Sprintf("text=%q", in.Text))
	}
	for _, att := range in.Attachments {
		parts = append(parts, fmt.Sprintf("attach=%s/%d", att.Kind, att.Size))
	}
	if in.IsEvent() {
		parts = append(parts, fmt.Sprintf("event=%s", in.Kind))
	}
	if len(parts) == 0 {
		return "(no content)"
	}
	return strings.Join(parts, " ")
}

// ---------------------------------------------------------------------------
// CLI subcommand: `c3-agy-adapter register`
// ---------------------------------------------------------------------------

func runRegister() error {
	lsAddr := strings.TrimSpace(os.Getenv("ANTIGRAVITY_LS_ADDRESS"))
	token := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CSRF_TOKEN"))
	convID := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID"))
	if lsAddr == "" || token == "" || convID == "" {
		return fmt.Errorf("missing Antigravity session environment (need ANTIGRAVITY_LS_ADDRESS, ANTIGRAVITY_CSRF_TOKEN, ANTIGRAVITY_CONVERSATION_ID)")
	}
	sockPath, owner, err := discoverPushSocketForRegister()
	if err != nil {
		return err
	}

	conn, err := dialPushControl(sockPath, owner, time.Now().Add(pushControlTimeout))
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(pushControlTimeout))

	req := pushRegisterReq{
		Op:             "register",
		LSAddress:      lsAddr,
		CSRFToken:      token,
		ConversationID: convID,
		AppDataDir:     strings.TrimSpace(os.Getenv("ANTIGRAVITY_APP_DATA_DIR")),
		AgentAPIExe:    strings.TrimSpace(os.Getenv("ANTIGRAVITY_AGENTAPI_EXE")),
	}
	raw, err := json.Marshal(req)
	if err != nil {
		return err
	}
	// A listener that refuses this peer answers and closes at once, often
	// before the request goes out; its answer is still there to read, so a
	// failed write reads it before reporting the write.
	_, writeErr := conn.Write(append(raw, '\n'))
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if len(line) == 0 {
		if writeErr != nil {
			return fmt.Errorf("write register request: %w", writeErr)
		}
		return fmt.Errorf("read register response: %w", err)
	}
	var resp pushRegisterResp
	if err := json.Unmarshal(bytes.TrimSpace(line), &resp); err != nil {
		return fmt.Errorf("parse register response: %w", err)
	}
	if !resp.OK {
		return fmt.Errorf("register rejected: %s", resp.Error)
	}
	if resp.AttachedTopic != "" {
		fmt.Printf("live push active for conversation %s on %s (upgraded=%v)\n", resp.ConversationID, resp.AttachedTopic, resp.Upgraded)
	} else {
		fmt.Printf("live push armed for conversation %s (upgraded=%v)\n", resp.ConversationID, resp.Upgraded)
	}
	if resp.Warning != "" {
		fmt.Printf("warning: %s\n", resp.Warning)
	}
	return nil
}

// discoverPushSocketForRegister finds this process's own agy's push control
// socket and returns it with that agy's pid (0 for an explicit
// C3_AGY_PUSH_SOCK). The path must pass checkPushSocketPath.
func discoverPushSocketForRegister() (string, int, error) {
	if override := strings.TrimSpace(os.Getenv("C3_AGY_PUSH_SOCK")); override != "" {
		if err := checkPushSocketPath(override); err != nil {
			return "", 0, fmt.Errorf("C3_AGY_PUSH_SOCK=%q: %w", override, err)
		}
		return override, 0, nil
	}
	dir, err := agyPushSocketDir()
	if err != nil {
		return "", 0, err
	}
	// Only this process's own agy (an ancestor) names the socket to use. Never
	// pick another live socket: it belongs to another agy session.
	for _, pid := range ancestorPIDs(os.Getpid()) {
		cand := filepath.Join(dir, fmt.Sprintf("agy-push-%d.sock", pid))
		if _, err := os.Lstat(cand); err != nil {
			continue
		}
		if err := checkPushSocketPath(cand); err != nil {
			return "", 0, err
		}
		return cand, pid, nil
	}
	return "", 0, fmt.Errorf("no c3 push control socket for this agy process in %s (inside the terminal sandbox agy's process is not visible: re-run with BypassSandbox=true; otherwise restart the c3 MCP server via /mcp)", dir)
}

// dialPushControl dials the push control socket and, before anything is
// sent, checks the listener (verifyPushServer): `register` hands it agy's
// CSRF token, so it must be the c3 adapter of this process's agy (owner),
// never a listener someone else put there.
func dialPushControl(sockPath string, owner int, deadline time.Time) (net.Conn, error) {
	d := net.Dialer{Deadline: deadline}
	conn, err := d.Dial("unix", sockPath)
	if err != nil {
		return nil, fmt.Errorf("dial push control socket %s: %w", sockPath, err)
	}
	if err := verifyPushServer(conn, owner); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("refusing push control socket %s: %w", sockPath, err)
	}
	return conn, nil
}

// ---------------------------------------------------------------------------
// Antigravity PreInvocation hook: `c3-agy-adapter preinvocation-hook`
// ---------------------------------------------------------------------------

type agyHookStdin struct {
	ConversationID     string `json:"conversationId"`
	RootConversationID string `json:"rootConversationId"`
	TranscriptPath     string `json:"transcriptPath"`
}

type agySystemMessageStep struct {
	SystemMessage string `json:"systemMessage"`
}

type agyInjectStep struct {
	UserMessage   string                `json:"userMessage,omitempty"`
	SystemMessage *agySystemMessageStep `json:"systemMessage,omitempty"`
}

type agyPreInvocationOut struct {
	InjectSteps []agyInjectStep `json:"injectSteps,omitempty"`
}

// runPreInvocationHook implements `c3-agy-adapter preinvocation-hook`. It is
// wired into Antigravity's PreInvocation hook: on every model invocation it
// queries the sibling c3-agy-adapter over its local unix socket and injects any
// pending C3 Telegram/web messages as real `userMessage` steps so they appear
// visibly in the Antigravity TUI.
//
// The adapter only hands the messages out (pop_ui); they count as delivered
// once this hook has written them to stdout and said so ("ui_shown") on the
// same connection. A hook that times out or dies first never confirms, and the
// adapter keeps the messages for the next hook or its direct fallback.
//
// Always writes valid JSON to stdout and never fails the hook.
func runPreInvocationHook(stdin io.Reader, stdout io.Writer) {
	writeEmpty := func() { _, _ = io.WriteString(stdout, "{}\n") }

	raw, _ := io.ReadAll(io.LimitReader(stdin, 256*1024))
	var in agyHookStdin
	_ = json.Unmarshal(raw, &in)
	convID := strings.TrimSpace(in.ConversationID)
	rootID := strings.TrimSpace(in.RootConversationID)
	// Never intercept or steal the main conversation's Telegram messages inside a
	// nested subagent's PreInvocation hook.
	if rootID != "" && convID != "" && rootID != convID {
		writeEmpty()
		return
	}
	if convID == "" {
		convID = strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID"))
	}

	sockPath, owner, err := discoverPushSocketForRegister()
	if err != nil {
		writeEmpty()
		return
	}
	deadline := time.Now().Add(preInvHookTimeout)
	conn, err := dialPushControl(sockPath, owner, deadline)
	if err != nil {
		writeEmpty()
		return
	}
	defer conn.Close()
	_ = conn.SetDeadline(deadline)

	reqBytes, err := json.Marshal(pushRegisterReq{
		Op:             "pop_ui",
		ConversationID: convID,
		TranscriptPath: strings.TrimSpace(in.TranscriptPath),
		LSAddress:      strings.TrimSpace(os.Getenv("ANTIGRAVITY_LS_ADDRESS")),
		CSRFToken:      strings.TrimSpace(os.Getenv("ANTIGRAVITY_CSRF_TOKEN")),
		AppDataDir:     strings.TrimSpace(os.Getenv("ANTIGRAVITY_APP_DATA_DIR")),
		AgentAPIExe:    strings.TrimSpace(os.Getenv("ANTIGRAVITY_AGENTAPI_EXE")),
	})
	if err != nil {
		writeEmpty()
		return
	}
	if _, err := conn.Write(append(reqBytes, '\n')); err != nil {
		writeEmpty()
		return
	}
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil && len(line) == 0 {
		writeEmpty()
		return
	}
	var resp pushRegisterResp
	if err := json.Unmarshal(bytes.TrimSpace(line), &resp); err != nil || !resp.OK || (len(resp.Messages) == 0 && len(resp.DisplayMessages) == 0 && len(resp.SystemNotes) == 0) {
		writeEmpty()
		return
	}
	steps := make([]agyInjectStep, 0, len(resp.SystemNotes)+len(resp.DisplayMessages)+len(resp.Messages))
	for _, n := range resp.SystemNotes {
		if strings.TrimSpace(n) != "" {
			steps = append(steps, agyInjectStep{SystemMessage: &agySystemMessageStep{SystemMessage: n}})
		}
	}
	// Render mid-turn fallback DisplayMessages as real userMessage steps instead
	// of systemMessage.metadata.user_markdown: in agy 1.5.x, string values in
	// systemMessage.metadata trigger an upstream ScrubInternalFields panic that
	// silently drops the entire injectSteps array.
	for _, m := range resp.DisplayMessages {
		if strings.TrimSpace(m) != "" {
			steps = append(steps, agyInjectStep{UserMessage: m})
		}
	}
	for _, m := range resp.Messages {
		if strings.TrimSpace(m) != "" {
			steps = append(steps, agyInjectStep{UserMessage: m})
		}
	}
	if len(steps) == 0 {
		writeEmpty()
		return
	}
	outBytes, err := json.Marshal(agyPreInvocationOut{InjectSteps: steps})
	if err != nil {
		writeEmpty()
		return
	}
	if _, err := stdout.Write(append(outBytes, '\n')); err != nil {
		return
	}
	// The steps are with agy now: only this makes the adapter count them
	// delivered. Its own wait outlasts this hook's budget, so a fresh short
	// deadline is enough.
	ack, _ := json.Marshal(pushRegisterReq{Op: "ui_shown"})
	_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
	_, _ = conn.Write(append(ack, '\n'))
}
