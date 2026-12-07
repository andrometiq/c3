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
)

const (
	pushQueueSize      = 64
	uiDisplayQueueMax  = 32
	pushExecTimeout    = 30 * time.Second
	pushUpgradeTimeout = 3 * time.Second
	pushControlTimeout = 5 * time.Second
	preInvHookTimeout  = 250 * time.Millisecond
)

// uiPopWaitTimeout bounds how long deliverPushRequest waits for Antigravity's
// PreInvocation hook to pop a queued userMessage after waking the session.
// A var (not const) so tests can shorten it.
var uiPopWaitTimeout = 8 * time.Second

// receiptWaitBudget bounds post-delivery transcript.jsonl confirmation.
var receiptWaitBudget = 1500 * time.Millisecond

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
	convID   string
	text     string
	poppedCh chan struct{}
	popped   bool
}

// uiDisplayItem holds a message that already reached the model via direct
// agentapi <SYSTEM_MESSAGE> (for example mid-turn while tools were running)
// so the next PreInvocation hook can render it visibly in the TUI via
// systemMessage.metadata.user_markdown without duplicating model input.
type uiDisplayItem struct {
	convID   string
	markdown string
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
	Messages        []string `json:"messages,omitempty"`
	DisplayMessages []string `json:"display_messages,omitempty"`
	// SystemNotes are instructions for the agent, injected as system steps
	// before any message (today only registerNudgeText).
	SystemNotes []string `json:"system_notes,omitempty"`
	Error       string   `json:"error,omitempty"`
}

func agyPushSocketDir() (string, error) {
	base, err := agyRuntimeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(base, "c3"), nil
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

// resolveAgentAPIExe finds the standalone `agentapi` binary. Note that
// Antigravity CLI sets ANTIGRAVITY_AGENTAPI_EXE to the `agy` binary in some
// builds (which rejects `send-message`), so we only honor explicit exe paths
// whose basename is actually `agentapi` (or `agentapi.exe`), preferring
// <appDataDir>/bin/agentapi and ~/.gemini/antigravity-cli/bin/agentapi.
func resolveAgentAPIExe(appDataDir, explicitExe string) (string, error) {
	wantBase := strings.ToLower(agentAPIBaseName())
	isExecutableFile := func(p string) bool {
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

	if explicitExe = strings.TrimSpace(explicitExe); explicitExe != "" {
		if strings.ToLower(filepath.Base(explicitExe)) == wantBase && isExecutableFile(explicitExe) {
			return explicitExe, nil
		}
	}
	if appDataDir = strings.TrimSpace(appDataDir); appDataDir != "" {
		cand := filepath.Join(appDataDir, "bin", agentAPIBaseName())
		if isExecutableFile(cand) {
			return cand, nil
		}
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		for _, sub := range []string{"antigravity-cli", "antigravity"} {
			cand := filepath.Join(home, ".gemini", sub, "bin", agentAPIBaseName())
			if isExecutableFile(cand) {
				return cand, nil
			}
		}
	}
	if p, err := exec.LookPath(agentAPIBaseName()); err == nil {
		return p, nil
	}
	return "", fmt.Errorf("agentapi binary not found (checked app data dir, ~/.gemini/antigravity-cli/bin, PATH)")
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
	id = strings.TrimSpace(id)
	if id == "" || len(id) > 128 || id == "." || id == ".." || strings.HasPrefix(id, "-") {
		return false
	}
	if strings.ContainsAny(id, "/\\ \t\r\n") {
		return false
	}
	for _, r := range id {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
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
	if envID := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID")); envID != "" {
		return envID
	}
	if pID := ownerPresenceConversationID(); pID != "" {
		a.updateConversationMeta(pID, "")
		return pID
	}
	if hID, tp := readOwnerHandoffConversationID(os.Getppid()); hID != "" {
		a.updateConversationMeta(hID, tp)
		return hID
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
	a.pushMu.Lock()
	prev := a.convID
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
		log.Printf("agy: active conversation_id updated to %s", cid)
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
	sockPath, err := agyPushSocketPathForPID(os.Getppid())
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

	if err := verifyPeerCred(conn); err != nil {
		log.Printf("agy: rejected push control connection: %v", err)
		writePushControlResp(conn, pushRegisterResp{OK: false, Error: "unauthorized peer"})
		return
	}

	br := bufio.NewReader(conn)
	line, err := br.ReadBytes('\n')
	if err != nil && len(line) == 0 {
		return
	}
	var req pushRegisterReq
	if err := json.Unmarshal(bytes.TrimSpace(line), &req); err != nil {
		writePushControlResp(conn, pushRegisterResp{OK: false, Error: "invalid json"})
		return
	}
	switch req.Op {
	case "register":
		resp := a.applyPushRegistration(ctx, req)
		writePushControlResp(conn, resp)
	case "pop_ui":
		resp := a.handlePopUI(req)
		writePushControlResp(conn, resp)
	default:
		writePushControlResp(conn, pushRegisterResp{OK: false, Error: fmt.Sprintf("unsupported op %q", req.Op)})
	}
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
	if switched {
		a.beginConversationSwitch(convID)
	} else if prevConv == "" {
		a.recoverLearnedConversation(convID)
	}

	log.Printf("agy: registered live push endpoint (conv=%s ls=%s)", convID, lsAddr)

	upgraded := false
	if a.deliveryAccepted.Load() {
		if a.reportDeliveryFacts() {
			upgraded = true
			log.Printf("agy: push now armed — published live delivery_report without reconnect")
		}
	} else if a.helloCannotRender.Load() {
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

	return pushRegisterResp{
		OK:             true,
		ConversationID: convID,
		Upgraded:       upgraded,
		AttachedTopic:  a.currentTopicName(),
	}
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

func (a *adapter) handlePopUI(req pushRegisterReq) pushRegisterResp {
	if a.preInvHookSeen.CompareAndSwap(false, true) {
		log.Printf("agy: PreInvocation hook active (visible TUI userMessage delivery enabled)")
	}
	a.updateConversationMeta(req.ConversationID, req.TranscriptPath)

	cid := strings.TrimSpace(req.ConversationID)
	a.uiMu.Lock()
	var msgs []string
	var keep []*uiPendingItem
	for _, it := range a.uiQueue {
		if cid == "" || it.convID == "" || it.convID == cid {
			msgs = append(msgs, it.text)
			if !it.popped {
				it.popped = true
				close(it.poppedCh)
			}
		} else {
			keep = append(keep, it)
		}
	}
	a.uiQueue = keep

	var displayMsgs []string
	var keepDisplay []uiDisplayItem
	for _, it := range a.uiDisplayQueue {
		if cid == "" || it.convID == "" || it.convID == cid {
			displayMsgs = append(displayMsgs, it.markdown)
		} else {
			keepDisplay = append(keepDisplay, it)
		}
	}
	a.uiDisplayQueue = keepDisplay
	a.uiMu.Unlock()

	var notes []string
	if !a.pushArmed() && a.holdsRoute() && a.registerNudgePending.CompareAndSwap(true, false) {
		notes = append(notes, registerNudgeText)
	}

	return pushRegisterResp{
		OK:              true,
		ConversationID:  a.currentConversationID(),
		Messages:        msgs,
		DisplayMessages: displayMsgs,
		SystemNotes:     notes,
	}
}

// registerNudgeText is told to the agent once after each re-attach the broker
// made on its own (a recovery), on the next turn, when the session holds a
// route but live push is not armed. Antigravity does not give its
// language-server credentials to MCP servers (the agent's shell has them), so
// a reopened session stays pull-only until the agent runs `register`; it never
// calls attach itself, so the plugin rule "register after attach" would not
// fire.
const registerNudgeText = "C3: this session is attached to a Telegram topic, but live push is not armed in this Antigravity process (it was reopened). Run `c3-agy-adapter register` once via run_command with BypassSandbox: true so inbound messages arrive automatically, then call C3's fetch_queue tool (limit: \"all\") to read anything held while it was closed."

// holdsRoute reports whether this adapter currently holds at least one route.
func (a *adapter) holdsRoute() bool {
	a.amu.Lock()
	defer a.amu.Unlock()
	return len(a.routes) > 0 || a.attachedTopic != ""
}

func (a *adapter) enqueueUIDisplay(convID, text string) {
	md := strings.TrimSpace(text)
	if md == "" {
		return
	}
	a.uiMu.Lock()
	a.uiDisplayQueue = append(a.uiDisplayQueue, uiDisplayItem{convID: convID, markdown: md})
	if len(a.uiDisplayQueue) > uiDisplayQueueMax {
		a.uiDisplayQueue = a.uiDisplayQueue[len(a.uiDisplayQueue)-uiDisplayQueueMax:]
	}
	a.uiMu.Unlock()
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

// removeUIItemIfUnpopped removes item from a.uiQueue if handlePopUI has not
// already consumed it. Returns true if item was ALREADY popped (caller must NOT
// fall back and double-deliver).
func (a *adapter) removeUIItemIfUnpopped(item *uiPendingItem) bool {
	a.uiMu.Lock()
	defer a.uiMu.Unlock()
	if item.popped {
		return true
	}
	for i, it := range a.uiQueue {
		if it == item {
			a.uiQueue = append(a.uiQueue[:i], a.uiQueue[i+1:]...)
			break
		}
	}
	return false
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
	tpath := a.currentTranscriptPath(ep)
	preOffset, hadTranscript := transcriptFileSize(tpath)
	marker := receiptMarker(&req.msg, text)

	via, err := a.deliverTextWithHook(ctx, ep, text, req.msg.Inbound.MessageID, uiPopWaitTimeout)
	if err != nil {
		a.pushBlocked.Store(true)
		log.Printf("agy: push FAIL kind=%s message_id=%d: %v — NOT acked, stays queued — CONTENT: %s",
			inboundKindLabel(&req.msg.Inbound), req.msg.Inbound.MessageID, err, inboundContentSummary(&req.msg.Inbound))
		return
	}

	receiptStatus := "rpc"
	if hadTranscript && marker != "" {
		if waitTranscriptReceipt(ctx, tpath, preOffset, marker, receiptWaitBudget) {
			receiptStatus = "transcript"
		}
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

func execAgentAPISendMessage(ctx context.Context, ep pushEndpoint, text string) error {
	runCtx, cancel := context.WithTimeout(ctx, pushExecTimeout)
	defer cancel()

	cmd := exec.CommandContext(runCtx, ep.agentAPIExe, "send-message", "--title=C3", ep.conversationID, text)
	cmd.Env = withAgentAPIEnv(os.Environ(), ep.lsAddress, ep.csrfToken)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	if err != nil {
		detail := strings.TrimSpace(stdout.String())
		if s := strings.TrimSpace(stderr.String()); s != "" {
			if detail != "" {
				detail += "; " + s
			} else {
				detail = s
			}
		}
		if detail != "" {
			return fmt.Errorf("agentapi send-message: %w (%s)", err, detail)
		}
		return fmt.Errorf("agentapi send-message: %w", err)
	}

	if out := bytes.TrimSpace(stdout.Bytes()); len(out) > 0 {
		var resp struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(out, &resp) == nil && resp.Error != "" {
			return fmt.Errorf("agentapi rpc error: %s", resp.Error)
		}
	}
	return nil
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
	sockPath, err := discoverPushSocketForRegister()
	if err != nil {
		return err
	}

	d := net.Dialer{Timeout: pushControlTimeout}
	conn, err := d.Dial("unix", sockPath)
	if err != nil {
		return fmt.Errorf("dial push control socket %s: %w", sockPath, err)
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
	if _, err := conn.Write(append(raw, '\n')); err != nil {
		return fmt.Errorf("write register request: %w", err)
	}

	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil && len(line) == 0 {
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
	return nil
}

func discoverPushSocketForRegister() (string, error) {
	if override := strings.TrimSpace(os.Getenv("C3_AGY_PUSH_SOCK")); override != "" {
		if fi, err := os.Stat(override); err == nil && fi.Mode()&os.ModeSocket != 0 {
			return override, nil
		}
		return "", fmt.Errorf("C3_AGY_PUSH_SOCK=%q is not a live unix socket", override)
	}
	dir, err := agyPushSocketDir()
	if err != nil {
		return "", err
	}
	for _, pid := range ancestorPIDs(os.Getpid()) {
		cand := filepath.Join(dir, fmt.Sprintf("agy-push-%d.sock", pid))
		if fi, err := os.Stat(cand); err == nil && fi.Mode()&os.ModeSocket != 0 {
			return cand, nil
		}
	}
	// Fail-closed fallback: only bind when uniquely one live agy-push socket exists.
	if cand, count := uniqueLiveAgyPushSocket(dir); cand != "" {
		return cand, nil
	} else if count > 1 {
		return "", fmt.Errorf("multiple live agy push sockets in %s and no ancestor PID match (re-run with BypassSandbox=true so host ancestor PIDs are visible)", dir)
	}
	return "", fmt.Errorf("no live agy push control socket found in %s (re-run with BypassSandbox=true if running inside the terminal sandbox, or restart the c3 MCP server via /mcp)", dir)
}

func uniqueLiveAgyPushSocket(dir string) (string, int) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", 0
	}
	var live []string
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, "agy-push-") || !strings.HasSuffix(name, ".sock") {
			continue
		}
		pidStr := strings.TrimSuffix(strings.TrimPrefix(name, "agy-push-"), ".sock")
		pid, err := strconv.Atoi(pidStr)
		if err != nil || pid <= 0 || !processAlive(pid) {
			continue
		}
		p := filepath.Join(dir, name)
		if fi, err := os.Stat(p); err == nil && fi.Mode()&os.ModeSocket != 0 {
			live = append(live, p)
		}
	}
	if len(live) == 1 {
		return live[0], 1
	}
	return "", len(live)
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
	SystemMessage string         `json:"systemMessage"`
	Metadata      map[string]any `json:"metadata,omitempty"`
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

	sockPath, err := discoverPushSocketForRegister()
	if err != nil {
		writeEmpty()
		return
	}
	d := net.Dialer{Timeout: preInvHookTimeout}
	conn, err := d.Dial("unix", sockPath)
	if err != nil {
		writeEmpty()
		return
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(preInvHookTimeout))

	reqBytes, err := json.Marshal(pushRegisterReq{
		Op:             "pop_ui",
		ConversationID: convID,
		TranscriptPath: strings.TrimSpace(in.TranscriptPath),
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
	for _, m := range resp.DisplayMessages {
		if strings.TrimSpace(m) != "" {
			steps = append(steps, agyInjectStep{
				SystemMessage: &agySystemMessageStep{
					SystemMessage: "",
					Metadata:      map[string]any{"user_markdown": m},
				},
			})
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
	_, _ = stdout.Write(append(outBytes, '\n'))
}
