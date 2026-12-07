package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/agyhandoff"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/sessionhandoff"
)

const (
	agyInjectTimeout             = 30 * time.Second
	defaultHandoffPollUnresolved = 500 * time.Millisecond
	defaultHandoffPollResolved   = 2 * time.Second
)

type agyLiveTarget struct {
	ConversationID string
	LSAddress      string
	CSRFToken      string
	AgentAPIExe    string
	UnixNano       int64
}

func liveTargetFromEndpoint(ep agyhandoff.LiveEndpoint) agyLiveTarget {
	return agyLiveTarget{
		ConversationID: ep.ConversationID,
		LSAddress:      ep.LSAddress,
		CSRFToken:      ep.CSRFToken,
		AgentAPIExe:    ep.AgentAPIExe,
		UnixNano:       ep.UnixNano,
	}
}

func endpointFromLiveTarget(t agyLiveTarget) agyhandoff.LiveEndpoint {
	return agyhandoff.LiveEndpoint{
		ConversationID: t.ConversationID,
		LSAddress:      t.LSAddress,
		CSRFToken:      t.CSRFToken,
		AgentAPIExe:    t.AgentAPIExe,
		UnixNano:       t.UnixNano,
	}
}

// initAgyHost resolves the owning Antigravity CLI process and owner key and
// probes for an initial live target from direct env or the volatile handoff.
// Called by run() (not newAdapter()) so unit tests stay hermetic even when
// executed inside an Antigravity session.
func (a *adapter) initAgyHost() {
	readers := hostid.PlatformProcReaders()
	ppid := os.Getppid()
	if pid, ok := hostid.IdentifiedAgyHost(ppid, readers); ok {
		a.agyPID = pid
	}
	if key, ok := hostid.AgyOwnerKey(ppid, readers); ok {
		a.ownerKey = key
	}
	a.probeInitialLiveTarget()
}

func (a *adapter) probeInitialLiveTarget() {
	if ep, ok := probeEnvLiveTarget(); ok {
		target := liveTargetFromEndpoint(ep)
		a.liveMu.Lock()
		a.liveTarget = &target
		a.sessionID = ep.ConversationID
		a.liveMu.Unlock()
		log.Printf("agy: live target ready from env (ls=%s) — live push enabled", target.LSAddress)
		return
	}
	if envConv := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID")); envConv != "" {
		a.liveMu.Lock()
		a.sessionID = envConv
		a.liveMu.Unlock()
	}
	if a.ownerKey == "" {
		log.Printf("agy: no Antigravity owner key resolved — awaiting direct env or pull-only via fetch_queue")
		return
	}
	if ep, ok := agyhandoff.Read(a.ownerKey); ok {
		target := liveTargetFromEndpoint(ep)
		a.liveMu.Lock()
		a.liveTarget = &target
		a.sessionID = ep.ConversationID
		a.liveMu.Unlock()
		log.Printf("agy: live target ready from handoff (owner=%s ls=%s) — live push enabled", a.ownerKey, target.LSAddress)
	} else {
		log.Printf("agy: no live target yet (owner=%s) — starting in queue_only until Antigravity session hook runs", a.ownerKey)
	}
	if sh, ok := sessionhandoff.Read(a.ownerKey); ok {
		a.liveMu.Lock()
		if a.sessionID == "" && sh.StableSessionID != "" {
			a.sessionID = sh.StableSessionID
		}
		if sh.CWD != "" {
			a.sessionCWD = sh.CWD
		}
		a.liveMu.Unlock()
	}
}

func probeEnvLiveTarget() (agyhandoff.LiveEndpoint, bool) {
	convID := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID"))
	lsAddr := strings.TrimSpace(os.Getenv("ANTIGRAVITY_LS_ADDRESS"))
	csrf := os.Getenv("ANTIGRAVITY_CSRF_TOKEN")
	if convID == "" || lsAddr == "" || csrf == "" {
		return agyhandoff.LiveEndpoint{}, false
	}
	exe := strings.TrimSpace(os.Getenv("ANTIGRAVITY_AGENTAPI_EXE"))
	if exe != "" && agyhandoff.ValidateAgentAPIExe(exe) != nil {
		exe = ""
	}
	ep := agyhandoff.LiveEndpoint{
		ConversationID: convID,
		LSAddress:      lsAddr,
		CSRFToken:      csrf,
		AgentAPIExe:    exe,
	}
	if err := agyhandoff.Validate(ep); err != nil {
		return agyhandoff.LiveEndpoint{}, false
	}
	return ep, true
}

func (a *adapter) hasLiveTarget() bool {
	return a.agyRenderRoute().State == ipc.RenderCapable
}

func (a *adapter) activeLiveTarget() (agyLiveTarget, bool) {
	a.liveMu.Lock()
	defer a.liveMu.Unlock()
	if a.liveTarget == nil || a.liveFailed {
		return agyLiveTarget{}, false
	}
	return *a.liveTarget, true
}

func (a *adapter) markLiveFailed(reason string) {
	a.liveMu.Lock()
	a.liveFailed = true
	a.liveFailReason = reason
	a.liveMu.Unlock()
}

func (a *adapter) currentSessionID() string {
	a.liveMu.Lock()
	sid := a.sessionID
	a.liveMu.Unlock()
	if sid != "" {
		return sid
	}
	return strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID"))
}

func (a *adapter) adapterCWD() string {
	if cwd := os.Getenv("C3_AGY_CWD"); cwd != "" {
		return cwd
	}
	a.liveMu.Lock()
	hcwd := a.sessionCWD
	a.liveMu.Unlock()
	if hcwd != "" {
		return hcwd
	}
	cwd, _ := os.Getwd()
	return cwd
}

func (a *adapter) lastRecoveredSID() string {
	a.liveMu.Lock()
	defer a.liveMu.Unlock()
	return a.recoveredSID
}

func (a *adapter) setRecoveredSID(sid string) {
	a.liveMu.Lock()
	a.recoveredSID = sid
	a.liveMu.Unlock()
}

func (a *adapter) handoffPollInterval(resolved bool) time.Duration {
	if resolved {
		if a.handoffResolvedInterval > 0 {
			return a.handoffResolvedInterval
		}
		return defaultHandoffPollResolved
	}
	if a.handoffUnresolvedInterval > 0 {
		return a.handoffUnresolvedInterval
	}
	return defaultHandoffPollUnresolved
}

// syncHandoffState reads agyhandoff + sessionhandoff for a.ownerKey (plus
// direct env fallback), updates liveTarget / sessionID / sessionCWD, and
// publishes OpRenderState when render capability changed. Returns whether a
// live target is currently ready plus the latest known session ID and whether
// it differs from the previously recorded session ID.
func (a *adapter) syncHandoffState() (resolved bool, newSID string, sidChanged bool) {
	var (
		ep    agyhandoff.LiveEndpoint
		hasEP bool
		sh    sessionhandoff.Entry
		hasSH bool
	)
	if a.ownerKey != "" {
		ep, hasEP = agyhandoff.Read(a.ownerKey)
		sh, hasSH = sessionhandoff.Read(a.ownerKey)
	}
	if !hasEP {
		ep, hasEP = probeEnvLiveTarget()
	}

	routeChanged := false
	a.liveMu.Lock()
	prevTarget := a.liveTarget
	prevSID := a.sessionID

	if hasEP {
		cand := liveTargetFromEndpoint(ep)
		shouldUpdate := false
		switch {
		case prevTarget == nil:
			shouldUpdate = true
		case cand.UnixNano > prevTarget.UnixNano:
			shouldUpdate = true
		case cand.UnixNano == prevTarget.UnixNano &&
			(cand.ConversationID != prevTarget.ConversationID ||
				cand.LSAddress != prevTarget.LSAddress ||
				cand.CSRFToken != prevTarget.CSRFToken ||
				cand.AgentAPIExe != prevTarget.AgentAPIExe):
			shouldUpdate = true
		}
		if shouldUpdate {
			cp := cand
			a.liveTarget = &cp
			if a.liveFailed {
				a.liveFailed = false
				a.liveFailReason = ""
				routeChanged = true
			}
			if prevTarget == nil {
				routeChanged = true
			}
			if ep.ConversationID != "" && ep.ConversationID != a.sessionID {
				a.sessionID = ep.ConversationID
			}
		}
	}
	if hasSH {
		if sh.CWD != "" {
			a.sessionCWD = sh.CWD
		}
		if !hasEP && sh.StableSessionID != "" && sh.StableSessionID != a.sessionID {
			a.sessionID = sh.StableSessionID
		}
	}
	newSID = a.sessionID
	sidChanged = newSID != "" && newSID != prevSID
	resolved = a.liveTarget != nil && !a.liveFailed
	a.liveMu.Unlock()

	if routeChanged {
		a.publishAgyRenderRoute()
	}
	return resolved, newSID, sidChanged
}

// refreshAgyHandoff syncs handoff files and triggers OpRecoverSession when a
// session ID is newly discovered or changes mid-session.
func (a *adapter) refreshAgyHandoff(ctx context.Context) bool {
	resolved, sid, sidChanged := a.syncHandoffState()
	if sid == "" {
		return resolved
	}
	epoch := a.currentIdentityEpoch()
	if !epoch.ready.Load() {
		return resolved
	}
	lastRec := a.lastRecoveredSID()
	cwd := a.adapterCWD()
	if !epoch.recoverFired.Load() {
		a.recoverStarted.Store(true)
		a.fireRecover(ctx, sid, cwd)
	} else if (sidChanged || sid != lastRec) && lastRec != "" && sid != lastRec {
		a.fireRecoverConversationChange(ctx, sid, cwd)
	}
	return resolved
}

// watchForAgyHandoff polls the Antigravity hook handoff files (500ms while
// unresolved, 2s once resolved) to discover live endpoints, recover sessions,
// and pick up conversation switches or endpoint refreshes after failure.
func (a *adapter) watchForAgyHandoff(ctx context.Context) {
	if a.ownerKey == "" {
		return
	}
	for {
		resolved := a.refreshAgyHandoff(ctx)
		timer := time.NewTimer(a.handoffPollInterval(resolved))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// fireRecoverConversationChange informs the broker when the Antigravity hook
// reports a different conversation ID inside the same running agy process,
// without disturbing the initial connection epoch's settled identity gate.
func (a *adapter) fireRecoverConversationChange(ctx context.Context, stableID, cwd string) {
	a.recoverMu.Lock()
	defer a.recoverMu.Unlock()
	if stableID == "" || stableID == a.lastRecoveredSID() {
		return
	}
	conn := a.currentConn()
	if conn == nil {
		return
	}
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

	req := ipc.RecoverSessionReq{Op: ipc.OpRecoverSession, StableSessionID: stableID, CWD: cwd}
	if err := conn.WriteJSON(req); err != nil {
		log.Printf("recover-session (conversation change) write failed: %v", err)
		return
	}
	a.setRecoveredSID(stableID)
	select {
	case <-ctx.Done():
	case <-time.After(recoverRespTimeout):
		log.Printf("recover-session (conversation change) timed out")
	case resp := <-respCh:
		if resp.Err != "" {
			log.Printf("recover-session (conversation change) failed: %s", resp.Err)
			return
		}
		if !resp.Recovered {
			log.Printf("recover-session: switched conversation=%s registered (no prior attachment)", stableID)
			return
		}
		if resp.Channel != channel.BoardChannelName {
			a.rememberAttach(rememberedIdentityReq(cwd, resp.ChatID, resp.TopicID, resp.Group))
		}
		log.Printf("recover-session: auto-attached switched conversation to %q (queued=%d)", resp.Name, resp.QueuedCount)
		if text := renderAgyRecoverNotice(resp); text != "" {
			a.emitRecoverNotice(text)
		}
	}
}

// handleInbound renders one broker push. System advisories render as MCP log
// notifications. Non-system inbound is injected live via `agy agentapi
// send-message` when a live target is present; on confirmed success, non-event
// messages are acked with OpInboundDelivered. On failure, we refresh the
// handoff once (retrying if UnixNano advanced); if still failing we do NOT ack
// (preserving the durable queue per D039) and downgrade render state to
// queue_only until the next session hook refreshes the endpoint.
func (a *adapter) handleInbound(ctx context.Context, msg *ipc.InboundMsg) {
	if msg.Inbound.Kind == c3types.InboundSystem {
		a.handleSystemInbound(&msg.Inbound)
		return
	}

	kind := "text"
	if msg.Inbound.IsEvent() {
		kind = string(msg.Inbound.Kind)
	} else if len(msg.Inbound.Attachments) > 0 && msg.Inbound.Attachments[0].Kind != "" {
		kind = msg.Inbound.Attachments[0].Kind
	}

	target, ok := a.activeLiveTarget()
	if !ok && a.ownerKey != "" {
		// One quick opportunistic check in case a hook just wrote the endpoint.
		a.syncHandoffState()
		target, ok = a.activeLiveTarget()
	}
	if !ok {
		log.Printf("agy: dropped non-system inbound push (kind=%q message_id=%d) — host is queue_only (awaiting Antigravity session hook); human messages remain in the durable queue for fetch_queue", kind, msg.Inbound.MessageID)
		return
	}

	text := a.originTag(&msg.Inbound) + renderInjectedPrompt(msg)
	if err := a.injectWithRetry(ctx, target, text); err != nil {
		// Landing NOT confirmed → do NOT ack. The message stays queued as
		// backlog (recoverable via fetch_queue). Downgrade render state to
		// queue_only so subsequent messages hold safely until the next hook
		// refreshes the endpoint.
		log.Printf("agy: inject FAIL kind=%s message_id=%d: %v — NOT acked, stays queued — CONTENT: %s",
			kind, msg.Inbound.MessageID, err, inboundContentSummary(&msg.Inbound))
		a.markLiveFailed(agyRenderReasonPushFailed)
		a.publishAgyRenderRoute()
		return
	}

	log.Printf("agy: injected kind=%s message_id=%d covered=%d pending=%d",
		kind, msg.Inbound.MessageID, msg.Covered, msg.Pending)

	// Ack only after confirmed landing, never for synthesized events.
	if msg.Inbound.IsEvent() || msg.Covered < 1 {
		return
	}
	if !ipc.ProtocolStateChangesCompatible(int(a.brokerVersion.Load())) {
		log.Printf("agy: inbound_delivered skipped: broker protocol outside the state-change compatibility window — line stays queued")
		return
	}
	if conn := a.currentConn(); conn != nil {
		_ = conn.WriteJSON(ipc.InboundDeliveredMsg{
			Op: ipc.OpInboundDelivered, UpdateID: msg.Inbound.MessageID, OK: true,
			Count: msg.Covered, DeliveryToken: msg.DeliveryToken,
		})
	}
}

func (a *adapter) injectWithRetry(ctx context.Context, target agyLiveTarget, text string) error {
	if strings.TrimSpace(text) == "" {
		return errors.New("empty inject text")
	}
	a.injectMu.Lock()
	defer a.injectMu.Unlock()

	err := a.runInject(ctx, target, text)
	if err == nil {
		return nil
	}
	// On failure, re-read agyhandoff once; if UnixNano is newer, retry once.
	if a.ownerKey != "" {
		if refreshed, ok := agyhandoff.Read(a.ownerKey); ok && refreshed.UnixNano > target.UnixNano {
			nextTarget := liveTargetFromEndpoint(refreshed)
			a.liveMu.Lock()
			cp := nextTarget
			a.liveTarget = &cp
			a.liveFailed = false
			a.liveFailReason = ""
			if refreshed.ConversationID != "" {
				a.sessionID = refreshed.ConversationID
			}
			a.liveMu.Unlock()
			if retryErr := a.runInject(ctx, nextTarget, text); retryErr == nil {
				return nil
			} else {
				err = retryErr
			}
		}
	}
	return err
}

func (a *adapter) runInject(ctx context.Context, target agyLiveTarget, text string) error {
	if a.injectRunner != nil {
		return a.injectRunner(ctx, target, text)
	}
	return execAgentAPISendMessage(ctx, target, text)
}

func execAgentAPISendMessage(ctx context.Context, target agyLiveTarget, text string) error {
	if err := agyhandoff.Validate(endpointFromLiveTarget(target)); err != nil {
		return err
	}
	exe := target.AgentAPIExe
	if exe == "" {
		if p, err := exec.LookPath("agy"); err == nil {
			exe = p
		} else {
			exe = "agy"
		}
	}
	injectCtx, cancel := context.WithTimeout(ctx, agyInjectTimeout)
	defer cancel()

	// CSRF token and LS address go strictly in cmd.Env — NEVER in argv.
	cmd := exec.CommandContext(injectCtx, exe, "agentapi", "send-message", "--title=C3", target.ConversationID, text)
	cmd.Env = withAgyAgentAPIEnv(os.Environ(), target.LSAddress, target.CSRFToken)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		detail := strings.TrimSpace(stderr.String())
		if detail == "" {
			detail = strings.TrimSpace(stdout.String())
		}
		if len(detail) > 256 {
			detail = detail[:256] + "..."
		}
		if detail != "" {
			return fmt.Errorf("agentapi send-message failed (%v): %s", err, sanitizeSecret(detail, target.CSRFToken))
		}
		return fmt.Errorf("agentapi send-message failed: %s", sanitizeSecret(err.Error(), target.CSRFToken))
	}

	if apiErr := extractAgentAPIJSONError(stdout.Bytes()); apiErr != "" {
		return fmt.Errorf("agentapi send-message returned error: %s", sanitizeSecret(apiErr, target.CSRFToken))
	}
	if apiErr := extractAgentAPIJSONError(stderr.Bytes()); apiErr != "" {
		return fmt.Errorf("agentapi send-message stderr error: %s", sanitizeSecret(apiErr, target.CSRFToken))
	}
	return nil
}

func withAgyAgentAPIEnv(base []string, lsAddr, csrfToken string) []string {
	out := make([]string, 0, len(base)+2)
	for _, kv := range base {
		if strings.HasPrefix(kv, "ANTIGRAVITY_LS_ADDRESS=") || strings.HasPrefix(kv, "ANTIGRAVITY_CSRF_TOKEN=") {
			continue
		}
		out = append(out, kv)
	}
	out = append(out, "ANTIGRAVITY_LS_ADDRESS="+lsAddr, "ANTIGRAVITY_CSRF_TOKEN="+csrfToken)
	return out
}

func sanitizeSecret(s, secret string) string {
	if secret == "" {
		return s
	}
	return strings.ReplaceAll(s, secret, "[redacted]")
}

// extractAgentAPIJSONError checks whether raw (or any JSON-object line within
// raw) contains a non-empty "error" field.
func extractAgentAPIJSONError(raw []byte) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return ""
	}
	if msg := jsonObjectErrorField(trimmed); msg != "" {
		return msg
	}
	for _, line := range bytes.Split(trimmed, []byte{'\n'}) {
		line = bytes.TrimSpace(line)
		if len(line) > 0 && line[0] == '{' {
			if msg := jsonObjectErrorField(line); msg != "" {
				return msg
			}
		}
	}
	return ""
}

func jsonObjectErrorField(data []byte) string {
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		return ""
	}
	v, ok := m["error"]
	if !ok || v == nil {
		return ""
	}
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case bool:
		if x {
			return "true"
		}
		return ""
	case float64:
		if x != 0 {
			return strconv.FormatFloat(x, 'f', -1, 64)
		}
		return ""
	case map[string]any:
		if len(x) == 0 {
			return ""
		}
		if b, err := json.Marshal(x); err == nil {
			return string(b)
		}
		return "error object"
	case []any:
		if len(x) == 0 {
			return ""
		}
		if b, err := json.Marshal(x); err == nil {
			return string(b)
		}
		return "error list"
	default:
		return fmt.Sprint(x)
	}
}

// ---------------------------------------------------------------------------
// Live-push prompt rendering (mirroring cmd/c3-dcode-adapter)
// ---------------------------------------------------------------------------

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

func renderInjectedPrompt(msg *ipc.InboundMsg) string {
	var b strings.Builder
	if msg.Inbound.IsEvent() {
		b.WriteString("[Telegram] " + renderEventContent(&msg.Inbound))
		if meta := eventMetaLine(&msg.Inbound); meta != "" {
			b.WriteString("\n" + meta)
		}
	} else {
		b.WriteString("[Telegram] " + c3types.RenderQueuedInbound(&msg.Inbound))
		if c3types.InboundsHaveAttachment([]c3types.Inbound{msg.Inbound}) {
			b.WriteString("\n" + c3types.AttachmentFetchHint)
		}
	}
	if msg.Pending > 0 {
		b.WriteString(fmt.Sprintf("\n(%d pending — call `fetch_queue`)", msg.Pending))
	}
	return b.String()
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

func stopPollModeNote(liveReady bool) string {
	if liveReady {
		return " Poll-close events also arrive in the conversation automatically when live push is active (best-effort); this tool is the reliable, deterministic way to read the tally on demand."
	}
	return " Poll-close events arrive automatically only once live push activates after the Antigravity session hook runs; while pull-only, channel events are NOT delivered and are never queued for `fetch_queue`. stop_poll is the reliable, deterministic way to read the tally."
}
