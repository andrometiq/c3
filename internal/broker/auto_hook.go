package broker

import (
	"context"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

// grantCheckTimeout bounds the grant_check answer: the PreToolUse hook gives
// its whole round trip 300 ms.
const grantCheckTimeout = 300 * time.Millisecond

// grantDeliveredWait bounds the wait for grant_delivered after an allow. The
// hook sends it as soon as it has printed.
const grantDeliveredWait = time.Second

// handleAutoClient serves the single op of a transient hook connection, whose
// first frame (helloFrame) is an ipc.HookHelloMsg. The connection is never registered
// as an adapter and can never claim a route. HandleConn closes it when this
// returns.
func (b *Broker) handleAutoClient(conn *ipc.Conn, helloFrame []byte) {
	var hello ipc.HookHelloMsg
	if ipc.DecodeStrict(helloFrame, &hello) != nil || ipc.PeerProtocolVersion(hello.ProtocolVersion) != ipc.ProtocolVersion {
		return
	}
	// Nothing below may hold the connection past the hook's own bound.
	ctx, cancel := context.WithTimeout(b.ctx, autoHookBudgetMax)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if conn.WriteJSONContext(ctx, ipc.HelloAckMsg{Op: ipc.OpHelloAck}) != nil {
		return
	}
	raw, err := conn.ReadFrame()
	if err != nil {
		return
	}
	switch op, _ := ipc.PeekOp(raw); op {
	case ipc.OpAutoDenied:
		b.handleAutoDenied(conn, hello.CLI, raw)
	case ipc.OpGrantCheck:
		b.handleGrantCheck(conn, hello.CLI, raw)
	case ipc.OpAskReport:
		b.handleAskReport(hello.CLI, raw)
	}
}

// handleAutoDenied runs one denial: it opens (or joins) the request, sends the
// card for a new one, and holds the connection through the handoff (§5.4).
// Every path that arms nothing ends with "none" or a closed connection, which
// the hook treats the same way.
func (b *Broker) handleAutoDenied(conn *ipc.Conn, helloCLI string, raw []byte) {
	received := time.Now()
	settings := b.Mappings().AutoModeApprovalSettings()
	var req ipc.AutoDeniedReq
	inputHash, refusal := decodeAutoDenied(raw, helloCLI, &req)
	if helloCLI == "agy" && req.T3Thread != "" {
		if refusal == "" {
			if stub := b.sessionAdapter(t3Threads, req.T3Thread); stub != nil {
				routes := stub.Routes()
				hasConfirmed := slices.ContainsFunc(routes, func(r RouteKey) bool {
					_, ok := b.confirmedClaimGeneration(stub, r)
					return ok
				})
				hasGuest := slices.ContainsFunc(routes, b.isGuestChat)
				allowPolicy := hasConfirmed && !hasGuest && stub.t3AgyPolicy.Load()
				if outcome, rule := evaluateAgyT3Policy(settings, req, hasConfirmed, allowPolicy); outcome != "" {
					if rule == "t3_c3_mcp:reply" && stub.canT3Policy.Load() {
						if stubConn, ok := stub.ConnValue().(*ipc.Conn); ok && stubConn != nil {
							ctx, cancel := context.WithTimeout(b.ctx, 500*time.Millisecond)
							_ = stubConn.WriteJSONContext(ctx, ipc.T3HookReplyMsg{Op: ipc.OpT3HookReply})
							cancel()
						}
					}
					log.Printf("auto-approval agy-t3-policy thread=%q tool=%q hash=%s outcome=%s rule=%q",
						truncateRunes(req.T3Thread, 100), truncateRunes(req.ToolName, 100),
						inputHash, outcome, truncateRunes(rule, 120))
					writeAutoDecision(conn, received.Add(autoReplyTimeout), ipc.AutoDecisionMsg{
						Op:      ipc.OpAutoDecision,
						State:   ipc.AutoDecisionNone,
						Outcome: outcome,
					})
					return
				}
			}
		}
		// T3 Antigravity hooks never open standalone Telegram approval cards;
		// pass through so T3's own approval flow handles anything not policy-allowed.
		writeAutoDecision(conn, received.Add(autoReplyTimeout), autoNone)
		return
	}
	if !settings.EnabledForCLI(helloCLI) {
		writeAutoDecision(conn, received.Add(autoReplyTimeout), autoNone)
		return
	}
	if refusal == "" && helloCLI == "agy" {
		if owner := b.sessionAdapter(req.CLI, req.SessionID); owner != nil {
			route, _, hasRoute := b.resolveAutoRoute(owner)
			if outcome, rule := evaluateAgyPolicy(settings, req, hasRoute); outcome != "" {
				routeLabel := "unattached"
				if hasRoute {
					routeLabel = routeKeyStr(route)
				}
				log.Printf("auto-approval agy-policy session=%q route=%s tool=%q hash=%s outcome=%s rule=%q",
					truncateRunes(req.SessionID, 100), routeLabel, truncateRunes(req.ToolName, 100),
					inputHash, outcome, truncateRunes(rule, 120))
				writeAutoDecision(conn, received.Add(autoReplyTimeout), ipc.AutoDecisionMsg{
					Op:      ipc.OpAutoDecision,
					State:   ipc.AutoDecisionNone,
					Outcome: outcome,
				})
				return
			}
		}
		// Policy-only reasons (C3 MCP tools, ask_question redirects) never open
		// Telegram approval cards; answer plain none without noisy no-card logs.
		if isAgyPolicyOnlyReason(req.Reason) {
			writeAutoDecision(conn, received.Add(autoReplyTimeout), autoNone)
			return
		}
	}
	waiter := &autoWaiter{conn: conn}
	var r *autoRequest
	var isNew bool
	if refusal == "" {
		key := autoKey{AutoCallContext: req.AutoCallContext, inputHash: inputHash}
		b.awaitAutoConfirmation(autoConsumedCall{key: key, toolUseID: req.ToolUseID})
		r, isNew, refusal = b.openAutoRequest(req, inputHash, waiter, received)
	}
	if r == nil {
		if refusal != "" {
			// The classifier reason is not tool input; it is logged (escaped and
			// capped) so an unrecognised denial form can be seen (§5.7).
			log.Printf("auto-approval no-card session=%q tool=%q hash=%s classifier_reason=%q cause=%q",
				truncateRunes(req.SessionID, 100), truncateRunes(req.ToolName, 100), inputHash,
				truncateRunes(req.Reason, 200), refusal)
		}
		if helloCLI == "agy" && refusal == autoRefusalNoTelegramRoute {
			if owner := b.sessionAdapter(req.CLI, req.SessionID); owner != nil {
				for _, noticeRoute := range b.autoWebBoardNoticeRoutes(owner) {
					b.sendAutoPermissionNotice(noticeRoute, req.ToolName)
				}
			}
		}
		decision := autoNone
		if helloCLI == "agy" && isOperationalAutoRefusal(refusal) {
			currentSettings := b.Mappings().AutoModeApprovalSettings()
			if currentSettings.EnabledForCLI("agy") && currentSettings.DenyOnTimeout() {
				decision = ipc.AutoDecisionMsg{
					Op:      ipc.OpAutoDecision,
					State:   ipc.AutoDecisionNone,
					Outcome: ipc.AutoOutcomeCancelled,
				}
			}
		}
		writeAutoDecision(conn, received.Add(autoReplyTimeout), decision)
		return
	}
	frames, disconnected := readAutoFrames(conn)
	defer b.dropAutoWaiter(r, waiter)
	if isNew {
		go b.sendAutoCard(r, req.ToolInput, req.Reason)
	}
	b.awaitAutoOutcome(r, waiter, frames, disconnected)
}

// decodeAutoDenied strictly decodes an auto_denied frame and hashes its
// tool_input. On failure it returns a fixed cause for the audit log instead of
// the decoder's error, which can quote input. A hook names its CLI in hello
// and in the op; they must agree.
func decodeAutoDenied(raw []byte, helloCLI string, req *ipc.AutoDeniedReq) (inputHash, refusal string) {
	if ipc.DecodeStrict(raw, req) != nil {
		return "", "malformed frame"
	}
	if req.CLI != helloCLI || req.SessionID == "" || req.CWD == "" || req.ToolName == "" {
		return "", "missing or mismatched call context"
	}
	inputHash, err := ipc.ToolInputHash(req.ToolInput)
	if err != nil {
		return "", "tool_input is not strict JSON"
	}
	return inputHash, ""
}

// readAutoFrames watches a waiting hook connection. HandleConn's dispatch loop
// is not reading it, so without this a hook that exits would go unnoticed
// until the deadline. A second unanswered frame is a protocol violation and
// counts as the hook going away.
func readAutoFrames(conn *ipc.Conn) (<-chan []byte, <-chan struct{}) {
	frames := make(chan []byte, 1)
	disconnected := make(chan struct{})
	go func() {
		defer close(disconnected)
		for {
			frame, err := conn.ReadFrame()
			if err != nil {
				return
			}
			select {
			case frames <- frame:
			default:
				return
			}
		}
	}()
	return frames, disconnected
}

// awaitAutoOutcome drives one waiter through the handoff. Each frame is
// decided from request state at the moment of sending, never from anything
// remembered: "approved" while the operator's Allow awaits an ack, "armed"
// only while the grant is armed (consumable), "none" for anything else, and
// nothing after the deadline. A valid ack arms the grant (armAutoGrant); this
// waiter then announces it like any other. It returns when this waiter's
// exchange is over.
func (b *Broker) awaitAutoOutcome(r *autoRequest, waiter *autoWaiter, frames <-chan []byte, disconnected <-chan struct{}) {
	isApprovedSent := false
	for {
		b.auto.mu.Lock()
		isLive := b.refreshAutoLocked(r)
		state, changed, cancelDetail := r.state, r.changed, r.cancelDetail
		b.auto.mu.Unlock()
		switch {
		case isLive && state == autoArmed:
			// r.ctx ends when the grant does (used, expired, cancelled) and at
			// the deadline, so an announcement can't outlive the grant.
			ctx, cancel := context.WithTimeout(r.ctx, autoReplyTimeout)
			err := waiter.conn.WriteJSONContext(ctx, r.decision(ipc.AutoDecisionArmed))
			cancel()
			b.finishAutoAnnouncement(r, waiter, err)
			return
		case !isLive:
			decision := autoNone
			writeDeadline := r.deadline
			if r.key.CLI == "agy" {
				switch state {
				case autoDenied:
					decision = ipc.AutoDecisionMsg{
						Op:        ipc.OpAutoDecision,
						RequestID: r.id,
						State:     ipc.AutoDecisionNone,
						Outcome:   ipc.AutoOutcomeDenied,
					}
				case autoTimedOut:
					if b.Mappings().AutoModeApprovalSettings().DenyOnTimeout() {
						decision = ipc.AutoDecisionMsg{
							Op:        ipc.OpAutoDecision,
							RequestID: r.id,
							State:     ipc.AutoDecisionNone,
							Outcome:   ipc.AutoOutcomeTimedOut,
						}
						// r.deadline has just elapsed on timeout; use the hook's
						// reserved post-deadline margin so the terminal outcome
						// reaches the waiting PreToolUse hook cleanly.
						writeDeadline = r.deadline.Add(autoBudgetMargin)
					}
				case autoCancelled:
					currentSettings := b.Mappings().AutoModeApprovalSettings()
					if cancelDetail != autoCancelFeatureDisabled && currentSettings.EnabledForCLI("agy") && currentSettings.DenyOnTimeout() {
						decision = ipc.AutoDecisionMsg{
							Op:        ipc.OpAutoDecision,
							RequestID: r.id,
							State:     ipc.AutoDecisionNone,
							Outcome:   ipc.AutoOutcomeCancelled,
						}
						writeDeadline = r.deadline.Add(autoBudgetMargin)
					}
				}
			}
			writeAutoDecision(waiter.conn, writeDeadline, decision)
			return
		case state == autoApproved && !isApprovedSent:
			if waiter.conn.WriteJSONContext(r.ctx, r.decision(ipc.AutoDecisionApproved)) != nil {
				return
			}
			isApprovedSent = true
		}
		select {
		case <-disconnected:
			return
		case <-changed:
		case <-r.ctx.Done():
		case frame := <-frames:
			var ack ipc.AutoAckMsg
			if !isApprovedSent || ipc.DecodeStrict(frame, &ack) != nil || ack.Op != ipc.OpAutoAck || ack.RequestID != r.id {
				return
			}
			b.armAutoGrant(r, waiter)
		}
	}
}

// autoNone tells a hook there is no grant.
var autoNone = ipc.AutoDecisionMsg{Op: ipc.OpAutoDecision, State: ipc.AutoDecisionNone}

func isOperationalAutoRefusal(refusal string) bool {
	return refusal == autoRefusalBrokerRestarting || strings.HasPrefix(refusal, autoRefusalMaxPendingPrefix)
}

func (b *Broker) sendAutoPermissionNotice(route RouteKey, toolName string) {
	ch, err := b.Channel(route.Channel)
	if err != nil {
		log.Printf("auto-approval notice: channel %s lookup: %v", route.Channel, err)
		return
	}
	text := "⏸ Permission needed at the laptop"
	if strings.TrimSpace(toolName) != "" {
		text = fmt.Sprintf("⏸ Permission needed at the laptop: %s", toolName)
	}
	if isBoardRoute(route) {
		text = boardPermissionNotice
	}
	if _, err := sendPrompt(ch, c3types.ReplyArgs{
		Channel: route.Channel,
		ChatID:  route.ChatID,
		TopicID: routeTopicID(route),
		Text:    text,
		Markup:  c3types.MarkupNone,
		Notice:  c3types.NoticePermission,
	}); err != nil {
		log.Printf("auto-approval notice: channel %s send failed: %v", route.Channel, err)
		return
	}
	log.Printf("auto-approval notice: channel %s requires laptop approval", route.Channel)
}

// writeAutoDecision writes one decision frame, unless deadline has passed:
// after the deadline the broker answers nothing (§5.4).
func writeAutoDecision(conn *ipc.Conn, deadline time.Time, decision ipc.AutoDecisionMsg) {
	if !time.Now().Before(deadline) {
		return
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	ctx, cancelReply := context.WithTimeout(ctx, autoReplyTimeout)
	defer cancelReply()
	_ = conn.WriteJSONContext(ctx, decision)
}

// handleGrantCheck answers the PreToolUse hook. Allow is true for a grant this
// request consumed, else for a Read of an attachment this session downloaded
// (Attachment set, nothing consumed, in any auto-mode setting); every error is
// a plain false. The lookup is an exact key match, so a malformed hash simply
// matches nothing.
//
// After a grant allow it waits briefly for grant_delivered, the hook's word
// that it printed the allow. Without it, a later denial of the same call is
// not taken for a veto (vetoAutoLocked).
func (b *Broker) handleGrantCheck(conn *ipc.Conn, helloCLI string, raw []byte) {
	var req ipc.GrantCheckReq
	isValid := ipc.DecodeStrict(raw, &req) == nil && req.CLI == helloCLI
	if isValid {
		b.noteT3Call(req) // before the answer: Claude Code may ask as soon as it has that
	}
	isAllowed := isValid && b.consumeAutoGrant(req)
	ctx, cancel := context.WithTimeout(b.ctx, grantCheckTimeout)
	defer cancel()
	if isValid && !isAllowed && b.isSessionAttachment(req) {
		_ = conn.WriteJSONContext(ctx, ipc.GrantCheckResp{Op: ipc.OpGrantCheckResult, Allow: true, Attachment: true})
		return
	}
	isDelivered := false
	if isAllowed && req.ToolUseID != "" {
		call := autoConsumedCall{key: autoKey{AutoCallContext: req.AutoCallContext, inputHash: req.InputHash},
			toolUseID: req.ToolUseID}
		defer func() { b.finishAutoConfirmation(call, isDelivered) }()
	}
	err := conn.WriteJSONContext(ctx, ipc.GrantCheckResp{Op: ipc.OpGrantCheckResult, Allow: isAllowed})
	if err != nil || !isAllowed || req.ToolUseID == "" {
		return
	}
	frames := make(chan []byte, 1)
	go func() { // ends when HandleConn closes conn after this returns
		if frame, err := conn.ReadFrame(); err == nil {
			frames <- frame
		}
	}()
	select {
	case frame := <-frames:
		var delivered ipc.GrantDeliveredMsg
		isDelivered = ipc.DecodeStrict(frame, &delivered) == nil && delivered.Op == ipc.OpGrantDelivered &&
			delivered.ToolUseID == req.ToolUseID
	case <-time.After(grantDeliveredWait):
	case <-b.ctx.Done():
	}
}
