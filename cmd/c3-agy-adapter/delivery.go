package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/ipc"
)

const (
	deliverQueueSize        = 64
	deliverWriteTimeout     = time.Second
	deliveryRehelloInterval = 10 * time.Second
)

type deliveryRehelloState struct {
	facts            ipc.DeliveryLive
	fetch            bool
	pending, closing bool
	last             time.Time
}

// deliveryHostReason returns a non-empty reason while the host's MCP handshake
// has not completed (`notifications/initialized` not yet observed).
func (a *adapter) deliveryHostReason() string {
	if !a.mcpInitialized() {
		return "host MCP initialization pending"
	}
	return ""
}

// deliveryFacts reports Antigravity's current live-push eligibility to the
// broker's negotiated delivery contract.
func (a *adapter) deliveryFacts() ipc.DeliveryLive {
	inbox := ipc.DeliveryEligibility{Eligible: false, Reason: "inbox transport not supported on agy"}
	if a.upgrade.quiescing.Load() {
		return ipc.DeliveryLive{
			Channel: ipc.DeliveryEligibility{Eligible: false, Reason: "adapter upgrade pending"},
			Inbox:   inbox,
		}
	}
	if reason := a.deliveryHostReason(); reason != "" {
		return ipc.DeliveryLive{
			Channel: ipc.DeliveryEligibility{Eligible: false, Reason: reason},
			Inbox:   inbox,
		}
	}
	if a.pushArmed() {
		return ipc.DeliveryLive{
			Channel: ipc.DeliveryEligibility{Eligible: true, EventPushRenders: true},
			Inbox:   inbox,
		}
	}
	return ipc.DeliveryLive{
		Channel: ipc.DeliveryEligibility{Eligible: false, Reason: "awaiting c3-agy-adapter register"},
		Inbox:   inbox,
	}
}

// deliveryOffer constructs the v1 negotiated delivery offer sent in OpHello.
// Offering Receipts="transcript" and Fetch="consume" allows the broker to
// activate channel-mode delivery on the very first connection (showing
// pull_only until `c3-agy-adapter register` sends OpDeliveryReport flipping
// Channel.Eligible to true without needing a socket drop).
func (a *adapter) deliveryOffer() json.RawMessage {
	return a.deliveryOfferFor(a.deliveryFacts(), a.deliveryFetchEligible())
}

func (a *adapter) deliveryOfferFor(live ipc.DeliveryLive, fetchEligible bool) json.RawMessage {
	live.Channel.EventPushRenders = false
	fetchMode := "consume"
	if fetchEligible {
		fetchMode = "receipt"
	}
	data, err := json.Marshal(ipc.DeliveryOffer{
		Version:  1,
		Live:     live,
		Receipts: "transcript",
		Fetch:    fetchMode,
	})
	if err != nil {
		return nil
	}
	return data
}

// acceptDelivery processes the broker's hello_ack delivery acceptance and
// writes Pin 0's activating OpDeliveryReport frame when channel or
// fetch_receipt mode is accepted.
func (a *adapter) acceptDelivery(conn *ipc.Conn, offerRaw json.RawMessage, ack ipc.HelloAckMsg) {
	offered := ipc.ParseDeliveryOffer(offerRaw)
	channelOK := offered != nil && ack.Delivery != nil && ack.Delivery.Version == 1 && ack.Delivery.HasMode("channel")
	fetchOK := offered != nil && offered.Fetch == "receipt" && ack.Delivery != nil && ack.Delivery.Version == 1 && ack.Delivery.HasMode("fetch_receipt")
	enabled := channelOK || fetchOK
	a.deliveryAccepted.Store(enabled)

	// Sample deliveryFacts before acquiring deliveryMu: deliveryFacts may
	// inspect upgrade.wire.mu when mcpReady is false, and upgrade/rehello
	// paths acquire wire.mu before deliveryMu.
	var facts ipc.DeliveryLive
	if enabled {
		facts = a.deliveryFacts()
	}

	a.deliveryMu.Lock()
	a.deliveryOfferedFetch = offered != nil && offered.Fetch == "receipt"
	if !enabled {
		a.deliveryLastFacts = ipc.DeliveryLive{}
		a.deliveryLastFactsConn = nil
		a.deliveryRoutes = nil
		a.deliveryEventPushCap = false
		a.deliveryFetchAccepted = false
		a.deliveryFetchObservers = nil
		a.deliveryMu.Unlock()
		return
	}
	modes := make([]string, 0, 2)
	if channelOK {
		modes = append(modes, "channel")
	}
	if fetchOK {
		modes = append(modes, "fetch_receipt")
	}
	eventCap := slices.Contains(ack.AcceptedCapabilities, "event_push_renders:1")
	intakeCap := fetchOK && slices.Contains(ack.AcceptedCapabilities, "intake_metadata:1")
	a.deliveryEventPushCap = eventCap
	a.deliveryFetchAccepted = fetchOK
	a.deliveryFetchObservers = nil
	if !eventCap {
		facts.Channel.EventPushRenders = false
	}
	a.deliveryLastFacts = facts
	a.deliveryLastFactsConn = conn
	if a.renderRoute.State != "live_channel" && a.renderRoute.State != "pull_only" {
		a.renderRoute = ipc.RenderRoute{State: "waiting"}
	}
	a.deliveryMu.Unlock()

	var caps []string
	if eventCap {
		caps = append(caps, "event_push_renders:1")
	}
	if intakeCap {
		caps = append(caps, "intake_metadata:1")
	}
	report := ipc.DeliveryReportMsg{
		Op:                   ipc.OpDeliveryReport,
		Accepted:             modes,
		AcceptedCapabilities: caps,
		Live:                 facts,
	}
	if conn != nil {
		if err := writeDeliveryFrame(conn, report); err != nil {
			a.deliveryMu.Lock()
			if a.deliveryLastFactsConn == conn {
				a.deliveryLastFacts = ipc.DeliveryLive{}
				a.deliveryLastFactsConn = nil
			}
			a.deliveryMu.Unlock()
		}
	}
}

// reportDeliveryFacts publishes an updated OpDeliveryReport whenever push
// eligibility changes (for example right after `c3-agy-adapter register` or
// when entering upgrade quiesce). Returns true only when the current facts
// have been sent on an active negotiated connection.
func (a *adapter) reportDeliveryFacts() bool {
	if !a.deliveryAccepted.Load() {
		return false
	}
	conn := a.currentConn()
	if conn == nil {
		return false
	}
	// Sample deliveryFacts before acquiring deliveryMu to preserve the
	// wire.mu -> deliveryMu lock order.
	facts := a.deliveryFacts()
	a.deliveryMu.Lock()
	if !a.deliveryEventPushCap {
		facts.Channel.EventPushRenders = false
	}
	changed := facts != a.deliveryLastFacts || conn != a.deliveryLastFactsConn
	a.deliveryMu.Unlock()
	if !changed {
		return true
	}
	if err := writeDeliveryFrame(conn, ipc.DeliveryReportMsg{
		Op:   ipc.OpDeliveryReport,
		Live: facts,
	}); err != nil {
		return false
	}
	a.deliveryMu.Lock()
	if a.currentConn() == conn {
		a.deliveryLastFacts = facts
		a.deliveryLastFactsConn = conn
	}
	a.deliveryMu.Unlock()
	return true
}

// pollDeliveryRehello performs at most one rate-limited idle broker reconnect
// per eligibility gain when delivery negotiation was not accepted on the
// current connection (for example on a legacy broker or before MCP initialized),
// waiting until in-flight pushes/deliveries/asks/MCP frames are idle.
func (a *adapter) pollDeliveryRehello(facts ipc.DeliveryLive, now time.Time, fetchEligible ...bool) {
	a.deliveryMu.Lock()
	conn := a.currentConn()
	r := &a.deliveryRehello
	if a.upgrade.quiescing.Load() || a.deliveryAccepted.Load() || conn == nil || r.closing {
		a.deliveryMu.Unlock()
		return
	}
	fetch := len(fetchEligible) > 0 && fetchEligible[0]
	if fetch && !r.fetch {
		r.pending = true
	}
	r.fetch = fetch
	if facts != r.facts {
		becameEligible := (!r.facts.Channel.Eligible && facts.Channel.Eligible) ||
			(!r.facts.Inbox.Eligible && facts.Inbox.Eligible)
		r.facts = facts
		r.pending = r.pending || becameEligible
	}
	if !facts.Channel.Eligible && !facts.Inbox.Eligible && !fetch {
		r.pending = false
	}
	if !r.pending || (!r.last.IsZero() && now.Sub(r.last) < deliveryRehelloInterval) {
		a.deliveryMu.Unlock()
		return
	}
	a.deliveryMu.Unlock()

	a.withUpgradeRehelloIdle(func() {
		a.deliveryMu.Lock()
		conn := a.currentConn()
		r := &a.deliveryRehello
		if a.upgrade.quiescing.Load() || a.deliveryAccepted.Load() || conn == nil || r.closing || !r.pending {
			a.deliveryMu.Unlock()
			return
		}
		if !r.last.IsZero() && now.Sub(r.last) < deliveryRehelloInterval {
			a.deliveryMu.Unlock()
			return
		}
		r.last, r.pending, r.closing = now, false, true
		a.deliveryMu.Unlock()
		log.Print("agy: delivery eligibility available — reconnecting to offer delivery")
		_ = conn.Close()
	})
}

// pollDeliveryFetchUpgrade triggers a rate-limited idle broker re-hello when
// the initial handshake ran before Antigravity's conversation transcript became
// known (so OpHello offered Fetch="consume") and the transcript is now
// readable. Re-helloing lets the broker negotiate fetch_receipt and
// intake_metadata:1 without looping on legacy brokers that reject it.
func (a *adapter) pollDeliveryFetchUpgrade(nowArg ...time.Time) {
	if !a.deliveryAccepted.Load() || a.upgrade.quiescing.Load() {
		return
	}
	now := time.Now()
	if len(nowArg) > 0 && !nowArg[0].IsZero() {
		now = nowArg[0]
	}
	a.deliveryMu.Lock()
	r := &a.deliveryRehello
	alreadyOffered := a.deliveryOfferedFetch || a.deliveryFetchAccepted
	throttled := r.closing || (!r.last.IsZero() && now.Sub(r.last) < deliveryRehelloInterval)
	a.deliveryMu.Unlock()
	if alreadyOffered || throttled || !a.deliveryFetchEligible() {
		return
	}
	a.withUpgradeRehelloIdle(func() {
		a.deliveryMu.Lock()
		conn := a.currentConn()
		r := &a.deliveryRehello
		if a.upgrade.quiescing.Load() || !a.deliveryAccepted.Load() || conn == nil || a.deliveryOfferedFetch || a.deliveryFetchAccepted || r.closing || (!r.last.IsZero() && now.Sub(r.last) < deliveryRehelloInterval) {
			a.deliveryMu.Unlock()
			return
		}
		a.deliveryOfferedFetch = true
		r.last = now
		r.closing = true
		a.deliveryMu.Unlock()
		log.Printf("agy: transcript now readable — idle re-hello to negotiate fetch_receipt")
		_ = conn.Close()
	})
}

func (a *adapter) clearFetchObserversForSwitch() {
	a.deliveryMu.Lock()
	a.deliveryFetchObservers = nil
	a.deliveryMu.Unlock()
}

func writeDeliveryFrame(conn *ipc.Conn, frame any) error {
	if conn == nil {
		return errors.New("nil broker connection")
	}
	ctx, cancel := context.WithTimeout(context.Background(), deliverWriteTimeout)
	defer cancel()
	return conn.WriteJSONContext(ctx, frame)
}

func (a *adapter) handleDeliveryState(raw []byte) {
	if !a.deliveryAccepted.Load() {
		return
	}
	var msg ipc.RenderStateMsg
	if json.Unmarshal(raw, &msg) != nil {
		return
	}
	a.deliveryMu.Lock()
	if a.deliveryRoutes == nil {
		a.deliveryRoutes = map[adaptercore.RouteKey]ipc.RenderRoute{}
	}
	a.deliveryRoutes[adaptercore.RouteKeyFor(msg.Channel, msg.ChatID, msg.TopicID)] = msg.RenderRoute
	a.renderRoute = msg.RenderRoute
	a.deliveryMu.Unlock()
}

func (a *adapter) handleDeliver(raw []byte) {
	if !a.deliveryAccepted.Load() {
		return
	}
	var msg ipc.DeliverMsg
	if ipc.StrictJSON(raw, &msg) != nil || msg.Token == "" || msg.Transport != "channel" || msg.DeadlineMS <= 0 || msg.DeadlineMS > 15000 {
		return
	}
	if a.upgrade.quiescing.Load() {
		a.sendAttemptResult(msg.Token, "failed", "adapter upgrade pending")
		return
	}
	if reason := a.deliveryHostReason(); reason != "" {
		a.sendAttemptResult(msg.Token, "failed", reason)
		return
	}
	a.deliveryMu.Lock()
	if a.activeDeliveries == nil {
		a.activeDeliveries = map[string]struct{}{}
	}
	if _, dup := a.activeDeliveries[msg.Token]; dup {
		a.deliveryMu.Unlock()
		return
	}
	a.activeDeliveries[msg.Token] = struct{}{}
	a.deliveryMu.Unlock()

	if a.deliverCh == nil {
		a.clearActiveDelivery(msg.Token)
		a.sendAttemptResult(msg.Token, "failed", "delivery loop unavailable")
		return
	}
	if !msg.Inbound.IsEvent() {
		a.noteUserInboundForQuotaAlert()
	}
	select {
	case a.deliverCh <- msg:
	default:
		a.clearActiveDelivery(msg.Token)
		a.sendAttemptResult(msg.Token, "failed", "delivery queue full")
	}
}

func (a *adapter) clearActiveDelivery(token string) {
	a.deliveryMu.Lock()
	delete(a.activeDeliveries, token)
	a.deliveryMu.Unlock()
}

func (a *adapter) activeDeliveryCount() int {
	a.deliveryMu.Lock()
	n := len(a.activeDeliveries)
	a.deliveryMu.Unlock()
	return n
}

func (a *adapter) deliverLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-a.deliverCh:
			a.executeDeliver(ctx, msg)
		}
	}
}

func (a *adapter) executeDeliver(ctx context.Context, msg ipc.DeliverMsg) {
	defer a.clearActiveDelivery(msg.Token)

	if a.upgrade.quiescing.Load() {
		a.sendAttemptResult(msg.Token, "failed", "adapter upgrade pending")
		return
	}
	if reason := a.deliveryHostReason(); reason != "" {
		a.sendAttemptResult(msg.Token, "failed", reason)
		return
	}
	ep, ok := a.pushSnapshot()
	if !ok {
		a.sendAttemptResult(msg.Token, "failed", "push endpoint unavailable")
		return
	}

	budget := time.Duration(msg.DeadlineMS) * time.Millisecond
	// Keep 750ms headroom so AttemptResultMsg reaches the broker before expiry.
	workBudget := budget - 750*time.Millisecond
	if workBudget < 500*time.Millisecond {
		workBudget = budget
	}
	deliverCtx, cancel := context.WithTimeout(ctx, workBudget)
	defer cancel()

	// Cap PreInvocation pop wait inside a negotiated attempt so fallback +
	// transcript confirmation always finish comfortably inside the 15s budget.
	popWait := uiPopWaitTimeout
	if half := workBudget / 2; half < popWait {
		popWait = half
	}
	if popWait < 200*time.Millisecond {
		popWait = 200 * time.Millisecond
	}

	wrapped := ipc.InboundMsg{
		Op:            ipc.OpInbound,
		Inbound:       msg.Inbound,
		DeliveryToken: msg.Token,
		Covered:       1,
	}
	text := a.originTag(&msg.Inbound) + renderPushedInbound(&wrapped)
	marker := receiptMarker(&wrapped, text)
	tpath := fullTranscriptPathFor(a.currentTranscriptPath(ep))
	preOffset, hadTranscript := transcriptFileSize(tpath)
	started := time.Now()
	log.Printf("agy: pid=%d conv=%s negotiated deliver start token=%s kind=%s message_id=%d budget_ms=%d preinv_active=%v",
		os.Getpid(), ep.conversationID, msg.Token, inboundKindLabel(&msg.Inbound), msg.Inbound.MessageID, msg.DeadlineMS, a.preInvHookSeen.Load())

	via, err := a.deliverTextWithHook(deliverCtx, ep, text, msg.Inbound.MessageID, popWait)
	if err != nil {
		a.recordLiveReceiptOutcome("", receiptObservation{}, false)
		log.Printf("agy: pid=%d conv=%s negotiated deliver FAIL token=%s kind=%s message_id=%d elapsed_ms=%d: %v",
			os.Getpid(), ep.conversationID, msg.Token, inboundKindLabel(&msg.Inbound), msg.Inbound.MessageID, time.Since(started).Milliseconds(), err)
		a.sendAttemptResult(msg.Token, "failed", err.Error())
		return
	}

	maxWait := time.Until(deadlineFromContext(deliverCtx, time.Now().Add(hookReceiptWait)))
	receiptStatus, shown, obs, expired := observeReceiptOutcome(deliverCtx, via, tpath, preOffset, hadTranscript, marker, maxWait, &a.liveScanMu)
	a.recordLiveReceiptOutcome(via, obs, expired)
	if !shown {
		log.Printf("agy: pid=%d conv=%s negotiated deliver NOT SHOWN token=%s kind=%s message_id=%d elapsed_ms=%d: the hook wrote it but agy recorded no such step — failed, the broker keeps it",
			os.Getpid(), ep.conversationID, msg.Token, inboundKindLabel(&msg.Inbound), msg.Inbound.MessageID, time.Since(started).Milliseconds())
		a.sendAttemptResult(msg.Token, "failed", "hook output not recorded in the transcript")
		return
	}

	log.Printf("agy: pid=%d conv=%s negotiated delivered token=%s kind=%s message_id=%d via=%s receipt=%s elapsed_ms=%d",
		os.Getpid(), ep.conversationID, msg.Token, inboundKindLabel(&msg.Inbound), msg.Inbound.MessageID, via, receiptStatus, time.Since(started).Milliseconds())
	a.sendAttemptResult(msg.Token, "confirmed", "")
}

// hookReceiptWait bounds the wait for the transcript record of a message a
// PreInvocation hook showed. agy records the USER_INPUT step as it injects it
// (well under a second when observed), so the bound only matters when the
// step never comes.
var hookReceiptWait = 5 * time.Second

// receiptOutcome decides whether a delivery counts as shown, and names the
// evidence.
//
// Via the hook: the hook's "ui_shown" word (deliverTextWithHook returns only
// after it) proves it wrote the step to its stdout, which is what lets a hook
// that dies first leave the message to the fallback. It does not prove agy
// used the output (a dropped hook result, a cancelled turn), so where the
// transcript is readable its record of the step is required too; without it
// the delivery is not shown and the broker keeps the message.
//
// Via agentapi: the language server accepting the message into the
// conversation. Its transcript record is not required: a message sent while
// the agent is mid-tool is recorded only when that step ends, often minutes
// later, past the broker's 15-second attempt, and failing it would make the
// broker deliver again a message the conversation already has. A record that
// lands in time is logged as the stronger evidence.
func receiptOutcome(ctx context.Context, via, tpath string, preOffset int64, hadTranscript bool, marker string, maxWait time.Duration) (string, bool) {
	status, shown, _, _ := observeReceiptOutcome(ctx, via, tpath, preOffset, hadTranscript, marker, maxWait, nil)
	return status, shown
}

func observeReceiptOutcome(ctx context.Context, via, tpath string, preOffset int64, hadTranscript bool, marker string, maxWait time.Duration, scanMu *sync.Mutex) (string, bool, receiptObservation, bool) {
	obs := receiptObservation{size: preOffset}
	status := receiptEvidence(via)
	if !hadTranscript || marker == "" {
		return status, true, obs, false
	}
	wait := receiptWaitBudget
	if via == viaPreInvocation {
		wait = hookReceiptWait
	}
	wait = min(wait, maxWait)
	offset := preOffset
	discarding := false
	scanOnce := func() bool {
		if scanMu != nil {
			scanMu.Lock()
			defer scanMu.Unlock()
		}
		offset = obs.scan(tpath, offset, marker, &discarding)
		return obs.record != ""
	}
	if wait > 0 {
		if scanOnce() {
			return "transcript", true, obs, false
		}
		deadline := time.Now().Add(wait)
		for time.Now().Before(deadline) {
			select {
			case <-ctx.Done():
				if errors.Is(ctx.Err(), context.DeadlineExceeded) {
					if scanOnce() {
						return "transcript", true, obs, false
					}
					return status, via != viaPreInvocation, obs, true
				}
				return status, via != viaPreInvocation, obs, false
			case <-time.After(40 * time.Millisecond):
			}
			if scanOnce() {
				return "transcript", true, obs, false
			}
		}
		if scanOnce() {
			return "transcript", true, obs, false
		}
		return status, via != viaPreInvocation, obs, true
	}
	// No time left to wait (a slow claim spent it): the record may already be
	// there, so read once rather than fail a delivery agy has shown.
	if scanOnce() {
		return "transcript", true, obs, false
	}
	expired := ctx.Err() == nil || errors.Is(ctx.Err(), context.DeadlineExceeded)
	return status, via != viaPreInvocation, obs, expired
}

// receiptEvidence names what a delivery via the given route proved before any
// transcript record: "hook" (the PreInvocation hook confirmed it wrote the
// step) or "rpc" (agentapi send-message succeeded).
func receiptEvidence(via string) string {
	if via == viaPreInvocation {
		return "hook"
	}
	return "rpc"
}

func deadlineFromContext(ctx context.Context, fallback time.Time) time.Time {
	if dl, ok := ctx.Deadline(); ok {
		return dl
	}
	return fallback
}

func (a *adapter) sendAttemptResult(token, outcome, reason string) {
	conn := a.currentConn()
	if conn == nil {
		return
	}
	_ = writeDeliveryFrame(conn, ipc.AttemptResultMsg{
		Op:      ipc.OpAttemptResult,
		Token:   token,
		Outcome: outcome,
		Reason:  strings.TrimSpace(reason),
	})
}

// viaPreInvocation is the delivery route where a PreInvocation hook wrote the
// message to agy as a userMessage step and confirmed it.
const viaPreInvocation = "preinvocation-userMessage"

// fallbackDedupHint rides only on the hidden <SYSTEM_MESSAGE> delivered via
// direct agentapi fallback (never rendered in the TUI) so that when the next
// PreInvocation renders the clean message visibly as a userMessage step, the
// model treats both as one message.
const fallbackDedupHint = "\n(delivered mid-turn via agentapi; if also shown in this conversation, treat as one message)"

// deliverTextWithHook delivers text into Antigravity via PreInvocation
// userMessage when active, falling back to direct agentapi send-message plus
// a deferred userMessage TUI display item if no hook confirms showing it
// within popWait. It reports the hook route only after the hook's "ui_shown"
// confirmation: a hook that took the message and died leaves it to the fallback.
func (a *adapter) deliverTextWithHook(ctx context.Context, ep pushEndpoint, text string, messageID int64, popWait time.Duration) (string, error) {
	if a.preInvHookSeen.Load() {
		item := a.enqueueUIItem(ep.conversationID, text)
		wakeText := "[C3] Incoming message (rendered in user message below)."
		wakeStart := time.Now()
		if err := a.deliverText(ctx, ep, wakeText); err != nil {
			if a.removeUIItemIfUnpopped(item) {
				return viaPreInvocation, nil
			}
			log.Printf("agy: pid=%d conv=%s wake send failed message_id=%d elapsed_ms=%d: %v",
				os.Getpid(), ep.conversationID, messageID, time.Since(wakeStart).Milliseconds(), err)
			return "", fmt.Errorf("wake: %w", err)
		}
		wakeMS := time.Since(wakeStart).Milliseconds()
		select {
		case <-item.poppedCh:
			return viaPreInvocation, nil
		case <-ctx.Done():
			if a.removeUIItemIfUnpopped(item) {
				return viaPreInvocation, nil
			}
			return "", ctx.Err()
		case <-time.After(popWait):
			if a.removeUIItemIfUnpopped(item) {
				return viaPreInvocation, nil
			}
			log.Printf("agy: pid=%d conv=%s no PreInvocation hook showed message_id=%d within %v (wake_ms=%d) — falling back to direct agentapi send-message",
				os.Getpid(), ep.conversationID, messageID, popWait, wakeMS)
			a.preInvHookSeen.Store(false)
		}
	}

	// Queue the TUI display item before agentapi returns so a PreInvocation
	// triggered by the language server as soon as it accepts the RPC renders
	// the message on that very model call instead of missing it by milliseconds.
	dispItem := a.enqueueUIDisplay(ep.conversationID, text)
	if err := a.deliverText(ctx, ep, text+fallbackDedupHint); err != nil {
		if a.removeUIDisplayIfUnpopped(dispItem) {
			return viaPreInvocation, nil
		}
		return "", err
	}
	return "agentapi", nil
}
