package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"slices"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/ipc"
)

type deliveryObserver struct {
	receipt     receiptObservation
	receiptDone bool
	injected    bool
	path        string
	offset      int64
	deadline    time.Time
	attempt     string
	discarding  bool
	result      string
	reason      string
	cross       bool
	written     bool
	reporting   bool
}

// P1/P2: offer when "channel OR inbox is eligible"; both need a readable transcript.
func (a *adapter) deliveryFacts() ipc.DeliveryLive {
	if a.upgrade.quiescing.Load() {
		unavailable := ipc.DeliveryEligibility{Reason: "adapter upgrade pending"}
		return ipc.DeliveryLive{Channel: unavailable, Inbox: unavailable}
	}
	if reason := a.deliveryHostReason(); reason != "" {
		unavailable := ipc.DeliveryEligibility{Reason: reason}
		return ipc.DeliveryLive{Channel: unavailable, Inbox: unavailable}
	}
	route := a.initialRenderRoute
	if a.deliveryHostRoute != nil {
		route = a.deliveryHostRoute()
	}
	channel := ipc.DeliveryEligibility{Eligible: route.State == ipc.RenderCapable || route.State == ipc.RenderProbing, Reason: route.Reason}
	if channel.Eligible {
		channel.Reason = ""
		if _, ok := transcriptOffset(a.livePath()); !ok {
			channel.Eligible = false
			channel.Reason = "session transcript unavailable"
		}
	}
	channel.EventPushRenders = channel.Eligible && route.State == ipc.RenderCapable
	inbox := ipc.DeliveryEligibility{Reason: "no owning session socket"}
	if a.crossSession != nil {
		if _, ok := transcriptOffset(a.livePath()); !ok {
			inbox.Reason = "session transcript unavailable"
		} else if channel.Eligible && !a.deliveryAccepted.Load() {
			// A channel offer can negotiate before probing the optional inbox.
			// Old brokers therefore retain the channel path's exact socket behavior.
			inbox.Reason = "owning session socket not yet verified"
		} else if err := a.validateDeliveryInbox(); err == nil {
			inbox = ipc.DeliveryEligibility{Eligible: true}
		} else {
			inbox.Reason = "owning session socket unavailable or invalid"
		}
	}
	return ipc.DeliveryLive{Channel: channel, Inbox: inbox}
}
func (a *adapter) deliveryOffer() json.RawMessage {
	if !a.deliveryFetchEligible() {
		return nil
	}
	// Acceptance belongs to the new connection and is not known until hello_ack.
	live := a.deliveryFacts()
	live.Channel.EventPushRenders = false
	data, _ := json.Marshal(ipc.DeliveryOffer{Version: 1, Live: live, Receipts: "transcript", Fetch: "receipt"})
	return data
}
func (a *adapter) acceptDelivery(offer json.RawMessage, accepted *ipc.DeliveryAcceptance) {
	offered := ipc.ParseDeliveryOffer(offer)
	enabled := accepted.AcceptsOffer(offered)
	inbox := enabled && accepted.HasMode("inbox")
	conn := a.RawConn()
	a.deliveryAccepted.Store(enabled)
	a.liveMu.Lock()
	a.deliveryInboxAccepted = inbox
	a.deliveryFetchAccepted = enabled && accepted.HasMode("fetch_receipt")
	a.deliveryFetchObservers = nil
	a.deliveryChannelAccepted = enabled && accepted.HasMode("channel")
	if !enabled {
		a.deliveryObservers = nil
		a.deliveryRoutes = nil
	} else {
		// Stop every legacy observer and invalidate its retry/probe latches.
		a.liveGeneration++
		a.livePending = nil
		a.liveCrossSession = false
		a.deliveryLastFacts = offered.Live
		a.deliveryLastFactsConn = conn
		if a.renderRoute.State != "live_channel" && a.renderRoute.State != "live_inbox" && a.renderRoute.State != "pull_only" {
			a.renderRoute = ipc.RenderRoute{State: "waiting"}
		}
	}
	a.liveMu.Unlock()
}
func (a *adapter) handleDeliver(ctx context.Context, raw []byte) {
	if !a.deliveryAccepted.Load() {
		return
	}
	var msg ipc.DeliverMsg
	if ipc.StrictJSON(raw, &msg) != nil || msg.Token == "" || (msg.Transport != "channel" && msg.Transport != "inbox") || msg.DeadlineMS <= 0 || msg.DeadlineMS > 15000 {
		return
	}
	deadline := time.Now().Add(time.Duration(msg.DeadlineMS) * time.Millisecond)
	frame := buildClaudeChannelFrame(&msg.Inbound)
	if content, ok := frame["content"].(string); ok {
		frame["content"] = a.OriginTag(&msg.Inbound) + content
	}
	path := a.livePath()
	offset, available := transcriptOffset(path)
	failure := a.deliveryHostReason()
	if failure == "" && !available {
		failure = "session transcript unavailable"
	}
	a.liveMu.Lock()
	if a.upgrade.quiescing.Load() {
		failure = "adapter upgrade pending"
	}
	if (msg.Transport == "inbox" && !a.deliveryInboxAccepted) || (msg.Transport == "channel" && !a.deliveryChannelAccepted) {
		a.liveMu.Unlock()
		return
	}
	if a.deliveryObservers[msg.Token] != nil {
		a.liveMu.Unlock()
		return
	}
	if len(a.deliveryObservers) >= maxLiveReadbacks {
		a.liveMu.Unlock()
		if conn := a.CurrentConn(); conn != nil {
			writeLiveFrame(conn, ipc.AttemptResultMsg{Op: ipc.OpAttemptResult, Token: msg.Token, Outcome: "failed", Reason: "observation limit reached"})
		}
		return
	}
	a.liveAttempt++
	attempt := fmt.Sprintf("%s:%d", msg.Transport, a.liveAttempt)
	observer := &deliveryObserver{receipt: receiptObservation{size: offset}, injected: msg.Inbound.TestInjected, path: path, offset: offset, deadline: deadline, attempt: attempt, cross: msg.Transport == "inbox"}
	if failure != "" {
		observer.result = "failed"
		observer.reason = failure
	}
	if a.deliveryObservers == nil {
		a.deliveryObservers = map[string]*deliveryObserver{}
	}
	a.deliveryObservers[msg.Token] = observer
	if observer.injected {
		log.Printf("TEST DELIVERY token=%s attempt=%s transport=%s budget_ms=%d", msg.Token, attempt, msg.Transport, msg.DeadlineMS)
	}
	a.liveMu.Unlock()
	a.startDeliveryLoops(ctx)
	if failure != "" {
		a.reportDeliveryResult(msg.Token, observer)
		return
	}
	meta := frame["meta"].(map[string]any)
	meta["c3_delivery_id"] = msg.Token
	meta["c3_attempt"] = attempt
	sessionID := ""
	if observer.cross {
		if entry, ok := a.currentStableIdentity(); ok {
			sessionID = entry.StableSessionID
		} else if entry, _, ok := a.processHandoff(instanceIDFromEnv()); ok {
			sessionID = entry.StableSessionID
		}
	}
	select {
	case a.deliveryWrites <- deliveryWrite{token: msg.Token, observer: observer, frame: frame, sessionID: sessionID, afterTurn: msg.AfterTurn}:
	default:
		a.finishDeliveryWrite(msg.Token, observer, "write admission full")
	}
}

// Observation survives a socket reconnect of this adapter process. It never
// retries delivery, selects a fallback, or promotes/downgrades route state.
func (a *adapter) observeDeliveries(ctx context.Context) {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		a.publishReceiptDrift()
		a.flushUpgradeNotice()
		a.pollUpgrade(time.Now())
		if !a.deliveryAccepted.Load() {
			a.pollDeliveryRehello(a.deliveryFacts(), time.Now(), a.deliveryFetchEligible())
			continue
		}
		a.pollDeliveries()
		a.pollFetchReceipts()
	}
}
func (a *adapter) deliveryReportFacts(conn *ipc.Conn) ipc.DeliveryLive {
	facts := a.deliveryFacts()
	if conn == nil || a.eventPushFactsConn.Load() != conn {
		facts.Channel.EventPushRenders = false
	}
	return facts
}

func (a *adapter) reportedInTurn(conn *ipc.Conn) bool {
	return conn != nil && a.turnFactsConn.Load() == conn && a.inTurn()
}

// reportFacts tells the broker what has changed.
func (a *adapter) reportFacts() {
	a.deliveryReportMu.Lock()
	defer a.deliveryReportMu.Unlock()
	conn := a.CurrentConn()
	if conn == nil {
		return
	}
	facts, inTurn := a.deliveryReportFacts(conn), a.reportedInTurn(conn)
	a.liveMu.Lock()
	changed := facts != a.deliveryLastFacts || inTurn != a.deliveryLastInTurn || conn != a.deliveryLastFactsConn
	a.deliveryLastFacts, a.deliveryLastInTurn, a.deliveryLastFactsConn = facts, inTurn, conn
	a.liveMu.Unlock()
	if !changed {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := conn.WriteJSONContext(ctx, ipc.DeliveryReportMsg{Op: ipc.OpDeliveryReport, Live: facts, InTurn: inTurn}); err != nil {
		log.Printf("delivery report failed: %v", err)
		a.liveMu.Lock()
		a.deliveryLastFactsConn = nil // the next poll says it again
		a.liveMu.Unlock()
	}
}

func (a *adapter) pollDeliveries() {
	a.reportFacts()
	conn := a.CurrentConn()
	a.liveMu.Lock()
	type result struct {
		token    string
		observer *deliveryObserver
	}
	var results []result
	// Process simultaneous expiries in reservation order, not map order.
	var tokens []string
	for token := range a.deliveryObservers {
		tokens = append(tokens, token)
	}
	slices.SortFunc(tokens, func(x, y string) int { return a.deliveryObservers[x].deadline.Compare(a.deliveryObservers[y].deadline) })
	for _, token := range tokens {
		o := a.deliveryObservers[token]
		if !time.Now().Before(o.deadline) {
			a.liveScanMu.Lock()
			o.offset = o.receipt.scan(o.path, o.offset, token, &o.discarding, o.cross, o.attempt)
			a.liveScanMu.Unlock()
			a.recordDeliveryReceiptOutcome(o, true)
			delete(a.deliveryObservers, token)
			continue
		}
		if o.result == "" && o.written {
			if _, ok := transcriptOffset(o.path); !ok {
				o.result = "failed"
				o.reason = "session transcript unavailable"
			} else {
				a.liveScanMu.Lock()
				offset := o.receipt.scan(o.path, o.offset, token, &o.discarding, o.cross, o.attempt)
				a.liveScanMu.Unlock()
				o.offset = offset
				if o.receipt.record != "" {
					o.result = "confirmed"
					a.recordDeliveryReceiptOutcome(o, false)
				}
			}
		}
		if o.result != "" && conn != nil {
			results = append(results, result{token, o})
		}
	}
	a.liveMu.Unlock()
	for _, r := range results {
		a.reportDeliveryResult(r.token, r.observer)
	}
}
func (a *adapter) handleDeliveryState(raw []byte) {
	if !a.deliveryAccepted.Load() {
		return
	}
	var msg ipc.RenderStateMsg
	if json.Unmarshal(raw, &msg) != nil {
		return
	}
	a.liveMu.Lock()
	if a.deliveryRoutes == nil {
		a.deliveryRoutes = map[adaptercore.RouteKey]ipc.RenderRoute{}
	}
	a.deliveryRoutes[adaptercore.RouteKeyFor(msg.Channel, msg.ChatID, msg.TopicID)] = msg.RenderRoute
	a.renderRoute = msg.RenderRoute
	a.liveMu.Unlock()
}
