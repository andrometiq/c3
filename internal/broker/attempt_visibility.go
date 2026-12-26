package broker

import (
	"slices"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/queue"
)

func (w *RouteWorker) routeNegotiated() bool {
	s, _ := w.broker.Routes.Holder(w.key)
	return s.negotiated() || len(w.openAttempts()) > 0
}

// G1: "rows inside a negotiated live attempt are invisible to fetch."
func (w *RouteWorker) visibleAttemptRows(n int) ([]queue.TrackedInbound, error) {
	if !w.routeNegotiated() {
		rows, err := w.broker.Queue.PeekTracked(queueRouteKey(w.key), n)
		return rowsBefore(batchIDs(w.batch), rows), err
	}
	rows, err := w.storedRows()
	rows = w.broker.withoutWaitingTaps(w.key, rows)
	if n >= 0 && n < len(rows) {
		rows = rows[:n]
	}
	return rows, err
}

// storedRows has the taps that wait too: it is for the owner, who asks what is stored.
func (w *RouteWorker) storedRows() ([]queue.TrackedInbound, error) {
	rows, err := w.broker.Queue.PeekTracked(queueRouteKey(w.key), -1)
	rows = rowsBefore(batchIDs(w.batch), rows)
	hidden := map[string]bool{}
	for _, a := range w.openAttempts() {
		for _, m := range a.Members {
			hidden[m.ID] = true
		}
	}
	return slices.DeleteFunc(rows, func(r queue.TrackedInbound) bool { return hidden[r.RecordID] }), err
}

// countVisible counts the rows that a fetch could have now, without those named.
// An unreadable file still has a count, of all its rows.
func (w *RouteWorker) countVisible(except ...string) int {
	rows, err := w.visibleAttemptRows(-1)
	if err != nil {
		n, _ := w.broker.Queue.Pending(queueRouteKey(w.key))
		return n
	}
	return len(slices.DeleteFunc(rows, func(r queue.TrackedInbound) bool { return slices.Contains(except, r.RecordID) }))
}

func (w *RouteWorker) evaluateAttemptHeld(s *Stub) {
	if !s.negotiated() {
		return
	}
	rows, err := w.broker.queuedRows(w.key)
	if err != nil {
		return
	}
	d := s.delivery
	d.mu.Lock()
	d.route(w.key).Held = len(rows)
	d.mu.Unlock()
	w.publishAttemptState(s)
	w.broker.evaluateNotices(w.key, true)
}
func (s *Stub) deliveryRoute(key RouteKey) ipc.RenderRoute {
	d := s.delivery
	d.mu.Lock()
	defer d.mu.Unlock()
	state := d.route(key)
	live := s.acceptedLive()
	r := ipc.RenderRoute{State: "waiting", Held: state.Held}
	if d.offer.Receipts == "accept" {
		r.AcceptedBy = surfaceLabel(s.CLI)
	}
	if !state.Confirmed.IsZero() {
		r.State = "live_" + state.Transport
		r.Transport = state.Transport
		r.Confirmed = state.Confirmed
	}
	if !live.Channel.Eligible && !live.Inbox.Eligible {
		r.State = "pull_only"
		r.Reason = live.Channel.Reason
		if state.Transport == "inbox" {
			r.Reason = live.Inbox.Reason
		}
		if r.Reason == "" {
			r.Reason = live.Inbox.Reason
		}
		if r.Reason == "" {
			r.Reason = "no eligible live transport"
		}
	} else if (state.Transport == "channel" && !live.Channel.Eligible) || (state.Transport == "inbox" && !live.Inbox.Eligible) {
		r.State = "waiting"
	}
	if !state.Exhausted.IsZero() {
		r.State = "pull_only"
		r.Reason = "no receipt on channel or inbox; retries on reconnect, attach or new messages after 60 s"
		if state.ExhaustionReason != "" {
			r.Reason = state.ExhaustionReason
		}
	}
	if state.CycleToken != "" && r.State == "pull_only" {
		r.State, r.Reason = "waiting", ""
	}
	return r
}
func (s *Stub) RenderRouteFor(key RouteKey) ipc.RenderRoute {
	if s.negotiated() {
		return s.deliveryRoute(key)
	}
	return s.RenderRoute()
}

// canDeliverLiveOn reports whether stub currently advertises a live delivery
// transport for key rather than pull_only / queue_only.
func (s *Stub) canDeliverLiveOn(key RouteKey) bool {
	if s == nil {
		return true
	}
	state := s.RenderRouteFor(key).State
	return state != "pull_only" && state != ipc.RenderQueueOnly
}
