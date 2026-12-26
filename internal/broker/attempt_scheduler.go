package broker

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"slices"
	"sort"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/queue"
)

// maxPushMessages bounds one push, so that a long backlog reaches the agent in
// parts it can work through. The next part goes when this one is confirmed.
const maxPushMessages = 50

type attemptResultJob struct {
	Owner *Stub
	Msg   ipc.AttemptResultMsg
}
type attemptAdoptJob struct {
	Old, Next *Stub
	Same      bool
	Done      chan struct{}
}
type attemptWrite struct {
	Conn      *ipc.Conn
	Frame     any
	Deadline  time.Time
	Token     string
	Delivered string
}
type attemptWriteResult struct {
	Token string
	Err   error
}
type attemptFrame struct {
	ipc.DeliverMsg
	Deadline time.Time `json:"-"`
}

func (f attemptFrame) PrepareFrame() any {
	f.DeadlineMS = max(0, time.Until(f.Deadline).Milliseconds())
	return f.DeliverMsg
}
func rowRevision(r queue.TrackedInbound) string {
	b, _ := json.Marshal(r)
	return fmt.Sprintf("%x", sha256.Sum256(b))
}
func (w *RouteWorker) liveAttempt() *attemptRecord {
	for _, a := range w.broker.attempts.snapshot(time.Now()) {
		if a.Negotiated && a.Route == w.key && a.Outcome == "open" && a.Transport != "fetch" {
			return &a
		}
	}
	return nil
}
func (w *RouteWorker) updateAttempt(token string, fn func(*attemptRecord)) {
	t := &w.broker.attempts
	t.mu.Lock()
	defer t.mu.Unlock()
	if a := t.entries[attemptKey{token, w.key}]; a != nil {
		fn(a)
	}
}
func (w *RouteWorker) startAttemptWriter(ctx context.Context) {
	if w.attemptWrites != nil {
		return
	}
	// Only the writer belongs to the run loop's lifetime. Legacy chained
	// voice echoes keep the worker context until Stop or parent cancellation.
	ctx, w.attemptWriteCancel = context.WithCancel(ctx)
	w.attemptWrites = make(chan attemptWrite, 2)
	w.attemptWritten = make(chan attemptWriteResult, 1)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case req := <-w.attemptWrites:
				if w.broker.prompts.draining.Load() {
					continue
				}
				deadline := time.Now().Add(time.Second)
				if !req.Deadline.IsZero() {
					deadline = minTime(req.Deadline, deadline)
				}
				wc, cancel := context.WithDeadline(ctx, deadline)
				err := req.Conn.WriteJSONContext(wc, req.Frame)
				cancel()
				if err == nil && req.Delivered != "" {
					log.Print(req.Delivered)
				}
				if req.Token == "" {
					continue
				}
				select {
				case w.attemptWritten <- attemptWriteResult{req.Token, err}:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
}

// fittingPrefix returns how many of n rows go in one frame. It halves instead of
// adding row by row, since each try encodes the whole frame; callers offer little
// more than a frame's worth.
func fittingPrefix(n int, fits func(int) bool) int {
	return sort.Search(n, func(i int) bool { return !fits(i + 1) })
}
func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// P6: "Cycle = one selected batch (bounded to the IPC frame)."
// This function only reserves; every terminal decision runs on this worker too.
func (w *RouteWorker) scheduleAttempt(ctx context.Context, inbound bool) {
	defer w.syncAttemptTimer()
	if w.broker == nil || w.broker.Queue == nil || w.broker.prompts.draining.Load() {
		return
	}
	w.attemptCtx = ctx
	defer w.broker.evaluateNotices(w.key, true)
	w.reconcileAttempt()
	if a := w.liveAttempt(); a != nil {
		w.evaluateAttemptHeld(a.Holder.Stub)
		return
	}
	s, _ := w.broker.Routes.Holder(w.key)
	if !s.negotiated() || !s.RouteConfirmed(w.key) {
		return
	}
	d := s.delivery
	var identityErr error
	// Identity preparation is a mutation too; a notice snapshot must not
	// backfill a route frozen by a drain before reaching reservation admission.
	w.broker.drains.mu.Lock()
	_, frozen := w.broker.drains.inFlight[queueRouteKey(w.key).File()]
	if frozen {
		w.broker.drains.mu.Unlock()
		return
	}
	authorized, _ := w.broker.Routes.withConfirmedHolder(w.key, s, func() { identityErr = w.broker.Queue.EnsureIdentities(queueRouteKey(w.key)) })
	w.broker.drains.mu.Unlock()
	if !authorized {
		return
	}
	var rows []queue.TrackedInbound
	if identityErr == nil {
		rows, identityErr = w.visibleAttemptRows(-1)
	}
	if identityErr != nil {
		w.attemptRetry = time.After(time.Second) // no other event may come
		return
	}
	eligible := make([]queue.TrackedInbound, 0, len(rows))
	for _, r := range rows {
		if r.RecordID != "" && len(r.VoicePending) == 0 && r.Origin != "drain" && r.SourceRecordID == "" && r.Inbound.DrainedFrom == "" {
			eligible = append(eligible, r)
		}
	}
	d.mu.Lock()
	state := d.route(w.key)
	if inbound && !state.Exhausted.IsZero() && time.Since(state.Exhausted) >= 60*time.Second {
		state.Exhausted = time.Time{}
	}
	// P6: fallback covers only the surviving revisions of the selected batch.
	if state.CycleToken != "" {
		eligible = slices.DeleteFunc(eligible, func(r queue.TrackedInbound) bool {
			return !slices.Contains(state.CycleMembers, attemptMember{ID: r.RecordID, Revision: rowRevision(r)})
		})
	}
	transport := state.nextTransport(s.acceptedLive())
	ready := s.deliveryReady.Load() && transport != "" && state.Exhausted.IsZero() && len(eligible) > 0 && s.IsConnected()
	if !ready {
		d.waiting = slices.DeleteFunc(d.waiting, func(k RouteKey) bool { return k == w.key })
		oldToken := state.CycleToken
		state.clearCycle()
		d.mu.Unlock()
		w.releaseAttemptSlot(s, oldToken)
		if oldToken != "" && len(eligible) == 0 { // its rows are gone or wait; others may have come
			w.scheduleAttempt(ctx, inbound)
			return
		}
		w.evaluateAttemptHeld(s)
		return
	}
	if !slices.Contains(d.waiting, w.key) {
		d.waiting = append(d.waiting, w.key)
	}
	if !d.proven && !(state.CycleToken != "" && d.slot == state.CycleToken) && (d.slot != "" || d.waiting[0] != w.key) {
		d.mu.Unlock()
		w.evaluateAttemptHeld(s)
		return
	}
	token := w.broker.mintDeliveryToken()
	d.waiting = slices.DeleteFunc(d.waiting, func(k RouteKey) bool { return k == w.key })
	d.slot = token
	d.mu.Unlock()
	isTap := func(i int) bool { return eligible[i].Origin == queue.OriginTap }
	var batch []*c3types.Inbound
	for i, size := 0, 0; i < min(len(eligible), maxPushMessages) && size <= ipc.MaxFrameSize; i++ {
		in := &eligible[i].Inbound
		if len(batch) > 0 && (w.broker.isFromGuest(in) || w.broker.isFromGuest(batch[0]) || isTap(i) || isTap(0)) {
			break // a guest's message and a tap travel alone; the rest goes in the next attempt
		}
		batch = append(batch, in)
		size += encodedSize(*in)
	}
	frame := ipc.DeliverMsg{Op: ipc.OpDeliver, Token: token, Transport: transport, DeadlineMS: 15000, AfterTurn: isTap(0) && s.tellsTurns()}
	fits := func(batch []*c3types.Inbound) (int, bool) {
		frame.Inbound = w.broker.markGuest(*mergeBatch(batch))
		data, err := json.Marshal(frame)
		return len(data), err == nil && len(data)+1 <= ipc.MaxFrameSize
	}
	batch = batch[:fittingPrefix(len(batch), func(n int) bool { _, ok := fits(batch[:n]); return ok })]
	if len(batch) == 0 {
		if size, _ := fits([]*c3types.Inbound{&eligible[0].Inbound}); size > 0 {
			notice := oversizeNotice(eligible[0].Inbound, size, "", false)
			batch = []*c3types.Inbound{&notice}
		}
	}
	isReady := false
	if len(batch) > 0 {
		_, isReady = fits(batch) // also leaves the batch in frame
	}
	if !isReady {
		w.releaseAttemptSlot(s, token)
		w.exhaustAttempt(s, "")
		return
	}
	members := make([]attemptMember, len(batch))
	for i, row := range eligible[:len(batch)] {
		members[i] = attemptMember{ID: row.RecordID, Revision: rowRevision(row)}
	}
	d.mu.Lock()
	state.CycleToken = token
	state.CycleMembers = slices.Clone(members)
	if transport == "channel" {
		state.TriedChannel = true
	} else {
		state.TriedInbox = true
	}
	d.mu.Unlock()
	now := time.Now()
	holder := shadowHolder(s)
	holder.ClaimGeneration = s.claimGeneration(w.key)
	a := attemptRecord{Negotiated: true, Token: token, Route: w.key, Transport: transport, Holder: holder, Members: members}
	w.broker.drains.mu.Lock()
	_, draining := w.broker.drains.inFlight[queueRouteKey(w.key).File()]
	if !draining {
		w.broker.Routes.withConfirmedHolder(w.key, s, func() {
			if s.claimGeneration(w.key) == holder.ClaimGeneration && s.deliveryReady.Load() {
				w.broker.attempts.open(a, now)
			}
		})
	}
	w.broker.drains.mu.Unlock()
	if got := w.liveAttempt(); got == nil {
		d.mu.Lock()
		state.clearCycle()
		d.mu.Unlock()
		w.releaseAttemptSlot(s, token)
		return
	}
	conn, _ := s.ConnValue().(*ipc.Conn)
	if conn == nil {
		w.finishAttempt(token, "released", "disconnected")
		return
	}
	w.logTestAttempt(token, "reserved")
	log.Printf("attempt reserved transport=%s members=%d budget_ms=15000", transport, len(members))
	w.startAttemptWriter(ctx)
	select {
	case w.attemptWrites <- attemptWrite{Conn: conn, Frame: attemptFrame{frame, now.Add(15 * time.Second)}, Deadline: now.Add(15 * time.Second), Token: token, Delivered: deliveredLog(w.key, frame.Inbound.MessageID, s, transport, token)}:
	default:
		w.finishAttempt(token, "failed", "write admission full")
	}
	w.evaluateAttemptHeld(s)
}
