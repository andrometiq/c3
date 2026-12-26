package broker

import (
	"encoding/json"
	"log"
	"slices"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/queue"
)

type negotiatedRoute struct {
	Exhausted                time.Time
	ExhaustionReason         string
	Confirmed                time.Time
	Held                     int
	Transport                string
	CycleToken               string
	CycleMembers             []attemptMember
	TriedChannel, TriedInbox bool
}
type negotiatedSession struct {
	mu      sync.Mutex
	offer   ipc.DeliveryOffer
	live    ipc.DeliveryLive
	inTurn  bool // the session is in a turn; taps wait
	proven  bool
	slot    string
	waiting []RouteKey
	routes  map[RouteKey]*negotiatedRoute
}

func (s *Stub) negotiated() bool { return s != nil && s.delivery != nil && s.deliveryReady.Load() }

// tellsTurns reports whether the session's adapter says when a turn is on.
func (s *Stub) tellsTurns() bool {
	if !s.negotiated() {
		return false
	}
	s.stubMu.Lock()
	defer s.stubMu.Unlock()
	return slices.Contains(s.helloAcceptedCaps, ipc.CapabilityTurns)
}

// tapTaker returns the route's session if taps reach it live. Nil also for one that
// only fetches: it does so in a turn, and gets its taps no other way.
func (b *Broker) tapTaker(key RouteKey) *Stub {
	s, _ := b.Routes.Holder(key)
	if !s.negotiated() || !s.IsConnected() || !s.canDeliverLiveOn(key) {
		return nil
	}
	return s
}

// withoutWaitingTaps leaves out the taps that wait for the end of a turn: Claude Code
// would hand one to its agent as the word of a stranger.
func (b *Broker) withoutWaitingTaps(key RouteKey, rows []queue.TrackedInbound) []queue.TrackedInbound {
	s := b.tapTaker(key)
	if s == nil {
		return rows
	}
	s.delivery.mu.Lock()
	defer s.delivery.mu.Unlock()
	if !s.delivery.inTurn {
		return rows
	}
	return withoutTaps(rows)
}

func withoutTaps(rows []queue.TrackedInbound) []queue.TrackedInbound {
	return slices.DeleteFunc(rows, func(r queue.TrackedInbound) bool { return r.Origin == queue.OriginTap })
}

func (s *Stub) claimGeneration(key RouteKey) uint64 {
	s.stubMu.Lock()
	defer s.stubMu.Unlock()
	return s.claimGenerations[key]
}
func (b *Broker) configureDelivery(s *Stub, raw json.RawMessage) {
	s.deliveryOffered = len(raw) != 0
	offer := ipc.ParseDeliveryOffer(raw)
	if b.Queue == nil || offer == nil {
		return
	}
	s.delivery = &negotiatedSession{offer: *offer, live: offer.Live, routes: map[RouteKey]*negotiatedRoute{}}
}
func (d *negotiatedSession) route(key RouteKey) *negotiatedRoute {
	r := d.routes[key]
	if r == nil {
		r = &negotiatedRoute{}
		d.routes[key] = r
	}
	return r
}
func (b *Broker) rearmDelivery(s *Stub) {
	if !s.negotiated() {
		return
	}
	d := s.delivery
	d.mu.Lock()
	for _, r := range d.routes {
		r.Exhausted = time.Time{}
	}
	d.mu.Unlock()
	for _, key := range s.Routes() {
		b.wakeDelivery(key)
	}
}
func (b *Broker) wakeDelivery(key RouteKey) {
	if b.Workers != nil {
		b.Workers.Submit(key, Job{Kind: JobAttemptWake})
	}
}
func attemptNoop() {
	log.Print("attempt result ignored: authority, deadline or open membership mismatch")
}
func (b *Broker) handleAttemptResult(s *Stub, raw []byte) {
	if !s.negotiated() {
		attemptNoop()
		return
	}
	var msg ipc.AttemptResultMsg
	if ipc.StrictJSON(raw, &msg) != nil || (msg.Outcome != "confirmed" && msg.Outcome != "failed") {
		attemptNoop()
		return
	}
	submitted := false
	for _, a := range b.attempts.lookup(msg.Token, time.Now()) {
		if a.Negotiated && a.Holder.Stub == s && a.Holder.ConnID == s.ConnID && a.Outcome == "open" {
			if b.Workers != nil && b.Workers.Submit(a.Route, Job{Kind: JobAttemptResult, AttemptResult: &attemptResultJob{Owner: s, Msg: msg}}) {
				submitted = true
			}
		}
	}
	if !submitted {
		attemptNoop()
	}
}

// P1: "Reconnect that changes mode or declared milestones: release every attempt
// of the old connection first". The worker validates adoption under the claim gate.
func (b *Broker) reconnectDelivery(old, next *Stub) {
	same := old.negotiated() && next != nil && next.delivery != nil && old.delivery == next.delivery && !next.deliveryRefused.Load() && sameAcceptedModes(old, next) && isPIDAlive(old.PID)

	for _, a := range b.attempts.snapshot(time.Now()) {
		if a.Negotiated && a.Holder.Stub == old && a.Outcome == "open" && b.Workers != nil {
			done := make(chan struct{})
			if b.Workers.Submit(a.Route, Job{Kind: JobAttemptAdopt, AttemptAdopt: &attemptAdoptJob{Old: old, Next: next, Same: same, Done: done}}) {
				select {
				case <-done:
				case <-time.After(b.jobTimeout()):
				}
			}
		}
	}
}

func (b *Broker) releaseDelivery(s *Stub) {
	if !s.negotiated() || b.Workers == nil {
		return
	}
	for _, key := range s.Routes() {
		done := make(chan struct{})
		if b.Workers.Submit(key, Job{Kind: JobAttemptAdopt, AttemptAdopt: &attemptAdoptJob{Old: s, Done: done}}) {
			select {
			case <-done:
			case <-time.After(b.jobTimeout()):
			}
		}
	}
}

// Publish immutable negotiation together with the stub, so concurrent status
// readers never observe a half-configured hello or race a reconnect adoption.
func (b *Broker) registerDeliveryHello(hello ipc.HelloMsg, conn *ipc.Conn, old *Stub) *Stub {
	return b.Stubs.Register(hello.CLI, hello.PID, hello.CWD, conn, func(s *Stub) {
		s.Thread = hello.Thread
		s.Build, s.ResumeContract, s.UpgradeDisabled = hello.Build, hello.ResumeContract, hello.UpgradeDisabled
		b.configureDelivery(s, hello.Delivery)
		s.receiptShapeDrift = hello.ReceiptShapeDrift
		s.ReceiptConfirming = hello.RenderState != ""
		s.SetRenderRoute(hello.RenderState, hello.RenderReason, hello.CannotRenderChannels)
		s.deliveryPrevious = old
		if old != nil {
			old.isSuperseded.Store(true)
		}
		if old.negotiated() && s.delivery != nil && sameDeliveryContract(old.delivery.offer, s.delivery.offer) && isPIDAlive(old.PID) {
			live := s.delivery.live
			s.delivery = old.delivery
			s.delivery.mu.Lock()
			s.delivery.live = live
			s.delivery.mu.Unlock()
		}
	})
}

// Called with Routes.mu held at every actual release. AddRoute alone cannot
// distinguish release/reclaim of the same stub from an uninterrupted claim.
// Negotiated delivery and auto-mode grants both bind to claimGeneration, so it
// advances for every stub, not only negotiated ones.
func (s *Stub) invalidateClaim(key RouteKey) {
	if s == nil {
		return
	}
	s.stubMu.Lock()
	defer s.stubMu.Unlock()
	s.claimSequence++
	if s.claimGenerations == nil {
		s.claimGenerations = map[RouteKey]uint64{}
	}
	s.claimGenerations[key] = s.claimSequence
}

// P1/P6: capability changes rearm; only a changed accepted mode set or declared
// milestone releases live attempts on reconnect. Both configured peers accept
// the same channel/inbox modes. Hello eligibility may differ from initial facts
// after delivery_report without changing the connection's delivery contract.
func sameDeliveryContract(a, b ipc.DeliveryOffer) bool {
	return a.Version == b.Version && a.Receipts == b.Receipts && a.Fetch == b.Fetch
}
