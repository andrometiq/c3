package broker

import (
	"context"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

const (
	RestartPromptGrace               = 60 * time.Second
	RestartCancellationNoticeTimeout = 5 * time.Second
	restartAskRefused                = "C3 is restarting; new questions are paused — ask again after reconnect."
	restartPermRefused               = "C3 is restarting; new permission relays are paused. This request may still be waiting at the laptop."
	restartAskCancelled              = "C3 is restarting; this request was cancelled — ask again."
	restartPermCancelled             = "C3 is restarting; this permission relay was cancelled. The request may still be waiting at the laptop — cancel it there and ask again."
	restartPermTap                   = "C3 is restarting; this permission relay was cancelled. Check the requesting session."
)

type promptDrain struct {
	mu        sync.Mutex
	draining  atomic.Bool
	sealed    atomic.Bool
	first     time.Time
	active    int
	ctx       context.Context
	cancel    context.CancelFunc
	abandoned bool
}

func (d *promptDrain) begin(registration bool) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.sealed.Load() || registration && d.draining.Load() {
		return false
	}
	d.active++
	return true
}
func (d *promptDrain) end() { d.mu.Lock(); d.active--; d.mu.Unlock() }

// BeginControlledRestart synchronously closes admission. Repeated intent keeps
// the first deadline; no socket or channel work runs under this lock.
func (b *Broker) BeginControlledRestart() time.Time {
	b.prompts.mu.Lock()
	defer b.prompts.mu.Unlock()
	if !b.prompts.draining.Load() {
		b.prompts.ctx, b.prompts.cancel = context.WithCancel(context.Background())
		b.prompts.first = time.Now()
		b.prompts.draining.Store(true)
	}
	return b.prompts.first
}

// AbandonControlledRestart leaves prompt state to ordinary process teardown.
func (b *Broker) AbandonControlledRestart() {
	b.prompts.mu.Lock()
	defer b.prompts.mu.Unlock()
	b.prompts.abandoned = true
	if b.prompts.cancel != nil {
		b.prompts.cancel()
	}
}

func (b *Broker) restartContext() context.Context {
	b.prompts.mu.Lock()
	defer b.prompts.mu.Unlock()
	if b.prompts.ctx == nil {
		return context.Background()
	}
	return b.prompts.ctx
}

func (b *Broker) DrainRequests() {
	deadline := b.BeginControlledRestart().Add(RestartPromptGrace)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	b.drainRequestsUntil(deadline, time.Now, ticker.C)
}

func (b *Broker) drainRequestsUntil(deadline time.Time, now func() time.Time, ticks <-chan time.Time) {
	ctx := b.restartContext()
	for now().Before(deadline) {
		b.prompts.mu.Lock()
		if b.prompts.abandoned {
			b.prompts.mu.Unlock()
			return
		}
		b.Asks.mu.Lock()
		b.Perms.mu.Lock()
		b.auto.mu.Lock()
		// A waiting prompt has no end to wait for: once nothing else is open, it is
		// cancelled at once.
		waitingAsks, waitingPerms := b.Asks.waitingLocked(), b.Perms.waitingLocked()
		empty := len(b.Asks.m)-len(waitingAsks)+len(b.Perms.m)-len(waitingPerms)+len(b.auto.byID)+b.prompts.active == 0
		if empty {
			b.prompts.sealed.Store(true)
		}
		b.auto.mu.Unlock()
		b.Perms.mu.Unlock()
		b.Asks.mu.Unlock()
		b.prompts.mu.Unlock()
		if empty && len(waitingAsks)+len(waitingPerms) > 0 {
			break
		}
		if empty {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticks:
		}
	}
	b.cancelRestartPrompts()
}

type restartNotice struct {
	kind, id  string
	route     RouteKey
	messageID int64
	text      string
	markup    c3types.Markup
	owner     *Stub
	editMu    *sync.Mutex // orders the edits of one card
	notice    c3types.NoticeKind
}

func (b *Broker) cancelRestartPrompts() {
	b.cancelRestartPromptsWithin(RestartCancellationNoticeTimeout)
}

func (b *Broker) cancelRestartPromptsWithin(budget time.Duration) {
	var notices []restartNotice
	b.prompts.mu.Lock()
	if b.prompts.abandoned {
		b.prompts.mu.Unlock()
		return
	}
	b.prompts.sealed.Store(true)
	b.Asks.mu.Lock()
	for id, p := range b.Asks.m {
		if p.closed == "" {
			p.closed = p.closingText()
		}
		p.cancelled.Store(true)
		notices = append(notices, restartNotice{kind: "ask", id: id, route: p.route, messageID: p.messageID, text: p.closed, markup: c3types.MarkupNone, owner: p.owner, editMu: &p.editMu})
		delete(b.Asks.m, id)
	}
	b.Asks.mu.Unlock()
	b.Perms.mu.Lock()
	for id, p := range b.Perms.m {
		if !p.settled {
			p.closed = p.closingText()
			p.cancelled.Store(true)
			if b.Perms.cancelled == nil {
				b.Perms.cancelled = make(map[string]RouteKey)
			}
			b.Perms.cancelled[id] = p.route
			notices = append(notices, restartNotice{kind: "permission", id: id, route: p.route, messageID: p.messageID, text: p.closed, markup: c3types.MarkupNone, editMu: &p.editMu})
		}
		delete(b.Perms.m, id)
	}
	b.Perms.mu.Unlock()
	b.auto.mu.Lock()
	for id, r := range b.auto.byID {
		if !r.state.isLive() {
			delete(b.auto.byID, id)
			continue
		}
		b.transitionAutoStateLocked(r, autoCancelled, autoCancelBrokerRestarting, false)
		if r.messageID != 0 {
			text := r.cardText
			if status := b.autoCardStatusText(r.key.CLI, autoCancelled, autoCancelBrokerRestarting); status != "" {
				text += "\n\n<b>" + status + "</b>"
			}
			notices = append(notices, restartNotice{
				kind:      "auto",
				id:        id,
				route:     r.card,
				messageID: r.messageID,
				text:      text,
				markup:    c3types.MarkupNative,
				editMu:    &r.editMu,
			})
		}
	}
	b.auto.mu.Unlock()
	b.prompts.mu.Unlock()
	ctx, cancel := context.WithTimeout(b.restartContext(), budget)
	defer cancel()
	jobs := make(chan restartNotice)
	done := make(chan restartNotice, len(notices))
	for i := 0; i < min(16, len(notices)); i++ {
		go func() {
			for n := range jobs {
				if ctx.Err() != nil {
					return
				}
				b.notifyRestart(ctx, n)
				done <- n
			}
		}()
	}
	sent, completed := 0, 0
	for completed < len(notices) {
		var out chan restartNotice
		var next restartNotice
		if sent < len(notices) {
			out = jobs
			next = notices[sent]
		}
		select {
		case out <- next:
			sent++
		case <-done:
			completed++
		case <-ctx.Done():
			close(jobs)
			for _, n := range notices {
				log.Printf("controlled restart notification possibly unfinished kind=%s id=%s route=%v", n.kind, n.id, n.route)
			}
			return
		}
	}
	close(jobs)
}

func (b *Broker) notifyRestart(ctx context.Context, n restartNotice) {
	if n.kind == "ask" && n.owner != nil {
		recipient := n.owner
		if current, ok := b.ownerRecipient(n.owner, n.route); ok {
			recipient = current
		}
		conn, ok := recipient.ConnValue().(*ipc.Conn)
		if !ok || conn == nil {
			log.Printf("controlled restart ask error undelivered id=%s route=%v: owner disconnected", n.id, n.route)
		} else if err := conn.WriteJSONContext(ctx, ipc.AskResultMsg{Op: ipc.OpAskResult, AskID: n.id, Err: restartAskCancelled}); err != nil {
			log.Printf("controlled restart ask error undelivered id=%s route=%v: %v", n.id, n.route, err)
		}
	}
	if ctx.Err() != nil {
		return
	}
	b.renderRestartNoticeContext(ctx, n)
}

func (b *Broker) renderRestartNotice(n restartNotice) {
	b.renderRestartNoticeContext(b.restartContext(), n)
}

func (b *Broker) renderRestartNoticeContext(ctx context.Context, n restartNotice) {
	if ctx.Err() != nil {
		return
	}
	if n.editMu != nil {
		n.editMu.Lock()
		defer n.editMu.Unlock()
		if ctx.Err() != nil {
			return
		}
	}
	markup := n.markup
	if markup == "" {
		markup = c3types.MarkupNone
	}
	if n.messageID != 0 {
		if found, err := b.editKeyboardMessage(n.route, n.messageID, n.text, [][]c3types.Button{}, markup); found && err == nil {
			return
		}
	}
	if ctx.Err() != nil {
		return
	}
	if _, err := b.sendNotice(c3types.ReplyArgs{Channel: n.route.Channel, ChatID: n.route.ChatID, TopicID: topicPointer(n.route), Text: n.text, Markup: markup, Buttons: [][]c3types.Button{}, Notice: n.notice, DisableLinkPreview: true}); err != nil {
		log.Printf("controlled restart notification failed kind=%s id=%s route=%v: %v", n.kind, n.id, n.route, err)
	}
}

func (b *Broker) refuseRestartPermission(stub *Stub, id string) {
	routes := orderedHeldRoutes(stub)
	if len(routes) == 0 {
		log.Printf("controlled restart permission refused id=%s: no route", id)
		return
	}
	route, ok := firstNonBoardRoute(routes)
	if !ok {
		for _, board := range routes {
			b.renderRestartNotice(restartNotice{kind: "permission", id: id, route: board, text: boardPermissionNotice, notice: c3types.NoticePermission})
		}
		return
	}
	for _, candidate := range routes {
		ch, err := b.Channel(candidate.Channel)
		if err == nil && !isBoardRoute(candidate) && ch.Capabilities().InlineKeyboards {
			route = candidate
			break
		}
	}
	b.renderRestartNotice(restartNotice{kind: "permission", id: id, route: route, text: restartPermRefused})
}

func (b *Broker) askRegistrationError(askID string) string {
	switch {
	case b.prompts.draining.Load():
		return restartAskRefused
	case b.Asks.has(askID):
		return "ask id collision — retry"
	}
	return fmt.Sprintf("this session already has %d questions waiting — settle one first", maxWaitingPerSession)
}
func (r *askRegistry) deletePending(p *pendingAsk) (removed bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if removed = r.m[p.askID] == p; removed {
		p.closed = p.closingText()
		delete(r.m, p.askID)
	}
	return removed
}

// deletePending also says whether the card is out; if not, publish closes it.
func (r *permRegistry) deletePending(p *pendingPerm) (removed, hasCard bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if removed = r.m[p.requestID] == p; removed {
		if p.closed == "" { // else it was settled just now
			p.closed = p.closingText()
		}
		delete(r.m, p.requestID)
	}
	return removed, p.messageID != 0
}

// publish records the card's message. isSettled: the question was settled while
// its card was on the way, so the card only needs its last body.
func (r *askRegistry) publish(p *pendingAsk, id int64) (isPublished, isSettled bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.m[p.askID] != p || p.cancelled.Load() {
		return false, false
	}
	p.messageID = id
	if isSettled = p.closed != ""; isSettled {
		delete(r.m, p.askID)
	}
	return true, isSettled
}

// publish records the card's message. It returns a prompt that was settled or
// closed while its card was on the way, so that the card gets its last body.
func (r *permRegistry) publish(p *pendingPerm, id int64) (*pendingPerm, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p.cancelled.Load() {
		return nil, false
	}
	if p.settled || p.waits && p.closed != "" {
		p.messageID = id
		if r.m[p.requestID] == p {
			delete(r.m, p.requestID)
		}
		return p, true
	}
	if r.m[p.requestID] == p {
		p.messageID = id
	}
	return nil, false
}
func (r *askRegistry) takeRoute(id string, route RouteKey) (*pendingAsk, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.drain != nil && r.drain.sealed.Load() {
		return nil, false
	}
	p := r.m[id]
	if p == nil || p.route != route {
		return nil, false
	}
	delete(r.m, id)
	return p, true
}
func (r *permRegistry) takeCallback(id, behavior string, route RouteKey, messageID int64, allowSessionOK func(*pendingPerm) bool) (*pendingPerm, string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.drain != nil && r.drain.sealed.Load() {
		return nil, r.cancelledCallbackText(id, route), false
	}
	p := r.m[id]
	if p == nil || p.settled {
		return nil, permAnswerGoneText, false
	}
	if p.route != route {
		return nil, permAnswerWrongRouteText, false
	}
	if p.messageID != 0 && messageID != 0 && p.messageID != messageID {
		return nil, permAnswerWrongMessageText, false
	}
	if behavior == "allow_session" {
		if !p.allowSession {
			return nil, permAnswerSessionNotAllowedText, true
		}
		if allowSessionOK != nil && !allowSessionOK(p) {
			return nil, permAnswerSessionGuestText, true
		}
	}
	if p.waits {
		if p.sent != "" {
			return nil, permAnswerSentText, false
		}
		if p.messageID == 0 {
			return nil, waitingNotReadyText, false
		}
		switch behavior {
		case "deny":
			p.sent = "Deny"
		case "allow_session":
			p.sent = "Allow for session"
		default:
			p.sent = "Allow"
		}
		return p, "", false
	}
	delete(r.m, id)
	return p, "", false
}

func (b *Broker) handleBrokerRestart(conn *ipc.Conn, stub *Stub) {
	reply := ipc.BrokerRestartReply{Op: ipc.OpBrokerRestartReply}
	if stub.CLI != "c3-broker-cli" {
		reply.Err = "controlled restart requires c3-broker-cli"
	} else if b.RestartRequested == nil {
		reply.Err = "controlled restart is unavailable"
	} else {
		if b.prompts.begin(false) {
			defer b.prompts.end()
		}
		b.BeginControlledRestart()
		b.RestartRequested()
		reply.OK = true
	}
	if err := conn.WriteJSON(reply); err != nil {
		log.Printf("controlled restart reply failed: %v", err)
	}
}

// Caller holds the registry lock. This bounded set records only this process's
// cap cancellations; it is not persisted or used for recovery.
func (r *permRegistry) cancelledCallbackText(id string, route RouteKey) string {
	if original, ok := r.cancelled[id]; ok && original == route {
		return restartPermTap
	}
	return permAnswerGoneText
}
func (r *permRegistry) afterRestartCallback(id string, route RouteKey) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cancelledCallbackText(id, route)
}
