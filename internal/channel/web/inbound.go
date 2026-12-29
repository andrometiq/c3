package web

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/intake"
)

// clientMessageKey names one client message. Scope is "" for the web chat and
// the board name for a board's act.
type clientMessageKey struct {
	scope     string
	sessionID string
	clientID  string
}

// emitWaitTimeout caps how long an HTTP emit handler waits for the route worker
// to durably store an inbound before returning 503 with Retry-After: 2. It MUST
// stay strictly shorter than postDeadlineTimeout (15s) and voice write
// deadlines so the HTTP write deadline does not close the connection with EOF
// before the 503 response can be sent. Declared as a var so tests can shorten
// it cleanly.
var emitWaitTimeout = 10 * time.Second

func withEmitWaitTimeout(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	return context.WithTimeout(parent, emitWaitTimeout)
}

// pendingEmit tracks one in-flight emit attempt for a clientMessage. Retries
// with the same client_id join done instead of submitting a duplicate job to
// the broker. Once SubmitDurable succeeds, a background completion goroutine
// waits for storage even if the originating HTTP request times out or
// disconnects, then marks the record accepted and runs echo/logging/settle.
type pendingEmit struct {
	done   chan struct{}
	status int
	err    error
}

type clientMessage struct {
	mu             sync.Mutex
	messageID      int64
	textHash       [32]byte
	kind           string
	status         atomic.Int32
	inFlight       atomic.Bool  // true while pending != nil; prevents TTL pruning of active attempts
	pending        *pendingEmit // non-nil while an attempt is in flight; guarded by mu
	created        time.Time
	voiceFileID    string
	voiceSize      int64
	voiceDuration  float64
	voiceSubmitted bool // once handed to the broker worker, dropVoiceFile must not delete the audio
}

var errClientIDConflict = errors.New("client_id was already used for different content")

// inboundRoute is everything acceptInbound stamps that differs between the web
// chat and a board: the route, the dedup records and whether they persist, the
// message-id source, the line the session reads, and the sender's own copy.
type inboundRoute struct {
	host    channel.Host
	channel string
	chatID  int64
	records map[clientMessageKey]*clientMessage // guarded by clientMu
	persist func(reason string)
	nextID  func() int64
	line    func(*c3types.Inbound) // sets Text (and ReplyTo) once MessageID is known; nil sends the content as is
	// checkOpen tells whether the route still takes a voice note once its audio
	// is transcoded, just before it is emitted; nil always does.
	checkOpen func() error
	echo      func(inbound *c3types.Inbound, clientID string)
	// runFailed, when non-nil, wraps clearing record.pending on a failed or
	// forbidden attempt so callers such as handleUploadedFile can release an
	// upload claim atomically with resetting pending under their own lock.
	runFailed func(resetPending func())
	// onAfterAccept runs after async background completion finishes echo/persist
	// (for example, refreshing a board's waiting count after an abandoned wait).
	onAfterAccept func()
	// source is the intake source a queue-only session fetches with the row;
	// nil emits none.
	source func(*c3types.Inbound) *intake.Source
}

// submit hands the inbound to the broker with its intake source, if any. When
// the host implements DurableEmitter, submit separates queue admission from
// durable storage completion: a non-nil error means nothing was enqueued, while
// (storedCh, nil) means the worker owns the job and will report the storage
// outcome on storedCh. For non-DurableEmitter hosts, (nil, nil) means Emit
// returned true.
func (r inboundRoute) submit(ctx context.Context, inbound *c3types.Inbound) (<-chan error, error) {
	var sources []*intake.Source
	if r.source != nil {
		sources = []*intake.Source{r.source(inbound)}
	}
	if durable, ok := r.host.(channel.DurableEmitter); ok {
		return durable.SubmitDurable(ctx, inbound, sources...)
	}
	if !r.host.Emit(inbound, sources...) {
		return nil, channel.ErrEmitBusy
	}
	return nil, nil
}

func (c *Channel) webChatInbound() inboundRoute {
	return inboundRoute{
		host: c.host, channel: Name, chatID: c.operatorID,
		records: c.clientMessages, persist: c.persistSessions, nextID: c.nextInboundMessageID,
		echo: c.echoOwnMessage,
	}
}

// claimClientMessage prunes expired entries from records, looks up or inserts
// key, locks record.mu, and checks kind and hash.
// When record != nil, record.mu is held by the caller and record.status == 0.
// When record == nil, record.mu is not held and (messageID, status, err) is the
// conflict or earlier outcome. When nextID != nil it runs outside clientMu so
// it may take locks ordered before clientMu; when nil (board pencil), the
// caller assigns messageID under record.mu only once the write succeeds.
func (c *Channel) claimClientMessage(records map[clientMessageKey]*clientMessage, key clientMessageKey, kind string, hash [32]byte, now time.Time, nextID func() int64) (record *clientMessage, pruned bool, messageID int64, status int, err error) {
	c.clientMu.Lock()
	for existingKey, existing := range records {
		if !existing.inFlight.Load() && now.Sub(existing.created) >= clientMessageTTL {
			delete(records, existingKey)
			pruned = true
		}
	}
	record = records[key]
	if record == nil && nextID == nil {
		record = &clientMessage{textHash: hash, kind: kind, created: now}
		records[key] = record
	}
	c.clientMu.Unlock()
	if record == nil {
		candidate := &clientMessage{messageID: nextID(), textHash: hash, kind: kind, created: now}
		c.clientMu.Lock()
		record = records[key]
		if record == nil {
			record = candidate
			records[key] = record
		}
		c.clientMu.Unlock()
	}

	record.mu.Lock()
	if record.kind != kind || record.textHash != hash {
		messageID = record.messageID
		record.mu.Unlock()
		return nil, pruned, messageID, http.StatusConflict, errClientIDConflict
	}
	if existingStatus := int(record.status.Load()); existingStatus != 0 {
		messageID, status = record.messageID, existingStatus
		record.mu.Unlock()
		return nil, pruned, messageID, status, nil
	}
	return record, pruned, 0, 0, nil
}

type clientAttempt struct {
	record    *clientMessage
	pending   *pendingEmit // newly installed (owner == true) or existing in-flight (owner == false)
	owner     bool
	pruned    bool
	messageID int64
	status    int
	err       error
}

// lookupPendingClientMessage returns an already in-flight pendingEmit for
// (key, kind, hash) without creating or mutating any record. Callers such as
// handleUploadedFile use it under their own lock so a retry of an in-flight
// act joins the running attempt instead of running admitAct/settle(0) against
// the live claim.
func (c *Channel) lookupPendingClientMessage(records map[clientMessageKey]*clientMessage, key clientMessageKey, kind string, hash [32]byte, now time.Time) (int64, *pendingEmit) {
	c.clientMu.Lock()
	record := records[key]
	c.clientMu.Unlock()
	if record == nil || now.Sub(record.created) >= clientMessageTTL {
		return 0, nil
	}
	record.mu.Lock()
	defer record.mu.Unlock()
	if record.kind != kind || record.textHash != hash || record.pending == nil {
		return 0, nil
	}
	return record.messageID, record.pending
}

// beginClientMessage looks up or inserts key and transitions a fresh record
// into an in-flight pendingEmit without returning record.mu held. Retries while
// an attempt is in flight get owner=false and pending!=nil so they join the
// existing attempt under their own wait context instead of emitting twice.
func (c *Channel) beginClientMessage(records map[clientMessageKey]*clientMessage, key clientMessageKey, kind string, hash [32]byte, now time.Time, nextID func() int64) clientAttempt {
	c.clientMu.Lock()
	pruned := false
	for existingKey, existing := range records {
		if !existing.inFlight.Load() && now.Sub(existing.created) >= clientMessageTTL {
			delete(records, existingKey)
			pruned = true
		}
	}
	record := records[key]
	c.clientMu.Unlock()
	if record == nil {
		candidate := &clientMessage{messageID: nextID(), textHash: hash, kind: kind, created: now}
		c.clientMu.Lock()
		record = records[key]
		if record == nil {
			record = candidate
			records[key] = record
		}
		c.clientMu.Unlock()
	}

	record.mu.Lock()
	defer record.mu.Unlock()
	if record.kind != kind || record.textHash != hash {
		return clientAttempt{pruned: pruned, messageID: record.messageID, status: http.StatusConflict, err: errClientIDConflict}
	}
	// Check pending BEFORE status: finishAccepted sets status to 202 before
	// persist/echo so saveSessionsLocked sees it, while keeping pending non-nil
	// until persist/echo/settle finish and p.done closes.
	if record.pending != nil {
		return clientAttempt{record: record, pending: record.pending, pruned: pruned, messageID: record.messageID}
	}
	if existingStatus := int(record.status.Load()); existingStatus != 0 {
		return clientAttempt{pruned: pruned, messageID: record.messageID, status: existingStatus}
	}
	p := &pendingEmit{done: make(chan struct{})}
	record.pending = p
	record.inFlight.Store(true)
	return clientAttempt{record: record, pending: p, owner: true, pruned: pruned, messageID: record.messageID}
}

func pendingOutcome(messageID int64, p *pendingEmit) (int64, int, error) {
	if p.err != nil {
		if errors.Is(p.err, channel.ErrEmitBusy) {
			return messageID, http.StatusServiceUnavailable, nil
		}
		return messageID, http.StatusInternalServerError, p.err
	}
	status := p.status
	if status == 0 {
		status = http.StatusAccepted
	}
	return messageID, status, nil
}

func (c *Channel) waitPending(ctx context.Context, messageID int64, p *pendingEmit) (int64, int, error) {
	select {
	case <-p.done:
		return pendingOutcome(messageID, p)
	default:
	}
	select {
	case <-p.done:
		return pendingOutcome(messageID, p)
	case <-ctx.Done():
		return messageID, http.StatusServiceUnavailable, nil
	}
}

func (c *Channel) finishAccepted(route inboundRoute, key clientMessageKey, record *clientMessage, p *pendingEmit, pruned bool, inbound *c3types.Inbound, onAccepted func(inbound *c3types.Inbound, duration float64)) {
	record.mu.Lock()
	record.status.Store(http.StatusAccepted)
	duration := record.voiceDuration
	record.mu.Unlock()

	if pruned || !strings.HasPrefix(key.sessionID, frontViewerPrefix) {
		route.persist("client-message insert")
	}
	onAccepted(inbound, duration)

	record.mu.Lock()
	record.pending = nil
	record.inFlight.Store(false)
	p.status = http.StatusAccepted
	p.err = nil
	record.mu.Unlock()
	close(p.done)
}

func (c *Channel) finishForbidden(route inboundRoute, key clientMessageKey, record *clientMessage, p *pendingEmit, pruned bool) {
	reset := func() {
		record.mu.Lock()
		record.status.Store(http.StatusForbidden)
		record.pending = nil
		record.inFlight.Store(false)
		p.status = http.StatusForbidden
		p.err = nil
		record.mu.Unlock()
	}
	if route.runFailed != nil {
		route.runFailed(reset)
	} else {
		reset()
	}
	if pruned || !strings.HasPrefix(key.sessionID, frontViewerPrefix) {
		route.persist("client-message insert")
	}
	close(p.done)
}

func (c *Channel) finishFailed(route inboundRoute, record *clientMessage, p *pendingEmit, err error) {
	reset := func() {
		record.mu.Lock()
		record.pending = nil
		record.inFlight.Store(false)
		p.err = err
		record.mu.Unlock()
	}
	if route.runFailed != nil {
		route.runFailed(reset)
	} else {
		reset()
	}
	close(p.done)
}

func (c *Channel) submitAndWait(ctx context.Context, route inboundRoute, key clientMessageKey, record *clientMessage, p *pendingEmit, pruned bool, inbound *c3types.Inbound, onAccepted func(inbound *c3types.Inbound, duration float64)) (int64, int, error) {
	emitCtx, cancel := withEmitWaitTimeout(ctx)
	defer cancel()

	storedCh, err := route.submit(emitCtx, inbound)
	if err != nil {
		c.finishFailed(route, record, p, err)
		if pruned {
			route.persist("stale client-message pruning")
		}
		return pendingOutcome(record.messageID, p)
	}
	record.mu.Lock()
	record.voiceSubmitted = true
	record.mu.Unlock()

	if storedCh == nil {
		c.finishAccepted(route, key, record, p, pruned, inbound, onAccepted)
		return record.messageID, http.StatusAccepted, nil
	}

	complete := func() {
		finished := false
		defer func() {
			if r := recover(); r != nil {
				if route.host != nil {
					route.host.Logf("web: background emit completion panic (msg=%d): %v", record.messageID, r)
				}
				if !finished {
					c.finishFailed(route, record, p, fmt.Errorf("internal completion panic"))
				}
			}
		}()
		var storeErr error
		select {
		case storeErr = <-storedCh:
		case <-route.host.Done():
			select {
			case storeErr = <-storedCh:
			default:
				storeErr = channel.ErrEmitBusy
			}
		}
		if storeErr == nil {
			c.finishAccepted(route, key, record, p, pruned, inbound, onAccepted)
			finished = true
			if route.onAfterAccept != nil && !c.isStopping() {
				route.onAfterAccept()
			}
			return
		}
		c.finishFailed(route, record, p, storeErr)
		finished = true
		if pruned {
			route.persist("stale client-message pruning")
		}
	}
	if !c.goBackground(complete) {
		go complete()
	}
	return c.waitPending(emitCtx, record.messageID, p)
}

func (c *Channel) runInboundAttempt(ctx context.Context, route inboundRoute, key clientMessageKey, sender c3types.Sender, content string, now time.Time, attempt clientAttempt) (int64, int, error) {
	record, p := attempt.record, attempt.pending
	inbound := &c3types.Inbound{
		Channel: route.channel, ChatID: route.chatID, TopicID: nil,
		MessageID: record.messageID,
		Sender:    sender,
		Text:      content,
		Timestamp: now,
		ConvKind:  c3types.ConvKindDM,
		Kind:      c3types.InboundMessage,
		V:         c3types.InboundRecordVersion,
	}
	if route.line != nil {
		route.line(inbound)
	}
	switch route.host.GateInbound(inbound) {
	case channel.GateInboundAllow:
		return c.submitAndWait(ctx, route, key, record, p, attempt.pruned, inbound, func(in *c3types.Inbound, _ float64) {
			route.echo(in, key.clientID)
		})
	default:
		// Gate drops are final. Retrying cannot turn a denied identity into an
		// allowed one and would create a busy loop.
		c.finishForbidden(route, key, record, p, attempt.pruned)
		return record.messageID, http.StatusForbidden, nil
	}
}

// acceptInbound serializes one client id across retries and stamps every trust-
// boundary field from the authenticated sender and the route.
func (c *Channel) acceptInbound(ctx context.Context, route inboundRoute, key clientMessageKey, sender c3types.Sender, content string) (int64, int, error) {
	now := c.now()
	attempt := c.beginClientMessage(route.records, key, "", textHash(content), now, route.nextID)
	if !attempt.owner {
		if attempt.pruned {
			route.persist("stale client-message pruning")
		}
		if attempt.pending != nil {
			emitCtx, cancel := withEmitWaitTimeout(ctx)
			defer cancel()
			return c.waitPending(emitCtx, attempt.messageID, attempt.pending)
		}
		return attempt.messageID, attempt.status, attempt.err
	}
	return c.runInboundAttempt(ctx, route, key, sender, content, now, attempt)
}

// hasClientMessage reports whether key already names a message inside the
// dedup window, so acceptInbound will treat it as a retry, not a new message.
func (c *Channel) hasClientMessage(records map[clientMessageKey]*clientMessage, key clientMessageKey) bool {
	c.clientMu.Lock()
	defer c.clientMu.Unlock()
	record := records[key]
	return record != nil && c.now().Sub(record.created) < clientMessageTTL
}

// echoOwnMessage is the web chat's copy of what the operator sent.
func (c *Channel) echoOwnMessage(inbound *c3types.Inbound, clientID string) {
	c.publish(streamEvent{
		kind: "own",
		payload: streamPayload{
			MessageID: inbound.MessageID,
			ClientID:  clientID,
			Text:      c3types.WithTestInjectionMarker(inbound, inbound.Text),
			Timestamp: streamTimestamp(inbound.Timestamp),
		},
	})
}

func (c *Channel) nextInboundMessageID() int64 {
	return c.nextID(&c.nextInboundFloor, &c.savedInboundID)
}

func validSendText(text string) bool {
	return strings.TrimSpace(text) != ""
}
