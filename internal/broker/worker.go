package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/intake"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/queue"
)

// JobKind tags route-worker jobs.
type JobKind int

const (
	JobInbound JobKind = iota
	JobOutbound
	JobRelease
	JobFetch
	JobConsume
	JobBacklog
	// The three drain steps (drain.go): peek+freeze on the source, copy on the
	// target, remove on the source — each on the OWNING worker so the store's
	// single-owner discipline holds across a cross-route move.
	JobDrainPeek
	JobDrainAppend
	JobDrainRemove
	// JobResolveVoice is the one durable terminal step for live, retry, restart,
	// and manual voice enrichment. STT stays off-worker; queue mutation and
	// delivery remain on the route's existing single owner.
	JobResolveVoice
	JobAttemptWake
	JobAttemptResult
	JobAttemptAdopt
	JobHolderDeath
	JobUpload // upload.go: store one selection of uploaded files, and say whether it is
)

type holderDeathJob struct {
	Dead   *Stub
	Reason string
}

// Job is one unit of work for a route worker. Exactly one of the payload
// fields is set based on Kind.
type Job struct {
	AttemptResult    *attemptResultJob
	AttemptAdopt     *attemptAdoptJob
	HolderDeath      *holderDeathJob
	Kind             JobKind
	Inbound          *c3types.Inbound
	source           *intake.Source
	attachmentsState intake.AttachmentsState
	Outbound         *OutboundJob
	Fetch            *FetchJob
	Consume          *ConsumeJob
	Backlog          *BacklogJob
	DrainPeek        *DrainPeekJob
	DrainAppend      *DrainAppendJob
	DrainRemove      *DrainRemoveJob
	ResolveVoice     *ResolveVoiceJob
	Upload           *UploadJob
}

type ResolveVoiceJob struct {
	Key         voiceScheduleKey
	Targets     []voiceResolveTarget
	FileID      string
	SegmentText string
	Success     bool
	Outcome     intake.STTOutcome
}

// BacklogJob asks the worker to read the route's queued total AND a compact
// oldest-first preview ATOMICALLY on the single-owner worker goroutine (I7), so
// an attach-time backlog summary never races the worker's Append/Consume/rewrite
// (a separate Pending-then-Peek off-goroutine could report count>0 with an empty
// or stale preview). PeekN bounds the preview; the result returns via ResultCh.
type BacklogJob struct {
	Status   bool
	Notice   bool
	PeekN    int
	ResultCh chan<- BacklogResult
}

// BacklogResult carries the route's total queued count + oldest-first preview
// (up to PeekN) back to the attach handler.
type BacklogResult struct {
	Status     queue.Status
	NoticeRows []queue.TrackedInbound
	Total      int
	Preview    []c3types.Inbound
	Err        error
}

// FetchJob asks the worker to Peek/Consume the route's durable queue. Limit<0
// (or All) means everything. For Ack=true, Lease arbitrates a timeout racing the
// destructive operation: either cancellation wins before Consume starts, or
// the caller waits for the already-started Consume's result. The result returns
// via ResultCh.
type FetchJob struct {
	Limit int
	All   bool
	Ack   bool
	Mode  string
	// Identities and Take: see fetch_take.go.
	Identities bool
	Take       []ipc.FetchReceiptMember
	// Owner is the session authorized to consume this route. It is set by
	// fetch_queue; internal read-only fetches leave it nil. The worker re-checks
	// the authoritative holder and per-route confirmation immediately around the
	// destructive queue mutation.
	Owner *Stub
	// RespID is the correlation id the response will echo VERBATIM
	// (docs/ADAPTERS.md: "Generate it yourself; the broker echoes it back"), and
	// the adapter picks it — so it is caller-controlled length that lands in the
	// same frame as the messages. The worker needs it because the frame budget
	// has to size the ACTUAL response, id included; a budget computed without it
	// under-counts by exactly the number of bytes the caller chose.
	RespID string
	// FrameReserve is extra response-envelope weight outside FetchQueueResp.
	// Observe uses the encoded base ObserveResp as a conservative reserve for
	// its resolved identity and holder fields; ordinary fetch_queue leaves it 0.
	FrameReserve int
	ReceiptGroup *attemptFetchGroup
	Lease        *fetchLease
	ResultCh     chan<- FetchResult
}

// FetchResult carries the pulled messages + remaining count back to the handler.
type FetchResult struct {
	Messages       []c3types.Inbound
	intakeMessages []intakeFetchMessage
	Members        []ipc.FetchReceiptMember
	BlockedOn      *ipc.BlockedOn
	Remaining      int
	SkipReason     string
	Err            error
}

// fetchLease makes "caller timed out" and "destructive Consume started" mutually
// exclusive. beginConsume leaves mu held across the short local queue operation.
// If cancel wins first, the worker must downgrade to Peek. If beginConsume wins,
// cancel waits for finishConsume and reports false so the handler waits for the
// real result instead of abandoning an already-consumed batch.
type fetchLease struct {
	mu      sync.Mutex
	active  bool
	started bool
}

func newFetchLease() *fetchLease {
	return &fetchLease{active: true}
}

func (l *fetchLease) beginConsume() bool {
	if l == nil {
		return true
	}
	l.mu.Lock()
	if !l.active {
		l.mu.Unlock()
		return false
	}
	l.started = true
	return true // finishConsume releases mu
}

func (l *fetchLease) finishConsume() {
	if l != nil {
		l.mu.Unlock()
	}
}

// cancel returns true only when the caller canceled before Consume began.
func (l *fetchLease) cancel() bool {
	if l == nil {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.started {
		return false
	}
	l.active = false
	return true
}

// ConsumeJob consumes the queued lines a live push covered (live-ack path). A
// single push may merge N stored lines into one notification, so the worker
// records those lines' identities and removes exactly them when the ack arrives.
// Count is retained as wire/audit evidence; a missing identity record fails
// toward keeping the queue rather than falling back to destructive head-consume.
type ConsumeJob struct {
	MessageID int64
	Token     string
	Count     int
	// Owner is the session whose live push is being acknowledged. The worker
	// applies the same authoritative ownership + confirmation gate as fetch_queue
	// before removing any covered records.
	Owner *Stub
}

// OutboundJob is a queued tool-call dispatched to a channel.
type OutboundJob struct {
	Tool     string
	Args     map[string]any
	Owner    *Stub     // the session that called the tool
	CalledAt time.Time // when its call reached the broker
	ResultCh chan<- OutboundResult
}

type OutboundResult struct {
	Result map[string]any
	Err    error
}

// RouteWorker is the per-route serial executor (spec §4.2.0). One goroutine
// owns inbound pipeline + outbound channel calls + per-route mutable state.
//
// Inbound debouncing: spec §7.3 — buffer up to debounceMax messages or
// debounceWindow time, whichever comes first, then forward as a single
// merged Inbound (concatenated text, latest message_id, sum of attachments).
type RouteWorker struct {
	attemptWriteCancel context.CancelFunc
	attemptCtx         context.Context
	attemptDisplay     ipc.RenderRoute
	attemptDisplayConn uint64
	attemptWrites      chan attemptWrite
	attemptWritten     chan attemptWriteResult
	attemptTick        *time.Ticker
	attemptC           <-chan time.Time
	attemptRetry       <-chan time.Time // the queue could not be read to start an attempt
	shadowConsumeToken string           // token already selected by takeCoveredByPush

	key     RouteKey
	queue   chan Job
	idle    time.Duration
	broker  *Broker
	cancel  context.CancelFunc
	done    chan struct{}
	mu      sync.Mutex
	stopped bool
	// unstored counts the accepted messages that aren't in the queue file yet.
	unstored atomic.Int32

	// Typing relay state (P5 / spec R3). The ticker re-pulses SendTyping for
	// the route while the agent works a turn. It is ONLY ever touched from the
	// worker's single run goroutine (armed/re-armed/disarmed in forwardOrFallback
	// + dispatchOutbound, drained by the run loop's <-typingC case), so it needs
	// NO lock — no new goroutine is introduced. typingC mirrors the ticker's
	// channel and is nil while disarmed so the select arm parks. The arm gate
	// (holder HasReplied + Capabilities.Typing) lives in armTyping.
	typingTicker *time.Ticker
	typingC      <-chan time.Time

	// typingIvl is the relay re-pulse cadence. Defaults to typingInterval; tests
	// shorten it to exercise pulse behavior within a short idle window.
	typingIvl time.Duration

	// typingPulses counts CONSECUTIVE typing ticks that fired without a reply
	// ending the turn. It is reset to 0 on arm/re-arm and on a reply (disarm),
	// and incremented on each pulse. Belt-and-suspenders: if it exceeds
	// maxTypingPulses the relay self-disarms even if (for any reason) the idle
	// timeout never trips. See pulseTyping.
	typingPulses int

	// dedup suppresses the at-least-once REPLAY a crash-mid-consume cursor rewind
	// can produce (spec: "dedupe by message_id"). Bounded FIFO; touched only from
	// the worker's single run goroutine (flushInbounds), so it needs no lock.
	dedup *deliveredDedup

	// pendingAck retains discrete sources until fetched or receipt-confirmed.
	// A session without receipts keeps them until it replies on this route
	// (retireAnswered) or dies. No other outbound proves anything about a
	// particular inbound. Worker goroutine owns this bounded tracker.
	pendingAck []pendingDelivery

	// coveredByPush records, per live push, the durable queue lines that push
	// actually covered. The broker-minted DeliveryToken is the primary
	// correlation; MessageID remains only for a legacy no-token fallback which
	// refuses two or more matching outstanding records.
	//
	// Head-drop is only equivalent to "the lines this push covered" when the queue
	// was EMPTY before flushInbounds appended them. It is not: the push path right
	// below computes `pending = n - covered` precisely to tell the agent how much
	// OLDER backlog is still queued, so a push while n > covered is an expected
	// state (a session that reattaches, or reconnects after a BOUNCE, with held
	// lines still pending). In that state the head lines are the OLD undelivered
	// backlog, so acking the new push destroyed a message nobody ever saw and left
	// the delivered one queued to be re-delivered. Found and reproduced during the
	// v0.1.0 release audit, 2026-07-25.
	//
	// Multiple pushes can share one MessageID (edited_message or different chats),
	// so each key owns tokened records rather than one overwriteable record.
	// Worker-goroutine-only (recorded in forwardOrFallback, read+cleared in
	// handleConsume), so it needs no lock. Bounded by maxCoveredByPush records.
	coveredByPush map[int64][]coveredPushRecord
	// coveredOrder is record insertion order (duplicates included), used to cap
	// the total outstanding records.
	coveredOrder []coveredPushOrder

	// highestTelegramMessageID is the greatest ordinary Telegram message ID this
	// worker has begun processing. Telegram message IDs increase within a chat,
	// so a lower first-seen voice ID after this watermark is definitively older
	// content arriving late (for example, a held-offset redelivery after a newer
	// end-of-batch marker). The worker still transcribes, persists, and delivers
	// it; this watermark exists only to label that visible reordering honestly.
	// Worker-run-goroutine-only, so it needs no lock.
	highestTelegramMessageID int64

	// prevEchoDone chains the per-topic voice-readback echoes so they post in
	// strict arrival order (spec Phase 3 — the maintainer: "processed one by one"). The
	// echo is dispatched off the critical path (a retrying send can back off for
	// seconds), and a bare `go` would let a later note's fast echo overtake an
	// earlier note whose send is backing off. Each echo now waits on the previous
	// echo's done-channel before sending. This field is the tail of that chain:
	// read+written ONLY on the serial run goroutine (flushInbounds), so the swap is
	// race-free; each spawned goroutine only reads its captured `prev` and closes
	// its own `mine`. Initialized PRE-CLOSED in newRouteWorker so the first echo's
	// `<-prev` proceeds immediately (a nil channel would block forever).
	prevEchoDone chan struct{}

	// voiceResolveTestHook is nil in production. Tests inject a panic at a
	// named post-mutation stage to pin the durable-before-push idempotency seam.
	voiceResolveTestHook func(string)

	// eventDispatchTestHook pins holder changes at dispatch boundaries.
	eventDispatchTestHook func(string)
}

type coveredPushRecord struct {
	token string
	ids   []string
}

type coveredPushOrder struct {
	messageID int64
	token     string
}

// debounceWindow / debounceMax defaults from spec §7.3 + §6.
const (
	defaultDebounceWindow  = 1500 * time.Millisecond
	defaultDebounceMaxMsgs = 50

	// typingInterval is the re-pulse cadence for the deterministic typing relay
	// (P5). Telegram's "typing" chat action expires ~5s after it is sent, so a
	// ~4s re-pulse keeps the indicator continuously visible while the agent
	// works a turn.
	typingInterval = 4 * time.Second

	// maxTypingPulses caps how many CONSECUTIVE typing pulses may fire without a
	// reply ending the turn before the relay self-disarms. The worker's idle
	// timeout is the primary stop (a typing tick no longer extends idle), so
	// this is a belt-and-suspenders bound: at typingInterval=4s, 15 pulses is a
	// full minute of an agent that took an inbound but never replied (e.g. the
	// user switched to CLI mode mid-turn). It must never pulse forever.
	maxTypingPulses = 15

	// maxPendingAck bounds how many delivered-but-unprocessed inbounds a route
	// tracks for the silent-loss safety net (flushPendingAck). Past this the oldest
	// are dropped (logged) — a holder this far behind still gets the newest N
	// re-queued on death, the recoverable-and-visible tail that matters.
	maxPendingAck = 32

	// maxCoveredByPush bounds the per-push covered-line records a route retains
	// while waiting for delivered-acks. An entry is dropped by its own ack; a
	// holder that dies mid-flight never acks, so the map needs a ceiling. At the
	// ceiling newer pushes are left untracked and their acks consume nothing:
	// recoverable duplicate delivery is safer than destroying unrelated backlog.
	maxCoveredByPush = 64
)

// newRouteWorker starts a worker that runs until ctx is canceled OR no jobs
// arrive within `idle`. broker may be nil in unit tests.
func newRouteWorker(parent context.Context, key RouteKey, idle time.Duration, broker *Broker) *RouteWorker {
	ctx, cancel := context.WithCancel(parent)
	w := &RouteWorker{
		key:       key,
		queue:     make(chan Job, 64),
		idle:      idle,
		broker:    broker,
		cancel:    cancel,
		done:      make(chan struct{}),
		typingIvl: typingInterval,
		// 2048 is comfortably larger than the 1000-message per-route cap, so a
		// full-queue recovery replay is fully covered by the dedup window.
		dedup: newDeliveredDedup(2048),
	}
	// Pre-close the echo chain's head so the FIRST readback echo's `<-prev`
	// proceeds immediately instead of blocking forever on a nil channel
	// (spec Phase 3 / CRITIQUE FOLD #7).
	w.prevEchoDone = make(chan struct{})
	close(w.prevEchoDone)
	go w.run(ctx)
	return w
}

func (w *RouteWorker) run(ctx context.Context) {
	defer close(w.done)
	// A1: drain BEFORE done closes. Deferred LIFO ⇒ shutdown() runs first, then
	// close(w.done). This ordering is load-bearing for A2: when WorkerPool.Submit /
	// the reaper observe done closed, `stopped` is already true and the queue is
	// already drained, so a stopped worker's Submit reliably returns false (never
	// strands) and Submit's respawn loop terminates. shutdown runs on EVERY exit
	// path (ctx.Done, idleTimer, queue-closed, JobRelease) and even on a recovered
	// panic (recoverGoroutine below runs first, then this).
	defer w.shutdown()
	defer func() {
		if w.attemptWriteCancel != nil {
			w.attemptWriteCancel()
		}
	}()
	// Backstop: a panic in the run-loop machinery (outside the per-method guards
	// below) is recovered + logged instead of crashing the whole broker. The
	// worker then exits cleanly (done closes); WorkerPool.Submit respawns a fresh
	// worker on the next job for this route. The per-method guards on the
	// panic-prone work (flushInbounds/flushEvent/dispatchOutbound/pulseTyping)
	// keep THIS worker alive for the common case; this only catches the rest.
	defer recoverGoroutine("worker.run")
	idleTimer := time.NewTimer(w.idle)
	defer idleTimer.Stop()
	// Ensure the typing ticker is stopped on any exit (ctx cancel, idle,
	// release, queue close) so it never leaks past the worker's life.
	defer w.disarmTyping()
	defer w.disableAttemptTimer()

	var debBuf []inboundOccurrence
	var debTimer *time.Timer
	var debC <-chan time.Time

	// resetIdle restarts the worker's idle countdown. It is called ONLY from
	// real-work arms (debounce flush, inbound, outbound) — NOT from the typing
	// tick. A typing pulse must not extend the worker's lifetime: typingInterval
	// (4s) is shorter than any sane idle window, so if the tick reset idle, an
	// armed ticker would re-arm idle forever and a worker that took an inbound
	// but never replied (e.g. user switched to CLI mode) would pulse "typing…"
	// indefinitely and never idle out. Resetting idle only on real work lets the
	// worker idle out normally; its defer disarmTyping() then stops the relay.
	resetIdle := func() {
		if !idleTimer.Stop() {
			select {
			case <-idleTimer.C:
			default:
			}
		}
		idleTimer.Reset(w.idle)
	}

	flushDeb := func() {
		flushed := len(debBuf) > 0
		if flushed {
			w.flushOccurrences(ctx, debBuf)
			debBuf = nil
		}
		if debTimer != nil {
			debTimer.Stop()
			debTimer = nil
		}
		debC = nil
		// A flush can block this goroutine for a long time — several slow voice→STT
		// calls run synchronously in flushInbounds — and outlast the idle window,
		// leaving a stale idleTimer fire buffered. Reset AFTER the work so the next
		// select does not race that stale fire against work that arrived DURING the
		// flush (the msg-8881 stranded-inbound trigger, and the P2-6 covered-record-
		// lost duplicate). Resetting only after a REAL flush keeps an idle-exit's own
		// flushDeb() from re-arming the timer it is about to stop. Centralized here so
		// EVERY flush-and-continue arm — debounce timer, event, max-count — is covered
		// (Codex review 1, F9).
		if flushed {
			resetIdle()
		}
	}

	for {
		select {
		case <-ctx.Done():
			flushDeb()
			return
		case <-idleTimer.C:
			flushDeb()
			if w.broker != nil && (len(w.openAttempts()) > 0 || w.awaitsReply()) {
				resetIdle()
				continue
			}
			if !w.endIdle() {
				resetIdle()
				continue
			}
			return
		case <-debC:
			// flushDeb resets idle AFTER the (possibly long) flush — see its body.
			flushDeb()
		case <-w.attemptC:
			if w.settleAttempts() {
				w.scheduleAttempt(ctx, false)
			}
		case <-w.attemptRetry:
			w.tickAttempt(ctx)
		case result := <-w.attemptWritten:
			if result.Err != nil {
				w.finishAttempt(result.Token, "failed", "write failed")
			}
			w.scheduleAttempt(ctx, false)
		case <-w.typingC:
			// Typing relay tick (P5). Runs in the worker's single goroutine —
			// no new concurrency. Pulse the channel's typing action for this
			// route; the ticker keeps firing on its own cadence until disarmed.
			// Deliberately does NOT resetIdle — a typing pulse is not real work
			// and must not keep the worker (and thus the relay) alive forever.
			w.pulseTyping(ctx)
		case job, ok := <-w.queue:
			if !ok {
				flushDeb()
				return
			}
			resetIdle()
			switch job.Kind {
			case JobAttemptWake:
				w.tickAttempt(ctx)
			case JobAttemptResult:
				w.handleAttemptResult(job.AttemptResult)
				w.scheduleAttempt(ctx, false)
			case JobAttemptAdopt:
				w.adoptAttempt(job.AttemptAdopt)
				w.scheduleAttempt(ctx, false)
			case JobHolderDeath:
				if job.HolderDeath != nil {
					w.flushPendingAckFor(job.HolderDeath.Dead, job.HolderDeath.Reason)
				}

			case JobInbound:
				if job.Inbound == nil {
					continue
				}
				// CB-1: a synthesized channel EVENT (poll_result / reaction /
				// callback) must NEVER share a debounce batch with text. Merging
				// it would (a) drop its Kind/Event through mergeBatch's text-only
				// copy and (b) run voice/STT over a non-voice event. So: flush
				// any buffered text first, then forward the event ALONE, bypassing
				// the debounce buffer and the STT path entirely.
				if job.Inbound.IsEvent() {
					flushDeb()
					w.flushEvent(ctx, job.Inbound)
					continue
				}
				debBuf = append(debBuf, accepted(job))
				maxMsgs := w.debounceMaxMessages()
				if len(debBuf) >= maxMsgs {
					flushDeb()
					continue
				}
				if debTimer == nil {
					if window := w.debounceWindow(); window <= 0 {
						flushDeb()
						continue
					} else {
						debTimer = time.NewTimer(window)
						debC = debTimer.C
					}
				}
			case JobUpload:
				flushDeb() // never merged with what the user typed meanwhile
				w.handleUpload(ctx, job.Upload)
			case JobOutbound:
				w.dispatchOutbound(ctx, job.Outbound)
			case JobFetch:
				w.handleFetch(ctx, job.Fetch)
			case JobConsume:
				w.handleConsume(ctx, job.Consume)
				w.scheduleAttempt(ctx, false)
			case JobBacklog:
				w.handleBacklog(ctx, job.Backlog)
			case JobDrainPeek:
				w.handleDrainPeek(job.DrainPeek)
			case JobDrainAppend:
				w.handleDrainAppend(job.DrainAppend)
				w.scheduleAttempt(ctx, false)
			case JobDrainRemove:
				w.handleDrainRemove(job.DrainRemove)
				w.scheduleAttempt(ctx, false)
			case JobResolveVoice:
				w.handleResolveVoice(ctx, job.ResolveVoice)
				w.scheduleAttempt(ctx, false)
			case JobRelease:
				flushDeb()
				if w.broker != nil {
					for _, a := range w.openAttempts() {
						w.finishAttempt(a.Token, "released", "holder released")
					}
					w.broker.evaluateNotices(w.key, true)
				}
				return
			}
		}
	}
}

// observeTelegramOrder advances the per-route Telegram message watermark and
// reports the newer message a late voice has overtaken. It does not suppress or
// defer anything: recoverable late delivery is safer than loss, and the caller
// uses the result only to make the reordered delivery explicit to both readers.
//
// Edits reuse an old message ID intentionally, so they advance the watermark
// when newer but are never themselves called "late". Non-Telegram channels have
// no message-ID monotonicity contract here and are left unchanged.
func (w *RouteWorker) observeTelegramOrder(in *c3types.Inbound) (after int64, late bool) {
	if in == nil || in.Channel != "telegram" || in.MessageID <= 0 {
		return 0, false
	}
	after = w.highestTelegramMessageID
	if in.MessageID > after {
		w.highestTelegramMessageID = in.MessageID
		return 0, false
	}
	return after, !in.Edited && in.MessageID < after
}

func lateVoiceOrderNotice(messageID, afterMessageID int64) string {
	return fmt.Sprintf("⚠️ [late voice message: message_id=%d was spoken before message_id=%d but is being delivered after it]",
		messageID, afterMessageID)
}

// sttFailureNotice is the human-facing line for a voice note that was fetched
// but not transcribed. Unlike a fetch refusal there is nothing specific to
// report — the provider's traceback is a log concern, not a chat one.
const sttFailureNotice = c3types.VoiceTranscriptionFailureNoticePrefix + " — see logs / try again."

// sttFlushTimeout bounds each voice attempt made by the scheduler. STT no longer
// blocks the route worker, but the outer deadline still must sit ABOVE the
// STT builtin's now SIZE-SCALED subprocess deadline (capped at sttMaxTimeoutSeconds
// = 720s; see stt.sttTimeoutForSize) so the builtin's own ctx deadline always fires
// first on a healthy long note, while a truly hung download is still cut off in
// bounded time (a timed-out call returns "" → self-documenting sttFailureText). It
// mirrors retranscribeTimeout. It is a var (not a const) only so a test can shorten
// it; production never reassigns it.
var sttFlushTimeout = 750 * time.Second

// flushInbounds runs the plugin pipeline + forwards a debounce-collapsed
// batch as a single ipc.OpInbound.
//
// Merge rules (spec §7.3):
//   - A guest's message is never merged (flushOccurrences).
//   - Text: each final, non-voice inbound's text joined with "\n", in arrival
//     order. Pending voice rows are excluded and pushed by their own resolve.
//   - MessageID: latest in the batch (canonical id for the merged block).
//   - Timestamp: earliest (when the burst started).
//   - Sender: from the latest message (most recent author wins; bursts
//     from a single user are the common case).
//   - ReplyTo: from the FIRST message that has one (only one quote-reply
//     attribution per merged block — agent sees the original anchor).
//   - Attachments: concatenated in order — agent sees all media.
//   - Merged: one delivery-only source descriptor per non-voice inbound;
//     attachments carry their source message id on the delivery copy only.
//   - ForwardOrigin: retained at top level only when every source shares it;
//     per-source origins remain available in Merged either way.
//   - OnInbound chain runs ONCE on the merged Inbound, not per-message.
func (w *RouteWorker) flushOccurrences(ctx context.Context, occurrences []inboundOccurrence) {
	// A guest's message always travels alone: merged, their words would arrive
	// under the name of whoever wrote last.
	for len(occurrences) > 0 {
		n := 1
		if w.broker != nil && !w.broker.isFromGuest(occurrences[0].Inbound) {
			for n < len(occurrences) && !w.broker.isFromGuest(occurrences[n].Inbound) {
				n++
			}
		}
		w.flushMessageOccurrences(ctx, occurrences[:n], false, w.resender())
		occurrences = occurrences[n:]
	}
}

// Converted events already passed plugins and must not consume a legacy probe.
// resender names who sends a message again that could not be stored, so that it
// must not go to the session before that; "" when nobody does.
func (w *RouteWorker) flushMessageOccurrences(ctx context.Context, occurrences []inboundOccurrence, convertedEvent bool, resender string) {
	batch := make([]*c3types.Inbound, len(occurrences))
	sources := make(map[*c3types.Inbound]*intake.Source, len(occurrences))
	states := make(map[*c3types.Inbound]intake.AttachmentsState, len(occurrences))
	for i, item := range occurrences {
		batch[i] = item.Inbound
		sources[item.Inbound] = item.source.Clone()
		states[item.Inbound] = item.attachmentsState.Clone()
	}
	defer func() {
		if w.broker != nil {
			s, _ := w.broker.Routes.Holder(w.key)
			if s.negotiated() {
				w.scheduleAttempt(ctx, true)
			} else {
				w.broker.evaluateNotices(w.key, true)
			}
		}
	}()

	defer recoverGoroutine(fmt.Sprintf("worker.flushInbounds chan=%s chat=%d", w.key.Channel, w.key.ChatID))
	if w.broker == nil || len(batch) == 0 {
		return
	}

	type voicePlan struct {
		voices        []c3types.Attachment
		pending       []string
		initialNotice string
	}
	voicePlans := make(map[*c3types.Inbound]voicePlan)
	deliveryBatch := make([]*c3types.Inbound, 0, len(batch))
	for _, in := range batch {
		// Observe every ordinary message at flush time, before voice work can
		// complete out of order. The existing watermark is only a presentation
		// label; it never suppresses recoverable late content.
		w.observeTelegramOrder(in)
		voices := voiceAttachments(in)
		if in.IsEvent() || len(voices) == 0 {
			deliveryBatch = append(deliveryBatch, in)
			continue
		}
		var notices []string
		plan := voicePlan{}
		for _, att := range voices {
			if att.FileID == "" {
				// A scheduler lease cannot be keyed without a file ID. Fail visibly
				// at this trust boundary instead of creating a row that can never
				// leave VoicePending.
				in.Text = appendVoiceMarker(in.Text, sttFailureText(att, "missing_file_id", ""))
				if !containsString(notices, sttFailureNotice) {
					notices = append(notices, sttFailureNotice)
				}
				continue
			}
			in.Text = appendVoiceMarker(in.Text, voicePendingText(att.FileID))
			plan.voices = append(plan.voices, att)
			plan.pending = append(plan.pending, att.FileID)
		}
		plan.initialNotice = strings.Join(notices, "\n")
		voicePlans[in] = plan
		if len(plan.pending) == 0 {
			// Only malformed voice attachments: their terminal failure text is
			// already complete, so they follow ordinary delivery immediately.
			deliveryBatch = append(deliveryBatch, in)
			continue
		}
	}

	// Durable storage: persist EACH message immediately. Voice rows carry honest
	// placeholders plus private per-file pending state; no network operation has
	// run yet. Storage is
	// per-message; the merge below is a delivery-presentation concern only and
	// does not merge stored lines. Append failure = persist failure: do NOT mark
	// the update_id done (markPersisted is only called on success), so the
	// Telegram offset can't pass it and the message is redelivered (loss-free).
	// appended counts the lines this batch ACTUALLY persisted (a successful
	// Append). It is NOT len(batch): dedup-suppressed messages are skipped, and an
	// Append failure does not count. The live push's Covered must equal this count
	// so the Claude delivered-ack Consumes exactly the lines this push added — not
	// len(batch), which would over-consume and eat later backlog (I5).
	deliveryAppended := 0
	// deliveryIDs are the queue-private durable identities of the non-voice lines this
	// batch actually persisted, in append order — the exact set the live push
	// below covers. Channel MessageIDs are not sufficient because an edit reuses
	// one while creating a distinct durable line.
	var deliveryIDs []string
	var deliverySources, unstored []inboundOccurrence
	if w.broker != nil && w.broker.Queue != nil {
		// Rebuild deliveryBatch from messages actually persisted, so that deduped
		// replays are never live-pushed, nor failed appends that come again.
		persistedBatch := make([]*c3types.Inbound, 0, len(deliveryBatch))
		qrk := queueRouteKey(w.key)
		for i, in := range batch {
			// Dedup the at-least-once REPLAY a crash-mid-consume can produce
			// (spec: "dedupe by message_id"). alreadySeen is PURE (it does not
			// record), so a failed Append below never poisons the dedup set (C2).
			//
			// An EDIT is exempt. This dedup is keyed on MessageID alone and exists
			// to suppress a crash-replay of the SAME content; an edited_message
			// reuses the id with DIFFERENT content, so suppressing it skips the
			// Append AND calls markPersisted — acking the update to Telegram, which
			// never redelivers an acked update. That destroyed the user's correction
			// outright. The queue is already built for the resulting state: two
			// pending lines may share one MessageID (internal/queue/store.go
			// RemoveIDs, occurrence-ordinal selection), and the push-coverage map
			// keys a FIFO per id (coveredByPush). Cost of the exemption: a crash
			// between a successful Append and the offset commit re-appends that edit
			// once. A recoverable duplicate, which is the trade this project takes
			// over a destroyed message.
			if w.dedup != nil && !in.Edited && w.dedup.alreadySeen(in.MessageID) {
				log.Printf("dedup chan=%s chat=%d topic=%s msg=%d: already delivered, suppressing replay",
					w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID)
				// C3: the FIRST delivery of this message_id already persisted it and
				// recorded its update_id; this redelivery is a no-op for storage but
				// its source update_id is still in-flight in the tracker (dispatchMessage
				// recorded msgToUpdate before Emit). markPersisted resolves that
				// update_id → MarkDone so the contiguous-prefix offset advances over
				// the redelivery instead of wedging ALL inbound permanently.
				w.noteStored(occurrences[i])
				w.markPersisted(in)
				continue
			}
			plan, hasVoicePlan := voicePlans[in]
			isPendingVoice := hasVoicePlan && len(plan.pending) > 0
			recordID, err := w.broker.Queue.AppendTrackedIntake(qrk, in, sources[in], states[in], plan.pending...)
			w.noteStored(occurrences[i]) // or it failed, which has its own log line
			if err != nil {
				if convertedEvent {
					w.noteEventStorageFailure(err)
					continue
				}
				log.Printf("queue append FAIL chan=%s chat=%d topic=%s msg=%d: %v — resender=%q — %s",
					w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID, err, resender, fallbackSummary(in))
				// C2: do NOT record the id as seen — the Append failed, so a later
				// Telegram redelivery of this same message_id must be allowed to
				// persist (not dedup-suppressed and lost). markPersisted is
				// deliberately NOT called either, so the offset holds and Telegram
				// retains/redelivers (loss-free).
				// Item 1: evict the poll-side dedup entry for this update so the
				// held-offset redelivery genuinely RE-DISPATCHES + retries the
				// Append, instead of spinning as a dedup-skip until the 5-min TTL
				// lapses (or forever, on a permanent failure). markPersistFailed is
				// symmetric with markPersisted: the channel resolves the update_id
				// via its msgToUpdate seam and forgets that update's dedup entry.
				// The offset still holds (markPersisted NOT called) — loss-free.
				w.markPersistFailed(in)
				// Best-effort Telegram notice (spec Error-handling: disk-full =
				// persist failure → log + best-effort Telegram notice). Cooldown'd
				// via the existing fallback tracker so a stuck disk doesn't spam.
				w.notePersistFailure(resender)
				if resender == "" && !isPendingVoice {
					// The live session is this message's only chance.
					persistedBatch = append(persistedBatch, in)
					unstored = append(unstored, occurrence(in, sources[in], states[in]))
				}
				continue
			}
			if persisted, ok := w.queuedRecord(qrk, recordID); ok {
				sources[in] = persisted.Source.Clone()
				states[in] = persisted.AttachmentsState.Clone()
			}
			// The source offset becomes eligible immediately after the durable
			// append, before any scheduler admission or network work.
			w.markPersisted(in)
			// Record as seen ONLY after a successful Append (C2): this is the point
			// at which a future redelivery is a true duplicate worth suppressing.
			if w.dedup != nil {
				w.dedup.record(in.MessageID)
			}
			w.evictIfOverCap(qrk)
			if isPendingVoice {
				echo := w.reserveVoiceReadback()
				if !w.broker.Voice.scheduleAutoIntake(w.key, recordID, *in, plan.voices, plan.initialNotice, echo, sources[in], states[in]) {
					close(echo.mine)
					log.Printf("voice scheduler: admission stopped chan=%s chat=%d topic=%s msg=%d record=%s — durable pending row will recover on restart",
						w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID, recordID)
				}
				continue
			}
			if hasVoicePlan && plan.initialNotice != "" {
				echo := w.reserveVoiceReadback()
				w.enqueueVoiceReadback(ctx, in, "", plan.initialNotice, echo)
			}
			persistedBatch = append(persistedBatch, in)
			deliveryAppended++
			deliveryIDs = append(deliveryIDs, recordID)
			deliverySources = append(deliverySources, occurrence(in, sources[in], states[in]))
		}
		deliveryBatch = persistedBatch
		deliverySources = append(deliverySources, unstored...) // last: deliveryIDs names only the stored ones
	} else if w.broker != nil {
		if convertedEvent {
			w.noteEventStorageFailure(fmt.Errorf("durable queue unavailable"))
			return
		}
		// No durable copy exists: hold the Telegram frontier for replay after
		// restart with a working queue. Clear the staged association but retain
		// poll dedup, so redeliveries stay paced. Live delivery remains best-effort.
		for _, in := range batch {
			w.broker.notifyPersistFrozen(in)
			if plan, ok := voicePlans[in]; ok {
				if len(plan.pending) > 0 {
					echo := w.reserveVoiceReadback()
					if !w.broker.Voice.scheduleAutoIntake(w.key, "", *in, plan.voices, plan.initialNotice, echo, sources[in], states[in]) {
						close(echo.mine)
						log.Printf("voice scheduler: degraded admission stopped chan=%s chat=%d topic=%s msg=%d — no durable row exists",
							w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID)
					}
				} else if plan.initialNotice != "" {
					echo := w.reserveVoiceReadback()
					w.enqueueVoiceReadback(ctx, in, "", plan.initialNotice, echo)
				}
			}
		}
	}

	if convertedEvent {
		return // The deferred scheduler or held notice owns delivery.
	}

	// Pending voice rows are deliberate backlog until their own resolve job. A
	// mixed batch still pushes its non-voice rows immediately, with coverage that
	// names only those rows.
	if len(deliveryBatch) == 0 {
		return
	}
	merged := mergeBatch(deliveryBatch)

	// OnInbound chain on the merged inbound.
	if w.broker.Plugins != nil {
		next := w.broker.Plugins.FireOnInbound(ctx, merged)
		if next == nil {
			return // dropped
		}
		merged = next
	}

	// Covered = lines ACTUALLY appended by this push (I5), not len(batch). When no
	// queue is wired (unit tests) deliveryAppended stays 0 and covEffective
	// normalizes to 1. deliveryIDs names those same lines so the ack removes them
	// by identity; pending voice rows are excluded from both.
	if w.broker.Queue == nil {
		for _, in := range deliveryBatch {
			deliverySources = append(deliverySources, occurrence(in, sources[in], states[in]))
		}
	}
	w.forwardOccurrences(ctx, merged, deliverySources, deliveryAppended, deliveryIDs, true)
}

// enqueueVoiceReadback preserves the existing off-critical-path FIFO chain, but
// its trigger is now the terminal enrichment resolve rather than inline STT.
// Readback remains additive and non-fatal: it can never affect durable text,
// delivery, or source-offset progress.
func (w *RouteWorker) reserveVoiceReadback() voiceEchoReservation {
	echo := voiceEchoReservation{prev: w.prevEchoDone, mine: make(chan struct{})}
	w.prevEchoDone = echo.mine
	return echo
}

func (w *RouteWorker) enqueueVoiceReadback(ctx context.Context, in *c3types.Inbound, transcript, failNotice string, echo voiceEchoReservation) {
	if in == nil || (transcript == "" && failNotice == "") {
		if echo.mine != nil {
			close(echo.mine)
		}
		return
	}
	if echo.mine == nil {
		echo = w.reserveVoiceReadback()
	}
	inCopy := *in
	if in.Channel == "telegram" {
		w.broker.notices.mu.Lock()
		isStarting := w.broker.updateNoticeLocked(w.key, false)
		w.broker.notices.routes[w.key].readbacks++
		if isStarting {
			go w.broker.sendRenderNotice(w.key)
		}
		w.broker.notices.mu.Unlock()
	}
	go func() {
		if inCopy.Channel == "telegram" {
			defer func() {
				w.broker.notices.mu.Lock()
				w.broker.notices.routes[w.key].readbacks--
				w.broker.notices.mu.Unlock()
			}()
		}

		defer close(echo.mine)
		defer recoverGoroutine("echoReadback")
		select {
		case <-echo.prev:
		case <-ctx.Done():
			return
		}
		w.echoReadback(&inCopy, transcript, failNotice)
	}()
}

// sttFailureText renders the agent-facing STT-failure recovery message. It is
// self-documenting: the agent learns how to fetch the audio
// (download_attachment), that it can retry transcription (retranscribe), and,
// only when a retained local copy exists (cachedPath), that the audio is saved
// and the user does not need to resend. Without one it says so: recovery needs
// a fresh fetch. Includes file_id, mime, and duration when known. See
// broker.log (LogPath) for the provider traceback.
//
// It names the attachment it is ABOUT, not Attachments[0]: a rich message can
// put a photo first and the voice second, and quoting the photo's file_id would
// send the agent to download the wrong thing (Codex review 2, finding 2).
func sttFailureText(att c3types.Attachment, reason, cachedPath string) string {
	fileID, mime, dur := att.FileID, att.MIME, ""
	if mime == "" {
		mime = "audio"
	}
	dur = "duration unknown"
	// P2-5: name the retained copy so recovery is a no-brainer —
	// download_attachment and retranscribe both reuse it with no re-download.
	saved := " No local copy of the audio was kept, so recovery needs a fresh fetch from the channel."
	if cachedPath != "" {
		saved = fmt.Sprintf(" The audio is saved and recoverable — the user does not need to resend. It is cached locally at %s — download_attachment and retranscribe reuse it instantly (no re-download).", cachedPath)
	}
	return fmt.Sprintf(sttFailureOpening+" %s]%s Call download_attachment with file_id=%q (%s, %s) to retrieve it, or retranscribe with the same file_id to re-run transcription. Try retranscribe ONCE; if it still fails, ask the sender to resend or type it out — do not retry repeatedly. Provider traceback: %s",
		reason, saved, fileID, mime, dur, LogPath())
}

// sttFailureReason extracts the failure reason to surface in sttFailureText. An
// empty transcript (no STT plugin, or a timeout) means STT never produced a
// marker, so the reason is "no_transcript". Otherwise the transcript is the
// builtin's "[STT FAILED: <reason> — see <path>]" marker (see
// stt.sttFailureMarker) and we parse the <reason> token out of it: the text
// between "[STT FAILED: " and the following " — " (or the closing "]" if the
// hint is absent). If parsing yields nothing usable, fall back to "stt_failed".
// Dependency-free (strings only) to keep worker.go free of the stt import.
func sttFailureReason(transcript string) string {
	if transcript == "" {
		return "no_transcript"
	}
	const prefix = "[STT FAILED: "
	rest, ok := strings.CutPrefix(transcript, prefix)
	if !ok {
		return "stt_failed"
	}
	// Cut at the log-hint separator first, then the closing bracket, so a marker
	// with or without the "(see <path>)" hint both parse to the bare reason.
	if i := strings.Index(rest, " — "); i >= 0 {
		rest = rest[:i]
	} else if i := strings.IndexByte(rest, ']'); i >= 0 {
		rest = rest[:i]
	}
	rest = strings.TrimSpace(rest)
	if rest == "" {
		return "stt_failed"
	}
	return rest
}

// isSTTFailureMarker reports whether a transcript is the STT builtin's failure
// marker ("[STT FAILED: <reason> — see <path>]", see stt.sttFailureMarker)
// rather than a real transcript. A marker (or the empty string) means STT did
// not produce text, so the readback echoes a human notice instead of a
// transcript. Kept as a local predicate so worker.go needs no import of the stt
// builtin (which would be a plugin→broker import cycle).
func isSTTFailureMarker(transcript string) bool {
	return strings.HasPrefix(transcript, "[STT FAILED:")
}

// echoReadback sends the voice-transcript readback back to the SOURCE chat — the
// move of Python's send_transcript_to_telegram / notify_transcription_failed
// into Go, reusing the channel's own reliable senders. It is ADDITIVE and
// strictly NON-FATAL: a SEND can never affect inbound delivery, persistence, or
// loss-freedom, so every error here only logs.
//
//   - On a REAL transcript (non-empty, not a marker): resolve the channel and,
//     IF it implements the OPTIONAL readbacker interface (only Telegram does
//     today), render the frozen readback via SendReadback. A channel without it
//     is skipped silently — other channels need no changes.
//   - On an STT FAILURE (empty transcript or a "[STT FAILED:" marker): send a
//     short human-facing notice via the channel's normal SendReply (this
//     replaces Python's notify_transcription_failed). Once per failed voice
//     inbound, best-effort.
//
// failNotice, when non-empty, REPLACES the generic failure wording. The voice
// size gate uses it to tell the sender the one true thing about an over-limit
// note — its size, the ceiling, and that resending in parts is the only fix —
// instead of "try again", which cannot work (voicegate.go).
func (w *RouteWorker) echoReadback(in *c3types.Inbound, transcript, failNotice string) {
	if w.broker == nil {
		return
	}
	ch, err := w.broker.Channel(in.Channel)
	if err != nil {
		// Channel not resolvable (unit tests / non-telegram route): nothing to
		// echo to. Skip silently — the agent surface (in.Text) is already set.
		return
	}
	heldCount := 0
	if in.Channel == "telegram" && w.broker.Queue != nil && !w.broker.isGuestChat(w.key) {
		rows, countErr := w.broker.noticeSnapshot(w.key)
		if countErr != nil {
			log.Printf("readback held count failed route=%s: %v", routeKeyStr(w.key), countErr)
		} else if len(rows) > 0 {
			heldCount = len(rows)
		}
	}
	var reservation time.Time
	if heldCount > 0 && w.broker.HeldNotices != nil {
		reservation = w.broker.HeldNotices.reserveHeld(w.key)
	}
	hasSent := false
	defer func() {
		if !hasSent && w.broker.HeldNotices != nil {
			w.broker.HeldNotices.cancelHeld(w.key, reservation)
		}
	}()
	heldSuffix := ""
	if heldCount > 0 {
		heldSuffix = fmt.Sprintf("\n📨 %d held in queue.", heldCount)
	}
	// Failure notice and transcript readback are INDEPENDENT, not either/or. One
	// message can carry several voice attachments (a rich message decodes its
	// blocks in order), so one can transcribe while another fails — and the human
	// must hear about both. Every failed attachment contributes its notice at the
	// call site, so this no longer infers one from an empty transcript: what to
	// say is decided where the failures are known, not here. With a single voice
	// note exactly one of these fires, which is the behavior this has always had.
	if failNotice != "" {
		if serr := sendVoiceNotice(ch, in, failureStatus(failNotice), failNotice, heldSuffix); serr != nil {
			log.Printf("readback notice chan=%s chat=%d topic=%s msg=%d: send failed (non-fatal): %v",
				w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID, serr)
		} else {
			hasSent = true
		}
	}
	if transcript == "" || isSTTFailureMarker(transcript) {
		return
	}
	// Echo the transcript via the channel's optional readback renderer. Other
	// channels simply don't implement it and are skipped.
	rb, ok := ch.(channel.ReadbackSender)
	if !ok {
		return
	}
	if id, name := guestOf(w.broker.Mappings(), in.Sender); id != "" {
		transcript = "[" + c3types.GuestLabel(name) + "] " + transcript // the post is the bot's, and somebody may quote it
	}
	args := c3types.ReadbackArgs{
		ChatID: in.ChatID, ReplyTo: &in.MessageID, TopicID: in.TopicID, Transcript: c3types.WithTestInjectionMarker(in, transcript),
	}
	var sendErr error
	if heldSender, ok := ch.(channel.HeldReadbackSender); ok && in.Channel == "telegram" {
		_, sendErr = heldSender.SendReadbackWithHeld(args, heldCount)
	} else {
		_, sendErr = rb.SendReadback(args)
	}
	hasSent = hasSent || sendErr == nil
	if serr := sendErr; serr != nil {
		log.Printf("readback chan=%s chat=%d topic=%s msg=%d: SendReadback failed (non-fatal): %v",
			w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID, serr)
	}
}

// sendVoiceNotice tells the sender C3's notice about voice note in: on the
// note itself where the channel shows its status there (never through
// SendReply, which the session's replies take), else as a reply quoting it.
func sendVoiceNotice(ch channel.Channel, in *c3types.Inbound, status, notice, suffix string) error {
	if statusSender, ok := ch.(channel.VoiceStatusSender); ok {
		return statusSender.SendVoiceStatus(c3types.VoiceStatusArgs{
			ChatID: in.ChatID, TopicID: in.TopicID, MessageID: in.MessageID, Status: status, Text: notice,
		})
	}
	_, err := ch.SendReply(c3types.ReplyArgs{
		Channel: in.Channel, ChatID: in.ChatID, TopicID: in.TopicID, ReplyTo: &in.MessageID,
		Text: c3types.WithTestInjectionMarker(in, notice) + suffix,
	})
	return err
}

// failureStatus is the status a final voice notice reports.
func failureStatus(notice string) string {
	if notice == c3types.VoiceNoSpeechNotice {
		return c3types.VoiceStatusNoSpeech
	}
	return c3types.VoiceStatusFailed
}

// flushEvent forwards a single synthesized channel EVENT (poll_result /
// reaction / callback) through delivery. Render-incapable holders receive a
// durable text description instead of a direct push. CB-1: events are NEVER
// debounce-merged with text and NEVER run through the voice/STT substitution —
// they are delivered intact and on their own. The OnInbound plugin chain still
// runs (so a plugin can observe/drop an event), but the per-inbound STT loop in
// flushInbounds is skipped entirely. An event whose chain returns nil is
// dropped, matching the message path.
func (w *RouteWorker) flushEvent(ctx context.Context, ev *c3types.Inbound) {
	defer recoverGoroutine(fmt.Sprintf("worker.flushEvent chan=%s chat=%d", w.key.Channel, w.key.ChatID))
	if w.broker == nil || ev == nil {
		return
	}
	// Ask round-trip resolution (Phase 1): an inline-keyboard callback whose data
	// is "ask:<askID>:<idx>" resolves a registered blocking ask — resolveAsk pushes
	// the chosen option to the holder as an OpAskResult and clears the keyboard. On
	// a match we SUPPRESS the generic event entirely (the tap was the answer, not a
	// fresh <channel> event, and plugins should not observe it). A tap for an
	// unknown/already-resolved ask returns false and falls through to the normal
	// event path; the channel already auto-acked it either way.
	if ev.Kind == c3types.InboundCallback && ev.Event != nil && ev.Event.Callback != nil {
		cb := ev.Event.Callback
		if strings.HasPrefix(cb.Data, askCallbackPrefix) {
			if w.broker.resolveAsk(w.key, cb) || w.broker.prompts.draining.Load() {
				return
			}
		}
		// Permission relay (Phase 1): a "perm:<verb>:<id>" callback resolves a
		// relayed permission prompt — resolvePerm pushes an OpPermissionVerdict to
		// the holder and clears the keyboard, gated to the operator. A "perm:" tap is
		// C3-internal — it is NEVER a meaningful generic event. Neither is "ask:":
		// this comment used to say an agent-rendered reply button could legitimately
		// reuse that prefix, and as of the outbound reservation in dispatch.go it
		// cannot — both prefixes are refused at the point a button is authored. So always
		// SUPPRESS it, whether or not it resolved: a non-operator / unknown / expired /
		// route-mismatched tap must not be surfaced as a raw callback event into the
		// session (it's already auto-acked by the channel regardless).
		// Auto-mode approval cards, the owner's cards and /t3's: same rule.
		if strings.HasPrefix(cb.Data, ownerCardPrefix) {
			w.broker.resolveOwnerCard(w.key, cb)
			return
		}
		if strings.HasPrefix(cb.Data, t3CardPrefix) {
			w.broker.resolveT3Card(w.key, cb)
			return
		}
		if strings.HasPrefix(cb.Data, autoCallbackPrefix) {
			w.broker.resolveAutoTap(w.key, cb)
			return
		}
		if strings.HasPrefix(cb.Data, permCallbackPrefix) {
			w.broker.resolvePerm(w.key, cb)
			return
		}
	}
	if ev.Kind == c3types.InboundPollResult && ev.Event != nil && ev.Event.PollResult != nil && w.broker.canGuestsVote(w.key) {
		ev.Event.PollResult.Question += guestsVotedNote
	}
	if w.broker.Plugins != nil {
		next := w.broker.Plugins.FireOnInbound(ctx, ev)
		if next == nil {
			return // dropped by a plugin
		}
		ev = next
	}
	w.forwardOrFallback(ctx, ev, 0)
}

// mergeBatch collapses a batch of inbounds into one. See flushInbounds for
// the merge rules. Single-element batches return the element unchanged.
//
// CB-1 invariant: this is only ever called with ORDINARY message inbounds. The
// run loop diverts every Kind != "" event to flushEvent before it can reach a
// debounce batch, so an event never lands here. As defense-in-depth, if an
// event ever does appear in a multi-element batch it is carried through verbatim
// (its Kind/Event preserved) rather than silently text-spliced — see the
// per-element copy below. The single-element fast path already returns the
// element unchanged, preserving Kind/Event for the (event-alone) case.
func mergeBatch(batch []*c3types.Inbound) *c3types.Inbound {
	if len(batch) == 1 {
		return batch[0]
	}
	last := batch[len(batch)-1]
	out := &c3types.Inbound{
		TestInjected: last.TestInjected,
		Channel:      last.Channel,
		ChatID:       last.ChatID,
		TopicID:      last.TopicID,
		MessageID:    last.MessageID,
		Sender:       last.Sender,
		Timestamp:    batch[0].Timestamp,
		// Carry the latest event metadata through so a stray event in a batch is
		// not silently dropped. In normal operation the run loop guarantees no
		// event reaches mergeBatch (events flush alone via flushEvent).
		Kind:  last.Kind,
		Event: last.Event,
	}
	if batch[0].ForwardOrigin != nil {
		origin := *batch[0].ForwardOrigin
		out.ForwardOrigin = &origin
	}
	var texts []string
	for _, in := range batch {
		out.Merged = append(out.Merged, c3types.MergedSource{
			MessageID:     in.MessageID,
			Sender:        in.Sender,
			Text:          in.Text,
			ForwardOrigin: in.ForwardOrigin,
		})
		if in.Text != "" {
			texts = append(texts, in.Text)
		}
		for _, attachment := range in.Attachments {
			attachment.SourceMessageID = in.MessageID
			out.Attachments = append(out.Attachments, attachment)
		}
		if out.ReplyTo == nil && in.ReplyTo != nil {
			out.ReplyTo = in.ReplyTo
		}
		if out.ForwardOrigin != nil && (in.ForwardOrigin == nil ||
			*out.ForwardOrigin != *in.ForwardOrigin) {
			out.ForwardOrigin = nil
		}
	}
	out.Text = strings.Join(texts, "\n")
	return out
}

// forwardOrFallback is the post-pipeline delivery: claimed stub or
// cooldown-fallback reply.
//
// Logging policy (DEBUGGING.md):
//   - Successful delivery to an adapter → one terse line, NO content.
//   - Any failure path where the CLI never saw the message → log line
//     INCLUDES content (sender, text [200-char cap], attachment summary).
//     This is the explicit "don't lose undelivered content" rule from
//     2026-05-09: "I don't want you to lose the content without
//     delivering it anywhere".
//
// "Failure paths" here means anything that ends without a `delivered` line:
// holder-conn-bad, write-error, fallback-cooldown-drop, fallback-send-fail,
// AND fallback-sent (the user's message was bounced back to Telegram with a
// boilerplate; no CLI processed it).
// forwardOrFallback is the covered-count-only form, kept for events and tests
// that do not know WHICH stored lines the push covered. A positive-count ack for
// this form fails toward keeping the queue because it has no identity record;
// production text inbound goes through flushInbounds, which knows the ids and
// calls forwardOrFallbackCovering.
func (w *RouteWorker) forwardOrFallback(ctx context.Context, in *c3types.Inbound, covered int) {
	w.forwardOrFallbackCovering(ctx, in, []*c3types.Inbound{in}, covered, nil, false)
}

// forwardOccurrences additionally records which durable queue lines this
// push covered, so the delivered-ack removes exactly those lines rather than
// dropping `covered` lines off the queue head. sources is the discrete source
// batch behind the presentation inbound; pending-ack recovery and the no-claim
// append fallback persist those rows, never the merged presentation. See
// RouteWorker.coveredByPush.
//
// idsKnown says the caller enumerated the appended lines exactly, so
// len(coveredIDs) — including ZERO — is authoritative for this push.
func (w *RouteWorker) forwardOccurrences(ctx context.Context, in *c3types.Inbound, sources []inboundOccurrence, covered int, coveredIDs []string, idsKnown bool) {
	if in != nil && !in.IsEvent() && in.Channel == channel.BoardChannelName && w.broker.Mappings().BoardTelegramMirrorEnabled() {
		// Mirror only newly persisted discrete occurrences (skipping deduped
		// replays, failed-append retries, untrusted from_page acts, and
		// duplicate crop re-sends on transcript revisions).
		if !(w.broker.Queue != nil && idsKnown && len(coveredIDs) == 0) {
			if len(sources) > 0 {
				for _, occ := range sources {
					if occ.Inbound == nil || occ.Inbound.IsEvent() || (occ.source != nil && occ.source.FromPage) {
						continue
					}
					w.broker.mirrorBoardInboundToTelegram(w.key, occ.Inbound, !isBoardTranscriptRevision(occ.Inbound))
				}
			} else {
				w.broker.mirrorBoardInboundToTelegram(w.key, in, !isBoardTranscriptRevision(in))
			}
		}
	}
	defer func() {
		if !in.IsEvent() {
			w.broker.evaluateNotices(w.key, true)
		}
	}()
	if in.IsEvent() && w.eventDispatchTestHook != nil {
		w.eventDispatchTestHook("before_holder")
	}
	holder, claimed := w.broker.Routes.Holder(w.key)
	waitReason := "no session holds this topic" // "" once a line has said it
	if w.broker.prompts.draining.Load() {
		holder, claimed = nil, false
		waitReason = "C3 is about to restart"
	}
	if holder.negotiated() && !in.IsEvent() {
		w.scheduleAttempt(ctx, true)
		if len(coveredIDs) > 0 {
			w.logAttemptWait(holder, in.MessageID, coveredIDs[len(coveredIDs)-1])
		}
		return
	}

	// Liveness sweep: if the holder's PID is dead (e.g. Claude Code killed
	// the adapter as part of /mcp reconnect, or the user quit the CLI),
	// the claim is stale. Release it and fall through to fallback. Without
	// this, every inbound for a dead-holder claim ends with a "holder.Conn
	// is not *ipc.Conn" log line and silently never reaches anywhere
	// (including no Telegram fallback). This is the 2026-05-14 regression
	// the maintainer hit immediately after /mcp reconnect.
	if claimed && !holder.IsAlive() {
		log.Printf("deliver STALE chan=%s chat=%d topic=%s msg=%d: holder cli=%s pid=%d is dead, releasing claim",
			w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID,
			holder.CLI, holder.PID)
		w.broker.Routes.Release(w.key, holder.ConnID)
		// Restore any earlier unconfirmed deliveries from this dead holder.
		w.flushPendingAckFor(holder, "The session exited")
		waitReason = ""
		claimed = false
		holder = nil
	}

	if claimed && in.IsEvent() && !eventPushRenders(holder) && w.convertEvent(ctx, in) {
		return
	}

	// Render-incapable holder (forked-session blackhole fix): the holder is a
	// live, claimed session whose HOST silently drops channel push notifications
	// (a Claude Code session launched without the development-channels flag —
	// typically a --fork-session background job; reported at hello via
	// CannotRenderChannels). Its adapter would ACK the push as delivered, but the
	// frame is discarded before rendering, so a "delivered" inbound VANISHES.
	// Treat it exactly like the alive-but-disconnected BOUNCE below: never push
	// (and thus never mark delivered) — fall through to the durable queue +
	// held-notice, recoverable via fetch_queue (an MCP tool-result, which DOES
	// render) and visible to the human as the held count. Do NOT release the
	// claim: the session legitimately holds the route for OUTBOUND (reply/tools
	// still work). Dispatch converts events before reaching this path when
	// their holder cannot render a direct push.
	if claimed && !in.IsEvent() && !holder.tryRenderPush() {
		log.Printf("deliver HELD chan=%s chat=%d topic=%s msg=%d: holder cli=%s pid=%d cannot render channel push — queuing for fetch_queue — kind=%s len=%d",
			w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID,
			holder.CLI, holder.PID, messageKind(in), len(in.Text))
		waitReason = ""
		claimed = false
		holder = nil
	}

	// Holder is alive (kill -0 succeeded) but its conn is nil — the adapter
	// is between reconnects (D2 / adapter-ipc-1). Previously this DROPPED the
	// inbound silently ("alive but disconnected"); a message sent during the
	// adapter's reconnect window was lost forever, with nothing to replay it.
	// Instead, treat an unreachable-but-alive holder like "no live CLI" and
	// fall through to the SAME Telegram fallback the STALE branch uses, so the
	// user is told to resend rather than left wondering where their message
	// went. We do NOT release the claim — the holder is still alive and will
	// rebind its conn on reconnect; only THIS inbound bounces.
	// Snapshot the holder's conn ONCE under its lock (ConnValue is race-safe vs
	// the handler goroutine's MarkDisconnected/Reattach), and use that one value
	// for both the bounce-check and the delivery — a second raw read could race
	// to a different value mid-delivery.
	var holderConn *ipc.Conn
	if claimed {
		holderConn, _ = holder.ConnValue().(*ipc.Conn)
		if holderConn == nil {
			if in.IsEvent() && w.convertEvent(ctx, in) {
				return
			}
			log.Printf("deliver BOUNCE chan=%s chat=%d topic=%s msg=%d: holder cli=%s pid=%d alive but disconnected — falling back so user can resend — kind=%s len=%d",
				w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID,
				holder.CLI, holder.PID, messageKind(in), len(in.Text))
			waitReason = ""
			claimed = false
			holder = nil
		}
	}

	if claimed {
		conn := holderConn
		// Stamp the covered-line count + remaining backlog onto the live push so
		// (a) the OpInboundDelivered ack can Consume exactly the lines this push
		// covered (a merged batch covers N stored lines, not 1) and (b) the Claude
		// adapter can append the recovery nudge. The covered lines are STILL queued
		// at push time (only Consumed on the ack), so subtract covered from the
		// route's pending count → a fully-caught-up live session shows Pending:0.
		//
		// C1: a synthesized EVENT (poll_result / reaction / callback) is NEVER
		// queued, so it covers ZERO stored lines. Forcing Covered=0 here is
		// defense-in-depth alongside the adapter's IsEvent() ack-guard: even an
		// older adapter that acked an event push would Consume 0 (handleConsume
		// skips Count<=0), so a live event can never over-consume real backlog.
		covered := covEffective(covered) // >=1
		if idsKnown {
			// The caller enumerated exactly which lines it appended, so that count
			// is authoritative — including ZERO. A batch whose messages were all
			// dedup-suppressed, or whose every Append failed, stored nothing and
			// therefore covers nothing; covEffective's 0→1 normalisation exists
			// only for callers with no queue wired (unit tests), and applying it
			// here would make the ack consume an unrelated queued line that this
			// push never delivered. (v0.1.0 release audit, 2026-07-25.)
			covered = len(coveredIDs)
		}
		if in.IsEvent() {
			covered = 0
		}
		pending := 0
		if w.broker != nil && w.broker.Queue != nil {
			if n, _ := w.broker.Queue.Pending(queueRouteKey(w.key)); n > covered {
				pending = n - covered // covered lines are still queued until acked
			}
		}
		// Does this push cover durable lines whose ack must consume them?
		tracked := !in.IsEvent() && covered > 0 && len(coveredIDs) > 0
		deliveryToken := ""
		if tracked {
			deliveryToken = w.broker.mintDeliveryToken()
		}
		// Record the ROUTE on the pushed SESSION *before* the frame goes out. The
		// delivered-ack carries no route (handleInboundDelivered resolves it from
		// here), and the adapter can ack the instant the frame lands — on the
		// connection's own goroutine, which is NOT serialized behind this worker.
		// Recording after the write therefore lets a fast ack find nothing;
		// TestFlushInbounds_MixedBatchCoveredCountsActualAppends catches exactly
		// that. coveredByPush below is immune because its reader (handleConsume) is
		// a job queued onto THIS worker; stub-side state has no such protection.
		//
		// A record orphaned by a FAILED write is harmless: the identity record
		// below is made only on success, so such an ack resolves to the route and
		// then hits handleConsume's "covered identity unavailable" skip.
		if tracked {
			w.shadowPush(deliveryToken, holder, coveredIDs)
			holder.RecordPushRoute(in.MessageID, deliveryToken, w.key)
		}
		if in.IsEvent() && w.eventDispatchTestHook != nil {
			w.eventDispatchTestHook("before_write")
		}
		if in.IsEvent() && !eventPushRenders(holder) && w.convertEvent(ctx, in) {
			return
		}
		sentAt := time.Now() // before the write: the session may answer at once
		err := conn.WriteJSON(ipc.InboundMsg{
			Op: ipc.OpInbound, Inbound: w.broker.markGuest(*in), Covered: covered, Pending: pending,
			DeliveryToken: deliveryToken, RecordIDs: coveredIDs,
		})
		// Failed writes and downgrades can lose the direct event. Prefer a
		// possible duplicate (direct render plus durable copy) to losing it.
		if in.IsEvent() && (err != nil || !eventPushRenders(holder)) && w.convertEvent(ctx, in) {
			log.Printf("event converted chan=%s topic=%s kind=%s reason=write_failed_or_capability_changed err=%v", w.key.Channel, TopicKeyStr(w.key), in.Kind, err)
			return
		}
		if err != nil {
			w.broker.attempts.write(deliveryToken, w.key, err, time.Now())
			if w.broker.Queue == nil {
				log.Printf("deliver FAIL chan=%s chat=%d topic=%s msg=%d to cli=%s pid=%d: %v — %s, nothing stored — %s",
					w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID,
					holder.CLI, holder.PID, err, degradedHoldLogPhrase, fallbackSummary(in))
				// The source update stays at Telegram without a local durable
				// copy. Explain replay on the same route, cooldown-gated like
				// the no-claim degraded path.
				if _, chErr := w.broker.Channel(in.Channel); chErr == nil &&
					(w.broker.Fallbacks == nil || w.broker.Fallbacks.ShouldSend(w.key)) {
					if _, sendErr := w.broker.sendNotice(c3types.ReplyArgs{
						Channel: in.Channel, ChatID: in.ChatID, TopicID: in.TopicID,
						Text: heldDegradedText(),
					}); sendErr != nil {
						log.Printf("deliver degraded-warning FAIL chan=%s chat=%d topic=%s msg=%d: %v",
							w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID, sendErr)
					}
				}
			} else {
				log.Printf("deliver FAIL chan=%s chat=%d topic=%s msg=%d to cli=%s pid=%d: %v — %s",
					w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID,
					holder.CLI, holder.PID, err, fallbackSummary(in))
			}
			return
		}
		w.broker.attempts.write(deliveryToken, w.key, nil, time.Now())
		// Record the exact lines this push covered so the delivered-ack removes
		// THOSE lines, not the queue head (see RouteWorker.coveredByPush). Only
		// meaningful for a non-event push that actually covered stored lines and
		// whose caller knew their ids; otherwise the ack leaves the queue intact.
		if tracked {
			w.recordCoveredByPush(in.MessageID, deliveryToken, coveredIDs)
		}
		// Live delivery: the message stays queued until the adapter sends
		// OpInboundDelivered{ok:true}, which Consumes it (queue dispatch task).
		// This keeps an un-acked push recoverable as backlog (recovery nudge).
		log.Printf("delivered chan=%s chat=%d topic=%s msg=%d to cli=%s pid=%d conn=%d",
			w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID,
			holder.CLI, holder.PID, holder.ConnID)
		// Typing relay (P5): an inbound was just delivered to the claimed
		// holder, so the agent is about to work this turn. Arm the typing
		// ticker — but ONLY if this holder has already replied at least once
		// (the deterministic per-route reply gate; see Stub.HasReplied) and
		// the channel supports typing. armTyping enforces both gates.
		w.armTyping(holder)
		// Track discrete sources until this delivery token is confirmed, so holder
		// death can restore them. Events are never queued or recovery-tracked.
		if !in.IsEvent() && len(sources) > 0 {
			w.trackPendingOccurrencesFor(holder, sentAt, sources, coveredIDs...)
		}
		return
	}
	// A synthesized channel EVENT (poll_result / reaction / callback) is NOT a
	// human message awaiting a reply, so it must never be bounced back as the
	// "no CLI attached" fallback boilerplate. A late timed/auto-close poll can
	// fire after the session detaches; on an unclaimed route we drop it with a
	// metadata-only log instead of spamming the chat. (A CLAIMED route still
	// receives the event unchanged — handled in the claimed branch above.)
	if in.IsEvent() {
		log.Printf("drop chan=%s chat=%d topic=%s msg=%d: no claim, event not bounced as fallback (kind=%s)",
			w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID, in.Kind)
		return
	}
	// Append-if-absent: the normal path already appended these source messages
	// (and their MessageIDs are recorded in w.dedup) in flushInbounds. A direct-
	// call/test path (or any future caller that reaches forwardOrFallback without
	// flushInbounds) has NOT — so append each source here, gated by the SAME dedup
	// set so the normal path does not double-store (flushInbounds already recorded
	// each id, so alreadySeen returns true here and we skip). We use the
	// alreadySeen/record split (C2) so a failed Append never poisons the dedup set:
	// only record on a successful Append. This keeps the running count below
	// accurate for the messages the user just sent. Events are never queued.
	if w.broker.Queue != nil {
		// A caller that supplies at least one exact record identity has already
		// persisted this delivery. That proof also works for MessageID=0, which
		// the replay deduper intentionally cannot identify.
		alreadyPersisted := idsKnown && len(coveredIDs) > 0
		if !alreadyPersisted {
			for _, source := range sources {
				if source.Inbound == nil || source.IsEvent() || (w.dedup != nil && w.dedup.alreadySeen(source.MessageID)) {
					continue
				}
				if _, err := w.broker.Queue.AppendTrackedIntake(queueRouteKey(w.key), source.Inbound, source.source, source.attachmentsState); err != nil {
					w.markPersistFailed(source.Inbound)
					w.notePersistFailure(w.resender())
					waitReason = "" // it isn't queued
				} else {
					w.markPersisted(source.Inbound)
					if w.dedup != nil {
						w.dedup.record(source.MessageID)
					}
				}
			}
		}
	}
	// Ordinary Held is evaluated only after the delivery path has finished.
	if w.broker.Queue != nil {
		if waitReason != "" {
			w.logWait(in.MessageID, waitReason)
		}
		return
	}
	// Degraded mode keeps its exceptional warning and five-minute cooldown.
	if _, err := w.broker.Channel(in.Channel); err == nil &&
		(w.broker.Fallbacks == nil || w.broker.Fallbacks.ShouldSend(w.key)) {
		_, err = w.broker.sendNotice(c3types.ReplyArgs{Channel: in.Channel, ChatID: in.ChatID, TopicID: in.TopicID, Text: heldDegradedText()})
		if err != nil {
			log.Printf("hold degraded notice failed: %v", err)
		}
	}
	log.Printf("hold chan=%s chat=%d topic=%s msg=%d: %s, nothing stored — %s", w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID, degradedHoldLogPhrase, fallbackSummary(in))

}

func (w *RouteWorker) logWait(messageID int64, reason string) {
	log.Printf("queued chan=%s chat=%d topic=%s msg=%d: %s", w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), messageID, reason)
}

// logAttemptWait says why the row the scheduler was just asked about isn't on
// its way to the session.
func (w *RouteWorker) logAttemptWait(holder *Stub, messageID int64, recordID string) {
	reason := "the session hasn't confirmed an earlier message yet"
	if a := w.liveAttempt(); a == nil {
		if reason = holder.RenderRouteFor(w.key).Reason; reason == "" {
			reason = "the session isn't ready for it yet"
		}
	} else if slices.Contains(memberIDs(a.Members), recordID) {
		return
	}
	w.logWait(messageID, reason)
}

// messageKind names what a message holds, for a log line without its content.
func messageKind(in *c3types.Inbound) string {
	if len(in.Attachments) == 0 {
		return "text"
	}
	kinds := make([]string, len(in.Attachments))
	for i, att := range in.Attachments {
		kinds[i] = att.Kind
	}
	return strings.Join(kinds, ",")
}

// fallbackSummary returns a one-liner of message content for use in
// failure-path log lines. Content is truncated (text 200 chars) and
// quote-escaped. ONLY call this on paths where the message was NOT
// delivered to a CLI — successful delivery never logs content.
func fallbackSummary(in *c3types.Inbound) string {
	var parts []string
	switch {
	case in.Sender.Username != "" && in.Sender.UserID != 0:
		parts = append(parts, fmt.Sprintf("from=@%s(uid=%d)", in.Sender.Username, in.Sender.UserID))
	case in.Sender.Username != "":
		parts = append(parts, fmt.Sprintf("from=@%s", in.Sender.Username))
	case in.Sender.UserID != 0:
		parts = append(parts, fmt.Sprintf("from=uid=%d", in.Sender.UserID))
	}
	if in.Text != "" {
		text := in.Text
		const maxText = 200
		if len(text) > maxText {
			text = text[:maxText] + "…"
		}
		parts = append(parts, fmt.Sprintf("text=%q", text))
	}
	if in.ReplyTo != nil {
		parts = append(parts, fmt.Sprintf("reply_to=%d", in.ReplyTo.MessageID))
	}
	for _, att := range in.Attachments {
		parts = append(parts, fmt.Sprintf("attach=%s/%d", att.Kind, att.Size))
	}
	if len(parts) == 0 {
		return "(no content)"
	}
	return strings.Join(parts, " ")
}

// covEffective normalizes a covered-line count to >=1 (a live push always covers
// at least the one merged message; 0/negative comes from the event path or a
// direct test call and is treated as a single line).
func covEffective(n int) int {
	if n < 1 {
		return 1
	}
	return n
}

// markPersisted notifies the broker that an inbound's source update_id is now
// durably stored, so the persisted-offset tracker may advance over it. The
// broker holds the channel-side tracker via a registered callback (set when the
// telegram channel starts); a nil callback (unit tests, non-telegram) is a no-op.
func (w *RouteWorker) markPersisted(in *c3types.Inbound) {
	if w.broker == nil {
		return
	}
	w.broker.notifyPersisted(in)
}

// markPersistFailed notifies the broker that an inbound's durable Append FAILED,
// so the telegram channel can evict that update's poll-side dedup entry and let
// the Telegram redelivery genuinely retry (item 1). Symmetric with markPersisted
// but for the failure edge: the offset is NOT advanced (markPersisted is
// deliberately not called), so Telegram retains + redelivers the update
// (loss-free). A nil callback (unit tests / non-telegram) is a no-op.
func (w *RouteWorker) markPersistFailed(in *c3types.Inbound) {
	if w.broker == nil {
		return
	}
	w.broker.notifyPersistFailed(in)
}

// notePersistFailure sends ONE best-effort, cooldown'd Telegram notice when a
// durable Append fails (spec Error-handling: "Disk full on append: treat as
// persist failure → do not advance offset → Telegram retains → log + (best-
// effort) Telegram notice"). A message that comes again is safe with its source,
// and the notice only says why it seems stuck. The web chat and boards don't send
// it again: at best a live session has it.
// Reuses the existing fallback cooldown so a stuck disk does not spam the topic.
func (w *RouteWorker) notePersistFailure(resender string) {
	if resender == "" {
		w.noteStorageFailure("⚠️ Could not persist a received message (storage error). If the session doesn't answer it, send it again. Check the broker host's disk.")
		return
	}
	w.noteStorageFailure("⚠️ Could not persist a received message (storage error) — it was NOT lost; " + resender + " will redeliver it. Check the broker host's disk.")
}

// resender names who sends the route's ordinary messages again; see
// flushMessageOccurrences.
func (w *RouteWorker) resender() string {
	if w.key.Channel == "telegram" {
		return "Telegram"
	}
	return ""
}

func (w *RouteWorker) noteStorageFailure(text string) {
	if w.broker == nil || w.broker.Fallbacks == nil || !w.broker.Fallbacks.ShouldSend(w.key) {
		return
	}
	_, _ = w.broker.sendNotice(c3types.ReplyArgs{
		Channel: w.key.Channel, ChatID: w.key.ChatID, TopicID: topicPointer(w.key),
		Text: text,
	})
}

// evictIfOverCap enforces the per-route cap. On a drop it logs + sends ONE
// Telegram notice (never silent). Errors are logged, not fatal.
func (w *RouteWorker) evictIfOverCap(qrk queue.RouteKey) {
	shadowBefore := w.shadowRows()
	aged, overCount, err := w.broker.Queue.EvictOverCap(qrk)
	dropped := aged + overCount
	if err != nil {
		log.Printf("queue evict FAIL chan=%s chat=%d topic=%s: %v", w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), err)
		return
	}
	w.shadowRemoval(shadowBefore, "", "eviction")
	if dropped == 0 {
		return
	}
	log.Printf("queue eviction chan=%s chat=%d topic=%s: expired=%d over_count=%d", w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), aged, overCount)
	remaining, countErr := w.broker.noticePending(w.key, nil)
	_, _ = w.broker.sendNotice(c3types.ReplyArgs{
		Channel: w.key.Channel, ChatID: w.key.ChatID, TopicID: topicPointer(w.key),
		Text: evictionNotice(aged, overCount, remaining, countErr, w.broker.Queue.RetentionDir() != ""),
	})
}

// fetchFrameFitReserved answers the only question that may be asked BEFORE a destructive
// fetch: how many of these records can the response actually carry?
//
// It sizes the EXACT frame handleFetchQueue will write — the same struct, the
// same echoed id, the same terminating newline WriteJSON counts — by marshaling
// it. It deliberately does not estimate around a headroom constant, because
// every way an estimate can drift from the encoder is a way to consume records
// that can never be sent, and the two drifts that actually shipped were both
// invisible: the echoed request id (adapter-chosen, published with no length
// bound, and absent from the old constant) and JSON escaping (one control byte
// costs six).
//
// remainingHint must be >= the Remaining the response will carry. Its only
// effect is the decimal width of that one field, so a wider hint is always safe.
//
// The return values say exactly one thing each — the old helper's "(0, false)"
// meant BOTH "nothing fits" and "could not measure", and the caller read the
// second meaning as "no bound applies" and drained the whole queue:
//   - err != nil: the response ENVELOPE alone cannot fit a frame, so nothing can
//     be delivered on this request no matter which records are chosen. Never a
//     reason to touch the queue.
//   - 0 with a non-empty msgs: the FIRST record alone cannot be encoded into any
//     frame. That is a fact about that record, and the caller must deal with the
//     record (see handleFetch's ruling) — not with the queue behind it.
//
// frameReserve accounts for extra response-envelope weight, including observe's
// larger response shape. Zero sizes the ordinary fetch response.
func fetchFrameFitReserved(respID string, remainingHint int, msgs []c3types.Inbound, frameReserve int) (int, error) {
	if frameReserve < 0 {
		return 0, fmt.Errorf("fetch_queue: invalid negative frame reserve %d", frameReserve)
	}
	envelope := func(m []c3types.Inbound) ([]byte, error) {
		return json.Marshal(ipc.FetchQueueResp{
			Op: ipc.OpFetchQueueResult, ID: respID, Messages: m, Remaining: remainingHint,
		})
	}
	bare, err := envelope(nil)
	if err != nil {
		return 0, fmt.Errorf("fetch_queue: cannot size the response envelope: %w", err)
	}
	if len(msgs) == 0 {
		if len(bare)+frameReserve+1 > ipc.MaxFrameSize {
			return 0, fmt.Errorf("fetch_queue: the response envelope plus %d reserved bytes is %d bytes (cap %d) — the echoed id is %d bytes",
				frameReserve, len(bare)+frameReserve+1, ipc.MaxFrameSize, len(respID))
		}
		return 0, nil
	}
	// What the messages ARRAY itself costs (`,"messages":[` plus `]`), measured
	// against the encoder rather than spelled out, so a change to the struct's
	// json tag cannot silently desync this arithmetic from reality.
	withOne, err := envelope(msgs[:1])
	if err != nil {
		return 0, fmt.Errorf("fetch_queue: cannot size the response envelope: %w", err)
	}
	first, err := json.Marshal(&msgs[0])
	if err != nil {
		// The head record cannot be marshaled at all — same disposition as one
		// too large to encode: the caller must deal with the record.
		return 0, nil
	}
	arrayCost := len(withOne) - len(bare) - len(first)
	budget := ipc.MaxFrameSize - 1 - len(bare) - arrayCost - frameReserve // -1: the newline WriteJSON appends
	if budget <= 0 {
		return 0, fmt.Errorf("fetch_queue: the response envelope plus %d reserved bytes is %d bytes (cap %d) — the echoed id is %d bytes, leaving no room for any message",
			frameReserve, len(bare)+arrayCost+frameReserve+1, ipc.MaxFrameSize, len(respID))
	}
	fit, used := 0, 0
	for i := range msgs {
		enc, merr := json.Marshal(&msgs[i])
		if merr != nil {
			break // unmeasurable record: everything before it is still deliverable
		}
		if i > 0 {
			used++ // the comma separating this element from the previous one
		}
		used += len(enc)
		if used > budget {
			break
		}
		fit = i + 1
	}
	// Belt: the arithmetic above says this fits. Confirm it against the encoder
	// that will actually write it, because "computed to fit" and "fits" being the
	// same thing is the assumption the whole defect was made of. Unreachable in
	// practice (TestFetchFrameFit_IsExact… pins the arithmetic); if it ever fires,
	// it says so and still refuses to hand over more than it has proven.
	for fit > 0 {
		enc, merr := envelope(msgs[:fit])
		if merr == nil && len(enc)+1 <= ipc.MaxFrameSize {
			break
		}
		log.Printf("fetch_queue: BUG — frame sizing disagreed with the encoder at %d records; halving rather than consuming an unproven batch", fit)
		fit /= 2
	}
	return fit, nil
}

const voiceTranscriptTooLargeText = "⚠️ [C3] Voice transcription was too large to store (over the %d-byte record limit) — ask the sender to resend it in shorter parts."

// oversizeNoticeText is the in-band explanation that replaces a record which can
// never be encoded into a response frame. %s is where the original went.
const oversizeNoticeText = "⚠️ [C3] This message could not be delivered: its stored record is %d bytes, past the %d-byte IPC frame cap, so no fetch_queue response can ever carry it. %s%s Ask the sender to resend it in smaller parts."

// oversizeNotice builds the record handed to the agent IN PLACE OF one that was
// moved out of the queue. It keeps the original's identity (channel, chat, topic,
// message id, sender, timestamp) so the agent can see WHICH message this was, and
// carries no content: the point is to be unmistakably a notice rather than a
// message. Attachments are dropped (they may be the bloat) but counted, and Kind/
// Event are deliberately NOT copied — a notice is an ordinary message, not a
// synthesized channel event, and an event payload is the other way a record gets
// large.
func oversizeNotice(in c3types.Inbound, encoded int, retainedAt string, movedAside bool) c3types.Inbound {
	where := "The original is still queued; this notice does not contain its content."
	if movedAside {
		where = "It leaves the queue together with this notice (a peek leaves both), so that the messages behind it can be delivered."
		if retainedAt != "" {
			where += fmt.Sprintf(" The full original is then retained under %s for %d days.", retainedAt, int(queue.TrashTTL/(24*time.Hour)))
		} else {
			where += " Queue retention is DISABLED on this broker, so no copy is kept then."
		}
	}
	att := ""
	if n := len(in.Attachments); n > 0 {
		att = fmt.Sprintf(" (%d attachment(s) not listed here.)", n)
	}
	return c3types.Inbound{
		Channel: in.Channel, ChatID: in.ChatID, TopicID: in.TopicID,
		MessageID: in.MessageID, Sender: in.Sender, Timestamp: in.Timestamp,
		ConvKind: in.ConvKind, V: in.V,
		Text: fmt.Sprintf(oversizeNoticeText, encoded, ipc.MaxFrameSize, where, att),
	}
}

// setAsideOversize moves ONE record that can never be encoded out of the live
// queue, into the retention window, and reports it.
//
// THE RULING (the sub-decision this fix had to make): a record larger than a
// whole frame is moved aside, never left in place and never truncated.
//   - Leaving it queued is not "safe": it is a permanent outage for that route.
//     Every later fetch re-reads the same head record, fits nothing, and returns
//     nothing, so every message behind it is undeliverable too — one bad record
//     silently takes the whole conversation with it, and nothing ever clears it.
//   - Truncating it corrupts a user's message: the agent would read a cut-off
//     message as the whole message and act on it. (queue.Append truncates too,
//     but there it is the LAST gate before storage and it stamps the record with
//     a visible marker; here we already have a complete record and no reason to
//     damage it.)
//   - Moving it aside keeps every property that matters: the rest of the backlog
//     flows, the bytes survive under .trash/ for TrashTTL exactly like an evicted
//     or quarantined line (store.go retirePair/quarantineCorrupt — the same
//     "move it aside and say so" pattern), and the record's identity is handed to
//     the agent in-band as a notice at the exact position in the stream where the
//     message was.
//
// Nobody is left guessing: the agent gets the notice record, the operator gets a
// Telegram message on the route, and broker.log names the record and the file.
// Silence is what turned this defect into a data-loss incident.
func (w *RouteWorker) setAsideOversize(qrk queue.RouteKey, head c3types.Inbound, encoded int) (c3types.Inbound, error) {
	// The head is the FIRST pending occurrence of its message id, which is exactly
	// what RemoveIDs' occurrence-ordinal selection addresses (it snapshots what it
	// removes into .trash/ before the rewrite).
	shadowBefore := w.shadowRows()
	var removed []c3types.Inbound
	var err error
	if w.routeNegotiated() && head.ConsumedRecordID != "" {
		removed, err = w.broker.Queue.RemoveRecordIDs(qrk, []string{head.ConsumedRecordID})
	} else {
		removed, err = w.broker.Queue.RemoveIDs(qrk, map[int64][]int{head.MessageID: {1}})
	}
	if err != nil {
		return c3types.Inbound{}, err
	}
	w.shadowRemoval(shadowBefore, "", "oversize")
	if len(removed) == 0 {
		// Nothing was removed, so a retry would re-read the same head forever.
		// Refuse the fetch instead of spinning, and say why.
		return c3types.Inbound{}, fmt.Errorf("fetch_queue: could not move the undeliverable %d-byte record (msg=%d) out of the queue; refusing to fetch past it", encoded, head.MessageID)
	}
	log.Printf("fetch_queue chan=%s chat=%d topic=%s: msg=%d is %d bytes — larger than one %d-byte IPC frame, so it can NEVER be delivered; moved out of the live queue (retained under %s) and reported to the agent in its place",
		w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), head.MessageID, encoded, ipc.MaxFrameSize, w.broker.Queue.RetentionDir())
	return oversizeNotice(head, encoded, w.broker.Queue.RetentionDir(), true), nil
}

// notifyOversizeSetAside tells the OPERATOR, on the route itself, that messages
// were moved out of the queue — mirroring evictIfOverCap's never-silent notice.
// Sent after the queue work is done (never while holding the fetch lease) so a
// slow channel call cannot stall the handler waiting on the result.
func (w *RouteWorker) notifyOversizeSetAside(n int) {
	if n == 0 || w.broker == nil {
		return
	}
	retained := "no copy was kept (queue retention is disabled)"
	if dir := w.broker.Queue.RetentionDir(); dir != "" {
		retained = fmt.Sprintf("the full original(s) are retained under %s for %d days", dir, int(queue.TrashTTL/(24*time.Hour)))
	}
	_, _ = w.broker.sendNotice(c3types.ReplyArgs{
		Channel: w.key.Channel, ChatID: w.key.ChatID, TopicID: topicPointer(w.key),
		Text: fmt.Sprintf("⚠️ %d message(s) were too large to deliver to the session (over the %d MiB transport limit) and were moved out of the queue so the rest could be delivered — %s. Please resend them in smaller parts.",
			n, ipc.MaxFrameSize/(1024*1024), retained),
	})
}

func (w *RouteWorker) handleFetch(ctx context.Context, job *FetchJob) {
	if job != nil && job.Take != nil {
		w.handleFetchTake(job)
		return
	}
	if job == nil || job.ResultCh == nil {
		return
	}
	defer recoverGoroutineThen("worker.handleFetch", func() {
		select {
		case job.ResultCh <- FetchResult{Err: fmt.Errorf("internal panic in fetch_queue")}:
		default:
		}
	})
	if w.broker == nil || w.broker.Queue == nil {
		job.ResultCh <- FetchResult{Err: errOutboundNotImpl}
		return
	}
	if err := fetchModeError(job.Mode, job.Owner); err != nil {
		job.ResultCh <- FetchResult{Err: err}
		return
	}
	if job.Mode == "ready_prefix" && job.Ack && job.ReceiptGroup == nil {
		job.ResultCh <- FetchResult{Err: fmt.Errorf("ready_prefix ack:true requires a fetch receipt reservation")}
		return
	}
	if job.ReceiptGroup != nil {
		w.handleAttemptFetch(ctx, job)
		return
	}
	if job.Ack && job.Owner.acceptsDeliveryMode("fetch_receipt") {
		job.ResultCh <- FetchResult{Err: fmt.Errorf("fetch_receipt requires a reservation")}
		return
	}
	if !job.Ack && job.Owner.intakeMetadataActive() {
		w.handleIntakePeek(job)
		return
	}
	if !job.Ack && job.Identities && !job.Owner.acceptsDeliveryMode("fetch_receipt") {
		job.ResultCh <- w.fetchWithIdentities(job)
		return
	}
	qrk := queueRouteKey(w.key)
	n := job.Limit
	if job.All {
		n = -1
	}
	// Decide the WHOLE response before consuming any of it. The response is one
	// IPC frame, and WriteJSON refuses an oversize frame having written nothing
	// (internal/ipc/conn.go) — so a batch assembled without regard to the frame is
	// a batch that is consumed and then never delivered, with the caller told
	// nothing at all. Peek does not advance the cursor and this worker is the
	// single owner of the route, so peek → size → consume is atomic against
	// everything else that could touch this queue.
	//
	// This applies to EVERY fetch form, not just all=true. req.Limit is forwarded
	// verbatim (docs/ADAPTERS.md publishes the 50-cap as what the built-ins do,
	// not as a contract a third-party adapter must honour), so an adapter asking
	// for 2000 ordinary records is just as capable of assembling an unsendable
	// frame as an unbounded drain is.
	total, _ := w.broker.Queue.Pending(qrk)
	if w.routeNegotiated() {
		rows, _ := w.visibleAttemptRows(-1)
		total = len(rows)
	}
	// Include consumed identities in the candidates BEFORE frame sizing. The
	// worker owns the queue throughout peek/size/consume, under the existing
	// confirmed-holder gate for every destructive mutation.
	peek := func() ([]c3types.Inbound, error) {
		rows, err := w.visibleAttemptRows(n)
		out := make([]c3types.Inbound, 0, len(rows))
		for _, row := range rows {
			in := w.broker.markGuest(row.Inbound)
			if job.Ack {
				in.ConsumedRecordID = row.RecordID
			}
			out = append(out, in)
		}
		return out, err
	}
	cand, err := peek()
	if err != nil {
		job.ResultCh <- FetchResult{Err: err}
		return
	}
	var notices []c3types.Inbound // stand-ins for records moved out of the queue
	var msgs []c3types.Inbound
	var skipReason string
	effectiveAck := job.Ack
	if effectiveAck {
		if job.Lease == nil || job.Lease.beginConsume() {
			func() {
				defer job.Lease.finishConsume()
				consume := func() {
					// Identity backfill is a mutation: keep it inside both cancellation
					// admission and the confirmed-holder gate, including old drain rows.
					if w.routeNegotiated() {
						if err = w.broker.Queue.EnsureIdentities(qrk); err != nil {
							return
						}
						if cand, err = peek(); err != nil {
							return
						}
					}
					// A head record too large for an EMPTY frame blocks everything
					// behind it. A normal record that only fails the remaining budget
					// of a multi-route response stays queued for the next fetch.
					for len(cand) > 0 {
						var headFit int
						headFit, err = fetchFrameFitReserved(job.RespID, total, cand[:1], job.FrameReserve)
						if err != nil || headFit > 0 {
							break // envelope is unsendable (reported below), or the head is deliverable
						}
						var emptyFit int
						emptyFit, err = fetchFrameFitReserved(job.RespID, total, cand[:1], 0)
						if err != nil || emptyFit > 0 {
							break // deliverable in a fresh response: leave it queued
						}
						rows, readErr := w.broker.Queue.PeekTracked(qrk, 1)
						if readErr != nil {
							err = readErr
							return
						}
						var notice c3types.Inbound
						if notice, err = w.setAsideOversize(qrk, cand[0], encodedSize(cand[0])); err != nil {
							return
						}
						if len(rows) > 0 {
							w.retirePendingRecords([]string{rows[0].RecordID})
						}
						if len(rows) > 0 {
							notice.ConsumedRecordID = rows[0].RecordID
						}
						notices = append(notices, notice)
						total--
						if cand, err = peek(); err != nil {
							return
						}
					}
					if err != nil {
						return
					}
					// Budget the notices alongside the records: they ride in the same
					// frame, so room taken by a notice is room a record cannot have.
					var fit int
					if fit, err = fetchFrameFitReserved(job.RespID, total, append(append(make([]c3types.Inbound, 0, len(notices)+len(cand)), notices...), cand...), job.FrameReserve); err != nil {
						return
					}
					take := fit - len(notices)
					if take < 0 {
						take = 0
					}
					var records []queue.TrackedInbound
					records, err = w.visibleAttemptRows(take)
					if err != nil {
						return
					}
					if w.routeNegotiated() {
						ids := make([]string, 0, len(records))
						for _, r := range records {
							ids = append(ids, r.RecordID)
						}
						msgs, err = w.broker.Queue.RemoveRecordIDs(qrk, ids)
					} else {
						msgs, err = w.broker.Queue.Consume(qrk, take)
					}
					if err == nil {
						w.retireConsumedRecords(msgs, records)
						w.shadowLegacyFetch(job.Owner, msgs)
						for i := range msgs {
							msgs[i] = w.broker.markGuest(msgs[i])
						}
					}
				}
				if job.Owner == nil {
					consume()
					return
				}
				if authorized, reason := w.broker.Routes.withConfirmedHolder(w.key, job.Owner, consume); !authorized {
					skipReason = reason
				}
			}()
		} else {
			effectiveAck = false
			log.Printf("fetch_queue chan=%s chat=%d topic=%s: caller left before consume; downgraded ack=true to peek",
				w.key.Channel, w.key.ChatID, TopicKeyStr(w.key))
		}
	}
	if skipReason != "" {
		job.ResultCh <- FetchResult{SkipReason: skipReason}
		return
	}
	if err != nil {
		job.ResultCh <- FetchResult{Err: err}
		return
	}
	if !effectiveAck {
		// PEEK: mutate nothing — internal/broker/observe.go rides this same path
		// and its contract is that it never consumes. An undeliverable head record
		// is still reported, so the caller can tell "nothing queued" apart from
		// "something is stuck"; the ack path is what actually moves it aside.
		var fit int
		if fit, err = fetchFrameFitReserved(job.RespID, total, cand, job.FrameReserve); err != nil {
			job.ResultCh <- FetchResult{Err: err}
			return
		}
		if fit == 0 && len(cand) > 0 {
			notices = []c3types.Inbound{oversizeNotice(cand[0], encodedSize(cand[0]), w.broker.Queue.RetentionDir(), false)}
		}
		msgs = cand[:fit]
		for i := range msgs {
			msgs[i].ConsumedRecordID = ""
		}
	}
	remaining, _ := w.broker.Queue.Pending(qrk)
	if w.routeNegotiated() {
		rows, _ := w.visibleAttemptRows(-1)
		remaining = len(rows)
	}
	if !effectiveAck {
		remaining -= len(msgs) // peek doesn't advance; "remaining after this batch"
		if remaining < 0 {
			remaining = 0
		}
	}
	out := msgs
	if len(notices) > 0 {
		out = append(append(make([]c3types.Inbound, 0, len(notices)+len(msgs)), notices...), msgs...)
	}
	log.Printf("fetch_queue chan=%s chat=%d topic=%s ack=%v returned=%d (of which %d oversize notice(s)) remaining=%d",
		w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), effectiveAck, len(out), len(notices), remaining)
	job.ResultCh <- FetchResult{Messages: out, Remaining: remaining}
	if effectiveAck {
		// Off the lease: a channel round-trip must not sit inside the destructive
		// section, and the caller already has its result.
		w.notifyOversizeSetAside(len(notices))
		if w.key.Channel == "telegram" {
			w.broker.evaluateNotices(w.key, true)
		}
	}
}

// encodedSize is the byte size a record occupies in a response frame, or 0 if it
// cannot be marshaled at all. Used only for operator-facing reporting.
func encodedSize(in c3types.Inbound) int {
	enc, err := json.Marshal(&in)
	if err != nil {
		return 0
	}
	return len(enc)
}

// handleBacklog reads the route's total queued count + an oldest-first preview
// ATOMICALLY on the single-owner worker goroutine (I7), so an attach-time backlog
// summary is consistent with itself and never races a concurrent Append/Consume/
// rewrite. Peek does not advance the cursor (the agent drains via fetch_queue).
func (w *RouteWorker) handleBacklog(ctx context.Context, job *BacklogJob) {
	if job == nil || job.ResultCh == nil {
		return
	}
	defer recoverGoroutineThen("worker.handleBacklog", func() {
		select {
		case job.ResultCh <- BacklogResult{Err: fmt.Errorf("internal panic in backlog")}:
		default:
		}
	})
	if w.broker == nil || w.broker.Queue == nil {
		job.ResultCh <- BacklogResult{}
		return
	}
	if job.Status {
		rows, err := w.broker.queuedRows(w.key)
		job.ResultCh <- BacklogResult{Status: queuedStatus(rows), Err: err}
		return
	}
	if job.Notice {
		w.scheduleAttempt(ctx, false)
		rows, err := w.broker.queuedRows(w.key)
		job.ResultCh <- BacklogResult{NoticeRows: rows, Err: err}
		return
	}
	if w.routeNegotiated() {
		w.scheduleAttempt(ctx, false)
		rows, err := w.visibleAttemptRows(-1)
		var preview []c3types.Inbound
		for i, r := range rows {
			if job.PeekN >= 0 && i >= job.PeekN {
				break
			}
			preview = append(preview, r.Inbound)
		}
		job.ResultCh <- BacklogResult{Total: len(rows), Preview: preview, Err: err}
		return
	}
	qrk := queueRouteKey(w.key)
	total, _ := w.broker.Queue.Pending(qrk)
	if total == 0 {
		job.ResultCh <- BacklogResult{}
		return
	}
	preview, err := w.broker.Queue.Peek(qrk, job.PeekN)
	if err != nil {
		// Surface the total even when the preview read failed (the count came back
		// fine); the handler logs and renders count without items.
		job.ResultCh <- BacklogResult{Total: total, Err: err}
		return
	}
	job.ResultCh <- BacklogResult{Total: total, Preview: preview}
}

// handleConsume removes only the durable identities covered by an accepted push.
// Events and unknown identities cannot consume queued human messages.
func (w *RouteWorker) handleConsume(_ context.Context, job *ConsumeJob) {
	if job == nil || w.broker == nil || w.broker.Queue == nil {
		return
	}
	defer recoverGoroutine("worker.handleConsume")
	n := job.Count
	if n < 1 {
		// Event / zero-covered ack: nothing to consume. Skip rather than consume 1.
		return
	}
	var ackRemoval shadowRows
	defer w.reconcileUpgradeAck(&ackRemoval)
	consume := func() {
		qrk := queueRouteKey(w.key)

		// Preferred path: remove the lines this push ACTUALLY covered, by identity.
		// Dropping n lines off the head is only equivalent when the queue held nothing
		// but this push's own lines; when older undelivered backlog sits ahead of them
		// the head-drop destroys messages nobody ever saw AND leaves the delivered one
		// queued for re-delivery. RemoveIDs snapshots to .trash before rewriting and is
		// idempotent, so an id already evicted/consumed simply matches nothing.
		if ids := w.takeCoveredByPush(job.MessageID, job.Token); len(ids) > 0 {
			shadowBefore := w.shadowRows()
			w.rememberLegacyReceipt(ids)
			w.updateAttempt(w.shadowConsumeToken, func(a *attemptRecord) { a.Evidence = true })
			w.beforeUpgradeAckRemoval()
			removed, err := w.broker.Queue.RemoveRecordIDs(qrk, ids)
			if err != nil {
				log.Printf("queue consume(live-ack, by-record) FAIL chan=%s chat=%d topic=%s msg=%d ids=%d: %v",
					w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), job.MessageID, len(ids), err)
				return
			}
			ackRemoval = shadowBefore
			if job.Owner != nil && job.Owner.ReceiptConfirming {
				w.retirePendingRecords(ids)
			}
			if len(removed) != len(ids) {
				// Not an error: a covered line can legitimately have been evicted by the
				// retention cap or drained away between push and ack. Logged so a
				// systematic mismatch is visible rather than silent.
				log.Printf("queue consume(live-ack, by-record) chan=%s chat=%d topic=%s msg=%d: covered=%d removed=%d (rest already gone)",
					w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), job.MessageID, len(ids), len(removed))
			}
			return
		}

		// No identity record means we cannot prove which lines this ack covered. Never
		// guess by consuming the queue head: older undelivered backlog may sit there,
		// which is the exact release-blocking loss this path was changed to prevent.
		// Leaving the delivered line queued may duplicate it on a later fetch, but
		// that is visible and recoverable; deleting an unrelated line is not.
		log.Printf("queue consume(live-ack) SKIP chan=%s chat=%d topic=%s msg=%d count=%d: covered identity unavailable; leaving queue intact",
			w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), job.MessageID, n)
	}
	if job.Owner == nil {
		consume()
		return
	}
	if authorized, reason := w.broker.Routes.withConfirmedHolder(w.key, job.Owner, consume); !authorized {
		w.broker.attempts.fail(job.Token, job.Owner, "unauthorized", time.Now())
		log.Printf("inbound_delivered update=%d count=%d route=%s: consume SKIPPED: %s (Count lines remain as backlog)",
			job.MessageID, job.Count, w.broker.routeLabel(w.key), reason)
	}
}

// recordCoveredByPush remembers which durable lines a live push covered, keyed
// by its broker-minted token plus MessageID for legacy peers. Bounded;
// worker-goroutine-only, so no lock. See RouteWorker.coveredByPush.
func (w *RouteWorker) recordCoveredByPush(pushID int64, token string, ids []string) {
	if pushID == 0 || len(ids) == 0 {
		return
	}
	if len(w.coveredOrder) >= maxCoveredByPush {
		log.Printf("coveredByPush chan=%s chat=%d topic=%s: at cap, did not track push msg=%d (its ack will leave the durable copy queued)",
			w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), pushID)
		return
	}
	if w.coveredByPush == nil {
		w.coveredByPush = make(map[int64][]coveredPushRecord, maxCoveredByPush)
	}
	// Copy: the caller's slice is flushInbounds' batch-local buffer.
	record := append([]string(nil), ids...)
	w.coveredByPush[pushID] = append(w.coveredByPush[pushID], coveredPushRecord{token: token, ids: record})
	w.coveredOrder = append(w.coveredOrder, coveredPushOrder{messageID: pushID, token: token})
}

// takeCoveredByPush returns and clears the exact tokened record. For a legacy
// no-token ack it succeeds only when exactly one outstanding record matches the
// MessageID; ambiguity leaves every record intact. Worker-goroutine-only.
func (w *RouteWorker) takeCoveredByPush(pushID int64, token string) []string {
	w.shadowConsumeToken = ""
	if w.coveredByPush == nil {
		return nil
	}
	records := w.coveredByPush[pushID]
	if len(records) == 0 {
		return nil
	}
	idx := -1
	if token == "" {
		if len(records) != 1 {
			return nil
		}
		idx = 0
	} else {
		for i := range records {
			if records[i].token == token {
				idx = i
				break
			}
		}
		if idx < 0 {
			return nil
		}
	}
	ids := records[idx].ids
	recordToken := records[idx].token
	w.shadowConsumeToken = recordToken
	records = append(records[:idx], records[idx+1:]...)
	if len(records) == 0 {
		delete(w.coveredByPush, pushID)
	} else {
		w.coveredByPush[pushID] = records
	}
	for i, record := range w.coveredOrder {
		if record.messageID == pushID && record.token == recordToken {
			w.coveredOrder = append(w.coveredOrder[:i], w.coveredOrder[i+1:]...)
			break
		}
	}
	return ids
}

// handleResolveVoice is the one terminal landing path for every voice source.
// It runs on the route worker so the store's single-owner rule remains intact.
// The scheduler never waits on a result channel: a failed mutation simply makes
// the same idempotent resolve eligible for resubmission after a short delay.
func (w *RouteWorker) handleResolveVoice(ctx context.Context, job *ResolveVoiceJob) {
	if job == nil || w.broker == nil || w.broker.Voice == nil {
		return
	}
	scheduler := w.broker.Voice
	defer scheduler.resolveJobDone()
	defer recoverGoroutineThen("worker.handleResolveVoice", func() { scheduler.retryResolve(job.Key) })

	retry := false
	for _, target := range job.Targets {
		if w.handleResolveVoiceTarget(ctx, scheduler, job, target) {
			retry = true
		}
	}
	if retry {
		scheduler.retryResolve(job.Key)
		return
	}
	scheduler.completeResolve(job.Key)
}

// handleResolveVoiceTarget owns one target row's idempotency boundary. Once the
// durable mutation lands it marks that target applied before any queue re-read,
// echo, or push. A panic after that point may lose the best-effort live push,
// but the ordinary resolved backlog remains and this mutation is never replayed
// as a second revision.
func (w *RouteWorker) handleResolveVoiceTarget(ctx context.Context, scheduler *VoiceScheduler, job *ResolveVoiceJob, target voiceResolveTarget) (retry bool) {
	durableApplied := false
	defer recoverGoroutineThen("worker.handleResolveVoice.target", func() {
		retry = !durableApplied
		if durableApplied {
			// The durable row is already recoverable through ordinary backlog, so
			// replaying this target would duplicate it. A panic can still skip the
			// best-effort push/readback; release the group's FIFO reservation rather
			// than wedging every later voice echo behind work we will not replay.
			target.group.closeEcho()
		}
	})

	if target.transcriptOnly {
		scheduler.markResolveApplied(job.Key, target.recordID)
		durableApplied = true
		return false
	}
	if w.broker.Queue == nil {
		// Degraded mode has no durable row to resolve. Preserve the established
		// loud best-effort philosophy without pretending a retry can make the
		// already-attempted result durable.
		in := voiceRevisionInbound(target.inbound, job.Key.messageID, job.SegmentText)
		scheduler.markResolveApplied(job.Key, target.recordID)
		durableApplied = true
		target.group.persistedOutcome(job.FileID, job.Outcome, "")
		w.finishVoiceGroup(ctx, in, target.group)
		w.forwardOccurrences(ctx, w.voiceResolvePresentation(in), []inboundOccurrence{occurrence(in, target.source, target.attachmentsState)}, 0, nil, true)
		w.runVoiceResolveTestHook("after_push")
		return false
	}

	qrk := queueRouteKey(w.key)
	recordID := target.recordID
	if recordID == "" && target.findPending {
		if pending, ok := w.queuedVoiceRecord(qrk, job.Key.messageID, job.FileID); ok {
			recordID = pending.RecordID
			target.inbound = cloneVoiceInbound(pending.Inbound)
			target.source = pending.Source.Clone()
			target.attachmentsState = pending.AttachmentsState.Clone()
		}
	}
	current, found, readErr := w.queuedRecordResult(qrk, recordID)
	if readErr != nil {
		return true
	}
	notice := fmt.Sprintf(voiceTranscriptTooLargeText, queue.MaxRecordBytes)
	newText, oversizeText := job.SegmentText, notice
	if found && containsString(current.VoicePending, job.FileID) {
		newText = replacePendingVoiceSegment(current.Inbound.Text, job.FileID, job.SegmentText)
		oversizeText = replacePendingVoiceSegment(current.Inbound.Text, job.FileID, notice)
	}
	resolved, allDone, outcome, err := w.broker.Queue.ResolveVoiceOutcome(qrk, recordID, job.FileID, newText, oversizeText, job.Outcome, target.attachmentsState)
	if err != nil {
		log.Printf("voice resolve FAIL chan=%s chat=%d topic=%s msg=%d file_id=%s record=%s: %v — rescheduling the same durable resolve",
			w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), job.Key.messageID, job.FileID, recordID, err)
		return true
	}
	if !resolved && found && current.Inbound.DrainedFrom == "" {
		stateSource := attachmentStateSource(current.Source, current.Inbound)
		if final, terminal := current.AttachmentsState.TerminalOutcome(stateSource, job.FileID); terminal {
			if target.source != nil && !target.source.SameOccurrence(current.Source) {
				log.Printf("voice resolve invariant: record=%s occurrence mismatch", recordID)
				return true
			}
			// Rename may have landed before dir-fsync failed. Visibility is not durability.
			if err := w.broker.Queue.SyncRoute(qrk); err != nil {
				log.Printf("voice resolve retry fsync FAIL record=%s: %v", recordID, err)
				return true
			}
			resolved, allDone, outcome = true, len(current.VoicePending) == 0, final
		}
	}
	if resolved {
		w.broker.recorded.forget(w.key, []string{recordID})
		w.reconcileAttempt()
		scheduler.markResolveApplied(job.Key, target.recordID)
		durableApplied = true
		target.group.persistedOutcome(job.FileID, outcome, notice)
		w.runVoiceResolveTestHook("after_durable")
		if allDone {
			final, ok := w.queuedRecord(qrk, recordID)
			if !ok {
				log.Printf("voice resolve chan=%s chat=%d topic=%s msg=%d record=%s: row resolved but could not be re-read for live push; final durable backlog remains",
					w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), job.Key.messageID, recordID)
				target.group.closeEcho()
			} else {
				if w.dedup != nil {
					w.dedup.record(final.Inbound.MessageID)
				}
				w.finishVoiceGroup(ctx, &final.Inbound, target.group)
				w.forwardOccurrences(ctx, w.voiceResolvePresentation(&final.Inbound), []inboundOccurrence{occurrence(&final.Inbound, final.Source, final.AttachmentsState)}, 1, []string{recordID}, true)
				w.runVoiceResolveTestHook("after_push")
			}
		}
		return false
	}

	// fetch_queue consumed the honest placeholder while STT was in flight, or
	// retention evicted it. Land the terminal outcome as an ordinary revision
	// row so it has the same retention, delivery-token, ack, and held semantics
	// as every other inbound.
	revision := voiceRevisionInbound(target.inbound, job.Key.messageID, job.SegmentText)
	oversizeRevision := voiceRevisionInbound(target.inbound, job.Key.messageID, notice)
	revisionID, outcome, err := w.broker.Queue.AppendVoiceOutcome(qrk, recordID, job.FileID, target.inbound, revision, oversizeRevision.Text, target.source, target.attachmentsState, job.Outcome)
	if err != nil {
		log.Printf("voice revision APPEND FAIL chan=%s chat=%d topic=%s msg=%d file_id=%s: %v — rescheduling without losing the terminal result",
			w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), job.Key.messageID, job.FileID, err)
		return true
	}
	scheduler.markResolveApplied(job.Key, target.recordID)
	durableApplied = true
	target.group.persistedOutcome(job.FileID, outcome, notice)
	w.runVoiceResolveTestHook("after_durable")
	final, ok := w.queuedRecord(qrk, revisionID)
	if !ok {
		log.Printf("voice revision record=%s: durable row could not be re-read for live push", revisionID)
		target.group.closeEcho()
		return false
	}
	if w.dedup != nil {
		w.dedup.record(final.Inbound.MessageID)
	}
	w.evictIfOverCap(qrk)
	w.finishVoiceGroup(ctx, &final.Inbound, target.group)
	w.forwardOccurrences(ctx, w.voiceResolvePresentation(&final.Inbound), []inboundOccurrence{occurrence(&final.Inbound, final.Source, final.AttachmentsState)}, 1, []string{revisionID}, true)
	w.runVoiceResolveTestHook("after_push")
	return false
}

func (w *RouteWorker) finishVoiceGroup(ctx context.Context, in *c3types.Inbound, group *voiceGroup) {
	if group == nil || !group.persistenceComplete() {
		return
	}
	group.echoOnce.Do(func() {
		w.enqueueVoiceReadback(ctx, in, group.echoTranscript(), group.failNotice(), group.echo)
	})
}

func (w *RouteWorker) voiceResolvePresentation(in *c3types.Inbound) *c3types.Inbound {
	if in == nil || in.Channel != "telegram" || in.Edited || in.MessageID <= 0 || w.highestTelegramMessageID <= in.MessageID {
		return in
	}
	cp := *in
	cp.Text = lateVoiceOrderNotice(in.MessageID, w.highestTelegramMessageID) + "\n" + in.Text
	return &cp
}

func (w *RouteWorker) runVoiceResolveTestHook(stage string) {
	if w.voiceResolveTestHook != nil {
		w.voiceResolveTestHook(stage)
	}
}

func (w *RouteWorker) queuedRecord(qrk queue.RouteKey, recordID string) (queue.TrackedInbound, bool) {
	row, found, _ := w.queuedRecordResult(qrk, recordID)
	return row, found
}

func (w *RouteWorker) queuedRecordResult(qrk queue.RouteKey, recordID string) (queue.TrackedInbound, bool, error) {
	if recordID == "" {
		return queue.TrackedInbound{}, false, nil
	}
	lines, err := w.broker.Queue.PeekTracked(qrk, -1)
	if err != nil {
		log.Printf("voice resolve queue read FAIL chan=%s chat=%d topic=%s record=%s: %v",
			w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), recordID, err)
		return queue.TrackedInbound{}, false, err
	}
	for _, line := range lines {
		if line.RecordID == recordID {
			return line, true, nil
		}
	}
	return queue.TrackedInbound{}, false, nil
}

func replacePendingVoiceSegment(text, fileID, segment string) string {
	placeholder := voicePendingText(fileID)
	idx := strings.LastIndex(text, placeholder)
	if idx < 0 {
		log.Printf("voice resolve invariant: pending file_id=%s has no authored placeholder in row text; appending terminal segment", fileID)
		return appendVoiceMarker(text, segment)
	}
	return text[:idx] + segment + text[idx+len(placeholder):]
}

func voiceRevisionBoardMetadata(text string) []string {
	if text == "" {
		return nil
	}
	var kept []string
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "[board ") || strings.HasPrefix(line, "Magic Pencil selection ") {
			kept = append(kept, line)
		}
	}
	return kept
}

func voiceRevisionInbound(source c3types.Inbound, messageID int64, segment string) *c3types.Inbound {
	var replyTo *c3types.ReplyContext
	if source.ReplyTo != nil {
		cp := *source.ReplyTo
		replyTo = &cp
	}
	text := fmt.Sprintf("[transcript update for voice message %d]\n%s", messageID, segment)
	if source.Channel == channel.BoardChannelName {
		if meta := voiceRevisionBoardMetadata(source.Text); len(meta) > 0 {
			text = strings.Join(meta, "\n") + "\n" + text
		}
	}
	return &c3types.Inbound{
		Channel: source.Channel, ChatID: source.ChatID, TopicID: source.TopicID,
		MessageID: messageID, Sender: source.Sender, ReplyTo: replyTo,
		Text:      text,
		Timestamp: time.Now(), ConvKind: source.ConvKind,
		Attachments: append([]c3types.Attachment(nil), source.Attachments...),
	}
}

// queuedVoiceRecord returns the exact pending organic tracked line that owns
// fileID. VoicePending is the sole state carrier; text and attachment count are
// deliberately irrelevant. Same-MessageID edits are searched independently,
// while drained-in and legacy/final rows are never enrichment targets.
func (w *RouteWorker) queuedVoiceRecord(qrk queue.RouteKey, messageID int64, fileID string) (rec queue.TrackedInbound, found bool) {
	lines, err := w.broker.Queue.PeekTracked(qrk, -1)
	if err != nil {
		return queue.TrackedInbound{}, false
	}
	for _, r := range lines {
		if r.Inbound.MessageID != messageID {
			continue
		}
		if r.RecordID != "" && r.Inbound.DrainedFrom == "" && containsString(r.VoicePending, fileID) {
			return r, true
		}
	}
	return queue.TrackedInbound{}, false
}

// deliveredDedup is a bounded FIFO set of recently-delivered MessageIDs for this
// route. It suppresses the at-least-once REPLAY that a crash-mid-consume cursor
// rewind can produce (spec: "dedupe by message_id"). Bounded so it never grows
// without limit; the window only needs to cover a recovery replay, not history.
type deliveredDedup struct {
	seen  map[int64]struct{}
	order []int64
	cap   int
}

func newDeliveredDedup(capN int) *deliveredDedup {
	return &deliveredDedup{seen: make(map[int64]struct{}, capN), cap: capN}
}

// alreadySeen reports whether id was already delivered. PURE — it never records,
// so a caller may check-then-Append-then-record and skip recording on an Append
// failure (C2: a disk-full Append must not poison the dedup set, or every later
// Telegram redelivery of the same message is suppressed and the message is lost).
// id==0 is unidentifiable and never deduped.
func (d *deliveredDedup) alreadySeen(id int64) bool {
	if id == 0 {
		return false // unidentifiable; never dedup
	}
	_, ok := d.seen[id]
	return ok
}

// record marks id as delivered (dropping the oldest when over cap). Call ONLY
// after the message is durably persisted (a successful Append) so a failed
// Append never records the id (C2). A no-op for id==0 or an already-recorded id.
func (d *deliveredDedup) record(id int64) {
	if id == 0 {
		return // unidentifiable; never dedup
	}
	if _, ok := d.seen[id]; ok {
		return
	}
	d.seen[id] = struct{}{}
	d.order = append(d.order, id)
	if len(d.order) > d.cap {
		old := d.order[0]
		d.order = d.order[1:]
		delete(d.seen, old)
	}
}

// dispatchOutbound translates an OutboundJob into a channel call, returning
// the result via job.ResultCh.
func (w *RouteWorker) dispatchOutbound(_ context.Context, job *OutboundJob) {
	if job == nil || job.ResultCh == nil {
		return
	}
	// A panic in the channel send (dispatchTool) must NOT crash the broker AND
	// must NOT leave the waiting tool-call blocked on ResultCh forever — recover,
	// log, and best-effort deliver a failure result (non-blocking, in case the
	// result was already sent).
	defer recoverGoroutineThen("worker.dispatchOutbound tool="+job.Tool, func() {
		select {
		case job.ResultCh <- OutboundResult{Err: fmt.Errorf("internal panic dispatching tool %q", job.Tool)}:
		default:
		}
	})
	if w.broker == nil {
		job.ResultCh <- OutboundResult{Err: errOutboundNotImpl}
		return
	}
	ch, err := w.broker.Channel(w.key.Channel)
	if err != nil {
		job.ResultCh <- OutboundResult{Err: err}
		return
	}
	if notForGuests, _ := job.Args["not_for_guests"].(bool); notForGuests && w.broker.isGuestChat(w.key) {
		job.ResultCh <- OutboundResult{Err: errNotForGuests}
		return
	}
	key, tool, args, isSent := w.broker.forGuests(w.key, job.Tool, job.Args)
	if isSent {
		job.ResultCh <- OutboundResult{Result: mcpText("sent")}
		return
	}
	result, err := dispatchTool(ch, key, tool, args)
	if err == nil && job.Tool == "stop_poll" && w.broker.canGuestsVote(w.key) {
		result = mcpText(mcpTextOf(result) + "\n" + strings.TrimSpace(guestsVotedNote))
	}

	// Typing relay (P5). All of this runs in the worker's single goroutine.
	//   - A successful `reply` ENDS the turn: mark the holder as having replied
	//     (so future turns on this route arm typing) and disarm the ticker.
	//   - A successful non-reply tool-call (edit_message / react /
	//     download_attachment / send_typing) means the agent is still working;
	//     re-arm so typing stays visible across the turn's tool calls. Re-arm is
	//     gated the same way as the initial arm (holder HasReplied + Typing cap)
	//     via armTyping.
	if err == nil {
		if tool == "reply" {
			if holder, ok := w.broker.Routes.Holder(w.key); ok {
				holder.MarkReplied(w.key)
			}
			w.retireAnswered(job)
			w.disarmTyping()
		} else if holder, ok := w.broker.Routes.Holder(w.key); ok {
			w.armTyping(holder)
		}
	}

	job.ResultCh <- OutboundResult{Result: result, Err: err}
}

// armTyping starts (or keeps running) the per-route typing ticker, IF the
// deterministic gates pass: the holder has replied at least once (Telegram-mode
// proxy) AND the channel advertises Typing. Both gates avoid pulsing "typing…"
// for default CLI-mode sessions. Called only from the worker goroutine
// (forwardOrFallback delivered path + dispatchOutbound non-reply path), so it
// mutates worker-local ticker state without a lock and never holds a lock across
// a network call. An already-armed ticker is left running (re-arm = no-op while
// armed) so the cadence stays steady across a turn's tool calls.
func (w *RouteWorker) armTyping(holder *Stub) {
	if holder == nil || !holder.HasReplied(w.key) || holder.CLI == "t3" { // T3 tells its adapter when a turn runs
		return
	}
	if w.broker == nil {
		return
	}
	ch, err := w.broker.Channel(w.key.Channel)
	if err != nil || !ch.Capabilities().Typing {
		return
	}
	if w.typingTicker != nil {
		// Already armed. A re-arm marks fresh agent activity (a non-reply tool
		// call this turn), so reset the unanswered-pulse counter but KEEP the
		// existing ticker so the cadence stays steady across a turn's calls.
		w.typingPulses = 0
		return
	}
	ivl := w.typingIvl
	if ivl <= 0 {
		ivl = typingInterval
	}
	w.typingTicker = time.NewTicker(ivl)
	w.typingC = w.typingTicker.C
	w.typingPulses = 0
}

// disarmTyping stops the per-route typing ticker if armed. Idempotent. Called
// from the worker goroutine (dispatchOutbound reply path) and from run's defer
// on worker shutdown — so the ticker never leaks past the worker's life.
func (w *RouteWorker) disarmTyping() {
	if w.typingTicker == nil {
		return
	}
	w.typingTicker.Stop()
	w.typingTicker = nil
	w.typingC = nil
	w.typingPulses = 0
}

// trackPendingOccurrences records the discrete source rows behind one delivered-but-
// unconfirmed human push for the silent-loss net, bounded by maxPendingAck
// pushes (oldest dropped + logged past the cap). See the pendingAck field and
// flushPendingAck.
type pendingDelivery struct {
	owner   *Stub     // the session it went to (nil = untagged / match any)
	sentAt  time.Time // just before it went out
	ids     []string  // durable identities parallel to sources
	sources []inboundOccurrence
}

// sameProcess reports whether two stubs are connections of one adapter process.
// A reconnect or an upgrade gives a session a new stub, and sometimes a new
// CWD, but never a new PID.
func sameProcess(a, b *Stub) bool {
	if a == nil || b == nil {
		return false
	}
	return a == b || completeIdentity(a.CLI, a.PID) && a.CLI == b.CLI && a.PID == b.PID
}

// lacksReceipts reports whether nothing ever tells that this session read a
// message it was sent.
func (s *Stub) lacksReceipts() bool { return !s.ReceiptConfirming && !s.negotiated() }

// retireAnswered drops the deliveries that a successful reply handles, so that
// they don't come back when the session ends. Only for sessions without
// receipts, and only what was sent to that session before it called: the
// delivery with the message in reply_to, or without a reply_to all of them.
func (w *RouteWorker) retireAnswered(job *OutboundJob) {
	if holder, _ := w.broker.Routes.Holder(w.key); !sameProcess(holder, job.Owner) {
		return
	}
	var replyTo int64
	if id := argInt64Ptr(job.Args, "reply_to"); id != nil {
		replyTo = *id
	}
	w.pendingAck = slices.DeleteFunc(w.pendingAck, func(p pendingDelivery) bool {
		if !sameProcess(p.owner, job.Owner) || !p.owner.lacksReceipts() || p.sentAt.After(job.CalledAt) {
			return false
		}
		return replyTo == 0 || slices.ContainsFunc(p.sources, func(s inboundOccurrence) bool { return s.MessageID == replyTo })
	})
}

// awaitsReply reports whether the route's living holder has deliveries that only
// its reply or its death settles; the worker must not end before that. It first
// restores the deliveries of a session that died without the broker noticing.
func (w *RouteWorker) awaitsReply() bool {
	for _, p := range slices.Clone(w.pendingAck) {
		if p.owner != nil && !p.owner.IsAlive() {
			w.flushPendingAckFor(p.owner, "The session exited")
		}
	}
	holder, _ := w.broker.Routes.Holder(w.key)
	return slices.ContainsFunc(w.pendingAck, func(p pendingDelivery) bool {
		return sameProcess(p.owner, holder) && p.owner.lacksReceipts()
	})
}

func (w *RouteWorker) trackPendingOccurrences(sources []inboundOccurrence, ids ...string) {
	w.trackPendingOccurrencesFor(nil, time.Time{}, sources, ids...)
}

func (w *RouteWorker) trackPendingOccurrencesFor(owner *Stub, sentAt time.Time, sources []inboundOccurrence, ids ...string) {
	discrete := make([]inboundOccurrence, 0, len(sources))
	var recordIDs []string
	for i, source := range sources {
		if source.Inbound != nil && !source.IsEvent() {
			discrete = append(discrete, occurrence(source.Inbound, source.source, source.attachmentsState))
			id := ""
			if i < len(ids) {
				id = ids[i]
			}
			recordIDs = append(recordIDs, id)
		}
	}
	if len(discrete) == 0 {
		return
	}
	w.pendingAck = append(w.pendingAck, pendingDelivery{owner: owner, sentAt: sentAt, ids: recordIDs, sources: discrete})
	if over := len(w.pendingAck) - maxPendingAck; over > 0 {
		log.Printf("pendingAck chan=%s chat=%d topic=%s: over cap, dropping %d oldest tracked delivery(ies)",
			w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), over)
		w.pendingAck = w.pendingAck[over:]
	}
}

// notifyHolderDeath asks an existing route worker to flush unconfirmed legacy
// deliveries left behind by a confirmed-dead holder.
func (b *Broker) notifyHolderDeath(key RouteKey, dead *Stub) {
	if b == nil || b.Workers == nil {
		return
	}
	b.Workers.SubmitIfRunning(key, Job{
		Kind:        JobHolderDeath,
		HolderDeath: &holderDeathJob{Dead: dead, Reason: "The session exited"},
	})
}

// flushPendingAck re-queues every inbound that was delivered to a now-dead holder
// but never handled, then posts one notice to the topic so the operator is told.
// Receipt-confirmed and explicitly fetched rows have already retired their
// entries, and a session without receipts retires them with its reply; legacy blind
// acks retain entries so only missing rows are restored. Called ONLY on confirmed
// holder death, so it never fires for a merely-slow live session. No-op when
// nothing is tracked.
func (w *RouteWorker) flushPendingAck(reason string) {
	w.flushPendingAckFor(nil, reason)
}

// flushPendingAckFor does that for the deliveries of one dead session, over all
// its connections; nil takes every delivery.
func (w *RouteWorker) flushPendingAckFor(dead *Stub, reason string) {
	replaced := false
	if dead != nil && w.broker != nil {
		if cur, ok := w.broker.Routes.Holder(w.key); ok && cur != dead && cur.IsAlive() {
			replaced = true
		}
	}
	if !replaced {
		w.shadowHolderDeath()
		// The holder is confirmed dead, so none of its outstanding push records may
		// bleed into a replacement holder. Clear them even when pendingAck is empty
		// (confirmed receipts may already have emptied the recovery tracker).
		w.coveredByPush = nil
		w.coveredOrder = nil
		w.disarmTyping()
	}
	if len(w.pendingAck) == 0 {
		return
	}
	var lost, kept []pendingDelivery
	for _, p := range w.pendingAck {
		if dead == nil || p.owner == nil || sameProcess(p.owner, dead) {
			lost = append(lost, p)
		} else {
			kept = append(kept, p)
		}
	}
	if len(lost) == 0 {
		return
	}
	w.pendingAck = kept
	lostRows := 0
	for _, sources := range lost {
		lostRows += len(sources.sources)
	}
	requeued := 0
	if w.broker != nil && w.broker.Queue != nil {
		rows, err := w.broker.Queue.PeekTracked(queueRouteKey(w.key), -1)
		if err != nil {
			w.pendingAck = append(lost, kept...)
			log.Printf("pendingAck recovery read failed: %v", err)
			return
		}
		exists := make(map[string]bool, len(rows))
		for _, row := range rows {
			exists[row.RecordID] = true
		}
		for _, sources := range lost {
			for i, in := range sources.sources {
				id := ""
				if i < len(sources.ids) {
					id = sources.ids[i]
				}
				if id != "" && exists[id] {
					continue
				}
				if _, err := w.broker.Queue.AppendTrackedIntake(queueRouteKey(w.key), in.Inbound, in.source, in.attachmentsState); err != nil {
					log.Printf("pendingAck flush FAIL chan=%s chat=%d topic=%s msg=%d: re-queue: %v",
						w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID, err)
					continue
				}
				if id != "" {
					exists[id] = true
				}
				requeued++
			}
		}
	}
	log.Printf("pendingAck flush chan=%s chat=%d topic=%s: %s — re-queued %d/%d unprocessed message(s) from %d delivery(ies)",
		w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), reason, requeued, lostRows, len(lost))
	if requeued == 0 || w.broker == nil {
		return
	}
	args := c3types.ReplyArgs{
		Channel: w.key.Channel,
		ChatID:  w.key.ChatID,
		TopicID: topicPointer(w.key),
		Text:    unprocessedNoticeText(requeued, reason),
	}
	if _, serr := w.broker.sendNotice(args); serr != nil {
		log.Printf("pendingAck flush chan=%s chat=%d topic=%s: send notice failed: %v",
			w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), serr)
	}
}

// unprocessedNoticeText is the operator notice for flushPendingAck: N inbounds
// lack a processing confirmation when the holder dies and have been put
// back on the durable queue, recoverable on the next attach / fetch_queue.
func unprocessedNoticeText(n int, reason string) string {
	noun := "message"
	if n != 1 {
		noun = "messages"
	}
	return fmt.Sprintf("⚠️ %s. C3 restored %d %s whose processing was not confirmed. "+
		"Fetch them from the queue; delivery may repeat.", reason, n, noun)
}

// pulseTyping fires one SendTyping for the route. Resolves the channel + the
// route's chat/topic, releases (it holds no lock across the call), then sends.
// On error it logs and disarms — a persistently failing channel should not keep
// the ticker spinning. Runs in the worker goroutine (the run loop's <-typingC).
func (w *RouteWorker) pulseTyping(_ context.Context) {
	defer recoverGoroutine(fmt.Sprintf("worker.pulseTyping chan=%s chat=%d", w.key.Channel, w.key.ChatID))
	if w.broker == nil {
		w.disarmTyping()
		return
	}
	// Silent-loss net (proactive): if the holder has died while we still hold
	// pushes it never handled, re-queue them + notify now rather than waiting for
	// the next inbound to detect the dead claim.
	if holder, ok := w.broker.Routes.Holder(w.key); ok && !holder.IsAlive() {
		w.flushPendingAckFor(holder, "The session exited")
		w.disarmTyping()
		return
	}
	// Belt-and-suspenders bound: if the relay has pulsed maxTypingPulses times
	// without a reply ending the turn, disarm even though the idle timeout is the
	// primary stop. Guards against any future change that re-extends idle on a
	// pulse and would otherwise let "typing…" spin forever.
	w.typingPulses++
	if w.typingPulses > maxTypingPulses {
		log.Printf("typing RELAY CAP chan=%s chat=%d topic=%s: %d consecutive pulses with no reply — disarming relay",
			w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), w.typingPulses-1)
		w.disarmTyping()
		return
	}
	ch, err := w.broker.Channel(w.key.Channel)
	if err != nil {
		w.disarmTyping()
		return
	}
	var topicID *int64
	if w.key.HasTopic {
		t := w.key.TopicID
		topicID = &t
	}
	if err := ch.SendTyping(w.key.ChatID, topicID); err != nil {
		log.Printf("typing PULSE FAIL chan=%s chat=%d topic=%s: %v (disarming relay)",
			w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), err)
		w.disarmTyping()
	}
}

// Submit enqueues a job. Returns false if the worker is stopped or the
// queue is full.
func (w *RouteWorker) Submit(job Job) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopped {
		return false
	}
	isMessage := job.Kind == JobInbound && job.Inbound != nil && !job.Inbound.IsEvent()
	if isMessage {
		w.unstored.Add(1) // before the worker can store it
	}
	select {
	case w.queue <- job:
		return true
	default:
		if isMessage {
			w.unstored.Add(-1)
		}
		return false
	}
}

// accepted is the occurrence of a message that Submit counted.
func accepted(job Job) inboundOccurrence {
	item := occurrence(job.Inbound, job.source, job.attachmentsState)
	item.isCounted = true
	return item
}

// endIdle stops the worker, unless a job came at the very moment its idle time was over. That job would be
// dropped, and only Telegram sends a message again.
func (w *RouteWorker) endIdle() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.queue) > 0 {
		return false
	}
	w.stopped = true
	return true
}

// shutdown runs as a defer from run() on EVERY exit path. It drains the queue
// under w.mu (drainOnShutdown) and then, OUTSIDE the lock, recovers any un-started
// inbound the drain returned.
//
// Loss-freedom (the 2026-08-07 msg-8881 blackout): an un-started JobInbound left in
// the queue when the worker exits was staged in-flight by the poll loop — the
// Telegram offset is HELD at its update and its poll-side dedup entry is RECORDED.
// The drain used to drop it silently on the documented assumption that "Telegram
// redelivers it via the held offset." That is false: the redelivery is dedup-skipped
// (`re-poll skip … still awaiting durable persist`) because nothing forgot the dedup
// entry, so the message stays invisible for the full 5-minute dedup TTL before it
// self-heals by luck. (Trigger: a long synchronous STT flush outlasts the 60s idle
// window, and when it returns the run loop's select races the stale idle-fire against
// the queued inbound and ~50% of the time idle-exits with the inbound un-started.)
//
// markPersistFailed is the exact recovery the durable-Append FAILURE edge already
// uses: it pops the msgToUpdate seam and forgets the poll-side dedup entry WITHOUT
// advancing the offset, so the held-offset redelivery genuinely re-dispatches on the
// next poll (~1s) to a fresh worker. Run OFF w.mu because the broker persist-failed
// callback takes the channel + dedup locks, and coupling the worker lock to that
// path is needless (the drain already made stopped-vs-Submit atomic).
//
// The web chat and boards don't send a message again, so what they left is
// stored here, the way the run loop would have.
func (w *RouteWorker) shutdown() {
	dropped := w.drainOnShutdown()
	if w.broker != nil && w.resender() == "" {
		if len(dropped) > 0 {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			w.flushOccurrences(ctx, dropped)
			w.disarmTyping()
			w.disableAttemptTimer()
		}
		return
	}
	for _, item := range dropped {
		w.markPersistFailed(item.Inbound)
	}
}

// drainOnShutdown makes "worker exiting" and "Submit accepting" mutually exclusive
// (A1). Under w.mu it (1) sets w.stopped so any concurrent/subsequent Submit returns
// false instead of pushing a job into the buffer of a worker whose run goroutine has
// already returned, (2) drains every job still queued — replying errWorkerStopped to
// each result-channel-bearing job so a caller blocked on <-resultCh is never stranded
// (the original fetch_queue/attach-backlog wedge) — and (3) RETURNS the un-started
// ordinary-message inbounds so shutdown() can recover them off-lock. Submit also takes
// w.mu, so the set+drain is atomic with respect to enqueue: after this returns, the
// queue is empty and no further job can be enqueued.
//
// Loss-freedom (W1 Watch-out #4): the drain MUST NOT mark any inbound update_id done,
// consume any queue line, or advance any Telegram offset. It only replies errors to
// ResultCh-bearing jobs and collects JobInbound for the caller's recovery (which
// holds the offset, or stores what nobody sends again). JobConsume / JobRelease
// carry no ResultCh and are dropped silently — they remain durable backlog / are
// release signals. Events carry no persistence and are not collected. Never fake-ack.
//
// Idempotent: setting w.stopped when already set is a no-op, but the drain ALWAYS
// runs — a job can slip into the queue between Stop()'s set and run()'s exit (or a
// direct shutdown() call after Stop), and that job must still be drained.
func (w *RouteWorker) drainOnShutdown() []inboundOccurrence {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stopped = true
	var dropped []inboundOccurrence
	for {
		select {
		case job := <-w.queue:
			// ResultCh-bearing jobs (JobFetch / JobOutbound / JobBacklog / the
			// three JobDrain* steps) get an errWorkerStopped reply so
			// a blocked caller is never stranded. This is what lets the drain's
			// Steps B/C block INDEFINITELY on their result channels (drain.go, B1):
			// a stopped worker reliably answers instead of wedging the drain goroutine
			// forever. JobConsume / JobRelease carry no ResultCh and no case below —
			// they drop silently (durable backlog / release signal). A JobInbound is
			// COLLECTED (not dropped) so shutdown() recovers it — see that method.
			switch job.Kind {
			case JobInbound:
				// An un-started inbound: shutdown() recovers ordinary messages.
				// Events are never persisted (no seam; offset already marked done
				// in dispatchUpdate), so they need no recovery.
				if job.Inbound != nil && !job.Inbound.IsEvent() {
					dropped = append(dropped, accepted(job))
				}
			case JobFetch:
				if job.Fetch != nil && job.Fetch.ResultCh != nil {
					select {
					case job.Fetch.ResultCh <- FetchResult{Err: errWorkerStopped}:
					default:
					}
				}
			case JobOutbound:
				if job.Outbound != nil && job.Outbound.ResultCh != nil {
					select {
					case job.Outbound.ResultCh <- OutboundResult{Err: errWorkerStopped}:
					default:
					}
				}
			case JobBacklog:
				if job.Backlog != nil && job.Backlog.ResultCh != nil {
					select {
					case job.Backlog.ResultCh <- BacklogResult{Err: errWorkerStopped}:
					default:
					}
				}
			case JobDrainPeek:
				if job.DrainPeek != nil && job.DrainPeek.ResultCh != nil {
					select {
					case job.DrainPeek.ResultCh <- DrainPeekResult{Err: errWorkerStopped}:
					default:
					}
				}
			case JobDrainAppend:
				if job.DrainAppend != nil && job.DrainAppend.ResultCh != nil {
					select {
					case job.DrainAppend.ResultCh <- DrainAppendResult{Err: errWorkerStopped}:
					default:
					}
				}
			case JobDrainRemove:
				if job.DrainRemove != nil && job.DrainRemove.ResultCh != nil {
					select {
					case job.DrainRemove.ResultCh <- DrainRemoveResult{Err: errWorkerStopped}:
					default:
					}
				}
			case JobUpload:
				job.Upload.answer(errWorkerStopped)
			case JobResolveVoice:
				// The scheduler counted every accepted resolve job in its own
				// WaitGroup. If idle/shutdown wins before this job starts, release
				// that count and make the same resolve eligible on a fresh worker.
				if w.broker != nil && w.broker.Voice != nil {
					w.broker.Voice.resolveJobDropped(job.ResolveVoice)
				}
			}
		default:
			return dropped
		}
	}
}

// Stop signals the worker to drain and exit. Idempotent.
func (w *RouteWorker) Stop() {
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		return
	}
	w.stopped = true
	w.mu.Unlock()
	w.cancel()
	<-w.done
}

// Done returns a channel that closes when the worker has exited.
func (w *RouteWorker) Done() <-chan struct{} { return w.done }

var errOutboundNotImpl = workerErr("worker has no broker reference")

// errWorkerStopped is the error replied to every result-channel-bearing job that
// shutdown() drains when run() exits with the job still queued (A1). The caller
// (handleFetch/handleToolCall/attach-backlog/retranscribe-refresh) returns this
// as a clean error rather than wedging on a never-answered channel.
var errWorkerStopped = workerErr("worker stopped before job ran")

type workerErr string

func (e workerErr) Error() string { return string(e) }

func (w *RouteWorker) sttPrefix(chanName string) string {
	if w.broker == nil || w.broker.Mappings() == nil {
		return "[Transcribed voice]: "
	}
	cc, ok := w.broker.Mappings().Channels[chanName]
	if !ok || cc.STTPrefix == "" {
		return "[Transcribed voice]: "
	}
	return cc.STTPrefix
}

func (w *RouteWorker) debounceWindow() time.Duration {
	if w.key.Channel == channel.BoardChannelName {
		return 0 // each board act goes alone; no stanza changes it (mappings.Validate refuses a board stanza)
	}
	if w.broker != nil && w.broker.Mappings() != nil {
		if cc, ok := w.broker.Mappings().Channels[w.key.Channel]; ok && cc.DebounceMS > 0 {
			return time.Duration(cc.DebounceMS) * time.Millisecond
		}
	}
	return defaultDebounceWindow
}

func (w *RouteWorker) debounceMaxMessages() int {
	if w.broker == nil || w.broker.Mappings() == nil {
		return defaultDebounceMaxMsgs
	}
	cc, ok := w.broker.Mappings().Channels[w.key.Channel]
	if !ok || cc.DebounceMaxMessages <= 0 {
		return defaultDebounceMaxMsgs
	}
	return cc.DebounceMaxMessages
}

// retirePendingRecords removes explicitly fetched, drained or receipt-confirmed sources,
// preserving the other rows of a merged delivery for holder-death recovery.
func (w *RouteWorker) retirePendingRecords(ids []string) {
	retired := make(map[string]bool, len(ids))
	for _, id := range ids {
		if id != "" {
			retired[id] = true
		}
	}
	kept := w.pendingAck[:0]
	for _, pending := range w.pendingAck {
		sources, recordIDs := pending.sources[:0], pending.ids[:0]
		for i, source := range pending.sources {
			id := ""
			if i < len(pending.ids) {
				id = pending.ids[i]
			}
			if retired[id] {
				continue
			}
			sources = append(sources, source)
			recordIDs = append(recordIDs, id)
		}
		pending.sources, pending.ids = sources, recordIDs
		if len(sources) > 0 {
			kept = append(kept, pending)
		}
	}
	w.pendingAck = kept
}

// PeekTracked and Consume are separate reads; only retire rows returned by both.
func (w *RouteWorker) retireConsumedRecords(msgs []c3types.Inbound, records []queue.TrackedInbound) {
	var ids []string
	for i, row := range records {
		if i < len(msgs) {
			msgs[i].ConsumedRecordID = row.RecordID
			ids = append(ids, row.RecordID)
		}
	}
	w.retirePendingRecords(ids)
}
