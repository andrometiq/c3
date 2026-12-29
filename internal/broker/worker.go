package broker

import (
	"context"
	"fmt"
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
	// StoredCh, when non-nil on a JobInbound, receives the durable-store result
	// as soon as accept finishes storing the message (before debounce or
	// downstream delivery), or errWorkerStopped if the worker exits before
	// storing it.
	StoredCh     chan<- error
	Outbound     *OutboundJob
	Fetch        *FetchJob
	Consume      *ConsumeJob
	Backlog      *BacklogJob
	DrainPeek    *DrainPeekJob
	DrainAppend  *DrainAppendJob
	DrainRemove  *DrainRemoveJob
	ResolveVoice *ResolveVoiceJob
	Upload       *UploadJob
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
// Inbound debouncing: spec §7.3 — store each message as it comes, collect up to
// debounceMax messages or debounceWindow time, whichever comes first, then
// forward them as a single merged Inbound (concatenated text, latest message_id,
// sum of attachments).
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

	// batch is what the current window has collected; see accept and release.
	batch      []batched
	windowEnds time.Time
	takeover   []batched // what the route's last worker had collected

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
	// the worker's single run goroutine (store), so it needs no lock.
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
	// was EMPTY before store appended them. It is not: the push path right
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
	// read+written ONLY on the serial run goroutine (deliver), so the swap is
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
	if broker != nil {
		w.takeover = broker.collecting.left(key)
	}
	go w.run(ctx)
	return w
}

func (w *RouteWorker) run(ctx context.Context) {
	isLeft := false
	var receipts []Job
	defer func() {
		close(w.done) // only from now on does the pool start the next worker
		for _, job := range receipts {
			w.broker.Workers.Submit(w.key, job)
		}
		if isLeft {
			w.broker.wakeDelivery(w.key)
		}
	}()
	// A1: drain BEFORE done closes. Deferred LIFO ⇒ shutdown() runs first, then
	// close(w.done). This ordering is load-bearing for A2: when WorkerPool.Submit /
	// the reaper observe done closed, `stopped` is already true and the queue is
	// already drained, so a stopped worker's Submit reliably returns false (never
	// strands) and Submit's respawn loop terminates. shutdown runs on EVERY exit
	// path (ctx.Done, idleTimer, queue-closed, JobRelease) and even on a recovered
	// panic (recoverGoroutine below runs first, then this).
	defer func() { isLeft, receipts = w.shutdown() }()
	defer func() {
		if w.attemptWriteCancel != nil {
			w.attemptWriteCancel()
		}
	}()
	// Backstop: a panic in the run-loop machinery (outside the per-method guards
	// below) is recovered + logged instead of crashing the whole broker. The
	// worker then exits cleanly (done closes); WorkerPool.Submit respawns a fresh
	// worker on the next job for this route. The per-method guards on the
	// panic-prone work (store/deliver/flushEvent/dispatchOutbound/pulseTyping)
	// keep THIS worker alive for the common case; this only catches the rest.
	defer recoverGoroutine("worker.run")
	// Ensure the typing ticker is stopped on any exit (ctx cancel, idle,
	// release, queue close) so it never leaks past the worker's life.
	defer w.disarmTyping()
	defer w.disableAttemptTimer()

	if len(w.takeover) > 0 && ctx.Err() == nil {
		w.batch, w.takeover = w.takeover, nil
		w.release(ctx)
	}

	idleTimer := time.NewTimer(w.idle) // after the takeover, which can take longer than that
	defer idleTimer.Stop()
	var debTimer *time.Timer
	var debC <-chan time.Time
	overtime := 0 // of the jobs that waited when the window ended, how many are still to come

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
		flushed := len(w.batch) > 0
		w.release(ctx)
		overtime = 0
		if debTimer != nil {
			debTimer.Stop()
			debTimer = nil
		}
		debC = nil
		// A flush can block this goroutine for a long time and outlast the idle window,
		// leaving a stale idleTimer fire buffered. Reset AFTER the work so the next
		// select does not race that stale fire against work that arrived DURING the
		// flush (the msg-8881 stranded-inbound trigger, and the P2-6 covered-record-
		// lost duplicate). Centralized here so EVERY flush-and-continue arm — debounce
		// timer, idle timer, event, max-count — is covered (Codex review 1, F9).
		if flushed {
			resetIdle()
		}
	}

	for {
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-idleTimer.C:
			if len(w.batch) > 0 {
				flushDeb()
				continue // the receipt for this push comes to this worker
			}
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
			// A slow disk stretches the arrival of a burst beyond the window. What
			// already waits here still belongs to it; only that, so it has an end.
			debC = nil
			if overtime = len(w.queue); overtime == 0 {
				flushDeb()
			}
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
				return
			}
			resetIdle()
			isLast := overtime == 1
			overtime = max(0, overtime-1)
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
					answerStored(job.StoredCh, workerErr("nil inbound"))
					break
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
					answerStored(job.StoredCh, nil)
					break
				}
				err := w.acceptItem(accepted(job), w.resender(), job.StoredCh != nil)
				answerStored(job.StoredCh, err)
				if err != nil {
					break
				}
				isLoneVoice := len(w.batch) == 1 && len(w.batch[0].voices) > 0
				if w.debounceWindow() <= 0 || len(w.batch) >= w.debounceMaxMessages() || isLoneVoice {
					flushDeb()
				} else if debTimer == nil && len(w.batch) > 0 {
					debTimer = time.NewTimer(time.Until(w.windowEnds))
					debC = debTimer.C
				}
			case JobUpload:
				flushDeb() // never merged with what the user typed meanwhile
				w.handleUpload(ctx, job.Upload)
			case JobOutbound:
				if len(w.batch) > 0 && !time.Now().Before(w.windowEnds) {
					flushDeb() // the send can take long
				}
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
				flushDeb() // or the drained rows are hidden behind the window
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
			if isLast {
				flushDeb()
			}
		}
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
// self-heals by luck. (Trigger: a long flush outlasts the 60s idle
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
// stored here, and joins what the last window collected. All that is for the next
// worker, after a stop for the next broker: receipts and attempts would find this
// one gone. isLeft says that there is some. receipts still count there: the
// broker keeps the attempts.
type droppedInbound struct {
	item     inboundOccurrence
	storedCh chan<- error
}

func answerStored(ch chan<- error, err error) {
	if ch == nil {
		return
	}
	select {
	case ch <- err:
	default:
	}
}

func answerStoredStopped(ch chan<- error) {
	answerStored(ch, fmt.Errorf("%w: %v", channel.ErrEmitBusy, errWorkerStopped))
}

func (w *RouteWorker) shutdown() (isLeft bool, receipts []Job) {
	dropped, receipts := w.drainOnShutdown()
	if w.broker == nil {
		for _, d := range dropped {
			answerStoredStopped(d.storedCh)
		}
		return false, nil
	}
	isSentAgain := false // after a stop, Telegram also sends what came behind a message that was given back
	for _, d := range dropped {
		item := d.item
		if item.IsEvent() {
			if isSentAgain {
				answerStoredStopped(d.storedCh)
				continue
			}
			if err := w.storeEvent(item.Inbound, eventMessage(item.Inbound)); err != nil {
				w.noteEventStorageFailure(item.Inbound, err)
				answerStored(d.storedCh, err)
			} else {
				isLeft = true
				answerStored(d.storedCh, nil)
			}
		} else if resender := w.resender(); resender == "" {
			err := w.acceptItem(item, resender, d.storedCh != nil)
			answerStored(d.storedCh, err)
		} else {
			w.markPersistFailed(item.Inbound)
			answerStoredStopped(d.storedCh)
			isSentAgain = w.broker.Workers.ctx.Err() != nil
		}
	}
	return isLeft || len(w.batch) > 0, receipts
}

// drainOnShutdown makes "worker exiting" and "Submit accepting" mutually exclusive
// (A1). Under w.mu it (1) sets w.stopped so any concurrent/subsequent Submit returns
// false instead of pushing a job into the buffer of a worker whose run goroutine has
// already returned, (2) drains every job still queued — replying errWorkerStopped to
// each result-channel-bearing job so a caller blocked on <-resultCh is never stranded
// (the original fetch_queue/attach-backlog wedge) — and (3) RETURNS the un-started
// ordinary-message inbounds so shutdown() can recover them off-lock, and the receipts
// for the next worker. Submit also takes w.mu, so the set+drain is atomic with respect
// to enqueue: after this returns, the queue is empty and no further job can be enqueued.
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
func (w *RouteWorker) drainOnShutdown() (dropped []droppedInbound, receipts []Job) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stopped = true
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
				// But a tap for the agent can be stored, and nobody taps twice.
				if job.Inbound != nil && (!job.Inbound.IsEvent() || isAgentTap(job.Inbound)) {
					dropped = append(dropped, droppedInbound{item: accepted(job), storedCh: job.StoredCh})
				} else {
					answerStoredStopped(job.StoredCh)
				}
			case JobAttemptResult:
				receipts = append(receipts, job)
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
			return dropped, receipts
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
