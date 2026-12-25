package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/queue"
)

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
		ConvKind: in.ConvKind, V: in.V, FromPage: isBoardFromPageInbound(&in),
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
		Notice: c3types.NoticeWarning,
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
