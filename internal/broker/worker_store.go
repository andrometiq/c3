package broker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/queue"
)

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

// release ends the window: the batch goes through the plugin pipeline and to the
// session as a single ipc.OpInbound.
//
// Merge rules (spec §7.3):
//   - A guest's message is never merged.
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
func (w *RouteWorker) release(ctx context.Context) {
	if w.broker == nil {
		return
	}
	for len(w.batch) > 0 {
		// A guest's message always travels alone: merged, their words would arrive
		// under the name of whoever wrote last.
		// So does each message where there is no window, as on a board.
		n := 1
		if w.debounceWindow() > 0 && !w.broker.isFromGuest(w.batch[0].Inbound) {
			for n < len(w.batch) && !w.broker.isFromGuest(w.batch[n].Inbound) {
				n++
			}
		}
		part := w.batch[:n]
		w.batch = w.batch[n:] // before the delivery: whatever goes wrong there, it is not tried twice
		w.markCollecting()
		w.deliver(ctx, part)
	}
}

// markCollecting is the only place that says which rows are collecting: always
// those of the batch.
func (w *RouteWorker) markCollecting() {
	w.broker.collecting.set(w.key, w.batch, w.windowEnds.Add(collectingGrace))
}

func batchIDs(batch []batched) []string {
	var ids []string
	for _, m := range batch {
		if m.recordID != "" {
			ids = append(ids, m.recordID)
		}
	}
	return ids
}

// forgetVoice is for words that come before the window ends: the session can ask
// for them, and the recovery at the start can see a new voice note before it is
// marked, and schedule it too.
// Scheduled again at the end of the window, they would come twice. A note whose
// words are all there gets its own push, and leaves the batch.
func (w *RouteWorker) forgetVoice(recordID, fileID string) {
	i := slices.IndexFunc(w.batch, func(m batched) bool { return m.recordID == recordID && len(m.voices) > 0 })
	if i < 0 {
		return
	}
	m := &w.batch[i]
	m.voices = slices.DeleteFunc(m.voices, func(a c3types.Attachment) bool { return a.FileID == fileID })
	if len(m.voices) == 0 {
		w.batch = slices.Delete(w.batch, i, i+1)
	}
	w.markCollecting()
}

// offer tells the route's holder, or the topic, what waits in the queue now.
func (w *RouteWorker) offer(ctx context.Context) {
	if s, _ := w.broker.Routes.Holder(w.key); s.negotiated() {
		w.scheduleAttempt(ctx, true)
	} else {
		w.broker.evaluateNotices(w.key, true)
	}
}

// batched is a message between its store and its delivery.
type batched struct {
	inboundOccurrence                      // source and states are those of the stored row
	recordID          string               // "" when it isn't in the queue file
	voices            []c3types.Attachment // their words come later, in a push of their own
	voiceNotice       string               // for the sender: a voice note that has no file
}

// accept stores a message and adds it to the batch. resender names who sends a
// message again that could not be stored, so that it must not go to the session
// before that; "" when nobody does.
func (w *RouteWorker) accept(item inboundOccurrence, resender string) {
	_ = w.acceptItem(item, resender, false)
}

// acceptItem is accept with durable-caller reporting: when requireDurable is
// true, a storage failure (including a disabled queue) returns the error
// without forwarding an unstored message or posting a chat warning, because the
// waiting HTTP caller refuses acceptance and surfaces the error directly.
func (w *RouteWorker) acceptItem(item inboundOccurrence, resender string, requireDurable bool) (err error) {
	if w.broker == nil {
		if requireDurable {
			return errors.New("broker unavailable")
		}
		return nil
	}
	defer recoverGoroutineThen("worker.accept", func() {
		err = errors.New("internal panic")
	})
	isDone, queuedNotice := w.broker.passesAsleep(w.key, item.Inbound)
	if isDone {
		w.noteStored(item)
		w.markPersisted(item.Inbound)
		return nil
	}
	started := time.Now() // the store is part of the window
	m, err := w.store(item, requireDurable)
	if err != nil {
		w.noteUnstored(item.Inbound, err, resender, !requireDurable)
		if requireDurable || resender != "" || len(m.voices) > 0 {
			return err
		}
		m = &batched{inboundOccurrence: item} // the live session is this message's only chance
	}
	if m == nil {
		return nil // stored before
	}
	if queuedNotice != "" && err == nil {
		w.broker.sayOfSleep(w.key, queuedNotice, nil)
	}
	if len(w.batch) == 0 {
		w.windowEnds = started.Add(w.debounceWindow())
	}
	w.batch = append(w.batch, *m)
	w.markCollecting()
	return nil
}

func (w *RouteWorker) noteUnstored(in *c3types.Inbound, err error, resender string, sendNotice bool) {
	log.Printf("queue append FAIL chan=%s chat=%d topic=%s msg=%d: %v — resender=%q — kind=%s len=%d",
		w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID, err, resender, messageKind(in), len(in.Text))
	// The offset holds, so Telegram sends the update again. Forget it in the poll
	// loop's dedup too, or it is skipped there until its entry runs out.
	w.markPersistFailed(in)
	if !sendNotice {
		return
	}
	// Cooldown'd, so a stuck disk doesn't spam.
	w.notePersistFailure(resender)
}

// store writes a message into the route's queue file. From then on it is safe,
// and Telegram's offset may pass it; an error means that it may not. Voice notes
// are stored with placeholders and what is still pending: nothing here waits for
// speech to text. The row is nil, without an error, for a message that was
// stored before.
func (w *RouteWorker) store(item inboundOccurrence, requireDurable bool) (m *batched, err error) {
	in := item.Inbound
	m = &batched{inboundOccurrence: item}
	noteStored := sync.OnceFunc(func() { w.noteStored(item) })
	defer noteStored() // on every way out
	defer recoverGoroutineThen("worker.store", func() {
		if m.recordID == "" { // with a row it is stored, whatever failed after that
			err = errors.New("internal panic")
		}
	})
	var pending []string
	for _, att := range voiceAttachments(in) {
		if att.FileID == "" {
			// Without a file ID there is nothing to schedule by. Fail visibly here
			// instead of creating a row that stays pending for ever.
			in.Text = appendVoiceMarker(in.Text, sttFailureText(att, "missing_file_id", ""))
			m.voiceNotice = sttFailureNotice
			continue
		}
		in.Text = appendVoiceMarker(in.Text, voicePendingText(att.FileID))
		m.voices = append(m.voices, att)
		pending = append(pending, att.FileID)
	}
	if w.broker.Queue == nil {
		if requireDurable {
			return m, errors.New("durable queue is unavailable")
		}
		// No durable copy: hold the Telegram frontier for a replay after a restart
		// with a working queue. The poll loop's dedup stays, so redeliveries stay
		// paced. Live delivery is best effort.
		w.broker.notifyPersistFrozen(in)
		return m, nil
	}
	// Telegram sends a message again until the offset has passed it, and this worker
	// remembers what it stored. After a crash between the append and the offset
	// nobody does, and the message gets a second row. An EDIT is exempt: it reuses
	// the id with other content, and suppressing it would acknowledge the correction
	// to Telegram without keeping it. Two rows may share an id.
	if w.dedup != nil && !in.Edited && w.dedup.alreadySeen(in.MessageID) {
		log.Printf("dedup chan=%s chat=%d topic=%s msg=%d: already delivered, suppressing replay",
			w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID)
		noteStored()
		// The first copy is on disk, but this one's update is still in flight: without
		// this the offset would stand before it for ever.
		w.markPersisted(in)
		return nil, nil
	}
	qrk := queueRouteKey(w.key)
	row, err := w.broker.Queue.AppendArrived(qrk, in, item.source, item.attachmentsState, pending...)
	noteStored() // or it failed, which has its own log line
	if err != nil {
		return m, err // not recorded as seen: it must be stored when it comes again
	}
	m.recordID, m.source, m.attachmentsState = row.RecordID, row.Source, row.AttachmentsState
	w.markPersisted(in)
	if w.dedup != nil {
		w.dedup.record(in.MessageID) // of an edit too: it has the whole text, so nobody misses an original that comes after it
	}
	w.evictIfOverCap(qrk)
	return m, nil
}

// deliver starts speech to text for the voice notes of batch, and sends the rest
// to the session as one push that names exactly the rows it covers. A row whose
// voice notes are pending waits in the queue for its own push.
func (w *RouteWorker) deliver(ctx context.Context, batch []batched) {
	defer recoverGoroutine(fmt.Sprintf("worker.deliver chan=%s chat=%d", w.key.Channel, w.key.ChatID))
	isDropped := false
	defer func() {
		if !isDropped { // but after a panic
			w.offer(ctx)
		}
	}()
	var ready []*c3types.Inbound
	var ids []string
	var sources, unstored []inboundOccurrence
	for i := range batch {
		m := &batch[i]
		in := m.Inbound
		// Before any voice work can end out of order. It only labels a late note,
		// and never holds anything back.
		w.observeTelegramOrder(in)
		if len(m.voices) > 0 {
			echo := w.reserveVoiceReadback()
			if !w.broker.Voice.scheduleAutoIntake(w.key, m.recordID, *in, m.voices, m.voiceNotice, echo, m.source, m.attachmentsState) {
				close(echo.mine)
				log.Printf("voice scheduler: admission stopped chan=%s chat=%d topic=%s msg=%d record=%q — a stored row will recover on restart",
					w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID, m.recordID)
			}
			continue
		}
		if m.voiceNotice != "" {
			w.enqueueVoiceReadback(ctx, in, "", m.voiceNotice, w.reserveVoiceReadback(), nil)
		}
		ready = append(ready, in)
		if item := occurrence(in, m.source, m.attachmentsState); m.recordID != "" {
			sources, ids = append(sources, item), append(ids, m.recordID)
		} else {
			unstored = append(unstored, item)
		}
	}
	if len(ready) == 0 {
		return
	}
	merged := mergeBatch(ready)
	if w.broker.Plugins != nil {
		if merged = w.broker.Plugins.FireOnInbound(ctx, merged); merged == nil {
			isDropped = true
			return
		}
	}
	// The unstored ones go last, since ids names the others by position. A push
	// covers what was stored: with more, its receipt would remove older rows.
	w.forwardOccurrences(ctx, merged, append(sources, unstored...), len(ids), ids, true)
}

// flushEvent forwards a single synthesized channel EVENT (poll_result /
// reaction / callback) through delivery. Render-incapable holders receive a
// durable text description instead of a direct push. CB-1: events are NEVER
// debounce-merged with text and NEVER run through the voice/STT substitution —
// they are delivered intact and on their own. The OnInbound plugin chain still
// runs (so a plugin can observe/drop an event), but the voice step in
// store is skipped entirely. An event whose chain returns nil is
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
		// Auto-mode approval cards, the owner's cards and questions, /t3's and the watches': same rule.
		if strings.HasPrefix(cb.Data, ownerCardPrefix) {
			w.broker.resolveOwnerCard(w.key, cb)
			return
		}
		if strings.HasPrefix(cb.Data, t3CardPrefix) {
			w.broker.resolveT3Card(w.key, cb)
			return
		}
		if strings.HasPrefix(cb.Data, watchCardPrefix) {
			w.broker.resolveWatchTap(w.key, cb)
			return
		}
		if strings.HasPrefix(cb.Data, c3types.CallbackPrefixSleep) {
			w.broker.resolveSleepTap(w.key, *ev)
			return
		}
		if strings.HasPrefix(cb.Data, c3types.CallbackPrefixMove) {
			w.broker.resolveMoveTap(w.key, cb)
			return
		}
		if strings.HasPrefix(cb.Data, ownerAskPrefix) {
			w.broker.resolveOwnerAsk(w.key, cb)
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

// mergeBatch collapses a batch of inbounds into one. See release for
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
		isFromPage := isBoardFromPageInbound(in)
		out.FromPage = out.FromPage || isFromPage
		out.Merged = append(out.Merged, c3types.MergedSource{
			MessageID:     in.MessageID,
			Sender:        in.Sender,
			Text:          in.Text,
			ForwardOrigin: in.ForwardOrigin,
			FromPage:      isFromPage,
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
	if resender == "C3" {
		w.noteStorageFailure("⚠️ Could not store this (storage error). An upload was NOT lost; C3 will redeliver it. A command's card says if it was sent. Check the broker host's disk.")
		return
	}
	w.noteStorageFailure("⚠️ Could not persist a received message (storage error) — it was NOT lost; " + resender + " will redeliver it. Check the broker host's disk.")
}

// resender names who sends the route's ordinary messages again; see accept.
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
	w.warn(text)
}

func (w *RouteWorker) warn(text string) {
	_, _ = w.broker.sendNotice(c3types.ReplyArgs{
		Channel: w.key.Channel, ChatID: w.key.ChatID, TopicID: topicPointer(w.key),
		Text: text, Notice: c3types.NoticeWarning,
	})
}

// evictIfOverCap enforces the per-route cap. On a drop it logs + sends ONE
// Telegram notice (never silent). Errors are logged, not fatal.
func (w *RouteWorker) evictIfOverCap(qrk queue.RouteKey) {
	if w.broker.Queue.IsUnderCap(qrk) {
		return // the usual case, and it reads nothing
	}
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
		Text:   evictionNotice(aged, overCount, remaining, countErr, w.broker.Queue.RetentionDir() != ""),
		Notice: c3types.NoticeWarning,
	})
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
