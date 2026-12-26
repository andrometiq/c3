package broker

import (
	"context"
	"fmt"
	"log"
	"strings"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/intake"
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
				log.Printf("queue append FAIL chan=%s chat=%d topic=%s msg=%d: %v — resender=%q — kind=%s len=%d",
					w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID, err, resender, messageKind(in), len(in.Text))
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
		out.FromPage = out.FromPage || isBoardFromPageInbound(in)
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
		Text: text, Notice: c3types.NoticeWarning,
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
