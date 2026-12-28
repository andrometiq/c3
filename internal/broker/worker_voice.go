package broker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/queue"
)

func lateVoiceOrderNotice(messageID, afterMessageID int64) string {
	return fmt.Sprintf(c3types.LateVoiceMark+"message_id=%d was spoken before message_id=%d but is being delivered after it]",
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

// enqueueVoiceReadback preserves the existing off-critical-path FIFO chain, but
// its trigger is now the terminal enrichment resolve rather than inline STT.
// Readback remains additive and non-fatal: it can never affect durable text,
// delivery, or source-offset progress.
func (w *RouteWorker) reserveVoiceReadback() voiceEchoReservation {
	echo := voiceEchoReservation{prev: w.prevEchoDone, mine: make(chan struct{})}
	w.prevEchoDone = echo.mine
	return echo
}

func (w *RouteWorker) enqueueVoiceReadback(ctx context.Context, in *c3types.Inbound, transcript, failNotice string, echo voiceEchoReservation, live *voiceLive) {
	if in == nil || (transcript == "" && failNotice == "") {
		live.close()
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
		defer close(echo.mine)
		defer recoverGoroutine("echoReadback")
		msgID := live.take(ctx)
		if msgID == 0 {
			select {
			case <-echo.prev:
			case <-ctx.Done():
				if inCopy.Channel == "telegram" {
					w.finishTelegramReadbackNotice()
				}
				return
			}
		}
		func() {
			if inCopy.Channel == "telegram" {
				defer w.finishTelegramReadbackNotice()
			}
			w.echoReadbackMessage(&inCopy, transcript, failNotice, msgID)
		}()
		if msgID != 0 {
			// Pass the FIFO chain on only after earlier notes have finished, so a
			// later note without a live message cannot overtake an earlier one.
			select {
			case <-echo.prev:
			case <-ctx.Done():
			}
		}
	}()
}

func (w *RouteWorker) finishTelegramReadbackNotice() {
	w.broker.notices.mu.Lock()
	w.broker.notices.routes[w.key].readbacks--
	w.broker.notices.mu.Unlock()
	if holder, _ := w.broker.Routes.Holder(w.key); w.broker.isAsleep(holder) {
		w.broker.evaluateNotices(w.key, false) // the line about that waited for the readback
	}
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
	w.echoReadbackMessage(in, transcript, failNotice, 0)
}

func (w *RouteWorker) echoReadbackMessage(in *c3types.Inbound, transcript, failNotice string, msgID int64) {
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
		} else if holder, _ := w.broker.Routes.Holder(w.key); !w.broker.isAsleep(holder) && !w.broker.offersT3(w.key) { // or the line about that comes, or the card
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
	rb, hasReadback := ch.(channel.ReadbackSender)
	hasTranscript := hasReadback && transcript != "" && !isSTTFailureMarker(transcript)
	// When one part failed and another has words, the words take the live
	// message and the failure notice goes as its own reply.
	noticeMsgID := msgID
	if hasTranscript {
		noticeMsgID = 0
	}
	// Failure notice and transcript readback are INDEPENDENT, not either/or. One
	// message can carry several voice attachments (a rich message decodes its
	// blocks in order), so one can transcribe while another fails — and the human
	// must hear about both. Every failed attachment contributes its notice at the
	// call site, so this no longer infers one from an empty transcript: what to
	// say is decided where the failures are known, not here. With a single voice
	// note exactly one of these fires, which is the behavior this has always had.
	if failNotice != "" {
		if serr := sendVoiceNotice(ch, in, failureStatus(failNotice), failNotice, heldSuffix, noticeMsgID); serr != nil {
			log.Printf("readback notice chan=%s chat=%d topic=%s msg=%d: send failed (non-fatal): %v",
				w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID, serr)
		} else {
			hasSent = true
		}
	}
	if !hasTranscript {
		return
	}
	if id, name := guestOf(w.broker.Mappings(), in.Sender); id != "" {
		transcript = "[" + c3types.GuestLabel(name) + "] " + transcript // the post is the bot's, and somebody may quote it
	}
	args := c3types.ReadbackArgs{
		ChatID: in.ChatID, ReplyTo: &in.MessageID, TopicID: in.TopicID,
		Transcript: c3types.WithTestInjectionMarker(in, transcript),
		Message:    msgID,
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
// SendReply, which the session's replies take), else editing its live
// "Transcribing…" message when present, or as a reply quoting it.
func sendVoiceNotice(ch channel.Channel, in *c3types.Inbound, status, notice, suffix string, msgID int64) error {
	if statusSender, ok := ch.(channel.VoiceStatusSender); ok {
		return statusSender.SendVoiceStatus(c3types.VoiceStatusArgs{
			ChatID: in.ChatID, TopicID: in.TopicID, MessageID: in.MessageID, Status: status, Text: notice,
		})
	}
	text := c3types.WithTestInjectionMarker(in, notice) + suffix
	if msgID != 0 {
		editArgs := c3types.EditArgs{
			Channel: in.Channel, ChatID: in.ChatID, MessageID: msgID, Text: text,
		}
		_, editErr := ch.EditMessage(editArgs)
		if editErr == nil {
			return nil
		}
		_, err := ch.SendReply(c3types.ReplyArgs{
			Channel: in.Channel, ChatID: in.ChatID, TopicID: in.TopicID, ReplyTo: &in.MessageID,
			Text: text,
		})
		if err == nil {
			go removeLiveMessage(ch, in.ChatID, msgID)
			return nil
		}
		if errors.Is(editErr, channel.ErrRefused) {
			go removeLiveMessage(ch, in.ChatID, msgID)
		} else {
			go retryVoiceNoticeEdit(ch, editArgs)
		}
		return err
	}
	_, err := ch.SendReply(c3types.ReplyArgs{
		Channel: in.Channel, ChatID: in.ChatID, TopicID: in.TopicID, ReplyTo: &in.MessageID,
		Text: text,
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

const voiceTranscriptTooLargeText = "⚠️ [C3] Voice transcription was too large to store (over the %d-byte record limit) — ask the sender to resend it in shorter parts."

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

	if target.recordID == "" && !scheduler.hasTarget(job.Key, "") {
		// The window of its row ended after this job went out, and the row has a target
		// of its own now. The next job brings the words to that one, and only there.
		return true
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
		w.forgetVoice(recordID, job.FileID)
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
		group.live.close()
		w.enqueueVoiceReadback(ctx, in, group.echoTranscript(), group.failNotice(), group.echo, group.live)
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
		Timestamp: time.Now(), ConvKind: source.ConvKind, FromPage: isBoardFromPageInbound(&source),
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
