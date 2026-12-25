package broker

import (
	"context"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/queue"
)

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
				log.Printf("deliver FAIL chan=%s chat=%d topic=%s msg=%d to cli=%s pid=%d: %v — %s, nothing stored — kind=%s len=%d",
					w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID,
					holder.CLI, holder.PID, err, degradedHoldLogPhrase, messageKind(in), len(in.Text))
				// The source update stays at Telegram without a local durable
				// copy. Explain replay on the same route, cooldown-gated like
				// the no-claim degraded path.
				if _, chErr := w.broker.Channel(in.Channel); chErr == nil &&
					(w.broker.Fallbacks == nil || w.broker.Fallbacks.ShouldSend(w.key)) {
					if _, sendErr := w.broker.sendNotice(c3types.ReplyArgs{
						Channel: in.Channel, ChatID: in.ChatID, TopicID: in.TopicID,
						Text: heldDegradedText(), Notice: c3types.NoticeWarning,
					}); sendErr != nil {
						log.Printf("deliver degraded-warning FAIL chan=%s chat=%d topic=%s msg=%d: %v",
							w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID, sendErr)
					}
				}
			} else {
				log.Printf("deliver FAIL chan=%s chat=%d topic=%s msg=%d to cli=%s pid=%d: %v — kind=%s len=%d",
					w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID,
					holder.CLI, holder.PID, err, messageKind(in), len(in.Text))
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
	// Without a session a tap or a reaction means nothing any more. The result of
	// a poll does, and it comes only once, so it waits like a message.
	if in.Kind == c3types.InboundPollResult && w.convertEvent(ctx, in) {
		return
	}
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
		_, err = w.broker.sendNotice(c3types.ReplyArgs{Channel: in.Channel, ChatID: in.ChatID, TopicID: in.TopicID, Text: heldDegradedText(), Notice: c3types.NoticeWarning})
		if err != nil {
			log.Printf("hold degraded notice failed: %v", err)
		}
	}
	log.Printf("hold chan=%s chat=%d topic=%s msg=%d: %s, nothing stored — kind=%s len=%d", w.key.Channel, w.key.ChatID, TopicKeyStr(w.key), in.MessageID, degradedHoldLogPhrase, messageKind(in), len(in.Text))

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

// covEffective normalizes a covered-line count to >=1 (a live push always covers
// at least the one merged message; 0/negative comes from the event path or a
// direct test call and is treated as a single line).
func covEffective(n int) int {
	if n < 1 {
		return 1
	}
	return n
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
		Notice:  c3types.NoticeWarning,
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
