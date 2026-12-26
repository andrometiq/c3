package broker

import (
	"encoding/json"
	"log"
	"slices"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/queue"
)

// A fetch in two steps, for a host that can't confirm what it was handed: the
// adapter gets the rows with their identities, and takes them (fetch_take) only
// if its caller is still there. What ends in between leaves the rows queued: they
// come twice, and are never lost.

// fetchWithIdentities reads as a fetch with ack does, and removes nothing. A row
// too large for any frame is replaced by a notice under its identity: taking the
// notice moves the row aside.
func (w *RouteWorker) fetchWithIdentities(job *FetchJob) (result FetchResult) {
	// Missing identities are written into the queue, so the gate is that of a take.
	authorized, reason := w.broker.Routes.withConfirmedHolder(w.key, job.Owner, func() {
		if result.Err = w.broker.Queue.EnsureIdentities(queueRouteKey(w.key)); result.Err != nil {
			return
		}
		rows, err := w.visibleAttemptRows(-1)
		if err != nil {
			result.Err = err
			return
		}
		if kept := w.throughLastPush(job.Owner, rows); len(kept) < len(rows) && w.broker.isAsleepByNow(job.Owner, true) {
			rows = kept
			if !slices.ContainsFunc(job.Owner.Routes(), w.broker.isConnectingT3) { // that wakes it in a moment
				w.broker.noticeSleep(w.key) // before anybody had the chat, C3 could only say that it holds a message
			}
		}
		total := len(rows)
		if !job.All && job.Limit >= 0 {
			rows = rows[:min(total, job.Limit)]
		}
		var messages, sized []c3types.Inbound
		var members []ipc.FetchReceiptMember
		for _, row := range rows {
			member := ipc.FetchReceiptMember{RecordID: row.RecordID, Revision: rowRevision(row)}
			in := w.broker.markGuest(row.Inbound)
			fit, err := fetchFrameFitReserved(job.RespID, total, []c3types.Inbound{weighed(in, member)}, membersReserve)
			if err != nil {
				result.Err = err
				return
			}
			if fit == 0 {
				in = oversizeNotice(in, encodedSize(in), w.broker.Queue.RetentionDir(), true)
			}
			messages, sized, members = append(messages, in), append(sized, weighed(in, member)), append(members, member)
		}
		fit, err := fetchFrameFitReserved(job.RespID, total, sized, job.FrameReserve+membersReserve)
		if err != nil {
			result.Err = err
			return
		}
		result.Messages, result.Members, result.Remaining = messages[:fit], members[:fit], total-fit
	})
	if !authorized {
		result.SkipReason = reason
	}
	return result
}

// throughLastPush cuts rows behind the last one that was pushed to owner and isn't confirmed yet. That is all that a
// sleeping thread may have: it was pushed before the sleep and still goes in, and what is older must go in first.
func (w *RouteWorker) throughLastPush(owner *Stub, rows []queue.TrackedInbound) []queue.TrackedInbound {
	for i, row := range slices.Backward(rows) {
		if slices.ContainsFunc(w.pendingAck, func(push pendingDelivery) bool {
			return push.owner != nil && push.owner.Thread == owner.Thread && slices.Contains(push.ids, row.RecordID)
		}) {
			return rows[:i+1]
		}
	}
	return nil
}

// membersReserve is the room of the array of members, without its elements.
const membersReserve = 32

// weighed returns in for the measuring of a frame, with the weight of its member.
func weighed(in c3types.Inbound, member ipc.FetchReceiptMember) c3types.Inbound {
	encoded, _ := json.Marshal(member)
	in.ConsumedRecordID = string(encoded)
	return in
}

// handleFetchTake offers the identities to every route the session holds: a route
// removes what is its own. It waits for no result; the workers take the next
// fetch after this.
func (b *Broker) handleFetchTake(stub *Stub, raw []byte) {
	var msg ipc.FetchTakeMsg
	if err := json.Unmarshal(raw, &msg); err != nil || len(msg.Members) == 0 {
		return
	}
	if stub.acceptsDeliveryMode("fetch_receipt") {
		log.Printf("fetch_take conn=%d refused: this session confirms its fetches by receipt", stub.ConnID)
		return
	}
	for _, route := range orderedHeldRoutes(stub) {
		if !b.Workers.Submit(route, Job{Kind: JobFetch, Fetch: &FetchJob{Owner: stub, Take: msg.Members}}) {
			log.Printf("fetch_take conn=%d route=%s: worker queue full or stopped; the messages stay queued and come again", stub.ConnID, b.routeLabel(route))
		}
	}
}

func (w *RouteWorker) handleFetchTake(job *FetchJob) {
	defer recoverGoroutine("worker.handleFetchTake")
	revisions := make(map[string]string, len(job.Take))
	for _, member := range job.Take {
		revisions[member.RecordID] = member.Revision
	}
	taken, changed, oversize := 0, 0, 0
	var err error
	authorized, reason := w.broker.Routes.withConfirmedHolder(w.key, job.Owner, func() {
		qrk := queueRouteKey(w.key)
		all, readErr := w.broker.Queue.PeekTracked(qrk, -1)
		if err = readErr; err != nil {
			return
		}
		rows, ids := all[:0], []string(nil)
		for _, row := range all {
			switch revision, asked := revisions[row.RecordID]; {
			case !asked || row.RecordID == "":
			case revision != rowRevision(row):
				changed++
			default:
				rows, ids = append(rows, row), append(ids, row.RecordID)
				in := weighed(w.broker.markGuest(row.Inbound), ipc.FetchReceiptMember{RecordID: row.RecordID, Revision: revision})
				if fit, _ := fetchFrameFitReserved("", len(all), []c3types.Inbound{in}, membersReserve); fit == 0 {
					oversize++ // it was shown as a notice
				}
			}
		}
		if len(ids) == 0 {
			return
		}
		var msgs []c3types.Inbound
		if msgs, err = w.broker.Queue.RemoveRecordIDs(qrk, ids); err != nil {
			return
		}
		taken = len(msgs)
		w.retireConsumedRecords(msgs, rows)
		w.shadowLegacyFetch(job.Owner, msgs)
		err = w.reconcileAttempt() // a push of the same row that began meanwhile
		for _, in := range msgs {
			if job.Owner.negotiated() {
				log.Print(deliveredLog(w.key, in.MessageID, job.Owner, "fetch", ""))
			}
		}
	})
	if !authorized || err != nil {
		log.Printf("fetch_take route=%s: %s %v; what was not taken stays queued and comes again", w.broker.routeLabel(w.key), reason, err)
	}
	if taken+changed > 0 {
		log.Printf("fetch_take route=%s taken=%d changed_since=%d (they stay queued)", w.broker.routeLabel(w.key), taken, changed)
	}
	if taken == 0 {
		return
	}
	w.broker.notePush(job.Owner)
	w.notifyOversizeSetAside(oversize)
	if w.key.Channel == "telegram" {
		w.broker.evaluateNotices(w.key, true)
	}
}
