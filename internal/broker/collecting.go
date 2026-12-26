package broker

import (
	"slices"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/queue"
)

// A message is on disk as soon as its route's worker takes it, but it is
// delivered only when its window ends (RouteWorker.batch). Until then it must look
// as if it were still on its way, or a fetch or the scheduler would take half a
// burst, and the push at the end would bring that half again. collectingRows
// remembers which rows those are for whoever reads the queue outside the worker,
// which itself goes by its batch. It is never on disk: after a crash there is no
// window left, and every row is there to be delivered.
type collectingRows struct {
	mu     sync.Mutex // /status and the notices ask from outside the worker
	routes map[RouteKey]collecting
}

type collecting struct {
	ids   []string
	until time.Time
	batch []batched // for the next worker, if this one ends before it delivers them
}

// collectingGrace is how long after the end of a window its rows may still be
// hidden outside the worker, whatever keeps that from releasing them. The worker
// has no such limit: rows that it showed to a fetch would come again by its push.
const collectingGrace = 30 * time.Second

// set replaces what the route's worker collects; nothing ends it.
func (c *collectingRows) set(key RouteKey, batch []batched, until time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(batch) == 0 {
		delete(c.routes, key)
		return
	}
	if c.routes == nil {
		c.routes = map[RouteKey]collecting{}
	}
	c.routes[key] = collecting{batchIDs(batch), until, slices.Clone(batch)}
}

// left returns what a worker that ended had collected.
func (c *collectingRows) left(key RouteKey) []batched {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.routes[key].batch
}

// pendingArrived counts the route's queued rows by the index, without those that
// are still collecting.
func (b *Broker) pendingArrived(key RouteKey) int {
	n := b.Queue.StatusFor(queueRouteKey(key)).Pending
	b.collecting.mu.Lock()
	defer b.collecting.mu.Unlock()
	if mark := b.collecting.routes[key]; time.Now().Before(mark.until) {
		n -= len(mark.ids)
	}
	return max(0, n)
}

// arrived returns the rows before the first one that is still collecting.
func (c *collectingRows) arrived(key RouteKey, rows []queue.TrackedInbound) []queue.TrackedInbound {
	c.mu.Lock()
	defer c.mu.Unlock()
	mark := c.routes[key]
	if !time.Now().Before(mark.until) {
		return rows
	}
	return rowsBefore(mark.ids, rows)
}

// rowsBefore cuts rows at the first of ids. A cut, not a filter: a fetch without
// identities removes the first n rows, which must be the n that it was shown.
func rowsBefore(ids []string, rows []queue.TrackedInbound) []queue.TrackedInbound {
	if i := slices.IndexFunc(rows, func(r queue.TrackedInbound) bool { return slices.Contains(ids, r.RecordID) }); i >= 0 {
		return rows[:i]
	}
	return rows
}
