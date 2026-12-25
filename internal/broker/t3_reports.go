package broker

import (
	"context"
	"log"
	"slices"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
)

const (
	mostT3Calls  = 256 // of a thread
	t3CallsLast  = 10 * time.Minute
	mostT3Bytes  = 8 << 10 // of what names a call: its id, session, folder and tool
	reportWithin = 30 * time.Second
)

// t3Calls are the tool calls that Claude Code in T3 was about to make. T3 names a request by the call's id. Only the hook
// before a call has that, and only the hook of a question has the call as it would run; what is the same in both is one
// call. If another hook changed the input in between, C3 can't say what runs, and nothing is passed on. But then a report
// of an equal call, open at the same time, names the changed one too, so the adapter has to count the reports.
type t3Calls struct {
	mu       sync.Mutex
	byThread map[string][]t3Call // the oldest first
}

type t3Call struct {
	key autoKey
	id  string // Claude Code's
	at  time.Time

	isChanged bool // maybe, by another hook
}

func (c *t3Calls) add(thread string, call t3Call) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byThread == nil {
		c.byThread = map[string][]t3Call{}
	}
	calls := append(c.byThread[thread], call)
	c.byThread[thread] = slices.Delete(calls, 0, max(0, len(calls)-mostT3Calls))
	c.sweepLocked(call.at)
}

func (c *t3Calls) sweep(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sweepLocked(now)
}

func (c *t3Calls) sweepLocked(now time.Time) {
	for thread := range c.byThread {
		c.forgetOld(thread, now)
	}
}

func (c *t3Calls) forgetOld(thread string, now time.Time) {
	left := slices.DeleteFunc(c.byThread[thread], func(call t3Call) bool { return now.Sub(call.at) >= t3CallsLast })
	if len(left) == 0 {
		delete(c.byThread, thread)
		return
	}
	c.byThread[thread] = left
}

// ids are those of the calls with this key. Two at once can be the same. With none, another hook changed the input of a
// call, and it can be any of those that are the same in all else: these are changed from then on.
func (c *t3Calls) ids(thread string, key autoKey, now time.Time) (ids, changed []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.forgetOld(thread, now)
	calls := c.byThread[thread]
	for _, call := range calls {
		if call.key == key && !slices.Contains(ids, call.id) {
			ids = append(ids, call.id)
		}
	}
	for i, call := range calls {
		if call.key.AutoCallContext != key.AutoCallContext {
			continue
		}
		if calls[i].isChanged = call.isChanged || len(ids) == 0; calls[i].isChanged {
			changed = append(changed, call.id)
		}
	}
	return ids, changed
}

// noteT3Call remembers a call of a thread that is connected.
func (b *Broker) noteT3Call(req ipc.GrantCheckReq) {
	if req.CLI != "claude" || req.ToolUseID == "" || req.SessionID == "" || req.ToolName == "" || req.InputHash == "" || req.CWD == "" ||
		len(req.ToolUseID)+len(req.SessionID)+len(req.AgentID)+len(req.CWD)+len(req.ToolName)+len(req.InputHash) > mostT3Bytes {
		return
	}
	if req.T3Thread == "" || b.sessionAdapter(t3Threads, req.T3Thread) == nil {
		return
	}
	b.t3.calls.add(req.T3Thread, t3Call{key: autoKey{AutoCallContext: req.AutoCallContext, inputHash: req.InputHash}, id: req.ToolUseID, at: time.Now()})
}

// handleAskReport passes on to a thread's adapter what its Claude Code asks for. It only tells: T3 has the question, and
// the adapter decides whether the two fit. The input is never logged.
func (b *Broker) handleAskReport(helloCLI string, raw []byte) {
	var req ipc.AskReportReq
	if len(raw) > ipc.MaxAskReport || ipc.DecodeStrict(raw, &req) != nil || req.CLI != helloCLI {
		log.Printf("t3 report: dropped %d bytes: too long or malformed", len(raw))
		return
	}
	drop := func(why string) {
		log.Printf("t3 report: dropped thread=%q tool=%q bytes=%d: %s", truncateRunes(req.T3Thread, 100), truncateRunes(req.ToolName, 100), len(raw), why)
	}
	inputHash, err := ipc.ToolInputHash(req.ToolInput)
	if err != nil {
		drop("its input is not strict JSON")
		return
	}
	ids, changed := b.t3.calls.ids(req.T3Thread, autoKey{AutoCallContext: req.AutoCallContext, inputHash: inputHash}, time.Now())
	if len(ids) == 0 {
		drop("no such call")
		if len(changed) == 0 {
			return
		}
		req.ToolInput, req.MCPServer = nil, nil
	}
	var conn *ipc.Conn
	if stub := b.sessionAdapter(t3Threads, req.T3Thread); stub != nil {
		conn, _ = stub.ConnValue().(*ipc.Conn)
	}
	if conn == nil {
		drop("the thread isn't connected")
		return
	}
	ctx, cancel := context.WithTimeout(b.ctx, reportWithin) // a hanging adapter loses its connection
	defer cancel()
	if err := conn.WriteJSONContext(ctx, ipc.AskReportedMsg{Op: ipc.OpAskReported, ToolUseIDs: ids, Changed: changed, ToolName: req.ToolName, CWD: req.CWD, ToolInput: req.ToolInput, MCPServer: req.MCPServer}); err != nil {
		drop(err.Error())
	}
}
