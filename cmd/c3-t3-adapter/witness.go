package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	mostReports  = 64
	mostReported = 16 << 20         // bytes of what the calls are given
	reportsStay  = 10 * time.Minute // while T3 has no request for them
	reportWithin = 10 * time.Second // of the end of its call a report can still come
	t3Keeps      = 16 << 10         // bytes of what a tool is given
)

// report is what Claude's own hooks say that a call is given. It can hold the contents of files, so it stays in
// memory and out of the log.
type report struct {
	at           time.Time
	tool, folder string
	server       *ipc.MCPServer
	input        json.RawMessage
	mark         string // another one for anything else that the report says
	isMixed      bool   // two reports said different things, or another hook changed the call, so none counts
	tally        *tally
}

// tally counts equal reports. The hook that tells the final input doesn't know the call's id, so a report names every
// call that began with this input. Another hook may have changed one of them since, and that one's report is missing: only
// when as many have come as there are calls is it certain for each.
type tally struct {
	count int
	calls map[string]bool
}

func (t *tally) isWhole() bool { return t.count >= len(t.calls) }

// takeReport keeps a report for T3's request, which mostly comes later.
func (m *member) takeReport(raw []byte) {
	var said ipc.AskReportedMsg
	if len(raw) > ipc.MaxAskReport || json.Unmarshal(raw, &said) != nil {
		return
	}
	m.locked(func() { m.noteChanged(said.Changed, time.Now()) })
	defer wake(m.hasNews)
	hash, err := ipc.ToolInputHash(said.ToolInput)
	if err != nil {
		return
	}
	server := ipc.MCPServer{}
	if said.MCPServer != nil {
		server = *said.MCPServer
	}
	one := report{at: time.Now(), tool: said.ToolName, folder: said.CWD, server: said.MCPServer, input: said.ToolInput,
		mark: fmt.Sprintf("%q %q %q %s", said.ToolName, said.CWD, server, hash)}
	m.locked(func() { m.keepReport(said.ToolUseIDs, one) })
}

// noteChanged has no report count for these calls, neither one that is here nor one that comes.
func (m *member) noteChanged(ids []string, now time.Time) {
	open := m.dropReports(now)
	for _, id := range ids {
		if _, isKnown := m.reports[id]; isKnown || !m.isLongOver(id, now) && m.hasRoom(0, open) {
			m.reports[id] = report{at: now, isMixed: true, tally: &tally{}}
		}
	}
}

func (m *member) keepReport(ids []string, one report) {
	open := m.dropReports(one.at)
	sum, merged := &tally{1, map[string]bool{}}, map[*tally]bool{}
	for _, id := range ids {
		old, isKnown := m.reports[id]
		switch {
		case id == "":
		case !open[id] && m.isLongOver(id, one.at): // it isn't the one that reports now
		case isKnown && old.mark != one.mark:
			old.isMixed, old.input = true, nil
			m.reports[id], sum.calls[id] = old, true
		default:
			if sum.calls[id] = true; isKnown {
				merged[old.tally] = true
			}
		}
	}
	calls := slices.Sorted(maps.Keys(sum.calls))
	if len(calls) > 1 {
		for old := range merged {
			sum.count += old.count
			maps.Copy(sum.calls, old.calls)
		}
	}
	for id, old := range m.reports {
		if len(calls) > 1 && merged[old.tally] || sum.calls[id] && old.mark == one.mark {
			old.tally = sum
			m.reports[id] = old
		}
	}
	one.tally = sum
	for _, id := range calls {
		if _, isKnown := m.reports[id]; !isKnown && m.hasRoom(len(one.input), open) {
			m.reports[id] = one
		}
	}
}

// hasRoom makes room for one more report, but not at the cost of one that T3 waits for.
func (m *member) hasRoom(size int, open map[string]bool) bool {
	if m.reports == nil {
		m.reports = map[string]report{}
	}
	for {
		sum, oldest := size, ""
		for id, old := range m.reports {
			sum += len(old.input)
			if !open[id] && (oldest == "" || old.at.Before(m.reports[oldest].at)) {
				oldest = id
			}
		}
		if len(m.reports) < mostReports && sum <= mostReported {
			return true
		}
		if oldest == "" {
			return false
		}
		delete(m.reports, oldest)
	}
}

// dropReports forgets what T3 has no use for any more, at once what the calls were given. It returns the calls that T3
// waits for.
func (m *member) dropReports(now time.Time) map[string]bool {
	open, asked := map[string]bool{}, map[string]bool{}
	for _, request := range m.requests {
		id := request.NativeRequestRef.NativeID
		open[id], asked[id] = open[id] || request.Status == "pending", true
	}
	maps.DeleteFunc(m.reports, func(id string, one report) bool { return !open[id] && now.Sub(one.at) >= reportsStay })
	for id, one := range m.reports {
		if asked[id] && !open[id] {
			one.input = nil
			m.reports[id] = one
		}
	}
	return open
}

// isLongOver says whether a call that T3 doesn't wait for has ended, so long ago that its report can't still come.
func (m *member) isLongOver(id string, now time.Time) bool {
	var isOver bool
	var last string
	for _, request := range m.requests {
		isOver = isOver || request.NativeRequestRef.NativeID == id
	}
	for _, item := range m.items {
		if item.NativeItemRef.NativeID == id {
			isOver = isOver || !slices.Contains([]string{"pending", "running", "waiting"}, item.Status)
			last = max(last, item.CompletedAt)
		}
	}
	at, _ := time.Parse(time.RFC3339, last) // without a time it counts as long ago
	return isOver && now.Sub(at) >= reportWithin
}

func hasHooks(approval t3.TurnItem) bool { return approval.NativeItemRef.Driver == "claudeAgent" }

// witnessed is what an approval of Claude Code is for, by its own hooks. The call's id ties the two together: the agent
// can neither choose nor foresee it. What T3 itself shows of the call must not say anything else; T3 shows a file's name
// as the agent wrote it and the hooks the whole path, so names aren't compared.
func (m *member) witnessed(approval t3.TurnItem, request t3.Request) (one report, isCertain bool) {
	id := request.NativeRequestRef.NativeID
	one, isKnown := m.reports[id]
	isMCP := strings.HasPrefix(one.tool, "mcp__")
	if !isKnown || one.isMixed || one.input == nil || !one.tally.isWhole() || isMCP && one.server == nil || !isApproval(request) ||
		!hasHooks(approval) || approval.NativeItemRef.NativeID != id {
		return report{}, false
	}
	for _, item := range m.items {
		if item.Type != "dynamic_tool" || item.NativeItemRef.NativeID != id {
			continue
		}
		if item.ToolName != one.tool || isMCP && !isCut(item.Input, one.input) && !isSameInput(item.Input, one.input) {
			return report{}, false
		}
	}
	command := one.command() // T3 names a call by its command
	isShell := strings.TrimSpace(command) != "" || m.behind(approval).Type == "command_execution"
	return one, !isShell || command == approval.Prompt
}

// isCut says whether T3 kept only the beginning of what a tool is given. It does so only with long inputs, and a tool can
// have fields of these names itself.
func isCut(kept, given json.RawMessage) bool { return isSummed(kept) && len(given) > t3Keeps }

func isSummed(kept json.RawMessage) bool {
	var fields map[string]any
	_ = json.Unmarshal(kept, &fields)
	_, isText := fields["summary"].(string)
	return isText && fields["truncated"] == true && len(fields) == 2
}

func isSameInput(a, b json.RawMessage) bool {
	first, errFirst := ipc.ToolInputHash(a)
	second, errSecond := ipc.ToolInputHash(b)
	return errFirst == nil && errSecond == nil && first == second
}

// command is what a shell is given.
func (r report) command() string {
	var fields map[string]any
	_ = json.Unmarshal(r.input, &fields)
	command, _ := fields["command"].(string)
	return command
}
