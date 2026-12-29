package main

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	leastText   = "T3 says no more than this." // on every card by T3's word alone, with these before or behind it
	blindText   = "⚠️ "
	filesText   = "T3 doesn't show what changes. "
	someText    = "⚠️ T3 may not show all changes. "
	cutText     = "⚠️ T3 has cut this: not all of it is here. "
	sandboxText = " It may run outside the sandbox."
	monitorText = " It goes on running."
	guestText   = "⚠️ A guest's message is behind this."
	pageText    = "⚠️ A board's page is behind this."
)

// kinds are T3's requests, as a card calls them if T3 shows no call behind one. One of another kind gets no card, as nobody
// could say what a yes to it means.
var kinds = map[string]string{"command": "command", "file-change": "file change", "file-read": "file read", "permission": "app permission", "mcp-elicitation": "app access"}

// calls are what an agent can ask to do, as a card calls it, with the usual kind of T3's request for it; T3 has none for a
// tool. Any other kind is in the card's title too.
var calls = map[string]struct{ title, usual string }{
	"command_execution": {"run this command", "command"}, "file_change": {"file change", "file-change"}, "dynamic_tool": {"use this tool", "command"}, "web_search": {"use the web", "command"},
}

// labels are a card's words for what T3 says beside its prompt.
var labels = map[string]string{"title": "title", "reason": "reason", "appName": "app", "fullAccessOverride": "why-asked", "pushHooks": "push-hooks"}

// unasked are the fields of an approval that say nothing of what is asked, and the prompt, which has a place of its own.
// Any other is on the card, also one that C3 doesn't know: T3's own window may show it.
var unasked = strings.Fields(`id type threadId runId nodeId providerThreadId providerTurnId nativeItemRef parentItemId ordinal status startedAt
	completedAt updatedAt requestId requestKind prompt options deferredWork toolSource toolSurface toolIcon`)

// field is a part of a card, with its name there.
type field struct {
	name  string
	value json.RawMessage
}

func (f field) text() (text string) {
	_ = json.Unmarshal(f.value, &text)
	return text
}

// texts is a field with a text, or none without one.
func texts(name, text string) []field {
	if text == "" {
		return nil
	}
	value, _ := json.Marshal(text)
	return []field{{name, value}}
}

// plain is a name without what a reader may not see: capitals, and the signs between its words.
func plain(name string) string {
	return strings.Map(func(r rune) rune {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			return -1
		}
		return unicode.ToLower(r)
	}, name)
}

// arguments are what a tool is given. One that has the name of a line of T3's or C3's gets another.
func arguments(input json.RawMessage, said []field) (given []field) {
	if len(input) == 0 || string(input) == "null" {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(input))
	if start, _ := decoder.Token(); start != json.Delim('{') {
		return []field{{"input", input}}
	}
	taken := []string{"tool", "warning", "sessionallow", "sessionwarning", "server", "in", "size"} // the last three are the broker's
	for _, name := range labels {
		taken = append(taken, plain(name))
	}
	for _, one := range said {
		taken = append(taken, plain(one.name))
	}
	for decoder.More() {
		name, _ := decoder.Token()
		one := field{name: fmt.Sprint(name)}
		if decoder.Decode(&one.value) != nil {
			return []field{{"input", input}}
		}
		if name := plain(one.name); slices.Contains(taken, name) || strings.HasPrefix(name, "t3") || strings.HasPrefix(name, "c3") || strings.HasPrefix(strings.ToLower(one.name), "input.") {
			one.name = "input." + one.name
		}
		given = append(given, one)
	}
	return given
}

// approval is the card of a request. For every agent it has all that T3 says of it, and what T3 or Claude's hooks tell of
// the call behind it. Where T3 leaves something out, the card says so: Allow is as good here as in T3's own window. A yes
// counts only for the card with the same id, and so for what it showed.
func (m *member) approval(chat *chatState, item t3.TurnItem, now time.Time) card {
	request := m.requests[item.RequestID]
	once := slices.IndexFunc(item.Options, func(option t3.ApprovalOption) bool { return option.Decision == "accept" })
	if !isApproval(request) || kinds[request.Kind] == "" || item.Options != nil && once < 0 {
		return card{}
	}
	session := slices.IndexFunc(item.Options, func(option t3.ApprovalOption) bool { return option.Decision == "acceptForSession" })
	runID := cmp.Or(item.RunID, m.currentRun())
	_, isBound := m.boundTo(runID)
	allowSession := m.canPermSession && session >= 0 && !slices.ContainsFunc(m.Chats, (*chatState).mayHaveGuests) && !isBound && m.isOwners(runID) && !m.hasNonOwnerWork()
	call, isWhole := m.whole(m.behind(item), now)
	seen, isSeen := m.witnessed(item, request)
	if hasWaited := m.hasWaited("card "+request.ID, m.delay, now); !isSeen && !hasWaited && (!isWhole || hasHooks(item)) {
		return card{}
	}
	var said []field
	for _, name := range slices.Sorted(maps.Keys(item.Fields)) {
		if value := string(item.Fields[name]); !slices.Contains(unasked, name) && value != "null" && value != `""` {
			said = append(said, field{cmp.Or(labels[name], name), item.Fields[name]})
		}
	}
	onceWarning := ""
	if once >= 0 {
		onceWarning = item.Options[once].Warning
		said = append(said, texts("warning", onceWarning)...)
	}
	if allowSession {
		if label := strings.TrimSpace(item.Options[session].Label); label != "" {
			said = append(said, texts("session-allow", label)...)
		}
		if warn := strings.TrimSpace(item.Options[session].Warning); warn != "" && warn != strings.TrimSpace(onceWarning) {
			said = append(said, texts("session-warning", warn)...)
		}
	}
	c := m.told(item, call, said, allowSession)
	one := m.wholes[call.ID]
	c.isAsked = one.isAnswered && one.UpdatedAt != one.told.UpdatedAt
	if isSeen && chat.tapped[c.id] == "" { // a tap holds when the hooks' word comes after it
		c = m.written(card{item: item, tool: seen.tool, folder: seen.folder, server: seen.server, allowSession: allowSession}, arguments(seen.input, said), said, "")
	}
	return c
}

// whole is a call with what T3 leaves out of a thread's stream.
type whole struct {
	t3.TurnItem             // as T3 told all of it
	told        t3.TurnItem // and as the stream has it now
	isAnswered  bool
}

// whole asks T3 once for what its stream leaves out: what changes in a file, and all of a long input. If the call is told
// again with only its time changed, that is the one sign of another diff, so T3 is asked again; the card stays till then,
// but a yes to it waits (showCards). isThere says whether there is nothing more to wait for.
func (m *member) whole(call t3.TurnItem, now time.Time) (all t3.TurnItem, isThere bool) {
	if call.Type != "file_change" && !isSummed(call.Input) {
		delete(m.wholes, call.ID)
		return call, call.ID != ""
	}
	one := m.wholes[call.ID]
	if !reflect.DeepEqual(one.told, call) {
		open := m.dropReports(now)
		maps.DeleteFunc(m.wholes, func(id string, _ whole) bool { return !open[m.items[id].NativeItemRef.NativeID] })
		if one.told.UpdatedAt = call.UpdatedAt; !reflect.DeepEqual(one.told, call) {
			one = whole{TurnItem: call}
		}
		one.told = call
		m.wholes[call.ID] = one
		m.working.Go(func() { m.askWhole(call) })
	}
	return one.TurnItem, one.isAnswered
}

func (m *member) askWhole(call t3.TurnItem) {
	var got struct{ Item t3.TurnItem }
	err := m.server.Call(m.ctx, "orchestration.getTurnItem", map[string]any{"threadId": m.id, "itemId": call.ID}, &got)
	m.locked(func() {
		one := m.wholes[call.ID]
		switch {
		case !reflect.DeepEqual(one.told, call): // it has changed, and T3 is asked again
		case errors.Is(err, t3.ErrDown), errors.Is(err, t3.ErrLost) && !errors.Is(err, t3.ErrSilent):
			one.told.UpdatedAt = "unknown" // the next look asks again
			m.wholes[call.ID] = one
		default: // if T3 won't or can't say it, the card says so
			one = whole{TurnItem: call, told: call, isAnswered: true}
			one.DiffStr, one.OldStr, one.NewStr = got.Item.DiffStr, got.Item.OldStr, got.Item.NewStr
			if input := string(got.Item.Input); input != "" && input != "null" {
				one.Input = got.Item.Input
			}
			m.wholes[call.ID] = one
			wake(m.hasNews)
		}
	})
}

// told is a card by T3's word alone. The thing itself comes first.
func (m *member) told(item, call t3.TurnItem, said []field, allowSession bool) card {
	kind := m.requests[item.RequestID].Kind
	c := card{item: item, tool: cmp.Or(calls[call.Type].title, kinds[kind]), allowSession: allowSession}
	if call.Type != "" && kind != calls[call.Type].usual {
		c.tool += " (" + kinds[kind] + ")"
	}
	if len(call.Changes) == 0 && call.FileName != "" {
		call.Changes = append(call.Changes, t3.Change{Operation: call.Operation, Path: call.FileName})
	}
	var first, rest []field
	prompt, before, behind := item.Prompt, "", ""
	switch call.Type {
	case "command_execution":
		first, rest, behind = texts("command", shellCommand(call)), texts("description", call.Description), sandboxText
		if call.Monitor {
			behind += monitorText
		}
		if first == nil { // what it runs isn't a text
			before = blindText
		}
	case "dynamic_tool":
		first, rest = texts("tool", call.ToolName), arguments(call.Input, said)
	case "file_change":
		first = texts("files", changedFiles(call))
		rest = slices.Concat(texts("diff", call.DiffStr), texts("old", call.OldStr), texts("new", call.NewStr))
		if len(rest) == 0 {
			before = filesText
		} else if len(call.Changes) > 1 { // an agent can write what looks like the head of the next file
			before = someText
		}
	case "web_search":
		first = texts("web", strings.Join(call.Patterns, "\n"))
	default:
		before = blindText
	}
	isNamed := prompt == call.FileName && slices.ContainsFunc(call.Changes, func(one t3.Change) bool { return one.Path == prompt })
	if len(first) > 0 && (isNamed || prompt == first[0].text()) {
		prompt = ""
	} else if len(first) > 0 { // Codex says it once more, and adds where it runs
		prompt = strings.TrimPrefix(prompt, first[0].text()+"\n")
	}
	fields := slices.Concat(first, texts("T3", prompt), rest)
	if isSummed(call.Input) || slices.ContainsFunc(fields, isCutShort) {
		before = cutText
	}
	return m.written(c, fields, said, before+leastText+behind)
}

// changedFiles are the files of a change, one on a line, with what happens to each. A name that could pass for two is in
// quotes, and the broker doesn't look where that one leads (realPlaces).
func changedFiles(call t3.TurnItem) string {
	var files []string
	for _, one := range call.Changes {
		for _, name := range []*string{&one.OldPath, &one.Path} {
			if strings.Contains(*name, "\n") || strings.Contains(*name, "->") || strings.HasPrefix(*name, `"`) {
				quoted, _ := json.Marshal(*name) // with > written out
				*name = string(quoted)
			}
		}
		files = append(files, cmp.Or(one.Operation, "change")+" "+strings.TrimPrefix(one.OldPath+" -> ", " -> ")+one.Path)
	}
	return strings.Join(files, "\n")
}

// isCutShort says whether T3 has cut a text, by the marks that it leaves in one.
func isCutShort(one field) bool {
	return slices.ContainsFunc([]string{"[Command truncated]", "[Earlier output truncated]", "output truncated for transport"},
		func(mark string) bool { return strings.Contains(string(one.value), mark) })
}

// written puts a card together, or none if it is too long to send.
func (m *member) written(c card, call, said []field, note string) card {
	var input []string
	for _, one := range slices.Concat(call, said) {
		name, _ := json.Marshal(one.name)
		input = append(input, string(name)+":"+string(one.value))
	}
	if c.input = json.RawMessage("{" + strings.Join(input, ",") + "}"); len(c.input) > ipc.MaxAskReport {
		return card{}
	}
	for _, whose := range [][2]string{{guestMark, guestText}, {pageMark, pageText}} {
		isIts := func(message t3.Message) bool { return strings.HasPrefix(message.ID, messagePrefix+whose[0]) }
		if m.holds(cmp.Or(c.item.RunID, m.currentRun()), isIts, map[string]bool{}) {
			note = strings.TrimSpace(note + "\n" + whose[1])
		}
	}
	idParts := []string{c.item.RequestID, c.tool, c.folder, fmt.Sprint(c.server), string(c.input), note}
	if c.allowSession {
		idParts = append(idParts, "session")
	}
	c.note, c.id = note, m.cardID(idParts...)
	return c
}
