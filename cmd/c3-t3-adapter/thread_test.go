package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/t3"
)

// change is one event as T3 sends it.
type change struct {
	Sequence int64
	Type     string
	Payload  json.RawMessage
}

func (c change) update(t *testing.T) t3.Update {
	t.Helper()
	records := map[string]any{"run": &t3.Run{}, "message": &t3.Message{}, "turn-item": &t3.TurnItem{}, "thread": &t3.Thread{},
		"provider-thread": &t3.ProviderThread{}, "runtime-request": &t3.Request{}}
	kind, _, _ := strings.Cut(c.Type, ".")
	record := records[kind]
	if record == nil {
		t.Fatalf("no record for %s", c.Type)
	}
	if err := json.Unmarshal(c.Payload, record); err != nil {
		t.Fatal(err)
	}
	return t3.Update{Sequence: c.Sequence, Events: []t3.Event{{Type: c.Type, Record: record}}}
}

// recorded returns events that a real T3 0.1.17 sent, with its ids renamed. Every message in them that a
// person sent has an id of C3's; typed gives them ids of T3's.
func recorded(t *testing.T, name string) []change {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "turns.json"))
	if err != nil {
		t.Fatal(err)
	}
	var all map[string][]change
	if err := json.Unmarshal(data, &all); err != nil || all[name] == nil {
		t.Fatalf("no events %q: %v", name, err)
	}
	return all[name]
}

func typed(changes []change) []change {
	changes = slices.Clone(changes)
	for i := range changes {
		changes[i].Payload = bytes.ReplaceAll(changes[i].Payload, []byte(messagePrefix), []byte("typed:"))
	}
	return changes
}

// made writes events by hand: "type {payload}" each.
func made(events ...string) []change {
	var changes []change
	for i, event := range events {
		kind, payload, _ := strings.Cut(event, " ")
		changes = append(changes, change{int64(100000 + i), kind, json.RawMessage(payload)})
	}
	return changes
}

func runIs(id string, ordinal int, status, message string) string {
	return fmt.Sprintf(`run.updated {"id":%q,"ordinal":%d,"status":%q,"userMessageId":%q}`, id, ordinal, status, message)
}

func says(run, text string) string {
	return fmt.Sprintf(`turn-item.updated {"id":%q,"type":"assistant_message","runId":%q,"status":"completed","ordinal":9000000,"text":%q}`, "says:"+run+":"+text, run, text)
}

func connected() *conversation {
	state := (&store{threads: map[string]*threadState{}}).thread("thread:1")
	state.Sequence, state.Chats = 1, []*chatState{newChatState(routeID(alpha()))}
	return newConversation(state)
}

// chat is the only one that the thread has in most tests.
func (s *threadState) chat() *chatState { return s.Chats[0] }

var start = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func play(t *testing.T, c *conversation, changes []change) {
	t.Helper()
	for _, change := range changes {
		c.apply(change.update(t), start)
	}
}

// snapshotOf is what T3 sends in place of the events: every record as it is at the end.
func snapshotOf(t *testing.T, changes []change) t3.Update {
	t.Helper()
	snapshot := t3.Update{Sequence: changes[len(changes)-1].Sequence, Snapshot: true}
	places := map[[2]any]int{}
	for _, change := range changes {
		event := change.update(t).Events[0]
		key := [2]any{reflect.TypeOf(event.Record), reflect.ValueOf(event.Record).Elem().FieldByName("ID").String()}
		if place, isKnown := places[key]; isKnown {
			snapshot.Events[place] = event
			continue
		}
		places[key] = len(snapshot.Events)
		snapshot.Events = append(snapshot.Events, event)
	}
	return snapshot
}

func sent(c *conversation) []string {
	texts := []string{}
	for _, message := range c.chat().Outbox {
		texts = append(texts, message.Text)
	}
	return texts
}

func startsWith(got, want []string) bool {
	return slices.EqualFunc(got, want, strings.HasPrefix)
}

func TestAnswerOfAChatTurnGoesToTheChat(t *testing.T) {
	restartEnds := made(says("run:2", "SLEEP-DONE"), `run.updated {"id":"run:2","ordinal":2,"status":"completed","userMessageId":"message:restart-continuation:run:1","restartContinuationOfRunId":"run:1"}`)
	usageLimit := func(changes []change) []change {
		changes = slices.Clone(changes)
		for i := range changes {
			changes[i].Payload = bytes.ReplaceAll(changes[i].Payload, []byte("restartContinuationOfRunId"), []byte("usageLimitContinuationOfRunId"))
		}
		return changes
	}
	withoutRuns := slices.Clone(recorded(t, "steered"))
	for i := range withoutRuns {
		if withoutRuns[i].Type == "provider-thread.updated" { // as T3 also sends it
			withoutRuns[i].Payload = bytes.ReplaceAll(withoutRuns[i].Payload, []byte(`"runId": "run:1", `), nil)
		}
	}
	const plan = `turn-item.updated {"id":"plan:1","type":"proposed_plan","runId":"run:1","status":"running","ordinal":2,"markdown":"# Do it"}`
	background := []string{"The sleep command is still running", "SLEEP-DONE\n\nKIWI"}
	delegated := []string{"The child thread is started: c3 reply check. It runs", "The child declined"}
	for name, test := range map[string]struct {
		events  []change
		answers []string
		want    []string
	}{
		"steered and ended by a background command": {events: recorded(t, "steered"), want: background},
		"the command names only its item":           {events: withoutRuns, want: background},
		"the same, typed in T3":                     {events: typed(recorded(t, "steered"))},
		"the result of a delegated task":            {events: recorded(t, "delegated"), want: delegated},
		"the same task, typed in T3":                {events: typed(recorded(t, "delegated"))},
		"T3 restarted":                              {events: append(recorded(t, "restarted"), restartEnds...), want: []string{"SLEEP-DONE"}},
		"T3 restarted, typed in T3":                 {events: typed(append(recorded(t, "restarted"), restartEnds...))},
		"on after a usage limit":                    {events: usageLimit(append(recorded(t, "restarted"), restartEnds...)), want: []string{"SLEEP-DONE"}},
		"a question answered in chat after a restart": {
			events: typed(recorded(t, "answered late")), answers: []string{"request:1"}, want: []string{"Blue"}},
		"the question answered in T3":               {events: recorded(t, "answered late"), want: []string{"Blue"}}, // as without the restart
		"the question of a T3 turn, answered there": {events: typed(recorded(t, "answered late"))},
		"a question of a T3 turn answered in chat": {
			events:  made(runIs("run:1", 1, "running", "typed:1"), `turn-item.updated {"id":"item:1","type":"user_input_request","runId":"run:1","status":"waiting","requestId":"request:1"}`, says("run:1", "Blue it is"), runIs("run:1", 1, "completed", "typed:1")),
			answers: []string{"request:1"}, want: []string{"Blue it is"}},
		"a chat message steered into a T3 turn": {
			events: made(runIs("run:1", 1, "running", "typed:1"), `message.updated {"id":"c3:msg:9","runId":"run:1","createdBy":"user"}`, says("run:1", "both"), runIs("run:1", 1, "completed", "typed:1")),
			want:   []string{"both"}},
		"a scheduled task":                  {events: made(runIs("run:1", 1, "running", "message:7"), `message.updated {"id":"message:7","runId":"run:1","createdBy":"user","scheduledTaskId":"task:1"}`, says("run:1", "morning"), runIs("run:1", 1, "completed", "message:7"))},
		"started by T3 for no known reason": {events: made(runIs("run:1", 1, "running", "message:7"), `message.updated {"id":"message:7","runId":"run:1","createdBy":"agent"}`, says("run:1", "news"), runIs("run:1", 1, "completed", "message:7"))},
		"compacted from the chat":           {events: recorded(t, "compacted")[5:], want: []string{"Compacted."}},
		"compacted in T3":                   {events: typed(recorded(t, "compacted"))[5:]},
		"failed": {events: made(runIs("run:1", 1, "running", "c3:msg:1"), `turn-item.updated {"id":"item:1","type":"error","runId":"run:1","status":"failed","ordinal":2,"failure":{"class":"x","message":"Usage limit reached"}}`, runIs("run:1", 1, "failed", "c3:msg:1")),
			want: []string{"The turn failed: Usage limit reached"}},
		"failed in T3":               {events: made(runIs("run:1", 1, "running", "typed:1"), runIs("run:1", 1, "failed", "typed:1"))},
		"interrupted":                {events: made(runIs("run:1", 1, "running", "c3:msg:1"), says("run:1", "half"), runIs("run:1", 1, "interrupted", "c3:msg:1")), want: []string{"The turn was stopped."}},
		"compacted with a capital":   {events: made(runIs("run:1", 1, "running", "c3:msg:1"), `message.updated {"id":"c3:msg:1","runId":"run:1","createdBy":"user","text":"/Compact"}`, `turn-item.updated {"id":"item:1","type":"compaction","runId":"run:1","status":"completed","ordinal":5}`, runIs("run:1", 1, "completed", "c3:msg:1")), want: []string{"Compacted."}},
		"done without a word":        {events: made(runIs("run:1", 1, "running", "c3:msg:1"), `message.updated {"id":"c3:msg:1","runId":"run:1","createdBy":"user"}`, runIs("run:1", 1, "completed", "c3:msg:1")), want: []string{"Done, without an answer."}},
		"done, and its subagent too": {events: made(runIs("run:1", 1, "running", "c3:msg:1"), `message.updated {"id":"c3:msg:1","runId":"run:1","createdBy":"user"}`, subagent("a", "run:1", "completed"), runIs("run:1", 1, "completed", "c3:msg:1")), want: []string{"Done, without an answer."}},
		"done, but for its subagent": {events: made(runIs("run:1", 1, "running", "c3:msg:1"), `message.updated {"id":"c3:msg:1","runId":"run:1","createdBy":"user"}`, subagent("a", "run:1", "running"), runIs("run:1", 1, "completed", "c3:msg:1"))},
		"done with a plan":           {events: made(runIs("run:1", 1, "running", "c3:msg:1"), `message.updated {"id":"c3:msg:1","runId":"run:1","createdBy":"user"}`, plan, runIs("run:1", 1, "completed", "c3:msg:1")), want: []string{planText}},
		"a plan and an answer":       {events: made(runIs("run:1", 1, "running", "c3:msg:1"), plan, says("run:1", "I wait for your word."), runIs("run:1", 1, "completed", "c3:msg:1")), want: []string{"I wait for your word.", planText}},
		"a plan of a turn in T3":     {events: made(runIs("run:1", 1, "running", "typed:1"), plan, runIs("run:1", 1, "completed", "typed:1"))},
		"stopped after a plan":       {events: made(runIs("run:1", 1, "running", "c3:msg:1"), plan, runIs("run:1", 1, "interrupted", "c3:msg:1")), want: []string{"The turn was stopped."}},
		"done in T3 without a word":  {events: made(runIs("run:1", 1, "running", "typed:1"), runIs("run:1", 1, "completed", "typed:1"))},
		"without a word yet":         {events: made(runIs("run:1", 1, "running", "c3:msg:1"), `message.updated {"id":"c3:msg:1","runId":"run:1","createdBy":"user"}`, `provider-thread.updated {"id":"provider-thread:1","pendingBackgroundTasks":[{"taskId":"task:1","kind":"command","runId":"run:1"}]}`, runIs("run:1", 1, "completed", "c3:msg:1"))},
		"sent mid-turn":              {events: made(runIs("run:1", 1, "running", "c3:msg:1"), `turn-item.updated {"id":"item:1","type":"dynamic_tool","runId":"run:1","status":"completed","toolName":"mcp__t3-code__send_to_user","input":{"message":"a draft"}}`, `turn-item.updated {"id":"item:1","type":"dynamic_tool","runId":"run:1","status":"completed","toolName":"mcp__t3-code__send_to_user","input":{"message":"a draft"}}`), want: []string{"a draft"}},
	} {
		t.Run(name, func(t *testing.T) {
			c := connected()
			c.chat().Answers = test.answers
			play(t, c, test.events)
			if got := sent(c); !startsWith(got, test.want) {
				t.Errorf("sent %q, want %q", got, test.want)
			}
		})
	}
}

func TestAUsageLimitIsNamedAsFarAsT3Knows(t *testing.T) {
	ends := time.Date(2026, 3, 8, 15, 5, 0, 0, time.Local)
	window := func(label string, after time.Duration, used int) string {
		return fmt.Sprintf(`{"id":%[1]q,"kind":"other","label":%[1]q,"usedPercent":%d,"resetsAt":%q}`, label, used, ends.Add(after).UTC().Format(time.RFC3339Nano))
	}
	const failed = "The turn failed: Usage limit reached."
	until := " ends on Sun 8 Mar at 15:05."
	for name, test := range map[string]struct {
		class, resetAt string
		windows        []string
		want           string
	}{
		"one limit ends then":           {"usage_limit", strconv.Quote(ends.UTC().Format(time.RFC3339)), []string{window("Session", -time.Hour, 100), window("Weekly", 700*time.Millisecond, 98)}, failed + "\nThe limit “Weekly”" + until},
		"two end then, one is used up":  {"usage_limit", strconv.Quote(ends.UTC().Format(time.RFC3339)), []string{window("Weekly", 0, 60), window("Weekly Opus", 0, 100)}, failed + "\nThe limit “Weekly Opus”" + until},
		"two end then, it isn't clear":  {"usage_limit", strconv.Quote(ends.UTC().Format(time.RFC3339)), []string{window("Weekly", 0, 60), window("Weekly Opus", 0, 70)}, failed + "\nThe limit" + until},
		"none ends then":                {"usage_limit", strconv.Quote(ends.UTC().Format(time.RFC3339)), []string{window("Session", time.Hour, 100)}, failed + "\nThe limit" + until},
		"T3 doesn't know when":          {"usage_limit", "null", []string{window("Session", 0, 100)}, failed},
		"it isn't about a usage limit":  {"provider_error", strconv.Quote(ends.UTC().Format(time.RFC3339)), []string{window("Session", 0, 100)}, failed},
		"T3 says nothing of the limits": {"usage_limit", strconv.Quote(ends.UTC().Format(time.RFC3339)), nil, failed + "\nThe limit" + until},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, _ := connectedChat(t)
			server.set(func() {
				server.providers = `{"instanceId":"claude","driver":"claudeAgent","usageLimits":{"windows":[` + strings.Join(test.windows, ",") + `]}}`
			})
			chat.push(message(1, "go"))
			waitForTexts(t, server, 1)
			sent := server.last()["messageId"].(string)
			server.tell(runIs("run:1", 1, "running", sent), fmt.Sprintf(`turn-item.updated {"id":"item:1","type":"error","runId":"run:1","status":"failed","ordinal":20,"failure":{"class":%q,"message":"Usage limit reached.","resetAt":%s}}`, test.class, test.resetAt),
				runIs("run:1", 1, "failed", sent))
			waitForChat(t, chat, test.want)
		})
	}
}

// background plays a chat turn and a T3 turn that each leave a command running, or only the given one, and
// then the run that T3 starts when one ends.
func background(pending ...string) []string {
	tasks := []string{}
	for _, run := range pending {
		tasks = append(tasks, fmt.Sprintf(`{"taskId":"task:%[1]s","kind":"command","runId":%[1]q}`, run))
	}
	return []string{runIs("run:chat", 1, "completed", "c3:msg:1"), runIs("run:desk", 2, "completed", "typed:1"), runIs("run:chat 2", 3, "completed", "c3:msg:2"),
		`provider-thread.updated {"id":"provider-thread:1","pendingBackgroundTasks":[` + strings.Join(tasks, ",") + `]}`,
		runIs("run:late", 4, "running", "message:thread:1"), `message.updated {"id":"message:thread:1","runId":"run:late","createdBy":"agent","notification":{"source":{"kind":"background_command"}}}`,
		`provider-thread.updated {"id":"provider-thread:1","pendingBackgroundTasks":[]}`,
		says("run:late", "it finished"), runIs("run:late", 4, "completed", "message:thread:1")}
}

func TestBackgroundWorkGoesWhereItsTurnCameFrom(t *testing.T) {
	for name, test := range map[string]struct{ pending, want []string }{
		"a chat turn, with a T3 turn in between": {[]string{"run:chat"}, []string{"it finished"}},
		"a T3 turn":                              {[]string{"run:desk"}, nil},
		"one of each":                            {[]string{"run:chat", "run:desk"}, []string{"Something in the background finished; see T3."}},
		"two chat turns":                         {[]string{"run:chat", "run:chat 2"}, []string{"it finished"}},
	} {
		t.Run(name, func(t *testing.T) {
			c := connected()
			play(t, c, made(background(test.pending...)...))
			if got := sent(c); !startsWith(got, test.want) {
				t.Errorf("sent %q, want %q", got, test.want)
			}
		})
	}
}

// subagent is the one item that T3 keeps for a subagent, at the run that had it work last.
func subagent(name, run, status string) string {
	return fmt.Sprintf(`turn-item.updated {"id":"item:%[1]s","type":"subagent","childThreadId":%[1]q,"runId":%[2]q,"status":%[3]q}`, name, run, status)
}

func pendingOf(runs ...string) string {
	tasks := []string{}
	for _, run := range runs {
		tasks = append(tasks, fmt.Sprintf(`{"taskId":"task:%[1]s","kind":"command","runId":%[1]q}`, run))
	}
	return `provider-thread.updated {"id":"provider-thread:1","pendingBackgroundTasks":[` + strings.Join(tasks, ",") + `]}`
}

const mixed = "Something in the background finished; see T3."

// What T3 says a run is about that it begins by itself.
const (
	aCommandEnded  = `{"kind":"background_command"}`
	aSubagentEnded = `{"kind":"background_task","work":"subagent"}`
	aEnded         = `{"kind":"background_task","work":"subagent","childThreadId":"a"}`
	bEnded         = `{"kind":"background_task","work":"subagent","childThreadId":"b"}`
	workEnded      = `{"kind":"background_task"}`
	aMonitorSpoke  = `{"kind":"monitor"}`
	aWatchSpoke    = `{"kind":"monitor","pullRequest":{"number":1}}`
	anAgentWrote   = ""
)

// wakes are the two events with which T3 begins a run by itself.
func wakes(run string, ordinal int, status, about string) []string {
	if about != "" {
		about = `,"notification":{"source":` + about + `}`
	}
	return []string{runIs(run, ordinal, status, "notice:"+run), fmt.Sprintf(`message.updated {"id":"notice:%[1]s","runId":%[1]q,"createdBy":"agent"%s}`, run, about)}
}

func writes(run string, ordinal int, message string) []string {
	return []string{runIs(run, ordinal, "running", message), fmt.Sprintf(`message.updated {"id":%q,"runId":%q,"createdBy":"user"}`, message, run)}
}

func answers(run string, ordinal int, message string) []string {
	return []string{says(run, "from "+run), runIs(run, ordinal, "completed", message)}
}

// stamped gives runs and items the times that T3 does: a second for each event.
func stamped(events ...string) []change {
	changes, first := made(events...), map[string]time.Time{}
	for i := range changes {
		fields := map[string]any{}
		_ = json.Unmarshal(changes[i].Payload, &fields)
		note := func(name string, isSo bool) {
			key := fmt.Sprint(name, fields["id"], fields["runId"])
			if first[key].IsZero() && isSo {
				first[key] = start.Add(time.Duration(i) * time.Second)
			}
			if isSo {
				fields[name] = first[key]
			}
		}
		if isRun := changes[i].Type == "run.updated"; isRun || slices.Contains([]any{"subagent", "user_message", "assistant_message"}, fields["type"]) {
			note("requestedAt", isRun)
			note("startedAt", fields["status"] != "queued")
			note("completedAt", fields["status"] == "completed")
			changes[i].Payload, _ = json.Marshal(fields)
		}
	}
	return changes
}

// restarted is what a C3 knows that read the saved state, once it has looked at the thread as T3 has it by now, and heard
// what came after that state.
func restarted(t *testing.T, saved string, seen, events []change) *conversation {
	t.Helper()
	state := &threadState{}
	if err := json.Unmarshal([]byte(saved), state); err != nil {
		t.Fatal(err)
	}
	for _, chat := range state.Chats {
		chat.makeMaps()
	}
	after, c := state.Sequence, newConversation(state)
	for _, change := range seen {
		c.put(change.update(t).Events[0].Record)
	}
	for _, change := range events {
		if change.Sequence > after {
			c.apply(change.update(t), start)
		}
	}
	return c
}

// The answer to background work goes to the chat whose turn started it and to no other, wherever C3 stops and starts again.
func TestTheEndOfASubagentAnswersWhoStartedIt(t *testing.T) {
	const board = "board/12"
	page, ofBoard := messagePrefix+pageMark+"x"+chatMark(board), messagePrefix+"x"+chatMark(board)
	guest := messagePrefix + guestMark + "x" + chatMark(routeID(alpha()))
	turn := func(run string, ordinal int, message string, between ...string) []string {
		return slices.Concat(writes(run, ordinal, message), between, answers(run, ordinal, message))
	}
	woken := func(run string, ordinal int, about string, between ...string) []string {
		return slices.Concat(wakes(run, ordinal, "running", about), between, answers(run, ordinal, "notice:"+run))
	}
	works, ended := func(run string) string { return subagent("a", run, "running") }, func(run string) string { return subagent("a", run, "completed") }
	chain := func(message string) []string {
		return slices.Concat(turn("run:1", 1, message, works("run:1")), []string{ended("run:1")}, woken("run:2", 2, aEnded, works("run:2")),
			woken("run:3", 3, aEnded, ended("run:2"), works("run:3")), woken("run:4", 4, aEnded, subagent("b", "run:4", "running")), []string{ended("run:3")}, woken("run:5", 5, bEnded))
	}
	all := func(chat string) []string {
		return []string{chat + "from run:1", chat + "from run:2", chat + "from run:3", chat + "from run:4", chat + "from run:5"}
	}
	command, desk := turn("run:1", 1, "c3:msg:1", pendingOf("run:1")), func(between ...string) []string { return turn("run:2", 2, "typed:2", between...) }
	monitor := func(run string) string { return strings.ReplaceAll(pendingOf(run), `"command"`, `"monitor"`) }
	goesOn := func(why string) []string {
		return []string{`run.updated {"id":"run:4","ordinal":4,"status":"running","userMessageId":"message:on","` + why + `":"run:2"}`, `message.updated {"id":"message:on","runId":"run:4","createdBy":"agent"}`,
			says("run:4", "from run:4"), `run.updated {"id":"run:4","ordinal":4,"status":"completed","userMessageId":"message:on","` + why + `":"run:2"}`}
	}
	for name, test := range map[string]struct {
		events []string
		want   []string
	}{
		"a subagent alone":        {slices.Concat(turn("run:1", 1, "c3:msg:1", works("run:1")), woken("run:2", 2, aEnded, ended("run:1"))), []string{"from run:1", "from run:2"}},
		"one of a turn in T3":     {slices.Concat(turn("run:1", 1, "typed:1", works("run:1")), woken("run:2", 2, aEnded)), nil},
		"it goes on again":        {chain("c3:msg:1"), all("")},
		"the same, begun in T3":   {chain("typed:1"), nil},
		"the same, by a guest":    {chain(guest), all("")},
		"the same, on a board":    {chain(ofBoard), all(board + ": ")},
		"the same, by its script": {chain(page), all(board + ": ")},
		"another turn in between": {slices.Concat(turn("run:1", 1, "typed:1", works("run:1")), turn("run:2", 2, "c3:msg:2"), woken("run:3", 3, aEnded)), []string{"from run:2"}},
		"T3 begins another run first, and then the one for its end": {slices.Concat(turn("run:1", 1, "c3:msg:1", works("run:1")), []string{ended("run:1")}, desk(), woken("run:3", 3, aSubagentEnded)),
			[]string{"from run:1", "from run:3"}},
		"a T3 turn has the chat's go on":                   {slices.Concat(turn("run:1", 1, "c3:msg:1", works("run:1"), ended("run:1")), desk(works("run:2")), woken("run:3", 3, aEnded)), []string{"from run:1"}},
		"of a T3 turn, while a command of the chat's runs": {slices.Concat(command, desk(works("run:2")), woken("run:3", 3, aEnded)), []string{"from run:1"}},
		"of the chat's, while a monitor of a T3 turn runs": {slices.Concat(turn("run:1", 1, "c3:msg:1", works("run:1")), desk(monitor("run:2")), woken("run:3", 3, aEnded)), []string{"from run:1", mixed}},
		"it began in the turn that T3 names it for":        {slices.Concat(desk(), wakes("run:3", 3, "running", aEnded), []string{works("run:3")}, answers("run:3", 3, "notice:run:3")), nil},
		"two of a T3 turn end together, while that runs": {slices.Concat(command, desk(works("run:2"), subagent("b", "run:2", "running")), []string{ended("run:2"), subagent("b", "run:2", "completed")}, woken("run:3", 3, aSubagentEnded)),
			[]string{"from run:1"}},
		"a command of a T3 turn has news, after the chat's subagent ended": {slices.Concat(turn("run:1", 1, "c3:msg:1", works("run:1")), desk(pendingOf("run:2"), ended("run:1")), woken("run:3", 3, aCommandEnded), woken("run:4", 4, aCommandEnded)),
			[]string{"from run:1"}},
		"another agent writes while a command runs":                 {slices.Concat(command, woken("run:2", 2, anAgentWrote)), []string{"from run:1"}},
		"a watched pull request has news while a monitor runs":      {slices.Concat(turn("run:1", 1, "c3:msg:1", monitor("run:1")), woken("run:2", 2, aWatchSpoke)), []string{"from run:1"}},
		"work of the chat's ends, and a T3 turn waited for its own": {slices.Concat(command, desk(works("run:2"), ended("run:2")), woken("run:3", 3, workEnded)), []string{"from run:1", "from run:3"}},
		"work of a T3 turn ends, and the chat's waited for its own": {slices.Concat(turn("run:1", 1, "c3:msg:1", works("run:1"), ended("run:1")), desk(pendingOf("run:2")), woken("run:3", 3, workEnded)), []string{"from run:1"}},
		"it goes on in a T3 turn while the run waits": {slices.Concat(turn("run:1", 1, "c3:msg:1", works("run:1"), ended("run:1")), writes("run:2", 2, "typed:2"), wakes("run:3", 3, "queued", aEnded), []string{works("run:2")}, answers("run:2", 2, "typed:2"), woken("run:3", 3, aEnded)),
			[]string{"from run:1", "from run:3"}},
		"it goes on in a chat's turn while a T3 turn's run waits": {slices.Concat(turn("run:1", 1, "typed:1", works("run:1"), ended("run:1")), writes("run:2", 2, "c3:msg:2"), wakes("run:3", 3, "queued", aEnded), []string{works("run:2")}, answers("run:2", 2, "c3:msg:2"), woken("run:3", 3, aEnded)),
			[]string{"from run:2"}},
		"commands one after another": {slices.Concat(command, woken("run:2", 2, aCommandEnded, pendingOf("run:2")), woken("run:3", 3, aCommandEnded, pendingOf("run:3")), woken("run:4", 4, aCommandEnded, pendingOf())), all("")[:4]},
		"a run goes on when a limit ends": {slices.Concat(command, wakes("run:2", 2, "running", aCommandEnded), []string{runIs("run:2", 2, "failed", "notice:run:2")}, turn("run:3", 3, "typed:3"), goesOn("usageLimitContinuationOfRunId")),
			[]string{"from run:1", "The turn failed: T3 gives no reason.", "from run:4"}},
		"a run goes on after T3 restarts": {slices.Concat(command, wakes("run:2", 2, "running", aCommandEnded), []string{runIs("run:2", 2, "cancelled", "notice:run:2")}, turn("run:3", 3, "typed:3"), goesOn("restartContinuationOfRunId")),
			[]string{"from run:1", "from run:4"}},
	} {
		t.Run(name, func(t *testing.T) {
			sentBy := func(c *conversation) (texts []string) {
				for _, chat := range c.Chats {
					for _, line := range chat.Outbox {
						texts = append(texts, strings.TrimPrefix(chat.Route+": "+line.Text, routeID(alpha())+": "))
					}
				}
				return texts
			}
			events, first := stamped(test.events...), connected()
			first.Chats = append(first.Chats, newChatState("web/1"), newChatState(board))
			if strings.Contains(name, "a guest") || strings.Contains(name, "script") {
				first.Output = "web/1" // which gets nothing that others than the owner are behind
			}
			for stop := range len(events) + 1 {
				saved := asJSON(first.threadState)
				if got := sentBy(restarted(t, saved, events[:stop], events)); !slices.Equal(got, test.want) {
					t.Errorf("stopped before event %d: sent %q, want %q", stop, got, test.want)
				}
				// C3 was away until all was over, or T3 has only the whole left. That can lose an answer, but none goes astray.
				late, gap := restarted(t, saved, events, events), restarted(t, saved, events, nil)
				gap.apply(snapshotOf(t, events), start)
				for _, text := range append(sentBy(late), sentBy(gap)...) {
					if !slices.Contains(test.want, text) && (!strings.HasSuffix(text, mixed) || test.want == nil) {
						t.Errorf("away from event %d on: sent %q, want of %q", stop, text, test.want)
					}
				}
				if stop < len(events) {
					first.apply(events[stop].update(t), start)
				}
			}
			if got := sentBy(first); !slices.Equal(got, test.want) {
				t.Errorf("sent %q, want %q", got, test.want)
			}
		})
	}
}

// A message can come in as a run ends. The agent then answers it in a run that T3 begins without a word on what it is about.
func TestAMessageAtTheEndOfARunIsAnsweredInTheNext(t *testing.T) {
	const ofChat = "c3:msg:1"
	comesIn := func(message, status string) []string {
		item := strings.Replace(userMessage(message, "run:1", 20), `"completed"`, `"`+status+`"`, 1)
		return []string{fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user"}`, message), item}
	}
	late, ofGuest := comesIn("c3:msg:late", "completed"), messagePrefix+guestMark+"x"+chatMark(routeID(alpha()))
	deskCommand := []string{`provider-thread.updated {"id":"provider-thread:1","pendingBackgroundTasks":[{"taskId":"a","kind":"command","runId":"run:0"}]}`}
	for name, test := range map[string]struct {
		first, about        string
		before, late, after []string // the run's last words, those, and its end
		want                string
	}{
		"in a turn of the chat":            {first: ofChat, about: workEnded, late: late, want: "from run:2"},
		"in a turn of T3's":                {first: "typed:1", about: workEnded, late: late, want: "from run:2"},
		"the agent hasn't got it yet":      {first: ofChat, about: workEnded, before: comesIn("c3:msg:late", "pending"), want: "from run:2"},
		"the agent read it before":         {first: ofChat, about: workEnded, before: late}, // a wake-up that a turn of T3's asked for
		"none came in":                     {first: ofChat, about: workEnded},
		"typed in T3":                      {first: ofChat, about: workEnded, late: comesIn("typed:2", "completed")},
		"the next run comes later":         {first: ofChat, about: workEnded, late: late, after: []string{says("run:0", "x"), says("run:0", "x")}},
		"T3 says what it is about":         {first: ofChat, about: aCommandEnded, late: late},
		"work of a turn of T3's goes on":   {first: ofChat, about: workEnded, before: deskCommand, late: late, want: mixed},
		"another agent wrote":              {first: ofChat, about: anAgentWrote, late: late},
		"a guest's, in a turn of the chat": {first: ofChat, about: workEnded, late: comesIn(ofGuest, "completed"), want: "from run:2"},
	} {
		c := connected()
		play(t, c, stamped(slices.Concat(writes("run:0", 1, "typed:0"), answers("run:0", 1, "typed:0"), writes("run:1", 2, test.first), test.before, []string{says("run:1", "from run:1")},
			test.late, []string{runIs("run:1", 2, "completed", test.first)}, test.after, wakes("run:2", 3, "running", test.about), answers("run:2", 3, "notice:run:2"))...))
		got := slices.DeleteFunc(sent(c), func(text string) bool { return text != "from run:2" && text != mixed })
		if strings.Join(got, "|") != test.want {
			t.Errorf("%s: sent %q of the next run, want %q", name, got, test.want)
		}
		isGuests := c.holds("run:2", func(message t3.Message) bool { return strings.Contains(message.ID, guestMark) }, map[string]bool{})
		if isGuests != strings.HasPrefix(name, "a guest's") {
			t.Errorf("%s: a guest is behind it: %v", name, isGuests)
		}
	}
}

// What T3 says a run is about decides which work pending can have begun it, and so which chat gets the answer.
func TestWhatT3SaysARunIsAboutDecidesWhoseItIs(t *testing.T) {
	const atWork, over, waitedFor = "at work", "over since", "its own turn waited for it"
	kinds := []string{"command", "monitor", "background_task", atWork, over, waitedFor}
	for about, counts := range map[string][]string{
		aCommandEnded:              {"command", "monitor", "background_task"},
		aSubagentEnded:             {"monitor", atWork, over},
		aMonitorSpoke:              {"command", "monitor", "background_task"},
		aWatchSpoke:                nil,
		anAgentWrote:               nil,
		workEnded:                  {"command", "monitor", "background_task", atWork, over},
		`{"kind":"system"}`:        {"command", "monitor", "background_task", atWork, over},
		`{"kind":"something new"}`: {"command", "monitor", "background_task", atWork, over},
		`{"kind":"subagent"}`:      {"monitor", atWork, over}, // T3's newer names
		`{"kind":"command"}`:       {"command", "monitor", "background_task"},
		`{"kind":"subagent","childThreadId":"x"}`: {"monitor", "?"}, // one that C3 never saw
	} {
		for _, message := range []string{"c3:msg:1", messagePrefix + guestMark + "x" + chatMark(routeID(alpha()))} {
			for _, ofChat := range kinds {
				for _, ofDesk := range kinds {
					tasks, after := []string{}, []string{}
					during := func(run, kind string) (events []string) {
						switch kind {
						case atWork:
							return []string{subagent(run, run, "running")}
						case over:
							after = append(after, subagent(run, run, "completed"))
							return []string{subagent(run, run, "running")}
						case waitedFor:
							return []string{subagent(run, run, "running"), subagent(run, run, "completed")}
						}
						tasks = append(tasks, fmt.Sprintf(`{"taskId":%[1]q,"kind":%[2]q,"runId":%[1]q}`, run, kind))
						return []string{`provider-thread.updated {"id":"provider-thread:1","pendingBackgroundTasks":[` + strings.Join(tasks, ",") + `]}`}
					}
					c := connected()
					play(t, c, stamped(slices.Concat(writes("run:1", 1, message), during("run:1", ofChat), answers("run:1", 1, message), writes("run:2", 2, "typed:2"), during("run:2", ofDesk), answers("run:2", 2, "typed:2"),
						after, wakes("run:3", 3, "running", about), answers("run:3", 3, "notice:run:3"))...))
					isChats, isDesks := slices.Contains(counts, ofChat), slices.Contains(counts, ofDesk) || slices.Contains(counts, "?")
					want := []string{"from run:1"}
					if isChats && isDesks {
						want = append(want, mixed)
					} else if isChats {
						want = append(want, "from run:3")
					}
					if got := sent(c); !slices.Equal(got, want) {
						t.Errorf("%q, with %s of the chat's and %s of T3's: sent %q, want %q", about, ofChat, ofDesk, got, want)
					}
					isGuests := c.holds("run:3", func(message t3.Message) bool { return strings.Contains(message.ID, guestMark) }, map[string]bool{})
					if want := isChats && strings.Contains(message, guestMark) || slices.Contains(counts, "?"); isGuests != want {
						t.Errorf("%q, with %s of %s: a guest is behind it: %v", about, ofChat, message, isGuests)
					}
				}
			}
		}
	}
}

// A run that is cut off and the one that goes on with it can come in one update.
func TestARunThatGoesOnInTheSameUpdateKeepsItsChat(t *testing.T) {
	c := connected()
	play(t, c, made(slices.Concat(writes("run:1", 1, "c3:msg:1"), []string{pendingOf("run:1")}, answers("run:1", 1, "c3:msg:1"))...))
	update := t3.Update{Sequence: c.Sequence + 1}
	for _, change := range made(append(wakes("run:2", 2, "cancelled", aCommandEnded), `run.updated {"id":"run:3","ordinal":3,"status":"running","userMessageId":"message:on","restartContinuationOfRunId":"run:2"}`)...) {
		update.Events = append(update.Events, change.update(t).Events...)
	}
	c.apply(update, start)
	if c.turnOf(c.chat(), "run:3") != chatTurn {
		t.Errorf("run:2 began by %q", c.startedBy["run:2"])
	}
}

func TestWhichSubagentsCanWakeTheirThread(t *testing.T) {
	runs := stamped(slices.Concat(writes("run:1", 1, "typed:1"), answers("run:1", 1, "typed:1"), writes("run:2", 2, "typed:2"), answers("run:2", 2, "typed:2"), writes("run:3", 3, "typed:3"))...)
	since := start.Add(4 * time.Second) // the last run but one began
	item := func(status string, ended string) string {
		return fmt.Sprintf(`turn-item.updated {"id":"a","type":"subagent","runId":"run:1","status":%q,"completedAt":%q}`, status, ended)
	}
	for name, test := range map[string]struct {
		item             string
		isAtWork, canYet bool
	}{
		"at work":             {item("running", ""), true, true},
		"over since then":     {item("completed", since.Format(time.RFC3339)), false, true},
		"over before":         {item("completed", since.Add(-time.Second).Format(time.RFC3339)), false, false},
		"T3 doesn't say when": {item("idle", ""), false, true},
		"T3 names no run":     {strings.Replace(item("running", ""), `"run:1"`, "null", 1), false, false},
		"for a run to come":   {strings.Replace(item("running", ""), "run:1", "run:5", 1), true, false}, // the view is ahead
	} {
		c := connected()
		play(t, c, runs)
		c.put(&t3.Run{ID: "run:4", Ordinal: 4}) // never started, so it doesn't count
		c.put(&t3.Run{ID: "run:5", Ordinal: 5})
		play(t, c, made(test.item))
		if isAtWork, canYet := len(c.taskRuns(0)) > 0, len(c.taskRuns(5)) > 0; isAtWork != test.isAtWork || canYet != test.canYet {
			t.Errorf("%s: at work %v, can wake %v", name, isAtWork, canYet)
		}
	}
}

// T3 shows the message of a run a few events after the run, and what began it can be over by then.
func TestTheMarksOfOthersHoldUntilT3ShowsTheMessage(t *testing.T) {
	message := messagePrefix + guestMark + "x" + chatMark(routeID(alpha()))
	for about, isGuests := range map[string]bool{aEnded: true, aCommandEnded: false} {
		c := connected()
		wake := wakes("run:4", 4, "running", about)
		events := stamped(slices.Concat(writes("run:1", 1, message), []string{subagent("a", "run:1", "running")}, answers("run:1", 1, message), writes("run:2", 2, "typed:2"), []string{subagent("a", "run:1", "completed")},
			answers("run:2", 2, "typed:2"), writes("run:3", 3, "typed:3"), answers("run:3", 3, "typed:3"), wake)...)
		play(t, c, events[:len(events)-1])
		if !c.isOtherWaiting() {
			t.Error("nobody waits before the message")
		}
		c.isChanged = false
		if play(t, c, events[len(events)-1:]); c.isOtherWaiting() != isGuests || !c.isChanged {
			t.Errorf("%s: a guest waits: %v; to be saved: %v", about, !isGuests, c.isChanged)
		}
	}
}

// While C3 was away, another run had the subagent of a guest's or a page's turn go on. C3 can't tell then who began the
// run at its end, so nobody gets the answer, and nobody takes the run for the owner's.
func TestTheMarksOfOthersHoldWhenC3CantTell(t *testing.T) {
	for _, mark := range []string{guestMark, pageMark} {
		message := messagePrefix + mark + "x" + chatMark(routeID(alpha()))
		before := slices.Concat(writes("run:1", 1, message), []string{subagent("a", "run:1", "running")}, answers("run:1", 1, message))
		events := stamped(slices.Concat(before, wakes("run:2", 2, "running", aEnded), []string{subagent("a", "run:2", "running")}, answers("run:2", 2, "notice:run:2"))...)
		first := connected()
		play(t, first, events[:len(before)])
		saved := asJSON(first.threadState)
		for _, status := range []string{"running", "completed"} { // T3 may not have begun the run for its end yet
			if play(t, first, made(subagent("a", "run:1", status))); !first.isOtherWaiting() {
				t.Errorf("%s nobody waits, and the subagent is %s", mark, status)
			}
		}
		second := restarted(t, saved, events, events)
		if chat, isBound := second.boundTo("run:2"); chat != nil || !isBound || second.turnOf(second.chat(), "run:2") == chatTurn || !second.isOtherWaiting() || slices.Contains(sent(second), "from run:2") {
			t.Errorf("%s bound %v, to %v; sent %q", mark, isBound, chat, sent(second))
		}
	}
}

// So it is for the agent's tools, even if it says that the user asked, and for the owner who is asked for a yes.
func TestNobodyTakesARunOfUnknownOriginForTheOwners(t *testing.T) {
	m := aMember(t)
	m.Chats = []*chatState{newChatState(routeID(alpha()))}
	play(t, m.conversation, stamped(append(writes("run:1", 1, "c3:msg:1"), subagent("a", "run:3", "running"))...))
	play(t, m.conversation, made(append(wakes("run:2", 2, "running", aEnded), with(asksAbout("command", "ls", aCommand), "run:1", "run:2")...)...))
	if now := (served{m}).Talk(); !now.IsBound || now.Only != "" || now.IsByOperator {
		t.Errorf("the agent's tools have %+v", now)
	} else if _, refusal := now.place("reply", "", true); refusal != boundText {
		t.Errorf("a reply goes out: %q", refusal)
	}
	if c := m.approval(m.chat(), m.items["asks:a"], start); !strings.HasSuffix(c.note, guestText+"\n"+pageText) {
		t.Errorf("the owner reads %q", c.note)
	}
}

// A file from before C3 kept who started what an ended run did loads, and one with an empty entry.
func TestAThreadFromBeforeEndedRunsWereKept(t *testing.T) {
	folder := t.TempDir()
	old := `{"Version":3,"Threads":{"thread:1":{"Folder":"/work","Sequence":100003,"LastRun":2,"Open":{"run:2":["run:1"]},"TasksOf":{},"Chats":[{"Route":"` + routeID(alpha()) + `"}]}}}`
	if err := os.WriteFile(filepath.Join(folder, "threads.json"), []byte(old), 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := openStore(folder)
	if err != nil {
		t.Fatal(err)
	}
	events := stamped(slices.Concat(writes("run:1", 1, "c3:msg:1"), wakes("run:2", 2, "running", aCommandEnded), answers("run:2", 2, "notice:run:2"),
		[]string{subagent("a", "run:2", "completed")}, wakes("run:3", 3, "running", aSubagentEnded), answers("run:3", 3, "notice:run:3"))...)
	saved := asJSON(store.thread("thread:1"))
	for _, saved := range []string{saved, strings.Replace(saved, `"Open"`, `"Ended":[[],null],"Open"`, 1)} {
		if got := sent(restarted(t, saved, events[:4], events)); !slices.Equal(got, []string{"from run:2", "from run:3"}) {
			t.Errorf("sent %q from %s", got, saved)
		}
	}
}

func TestOnlyTheLastRunsThatT3BeganAreKept(t *testing.T) {
	c := connected()
	play(t, c, made(slices.Concat(writes("run:1", 1, "c3:msg:1"), []string{pendingOf("run:1")}, answers("run:1", 1, "c3:msg:1"))...))
	for i := 2; i <= 400; i += 2 {
		one, two := fmt.Sprint("run:", i), fmt.Sprint("run:", i+1)
		play(t, c, made(slices.Concat(wakes(one, i, "running", aCommandEnded), []string{pendingOf(one)}, answers(one, i, "notice:"+one), writes(two, i+1, "typed:"+two), answers(two, i+1, "typed:"+two))...))
	}
	if len(sent(c)) != 201 || len(c.Ended) != 100 || c.Ended[0][0] != "run:202" || c.Ended[99][0] != "run:400" {
		t.Errorf("%d answers; kept %q", len(sent(c)), c.Ended)
	}
}

// Two lanes of commands overlap all the time, so each run can have been begun by any of the two before it.
func TestALongRowOfRunsIsTracedFast(t *testing.T) {
	c := connected()
	events := slices.Concat(writes("run:1", 1, "c3:msg:1"), answers("run:1", 1, "c3:msg:1"), writes("run:2", 2, "c3:msg:2"), answers("run:2", 2, "c3:msg:2"))
	for i := 3; i <= 60; i++ {
		run := fmt.Sprint("run:", i)
		events = slices.Concat(events, []string{pendingOf(fmt.Sprint("run:", i-2), fmt.Sprint("run:", i-1))}, wakes(run, i, "running", aCommandEnded), answers(run, i, "notice:"+run))
	}
	play(t, c, made(events...))
	for _, c := range []*conversation{c, restarted(t, asJSON(c.threadState), made(events...), nil)} {
		best := time.Hour // other tests keep the machine busy
		for range 20 {
			began := time.Now()
			if _, isBound := c.boundTo("run:60"); isBound || c.turnOf(c.chat(), "run:60") != chatTurn {
				t.Fatal("it isn't the chat's")
			}
			best = min(best, time.Since(began))
		}
		if best > 5*time.Millisecond {
			t.Errorf("it took %v", best)
		}
	}
}

// Whose a run is depends on the turns of persons that it leads back to, whichever ways lead there.
func TestTracingFindsEveryTurnBehindARun(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	for range 300 {
		c, behind := connected(), map[string]map[turn]bool{}
		for i := range 9 {
			run := fmt.Sprint("run:", i)
			behind[run] = map[turn]bool{}
			if kind := random.IntN(5); i < 2 || kind < 2 {
				c.runs[run] = t3.Run{ID: run, UserMessageID: []string{"typed:", "c3:msg:"}[kind%2] + run}
				behind[run][turn(kind%2)] = true
				continue
			}
			c.runs[run] = t3.Run{ID: run, UserMessageID: "notice:" + run}
			c.messages["notice:"+run] = t3.Message{ID: "notice:" + run, CreatedBy: "agent"}
			for range 1 + random.IntN(3) {
				parent := fmt.Sprint("run:", random.IntN(i))
				c.startedBy[run] = append(c.startedBy[run], parent)
				maps.Copy(behind[run], behind[parent])
			}
		}
		for run, turns := range behind {
			want := deskTurn
			if turns[chatTurn] {
				want = map[bool]turn{true: mixedTurn, false: chatTurn}[turns[deskTurn]]
			}
			if got := c.turnOf(c.chat(), run); got != want {
				t.Fatalf("%s is %v, not %v, in %v", run, got, want, c.startedBy)
			}
		}
	}
	c := connected()
	for run, parent := range map[string]string{"run:1": "run:2", "run:2": "run:1"} { // T3 never sends this
		c.runs[run] = t3.Run{ID: run, RestartContinuationOfRunID: parent}
	}
	if got := c.turnOf(c.chat(), "run:1"); got != deskTurn {
		t.Errorf("two runs that go on with each other are %v", got)
	}
}

func TestAReplyStandsForTheAnswerOfItsOwnRunOnly(t *testing.T) {
	for name, test := range map[string]struct {
		replied string
		events  []change
		want    []string
	}{
		"replied":                             {"run:4", recorded(t, "delegated")[:21], nil},
		"the delegated result comes later":    {"run:4", recorded(t, "delegated"), []string{"The child declined"}},
		"replied, then T3 restarted":          {"run:1", append(recorded(t, "restarted"), made(says("run:2", "again"), `run.updated {"id":"run:2","ordinal":2,"status":"completed","userMessageId":"message:restart-continuation:run:1","restartContinuationOfRunId":"run:1"}`)...), nil},
		"replied, and the background ends it": {"run:1", recorded(t, "steered"), []string{"SLEEP-DONE"}},
	} {
		t.Run(name, func(t *testing.T) {
			c := connected()
			c.chat().Replied = test.replied
			play(t, c, test.events)
			if got := sent(c); !startsWith(got, test.want) {
				t.Errorf("sent %q, want %q", got, test.want)
			}
		})
	}
}

// Wherever C3 stops and starts again, each answer goes out once.
func TestARestartOfC3LosesAndRepeatsNoAnswer(t *testing.T) {
	for _, name := range []string{"steered", "delegated"} {
		events := recorded(t, name)
		whole := connected()
		play(t, whole, events)
		for stop := range events {
			first := connected()
			first.Sequence = 0
			first.apply(t3.Update{Sequence: 1, Snapshot: true}, start)
			saved, _ := json.Marshal(first.threadState)
			for _, change := range events[:stop] {
				first.isChanged = false
				if first.apply(change.update(t), start); first.isChanged {
					saved, _ = json.Marshal(first.threadState)
				}
			}
			late, _ := json.Marshal(first.threadState)         // something else, such as a line that went out, can have it saved at any event
			for i, isGap := range []bool{false, true, false} { // T3 replays what came after, or has only the whole
				state := &threadState{}
				if err := json.Unmarshal([][]byte{saved, saved, late}[i], state); err != nil {
					t.Fatal(err)
				}
				after, second := state.Sequence, newConversation(state)
				for _, change := range events { // what the snapshot at the start shows
					second.put(change.update(t).Events[0].Record)
				}
				if isGap {
					second.apply(snapshotOf(t, events), start)
				} else {
					for _, change := range events {
						if change.Sequence > after {
							second.apply(change.update(t), start)
						}
					}
				}
				got, want := sent(second), sent(whole)
				isLost := isGap && len(got) == 1 && name == "steered" // which command ended isn't in a snapshot
				if !slices.Equal(got, want) && !isLost {
					t.Errorf("%s, stopped before event %d, gap %v: sent %q, want %q", name, stop, isGap, got, want)
				}
			}
		}
	}
}

// C3 was away as both ended. T3 tells of the second agent first, and of the first one's turn before its task.
func TestTheTasksOfTwoAgentsAfterARestart(t *testing.T) {
	const has = `provider-thread.updated {"id":%q,"pendingBackgroundTasks":[%s]}`
	task := func(id, run string) string { return fmt.Sprintf(`{"taskId":%q,"kind":"command","runId":%q}`, id, run) }
	first := connected()
	play(t, first, made(runIs("run:1", 1, "running", "c3:msg:1"), `message.updated {"id":"c3:msg:1","runId":"run:1","createdBy":"user"}`,
		fmt.Sprintf(has, "p1", task("t1", "run:1")), fmt.Sprintf(has, "p2", task("t2", "run:0"))))
	saved, _ := json.Marshal(first.threadState)
	state := &threadState{}
	if err := json.Unmarshal(saved, state); err != nil {
		t.Fatal(err)
	}
	second := newConversation(state)
	later := made(fmt.Sprintf(has, "p2", ""), runIs("run:1", 1, "completed", "c3:msg:1"), runIs("run:2", 2, "running", "notice:1"),
		`message.updated {"id":"notice:1","runId":"run:2","createdBy":"agent","notification":{"source":{"kind":"background_command"}}}`, fmt.Sprintf(has, "p1", ""))
	for _, change := range append(made(runIs("run:1", 1, "running", "c3:msg:1"), `message.updated {"id":"c3:msg:1","runId":"run:1","createdBy":"user"}`), later...) {
		second.put(change.update(t).Events[0].Record)
	}
	play(t, second, later)
	if got := sent(second); len(got) != 0 || !slices.Equal(second.Open["run:2"], []string{"run:1"}) {
		t.Errorf("sent %q; the next run began with the tasks of %q", got, second.Open["run:2"])
	}
}

func TestWhatWasThereBeforeTheConnectionIsNotSent(t *testing.T) {
	c := connected()
	c.Sequence = 0
	changes := append(recorded(t, "delegated"), made(runIs("run:6", 6, "running", "c3:msg:6"))...)
	c.apply(snapshotOf(t, changes), start)
	if got := sent(c); len(got) != 0 {
		t.Errorf("sent %q", got)
	}
	play(t, c, made(says("run:6", "new"), runIs("run:6", 6, "completed", "c3:msg:6")))
	if got := sent(c); !slices.Equal(got, []string{"new"}) {
		t.Errorf("the run under way as the thread was connected: sent %q", got)
	}
}

func TestSilenceGetsOneLine(t *testing.T) {
	retrying := []string{"The model can't be reached; T3 keeps trying."}
	cutOff := []string{"T3 cut this turn off"}
	waiting := slices.Clip(made(runIs("run:1", 1, "running", "typed:1"), runIs("run:2", 2, "queued", "c3:msg:2"), `message.updated {"id":"c3:msg:2","runId":"run:2","createdBy":"user"}`))
	held := `run.updated {"id":"run:2","ordinal":2,"status":"queued","userMessageId":"c3:msg:2","queueHeld":true}`
	for name, test := range map[string]struct {
		events []change
		after  time.Duration
		want   []string
	}{
		"the model can't be reached":          {recorded(t, "retrying"), 2 * time.Minute, retrying},
		"not for a short while":               {recorded(t, "retrying"), time.Minute, nil},
		"nor in a T3 turn":                    {typed(recorded(t, "retrying")), 2 * time.Minute, nil},
		"nor once it is reached":              {append(recorded(t, "retrying"), made(`turn-item.updated {"id":"item:2","type":"error","runId":"run:2","status":"completed"}`)...), 2 * time.Minute, nil},
		"a run that T3 doesn't go on with":    {recorded(t, "restarted")[:8], time.Minute, cutOff},
		"one that it does":                    {recorded(t, "restarted"), time.Minute, nil},
		"taken out of the queue":              {append(waiting, made(runIs("run:2", 2, "cancelled", "c3:msg:2"))...), 5 * time.Second, []string{"A message that was waiting was taken out of the queue in T3."}},
		"moved into the turn at work":         {append(waiting, made(runIs("run:2", 2, "cancelled", "c3:msg:2"), `message.updated {"id":"c3:msg:2","runId":"run:1","createdBy":"user"}`)...), time.Hour, nil},
		"held back for no known reason":       {append(waiting, made(runIs("run:1", 1, "completed", "typed:1"), held)...), 5 * time.Second, []string{"What was still waiting is held back. It goes first"}},
		"held back, but T3 may still say why": {append(waiting, made(runIs("run:1", 1, "completed", "typed:1"), held)...), time.Second, nil},
		"held back, typed in T3":              {typed(append(waiting, made(held)...)), time.Hour, nil},
		"one that waits for an answer":        {recorded(t, "answered late")[:12], time.Hour, nil},
	} {
		t.Run(name, func(t *testing.T) {
			c := connected()
			play(t, c, test.events)
			for range 3 {
				c.tick(start)
				c.tick(start.Add(test.after))
			}
			if got := sent(c); !startsWith(got, test.want) {
				t.Errorf("sent %q, want %q", got, test.want)
			}
		})
	}
}

func TestTypingIsShownForATurnOfTheChat(t *testing.T) {
	const asking = `runtime-request.updated {"id":"ask:1","kind":"command","status":%q}`
	ours := runIs("run:1", 1, "running", "c3:msg:1")
	for name, test := range map[string]struct {
		events []string
		want   bool
	}{
		"nothing runs":                  {nil, false},
		"it starts":                     {[]string{runIs("run:1", 1, "preparing", "c3:msg:1")}, true},
		"it runs":                       {[]string{ours}, true},
		"it waits for its subagents":    {[]string{runIs("run:1", 1, "waiting", "c3:msg:1")}, true},
		"it is over":                    {[]string{ours, runIs("run:1", 1, "completed", "c3:msg:1")}, false},
		"it is only in the queue":       {[]string{runIs("run:1", 1, "queued", "c3:msg:1")}, false},
		"it was typed at the desk":      {[]string{runIs("run:1", 1, "running", "typed:1")}, false},
		"the desk's runs, ours is next": {[]string{runIs("run:1", 1, "running", "typed:1"), runIs("run:2", 2, "queued", "c3:msg:2")}, false},
		"it waits for the owner":        {[]string{ours, fmt.Sprintf(asking, "pending")}, false},
		"the owner has answered":        {[]string{ours, fmt.Sprintf(asking, "pending"), fmt.Sprintf(asking, "resolved")}, true},
	} {
		t.Run(name, func(t *testing.T) {
			c := connected()
			play(t, c, made(test.events...))
			if c.isTyping(c.chat()) != test.want {
				t.Errorf("typing is shown: %v", !test.want)
			}
			if c.isMuted = true; c.isTyping(c.chat()) {
				t.Error("typing is shown though C3 can't tell whose turn it is")
			}
		})
	}
}

func TestWhatAnAnswerBrings(t *testing.T) {
	file := func(text string, paths ...string) outgoing { return outgoing{Text: text, Files: paths} }
	const link, other = "[📎 report](/work/a.pdf)", "[📎 ](/work/[id] (1).tsx)"
	many, names := "", ""
	var paths []string
	for i := range 12 {
		many += fmt.Sprintf("[📎 x](/work/%d)\n", i)
		if i < 10 {
			names, paths = names+fmt.Sprintf("📎 %d\n", i), append(paths, fmt.Sprintf("/work/%d", i))
		}
	}
	for text, want := range map[string]outgoing{
		link:                                 file("📎 a.pdf", "/work/a.pdf"),
		"Here:\n\n" + link + " \r\n\n":       file("Here:\n📎 a.pdf", "/work/a.pdf"),
		link + "\n\n" + other:                file("📎 a.pdf\n📎 [id] (1).tsx", "/work/a.pdf", "/work/[id] (1).tsx"),
		link + "\nBye.\n" + other:            file(link+"\nBye.\n📎 [id] (1).tsx", "/work/[id] (1).tsx"),
		link + "\n[📎 b](/work/x/.././a.pdf)": file("📎 a.pdf", "/work/a.pdf"),
		many + link:                          file(names+"(Only 10 files go at a time: 10, 11, a.pdf)", paths...),
		"```\n" + link + "\n```\n" + link:    file("```\n"+link+"\n```\n📎 a.pdf", "/work/a.pdf"),
		"See [the plan](t3-thread://v2/abc) and [docs](https://example.com).": file("See the plan and [docs](https://example.com)."),
		"Here:\n![plot](/work/a.png)":                                         {Text: "Here:", Images: []string{"/work/a.png"}},
		"![a](/a.png)\n[📎 a](/a.png)":                                         {Text: "📎 a.png", Images: []string{"/a.png"}, Files: []string{"/a.png"}},
		"[[📎 a](t3-thread://v2/abc)](/work/.env)":                             file("[📎 a](/work/.env)"),
	} {
		line, files := written(text)
		shown, images, _ := strings.Cut(files.Text, "(Also in T3: ")
		if !reflect.DeepEqual(line, want) || !strings.HasSuffix(line.Text, strings.TrimSpace(shown)) || (images != "") != (want.Images != nil) || strings.Count(files.Text, "📎") != len(want.Files) {
			t.Errorf("%q became %+v", text, line)
		}
		if files.Text = ""; !reflect.DeepEqual(files, outgoing{Files: want.Files}) {
			t.Errorf("%q brings %+v after a reply", text, files)
		}
	}
	for _, text := range []string{ // these stay as they are
		"[report](/work/a.pdf)", "/work/a.pdf", "📎 /work/a.pdf", "See " + link, link + ".", link + " " + link, link + " (2 pages, see /work/b)", " " + link, "- " + link, "> " + link, "`" + link + "`", link + "\nBye.",
		"[📎 report](https://example.com/a.pdf)", "[📎 report](file:///work/a.pdf)", "[📎 report](a.pdf)", "[📎 report](/work/a.pdf", "[📎 report]", "```\n" + link + "\n```",
	} {
		if line, files := written(text); !reflect.DeepEqual(line, outgoing{Text: strings.TrimSpace(text)}) || !files.isEmpty() {
			t.Errorf("%q became %+v, and without its words %+v", text, line, files)
		}
	}
}

// An agent's text can be long and odd, and all of C3 waits while it is read.
func TestALongAnswerIsReadFast(t *testing.T) {
	for _, unit := range []string{"word `code` and [link](x) ", "![`a`", "[📎`a`", "[📎 a]((((", "[📎 a](/x)\n", "![a](/x ", "![a](/x)", "\n"} {
		text := strings.Repeat(unit, 100_000/len(unit))
		best := time.Hour // other tests keep the machine busy
		for range 20 {
			began := time.Now()
			written(text)
			best = min(best, time.Since(began))
		}
		if best > 50*time.Millisecond {
			t.Errorf("100 KB of %q took %v", unit, best)
		}
	}
}

// A file or an image goes out without a question, so the turn has to be the owner's alone.
func TestAFileGoesOnlyInTheOwnersTurn(t *testing.T) {
	begins := func(run int, message string) []string {
		return []string{runIs(fmt.Sprint("run:", run), run, "running", message), fmt.Sprintf(`message.updated {"id":%q,"runId":"run:%d","createdBy":"user"}`, message, run)}
	}
	goesOn := `run.updated {"id":"run:2","ordinal":2,"status":"running","userMessageId":"` + messagePrefix + `x","restartContinuationOfRunId":"run:1"}`
	message := func(id, more string) string {
		return fmt.Sprintf(`message.updated {"id":%q,"runId":"run:2",%s}`, id, more)
	}
	byAgent := func(more string) []string {
		return append(begins(1, messagePrefix+"x"), runIs("run:2", 2, "running", "n"), message("n", more))
	}
	with := func(more ...string) []string { return append(begins(2, messagePrefix+"x"), more...) }
	for name, test := range map[string]struct {
		events []string
		isSent bool
	}{
		"the chat's":                     {with(), true},
		"the chat's, after a guest's":    {append(begins(1, messagePrefix+guestMark+"x"), with()...), true},
		"typed in T3":                    {begins(2, "typed"), true},
		"with another of the owner's":    {with(message("typed", `"createdBy":"user"`), message("a", `"createdBy":"agent","role":"assistant"`)), true},
		"a guest's":                      {begins(2, messagePrefix+guestMark+"x"), false},
		"a guest's, T3 names no turn":    {[]string{runIs("run:2", 2, "running", messagePrefix+guestMark+"x"), `message.updated {"id":"` + messagePrefix + guestMark + `x","runId":null,"createdBy":"user"}`}, false},
		"a page's":                       {begins(2, messagePrefix+pageMark+"x"), false},
		"with a guest's message":         {with(message(messagePrefix+guestMark+"y", `"createdBy":"user"`)), false},
		"with a page's":                  {with(message(messagePrefix+pageMark+"y", `"createdBy":"user"`)), false},
		"with another agent's":           {with(message("n", `"createdBy":"agent","role":"user"`)), false},
		"with a schedule's":              {with(message("n", `"createdBy":"user","scheduledTaskId":"task:1"`)), false},
		"with a subagent's end":          {with(message("n", `"createdBy":"agent","delegatedCompletion":{"parentRunId":"run:1"}`)), false},
		"goes on with the chat's":        {append(begins(1, messagePrefix+"x"), goesOn), false},
		"goes on after a usage limit":    {append(begins(1, messagePrefix+"x"), strings.Replace(goesOn, "restart", "usageLimit", 1)), false},
		"a late answer":                  {append(begins(1, messagePrefix+"x"), runIs("run:2", 2, "running", answerPrefix+"a"), message(answerPrefix+"a", `"createdBy":"user"`)), false},
		"unknown":                        {nil, false},
		"its message is unknown":         {[]string{runIs("run:2", 2, "running", messagePrefix+"x")}, false},
		"a schedule's":                   {byAgent(`"createdBy":"user","scheduledTaskId":"task:1"`), false},
		"an agent's":                     {byAgent(`"createdBy":"agent"`), false},
		"a script's of the owner's turn": {byAgent(`"createdBy":"agent","notification":{"sourceRunId":"run:1"}`), false},
	} {
		m, folder := aMember(t), folderWith(t, "a.pdf", "b.png")
		m.server.(*fakeT3).folder = folder
		m.Chats = []*chatState{newChatState(routeID(alpha()))}
		play(t, m.conversation, made(test.events...))
		file, image := filepath.Join(folder, "a.pdf"), filepath.Join(folder, "b.png")
		for _, run := range []string{"run:2", ""} { // a line that a former version kept doesn't say whose it is
			got, inside := goes(m, outgoing{Text: "Here", Images: []string{image}, Files: []string{file}, Run: run})
			want, isSent := fmt.Sprint("Here\n("+notOwn+": b.png, a.pdf)", []string{}, []string{}), test.isSent && run != ""
			if isSent {
				want = fmt.Sprint("Here", []string{image}, []string{file})
			}
			if fmt.Sprint(got.Text, got.Images, got.Files) != want || got.Run != run || isSent != (inside == folder) {
				t.Errorf("%s, of run %q: %+v in %q", name, run, got, inside)
			}
		}
	}
}

// goes is all that goes of an answer, and the folder that the broker opens it through.
func goes(m *member, line outgoing) (all outgoing, folder string) {
	parts, folder := m.partsOf(m.chat(), line)
	all.Run = parts[0].Run
	for _, part := range parts {
		all.Text, all.Images, all.Files = all.Text+part.Text, append(all.Images, part.Images...), append(all.Files, part.Files...)
	}
	return all, folder
}

func folderWith(t *testing.T, names ...string) string {
	t.Helper()
	folder := t.TempDir()
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(folder, name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return folder
}

// What an answer names is looked at when it goes, in the folder that T3 has for the thread then.
func TestOnlyWhatIsInTheFolderNowGoes(t *testing.T) {
	folder, other := folderWith(t, "a.pdf", "b.png"), folderWith(t, "secret.pdf")
	link := filepath.Join(folder, "link.pdf")
	if err := os.Symlink(filepath.Join(other, "secret.pdf"), link); err != nil {
		if runtime.GOOS == "windows" {
			t.Skipf("symlinks unavailable on Windows: %v", err)
		}
		t.Fatal(err)
	}
	file, image, outside := filepath.Join(folder, "a.pdf"), filepath.Join(folder, "b.png"), filepath.Join(other, "secret.pdf")
	for name, test := range map[string]struct {
		change      func(m *member)
		line        outgoing
		text        string
		sent, shown []string // files and images
	}{
		"all are inside":    {nil, outgoing{Text: "x", Files: []string{file}, Images: []string{image}}, "x", []string{file}, []string{image}},
		"one is outside":    {nil, outgoing{Text: "x", Files: []string{outside, file}, Images: []string{image}}, "x\n(" + notHere + ": secret.pdf)", []string{file}, []string{image}},
		"an image is":       {nil, outgoing{Images: []string{outside}}, "(" + notHere + ": secret.pdf)", nil, nil},
		"a link leads out":  {nil, outgoing{Files: []string{link}}, "(" + notHere + ": link.pdf)", nil, nil},
		"the path does":     {nil, outgoing{Files: []string{folder + "/../" + filepath.Base(other) + "/secret.pdf"}}, "(" + notHere + ": secret.pdf)", nil, nil},
		"a folder":          {nil, outgoing{Files: []string{folder}}, "(" + notHere + ": " + filepath.Base(folder) + ")", nil, nil},
		"it is gone":        {nil, outgoing{Files: []string{filepath.Join(folder, "gone.pdf")}}, "(" + notHere + ": gone.pdf)", nil, nil},
		"the thread moved":  {func(m *member) { m.server.(*fakeT3).folder = other }, outgoing{Files: []string{file, outside}}, "(" + notHere + ": a.pdf)", []string{outside}, nil},
		"T3 doesn't answer": {func(m *member) { m.server.(*fakeT3).projection = "away" }, outgoing{Text: "x", Files: []string{file}, Images: []string{image}}, "x\n(" + notSent + ": b.png, a.pdf)", nil, nil},
		"guests may read":   {func(m *member) { m.chat().HasGuests = true }, outgoing{Text: "x", Files: []string{file}, Images: []string{image}}, "x\n(" + notOwn + ": b.png, a.pdf)", nil, nil},
		"the web chat":      {func(m *member) { m.Chats = []*chatState{newChatState(routeID(webChat()))} }, outgoing{Text: "x", Files: []string{file}, Images: []string{image}}, "x\n(" + notInApp + ": b.png, a.pdf)", nil, nil},
	} {
		m := aMember(t)
		m.server.(*fakeT3).folder, m.Folder = folder, folder
		m.Chats = []*chatState{newChatState(routeID(alpha()))}
		play(t, m.conversation, made(runIs("run:1", 1, "running", "message:1"), `message.updated {"id":"message:1","runId":"run:1","createdBy":"user"}`))
		if test.change != nil {
			test.change(m)
		}
		test.line.Run = "run:1"
		if got, _ := goes(m, test.line); got.Text != test.text || !slices.Equal(got.Files, test.sent) || !slices.Equal(got.Images, test.shown) {
			t.Errorf("%s: %+v", name, got)
		}
	}
}

// The words are in the chat already.
func TestTheFilesOfTheLastMessageComeAfterAReply(t *testing.T) {
	for text, want := range map[string][]outgoing{
		"As I wrote.\n![b](/work/b.png)\n[📎 a](/work/a.pdf)": {{Text: "📎 a.pdf\n(Also in T3: b.png)", Files: []string{"/work/a.pdf"}, Run: "run:1"}},
		"As I wrote.\n![b](/work/b.png)":                     {{Text: "(Also in T3: b.png)", Run: "run:1"}},
		"As I wrote.":                                        nil,
	} {
		c := connected()
		message := messagePrefix + "x" + chatMark(c.chat().Route)
		play(t, c, made(runIs("run:1", 1, "running", message), `message.updated {"id":"`+message+`","runId":"run:1","createdBy":"user"}`))
		c.chat().Replied = "run:1"
		play(t, c, made(says("run:1", text), runIs("run:1", 1, "completed", message)))
		if !reflect.DeepEqual(c.chat().Outbox, want) {
			t.Errorf("%q: %+v", text, c.chat().Outbox)
		}
	}
}

// Another chat was to get the answer for those who asked, and can't.
func TestAnAnswerPassedOnKeepsItsFiles(t *testing.T) {
	c := connected()
	line := outgoing{Text: "```\ncut", Images: []string{"/work/b.png"}, Files: []string{"/work/a.pdf"}, Run: "run:1", For: []string{c.chat().Route}}
	if c.passOn(line); len(c.chat().Outbox) != 1 {
		t.Fatalf("%+v", c.chat().Outbox)
	}
	if got := c.chat().Outbox[0]; got.Text != line.Text || !slices.Equal(got.Images, line.Images) || !slices.Equal(got.Files, line.Files) || got.Run != "run:1" {
		t.Errorf("%+v", got)
	}
}

func TestOnlyARunThatAPersonStartedIsPersonal(t *testing.T) {
	c := connected()
	play(t, c, append(recorded(t, "delegated"), made(runIs("run:9", 9, "running", "message:7"), `message.updated {"id":"message:7","runId":"run:9","createdBy":"user","scheduledTaskId":"task:1"}`)...))
	for run, want := range map[string]bool{"run:4": true, "run:5": false, "run:9": false, "run:404": false} {
		if c.isPersonal(run) != want {
			t.Errorf("%s: %v", run, !want)
		}
	}
	if got := c.currentRun(); got != "run:9" {
		t.Errorf("the run at work is %s", got)
	}
}

// T3 begins a run with the answer to a question that was open as it restarted. The run is as the one that asked.
func TestARunThatALateAnswerBeganIsTheAskersOwn(t *testing.T) {
	c := connected()
	mark := chatMark(c.chat().Route)
	for name, test := range map[string]struct {
		message, more       string
		sent                string // "Send now" in T3 puts a waiting message into the run
		isPersonal, isBound bool
	}{
		"the owner's":                         {messagePrefix + "1" + mark, "", "", true, false},
		"a guest's":                           {messagePrefix + guestMark + "1" + mark, "", "", false, true},
		"a page's":                            {messagePrefix + pageMark + "1" + mark, "", "", false, true},
		"a schedule's":                        {"message:1", `,"scheduledTaskId":"task:1"`, "", false, false},
		"one forgotten":                       {"", "", "", false, false},
		"the owner's, with a guest's message": {messagePrefix + "1" + mark, "", messagePrefix + guestMark + "2" + mark, false, true},
		"the owner's, with a page's message":  {messagePrefix + "1" + mark, "", messagePrefix + pageMark + "2" + mark, false, true},
		"the owner's, with one more":          {messagePrefix + "1" + mark, "", messagePrefix + "2" + mark, true, false},
	} {
		t.Run(name, func(t *testing.T) {
			c := connected()
			if test.message != "" {
				play(t, c, made(runIs("run:1", 1, "running", test.message), `message.updated {"id":"`+test.message+`","runId":"run:1","createdBy":"user"`+test.more+`}`,
					`turn-item.updated {"id":"item:1","type":"user_input_request","runId":"run:1","status":"waiting","requestId":"request:1"}`))
			}
			play(t, c, made(runIs("run:2", 2, "running", answerPrefix+"request:1"), `message.updated {"id":"async-answer:request:1","runId":"run:2","createdBy":"user"}`))
			if test.sent != "" {
				play(t, c, made(`message.updated {"id":"`+test.sent+`","runId":"run:2","createdBy":"user"}`))
			}
			chat, isBound := c.boundTo("run:2")
			if c.isPersonal("run:2") != test.isPersonal || isBound != test.isBound || isBound && chat != c.chat() {
				t.Errorf("personal: %v, bound: %v to %v", c.isPersonal("run:2"), isBound, chat)
			}
		})
	}
}

func TestStateSurvivesAndABrokenFileStopsTheStart(t *testing.T) {
	folder := filepath.Join(t.TempDir(), "t3")
	first, err := openStore(folder)
	if err != nil {
		t.Fatal(err)
	}
	first.thread("thread:1").Chats = []*chatState{newChatState(routeID(alpha()))}
	first.thread("thread:1").chat().Replied = "run:1"
	if err := first.save(); err != nil {
		t.Fatal(err)
	}
	second, err := openStore(folder)
	if err != nil || second.thread("thread:1").chat().Replied != "run:1" {
		t.Fatalf("read %+v, %v", second, err)
	}
	if runtime.GOOS != "windows" {
		for path, want := range map[string]os.FileMode{folder: 0o700, second.path: 0o600} {
			if info, err := os.Stat(path); err != nil || info.Mode().Perm() != want {
				t.Errorf("%s: %v, %v", path, info.Mode(), err)
			}
		}
	}
	for _, broken := range []string{"{", "null", `{"thread:1":null}`, `{"Version":2}`, `{"Version":2,"Threads":{"thread:1":null}}`, `{"Version":2,"Threads":{"thread:1":{}}}`, `{"Version":2,"Threads":{"thread:1":{"Chats":[{},{}]}}}`, `{"Version":3}`, `{"Version":3,"Threads":{"thread:1":null}}`, `{"Version":3,"Threads":{"thread:1":{"Chats":[null]}}}`} {
		if err := os.WriteFile(second.path, []byte(broken), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := openStore(folder); err == nil || !strings.Contains(err.Error(), second.path) {
			t.Errorf("%s in the file: %v", broken, err)
		}
	}
}

// A thread that ran for months: C3 asks for each item that ends, and every second, whom a run answers.
func TestWhomARunAnswersIsFoundQuicklyInALongThread(t *testing.T) {
	c := connected()
	chat := c.chat()
	for i := range 5000 {
		c.items[fmt.Sprint("item:", i)] = t3.TurnItem{ID: fmt.Sprint("item:", i), Type: "user_input_request", RunID: fmt.Sprint("run:", i%100), RequestID: fmt.Sprint("request:", i)}
	}
	for i := range 200 {
		chat.Answers = append(chat.Answers, fmt.Sprint("elsewhere:", i))
	}
	c.runs["run:7"] = t3.Run{ID: "run:7", Ordinal: 7, Status: "running"}
	began := time.Now()
	for range 20 { // the sign that the thread works for the chat asks each second
		if c.wasAnsweredInChat(chat, "run:7") || c.isTyping(chat) {
			t.Fatal("the chat answered nothing in this run")
		}
	}
	if took := time.Since(began); took > time.Second {
		t.Errorf("20 looks took %v", took)
	}
	chat.Answers[199] = "request:4907"
	if !c.wasAnsweredInChat(chat, "run:7") || !c.isTyping(chat) || c.wasAnsweredInChat(chat, "run:8") {
		t.Error("the run whose question the chat answered isn't found, or another one is")
	}
}
