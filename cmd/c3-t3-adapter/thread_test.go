package main

import (
	"bytes"
	"encoding/json"
	"fmt"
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
		"failed in T3":              {events: made(runIs("run:1", 1, "running", "typed:1"), runIs("run:1", 1, "failed", "typed:1"))},
		"interrupted":               {events: made(runIs("run:1", 1, "running", "c3:msg:1"), says("run:1", "half"), runIs("run:1", 1, "interrupted", "c3:msg:1")), want: []string{"The turn was stopped."}},
		"compacted with a capital":  {events: made(runIs("run:1", 1, "running", "c3:msg:1"), `message.updated {"id":"c3:msg:1","runId":"run:1","createdBy":"user","text":"/Compact"}`, `turn-item.updated {"id":"item:1","type":"compaction","runId":"run:1","status":"completed","ordinal":5}`, runIs("run:1", 1, "completed", "c3:msg:1")), want: []string{"Compacted."}},
		"done without a word":       {events: made(runIs("run:1", 1, "running", "c3:msg:1"), `message.updated {"id":"c3:msg:1","runId":"run:1","createdBy":"user"}`, runIs("run:1", 1, "completed", "c3:msg:1")), want: []string{"Done, without an answer."}},
		"done with a plan":          {events: made(runIs("run:1", 1, "running", "c3:msg:1"), `message.updated {"id":"c3:msg:1","runId":"run:1","createdBy":"user"}`, plan, runIs("run:1", 1, "completed", "c3:msg:1")), want: []string{planText}},
		"a plan and an answer":      {events: made(runIs("run:1", 1, "running", "c3:msg:1"), plan, says("run:1", "I wait for your word."), runIs("run:1", 1, "completed", "c3:msg:1")), want: []string{"I wait for your word.", planText}},
		"a plan of a turn in T3":    {events: made(runIs("run:1", 1, "running", "typed:1"), plan, runIs("run:1", 1, "completed", "typed:1"))},
		"stopped after a plan":      {events: made(runIs("run:1", 1, "running", "c3:msg:1"), plan, runIs("run:1", 1, "interrupted", "c3:msg:1")), want: []string{"The turn was stopped."}},
		"done in T3 without a word": {events: made(runIs("run:1", 1, "running", "typed:1"), runIs("run:1", 1, "completed", "typed:1"))},
		"without a word yet":        {events: made(runIs("run:1", 1, "running", "c3:msg:1"), `message.updated {"id":"c3:msg:1","runId":"run:1","createdBy":"user"}`, `provider-thread.updated {"id":"provider-thread:1","pendingBackgroundTasks":[{"taskId":"task:1","runId":"run:1"}]}`, runIs("run:1", 1, "completed", "c3:msg:1"))},
		"sent mid-turn":             {events: made(runIs("run:1", 1, "running", "c3:msg:1"), `turn-item.updated {"id":"item:1","type":"dynamic_tool","runId":"run:1","status":"completed","toolName":"mcp__t3-code__send_to_user","input":{"message":"a draft"}}`, `turn-item.updated {"id":"item:1","type":"dynamic_tool","runId":"run:1","status":"completed","toolName":"mcp__t3-code__send_to_user","input":{"message":"a draft"}}`), want: []string{"a draft"}},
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
		tasks = append(tasks, fmt.Sprintf(`{"taskId":"task:%[1]s","runId":%[1]q}`, run))
	}
	return []string{runIs("run:chat", 1, "completed", "c3:msg:1"), runIs("run:desk", 2, "completed", "typed:1"), runIs("run:chat 2", 3, "completed", "c3:msg:2"),
		`provider-thread.updated {"id":"provider-thread:1","pendingBackgroundTasks":[` + strings.Join(tasks, ",") + `]}`,
		runIs("run:late", 4, "running", "message:thread:1"), `message.updated {"id":"message:thread:1","runId":"run:late","createdBy":"agent"}`,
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
	task := func(id, run string) string { return fmt.Sprintf(`{"taskId":%q,"runId":%q}`, id, run) }
	first := connected()
	play(t, first, made(runIs("run:1", 1, "running", "c3:msg:1"), `message.updated {"id":"c3:msg:1","runId":"run:1","createdBy":"user"}`,
		fmt.Sprintf(has, "p1", task("t1", "run:1")), fmt.Sprintf(has, "p2", task("t2", "run:0"))))
	saved, _ := json.Marshal(first.threadState)
	state := &threadState{}
	if err := json.Unmarshal(saved, state); err != nil {
		t.Fatal(err)
	}
	second := newConversation(state)
	later := made(fmt.Sprintf(has, "p2", ""), runIs("run:1", 1, "completed", "c3:msg:1"), runIs("run:2", 2, "running", "notice:1"), fmt.Sprintf(has, "p1", ""))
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
