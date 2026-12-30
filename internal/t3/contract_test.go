package t3

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

func decodeRecorded(t *testing.T, name string) (Event, bool) {
	t.Helper()
	update, used, err := (&Contract{off: map[Feature]string{}}).decodeUpdate(recorded(t, name))
	if err != nil {
		t.Fatal(err)
	}
	return update.Events[0], used
}

func TestRecordedEventsCarryWhatDecidesWhoseTurnItIs(t *testing.T) {
	run, _ := decodeRecorded(t, "run after a restart")
	if r := run.Record.(*Run); !strings.HasSuffix(r.RestartContinuationOfRunID, ":ordinal:1") || !strings.HasPrefix(r.UserMessageID, "message:restart-continuation:") || r.Ordinal != 2 {
		t.Errorf("run after a restart: %+v", r)
	}
	delegated, _ := decodeRecorded(t, "message of a delegated task")
	if m := delegated.Record.(*Message); m.CreatedBy != "agent" || !strings.HasPrefix(m.DelegatedCompletion.ParentRunID, "run:thread:") {
		t.Errorf("delegated task: %+v", m)
	}
	background, _ := decodeRecorded(t, "message of a background command")
	if m := background.Record.(*Message); m.CreatedBy != "agent" || m.Notification.Source.Kind != "background_command" || m.RunID == "" {
		t.Errorf("background command: %+v", m)
	}
	task, _ := decodeRecorded(t, "background task")
	if p := task.Record.(*ProviderThread); len(p.PendingBackgroundTasks) != 1 || p.PendingBackgroundTasks[0].TaskID == "" || p.PendingBackgroundTasks[0].Kind != "command" {
		t.Errorf("background task: %+v", p)
	}
	message, _ := decodeRecorded(t, "user message")
	if i := message.Record.(*TurnItem); !strings.HasPrefix(i.MessageID, "c3:msg:") || i.RunID == "" {
		t.Errorf("user message: %+v", i)
	}
}

func TestRecordedEventsCarryWhatCardsAndForwardingNeed(t *testing.T) {
	item := func(name string) *TurnItem {
		event, _ := decodeRecorded(t, name)
		return event.Record.(*TurnItem)
	}
	thread, _ := decodeRecorded(t, "thread")
	if r := thread.Record.(*Thread); r.Title != "again" || r.RuntimeMode != "auto" || r.ModelSelection.InstanceID != "claudeT3" || r.ArchivedAt != "" {
		t.Errorf("thread: %+v", r)
	}
	request, _ := decodeRecorded(t, "approval request")
	if r := request.Record.(*Request); r.Kind != "command" || r.Status != "pending" || r.ResponseCapability.Type != "live" || r.ID != item("approval item").RequestID {
		t.Errorf("approval request: %+v", r)
	}
	if id := request.Record.(*Request).NativeRequestRef.NativeID; id == "" || id != item("approval item").NativeItemRef.NativeID {
		t.Errorf("the approval's own id is %q, the item's %q", id, item("approval item").NativeItemRef.NativeID)
	}
	if i := item("approval item"); i.Prompt != "git push --force r3 main" || i.RequestKind != "command" || !strings.HasPrefix(string(i.Fields["reason"]), `"3 consecutive actions`) || i.Options != nil {
		t.Errorf("approval item: %+v", i)
	}
	if i := item("blocked command"); i.ToolNonExecutionKind != "automode-blocked" || string(i.Input) != `"git push --force r1 main"` || i.Status != "failed" {
		t.Errorf("blocked command: %+v", i)
	}
	if i := item("question item"); len(i.Questions) != 1 || i.Questions[0].ID == "" || i.Questions[0].Options[1].Label != "Blue" {
		t.Errorf("question item: %+v", i)
	}
	if i := item("answer"); i.Text != "Replied in chat." || i.Status != "completed" {
		t.Errorf("answer: %+v", i)
	}
	if i := item("tool call"); !strings.Contains(i.ToolName, "reply") || i.NativeItemRef.NativeID == "" || !json.Valid(i.Input) {
		t.Errorf("tool call: %+v", i)
	}
	if i := item("notification"); i.Source.Kind != "system" {
		t.Errorf("notification: %+v", i)
	}
	if i := item("retry"); i.Failure.Class != "transport_error" || i.Retry.Attempt != 1 || i.Retry.MaxAttempts != 10 {
		t.Errorf("retry: %+v", i)
	}
	if i := item("compaction"); i.Status != "completed" {
		t.Errorf("compaction: %+v", i)
	}
}

func TestAPlanAStopAndTheEndOfALimitAreRead(t *testing.T) {
	read := func(payload string) *TurnItem {
		contract := &Contract{off: map[Feature]string{}}
		event, used := contract.decodeEvent("turn-item.updated", json.RawMessage(payload))
		item, isItem := event.Record.(*TurnItem)
		if !used || !isItem {
			t.Fatalf("%s is read as %+v", payload, event)
		}
		return item
	}
	if i := read(`{"id":"plan:1","type":"proposed_plan","runId":"run:1","planId":"p","markdown":"# Do it","streaming":false}`); i.Type != "proposed_plan" || i.RunID != "run:1" {
		t.Errorf("plan: %+v", i)
	}
	if i := read(`{"id":"stop:1","type":"run_interrupt_request","runId":"run:1","status":"completed","ordinal":50}`); i.Type != "run_interrupt_request" || i.RunID != "run:1" {
		t.Errorf("stop: %+v", i)
	}
	if i := read(`{"id":"e","type":"error","runId":"run:1","status":"failed","failure":{"class":"usage_limit","message":"m","resetAt":"2026-03-08T15:05:00.000Z"}}`); i.Failure.ResetAt != "2026-03-08T15:05:00.000Z" {
		t.Errorf("limit: %+v", i)
	}
}

func TestAnEventC3DoesNotUseIsIgnored(t *testing.T) {
	if event, used := decodeRecorded(t, "unused event"); used {
		t.Errorf("passed on: %+v", event)
	}
}

// Every field in the records table is taken out of a recorded event, one at a time.
func TestAMissingFieldTurnsOffWhatNeedsIt(t *testing.T) {
	names := map[string]string{"thread": "thread", "run": "run queued", "message": "message of a delegated task", "request": "approval request",
		"provider thread": "background task", "item/user_message": "user message", "item/assistant_message": "answer", "item/notification": "notification",
		"item/dynamic_tool": "tool call", "item/command_execution": "blocked command", "item/approval_request": "approval item",
		"item/user_input_request": "question item", "item/compaction": "compaction", "item/error": "retry", "item/": "answer",
		"item/secret_request": "answer", "item/file_change": "answer", "item/web_search": "answer", "item/proposed_plan": "answer", "item/subagent": "answer", "item/run_interrupt_request": "answer"}
	for record, expected := range records {
		for _, path := range strings.Fields(expected.needs) {
			t.Run(record+" without "+path, func(t *testing.T) {
				name := names[record]
				if strings.HasPrefix(path, "notification~") {
					name = "message of a background command"
				}
				var update map[string]any
				if err := json.Unmarshal(recorded(t, name), &update); err != nil {
					t.Fatal(err)
				}
				event := update["event"].(map[string]any)
				if kind, isItem := strings.CutPrefix(record, "item/"); isItem && kind != "" { // some of them were never recorded
					event["payload"].(map[string]any)["type"] = kind
					event["payload"].(map[string]any)["childThreadId"] = "thread:child"
				}
				if !remove(event["payload"], strings.Split(path, ".")) {
					t.Fatalf("the recorded event has no %s", path)
				}
				raw, _ := json.Marshal(update)
				contract := &Contract{off: map[Feature]string{}}
				read, used, err := contract.decodeUpdate(raw)
				if err != nil || !used || read.Events[0].Record != nil || read.Events[0].Broken != expected.feature {
					t.Fatalf("read as %+v, %v, %v", read, used, err)
				}
				count := 1
				if record == "request" { // of a question too
					count = 2
				}
				if _, off := contract.Offers(); len(off) != count || !strings.Contains(off[expected.feature], path) || count == 2 && off[Questions] == "" {
					t.Errorf("off: %v", off)
				}
			})
		}
	}
}

// Without these, C3 would go on and do nothing: what an agent sends with a tool is in its input, and the ordinal tells whether a
// compaction is a new one.
func TestAnItemThatWouldDoNothingTurnsItsFeatureOff(t *testing.T) {
	for _, test := range []struct {
		item, field string
		off         Feature
	}{{"tool call", "input", Forwarding}, {"compaction", "ordinal", Notices}} {
		var update struct {
			Event struct{ Payload map[string]any }
		}
		if err := json.Unmarshal(recorded(t, test.item), &update); err != nil {
			t.Fatal(err)
		}
		delete(update.Event.Payload, test.field)
		raw, _ := json.Marshal(update.Event.Payload)
		if event, _ := (&Contract{off: map[Feature]string{}}).decodeEvent("turn-item.updated", raw); event.Broken != test.off {
			t.Errorf("a %s without its %s is read as %+v", test.item, test.field, event)
		}
	}
}

// Codex reports a call without arguments with null, and T3 passes that on.
func TestAToolCallWithoutArgumentsTurnsNothingOff(t *testing.T) {
	var update struct {
		Event struct{ Payload map[string]any }
	}
	if err := json.Unmarshal(recorded(t, "tool call"), &update); err != nil {
		t.Fatal(err)
	}
	update.Event.Payload["input"] = nil
	raw, _ := json.Marshal(update.Event.Payload)
	if event, _ := (&Contract{off: map[Feature]string{}}).decodeEvent("turn-item.updated", raw); event.Broken != "" {
		t.Errorf("turned off %q", event.Broken)
	}
}

func remove(value any, path []string) bool {
	if list, isList := value.([]any); isList {
		return len(list) > 0 && remove(list[0], path)
	}
	object, _ := value.(map[string]any)
	name := strings.TrimRight(path[0], "?~")
	if _, present := object[name]; !present || len(path) > 1 {
		return present && remove(object[name], path[1:])
	}
	delete(object, name)
	return true
}

func TestAFieldOfAnotherTypeTurnsOffWhatNeedsIt(t *testing.T) {
	contract := &Contract{off: map[Feature]string{}}
	event, _ := contract.decodeEvent("run.updated", json.RawMessage(`{"id":"run:1","ordinal":"first","status":"running","userMessageId":"m"}`))
	if event.Record != nil || event.Broken != Delivery {
		t.Errorf("read as %+v", event)
	}
}

func TestASnapshotWithoutAPartTurnsDeliveryOff(t *testing.T) {
	for _, part := range []string{"thread", "runs", "messages", "runtimeRequests", "providerThreads", "turnItems"} {
		var projection map[string]any
		if err := json.Unmarshal([]byte(emptyThread), &projection); err != nil {
			t.Fatal(err)
		}
		contract := &Contract{off: map[Feature]string{}}
		whole, _ := json.Marshal(projection)
		contract.decodeSnapshot(whole)
		if _, off := contract.Offers(); len(off) != 0 {
			t.Fatalf("a whole one turned off %v", off)
		}
		delete(projection, part)
		raw, _ := json.Marshal(projection)
		contract.decodeSnapshot(raw)
		if _, off := contract.Offers(); off[Delivery] == "" {
			t.Errorf("without %s delivery stays on", part)
		}
	}
}

func TestTheServerMustBeOnThisMachine(t *testing.T) {
	for _, address := range []Server{"http://127.0.0.1:3773", "http://[::1]:3773", "http://localhost:3773"} {
		if _, err := address.address("ws", "/ws"); err != nil {
			t.Errorf("%s: %v", address, err)
		}
	}
	for _, address := range []Server{"http://192.0.2.7:3773", "http://example.com", "https://127.0.0.1", "http://localhost.example.com", "http://127.0.0.1@example.com", "", "::"} {
		if got, err := address.address("http", "/"); err == nil {
			t.Errorf("%q is taken as %s", address, got)
		}
	}
}

func TestTheKeyFollowsNoRedirect(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * 24 * time.Hour)
	key, _ := fake.keys.Load()
	fake.answers(func(name string, w http.ResponseWriter, r *http.Request) bool {
		if name == "/api/auth/session" {
			http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
		}
		return name == "/api/auth/session"
	})
	if err := fake.keys.Server.checkKey(t.Context(), key.Token); err == nil || fake.count("/elsewhere") != 0 {
		t.Errorf("ended with %v after %d requests elsewhere", err, fake.count("/elsewhere"))
	}
}
