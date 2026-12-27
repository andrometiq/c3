package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
)

const statusProviders = `{"instanceId":"claude","driver":"claudeAgent","displayName":"Claude","version":"3.4.1","models":[{"slug":"large","name":"Large 5"}],"usageLimits":{"checkedAt":"2026-03-01T10:00:00Z","windows":[
	{"id":"w","kind":"weekly","label":"Weekly","usedPercent":3,"resetsAt":"2026-03-05T07:00:00Z"},{"id":"s","kind":"other","label":"Other model","modelIds":["small"],"usedPercent":80},{"id":"x","kind":"other","label":"Without a number"}]}}`

const statusProjectionText = `{"thread":{"id":"thread:1","title":"Fix the invoices","runtimeMode":"full-access","worktreePath":null,"activeProviderThreadId":"pt:2","modelSelection":{"instanceId":"claude","model":"large","options":[{"id":"fastMode","value":false},{"id":"effort","value":"medium"}]},
		"pullRequests":[{"number":4,"source":"stack-dismissed"},{"number":12,"source":"linked","snapshot":{"state":"open"}}]},
	"runs":[{"status":"completed","requestedAt":"2026-03-01T09:00:00Z","completedAt":"2026-03-01T09:10:00Z"},{"status":"running","requestedAt":"2026-03-01T09:58:00Z","startedAt":"2026-03-01T09:58:01Z"},{"status":"queued","requestedAt":"2026-03-01T09:59:00Z"}],
	"subagents":[{"id":"sub:1","origin":"app_owned","driver":"antigravity","childThreadId":"thread:9","title":"Review the splitter","model":"fast","executedModel":"neon","status":"running","startedAt":"2026-03-01T09:56:00Z"},
		{"id":"sub:2","origin":"provider_native","nativeTaskRef":{"nativeId":"task-a"},"title":"Explore the docs","status":"running","startedAt":"2026-03-01T09:59:00Z"},
		{"id":"sub:3","origin":"provider_native","title":"Done long ago","status":"completed"}],
	"providerSessions":[{"id":"ps:1","cwd":"/work/old"},{"id":"ps:2","cwd":"/work/shop"}],
	"providerThreads":[{"id":"pt:1","driver":"codex","providerSessionId":"ps:1","pendingBackgroundTasks":[{"taskId":"task-z","kind":"command","description":"Left by the agent before"}]},
		{"id":"pt:2","driver":"claudeAgent","providerSessionId":"ps:2","contextUsage":{"usedTokens":5,"maxTokens":1000000,"cost":{"amount":0.42,"currency":"USD"}},"pendingBackgroundTasks":[
			{"taskId":"task-a","kind":"subagent","description":"Explore the docs","needsUserAction":true},{"taskId":"task-b","kind":"command","description":"Run the tests","command":"TOKEN=x go test ./..."},
			{"taskId":"task-c","kind":"command","command":"TOKEN=x /usr/bin/make secret-target"},{"taskId":"task-d","kind":"background_task","description":"Scheduled wakeup"}]}],
	"providerTurns":[{"providerThreadId":"pt:2","tokenUsage":{"usedTokens":137000,"maxTokens":1000000,"promptCacheExpiresAt":"2026-03-01T11:00:00Z","updatedAt":"2026-03-01T09:59:30Z"}},
		{"providerThreadId":"pt:2","tokenUsage":{"usedTokens":90000,"updatedAt":"2026-03-01T09:10:00Z"}},{"providerThreadId":"pt:1","tokenUsage":{"usedTokens":77,"updatedAt":"2026-03-01T09:59:59Z"}}],
	"runtimeRequests":[{"kind":"command","status":"resolved","createdAt":"2026-03-01T09:00:00Z"}]}`

func statusFor(t *testing.T, change ...string) *ipc.AgentStatus {
	t.Helper()
	server := newFakeT3()
	text := strings.NewReplacer(change...).Replace(statusProjectionText)
	if len(change) > 0 && text == statusProjectionText {
		t.Fatalf("%q isn't there to change", change)
	}
	server.providers, server.projection = statusProviders, text
	r := newRunner(t.Context(), server, nil)
	answer, err := r.answer(t.Context(), ipc.T3Request{Action: ipc.T3Status, ThreadID: threadID})
	if err != nil || answer.Status == nil {
		t.Fatalf("no status: %v", err)
	}
	if calls := server.taken(); len(calls) != 0 {
		t.Errorf("T3 was told to do something: %v", calls)
	}
	return answer.Status
}

func shownWork(status *ipc.AgentStatus) string {
	var shown []string
	for _, work := range status.Work {
		shown = append(shown, fmt.Sprintf("%s/%s/%s/%v/%v/%v", work.Title, work.Agent, work.Model, work.IsCommand, work.InT3, work.NeedsUser))
	}
	return strings.Join(shown, "; ")
}

func TestStatusOfAThread(t *testing.T) {
	status := statusFor(t)
	work := shownWork(status)
	if want := "Review the splitter/Antigravity/neon/false/true/false; Explore the docs///false/false/true; Run the tests///true/false/false; make …///true/false/false; Scheduled wakeup///false/false/false"; work != want {
		t.Errorf("runs %s, want %s", work, want)
	}
	status.Work = nil
	got, _ := json.Marshal(status)
	if want := `{"title":"Fix the invoices","agent":"Claude","model":"Large 5","effort":"medium","mode":"full-access","instance":"claude","modes":["approval-required","auto-accept-edits","auto"],"version":"3.4.1","t3_version":"0.2.0","state":"working","since":"2026-03-01T09:58:01Z","folder":"/work/shop","pull_request":"#12 open",` +
		`"context_used":137000,"cache_until":"2026-03-01T11:00:00Z","cost":"0.42 USD","limits":[{"label":"Weekly","percent":3,"resets_at":"2026-03-05T07:00:00Z"}],"limits_at":"2026-03-01T10:00:00Z","is_work_known":true,"can_restart":true}`; string(got) != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

func TestStatusFindsTheEffortAsTheCommandDoes(t *testing.T) {
	const model = `"slug":"large","name":"Large 5"`
	for name, test := range map[string]struct{ settings, chosen, want string }{
		"by its role":               {`{"id":"depth","type":"select","role":"reasoning"},{"id":"effort","type":"select"}`, `{"id":"effort","value":"low"},{"id":"depth","value":"deep"}`, "deep"},
		"not a switch":              {`{"id":"thinking","type":"boolean"},{"id":"variant","type":"select"}`, `{"id":"variant","value":"high"},{"id":"thinking","value":true}`, "high"},
		"OpenCode's own default":    {`{"id":"variant","type":"select"}`, `{"id":"variant","value":"t3:default"}`, ""},
		"the settings aren't known": {``, `{"id":"effort","value":true},{"id":"reasoning","value":"high"}`, "high"},
	} {
		providers := strings.Replace(statusProviders, model, model+`,"capabilities":{"optionDescriptors":[`+test.settings+`]}`, 1)
		var known []statusProvider
		if err := json.Unmarshal([]byte("["+providers+"]"), &known); err != nil {
			t.Fatal(err)
		}
		projection, _ := lenient[statusProjection](json.RawMessage(strings.Replace(statusProjectionText, `{"id":"effort","value":"medium"}`, test.chosen, 1)))
		if got := statusOf(projection, known).Effort; got != test.want {
			t.Errorf("%s: %q, want %q", name, got, test.want)
		}
	}
}

func TestStatusListsNonDefaultSwitches(t *testing.T) {
	const (
		model = `"slug":"large","name":"Large 5"`
		descs = `{"id":"effort","type":"select","options":[{"id":"medium","label":"Medium"}]},` +
			`{"id":"fastMode","label":"Fast mode","type":"boolean"},` +
			`{"id":"thinking","label":"Thinking","type":"boolean","currentValue":true},` +
			`{"id":"contextWindow","label":"Context window","type":"select","options":[{"id":"200k","label":"200k","isDefault":true},{"id":"1m","label":"1M"}]},` +
			`{"id":"permissionMode","label":"Mode","type":"select","options":[{"id":"yolo","label":"Yolo"}]}`
	)
	providers := strings.Replace(statusProviders, model, model+`,"capabilities":{"optionDescriptors":[`+descs+`]}`, 1)
	var known []statusProvider
	if err := json.Unmarshal([]byte("["+providers+"]"), &known); err != nil {
		t.Fatal(err)
	}
	chosen := `{"id":"fastMode","value":true},{"id":"thinking","value":false},{"id":"contextWindow","value":"1m"},{"id":"permissionMode","value":"yolo"},{"id":"effort","value":"medium"}`
	projection, _ := lenient[statusProjection](json.RawMessage(strings.Replace(statusProjectionText, `{"id":"fastMode","value":false},{"id":"effort","value":"medium"}`, chosen, 1)))
	if got := strings.Join(statusOf(projection, known).Options, " | "); got != "Fast mode | Thinking: off | Context window: 1M" {
		t.Errorf("got %q", got)
	}
	usual := `{"id":"fastMode","value":false},{"id":"thinking","value":true},{"id":"contextWindow","value":"200k"}`
	projection, _ = lenient[statusProjection](json.RawMessage(strings.Replace(statusProjectionText, `{"id":"fastMode","value":false},{"id":"effort","value":"medium"}`, usual, 1)))
	if got := statusOf(projection, known).Options; len(got) != 0 {
		t.Errorf("what is as usual shows: %q", got)
	}
}

func TestStatusShowsTheRealContextWindow(t *testing.T) {
	if status := statusFor(t, `"usedTokens":137000,`, `"usedTokens":137000,"autoCompactThreshold":367000,`); status.ContextSize != 400_000 {
		t.Errorf("Claude Code compacts at 367000, so its window isn't %d", status.ContextSize)
	}
	if status := statusFor(t, `"id":"pt:2","driver":"claudeAgent"`, `"id":"pt:2","driver":"codex"`); status.ContextSize != 0 { // the settings name the driver
		t.Errorf("T3's largest window %d shown as Claude Code's", status.ContextSize)
	}
	projection, _ := lenient[statusProjection](json.RawMessage(strings.ReplaceAll(statusProjectionText, "claudeAgent", "codex")))
	if status := statusOf(projection, nil); status.ContextSize != 1_000_000 {
		t.Errorf("another agent's window is %d", status.ContextSize)
	}
}

func TestStatusWaitsForTheOwner(t *testing.T) {
	const asks = `{"kind":"command","status":"resolved","createdAt":"2026-03-01T09:00:00Z"}`
	for request, want := range map[string]string{
		`{"kind":"command","status":"pending","createdAt":"2026-03-01T09:59:00Z"}`:                                               "waiting for your approval true",
		`{"kind":"user_input","status":"pending","createdAt":"2026-03-01T09:59:00Z"}`:                                            "waiting for your answer true",
		`{"kind":"command","status":"pending","createdAt":"2026-03-01T09:59:00Z","responseCapability":{"type":"not_resumable"}}`: "working false",
	} {
		if status := statusFor(t, asks, request); fmt.Sprint(status.State, " ", status.NeedsUser) != want {
			t.Errorf("%s: %s %v", request, status.State, status.NeedsUser)
		}
	}
}

// The words are those of /t3's list, and so is the rule that a failure somebody has seen in T3 is over.
func TestStatusSaysWhyAThreadStopped(t *testing.T) {
	ends := time.Now().Add(time.Hour)
	for name, test := range map[string]struct{ thread, want string }{
		"failed":             {`"status":"failed","latestRunCompletedAt":"2026-03-01T09:59:00Z"`, "failed"},
		"seen in T3 since":   {`"status":"failed","latestRunCompletedAt":"2026-03-01T09:59:00Z","lastVisitedAt":"2026-03-01T10:00:00Z"`, "idle"},
		"at a limit":         {`"status":"failed","lastErrorClass":"usage_limit","usageLimitResetAt":"` + ends.UTC().Format(time.RFC3339) + `"`, "limit until " + ends.Format("15:04")},
		"done":               {`"status":"completed"`, "idle"},
		"at work since then": {`"status":"running"`, "idle"}, // its next answer tells since when
	} {
		server := newFakeT3()
		server.projection = strings.NewReplacer(`"status":"running","requestedAt"`, `"status":"failed","completedAt":"2026-03-01T09:59:00Z","requestedAt"`).Replace(statusProjectionText)
		if err := json.Unmarshal([]byte(`{"threads":[{"id":"thread:0","status":"failed"},{"id":"`+threadID+`",`+test.thread+`}]}`), &server.shell); err != nil {
			t.Fatal(err)
		}
		status, err := newRunner(t.Context(), server, nil).status(t.Context(), threadID)
		if err != nil || status.State != test.want || !status.Since.Equal(at("2026-03-01T09:59:00Z")) {
			t.Errorf("%s: %+v, %v", name, status, err)
		}
	}
}

// What T3 changes costs its own line only, and is never read as a zero or as nothing.
func TestStatusOutlivesAChangeOfT3(t *testing.T) {
	for name, test := range map[string]struct {
		change  []string
		isRight func(*ipc.AgentStatus) bool
	}{
		"subagents as an object": {[]string{`"subagents":[`, `"subagents":{"list":[`, `"status":"completed"}],`, `"status":"completed"}]},`}, func(s *ipc.AgentStatus) bool {
			return !s.IsWorkKnown && len(s.Work) == 4 && s.ContextUsed == 137000
		}},
		"no subagents":        {[]string{`"subagents"`, `"helpers"`}, func(s *ipc.AgentStatus) bool { return !s.IsWorkKnown }},
		"tokens as text":      {[]string{`"usedTokens":137000`, `"usedTokens":"137k"`, `"usedTokens":90000`, `"used":1`, `"usedTokens":5,`, ``}, func(s *ipc.AgentStatus) bool { return s.ContextUsed == 0 && len(s.Work) == 5 }},
		"another time format": {[]string{`"startedAt":"2026-03-01T09:58:01Z"`, `"startedAt":1772359081`}, func(s *ipc.AgentStatus) bool { return s.State == "working" && s.Title != "" }},
		"no title":            {[]string{`"title":"Fix the invoices",`, ``}, func(s *ipc.AgentStatus) bool { return s.Title == "" && s.Model == "Large 5" }},
		"no active thread":    {[]string{`"activeProviderThreadId"`, `"activeThread"`}, func(s *ipc.AgentStatus) bool { return !s.IsWorkKnown && s.State == "working" }},
	} {
		if status := statusFor(t, test.change...); !test.isRight(status) {
			t.Errorf("%s: %+v", name, status)
		}
	}
}

func TestStatusDoesNotWaitForT3sSettings(t *testing.T) {
	server := newFakeT3()
	server.projection, server.slowness = statusProjectionText, time.Minute
	r, began := newRunner(t.Context(), server, nil), time.Now()
	status, err := r.status(t.Context(), threadID)
	if took := time.Since(began); err != nil || took > statusWithin+500*time.Millisecond {
		t.Fatalf("%v after %v", err, took)
	}
	if status.Title != "Fix the invoices" || status.Agent != "Claude Code" || status.Model != "large" || len(status.Limits) != 0 {
		t.Errorf("without the settings: %+v", status)
	}
}

func TestStatusOutlivesAChangeOfT3sSettings(t *testing.T) {
	server := newFakeT3()
	server.projection = statusProjectionText
	server.providers = strings.NewReplacer(`"version":"3.4.1"`, `"version":3`, `["small"]`, `"small"`).Replace(statusProviders)
	status, err := newRunner(t.Context(), server, nil).status(t.Context(), threadID)
	if err != nil || status.Version != "" || status.Agent != "Claude" || status.Model != "Large 5" || len(status.Limits) == 0 || status.Limits[0].Label != "Weekly" {
		t.Errorf("%+v, %v", status, err)
	}
}

func TestRolledBackRunDoesNotCountAsLastIdleRun(t *testing.T) {
	status := statusFor(t,
		`{"status":"running","requestedAt":"2026-03-01T09:58:00Z","startedAt":"2026-03-01T09:58:01Z"}`,
		`{"status":"rolled_back","requestedAt":"2026-03-01T09:58:00Z","completedAt":"2026-03-01T09:59:00Z"}`)
	if status.State != "idle" || !status.Since.Equal(at("2026-03-01T09:10:00Z")) {
		t.Errorf("status: state=%q since=%v, want idle at 09:10", status.State, status.Since)
	}
}
