package sessionrecord

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func ago(d time.Duration) time.Time { return time.Now().Add(-d - time.Second) }

const claudeSession = `{"type":"ai-title","aiTitle":"Fix the invoices"}
{"type":"permission-mode","permissionMode":"auto"}
{"type":"user","timestamp":"T0","cwd":"/work/shop","message":{"content":"go on"}}
{"type":"assistant","timestamp":"T1","effort":"high","message":{"model":"claude-x","stop_reason":"tool_use","usage":{"input_tokens":2,"cache_read_input_tokens":130000,"cache_creation_input_tokens":7098,"cache_creation":{"ephemeral_1h_input_tokens":7098}},"content":[{"type":"tool_use","id":"u1","name":"Bash","input":{"command":"TOKEN=x go test","description":"Run the tests"}},{"type":"tool_use","id":"u2","name":"Agent","input":{"description":"Explore the docs"}},{"type":"tool_use","id":"u3","name":"Agent","input":{"description":"Wait for me"}}]}}
{"type":"assistant","isSidechain":true,"timestamp":"T1","message":{"model":"other","usage":{"input_tokens":9}}}
{"type":"user","timestamp":"T2","message":{"content":[{"type":"tool_result","tool_use_id":"u1"}]},"toolUseResult":{"backgroundTaskId":"b1"}}
{"type":"user","timestamp":"T2","message":{"content":[{"type":"tool_result","tool_use_id":"u2"}]},"toolUseResult":{"status":"async_launched","agentId":"a1","description":"Explore the docs","resolvedModel":"claude-y"}}
`

func claudeRecord(t *testing.T, more string) string {
	t.Helper()
	text := claudeSession + more
	for i := range 6 {
		text = strings.ReplaceAll(text, fmt.Sprintf(`"T%d"`, i), `"`+ago(time.Duration(50-10*i)*time.Minute).UTC().Format(time.RFC3339)+`"`)
	}
	path := filepath.Join(t.TempDir(), "record.jsonl")
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestClaudeCodesRecord(t *testing.T) {
	const notice = `{"type":"queue-operation","timestamp":"T3","content":"<task-notification>\n<task-id>%s</task-id>\n%s</task-notification>"}` + "\n"
	started := ago(time.Hour)
	for name, test := range map[string]struct {
		more    string
		started time.Time
		want    string
	}{
		"at work":     {"", started, "working 50m; Explore the docs claude-y, Run the tests (script), Wait for me; true"},
		"one ended":   {fmt.Sprintf(notice, "b1", "<status>completed</status>"), started, "working 50m; Explore the docs claude-y, Wait for me; true"},
		"news of one": {fmt.Sprintf(notice, "b1", "<event>a line</event>"), started, "working 50m; Explore the docs claude-y, Run the tests (script), Wait for me; true"},
		"one from before what was read": {`{"type":"attachment","timestamp":"T3","attachment":{"type":"task_status","taskId":"b0","taskType":"local_bash","description":"Watch the log","status":"running"}}` + "\n" +
			`{"type":"attachment","timestamp":"T3","attachment":{"type":"task_status","taskId":"a0","taskType":"local_agent","description":"Read it all","status":"running"}}` + "\n", started,
			"working 50m; Explore the docs claude-y, Read it all, Run the tests (script), Wait for me, Watch the log (script); true"},
		"one was stopped":         {`{"type":"user","timestamp":"T3","message":{"content":[]},"toolUseResult":{"message":"Successfully stopped task: b1 (go test)"}}` + "\n", started, "working 50m; Explore the docs claude-y, Wait for me; true"},
		"one ended and went on":   {fmt.Sprintf(notice, "a1", "<status>completed</status>") + `{"type":"user","timestamp":"T4","message":{"content":[]},"toolUseResult":{"resumedAgentId":"a1"}}` + "\n", started, "working 50m; Explore the docs claude-y, Run the tests (script), Wait for me; true"},
		"the turn ended":          {`{"type":"system","subtype":"turn_duration","timestamp":"T4"}` + "\n", started, "idle 10m; Explore the docs claude-y, Run the tests (script); true"},
		"a line being written":    {`{"type":"assistant","timest`, started, "working 50m; Explore the docs claude-y, Run the tests (script), Wait for me; true"},
		"started again since":     {"", ago(5 * time.Minute), "idle; ; true"},
		"the start is not known":  {"", time.Time{}, "; ; false"},
		"idle, the start unknown": {`{"type":"system","subtype":"turn_duration","timestamp":"T4"}` + "\n", time.Time{}, "idle 10m; ; false"},
		"compacted while idle": {`{"type":"system","subtype":"turn_duration","timestamp":"T3"}` + "\n" + `{"type":"user","timestamp":"T4","isCompactSummary":true,"message":{"content":"This session is being continued"}}` + "\n" +
			`{"type":"user","timestamp":"T4","message":{"content":"<command-name>/compact</command-name>"}}` + "\n", started, "idle 20m; Explore the docs claude-y, Run the tests (script); true"},
		"compacted while idle, before 2.1.325": {`{"type":"system","subtype":"turn_duration","timestamp":"T3"}` + "\n" + `{"type":"user","timestamp":"T4","message":{"content":"/compact keep the plan"}}` + "\n" +
			`{"type":"user","timestamp":"T4","isCompactSummary":true,"message":{"content":"This session is being continued"}}` + "\n", started, "idle 20m; Explore the docs claude-y, Run the tests (script); true"},
		"compacted in a turn":      {`{"type":"user","timestamp":"T4","isCompactSummary":true,"message":{"content":"This session is being continued"}}` + "\n", started, "working 50m; Explore the docs claude-y, Run the tests (script), Wait for me; true"},
		"a command at the desk":    {`{"type":"system","subtype":"turn_duration","timestamp":"T3"}` + "\n" + `{"type":"user","timestamp":"T4","message":{"content":"<command-name>/model</command-name>"}}` + "\n", started, "idle 20m; Explore the docs claude-y, Run the tests (script); true"},
		"interrupted at the desk":  {`{"type":"user","timestamp":"T4","message":{"content":[{"type":"text","text":"[Request interrupted by user]"}]}}` + "\n", started, "idle 10m; Explore the docs claude-y, Run the tests (script); true"},
		"other types than we know": {`{"type":"assistant","timestamp":7,"message":"x","effort":{}}` + "\n", started, "working 50m; Explore the docs claude-y, Run the tests (script), Wait for me; true"},
	} {
		records, isWhole := lastRecords(claudeRecord(t, test.more))
		reading := readClaude(records, isWhole, test.started).asOf(test.started)
		var titles []string
		for _, work := range reading.Work {
			titles = append(titles, strings.TrimSpace(work.Title+" "+work.Model+map[bool]string{true: "(script)"}[work.IsCommand]))
		}
		state := reading.State
		if !reading.Since.IsZero() {
			state += " " + fmt.Sprintf("%dm", int(time.Since(reading.Since).Minutes()))
		}
		slices.Sort(titles)
		if got := fmt.Sprintf("%s; %s; %v", state, strings.Join(titles, ", "), reading.IsWorkKnown); got != test.want {
			t.Errorf("%s: %s, want %s", name, got, test.want)
		}
		if reading.Title != "Fix the invoices" || reading.Model != "claude-x" || reading.Mode != "auto" || reading.ContextUsed != 137_100 || reading.ContextSize != 0 || reading.Folder != "/work/shop" {
			t.Errorf("%s: read %+v", name, reading.AgentStatus)
		}
		if left := time.Until(reading.CacheUntil); left < 18*time.Minute || left > 20*time.Minute { // an hour from T1
			t.Errorf("%s: the cache is kept for %v", name, left)
		}
	}
}

func TestOnlyTheEndOfALongRecordIsRead(t *testing.T) {
	path := claudeRecord(t, "")
	text, _ := os.ReadFile(path)
	filler := strings.Repeat(`{"type":"user","timestamp":"2026-01-01T00:00:00Z","message":{"content":"`+strings.Repeat("x", 1000)+`"}}`+"\n", recordTail/1000)
	if err := os.WriteFile(path, append([]byte(filler), text...), 0o600); err != nil {
		t.Fatal(err)
	}
	records, isWhole := lastRecords(path)
	reading := readClaude(records, isWhole, time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	if isWhole || len(records) > recordTail/1000 || reading.IsWorkKnown || !reading.Since.IsZero() || reading.State != "working" {
		t.Errorf("%d records, whole %v: %+v", len(records), isWhole, reading.AgentStatus)
	}
}

func TestCodexsRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rollout.jsonl")
	if err := os.WriteFile(path, []byte(`{"timestamp":"2026-03-01T10:00:00Z","type":"event_msg","payload":{"type":"task_started"}}
{"timestamp":"2026-03-01T10:00:01Z","type":"turn_context","payload":{"model":"gpt-x","effort":"high","approval_policy":"on-request","cwd":"/work/shop"}}
{"timestamp":"2026-03-01T10:01:00Z","type":"event_msg","payload":{"type":"token_count","info":{"last_token_usage":{"total_tokens":50000},"model_context_window":200000},"rate_limits":{"primary":{"used_percent":12.5,"window_minutes":300,"resets_at":1900000000},"secondary":{"used_percent":40,"window_minutes":10080}}}}
{"timestamp":"2026-03-01T10:02:00Z","type":"event_msg","payload":{"type":"task_complete"}}
`), 0o600); err != nil {
		t.Fatal(err)
	}
	reading := readCodex(must(lastRecords(path)), true, time.Time{})
	if got := fmt.Sprint(reading.State, reading.Since.Minute(), reading.Model, reading.Effort, reading.Mode, reading.Folder, reading.ContextUsed, reading.ContextSize, reading.IsWorkKnown); got != "idle2gpt-xhighon-request/work/shop50000 200000 false" {
		t.Errorf("read %s", got)
	}
	if len(reading.Limits) != 2 || reading.Limits[0].Label != "5h" || reading.Limits[0].Percent != 12.5 || reading.Limits[0].ResetsAt.Unix() != 1900000000 || reading.Limits[1].Label != "Weekly" {
		t.Errorf("limits %+v", reading.Limits)
	}
}

func TestAntigravitysRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transcript.jsonl")
	const begun = `{"type":"USER_INPUT","source":"USER_EXPLICIT","status":"DONE","created_at":"2026-03-01T10:00:00Z","content":"go on"}
{"type":"PLANNER_RESPONSE","source":"MODEL","status":"DONE","created_at":"2026-03-01T10:00:05Z","model":"gemini-x","input_tokens":8000,"cache_read_tokens":92000,"output_tokens":9,"tool_calls":[{"name":"run_command"}]}
{"type":"GENERIC","source":"MODEL","status":"RUNNING","created_at":"2026-03-01T10:00:06Z","content":"Tool is running as a background task with task id: c/task-1\nTask Description: python3 -c \"a secret\""}
{"type":"GENERIC","source":"MODEL","status":"RUNNING","created_at":"2026-03-01T10:00:07Z","content":"Tool is running as a background task with task id: c/task-2\nTask Description: make all"}
`
	for more, want := range map[string]string{
		"": "working 0 [python3 … make …]",
		`{"type":"SYSTEM_MESSAGE","source":"SYSTEM","status":"DONE","created_at":"2026-03-01T10:01:00Z","content":"[Message] content=Task id \"c/task-1\" finished with result"}
{"type":"PLANNER_RESPONSE","source":"MODEL","status":"DONE","created_at":"2026-03-01T10:02:00Z","model":"gemini-x","input_tokens":8000,"cache_read_tokens":92000}
`: "idle 2 [make …]",
		`{"type":"PLANNER_RESPONSE","source":"MODEL","status":"CANCELED","created_at":"2026-03-01T10:03:00Z","tool_calls":[{"name":"run_command"}]}
{"type":"GENERIC","source":"MODEL","status":"CANCELED","created_at":"2026-03-01T10:03:01Z","content":""}
`: "idle 3 [python3 … make …]",
		`{"type":"USER_INPUT","source":"USER_EXPLICIT","status":"CANCELED","created_at":"2026-03-01T10:03:00Z","content":"go on"}
`: "idle 3 [python3 … make …]",
	} {
		if err := os.WriteFile(path, []byte(begun+more), 0o600); err != nil {
			t.Fatal(err)
		}
		reading := readAntigravity(must(lastRecords(path)), true, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
		var titles []string
		for _, work := range reading.Work {
			titles = append(titles, work.Title)
		}
		if got := fmt.Sprint(reading.State, " ", reading.Since.Minute(), " ", titles); got != want || reading.Model != "gemini-x" || reading.ContextUsed != 100_000 || reading.IsWorkKnown {
			t.Errorf("%s, want %s: %+v", got, want, reading.AgentStatus)
		}
	}
}

func TestReadFindsTheRecord(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("CODEX_HOME", filepath.Join(home, "codex"))
	const text = `{"timestamp":"2026-03-01T10:00:01Z","type":"turn_context","payload":{"model":"gpt-x"}}` + "\n"
	for _, path := range []string{"codex/sessions/2026/03/01/rollout-1-session-1.jsonl", "codex/sessions/2026/03/01/rollout-1-x*.jsonl"} {
		path = filepath.Join(home, filepath.FromSlash(path))
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil && !strings.Contains(path, "*") { // Windows has no such name
			t.Fatal(err)
		}
	}
	if got := Read("codex", "session-1", os.Getpid()).Model; got != "gpt-x" {
		t.Errorf("the model is %q", got)
	}
	for _, other := range [][2]string{{"codex", "session-2"}, {"codex", ""}, {"codex", "x*"}, {"claude", "session-1"}, {"t3", "session-1"}} {
		if got := Read(other[0], other[1], os.Getpid()).Model; got != "" {
			t.Errorf("%v found %q", other, got)
		}
	}
}

func must(records []record, _ bool) []record { return records }

func TestFindLooksInOneHome(t *testing.T) {
	home, other := filepath.Join(t.TempDir(), "a[b]"), t.TempDir()
	put := func(age time.Duration, text string, place ...string) string {
		path := filepath.Join(place...)
		if err := errors.Join(os.MkdirAll(filepath.Dir(path), 0o700), os.WriteFile(path, []byte(text), 0o600), os.Chtimes(path, ago(age), ago(age))); err != nil {
			t.Fatal(err)
		}
		return path
	}
	const said = `{"type":"user","timestamp":"2026-01-01T00:00:00Z","cwd":"/work/shop","message":{"content":"go on"}}` + "\n"
	put(time.Minute, said, home, "projects", "-work-old", "both.jsonl")
	newest := put(0, said, home, "projects", "-work-shop", "both.jsonl")
	put(time.Hour, said, home, "projects", "-work-zoo", "both.jsonl")
	put(0, `{"type":"ai-title","aiTitle":"x"}`+"\n", home, "projects", "-work-shop", "empty.jsonl")
	put(0, said, home, "secret.jsonl")
	elsewhere := put(0, said, other, "elsewhere.jsonl")
	if err := os.Symlink(elsewhere, filepath.Join(home, "projects", "-work-shop", "link.jsonl")); err != nil {
		t.Fatal(err)
	}
	codex := put(time.Hour, `{"type":"turn_context","payload":{"model":"gpt","cwd":"/work/site"}}`+"\n"+`{"type":"event_msg","payload":{"type":"task_started"}}`+"\n",
		home, "sessions", "2026", "01", "02", "rollout-2026-01-02T00-00-00-ab-c.jsonl")
	put(0, `{"type":"session_meta","payload":{"cwd":"/work/site"}}`+"\n", home, "sessions", "2026", "01", "02", "rollout-2026-01-02T00-00-00-unused.jsonl")
	big := put(time.Hour, said+`{"type":"x","cwd":"/work/big","content":"`+strings.Repeat("x", recordTail-1000)+`"}`+"\n"+strings.Repeat(`{"type":"y","cwd":"/work/big"}`+"\n", 100),
		home, "projects", "-work-big", "big.jsonl") // what was said is further up than C3 reads
	agy := put(time.Hour, `{"type":"USER_INPUT","status":"DONE","content":"go on"}`+"\n", home, "brain", "both", ".system_generated", "logs", "transcript.jsonl")
	for _, test := range []struct{ host, home, id, path, folder string }{
		{"claude", home, "big", big, "/work/big"},
		{"claude", home, "both", newest, "/work/shop"},
		{"codex", home, "ab-c", codex, "/work/site"},
		{"claude", home, "empty", "", ""}, // it has a name, but nobody spoke
		{"codex", home, "unused", "", ""},
		{"codex", home, "c", "", ""},
		{"claude", home, "link", "", ""},
		{"claude", other, "both", "", ""},
		{"claude", home, "", "", ""},
		{"claude", home, "../../secret", "", ""},
		{"claude", home, "*", "", ""},
		{"codex", home, "both", "", ""},
		{"agy", home, "both", agy, ""},
		{"agy", other, "both", "", ""},
		{"grok", home, "both", "", ""},
	} {
		path, changed, reading := Find(test.host, test.home, test.id)
		if path != test.path || reading.Folder != test.folder || changed.IsZero() != (test.path == "") {
			t.Errorf("%s %q in %s: %q of %v, %q", test.host, test.id, test.home, path, changed, reading.Folder)
		}
	}
	t.Setenv("CLAUDE_CONFIG_DIR", home)
	t.Chdir(home)
	if path, _, _ := Find("claude", "", "both"); path != "" {
		t.Errorf("nobody said where, and it looked in this process's own home or folder: %q", path)
	}
}
