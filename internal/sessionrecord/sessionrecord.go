// Package sessionrecord reads what Claude Code, Codex and Antigravity write down of a conversation themselves. Nobody
// asks the agent. These records are no interface that anyone promised, so whatever isn't found there, or has another
// shape now, stays unknown.
package sessionrecord

import (
	"bytes"
	"cmp"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/proctree"
	"github.com/Andrometiq/c3/internal/sessionhandoff"
)

// recordTail is how much of a record is read. They grow to hundreds of megabytes, and the end tells what is so now.
const recordTail = 4 << 20

// Reading is what a record tells.
type Reading struct {
	ipc.AgentStatus
	LastSeen time.Time // the agent's last step
	isWhole  bool      // its record was read from the start
}

// record is one line of any agent's record, with the fields of all three.
type record struct {
	Type, Subtype, Timestamp, Cwd, Version string
	Payload                                json.RawMessage // Codex

	// Claude Code
	IsSidechain, IsMeta, IsAPIErrorMessage bool
	IsCompactSummary                       bool
	Effort                                 any
	PermissionMode, AITitle, CustomTitle   string
	Content                                any // a string in Antigravity's too
	Origin                                 struct{ Kind string }
	Message                                struct {
		Model      string
		StopReason string `json:"stop_reason"`
		Content    any
		Usage      struct {
			Input         int64 `json:"input_tokens"`
			CacheRead     int64 `json:"cache_read_input_tokens"`
			CacheWritten  int64 `json:"cache_creation_input_tokens"`
			CacheCreation struct {
				Hour    int64 `json:"ephemeral_1h_input_tokens"`
				Minutes int64 `json:"ephemeral_5m_input_tokens"`
			} `json:"cache_creation"`
		}
	}
	ToolUseResult any
	Attachment    struct{ Type, TaskID, TaskType, Description, Status string }

	// Antigravity
	Status, Model string
	CreatedAt     string            `json:"created_at"`
	InputTokens   int64             `json:"input_tokens"`
	CacheRead     int64             `json:"cache_read_tokens"`
	ToolCalls     []json.RawMessage `json:"tool_calls"`
}

// Read finds and reads the record of a session. The host is "claude", "codex" or "agy", and the process is the agent's
// or one that it started.
func Read(host, id string, pid int) Reading {
	if !isID(id) {
		return Reading{}
	}
	started := processStart(cmp.Or(proctree.CLISessionPID(pid), pid))
	read, places := readClaude, []string{}
	switch host {
	case "claude":
		places = []string{placeOf(host, defaultHome(host), id)}
	case "codex":
		read, places = readCodex, []string{placeOf(host, defaultHome(host), id)}
	case "agy":
		read, places = readAntigravity, []string{placeOf(host, defaultHome(host), id)}
	default:
		return Reading{}
	}
	if entry, isKnown := sessionhandoff.Read(id); isKnown && entry.StableSessionID == id && entry.TranscriptPath != "" { // the hook's word goes first
		places = append([]string{literal(entry.TranscriptPath)}, places...)
	}
	for _, place := range places {
		files, _ := filepath.Glob(place)
		for _, path := range files {
			if records, isWhole := lastRecords(path); len(records) > 0 {
				return read(records, isWhole, started).asOf(started)
			}
		}
	}
	return Reading{}
}

// isID says whether an id can go into a path.
func isID(id string) bool {
	return id != "" && strings.Trim(id, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_") == ""
}

// literal is a path as a pattern that finds only itself.
func literal(path string) string {
	return strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`).Replace(path)
}

// defaultHome is where an agent keeps its files if nobody told it otherwise.
func defaultHome(host string) string {
	home, _ := os.UserHomeDir()
	switch host {
	case "codex":
		return cmp.Or(os.Getenv("CODEX_HOME"), filepath.Join(home, ".codex"))
	case "agy":
		return filepath.Join(home, ".gemini", "antigravity-cli")
	}
	return cmp.Or(os.Getenv("CLAUDE_CONFIG_DIR"), filepath.Join(home, ".claude"))
}

func placeOf(host, home, id string) string {
	switch host {
	case "codex":
		return filepath.Join(literal(home), "sessions", "*", "*", "*", "rollout-*-"+id+".jsonl")
	case "agy":
		return filepath.Join(literal(home), "brain", id, ".system_generated", "logs", "transcript.jsonl")
	}
	return filepath.Join(literal(home), "projects", "*", id+".jsonl")
}

// Find looks for the record of a session in one home of its agent. The host is as for Read.
// The path is empty if there is none in which anybody spoke, or if its last line alone is longer than recordTail. Of
// several, the last changed counts.
func Find(host, home, id string) (path string, changed time.Time, reading Reading) {
	read := map[string]func([]record, bool, time.Time) Reading{"claude": readClaude, "codex": readCodex, "agy": readAntigravity}[host]
	if read == nil || home == "" || !isID(id) {
		return "", time.Time{}, Reading{}
	}
	files, _ := filepath.Glob(placeOf(host, home, id))
	for _, file := range files {
		info, err := os.Lstat(file)
		if host == "codex" && len(filepath.Base(file)) != len("rollout-2026-01-02T03-04-05-"+id+".jsonl") { // the id is only the end of another's
			continue
		}
		if err != nil || !info.Mode().IsRegular() || path != "" && !info.ModTime().After(changed) { // a link may lead out of that home
			continue
		}
		records, isWhole := lastRecords(file)
		if one := read(records, isWhole, time.Time{}); one.State != "" || !isWhole && len(records) > 0 {
			path, changed, reading = file, info.ModTime(), one
		}
	}
	return path, changed, reading
}

// LastUsed is when a session's record last changed. Zero if there is none in the agent's usual home.
func LastUsed(host, id string) (last time.Time) {
	if !isID(id) {
		return last
	}
	files, _ := filepath.Glob(placeOf(host, defaultHome(host), id))
	for _, file := range files {
		if info, err := os.Stat(file); err == nil && info.ModTime().After(last) {
			last = info.ModTime()
		}
	}
	return last
}

// processStart is when a process began, by Linux's /proc. Zero elsewhere.
func processStart(pid int) time.Time {
	ticks, isKnown := hostid.ProcStartTime(pid)
	stat, _ := os.ReadFile("/proc/stat")
	_, rest, isThere := strings.Cut(string(stat), "\nbtime ")
	booted, err := strconv.ParseInt(strings.SplitN(rest, "\n", 2)[0], 10, 64)
	if !isKnown || !isThere || err != nil {
		return time.Time{}
	}
	return time.Unix(booted, 0).Add(time.Duration(ticks) * 10 * time.Millisecond) // USER_HZ is 100 for every program
}

// lastRecords decodes the end of a record. A line that is no JSON, such as one being written, is passed over.
func lastRecords(path string) (records []record, isWhole bool) {
	file, err := os.Open(path)
	if err != nil {
		return nil, false
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, false
	}
	from := max(info.Size()-recordTail, 0)
	data, _ := io.ReadAll(io.NewSectionReader(file, from, recordTail))
	if from > 0 {
		_, data, _ = bytes.Cut(data, []byte("\n"))
	}
	for line := range bytes.Lines(data) {
		var one record
		if json.Unmarshal(line, &one); one.Type != "" { // a field of another type costs that field only
			records = append(records, one)
		}
	}
	return records, from == 0
}

func recordTime(text string) time.Time {
	when, _ := time.Parse(time.RFC3339, text)
	return when
}

func (s *Reading) begin(when time.Time) {
	switch {
	case s.State == "" && !s.isWhole: // it began before what was read
		s.State = "working"
	case s.State != "working":
		s.State, s.Since = "working", when
	}
}

func (s *Reading) rest(when time.Time) {
	if s.State != "idle" {
		s.State, s.Since = "idle", when
	}
}

// asOf is the reading for a program that began at that time: one before it may have been ended in the middle. Without
// that time nobody can say whether it still works.
func (s Reading) asOf(started time.Time) Reading {
	if s.State == "working" && started.IsZero() {
		s.State, s.Since = "", time.Time{}
	}
	if s.State == "working" && s.LastSeen.Before(started) {
		s.State, s.Since = "idle", time.Time{}
	}
	return s
}

func (s *Reading) seen(when time.Time) {
	if !when.IsZero() {
		s.LastSeen = when
	}
}

// texts are the texts of a Claude Code message, without tool results. Its content is one text or a list of blocks.
func texts(content any) (all []string) {
	switch content := content.(type) {
	case string:
		return []string{content}
	case []any:
		for _, block := range content {
			if block, isBlock := block.(map[string]any); isBlock && block["type"] == "text" {
				text, _ := block["text"].(string)
				all = append(all, text)
			}
		}
	}
	return all
}

var (
	noticeID     = regexp.MustCompile(`<task-id>([^<]+)</task-id>`)
	noticeStatus = regexp.MustCompile(`<status>(completed|failed|killed|stopped)</status>`)
	stoppedTask  = regexp.MustCompile(`^Successfully stopped task: ([\w-]+)`)
)

func readClaude(records []record, isWhole bool, started time.Time) Reading {
	session := Reading{isWhole: isWhole}
	tools := map[string]map[string]any{} // calls without a result yet
	described := map[string]string{}     // what a task was started for, also after it ended: it can be resumed
	var running []string
	since := map[string]time.Time{}
	model, isCommand := map[string]string{}, map[string]bool{}
	begin := func(id, title string, when time.Time) {
		if described[id] = cmp.Or(title, described[id]); !slices.Contains(running, id) {
			running, since[id] = append(running, id), when
		}
	}
	end := func(id string) { running = slices.DeleteFunc(running, func(other string) bool { return other == id }) }
	endNoticed := func(text string) {
		for _, notice := range strings.Split(text, "<task-notification>")[1:] {
			if id := noticeID.FindStringSubmatch(notice); id != nil && noticeStatus.MatchString(notice) {
				end(id[1])
			}
		}
	}
	first, keeps, aiTitle, ownTitle := time.Time{}, time.Duration(0), "", ""
	for _, one := range records {
		when := recordTime(one.Timestamp)
		if one.IsSidechain {
			continue
		}
		if first.IsZero() {
			first = when
		}
		session.Folder, session.Version = cmp.Or(one.Cwd, session.Folder), cmp.Or(one.Version, session.Version)
		wasBefore := when.Before(started) // the tasks of an earlier run of the program ended with it
		switch one.Type {
		case "permission-mode":
			session.Mode = one.PermissionMode
		case "ai-title":
			aiTitle = one.AITitle
		case "custom-title":
			ownTitle = one.CustomTitle
		case "queue-operation":
			text, _ := one.Content.(string)
			endNoticed(text)
		case "attachment":
			if task := one.Attachment; task.Type == "task_status" && task.TaskID != "" {
				if end(task.TaskID); task.Status == "running" && !wasBefore {
					begin(task.TaskID, task.Description, since[task.TaskID])
					isCommand[task.TaskID] = isCommand[task.TaskID] || task.TaskType == "local_bash" // its start may lie before what was read
				}
			}
		case "system":
			switch one.Subtype {
			case "turn_duration":
				session.rest(when)
				clear(tools)
			case "compact_boundary":
				session.ContextUsed = 0 // the next answer tells
			}
		case "assistant":
			session.seen(when)
			if one.IsAPIErrorMessage || one.Message.Model == "<synthetic>" {
				session.rest(when)
				continue
			}
			session.Model = cmp.Or(one.Message.Model, session.Model)
			session.Effort, _ = one.Effort.(string)
			if usage := one.Message.Usage; usage.Input+usage.CacheRead+usage.CacheWritten > 0 {
				session.ContextUsed = usage.Input + usage.CacheRead + usage.CacheWritten
				switch { // what is written tells how long it keeps, and each use starts that anew
				case usage.CacheCreation.Hour > 0:
					keeps = time.Hour
				case usage.CacheCreation.Minutes > 0:
					keeps = 5 * time.Minute
				}
				if keeps > 0 {
					session.CacheUntil = when.Add(keeps)
				}
			}
			if stop := one.Message.StopReason; stop == "" || stop == "tool_use" || stop == "pause_turn" {
				session.begin(when)
			} else {
				session.rest(when)
			}
			blocks, _ := one.Message.Content.([]any)
			for _, block := range blocks {
				if block, _ := block.(map[string]any); block["type"] == "tool_use" {
					id, _ := block["id"].(string)
					tools[id] = map[string]any{"name": block["name"], "input": block["input"], "when": when}
				}
			}
		case "user":
			session.seen(when)
			said := strings.Join(texts(one.Message.Content), "\n")
			endNoticed(said)
			blocks, _ := one.Message.Content.([]any)
			var call map[string]any
			for _, block := range blocks {
				if block, _ := block.(map[string]any); block["type"] == "tool_result" {
					id, _ := block["tool_use_id"].(string)
					call = tools[id]
					delete(tools, id)
				}
			}
			switch {
			case strings.HasPrefix(said, "[Request interrupted"):
				session.rest(when)
				clear(tools)
			case strings.HasPrefix(said, "<command-"), strings.HasPrefix(said, "<local-command"), one.IsMeta && one.Origin.Kind == "",
				one.IsCompactSummary, strings.HasPrefix(said, "/compact"): // the last from Claude Code before 2.1.325
				// Typed at the computer; if it is for the agent, its answer follows. A summary comes in a turn or in none.
			default:
				session.begin(when)
			}
			result, _ := one.ToolUseResult.(map[string]any)
			has := func(name string) string { text, _ := result[name].(string); return text }
			if stopped := stoppedTask.FindStringSubmatch(has("message")); stopped != nil {
				end(stopped[1])
			}
			if wasBefore {
				continue
			}
			input, _ := call["input"].(map[string]any)
			title, _ := input["description"].(string)
			switch {
			case has("backgroundTaskId") != "":
				command, _ := input["command"].(string)
				begin(has("backgroundTaskId"), cmp.Or(title, ipc.ProgramOf(command)), when)
				isCommand[has("backgroundTaskId")] = true
			case has("status") == "async_launched":
				if id := cmp.Or(has("agentId"), has("taskId")); id != "" {
					begin(id, cmp.Or(has("description"), has("workflowName")), when)
					model[id] = has("resolvedModel")
				}
			case has("resumedAgentId") != "":
				begin(has("resumedAgentId"), cmp.Or(described[has("resumedAgentId")], "a subagent"), when)
			case call["name"] == "Monitor" && has("taskId") != "":
				begin(has("taskId"), title, when)
				isCommand[has("taskId")] = true
			}
		}
	}
	session.Title = cmp.Or(ownTitle, aiTitle)
	for _, call := range tools { // a subagent that the agent waits for
		if name := call["name"]; name == "Agent" || name == "Task" {
			input, _ := call["input"].(map[string]any)
			title, _ := input["description"].(string)
			when, _ := call["when"].(time.Time)
			if !when.Before(started) {
				session.Work = append(session.Work, ipc.AgentWork{Title: cmp.Or(title, "a subagent"), Since: when})
			}
		}
	}
	for _, id := range running {
		session.Work = append(session.Work, ipc.AgentWork{Title: cmp.Or(described[id], "a background task"), Model: model[id], IsCommand: isCommand[id], Since: since[id]})
	}
	slices.SortStableFunc(session.Work, func(a, b ipc.AgentWork) int { return a.Since.Compare(b.Since) })
	// Without the program's start nobody can say which tasks ended with an earlier run of it.
	session.IsWorkKnown = !started.IsZero() && (isWhole || !first.IsZero() && first.Before(started))
	if started.IsZero() {
		session.Work = nil
	}
	return session
}

func readCodex(records []record, isWhole bool, _ time.Time) Reading {
	session := Reading{isWhole: isWhole}
	type window struct {
		UsedPercent *float64 `json:"used_percent"`
		Minutes     int      `json:"window_minutes"`
		ResetsAt    int64    `json:"resets_at"`
	}
	for _, one := range records {
		var payload struct {
			Type, Model, Effort, Cwd string
			ApprovalPolicy           string `json:"approval_policy"`
			CLIVersion               string `json:"cli_version"`
			Info                     struct {
				Last struct {
					Total int64 `json:"total_tokens"`
				} `json:"last_token_usage"`
				Window int64 `json:"model_context_window"`
			}
			RateLimits struct{ Primary, Secondary window } `json:"rate_limits"`
		}
		_ = json.Unmarshal(one.Payload, &payload)
		when := recordTime(one.Timestamp)
		session.seen(when)
		session.Version = cmp.Or(payload.CLIVersion, session.Version)
		switch {
		case one.Type == "turn_context":
			session.Model, session.Effort, session.Mode = payload.Model, payload.Effort, payload.ApprovalPolicy
			session.Folder = cmp.Or(payload.Cwd, session.Folder)
		case one.Type != "event_msg":
		case payload.Type == "task_started":
			session.begin(when)
		case payload.Type == "task_complete", payload.Type == "turn_aborted":
			session.rest(when)
		case payload.Type == "token_count":
			if payload.Info.Last.Total > 0 {
				session.ContextUsed, session.ContextSize = payload.Info.Last.Total, payload.Info.Window
			}
			var limits []ipc.UsageLimit
			for _, limit := range []window{payload.RateLimits.Primary, payload.RateLimits.Secondary} {
				if limit.UsedPercent == nil {
					continue
				}
				known := ipc.UsageLimit{Label: "Limit", Percent: *limit.UsedPercent}
				if limit.ResetsAt > 0 {
					known.ResetsAt = time.Unix(limit.ResetsAt, 0)
				}
				switch hours := limit.Minutes / 60; {
				case hours == 7*24:
					known.Label = "Weekly"
				case hours >= 48:
					known.Label = strconv.Itoa(hours/24) + " days"
				case hours > 0:
					known.Label = strconv.Itoa(hours) + "h"
				}
				limits = append(limits, known)
			}
			if len(limits) > 0 {
				session.Limits, session.LimitsAt = limits, when
			}
		}
	}
	return session
}

var (
	agyTaskBegun = regexp.MustCompile(`(?s)running as a background task with task id: (\S+)\s+Task Description: (.*)`)
	agyTaskEnded = regexp.MustCompile(`Task id "([^"]+)"(?: was| finished)`)
)

func readAntigravity(records []record, isWhole bool, started time.Time) Reading {
	session := Reading{isWhole: isWhole}
	type task struct {
		id string
		ipc.AgentWork
	}
	var running []task
	for _, one := range records {
		when := recordTime(one.CreatedAt)
		session.seen(when)
		text, _ := one.Content.(string)
		switch {
		case one.Status == "CANCELED":
			session.rest(when)
		case one.Type == "USER_INPUT":
			session.begin(when)
		case one.Type == "PLANNER_RESPONSE":
			session.Model = cmp.Or(one.Model, session.Model)
			if used := one.InputTokens + one.CacheRead; used > 0 { // the first is without the second
				session.ContextUsed = used
			}
			if len(one.ToolCalls) > 0 {
				session.begin(when)
			} else {
				session.rest(when)
			}
		case one.Type == "SYSTEM_MESSAGE":
			if ended := agyTaskEnded.FindStringSubmatch(text); ended != nil {
				running = slices.DeleteFunc(running, func(one task) bool { return one.id == ended[1] })
			}
		case one.Status == "RUNNING":
			if begun := agyTaskBegun.FindStringSubmatch(text); begun != nil && !started.IsZero() && !when.Before(started) {
				running = append(running, task{begun[1], ipc.AgentWork{Title: ipc.ProgramOf(begun[2]), IsCommand: true, Since: when}}) // it describes a task by its command line
			}
		}
	}
	for _, one := range running {
		session.Work = append(session.Work, one.AgentWork)
	}
	return session // how its subagents end isn't recorded, so it is never known that nothing runs
}
