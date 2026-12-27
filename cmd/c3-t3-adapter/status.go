package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

// statusWithin is how long T3 has. The broker waits for a little longer (agentWithin).
const statusWithin = 1100 * time.Millisecond

// claudeReserve is what Claude Code keeps free below its context window: it compacts at the window less this much.
const claudeReserve = 33_000

// agentNames are those of T3's drivers. An instance that has a name of its own goes by that.
var agentNames = map[string]string{"claudeAgent": "Claude Code", "codex": "Codex", "antigravity": "Antigravity", "cursor": "Cursor", "grok": "Grok", "opencode": "OpenCode"}

// statusProjection is what /status reads of T3's projection of a thread. Each list is decoded by itself, so that one
// that T3 changes loses its own line and nothing else.
type statusProjection struct {
	Thread, Runs, Subagents, ProviderSessions, ProviderThreads, ProviderTurns, RuntimeRequests json.RawMessage
}

type statusThread struct {
	Title, RuntimeMode, WorktreePath, ActiveProviderThreadID, ArchivedAt string
	ModelSelection                                                       t3.Model
	LinkedPullRequest                                                    statusPullRequest
	PullRequests                                                         []statusPullRequest
}

type statusPullRequest struct {
	Number   int
	Source   string
	Snapshot struct{ State string }
}

type statusRun struct {
	ID, Status, RequestedAt, StartedAt, CompletedAt string
	QueueHeld                                       bool
}

type statusSession struct {
	ID, Driver, Status, Cwd string
	Capabilities            json.RawMessage
}

func (s statusSession) isAlive() bool { return s.Status != "stopped" }

// isShared says whether the agent's process serves other threads too, so that it outlives its end in this one. What C3
// can't read counts as a yes.
func (s statusSession) isShared() bool {
	can, isKnown := lenient[struct {
		Sessions struct{ SupportsMultipleProviderThreadsPerSession bool }
	}](s.Capabilities)
	return s.Driver == "codex" || can.Sessions.SupportsMultipleProviderThreadsPerSession || !isKnown && s.Capabilities != nil && string(s.Capabilities) != "null"
}

type statusSubagent struct {
	ID, Origin, Driver, ChildThreadID, Title, Model, ExecutedModel, Status, StartedAt string
	Parked                                                                            bool
	NativeTaskRef                                                                     struct{ NativeID string }
}

type statusTask struct {
	TaskID, Kind, NativeItemID, ItemID, ChildThreadID, Description, Command string
	NeedsUserAction                                                         bool
}

type statusTokens struct {
	UsedTokens, MaxTokens, AutoCompactThreshold float64
	PromptCacheExpiresAt, UpdatedAt             string
	Cost                                        struct {
		Amount   float64
		Currency string
	}
}

type statusProviderThread struct {
	ID, Driver, ProviderSessionID string
	ContextUsage                  statusTokens
	PendingBackgroundTasks        []statusTask
}

// statusProvider has fields that only /status reads. In provider, one that T3 changes would stop /model and new threads.
type statusProvider struct {
	provider
	Version, InstalledVersion string
	UsageLimits               struct {
		CheckedAt string
		Windows   []struct {
			window
			ModelIDs    []string // it is for these only
			UsedPercent *float64 // nil: not known
		}
	}
}

// What a thread waits for.
const (
	forApproval = "waiting for your approval"
	forAnswer   = "waiting for your answer"
	forOwner    = "waiting for you" // to open a link, say
)

// wait is what a thread waits for, if for anything.
type wait struct {
	text string
	id   string    // T3's, of what was asked
	at   time.Time // and when, if T3 says
}

func waitOf(thread t3.ThreadShell) wait {
	request := thread.PendingRuntimeRequest
	asked := wait{forApproval, request.ID, at(request.CreatedAt)}
	switch request.Kind {
	case "user_input":
		asked.text = forAnswer
		return asked
	case "", "auth_refresh":
	default:
		return asked
	}
	for _, task := range thread.PendingBackgroundTasks {
		if task.NeedsUserAction {
			return wait{text: forOwner, id: task.TaskID}
		}
	}
	return wait{}
}

// waitsOf says which threads wait for the owner, by their ids. What a subagent or a side chat waits for counts for the
// threads above it too, as in T3's list: but for a question that the agent above can still answer.
func waitsOf(threads []t3.ThreadShell) map[string]wait {
	byID, waits := map[string]t3.ThreadShell{}, map[string]wait{}
	for _, thread := range threads {
		byID[thread.ID], waits[thread.ID] = thread, waitOf(thread)
	}
	for _, thread := range threads {
		asked := waitOf(thread)
		for range 10 { // a subagent can have its own; more can only be a ring
			above, isKnown := byID[thread.Lineage.ParentThreadID]
			if asked.text == "" || !isBelow(thread) || !isKnown || asked.text != forApproval && isBusy(above) {
				break
			}
			waits[above.ID], thread = cmp.Or(waits[above.ID], asked), above
		}
	}
	return waits
}

func isBusy(thread t3.ThreadShell) bool {
	return isAtWork(t3.Run{Status: cmp.Or(thread.ActivityRunStatus, thread.Status)})
}

// stateOf says what a thread does that waits for nobody. A failure that somebody has seen in T3 since is over, as in
// T3's list.
func stateOf(thread t3.ThreadShell, now time.Time) string {
	ends, seen := at(thread.UsageLimitResetAt).Local(), at(thread.LastVisitedAt)
	switch {
	case isBusy(thread):
		return "working"
	case thread.Status != "failed":
	case thread.LastErrorClass == "usage_limit" && ends.After(now):
		if ends.Sub(now) < 20*time.Hour {
			return "limit until " + ends.Format("15:04")
		}
		return "limit until " + ends.Format("Mon 15:04")
	case seen.IsZero() || at(thread.LatestRunCompletedAt).After(seen):
		return "failed"
	}
	return "idle"
}

// lenient decodes as much as it can: a field that has another type now stays empty. isWhole is false then, and also
// when there is nothing to decode.
func lenient[T any](raw json.RawMessage) (value T, isWhole bool) {
	err := json.Unmarshal(raw, &value)
	return value, err == nil && string(raw) != "null"
}

// fits says whether T3 still gives what T names in the form that C3 knows.
func fits[T any](raw json.RawMessage) bool {
	_, isWhole := lenient[T](raw)
	return isWhole
}

func at(text string) time.Time {
	when, _ := time.Parse(time.RFC3339, text)
	return when
}

// status only reads, and only what it needs: the biggest lists of a thread stay in T3. Nothing here touches what C3
// knows of T3's contract, so an unknown answer costs a line of the card and never the delivery of messages.
func (r *runner) status(ctx context.Context, id string) (*ipc.AgentStatus, error) {
	ctx, cancel := context.WithTimeout(ctx, statusWithin)
	defer cancel()
	config := make(chan []statusProvider, 1)
	r.working.Go(func() {
		var known struct{ Providers []statusProvider }
		_ = r.server.Call(ctx, "server.getConfig", map[string]any{}, &known) // a field that T3 changed leaves the others
		config <- known.Providers
	})
	var raw json.RawMessage
	err := r.server.Call(ctx, "orchestration.getThreadProjection", map[string]any{"threadId": id,
		"fields": []string{"runs", "subagents", "providerSessions", "providerThreads", "providerTurns", "runtimeRequests"}}, &raw)
	if err != nil {
		return nil, err
	}
	projection, _ := lenient[statusProjection](raw)
	status := statusOf(projection, <-config) // the call ends with ctx
	if status.State == "idle" {
		shell, _ := r.server.Shell() // it knows whether somebody has seen a failure
		for _, thread := range shell.Threads {
			if thread.ID == id && !isBusy(thread) {
				status.State = stateOf(thread, time.Now())
			}
		}
	}
	status.T3Version, _ = r.server.Offers()
	if m, err := r.member(id); err == nil {
		runs, _ := lenient[[]statusRun](projection.Runs)
		status.HasOldTools, status.HasUnsent = m.hasOldTools(), !m.isQuiet(runs) ||
			slices.ContainsFunc(runs, func(run statusRun) bool { return run.Status == "queued" })
		m.locked(func() { status.KeepsFull = m.hasYes() && !m.isChangedInT3(status.Mode) })
	}
	return status, nil
}

func statusOf(projection statusProjection, providers []statusProvider) *ipc.AgentStatus {
	thread, _ := lenient[statusThread](projection.Thread)
	runs, _ := lenient[[]statusRun](projection.Runs)
	requests, _ := lenient[[]struct {
		Kind, Status, CreatedAt string
		ResponseCapability      struct{ Type string }
	}](projection.RuntimeRequests)
	sessions, _ := lenient[[]statusSession](projection.ProviderSessions)
	providerThreads, _ := lenient[[]statusProviderThread](projection.ProviderThreads)
	turns, _ := lenient[[]struct {
		ProviderThreadID string
		TokenUsage       statusTokens
	}](projection.ProviderTurns)
	subagents, _ := lenient[[]statusSubagent](projection.Subagents)

	chosen := thread.ModelSelection
	var active statusProviderThread
	for _, one := range providerThreads {
		if one.ID == thread.ActiveProviderThreadID {
			active = one
		}
	}
	var agent statusProvider
	for _, one := range providers {
		if one.InstanceID == chosen.InstanceID {
			agent = one
		}
	}
	driver := cmp.Or(agent.Driver, active.Driver)
	status := &ipc.AgentStatus{Title: thread.Title, Agent: cmp.Or(agent.DisplayName, agentNames[driver], chosen.InstanceID), Model: chosen.Model,
		Mode: thread.RuntimeMode, Folder: thread.WorktreePath, Version: cmp.Or(agent.InstalledVersion, agent.Version),
		Instance: chosen.InstanceID, Modes: modesFor(cmp.Or(driver, unlisted))}
	var settings []setting
	for _, one := range agent.Models {
		if one.Slug == chosen.Model {
			status.Model, settings = cmp.Or(one.Name, one.Slug), one.Capabilities.OptionDescriptors
		}
	}
	for _, s := range switchesOf(cmp.Or(driver, unlisted), settings) {
		if val := s.used(chosen.Options); val != nil && val != t3Default && val != s.used(nil) {
			if label := s.label(); val == true {
				status.Options = append(status.Options, label)
			} else {
				status.Options = append(status.Options, label+": "+s.name(val))
			}
		}
	}
	if len(settings) == 0 { // T3 didn't say: what was chosen tells the names
		for _, option := range chosen.Options {
			if _, isText := option.Value.(string); isText {
				settings = append(settings, setting{ID: option.ID, Type: "select"})
			}
		}
	}
	effort := effortOf(settings).ID
	for _, option := range chosen.Options {
		if option.ID == effort && option.Value != t3Default {
			status.Effort, _ = option.Value.(string)
		}
	}
	alive := slices.DeleteFunc(slices.Clone(sessions), func(session statusSession) bool { return !session.isAlive() })
	status.CanRestart = len(alive) > 0 && !slices.ContainsFunc(alive, statusSession.isShared)
	for _, session := range sessions {
		if status.Folder == "" && session.ID == active.ProviderSessionID {
			status.Folder = session.Cwd
		}
	}

	for _, run := range slices.Backward(runs) {
		if isAtWork(t3.Run{Status: run.Status}) {
			status.State, status.Since = "working", at(cmp.Or(run.StartedAt, run.RequestedAt))
			break
		}
		if run.Status != "queued" && run.Status != "rolled_back" && status.State == "" {
			status.State, status.Since = "idle", at(run.CompletedAt)
		}
	}
	for _, request := range requests {
		if request.Status != "pending" || request.ResponseCapability.Type == "not_resumable" || status.NeedsUser {
			continue
		}
		status.State, status.Since, status.NeedsUser = forApproval, at(request.CreatedAt), true
		if request.Kind == "user_input" {
			status.State = forAnswer
		}
	}

	for _, request := range append([]statusPullRequest{thread.LinkedPullRequest}, thread.PullRequests...) {
		if request.Number > 0 && request.Source != "stack-dismissed" && status.PullRequest == "" {
			status.PullRequest = strings.TrimSpace(fmt.Sprintf("#%d %s", request.Number, request.Snapshot.State))
		}
	}

	tokens := active.ContextUsage
	for _, turn := range turns {
		if turn.ProviderThreadID == active.ID && turn.TokenUsage.UsedTokens > 0 && turn.TokenUsage.UpdatedAt >= tokens.UpdatedAt {
			tokens = turn.TokenUsage
		}
	}
	status.ContextUsed, status.ContextSize, status.CacheUntil = int64(tokens.UsedTokens), int64(tokens.MaxTokens), at(tokens.PromptCacheExpiresAt)
	if driver == "claudeAgent" {
		// T3 gives the model's largest window as maxTokens. Claude Code may work with a smaller one, and that shows only
		// in the size it compacts at, if T3 has it.
		status.ContextSize = 0
		if tokens.AutoCompactThreshold > 0 {
			status.ContextSize = int64(tokens.AutoCompactThreshold) + claudeReserve
		}
	}
	if cost := active.ContextUsage.Cost; cost.Amount > 0 {
		status.Cost = strings.TrimSpace(fmt.Sprintf("%.2f %s", cost.Amount, cost.Currency))
	}

	status.LimitsAt = at(agent.UsageLimits.CheckedAt)
	for _, window := range agent.UsageLimits.Windows {
		if window.UsedPercent != nil && (len(window.ModelIDs) == 0 || slices.Contains(window.ModelIDs, chosen.Model)) {
			status.Limits = append(status.Limits, ipc.UsageLimit{Label: window.Label, Percent: *window.UsedPercent, ResetsAt: at(window.ResetsAt)})
		}
	}

	var tasks []statusTask
	for _, one := range providerThreads { // the agent before a switch may have left some, but its session is gone
		if one.ID == active.ID || active.ProviderSessionID != "" && one.ProviderSessionID == active.ProviderSessionID {
			tasks = append(tasks, one.PendingBackgroundTasks...)
		}
	}
	status.Work, status.IsWorkKnown = workOf(subagents, tasks), (active.ID != "" || len(providerThreads) == 0) &&
		fits[[]struct {
			Status string
			Parked bool
		}](projection.Subagents) &&
		fits[[]struct {
			ID, ProviderSessionID  string
			PendingBackgroundTasks []struct{}
		}](projection.ProviderThreads)
	if thread.ArchivedAt != "" { // T3 has ended the agent, but what waited there still looks as if it did
		status.State, status.Since, status.NeedsUser, status.CanRestart, status.Work = ipc.T3IsArchived, at(thread.ArchivedAt), false, false, nil
	}
	return status
}

// workOf lists what runs, each once: a native subagent can be among the background tasks too.
func workOf(subagents []statusSubagent, tasks []statusTask) (work []ipc.AgentWork) {
	for _, one := range subagents {
		isWaiting := one.Status == "idle" && one.Parked
		if !isWaiting && !slices.Contains([]string{"pending", "running", "waiting"}, one.Status) {
			continue
		}
		entry := ipc.AgentWork{ID: one.ID, Title: cmp.Or(one.Title, "a subagent"), Agent: cmp.Or(agentNames[one.Driver], one.Driver), Model: cmp.Or(one.ExecutedModel, one.Model), Since: at(one.StartedAt), InT3: one.Origin == "app_owned"}
		ids := []string{one.ID, one.NativeTaskRef.NativeID, one.ChildThreadID}
		tasks = slices.DeleteFunc(slices.Clone(tasks), func(task statusTask) bool {
			isSame := slices.ContainsFunc([]string{task.TaskID, task.NativeItemID, task.ItemID, task.ChildThreadID}, func(id string) bool { return id != "" && slices.Contains(ids, id) })
			entry.NeedsUser = entry.NeedsUser || isSame && task.NeedsUserAction
			return isSame
		})
		work = append(work, entry)
	}
	for i, task := range tasks {
		if task.TaskID != "" && slices.ContainsFunc(tasks[:i], func(earlier statusTask) bool { return earlier.TaskID == task.TaskID }) {
			continue
		}
		work = append(work, ipc.AgentWork{ID: task.TaskID, Title: cmp.Or(task.Description, ipc.ProgramOf(task.Command), "a background task"), IsCommand: task.Kind == "command" || task.Kind == "monitor", NeedsUser: task.NeedsUserAction})
	}
	return work
}
