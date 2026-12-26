package t3

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"
)

// Shell is what T3's own list shows, without the threads that are done for long.
type Shell struct {
	Projects []Project
	Threads  []ThreadShell

	OlderBefore string // the threads left out are those that were settled before this; empty: T3 doesn't say
	HasOlder    bool   // and there are some, as the list began
}

type Project struct {
	ID, WorkspaceRoot     string
	DefaultModelSelection *Model
	ArchivedAt, DeletedAt string
}

type Model struct {
	InstanceID string   `json:"instanceId"`
	Model      string   `json:"model"`
	Options    []Option `json:"options,omitempty"`
}

// Option is a setting that somebody chose for a model, such as its effort. Its value is a string or a bool.
type Option struct {
	ID    string `json:"id"`
	Value any    `json:"value"`
}

// ThreadShell is a thread's row. Its times are in a form that sorts.
type ThreadShell struct {
	ID, ProjectID, Title, WorktreePath string
	ModelSelection                     Model
	LatestUserMessageAt, CreatedAt     string
	SettledAt, ArchivedAt              string
	Lineage                            struct {
		ParentThreadID, RelationshipToParent string
		SideChat, WorkflowStep               bool
	}

	Status, ActivityRunStatus           string // of the latest run, and of the one at work, if there is one
	LatestRunCompletedAt, LastVisitedAt string
	LastErrorClass, UsageLimitResetAt   string
	PendingRuntimeRequest               struct{ ID, Kind, CreatedAt string }
	PendingBackgroundTasks              []PendingTask
}

type PendingTask struct {
	TaskID          string
	NeedsUserAction bool
}

// shellList is T3's list as its stream tells it. It is only shown, so what C3 can't read of it turns no feature off.
type shellList struct {
	mu        sync.Mutex
	shell     Shell
	sequence  int64
	isCurrent bool
	err       error // why there is none
}

// Shell returns T3's list as FollowShell has it. ErrDown also means that T3 hasn't told it yet.
func (c *Client) Shell() (Shell, error) {
	l := &c.shell
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.isCurrent {
		return Shell{}, cmp.Or(l.err, ErrDown)
	}
	shell := l.shell
	shell.Projects, shell.Threads = slices.Clone(shell.Projects), slices.Clone(shell.Threads)
	return shell, nil
}

// FollowShell keeps the list that Shell returns as T3 has it, until ctx ends.
func (c *Client) FollowShell(ctx context.Context) {
	for delay := c.firstDelay; ctx.Err() == nil; pause(ctx, delay) {
		conn, err := c.connected()
		if err != nil {
			delay = c.firstDelay
			continue
		}
		started := time.Now()
		c.shell.end(conn.stream(ctx, "orchestration.subscribeShell", c.shell.request(), c.shell.take))
		if delay = min(2*delay, c.longestDelay); conn.ctx.Err() != nil || time.Since(started) > c.longestDelay {
			delay = c.firstDelay
		}
	}
}

func (l *shellList) request() map[string]any {
	l.mu.Lock()
	defer l.mu.Unlock()
	payload := map[string]any{"omitOlderSettled": true, "omitIdleSubagents": true, "requestCompletionMarker": true}
	if l.sequence > 0 {
		payload["afterSequence"] = l.sequence
	}
	return payload
}

func (l *shellList) end(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.isCurrent, l.err = false, nil; !errors.Is(err, ErrLost) {
		l.err = err
	}
}

// take reads one entry of the stream. A field that has another type now stays empty.
func (l *shellList) take(raw json.RawMessage) error {
	var entry struct {
		Kind                      string
		Sequence, ThroughSequence int64
		Snapshot                  struct {
			SnapshotSequence  int64
			Projects, Threads []json.RawMessage
			OlderSettled      json.RawMessage
		}
		ResolvedRepositoryIdentityRoots json.RawMessage
		Project, Thread                 json.RawMessage
		ProjectID, ThreadID             string
	}
	_ = json.Unmarshal(raw, &entry)
	l.mu.Lock()
	defer l.mu.Unlock()
	switch entry.Kind {
	case "snapshot":
		if entry.ResolvedRepositoryIdentityRoots != nil { // only news of some projects, though it looks like an empty list
			return nil
		}
		if entry.Snapshot.Threads == nil {
			return errUnreadable
		}
		l.shell, l.sequence, l.isCurrent = Shell{}, entry.Snapshot.SnapshotSequence, true
		var older struct {
			Before string
			Counts []struct{ Count int }
		}
		if json.Unmarshal(entry.Snapshot.OlderSettled, &older) == nil {
			l.shell.OlderBefore = older.Before
			for _, project := range older.Counts {
				l.shell.HasOlder = l.shell.HasOlder || project.Count > 0
			}
		}
		for _, project := range entry.Snapshot.Projects {
			l.putProject(project)
		}
		for _, thread := range entry.Snapshot.Threads {
			l.putThread(thread)
		}
	case "snapshot-required":
		l.sequence = 0
		return ErrLost
	case "synchronized":
		l.isCurrent = true
	case "project.updated":
		l.putProject(entry.Project)
	case "project.removed":
		l.dropProject(entry.ProjectID)
	case "thread.updated":
		l.putThread(entry.Thread)
	case "thread.removed":
		l.dropThread(entry.ThreadID)
	}
	l.sequence = max(l.sequence, entry.Sequence, entry.ThroughSequence)
	return nil
}

func (l *shellList) putProject(raw json.RawMessage) {
	var project Project
	if _ = json.Unmarshal(raw, &project); project.ID != "" {
		l.dropProject(project.ID)
		l.shell.Projects = append(l.shell.Projects, project)
	}
}

func (l *shellList) dropProject(id string) {
	l.shell.Projects = slices.DeleteFunc(l.shell.Projects, func(project Project) bool { return project.ID == id })
}

func (l *shellList) putThread(raw json.RawMessage) {
	var thread ThreadShell
	if _ = json.Unmarshal(raw, &thread); thread.ID != "" {
		l.dropThread(thread.ID)
		l.shell.Threads = append(l.shell.Threads, thread)
	}
}

func (l *shellList) dropThread(id string) {
	l.shell.Threads = slices.DeleteFunc(l.shell.Threads, func(thread ThreadShell) bool { return thread.ID == id })
}
