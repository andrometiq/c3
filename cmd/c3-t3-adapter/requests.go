package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	listedThreads = 20
	claimedWithin = 30 * time.Second
)

func dialBroker() (*ipc.Conn, error) {
	path, err := c3dir.SocketPath()
	if err != nil {
		return nil, err
	}
	connection, err := net.Dial("unix", path)
	if err != nil {
		return nil, err
	}
	return ipc.NewConn(connection), nil
}

// takeRequests answers what the broker asks for /t3, on a connection that is no thread's.
func (r *runner) takeRequests() error {
	conn, err := dialBroker()
	if err != nil {
		return err
	}
	context.AfterFunc(r.ctx, func() { _ = conn.Close() })
	if err := conn.WriteJSON(ipc.T3Hello{Op: ipc.OpT3Hello, PID: os.Getpid(), ProtocolVersion: ipc.ProtocolVersion}); err != nil {
		return err
	}
	r.working.Go(func() { r.tellNews(conn) })
	r.working.Go(func() {
		for {
			raw, err := conn.ReadFrame()
			if err != nil {
				r.fail(fmt.Errorf("t3: the broker's connection ended: %w", err))
				return
			}
			var request ipc.T3Request
			switch _ = json.Unmarshal(raw, &request); request.Op {
			case ipc.OpT3Request:
			case ipc.OpT3NewsTaken: // this has an id too
				r.noteTold(request.ID)
				continue
			default:
				continue
			}
			r.working.Go(func() {
				answer, err := r.answer(r.ctx, request)
				switch {
				case errors.Is(err, t3.ErrDown):
					answer.Err = "T3 isn't running, or C3 can't reach it. `c3-broker t3 status` tells more."
				case err != nil:
					answer.Err = err.Error()
				}
				answer.Op, answer.ID = ipc.OpT3Answer, request.ID
				_ = conn.WriteJSON(answer)
			})
		}
	})
	return nil
}

func (r *runner) answer(ctx context.Context, request ipc.T3Request) (answer ipc.T3Answer, err error) {
	switch request.Action {
	case ipc.T3Threads:
		answer.Threads, answer.Folders, err = r.recentThreads(ctx)
	case ipc.T3Connect:
		answer.Text, err = r.attach(ctx, request.ThreadID, request.Attach)
	case ipc.T3New:
		var thread, said string
		if thread, said, err = r.newThread(ctx, request); err == nil {
			answer.Text, err = r.attach(ctx, thread, request.Attach)
			answer.Text = strings.TrimSpace(answer.Text + "\n" + said)
		}
		if err != nil && thread != "" {
			err = fmt.Errorf("the thread is in T3 now, but isn't connected: %w", err)
		}
	case ipc.T3Name: // T3 keeps a name given so, and makes none of its own
		err = r.server.Call(ctx, "orchestration.dispatchCommand", map[string]any{"type": "thread.metadata.update",
			"commandId": "c3:cmd:name:" + request.ID, "threadId": request.ThreadID, "title": request.Title}, nil)
		if answer.IsUnsure = errors.Is(err, t3.ErrLost); answer.IsUnsure {
			err = errors.New("The connection to T3 ended before it answered")
		}
	case ipc.T3Status:
		answer.Status, err = r.status(ctx, request.ThreadID)
	default:
		err = errors.New("C3's adapter for T3 is older than its broker; run `c3-broker restart`")
	}
	return answer, err
}

func lastUsed(thread t3.ThreadShell) string {
	return cmp.Or(thread.LatestUserMessageAt, thread.CreatedAt)
}

// isBelow says whether T3 shows a thread only under its parent.
func isBelow(thread t3.ThreadShell) bool {
	return thread.Lineage.RelationshipToParent == "subagent" || thread.Lineage.SideChat || thread.Lineage.WorkflowStep
}

// listed returns T3's threads as its own list shows them, the latest first, and which of them wait for the owner.
func (r *runner) listed(ctx context.Context) (shell t3.Shell, waits map[string]wait, err error) {
	shell, err = r.server.Shell()
	for end := time.Now().Add(threadKnownWithin); errors.Is(err, t3.ErrDown) && ctx.Err() == nil && time.Now().Before(end); { // right after a start
		time.Sleep(100 * time.Millisecond)
		shell, err = r.server.Shell()
	}
	waits = waitsOf(shell.Threads)
	shell.Threads = slices.DeleteFunc(shell.Threads, isBelow)
	slices.SortStableFunc(shell.Threads, func(a, b t3.ThreadShell) int { return cmp.Compare(lastUsed(b), lastUsed(a)) })
	return shell, waits, err
}

// recentThreads returns the threads, first those that wait for the owner, and the folders of the open projects, each
// the last used first.
func (r *runner) recentThreads(ctx context.Context) (threads []ipc.T3Thread, folders []string, err error) {
	shell, waits, err := r.listed(ctx)
	if err != nil {
		return nil, nil, err
	}
	used := map[string]string{}
	for _, thread := range shell.Threads {
		used[thread.ProjectID] = cmp.Or(used[thread.ProjectID], lastUsed(thread))
	}
	place := func(thread t3.ThreadShell) int {
		if waits[thread.ID].text != "" {
			return 0
		}
		return 1
	}
	slices.SortStableFunc(shell.Threads, func(a, b t3.ThreadShell) int { return place(a) - place(b) })
	for _, thread := range shell.Threads[:min(len(shell.Threads), listedThreads)] {
		threads = append(threads, asListed(shell, thread, waits[thread.ID].text))
	}
	slices.SortStableFunc(shell.Projects, func(a, b t3.Project) int { return cmp.Compare(used[b.ID], used[a.ID]) })
	for _, project := range shell.Projects {
		if isOpen(project) && project.WorkspaceRoot != "" {
			folders = append(folders, project.WorkspaceRoot)
		}
	}
	return threads, folders, nil
}

func asListed(shell t3.Shell, thread t3.ThreadShell, asked string) ipc.T3Thread {
	folder := thread.WorktreePath
	for _, project := range shell.Projects {
		if folder == "" && project.ID == thread.ProjectID {
			folder = project.WorkspaceRoot
		}
	}
	return ipc.T3Thread{ID: thread.ID, Title: thread.Title, Folder: folder, UsedAt: lastUsed(thread), State: cmp.Or(asked, stateOf(thread, time.Now())), NeedsUser: asked != ""}
}

func isOpen(project t3.Project) bool { return project.DeletedAt == "" && project.ArchivedAt == "" }

// attach connects a thread to the chat that an operator chose.
func (r *runner) attach(ctx context.Context, id string, request *ipc.AttachReq) (string, error) {
	if request == nil {
		return "", errors.New("the broker didn't say to which chat")
	}
	thread, err := r.Thread(ctx, id)
	if err != nil {
		return "", err
	}
	waiting, cancel := context.WithTimeout(ctx, claimedWithin)
	defer cancel()
	attached, failed := thread.Session().Attach(waiting, thread.Conn(), *request, nil)
	switch {
	case failed != nil && errors.Is(waiting.Err(), context.DeadlineExceeded):
		return "", errors.New("attach timeout")
	case failed != nil:
		return "", errors.New(resultText(failed))
	case !attached.OK:
		return "", errors.New(cmp.Or(attached.Err, "the broker refused it"))
	}
	return strings.TrimSpace(attached.Notice + "\n" + thread.Attached(ctx, attached)), nil
}

// newThread makes a thread in a folder, and says which settings of its model it left out. The request's id makes a
// repeat harmless.
func (r *runner) newThread(ctx context.Context, request ipc.T3Request) (thread, said string, err error) {
	shell, _, err := r.listed(ctx)
	if err != nil {
		return "", "", err
	}
	folder := filepath.Clean(request.Folder)
	place := slices.IndexFunc(shell.Projects, func(project t3.Project) bool {
		return filepath.Clean(project.WorkspaceRoot) == folder && isOpen(project)
	})
	project := "c3:project:" + request.ID
	var model *t3.Model
	if place >= 0 {
		project, model = shell.Projects[place].ID, shell.Projects[place].DefaultModelSelection
	}
	for i := 0; model == nil && i < len(shell.Threads); i++ { // T3's own default is a matter of its window
		model = &shell.Threads[i].ModelSelection
	}
	if model == nil {
		return "", "", errors.New("T3 has no thread yet to take the agent and the model from. Make the first one in T3")
	}
	chosen := *model
	if len(chosen.Options) > 0 {
		providers, err := r.providers(ctx)
		if err != nil {
			return "", "", err
		}
		var lost []string
		chosen.Options, lost = fitting(providers, chosen, chosen, func(s setting) bool { return s.Role != "mode" }) // one can skip approvals
		said = backToDefault(lost)
	}
	driver, err := r.driver(ctx, chosen.InstanceID)
	if err != nil {
		return "", "", err
	}
	if place < 0 {
		if err := r.server.Call(ctx, "projects.mutate", map[string]any{"type": "project.create", "commandId": "c3:cmd:project:" + request.ID, "projectId": project,
			"title": filepath.Base(folder), "workspaceRoot": folder}, nil); err != nil {
			return "", "", err
		}
	}
	low := lowFor(driver)
	var made struct{ ThreadID string }
	err = r.server.Call(ctx, "orchestration.launchThread", map[string]any{"commandId": "c3:cmd:thread:" + request.ID, "creationSource": "mcp", "projectId": project,
		"title": unnamed, "modelSelection": chosen, "runtimeMode": low, "interactionMode": "default", "workspaceStrategy": map[string]string{"type": "root"}}, &made)
	if err != nil || low == "auto" {
		return made.ThreadID, said, err
	}
	m, err := r.connect(made.ThreadID)
	if err != nil {
		return made.ThreadID, said, err
	}
	// Other agents begin on Auto. The attach tells the chat why this one doesn't, and offers the owner to change that.
	return made.ThreadID, said, m.change(func() { m.Access, m.isChanged = &access{Mode: "auto", Low: low, IsUntold: true}, true })
}
