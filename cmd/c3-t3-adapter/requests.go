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
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const claimedWithin = 30 * time.Second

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
		answer.Threads, answer.Folders, answer.Older, err = r.recentThreads(ctx)
		_, off := r.server.Offers()
		answer.CanImport = off[t3.Sessions] == ""
		answer.HasEach = make([]string, len(request.Sessions))
		var asking sync.WaitGroup
		for i, session := range request.Sessions { // together, for the card waits
			asking.Go(func() { answer.HasEach[i] = r.threadWith(ctx, session) })
		}
		asking.Wait()
	case ipc.T3Connect:
		if err = r.refuseOpen(ctx, request); err == nil {
			err = r.refresh(ctx, request.ThreadID)
		}
		if err == nil {
			answer.Text, err = r.attach(ctx, request.ThreadID, request.Attach)
		}
	case ipc.T3New, ipc.T3Import:
		var thread, said string
		if request.Action == ipc.T3New {
			thread, said, err = r.newThread(ctx, request)
		} else {
			thread, said, answer.IsRecent, err = r.importSession(ctx, request)
		}
		if err == nil && !answer.IsRecent {
			answer.Text, err = r.attach(ctx, thread, request.Attach)
			answer.Text = strings.TrimSpace(answer.Text + "\n" + said)
		}
		if err != nil && thread != "" {
			err = fmt.Errorf("the thread is in T3 now, but isn't connected: %w", err)
		}
	case ipc.T3Release:
		err = r.release(ctx, request, &answer)
	case ipc.T3Name: // T3 keeps a name given so, and makes none of its own
		err = r.server.Call(ctx, "orchestration.dispatchCommand", map[string]any{"type": "thread.metadata.update",
			"commandId": "c3:cmd:name:" + request.ID, "threadId": request.ThreadID, "title": request.Title}, nil)
	case ipc.T3Status:
		answer.Status, err = r.status(ctx, request.ThreadID)
	case ipc.T3Commands:
		err = r.commands(ctx, request.ThreadID, &answer)
	case ipc.T3Steps:
		answer.Steps, err = r.steps(ctx, request)
	case ipc.T3Waiting:
		_, answer.Steps, err = r.waiting(request)
	case ipc.T3Changes:
		answer.Steps, err = r.changes(ctx, request)
	case ipc.T3SendNow, ipc.T3SendAll, ipc.T3TakeOut:
		err = r.actOnWaiting(ctx, request, &answer)
	case ipc.T3Restart:
		err = r.restart(ctx, request, &answer)
	case ipc.T3LetGo:
		err = r.letGoOf(ctx, request, &answer)
	case ipc.T3SetMode:
		err = r.chooseMode(ctx, request, &answer)
	case ipc.T3FullAccess:
		err = r.giveFull(ctx, request, &answer)
	case ipc.T3Older:
		answer.Threads, answer.Older, err = r.older(ctx, request.Cursor)
	case ipc.T3Archived:
		answer.Threads, err = r.archived(ctx)
	case ipc.T3Find:
		answer.Threads, answer.Text, err = r.find(ctx, request.Query)
	case ipc.T3Archive:
		err = r.archive(ctx, request, &answer)
	case ipc.T3Unarchive:
		if err = r.refuseOpen(ctx, request); err == nil {
			err = r.unarchive(ctx, request.ThreadID)
		}
		if answer.Text = backText; err == nil && request.Attach != nil {
			if err = r.refresh(ctx, request.ThreadID); err == nil {
				answer.Text, err = r.attach(ctx, request.ThreadID, request.Attach)
			}
			if err != nil {
				err = fmt.Errorf("the thread is back in T3, but isn't connected: %v", err) // whatever it was, that much is sure
			}
		}
	default:
		err = errors.New("C3's adapter for T3 is older than its broker; run `c3-broker restart`")
	}
	if slices.Contains([]string{ipc.T3Name, ipc.T3Restart, ipc.T3LetGo, ipc.T3SetMode, ipc.T3FullAccess, ipc.T3Archive, ipc.T3Unarchive, ipc.T3SendNow, ipc.T3SendAll, ipc.T3TakeOut}, request.Action) { // these change one thread
		var refused *t3.CallError
		switch {
		case errors.Is(err, t3.ErrLost):
			answer.IsUnsure, err = true, errors.New("The connection to T3 ended before it answered")
		case errors.Is(err, context.DeadlineExceeded):
			answer.IsUnsure, err = true, errors.New("T3 didn't answer in time")
		case errors.As(err, &refused) && request.Action != ipc.T3Name: // the broker logs why a name failed, and T3's words are for the chat only
			err = errors.New("T3 refused it: " + refused.Reason)
		}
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
// the last used first, and where the older threads begin, if T3 has some that its list leaves out.
func (r *runner) recentThreads(ctx context.Context) (threads []ipc.T3Thread, folders []string, older string, err error) {
	shell, waits, err := r.listed(ctx)
	if err != nil {
		return nil, nil, "", err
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
	if shell.HasOlder {
		older = shell.OlderBefore
	}
	return threads, folders, older, nil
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

const (
	connectHintText        = "Use /model or /t3 here to switch — picks in T3's app apply only when you send from T3."
	connectProvidersWithin = 2 * time.Second
)

// attach connects a thread to the chat that an operator chose.
func (r *runner) attach(ctx context.Context, id string, request *ipc.AttachReq) (string, error) {
	if request == nil {
		return "", errors.New("the broker didn't say to which chat")
	}
	m, err := r.knownMember(ctx, id)
	if err != nil {
		return "", err
	}
	waiting, cancel := context.WithTimeout(ctx, claimedWithin)
	defer cancel()
	attached, failed := m.session.Attach(waiting, m.conn, *request, nil)
	switch {
	case failed != nil && errors.Is(waiting.Err(), context.DeadlineExceeded):
		return "", errors.New("attach timeout")
	case failed != nil:
		return "", errors.New(resultText(failed))
	case !attached.OK:
		return "", errors.New(cmp.Or(attached.Err, "the broker refused it"))
	}
	mode, said := m.attached(ctx)
	var lines []string
	for _, line := range []string{r.connectHint(ctx, m, mode), attached.Notice, said} {
		if line = strings.TrimSpace(line); line != "" {
			lines = append(lines, line)
		}
	}
	return strings.Join(lines, "\n"), nil
}

func (r *runner) connectHint(ctx context.Context, m *member, mode string) string {
	sel := m.known().ModelSelection
	r.mu.Lock()
	providers := r.knownProviders
	r.mu.Unlock()
	label := modelLabel(providers, sel)
	if label == "" && sel.InstanceID != "" && sel.Model != "" {
		fetchCtx, cancel := context.WithTimeout(ctx, connectProvidersWithin)
		if fresh, err := r.providers(fetchCtx); err == nil {
			label = modelLabel(fresh, sel)
		}
		cancel()
	}
	return connectSummary(label, modeNames[mode])
}

func connectSummary(model, mode string) string {
	switch {
	case model != "" && mode != "":
		return model + " · " + mode + ". " + connectHintText
	case mode != "":
		return mode + " mode. " + connectHintText
	case model != "":
		return model + ". " + connectHintText
	default:
		return connectHintText
	}
}

// projectOf is T3's open project with exactly that folder, or an empty one.
func projectOf(shell t3.Shell, folder string) t3.Project {
	for _, project := range shell.Projects {
		if filepath.Clean(project.WorkspaceRoot) == folder && isOpen(project) {
			return project
		}
	}
	return t3.Project{}
}

// orNewProject returns the id of a project, which it makes if there is none yet.
func (r *runner) orNewProject(ctx context.Context, project t3.Project, folder, request string) (string, error) {
	if project.ID != "" {
		return project.ID, nil
	}
	id := "c3:project:" + request
	return id, r.server.Call(ctx, "projects.mutate", map[string]any{"type": "project.create", "commandId": "c3:cmd:project:" + request, "projectId": id,
		"title": filepath.Base(folder), "workspaceRoot": folder}, nil)
}

// newThread makes a thread in a folder, and says which settings of its model it left out. The request's id makes a
// repeat harmless.
func (r *runner) newThread(ctx context.Context, request ipc.T3Request) (thread, said string, err error) {
	shell, _, err := r.listed(ctx)
	if err != nil {
		return "", "", err
	}
	folder := filepath.Clean(request.Folder)
	project := projectOf(shell, folder)
	model := project.DefaultModelSelection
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
		chosen.Options, lost = fitting(providers, chosen, chosen, mayCarry(providers, chosen))
		said = backToDefault(lost)
	}
	driver, err := r.driver(ctx, chosen.InstanceID)
	if err != nil {
		return "", "", err
	}
	if project.ID, err = r.orNewProject(ctx, project, folder, request.ID); err != nil {
		return "", "", err
	}
	low := lowFor(driver)
	var made struct{ ThreadID string }
	err = r.server.Call(ctx, "orchestration.launchThread", map[string]any{"commandId": "c3:cmd:thread:" + request.ID, "creationSource": "mcp", "projectId": project.ID,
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
