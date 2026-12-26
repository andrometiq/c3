package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"slices"
	"strings"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	listedThreads = 200 // more fill no phone; T3's search finds the others
	olderAtOnce   = 48  // T3 gives at most 50
	foundAtMost   = 48
)

var errStale = errors.New("This list is out of date. Send /t3 again.")

// older lists threads that T3 settled long ago, the last settled first. A cursor is the time and the id of the last one
// before them; at first there is only the time.
func (r *runner) older(ctx context.Context, cursor string) (threads []ipc.T3Thread, next string, err error) {
	shell, waits, err := r.listed(ctx)
	if err != nil {
		return nil, "", err
	}
	settledAt, id, _ := strings.Cut(cursor, " ")
	before := map[string]string{"settledAt": settledAt}
	if id != "" {
		before["threadId"] = id
	}
	var page struct{ Threads []t3.ThreadShell }
	err = r.server.Call(ctx, "orchestration.getOlderSettledThreads", map[string]any{"before": before, "limit": olderAtOnce}, &page)
	if errors.As(err, new(*t3.CallError)) {
		return nil, "", errStale
	} else if err != nil {
		return nil, "", err
	}
	if last := len(page.Threads) - 1; last >= olderAtOnce-1 {
		next = page.Threads[last].SettledAt + " " + page.Threads[last].ID
	}
	for _, thread := range page.Threads {
		if !isBelow(thread) {
			threads = append(threads, asListed(shell, thread, waits[thread.ID].text))
		}
	}
	if len(threads) == 0 && next != "" {
		return r.older(ctx, next)
	}
	return threads, next, nil
}

// archived lists the archived threads, the last used first.
func (r *runner) archived(ctx context.Context) (threads []ipc.T3Thread, err error) {
	var archive t3.Shell
	if err := r.server.Call(ctx, "orchestration.getArchivedShellSnapshot", map[string]any{}, &archive); err != nil {
		return nil, err
	}
	shell, err := r.server.Shell()
	if err != nil {
		return nil, err
	}
	archive.Projects = append(archive.Projects, shell.Projects...)
	slices.SortStableFunc(archive.Threads, func(a, b t3.ThreadShell) int { return cmp.Compare(lastUsed(b), lastUsed(a)) })
	for _, thread := range archive.Threads {
		if isBelow(thread) || len(threads) == listedThreads {
			continue
		}
		one := asListed(archive, thread, "")
		one.State = ipc.T3IsArchived
		threads = append(threads, one)
	}
	return threads, nil
}

// find lists the threads with all words of a query in their title, then those with it in a message. T3 searches the
// messages, but not those of archived threads, and titles only where its own list leaves the threads out. missing says
// what couldn't be searched.
func (r *runner) find(ctx context.Context, query string) (threads []ipc.T3Thread, missing string, err error) {
	shell, waits, err := r.listed(ctx)
	if err != nil {
		return nil, "", err
	}
	ask := map[string]any{"query": query, "limit": 50}
	if shell.OlderBefore != "" {
		ask["olderSettledBefore"] = shell.OlderBefore
	}
	var found struct {
		Matches []struct{ ThreadID, Snippet string }
		Threads []t3.ThreadShell // the older ones among the matches, or with the words in their title or branch
	}
	if err := r.server.Call(ctx, "orchestration.searchThreads", ask, &found); err != nil {
		missing = "T3's search didn't work, so these are only titles."
	}
	archived, err := r.archived(ctx)
	if err != nil {
		missing = strings.TrimSpace(missing + " The archived threads are missing.")
	}

	var all []ipc.T3Thread
	for _, thread := range shell.Threads {
		all = append(all, asListed(shell, thread, waits[thread.ID].text))
	}
	recent := len(all)
	for _, thread := range found.Threads {
		if !isBelow(thread) {
			all = append(all, asListed(shell, thread, ""))
		}
	}
	older := all[recent:]
	all = append(all, archived...)
	lines := map[string]string{}
	for _, match := range found.Matches {
		if lines[match.ThreadID] == "" {
			lines[match.ThreadID] = match.Snippet
		}
	}
	add := func(thread ipc.T3Thread) {
		if len(threads) < foundAtMost && !slices.ContainsFunc(threads, func(other ipc.T3Thread) bool { return other.ID == thread.ID }) {
			thread.Line = lines[thread.ID]
			threads = append(threads, thread)
		}
	}
	for _, thread := range all {
		title := strings.ToLower(thread.Title)
		if allOf(strings.Fields(strings.ToLower(query)), func(word string) bool { return strings.Contains(title, word) }) {
			add(thread)
		}
	}
	for _, match := range found.Matches {
		if at := slices.IndexFunc(all, func(thread ipc.T3Thread) bool { return thread.ID == match.ThreadID }); at >= 0 {
			add(all[at])
		}
	}
	for _, thread := range older {
		add(thread)
	}
	return threads, missing, nil
}

const (
	archiveQuestion = "Archive this thread? Its chats stay connected, and what is written there waits until it is back."
	archivedNowText = "Archived. This chat stays connected; what you write waits. /t3 brings the thread back."
	backText        = "The thread is back in T3, and what waited for it goes in."
)

// archive puts a connected thread away. T3 would cut off what is at work in it and drop what waits there, so that
// refuses it.
func (r *runner) archive(ctx context.Context, request ipc.T3Request, answer *ipc.T3Answer) error {
	ctx, cancel := context.WithTimeout(ctx, actWithin)
	defer cancel()
	m, err := r.member(request.ThreadID)
	if err != nil {
		return err
	}
	if err := m.lockHanding(ctx); err != nil {
		return err
	}
	defer m.handing.Unlock()
	now, _, err := m.lookAtWork(ctx, m.id)
	switch {
	case err != nil:
		return err
	case now.isArchived:
		answer.Text = archivedNowText
		return nil
	case now.words() != "":
		return errors.New(now.words())
	case m.isTrying():
		return errOnItsWay
	case mustAsk(request, answer, archiveQuestion):
		return nil
	}
	answer.Text = archivedNowText
	return r.give(ctx, map[string]any{"type": "thread.archive", "commandId": "c3:cmd:" + rand.Text(), "threadId": m.id})
}

// unarchive brings a thread back, if nobody did yet. What waited for it goes in then.
func (r *runner) unarchive(ctx context.Context, id string) error {
	ctx, cancel := context.WithTimeout(ctx, actWithin)
	defer cancel()
	isBack := func() (bool, error) {
		known, err := r.look(ctx, id)
		if errors.Is(err, t3.ErrLost) || errors.Is(err, context.DeadlineExceeded) { // this only read, so there is no doubt
			err = t3.ErrDown
		} else if err == nil && known.Thread.DeletedAt != "" {
			err = errors.New("the thread was deleted")
		}
		return err == nil && known.Thread.ArchivedAt == "", err
	}
	if isSo, err := isBack(); isSo || err != nil {
		return err
	}
	err := r.give(ctx, map[string]any{"type": "thread.unarchive", "commandId": "c3:cmd:" + rand.Text(), "threadId": id})
	if errors.As(err, new(*t3.CallError)) {
		if isSo, _ := isBack(); isSo { // somebody else was faster
			return nil
		}
	}
	return err
}
