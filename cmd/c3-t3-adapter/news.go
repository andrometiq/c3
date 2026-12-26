package main

import (
	"log"
	"slices"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const newsPatience = 30 // seconds in which somebody at T3 can see it first

// news is one thing that the owner may want to hear of a thread.
type news struct {
	id     string
	thread ipc.T3Thread
	isSeen bool // somebody had the thread open in T3 since
}

func newsOf(shell t3.Shell) (found []news) {
	waits := waitsOf(shell.Threads)
	for _, thread := range shell.Threads {
		asked := waits[thread.ID]
		isFailed := thread.Status == "failed" && !isBusy(thread)
		if isBelow(thread) || asked.text == "" && !isFailed {
			continue
		}
		one := news{id: "wait " + asked.id, thread: asListed(shell, thread, asked.text)}
		since := asked.at
		if asked.text == "" {
			one.id, since = "end "+thread.ID+" "+thread.LatestRunCompletedAt, at(thread.LatestRunCompletedAt)
		}
		one.isSeen = one.thread.State == "idle" || !since.IsZero() && !at(thread.LastVisitedAt).Before(since)
		found = append(found, one)
	}
	return found
}

// tellNews tells the broker what happens in threads that have no chat, or boards alone, and again until the broker has taken it. Whether
// the owner wants to hear of it, the broker knows.
func (r *runner) tellNews(conn *ipc.Conn) {
	due := map[string]time.Time{}
	ticker := time.NewTicker(10 * r.delay)
	defer ticker.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-ticker.C:
		}
		shell, err := r.server.Shell()
		if err != nil {
			continue
		}
		found, now, next := newsOf(shell), time.Now(), map[string]time.Time{}
		for _, one := range r.untold(found) {
			next[one.id] = due[one.id]
			if next[one.id].IsZero() {
				next[one.id] = now.Add(newsPatience * r.delay)
			} else if now.After(next[one.id]) {
				next[one.id] = now.Add(600 * r.delay)                                            // Telegram can take some minutes
				_ = conn.WriteJSON(ipc.T3News{Op: ipc.OpT3News, ID: one.id, Thread: one.thread}) // without the broker this process ends
			}
		}
		due = next
	}
}

// untold leaves out what the owner knows, in T3 or from the thread's own chat, and forgets what is over.
func (r *runner) untold(found []news) (untold []news) {
	r.store.Lock()
	defer r.store.Unlock()
	told := []string{}
	for _, one := range found {
		state := r.store.threads[one.thread.ID]
		if hasChat := state != nil && slices.ContainsFunc(state.Chats, func(chat *chatState) bool { return !chat.isBoard() }); hasChat || one.isSeen || slices.Contains(r.store.told, one.id) {
			told = append(told, one.id)
		} else {
			untold = append(untold, one)
		}
	}
	r.saveTold(told)
	return untold
}

func (r *runner) noteTold(id string) {
	r.store.Lock()
	defer r.store.Unlock()
	r.saveTold(append(slices.Clone(r.store.told), id))
}

// saveTold is called with the store's lock held.
func (r *runner) saveTold(told []string) {
	slices.Sort(told)
	if told = slices.Compact(told); slices.Equal(told, r.store.told) {
		return
	}
	r.store.told = told
	if err := r.store.save(); err != nil {
		log.Printf("t3: %v", err)
	}
}
