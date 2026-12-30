package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

var actWithin = 10 * time.Second // the operator waits for it

const (
	restartedText = "The agent starts again with your next message. The conversation is kept."
	letGoText     = "The chat is free now. The thread stays in T3; /t3 connects it again."
)

var (
	errNotConnected = errors.New("this chat doesn't have the thread any more")
	errOnItsWay     = errors.New("a message is on its way to the agent just now; try again in a moment")
	errUnclear      = errors.New("C3 can't tell from T3's answer whether something is at work")
	errIsArchived   = errors.New("the thread is archived, and has no agent")
	errIsShared     = errors.New("this agent serves all its threads with one process, which T3 ends once no thread has worked for 10 minutes")
)

// doing is what a thread is at, by one look at T3. T3 itself doesn't ask before it ends an agent.
type doing struct {
	isArchived bool
	turn       string   // what the turn at work does, if one is; the end of the agent would cut it off
	goesOn     bool     // T3 goes on with the last turn by itself when its usage limit ends
	waiting    int      // the messages in T3's queue
	work       []string // what runs beside the conversation
	ids        []string // T3's, of all of that
	runs       []statusRun
	sessions   []statusSession
}

// doingOf reads it from a projection. isKnown is false if something that it needs can't be read: that counts as work.
func doingOf(projection statusProjection) (now doing, isKnown bool) {
	thread, isThreadKnown := lenient[struct {
		ArchivedAt    string
		LimitRecovery struct {
			RunID      string
			AutoResume bool
		}
	}](projection.Thread)
	runs, _ := lenient[[]statusRun](projection.Runs)
	requests, _ := lenient[[]struct {
		ID, Kind, Status   string
		ResponseCapability struct{ Type string }
	}](projection.RuntimeRequests)
	now.isArchived, now.runs = thread.ArchivedAt != "", runs
	for _, run := range runs {
		switch {
		case isAtWork(t3.Run{Status: run.Status}):
			now.turn, now.ids = "it works right now", append(now.ids, run.ID)
		case run.Status == "queued":
			now.waiting, now.ids = now.waiting+1, append(now.ids, run.ID)
		}
		if run.Status != "queued" && run.Status != "cancelled" && run.Status != "rolled_back" { // only the last turn can go on
			now.goesOn = run.Status == "failed" && thread.LimitRecovery.AutoResume && thread.LimitRecovery.RunID == run.ID
		}
	}
	if now.goesOn {
		now.ids = append(now.ids, thread.LimitRecovery.RunID)
	}
	for _, request := range requests {
		if request.Status == "pending" && request.ResponseCapability.Type != "not_resumable" {
			now.turn, now.ids = "it waits for your approval", append(now.ids, request.ID)
			if request.Kind == "user_input" {
				now.turn = "it waits for your answer"
			}
		}
	}
	status := statusOf(projection, nil) // what runs beside the turns; before the first there can't be anything
	for _, one := range status.Work {
		title := []rune(strings.Join(strings.Fields(one.Title), " "))
		if len(title) > 60 {
			title = append(title[:59], '…')
		}
		now.work, now.ids = append(now.work, string(title)), append(now.ids, one.ID)
	}
	now.sessions, _ = lenient[[]statusSession](projection.ProviderSessions)
	return now, isThreadKnown && (status.IsWorkKnown || len(runs) == 0) &&
		fits[[]struct {
			ID, Status string
			QueueHeld  bool
		}](projection.Runs) &&
		fits[[]struct{ Status string }](projection.RuntimeRequests) &&
		fits[[]struct{ ID, Status string }](projection.ProviderSessions)
}

// words say all that goes on in the thread, or nothing if it is idle.
func (d doing) words() string {
	var parts []string
	if d.turn != "" {
		parts = append(parts, d.turn)
	}
	if d.goesOn {
		parts = append(parts, "it goes on by itself after the usage limit")
	}
	if d.waiting == 1 {
		parts = append(parts, "a message waits in it")
	} else if d.waiting > 1 {
		parts = append(parts, fmt.Sprintf("%d messages wait in it", d.waiting))
	}
	if len(d.work) > 0 {
		parts = append(parts, "still running: "+names(d.work))
	}
	return strings.Join(parts, "; ")
}

func names(all []string) string {
	const most = 5
	if more := len(all) - most; more > 0 {
		return strings.Join(all[:most], ", ") + fmt.Sprintf(" and %d more", more)
	}
	return strings.Join(all, ", ")
}

// lookAtWork says what a thread is at. The caller lets no message in until it has acted on it.
func (r *runner) lookAtWork(ctx context.Context, id string) (now doing, known knownThread, err error) {
	var raw json.RawMessage
	if err := r.server.Call(ctx, "orchestration.getThreadProjection", map[string]any{"threadId": id,
		"fields": []string{"runs", "subagents", "runtimeRequests", "providerThreads", "providerSessions"}}, &raw); err != nil {
		if errors.Is(err, t3.ErrLost) || errors.Is(err, context.DeadlineExceeded) { // this only read, so there is no doubt
			err = t3.ErrDown
		}
		return now, known, err
	}
	known, _ = lenient[knownThread](raw)
	projection, _ := lenient[statusProjection](raw)
	now, isKnown := doingOf(projection)
	if !isKnown {
		return now, known, errUnclear
	}
	return now, known, nil
}

// member returns a thread that is connected now.
func (r *runner) member(id string) (*member, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if m := r.members[id]; m != nil {
		return m, nil
	}
	return nil, errNotConnected
}

// lockHanding keeps messages from the agent until the caller unlocks it.
func (m *member) lockHanding(ctx context.Context) error {
	soon, cancel := context.WithTimeout(ctx, actWithin/2)
	defer cancel()
	if !until(soon, m.handing.TryLock) {
		return errOnItsWay
	}
	return nil
}

func sentence(words string) string { return strings.ToUpper(words[:1]) + words[1:] + "." }

// mustAsk puts a question to the operator, unless it is the one that he said yes to. A yes is good for just what the
// question was about, also for what its text leaves out: ids name all of that.
func mustAsk(request ipc.T3Request, answer *ipc.T3Answer, text string, ids ...string) bool {
	asked := strings.Join(append([]string{text}, ids...), "\n")
	if request.Agreed == asked {
		return false
	}
	answer.Text, answer.IsQuestion, answer.Asked = text, true, asked
	return true
}

// restart ends a thread's agent, so that the next message starts another, which has today's tools and settings. T3 would
// cut off what is at work, so that is asked about first.
func (r *runner) restart(ctx context.Context, request ipc.T3Request, answer *ipc.T3Answer) error {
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
		return errIsArchived
	case slices.ContainsFunc(now.sessions, func(session statusSession) bool { return session.isAlive() && session.isShared() }):
		return errIsShared
	}
	words, cuts := now.words(), " A restart cuts that off."
	if words == "" && m.isTrying() {
		words = "a message is about to go in"
	}
	if now.turn == "" && len(now.work) == 0 { // it only begins later
		cuts = " A restart can cut that off."
	}
	if words != "" && mustAsk(request, answer, sentence(words)+cuts, now.ids...) {
		return nil
	}
	_ = m.change(m.dropTimeoutCont)
	answer.Text = restartedText
	return m.endSessions(ctx, m.id, now.sessions, "C3's operator restarts the agent.")
}

// isTrying says whether T3 may or may not have a message.
func (m *member) isTrying() (isSo bool) {
	m.locked(func() { isSo = slices.ContainsFunc(m.Chats, func(chat *chatState) bool { return chat.Trying != nil }) })
	return isSo
}

// letGoOf gives up one chat of a thread. With the last one goes the agent, if it is idle: a terminal can go on with the
// conversation then, which Codex refuses while T3 has it. What is at work goes on in T3, but nobody hears of it here,
// so that is asked about first.
func (r *runner) letGoOf(ctx context.Context, request ipc.T3Request, answer *ipc.T3Answer) error {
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
	others := func() (count int, isIts bool) {
		m.locked(func() { count, isIts = len(m.Chats), m.chatAt(request.Chat) != nil })
		if isIts {
			count--
		}
		return count, isIts
	}
	if _, isIts := others(); !isIts {
		return errNotConnected
	}
	now, known, err := m.lookAtWork(ctx, m.id)
	goesOn := ""
	switch {
	case errors.Is(err, t3.ErrDown):
		goesOn = "T3 doesn't answer, so C3 can't tell what is at work"
	case err != nil:
		goesOn = "C3 can't tell what is at work"
	case !now.isArchived && now.words() != "":
		goesOn = now.words()
	default:
		soon, cancel := context.WithTimeout(ctx, actWithin/3)
		defer cancel()
		if !until(soon, func() bool { return m.isQuiet(now.runs) }) {
			goesOn = "an answer is still on its way to the chat"
		}
	}
	if goesOn != "" {
		if mustAsk(request, answer, sentence(goesOn)+" If you let go now, that goes on in T3, and the chat hears nothing of it.", now.ids...) {
			return nil
		}
	} else if count, _ := others(); count == 0 { // one may have come since
		if err := m.endSessions(ctx, m.id, now.sessions, "C3's operator let go of the thread's last chat."); err != nil {
			return err
		}
	}
	if result := m.session.Detach(context.WithoutCancel(ctx), m.conn, m.protocol, request.Chat, nil); result.IsError {
		return errors.New(resultText(result))
	}
	answer.Text = letGoText
	count, _ := others()
	switch command := known.resume(); {
	case count == 1: // a group reads this, so no names
		answer.Text += " Its other chat stays with it."
	case count > 1:
		answer.Text += fmt.Sprintf(" Its %d other chats stay with it.", count)
	case goesOn != "":
		answer.Text += " Its agent goes on there."
	case command != "":
		answer.Text += "\nOr go on in a terminal: `" + command + "`"
		if folder := (served{m}).Folder(); folder != "" {
			answer.Text += " in " + filepath.Base(folder)
		}
		answer.Text += "."
	}
	return nil
}
