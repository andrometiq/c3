package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/sessionrecord"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	recordQuietFor = 2 * time.Minute // one that changed since may still be open somewhere
	sessionThreads = 3               // T3 never gives the id of a deleted thread again, so C3 has more than one for a session
)

var (
	errNoRecord  = errors.New("C3 can't find this session's record, so nothing was done.")
	errNoImport  = errors.New("This T3 can't take in a single session. Its own import takes all of a project's.")
	errAtWork    = errors.New("T3 is at work in this conversation, or C3 can't tell.")
	errOldAtWork = errors.New("T3 is still at work in this conversation, maybe without what the terminal did. Stop it there, then send /t3 again.")
	errAllUsed   = errors.New("this session's threads in T3 went on with other conversations")
	errArchived  = errors.New("This session is in T3 already, but archived. /t3 brings it back: Continue a thread, then Archived.")
)

// keptSession is a terminal session as its agent's record has it, and the agent of T3's that can read that record.
type keptSession struct {
	id, folder, title, model string
	home, path               string // where the record is
	agent                    provider
	changed                  time.Time
}

// importSession has a thread go on with a terminal session, and returns it with what the operator has to know. It asks
// first if the session was used a moment ago.
func (r *runner) importSession(ctx context.Context, request ipc.T3Request) (thread, said string, isRecent bool, err error) {
	r.importing.Lock()
	defer r.importing.Unlock()
	if request.Session == nil {
		return "", "", false, errors.New("the broker didn't say which session")
	}
	session, err := r.keptSession(ctx, *request.Session)
	if err != nil {
		return "", "", false, err
	}
	if !request.IsSure && time.Since(session.changed) < recordQuietFor {
		return "", "", true, nil
	}
	if info, err := os.Stat(session.folder); err != nil || !info.IsDir() {
		return "", "", false, errors.New("The session's folder is gone, so T3 can't go on there.")
	}
	thread, err = r.threadOf(ctx, request.Session.Agent, session, request.ID)
	kind := t3.SessionAgents[request.Session.Agent]
	resume, where := kind.Resume+" "+session.id, filepath.Base(session.folder)
	if said = fmt.Sprintf("Use it in one place at a time. Back to a terminal: %s in %s.", resume, where); kind.GetsCopy {
		said = fmt.Sprintf("T3 works on a copy. In a terminal, %s in %s goes on without what happens here.", resume, where)
		if err == nil && !r.hasAllOf(session) {
			said += "\nThe terminal has gone on since T3 got its copy. T3 doesn't know what happened there."
		}
	}
	return thread, said, false, err
}

// providerConfig is what C3 reads from T3's settings to find an agent's session records.
type providerConfig struct {
	Providers     []provider
	HomeDirectory string
	Settings      struct {
		ProviderInstances map[string]struct { // the rest of T3's settings stays where it is
			Config      struct{ HomePath string }
			Environment []struct{ Name string }
		}
	}
}

func (c providerConfig) homeOf(kind t3.SessionAgent, instance string) string {
	settings := c.Settings.ProviderInstances[instance]
	home := cmp.Or(strings.TrimSpace(settings.Config.HomePath), "~/"+kind.HomeFolder) // not by C3's own variables: T3 has others
	if rest, isBelow := strings.CutPrefix(home, "~"); isBelow && c.HomeDirectory != "" && (rest == "" || rest[0] == '/') {
		home = filepath.Join(c.HomeDirectory, rest)
	}
	movesHome := func(variable struct{ Name string }) bool {
		return variable.Name == kind.HomeVariable || variable.Name == "HOME"
	}
	if !filepath.IsAbs(home) || slices.ContainsFunc(settings.Environment, movesHome) { // C3 can't tell where that is
		return ""
	}
	return home
}

// keptSession finds a session's record in the home of one of T3's agents. T3 takes any id, and begins an empty
// conversation without a word if its agent doesn't know it.
func (r *runner) keptSession(ctx context.Context, wanted ipc.T3Session) (keptSession, error) {
	kind, isKnown := t3.SessionAgents[wanted.Agent]
	if !isKnown {
		return keptSession{}, errors.New("C3 can't bring sessions of this agent into T3")
	}
	var config providerConfig
	if err := r.server.Call(ctx, "server.getConfig", map[string]any{}, &config); err != nil {
		return keptSession{}, err
	}
	err := fmt.Errorf("T3 can't start %s now. Look at its settings in T3.", agentNames[kind.Driver])
	for _, agent := range config.Providers {
		if agent.Driver != kind.Driver || !agent.isReady() || len(agent.Models) == 0 {
			continue
		}
		err = errNoRecord
		home := config.homeOf(kind, agent.InstanceID)
		if home == "" {
			continue
		}
		path, changed, reading := sessionrecord.Find(wanted.Agent, home, wanted.ID)
		if path == "" {
			continue
		}
		folder := folderOf(wanted, path, reading.Folder)
		if folder == "" {
			return keptSession{}, errors.New("C3 can't tell in which folder this session was, so nothing was done.")
		}
		return keptSession{wanted.ID, folder, reading.Title, reading.Model, home, path, agent, changed}, nil
	}
	return keptSession{}, err
}

// earlierNote tells a new agent where to read the conversation of a session that C3 brought in from a terminal.
// For Antigravity T3's copy comes first, because it also has what was said in T3.
func (m *member) earlierNote(ctx context.Context, driver string) string {
	rest, ok := strings.CutPrefix(m.id, ipc.T3SessionThread)
	agent, tail, hasID := strings.Cut(rest, ":")
	id, suffix, hasSuffix := strings.Cut(tail, ":")
	kind, isKnown := t3.SessionAgents[agent]
	if !ok || !hasID || !isKnown || id == "" || hasSuffix && (suffix == "" || strings.Trim(suffix, "0123456789") != "") ||
		driver == "" || driver == unlisted || driver == kind.Driver {
		return ""
	}
	var config providerConfig
	if err := m.server.Call(ctx, "server.getConfig", map[string]any{}, &config); err != nil {
		return ""
	}
	var copies, terminals []string
	hasProvider := false
	for _, p := range config.Providers {
		if p.Driver != kind.Driver {
			continue
		}
		hasProvider = true
		if kind.GetsCopy && m.home != "" {
			copies = append(copies, m.homeOfCopies(p.InstanceID))
		}
		if home := config.homeOf(kind, p.InstanceID); home != "" {
			terminals = append(terminals, home)
		}
	}
	if !hasProvider && config.HomeDirectory != "" {
		terminals = append(terminals, filepath.Join(config.HomeDirectory, kind.HomeFolder))
	}
	for _, home := range append(copies, terminals...) {
		if path, _, _ := sessionrecord.Find(agent, home, id); path != "" {
			name, article := cmp.Or(agentNames[kind.Driver], agent), "a"
			if strings.ContainsAny(name[:1], "AEIOUaeiou") {
				article = "an"
			}
			return fmt.Sprintf("This thread went on from %s %s session, and T3 couldn't pass on what was said there. Its record is at %s (JSON lines). Read it before answering about earlier work, its end first if it is long.", article, name, path)
		}
	}
	return ""
}

// folderOf is the folder in which the agent finds the session again. The broker may know the topic's folder below it
// instead, and the last one in the record can be another that the agent went to. Claude Code keeps the record under the
// name of the right one.
func folderOf(session ipc.T3Session, path, recorded string) string {
	known := filepath.Clean(session.Folder)
	for _, folder := range []string{recorded, known, filepath.Dir(known)} {
		if filepath.IsAbs(folder) && (session.Agent != "claude" || claudesName(folder) == filepath.Base(filepath.Dir(path))) {
			return filepath.Clean(folder)
		}
	}
	return ""
}

// claudesName is how Claude Code names its folder for the sessions of a folder.
func claudesName(folder string) string {
	name := utf16.Encode([]rune(folder)) // it counts as JavaScript does
	for i, c := range name {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9') {
			name[i] = '-'
		}
	}
	return string(utf16.Decode(name))
}

// threadsOf are the ids that C3 gives to the threads of a session.
func threadsOf(session ipc.T3Session) []string {
	name := ipc.T3SessionThread + session.Agent + ":" + session.ID
	ids := []string{name}
	for n := 2; n <= sessionThreads; n++ {
		ids = append(ids, fmt.Sprintf("%s:%d", name, n))
	}
	return ids
}

// threadOf returns the thread that goes on with a session: the one that T3 or C3 made of it before, or a new one.
func (r *runner) threadOf(ctx context.Context, agent string, session keptSession, request string) (string, error) {
	wanted := ipc.T3Session{Agent: agent, ID: session.id}
	own := threadsOf(wanted)
	if len(own[len(own)-1]) > longestID {
		return "", errLongID
	}
	ids := append([]string{"import:" + session.agent.InstanceID + ":" + session.id}, own...)
	others := []string{r.store.leftBy(wanted)}
	its, _ := r.membersIn(ctx, wanted)
	for _, m := range its { // one that T3 began itself, or that came to it by /new
		others = append(others, m.id)
	}
	for _, id := range others {
		if id != "" && !slices.Contains(ids, id) {
			ids = append([]string{id}, ids...)
		}
	}
	var free []string
	var hasArchived bool
	for _, id := range ids {
		isThere, isIts, isArchived, err := r.lookAt(ctx, id, wanted)
		switch {
		case err != nil:
			return "", err
		case isIts && isArchived: // another may be there too
			hasArchived = true
		case isIts:
			if err := r.refresh(ctx, id); err != nil {
				return "", err
			}
			return id, r.dropNew(id)
		case !isThere && slices.Contains(own, id): // T3's own import has the others
			free = append(free, id)
		}
	}
	if hasArchived {
		return "", errArchived
	}
	if _, off := r.server.Offers(); off[t3.Sessions] != "" {
		return "", errNoImport
	}
	if len(free) == 0 {
		return "", errAllUsed
	}
	shell, _, err := r.listed(ctx)
	if err != nil {
		return "", err
	}
	project := projectOf(shell, session.folder)
	model := session.modelIn(project, shell.Threads)
	undo := func() {}
	if t3.SessionAgents[agent].GetsCopy {
		if undo, err = r.copyForT3(ctx, session); err != nil {
			return "", err
		}
	}
	if project.ID, err = r.orNewProject(ctx, project, session.folder, request); err != nil {
		undo()
		return "", err
	}
	for n, id := range free {
		kind := t3.SessionAgents[agent].Driver
		err = r.server.Call(ctx, "orchestration.dispatchCommand", map[string]any{"type": "thread.create", "commandId": fmt.Sprintf("c3:cmd:session:%s:%d", request, n+1),
			"threadId": id, "projectId": project.ID, "title": session.name(), "modelSelection": t3.Model{InstanceID: session.agent.InstanceID, Model: model},
			"runtimeMode": lowFor(kind), "interactionMode": "default", "branch": nil, "worktreePath": nil,
			"createdBy": "user", "creationSource": "mcp",
			"importedNativeThread": map[string]any{"ref": map[string]string{"driver": kind, "nativeId": session.id, "strength": "strong"}}}, nil)
		var refused *t3.CallError
		if errors.As(err, &refused) { // such as for the id of a deleted thread
			err = errors.New("T3 refused it: " + refused.Reason)
			continue
		}
		if errors.Is(err, t3.ErrDown) { // nothing was sent; any other lost answer may have made the thread
			undo()
		}
		if err != nil {
			return "", err
		}
		_, isIts, _, err := r.lookAt(ctx, id, wanted)
		if err == nil && !isIts { // T3 left the session out without a word, and the thread would begin empty
			_ = r.server.Call(ctx, "orchestration.dispatchCommand", map[string]any{"type": "thread.delete", "commandId": "c3:cmd:session:" + request + ":delete", "threadId": id, "onlyIfUnused": true}, nil)
			r.server.TurnOff(t3.Sessions, "importedNativeThread")
			undo()
			err = errNoImport
		}
		if err != nil {
			return "", err
		}
		return id, nil
	}
	undo()
	return "", err
}

// refresh has T3 end its agents in a thread whose conversation a terminal has had: one that was alive before would answer
// without what the terminal did. The next message starts another.
func (r *runner) refresh(ctx context.Context, id string) error {
	sessions := r.store.leftIn(id)
	if len(sessions) == 0 {
		return nil
	}
	r.mu.Lock()
	m := r.members[id]
	r.mu.Unlock()
	if m != nil { // a message on its way in would go to the agent that ends
		waiting, cancel := context.WithTimeout(ctx, releaseWithin)
		defer cancel()
		if !until(waiting, m.handing.TryLock) {
			return errOldAtWork
		}
		defer m.handing.Unlock()
	}
	for _, session := range sessions {
		_, err := r.endAgents(ctx, id, session, func([]statusRun) bool { return true })
		if errors.Is(err, errAtWork) {
			return errOldAtWork
		}
		if err != nil {
			return fmt.Errorf("C3 couldn't end T3's agent in this conversation, which may lack what the terminal did: %w", err)
		}
	}
	return nil
}

// dropNew forgets a /new that no message followed: whoever takes the session in wants its memory.
func (r *runner) dropNew(id string) error {
	r.store.Lock()
	defer r.store.Unlock()
	state := r.store.threads[id]
	if state == nil {
		return nil
	}
	isFresh := state.IsFresh
	state.IsFresh = false
	for _, chat := range slices.Concat(state.Chats, state.Past) { // T3 may lack that one, and then it goes in again
		if chat.Trying != nil && chat.Trying.IsFresh {
			chat.Trying.IsFresh, isFresh = false, true
		}
	}
	if !isFresh {
		return nil
	}
	return r.store.save()
}

// lookAt says of a thread whether T3 has it, and whether a message to it goes to that session. After /new, or with
// another agent, it doesn't.
func (r *runner) lookAt(ctx context.Context, id string, session ipc.T3Session) (isThere, isIts, isArchived bool, err error) {
	known, err := r.look(ctx, id)
	var refused *t3.CallError
	if errors.As(err, &refused) && refused.HasNoThread || err == nil && known.Thread.DeletedAt != "" {
		return false, false, false, nil
	}
	return err == nil, known.goesOnWith(session), known.Thread.ArchivedAt != "", err
}

// knownThread is what T3 says of a thread's conversations.
type knownThread struct {
	Thread          struct{ ArchivedAt, DeletedAt, ActiveProviderThreadID string }
	ProviderThreads []t3.ProviderThread
}

func (r *runner) look(ctx context.Context, id string) (known knownThread, err error) {
	err = r.server.Call(ctx, "orchestration.getThreadProjection", map[string]any{"threadId": id, "fields": []string{"providerThreads"}}, &known)
	return known, err
}

func (k knownThread) goesOnWith(session ipc.T3Session) (isIts bool) {
	active := k.active()
	for _, one := range k.ProviderThreads {
		isIts = isIts || one.ID == active && one.Driver == t3.SessionAgents[session.Agent].Driver && one.NativeThreadRef.NativeID == session.ID
	}
	return isIts
}

// active is the id of the conversation that the next message goes to, if T3 tells.
func (k knownThread) active() string {
	if k.Thread.ActiveProviderThreadID == "" && len(k.ProviderThreads) == 1 { // before the first turn
		return k.ProviderThreads[0].ID
	}
	return k.Thread.ActiveProviderThreadID
}

// resume is the command with which a terminal goes on with the thread's conversation, or nothing if C3 knows none.
func (k knownThread) resume() string {
	active := k.active()
	for _, one := range k.ProviderThreads {
		for _, agent := range t3.SessionAgents { // a copy is only in T3
			if one.ID == active && one.Driver == agent.Driver && !agent.GetsCopy && one.NativeThreadRef.NativeID != "" {
				return agent.Resume + " " + one.NativeThreadRef.NativeID
			}
		}
	}
	return ""
}

// membersIn are the connected threads that go on with a session, by T3's last word on each. T3 is asked again only
// about one whose news C3 doesn't get now, or that had several conversations: the news don't say which is the one now.
// unknown are those of which it doesn't tell.
func (r *runner) membersIn(ctx context.Context, session ipc.T3Session) (its, unknown []*member) {
	r.mu.Lock()
	members := slices.Collect(maps.Values(r.members))
	r.mu.Unlock()
	for _, m := range members {
		var known knownThread
		var isCurrent bool
		m.locked(func() {
			known.ProviderThreads = slices.Collect(maps.Values(m.agents))
			isCurrent = m.isKnown && m.isCurrent && len(m.agents) < 2 && m.view.thread.DeletedAt == ""
		})
		isIts, err := known.goesOnWith(session), error(nil)
		if !isCurrent {
			var now bool
			if _, now, _, err = r.lookAt(ctx, m.id, session); err == nil {
				isIts = now
			}
		}
		if isIts {
			its = append(its, m)
		} else if err != nil {
			unknown = append(unknown, m)
		}
	}
	return its, unknown
}

// threadWith returns a thread that goes on with a session already, if T3 tells. It is for the card; threadOf looks again.
func (r *runner) threadWith(ctx context.Context, session ipc.T3Session) string {
	ctx, cancel := context.WithTimeout(ctx, threadWithin)
	defer cancel()
	if its, _ := r.membersIn(ctx, session); len(its) > 0 {
		return its[0].id
	}
	ids := threadsOf(session)
	if left := r.store.leftBy(session); left != "" {
		ids = append(ids, left)
	}
	shell, _ := r.server.Shell()
	for _, thread := range shell.Threads { // T3's own import
		if strings.HasPrefix(thread.ID, "import:") && strings.HasSuffix(thread.ID, ":"+session.ID) {
			ids = append(ids, thread.ID)
		}
	}
	for _, id := range ids {
		if _, isIts, _, _ := r.lookAt(ctx, id, session); isIts {
			return id
		}
	}
	return ""
}

// withEffort is the end of a model's name in Antigravity's record. T3 names the model without it.
var withEffort = regexp.MustCompile(`-(low|medium|high|xhigh)$`)

// modelIn is the session's own model if T3 offers it, else the one that a new thread would get there from this agent.
func (s keptSession) modelIn(project t3.Project, threads []t3.ThreadShell) string {
	for _, own := range []string{s.model, withEffort.ReplaceAllString(s.model, "")} {
		if slices.ContainsFunc(s.agent.Models, func(model model) bool { return model.Slug == own }) {
			return own
		}
	}
	if usual := project.DefaultModelSelection; usual != nil && usual.InstanceID == s.agent.InstanceID {
		return usual.Model
	}
	for _, thread := range threads {
		if thread.ModelSelection.InstanceID == s.agent.InstanceID {
			return thread.ModelSelection.Model
		}
	}
	return s.agent.Models[0].Slug
}

func (s keptSession) name() string {
	title := []rune(strings.Join(strings.Fields(s.title), " "))
	return cmp.Or(string(title[:min(len(title), 100)]), unnamed)
}

// threadWithin is how long the card waits to hear which thread has a session; it can do without.
var threadWithin = 3 * time.Second

// releaseWithin ends before the broker stops waiting: after that the chat has to stay.
var releaseWithin = 4 * time.Second

// refuseOpen says no to a thread that goes on with a conversation that is open in a terminal.
func (r *runner) refuseOpen(ctx context.Context, request ipc.T3Request) error {
	if len(request.Open) == 0 {
		return nil
	}
	known, _ := r.look(ctx, request.ThreadID) // without an answer the attach fails too, or warnOfTerminal looks again
	if slices.ContainsFunc(request.Open, known.goesOnWith) {
		return errors.New("this conversation is open in a terminal. Close it there, then send /t3 again.")
	}
	return nil
}

// warnOfTerminal tells one of the chats once if their conversation is one that a terminal has open too: after a restart, or
// while the thread was connected, the broker can meet the terminal first. It waits for a T3 that doesn't answer, and for a while
// for one that refuses.
func (m *member) warnOfTerminal(open []ipc.T3Session) {
	refusals := 0
	for isOld := false; m.ctx.Err() == nil && refusals < 30; m.rest(10 * m.delay) {
		known, err := m.look(m.ctx, m.id)
		var refused *t3.CallError
		if errors.As(err, &refused) {
			if refused.HasNoThread {
				return
			}
			refusals++
		}
		if err != nil {
			isOld = true
			continue
		}
		at := slices.IndexFunc(open, known.goesOnWith)
		if at < 0 {
			return
		}
		m.leave(open[at])
		if isOld { // the terminal may be closed by now; the answer to this names those that are open, and comes here again
			_ = m.claim()
			return
		}
		_ = m.change(func() {
			if len(m.Chats) > 0 { // one word is enough, in Telegram if it is there
				m.tell(m.Chats[0], "terminal", open[at].ID, "⚠️ This conversation is open in a terminal too. Close it there: two programs at once would split it.")
			}
		})
		return
	}
}

// release has T3 let go of a conversation that somebody opened in a terminal, in each thread that goes on with it and
// has a chat. That is by the broker's word: a member hears of its chat a moment later. ThreadID has lost one to that
// terminal already, and doesn't know it yet.
func (r *runner) release(ctx context.Context, request ipc.T3Request, answer *ipc.T3Answer) error {
	if request.Session == nil {
		return errors.New("the broker didn't say which session")
	}
	ctx, cancel := context.WithTimeout(ctx, releaseWithin)
	defer cancel()
	isLost := func(m *member) bool { return m.id == request.ThreadID }
	var its, unknown []*member
	soon, stop := context.WithTimeout(ctx, releaseWithin/2) // the others need time too
	defer stop()
	until(soon, func() bool { // C3 may have just started, and T3 may be about to answer
		r.mu.Lock()
		hasAll := !slices.ContainsFunc(request.Threads, func(id string) bool { return r.members[id] == nil })
		r.mu.Unlock()
		its, unknown = r.membersIn(ctx, *request.Session)
		return hasAll && !slices.ContainsFunc(unknown, isLost)
	})
	for _, m := range its {
		if !slices.Contains(request.Threads, m.id) {
			continue
		}
		isIts, err := m.letGo(ctx, *request.Session, isLost(m))
		switch {
		case errors.Is(err, errAtWork):
			answer.Busy = append(answer.Busy, m.id)
		case errors.Is(err, t3.ErrDown), errors.Is(err, t3.ErrLost), errors.Is(err, context.DeadlineExceeded):
			answer.Unasked = append(answer.Unasked, m.id)
		case err != nil:
			log.Printf("t3: thread %s doesn't let go, though a terminal has the conversation: %v", m.id, err)
			answer.Refused = append(answer.Refused, m.id)
		case isIts:
			answer.Freed = append(answer.Freed, m.id)
		}
	}
	for _, m := range unknown {
		switch {
		case !isLost(m):
			_ = m.change(func() { // it was opened anew
				for _, chat := range m.Chats {
					m.untell(chat, "terminal")
				}
			})
			r.working.Go(func() { m.warnOfTerminal([]ipc.T3Session{*request.Session}) })
		default:
			answer.Unasked = append(answer.Unasked, m.id)
		}
	}
	return nil
}

// leave notes that a terminal has had the thread's conversation.
func (m *member) leave(session ipc.T3Session) {
	m.locked(func() {
		if err := m.store.leave(session, m.id); err != nil {
			m.fail(err)
		}
	})
}

// isQuiet says whether the chats have all that the thread had to say, up to the runs that T3 names, and T3 all that the
// chats said. T3's news come a little later than its answers.
func (m *member) isQuiet(runs []statusRun) (isSo bool) {
	m.locked(func() {
		isSo = m.isCurrent && len(m.Open) == 0 && allOf(m.Chats, func(chat *chatState) bool { return chat.Trying == nil && len(chat.Outbox) == 0 })
		for i, run := range runs {
			heard, isHeard := m.runs[run.ID]
			isSo = isSo && (heard.Status == run.Status || !isHeard && i < len(runs)-1) // T3 may leave old ones out of its news
		}
	})
	return isSo
}

// letGo ends the agent, so that T3 has no process in the conversation, and gives all chats up. It does neither while
// anything in the thread is at work or on its way to one of them, or if the thread goes on with another conversation now.
func (m *member) letGo(ctx context.Context, session ipc.T3Session, isLost bool) (isIts bool, err error) {
	known, err := m.look(ctx, m.id)
	if err != nil {
		return true, err
	}
	if known.goesOnWith(session) {
		m.leave(session)
	} else if len(known.ProviderThreads) > 0 {
		return false, nil
	}
	if !until(ctx, m.handing.TryLock) { // a message is on its way in
		return true, errAtWork
	}
	defer m.handing.Unlock()
	isLoose := func() (isSo bool) { m.locked(func() { isSo = len(m.Chats) == 0 }); return isSo }
	if !isLost && !until(ctx, func() bool { return len(m.places()) > 0 || isLoose() }) { // the broker's answer is on its way
		return true, errAtWork
	}
	if !isLost && isLoose() { // it let go for another terminal just now
		return false, nil
	}
	if isIts, err := m.endAgents(ctx, m.id, session, m.isQuiet); !isIts || err != nil {
		return isIts, err
	}
	// All at once: the thread may not know yet which chats the broker holds for it, and of one that it lost, the broker
	// releases nothing.
	if err := m.conn.WriteJSON(ipc.ReleaseReq{Op: ipc.OpRelease}); err != nil {
		return true, err
	}
	end, _ := ctx.Deadline()
	m.session.PeekPendingCount(m.conn, time.Until(end)) // once this is answered, the release was read
	m.setRoute(nil, nil)
	if time.Now().After(end) { // a late one comes all the same, but not for a chat that the thread got meanwhile
		return true, m.askWhichChats()
	}
	return true, nil
}

// until waits for something as long as ctx allows.
func until(ctx context.Context, holds func() bool) bool {
	for !holds() {
		if ctx.Err() != nil {
			return false
		}
		time.Sleep(20 * time.Millisecond)
	}
	return true
}

// endAgents has T3 end its agents in a thread, so that no process is in the conversation. It doesn't while anything
// there is at work, or if the thread goes on with another conversation now. The caller keeps messages from coming in.
func (r *runner) endAgents(ctx context.Context, id string, session ipc.T3Session, isQuiet func([]statusRun) bool) (isIts bool, err error) {
	var raw json.RawMessage
	if err := r.server.Call(ctx, "orchestration.getThreadProjection", map[string]any{"threadId": id,
		"fields": []string{"runs", "subagents", "runtimeRequests", "providerThreads", "providerSessions"}}, &raw); err != nil {
		return true, err
	}
	if known, _ := lenient[knownThread](raw); len(known.ProviderThreads) > 0 && !known.goesOnWith(session) {
		return false, nil
	}
	projection, _ := lenient[statusProjection](raw)
	now, isKnown := doingOf(projection)
	if !now.isArchived && (!isKnown || now.words() != "") { // T3 has ended the agent of an archived one, but what waited there still looks as if it did
		return true, errAtWork
	}
	if !isQuiet(now.runs) {
		if !until(ctx, func() bool { return isQuiet(now.runs) }) {
			return true, errAtWork
		}
		return r.endAgents(ctx, id, session, isQuiet) // something may have begun meanwhile
	}
	return true, r.endSessions(ctx, id, now.sessions, "The conversation was opened in a terminal.")
}

// endSessions has T3 end the agents of a thread. T3 looks at nothing first, so the caller does, and lets no message in meanwhile.
func (r *runner) endSessions(ctx context.Context, thread string, sessions []statusSession, reason string) error {
	for _, session := range sessions {
		if !session.isAlive() {
			continue
		}
		if err := r.give(ctx, map[string]any{"type": "provider-session.detach", "commandId": "c3:cmd:" + rand.Text(), "threadId": thread,
			"providerSessionId": session.ID, "reason": reason}); err != nil {
			return err
		}
	}
	return nil
}
