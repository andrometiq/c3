package main

import (
	"cmp"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/t3"
)

const (
	messagePrefix  = "c3:msg:"            // of the ids C3 gives its messages in T3
	guestMark      = "guest:"             // follows it when a guest wrote one of them
	pageMark       = "page:"              // or when the script of a board's page sent it
	answerPrefix   = "async-answer:"      // T3's, of an answer that came after a restart
	feedbackPrefix = "approval-feedback:" // T3's, of what was said with a decline, at T3 or by C3
	compact        = "/compact"

	retryPatience  = 2 * time.Minute // how long T3 may try to reach the model before the chat is told
	resumePatience = time.Minute     // and take to go on with a run that its restart cut off
	reasonPatience = 5 * time.Second // and take to show why it holds a message back
)

// view is a thread as T3 last told it.
type view struct {
	thread   t3.Thread
	runs     map[string]t3.Run
	messages map[string]t3.Message
	requests map[string]t3.Request
	items    map[string]t3.TurnItem
	agents   map[string]t3.ProviderThread
	fromChat map[string][]string // the chat messages that went into each run
	hasOther map[string]bool     // the runs that one went into which isn't the owner's own
	removed  map[string]bool     // those that left T3's queue without a turn of their own
}

func newView() view {
	return view{runs: map[string]t3.Run{}, messages: map[string]t3.Message{}, requests: map[string]t3.Request{},
		items: map[string]t3.TurnItem{}, agents: map[string]t3.ProviderThread{}, fromChat: map[string][]string{}, hasOther: map[string]bool{}, removed: map[string]bool{}}
}

func (v *view) put(record any) {
	switch r := record.(type) {
	case *t3.Thread:
		v.thread = *r
	case *t3.Run:
		if v.runs[r.ID].Status == "queued" && r.Status == "cancelled" {
			v.removed[r.ID] = true
		}
		v.runs[r.ID] = *r
	case *t3.Message:
		v.messages[r.ID] = *r
		if strings.HasPrefix(r.ID, messagePrefix) {
			v.fromChat[r.RunID] = append(v.fromChat[r.RunID], r.ID)
		}
		if !isOwnID(r.ID) {
			v.hasOther[r.RunID] = true
		}
	case *t3.Request:
		v.requests[r.ID] = *r
	case *t3.TurnItem:
		v.items[r.ID] = *r
	case *t3.ProviderThread:
		v.agents[r.ID] = *r
	}
}

// turn says who a run answers.
type turn int

const (
	deskTurn  turn = iota // the person at T3, or nobody
	chatTurn              // the chat
	mixedTurn             // background work of a desk turn and of a chat turn together
)

// conversation follows one thread and decides what goes to its chats. It does no input or output but to
// look at the files of images.
type conversation struct {
	view
	*threadState
	id         string               // the thread's
	isMuted    bool                 // T3 leaves out what C3 needs to tell whose turn it is
	startedBy  map[string][]string  // as in Open and Ended, but kept for all
	retrying   map[string]time.Time // since when T3 has been trying to reach the model, by run
	cutOff     map[string]time.Time // since when a run has been cancelled
	isChanged  bool                 // the state must be saved
	isCurrent  bool                 // T3 tells about the thread as it happens
	stopped    string               // the run that a chat stopped last
	stopper    *chatState           // and that chat
	isStopping bool                 // and T3 hasn't answered yet
	stops      int                  // how often it stopped one
	queued     string               // the last message that was to have a turn of its own, until T3 shows it
	unseen     []string             // the messages that T3 took and hasn't shown yet
	grantSeq   uint64               // monotonic counter incremented on every live session grant (prevents rollback clobbering another grant)
	wasLost    bool                 // T3 went away since the last run began
	anewWait   time.Duration        // how long a rollback can explain Anew; 0 means reasonPatience
	limits     []window             // of the agent's account, as they were when a turn last ran into one

	threadWords    int        // how often T3 has told of the thread itself, with its mode
	canAskOwner    bool       // this broker lets nobody but the owner answer the owner's question
	hasAskedBroker bool       // whether it does, for a question from before
	knownProviders []provider // T3's agents as last seen, for naming the model of a run
	isSwitching    bool       // C3 is setting the model now
	folderStale    bool       // thread folder changed in T3, and refreshing Folder failed
}

func newConversation(state *threadState) *conversation {
	startedBy := maps.Clone(state.Open)
	for _, ended := range state.Ended {
		if len(ended) > 0 {
			startedBy[ended[0]] = ended[1:]
		}
	}
	return &conversation{view: newView(), threadState: state, startedBy: startedBy, retrying: map[string]time.Time{}, cutOff: map[string]time.Time{}}
}

// unknownRun stands for one that C3 can't tell. Anybody's words may be behind it.
const unknownRun = "?"

// work is a background task or a subagent, with the run that started it.
type work struct{ Kind, Run string }

// pending is the work still going on. After a restart the view already has what became of the tasks later, so it doesn't
// count here. With the ordinal of a run to begin, it has those subagents too whose end can begin that: they ended after
// their own run, and since the last run but one began, as T3 can begin one for something else first.
func (c *conversation) pending(next int64) (all []work) {
	for _, tasks := range c.TasksOf {
		for _, task := range tasks {
			all = append(all, work{task.Kind, cmp.Or(task.RunID, c.items[task.ItemID].RunID)})
		}
	}
	before := func(ordinal int64) t3.Run {
		return c.runs[c.latest(func(run t3.Run) bool { return run.Ordinal < ordinal && run.StartedAt != "" })]
	}
	since := at(before(before(next).Ordinal).StartedAt)
	for _, item := range c.items {
		run := c.runs[item.RunID]
		if item.Type != "subagent" || next > 0 && run.Ordinal >= next {
			continue
		}
		ended := at(item.CompletedAt)
		canWake := next > 0 && (ended.IsZero() || !ended.Before(since) && !ended.Before(at(run.CompletedAt)))
		if canWake || slices.Contains([]string{"pending", "running", "waiting"}, item.Status) {
			all = append(all, work{"subagent", item.RunID})
		}
	}
	return all
}

// taskRuns are the runs that started what is pending.
func (c *conversation) taskRuns(next int64) []string {
	return runsOf(c.pending(next), func(work) bool { return true })
}

func runsOf(all []work, isMeant func(work) bool) []string {
	runs := []string{}
	for _, one := range all {
		if one.Run != "" && isMeant(one) && !slices.Contains(runs, one.Run) {
			runs = append(runs, one.Run)
		}
	}
	return runs
}

// starters are the runs whose pending work can have begun a run, by what T3's message says it is about.
func starters(about t3.Notification, all []work) []string {
	kind := cmp.Or(about.Source.Work, strings.TrimPrefix(about.Source.Kind, "background_"))
	return runsOf(all, func(one work) bool {
		switch kind {
		case "": // another agent wrote
			return false
		case "command", "monitor": // T3 can name one for the other
			return one.Kind != "subagent" && about.Source.PullRequest == nil
		case "subagent": // T3 can name one that the agent knew of when a monitor has news
			return one.Kind == "monitor" || one.Kind == kind && about.Source.ChildThreadID == ""
		}
		return true
	})
}

// noteStarters settles, once T3 has shown the message, whose work began a run. If that names a subagent, it is the run that
// had it work, unless another has it go on by now: after a restart the view can be ahead.
func (c *conversation) noteStarters(run t3.Run) {
	message := c.messages[run.UserMessageID]
	if message.ID == "" {
		return
	}
	runs := starters(message.Notification, c.pending(run.Ordinal))
	if child := message.Notification.Source.ChildThreadID; child != "" {
		by := unknownRun
		for _, item := range c.items {
			if item.Type == "subagent" && item.ChildThreadID == child && at(item.StartedAt).Before(at(run.RequestedAt)) {
				by = cmp.Or(item.RunID, by)
			}
		}
		runs = append(runs, by)
	}
	if before := c.goesOnWith(run, message.Notification); before != "" {
		runs = append(runs, before)
	}
	c.Open[run.ID], c.startedBy[run.ID], c.isChanged = runs, runs, true
}

// goesOnWith is the run before this one if the agent went on by itself right after it, T3 can't say what for, and a message
// from a chat came in after that run's last words: it is answered only now.
func (c *conversation) goesOnWith(run t3.Run, about t3.Notification) string {
	last := c.runs[c.latest(func(one t3.Run) bool { return one.Ordinal < run.Ordinal && one.StartedAt != "" })]
	words := at(c.lastWords(last.ID).CompletedAt)
	if about.Source.Kind != "background_task" || about.Source.Work+about.Source.ChildThreadID != "" || words.IsZero() ||
		last.CompletedAt != "" && at(run.RequestedAt).Sub(at(last.CompletedAt)) > time.Second {
		return ""
	}
	for _, item := range c.items {
		if item.Type == "user_message" && item.RunID == last.ID && item.MessageID != last.UserMessageID && strings.HasPrefix(item.MessageID, messagePrefix) &&
			(item.Status == "pending" || !at(item.CompletedAt).Before(words)) { // T3 completes it as the agent takes it, or as the run ends
			return last.ID
		}
	}
	return ""
}

// notePending notes an agent's background tasks as T3 tells of them.
func (c *conversation) notePending(agent t3.ProviderThread) {
	if tasks := agent.PendingBackgroundTasks; !slices.Equal(tasks, c.TasksOf[agent.ID]) {
		c.TasksOf[agent.ID], c.isChanged = tasks, true
	}
}

const beganAnew = "⚠️ T3 didn't go on with this conversation and began an empty one. The agent may know nothing of what was said before. The old conversation is still there, but not in this thread."

// noteConversation tells the chat if T3 put another conversation in the place of one. T3 does so without a word if the
// agent can't take up the old one, such as a session from a terminal. What /new begins has a place of its own, and a
// rollback follows with rolled_back runs, so tick warns only if none comes.
func (c *conversation) noteConversation(agent t3.ProviderThread, now time.Time) {
	id, was := agent.NativeThreadRef.NativeID, c.Conversations[agent.ID]
	if id == "" || id == was {
		return
	}
	if c.Conversations == nil {
		c.Conversations = map[string]string{}
	}
	if c.Conversations[agent.ID], c.isChanged = id, true; was != "" && len(c.Chats) > 0 {
		c.Anew = now
	}
}

// noteTakenBack notes new runs that a rollback took out of the conversation: a new id of the conversation is from that, and the
// rules may be gone from it. While T3 tells again what went before, the view can have such a run ahead of that id.
func (c *conversation) noteTakenBack() {
	if !c.isCurrent {
		return
	}
	count := 0
	for _, run := range c.runs {
		if run.Status == "rolled_back" {
			count++
		}
	}
	if count <= c.TakenBack {
		return
	}
	c.TakenBack, c.Anew, c.isChanged = count, time.Time{}, true
	for _, chat := range c.Chats {
		chat.NeedsSheet, chat.Sheet, chat.SheetReply = true, "", ""
	}
}

// noteCompacted has the rules go to the agent again if it has compacted its context since the last time: they may be gone from
// it, or be there in other words. T3 tells of the old ones again with each snapshot, and they change nothing.
func (c *conversation) noteCompacted(last int64) {
	if last <= c.Compacted {
		return
	}
	c.Compacted, c.isChanged = last, true
	for _, chat := range c.Chats {
		chat.NeedsSheet = true
	}
}

// turnOf follows a run that T3 started back to the ones a person started. A turn of another chat is no chat turn.
func (c *conversation) turnOf(chat *chatState, run string) turn {
	return c.trace(chat, run, map[string]turn{})
}

func (c *conversation) trace(chat *chatState, id string, known map[string]turn) (found turn) {
	if found, isKnown := known[id]; isKnown {
		return found
	}
	known[id] = deskTurn // if it leads back to itself
	defer func() { known[id] = found }()
	run := c.runs[id]
	request, isLateAnswer := strings.CutPrefix(run.UserMessageID, answerPrefix)
	if c.hasChat(chat, id) || chat.isOurs(run.UserMessageID) {
		return chatTurn
	}
	isOthers := func(message t3.Message) bool {
		return chat.isForeign(message) && (c.chatOfID(message.ID) != nil || !isOwnID(message.ID))
	}
	if (c.wasAnsweredInChat(chat, id) || isLateAnswer && slices.Contains(chat.Answers, request)) && !c.holds(id, isOthers, map[string]bool{}) {
		return chatTurn // else it was only asked here, for another chat
	}
	turns := map[turn]bool{}
	for _, parent := range c.parents(run) {
		turns[c.trace(chat, parent, known)] = true
	}
	switch {
	case turns[mixedTurn], turns[chatTurn] && turns[deskTurn]:
		return mixedTurn
	case turns[chatTurn]:
		return chatTurn
	}
	return deskTurn
}

// isAskedFor says whether a run is a turn of any chat.
func (c *conversation) isAskedFor(run string) bool {
	return slices.ContainsFunc(c.Chats, func(chat *chatState) bool { return c.turnOf(chat, run) != deskTurn })
}

// chatMark ends the id of each message from a chat, so that its answer goes to no other.
func chatMark(chat string) string { return "." + digest(chat)[:8] }

// isOurs says whether a message in T3 came from this chat. Before there were marks, all came from Telegram.
func (chat *chatState) isOurs(message string) bool {
	_, mark, isMarked := strings.Cut(message, ".")
	return strings.HasPrefix(message, messagePrefix) && (isMarked && "."+mark == chatMark(chat.Route) || !isMarked && chat.isTelegram())
}

// chatOfID returns the chat that a message in T3 came from, nil if it came from none that the thread has now.
func (c *conversation) chatOfID(message string) *chatState {
	for _, chat := range c.Chats {
		if chat.isOurs(message) {
			return chat
		}
	}
	return nil
}

// isOwnID says whether a message in T3 has the owner's own words, or another operator's: no guest's, and not what a
// page's script sent.
func isOwnID(message string) bool {
	return !strings.HasPrefix(message, messagePrefix+guestMark) && !strings.HasPrefix(message, messagePrefix+pageMark)
}

// boundTo says whether words that aren't the owner's own are behind a run, and which chat they came from: nil if the
// thread has lost it. What such a run says goes to no other chat.
func (c *conversation) boundTo(run string) (chat *chatState, isBound bool) {
	isBound = c.holds(run, func(message t3.Message) bool {
		if isOwnID(message.ID) {
			return false
		}
		chat = c.chatOfID(message.ID)
		return true
	}, map[string]bool{})
	return chat, isBound
}

// isApart says whether a chat's message has to wait for a turn of its own while a run is at work, because of what
// another chat has to do with that, or because a board already has a message in the active turn (each board message
// addresses its own part and reply_to, so steering another into the same turn would overwrite the earlier reply).
func (c *conversation) isApart(chat *chatState, run string) bool {
	if !chat.isTelegram() && slices.ContainsFunc(slices.Collect(maps.Values(c.requests)), isApproval) { // the turn takes it in only once that is decided
		return true
	}
	working := c.latest(isAtWork)
	if chat.isBoard() {
		if working != "" && c.turnOf(chat, working) != deskTurn ||
			slices.ContainsFunc(c.unseen, chat.isOurs) {
			return true
		}
	}
	isOthers := func(message t3.Message) bool {
		other := c.chatOfID(message.ID)
		return chat.isForeign(message) && (other == nil || other.mayHaveGuests() || chat.mayHaveGuests() || !isOwnID(message.ID))
	}
	// One that T3 hasn't shown yet can be in the turn at work, or have begun one that C3 doesn't know. While another is at
	// work, a guest's or a page's waits behind that.
	isIdle := working == ""
	return c.holds(run, isOthers, map[string]bool{}) ||
		slices.ContainsFunc(c.unseen, func(message string) bool { return (isIdle || isOwnID(message)) && isOthers(t3.Message{ID: message}) })
}

func (c *conversation) hasChat(chat *chatState, run string) bool {
	return slices.ContainsFunc(c.fromChat[run], chat.isOurs)
}

// holds says whether a run, or one that it goes on with, holds a message of a kind.
func (c *conversation) holds(run string, isKind func(t3.Message) bool, seen map[string]bool) bool {
	if seen[run] {
		return false
	}
	seen[run] = true
	if run == unknownRun {
		return true
	}
	for _, message := range c.messages {
		if message.RunID == run && isKind(message) {
			return true
		}
	}
	if first := c.runs[run].UserMessageID; first != "" && c.messages[first].ID == "" && isKind(t3.Message{ID: first}) { // T3 can show it later
		return true
	}
	return slices.ContainsFunc(c.parents(c.runs[run]), func(parent string) bool { return c.holds(parent, isKind, seen) })
}

// isTyped says whether somebody wrote a message in T3 itself.
func isTyped(message t3.Message) bool {
	return message.CreatedBy == "user" && !strings.HasPrefix(message.ID, messagePrefix) && !strings.HasPrefix(message.ID, answerPrefix) && !isOurFeedback(message)
}

// isOurFeedback says whether a message is what C3 said with a decline.
func isOurFeedback(message t3.Message) bool {
	return strings.HasPrefix(message.ID, feedbackPrefix) && slices.Contains([]string{whyDenied, whyOvertaken, whyOwn, whyOwnFile, whyTimedOut}, message.Text)
}

// isForeign says whether a message came from another chat, such as one that the thread had before.
func (chat *chatState) isForeign(message t3.Message) bool {
	return strings.HasPrefix(message.ID, messagePrefix) && !chat.isOurs(message.ID)
}

// parents are the runs that a run goes on with. One that a person started has none.
func (c *conversation) parents(run t3.Run) []string {
	if request, isLate := strings.CutPrefix(run.UserMessageID, answerPrefix); isLate {
		if asked := c.askedIn(request); asked != "" {
			return []string{asked}
		}
		return nil
	}
	if isTimeoutCont(run.UserMessageID) {
		return []string{c.timedOutIn(run.UserMessageID)}
	}
	message := c.messages[run.UserMessageID]
	if parent := cmp.Or(continued(run), message.DelegatedCompletion.ParentRunID, message.Notification.SourceRunID); parent != "" {
		return []string{parent}
	}
	if message.CreatedBy == "agent" {
		return c.startedBy[run.ID]
	}
	return nil
}

func continued(run t3.Run) string {
	return cmp.Or(run.RestartContinuationOfRunID, run.UsageLimitContinuationOfRunID)
}

// askedIn is the run that asked a question, or "" if C3 doesn't know that.
func (c *conversation) askedIn(request string) string {
	for _, item := range c.items {
		if item.Type == "user_input_request" && item.RequestID == request {
			return item.RunID
		}
	}
	return ""
}

// wasAnsweredInChat says whether the chat answered a question of a run.
func (c *conversation) wasAnsweredInChat(chat *chatState, run string) bool {
	if len(chat.Answers) == 0 {
		return false
	}
	for _, item := range c.items { // once: a long thread has thousands
		if item.Type == "user_input_request" && item.RunID == run && slices.Contains(chat.Answers, item.RequestID) {
			return true
		}
	}
	return false
}

// isPersonal says whether an operator started a run, in the chat or in T3, and not an agent, a schedule or T3.
// One that a guest's or a page's words went into is theirs: they may be behind anything the agent does in it. One that an
// answer began after a restart is whose the question was, and one in which C3 had the agent go on is whose the last was.
func (c *conversation) isPersonal(run string) bool {
	if request, isLate := strings.CutPrefix(c.runs[run].UserMessageID, answerPrefix); isLate {
		asked := c.askedIn(request)
		return !c.hasOther[run] && c.runs[asked].Ordinal < c.runs[run].Ordinal && c.isPersonal(asked)
	}
	if first := c.runs[run].UserMessageID; isTimeoutCont(first) {
		before := c.timedOutIn(first)
		return !c.hasOther[run] && c.runs[before].Ordinal < c.runs[run].Ordinal && c.isPersonal(before)
	}
	message, isKnown := c.messages[c.runs[run].UserMessageID]
	return isKnown && message.CreatedBy == "user" && message.ScheduledTaskID == "" && !c.hasOther[run]
}

// isOwners says whether an operator began a run, in the chat or in T3, and every message in it is an operator's. It isn't
// if it goes on with another run, or if C3 doesn't know what began it. One in which C3 had the agent go on after an
// approval timed out has no more rights than the run before it.
func (c *conversation) isOwners(id string) bool {
	isTheirs := func(message t3.Message) bool {
		return message.CreatedBy == "user" && message.ScheduledTaskID == "" && isOwnID(message.ID) && !strings.HasPrefix(message.ID, answerPrefix)
	}
	for _, message := range c.messages {
		if message.RunID == id && message.Role != "assistant" && !isTheirs(message) {
			return false
		}
	}
	run := c.runs[id]
	if isTimeoutCont(run.UserMessageID) {
		before := c.timedOutIn(run.UserMessageID)
		return c.runs[before].Ordinal < run.Ordinal && c.isOwners(before)
	}
	return continued(run) == "" && isTheirs(c.messages[run.UserMessageID])
}

// hasNonOwnerWork reports whether any unseen, in-doubt, queued, or pending
// background work on the thread belongs to a guest or board page script.
func (c *conversation) hasNonOwnerWork() bool {
	if slices.ContainsFunc(c.unseen, func(id string) bool { return !isOwnID(id) }) {
		return true
	}
	hasNonOwnerTrying := func(chat *chatState) bool {
		return chat.Trying != nil && !isOwnID(messagePrefix+chat.Trying.ID)
	}
	if slices.ContainsFunc(c.Chats, hasNonOwnerTrying) || slices.ContainsFunc(c.Past, hasNonOwnerTrying) {
		return true
	}
	for id, run := range c.runs {
		if run.Status == "queued" {
			if _, isBound := c.boundTo(id); isBound {
				return true
			}
		}
	}
	for _, pending := range c.pending(0) {
		if _, isBound := c.boundTo(pending.Run); isBound {
			return true
		}
	}
	return false
}

// startedRun reports whether a run actually began executing on a provider
// conversation (excluding queued runs, rolled-back runs, and queued runs
// cancelled before starting).
func (c *conversation) startedRun(run t3.Run) bool {
	switch run.Status {
	case "running", "waiting", "completed", "failed", "interrupted":
		return true
	case "cancelled":
		return !c.removed[run.ID] && (run.StartedAt != "" || c.isAgentIn(run.ID))
	default:
		return false
	}
}

// isScheduledRun reports whether a run was started by a scheduled task.
func (c *conversation) isScheduledRun(run t3.Run) bool {
	if msg := c.messages[run.UserMessageID]; msg.ID != "" {
		return msg.ScheduledTaskID != "" || msg.CreatedBy == "schedule"
	}
	return false
}

// isScheduledFreshConversation reports whether provider conversation pt is a
// freshContext scheduled conversation that T3's conversationProviderThread
// skips when routing the next user turn: either its lowest-ordinal started run
// is both scheduled and FreshContext, or its sole started run is the thread's
// ordinal-1 scheduled run and the same scheduled task has another started
// FreshContext run on this thread.
func (c *conversation) isScheduledFreshConversation(pt string) bool {
	var first t3.Run
	hasFirst := false
	runsOnPT := 0
	for _, run := range c.runs {
		if run.ProviderThreadID != pt || !c.startedRun(run) {
			continue
		}
		runsOnPT++
		if !hasFirst || run.Ordinal < first.Ordinal {
			first, hasFirst = run, true
		}
	}
	if !hasFirst || !c.isScheduledRun(first) {
		return false
	}
	if first.FreshContext {
		return true
	}
	if first.Ordinal == 1 && runsOnPT == 1 {
		if taskID := c.messages[first.UserMessageID].ScheduledTaskID; taskID != "" {
			for _, run := range c.runs {
				if run.FreshContext && c.startedRun(run) && c.messages[run.UserMessageID].ScheduledTaskID == taskID {
					return true
				}
			}
		}
	}
	return false
}

// activeProviderThread returns the provider conversation ID that T3 will route
// the next ordinary chat turn to, matching T3's conversationProviderThread:
// the ProviderThreadID of the latest started run whose conversation is not a
// skipped freshContext scheduled conversation; if every started conversation is
// skipped (e.g. a freshSession task's own thread), it falls back to the latest
// started run overall, then thread.ActiveProviderThreadID, then a sole
// ProviderThread in c.agents.
func (c *conversation) activeProviderThread() string {
	bestID, latestAnyID := "", ""
	var bestOrd, latestAnyOrd int64 = -1, -1
	for _, run := range c.runs {
		if run.ProviderThreadID == "" || !c.startedRun(run) {
			continue
		}
		if run.Ordinal >= latestAnyOrd {
			latestAnyOrd = run.Ordinal
			latestAnyID = run.ProviderThreadID
		}
		if c.isScheduledFreshConversation(run.ProviderThreadID) {
			continue
		}
		if run.Ordinal >= bestOrd {
			bestOrd = run.Ordinal
			bestID = run.ProviderThreadID
		}
	}
	if id := cmp.Or(bestID, latestAnyID, c.thread.ActiveProviderThreadID); id != "" {
		return id
	}
	if len(c.agents) == 1 {
		for id := range c.agents {
			return id
		}
	}
	return ""
}

func (c *conversation) currentNonGuestRoutes() []string {
	var routes []string
	for _, chat := range c.Chats {
		if !chat.isLeaving && !chat.mayHaveGuests() {
			routes = append(routes, chat.Route)
		}
	}
	return routes
}

func (c *conversation) putSessionGrant(pt string, routes []string) {
	if c.SessionGrants == nil {
		c.SessionGrants = map[string][]string{}
	}
	if _, exists := c.SessionGrants[pt]; !exists {
		c.SessionGrants[pt] = routes
		if len(c.SessionGrants) > maxSessionGrants {
			active := c.activeProviderThread()
			for id := range c.SessionGrants {
				if id != pt && id != active && c.agents[id].ID == "" {
					delete(c.SessionGrants, id)
				}
			}
			for id := range c.SessionGrants {
				if len(c.SessionGrants) <= maxSessionGrants {
					break
				}
				if id != pt && id != active {
					delete(c.SessionGrants, id)
				}
			}
		}
	}
	c.isChanged = true
}

// noteSessionGrant records the live provider conversation and current non-guest
// chat routes when a session-wide approval (acceptForSession) is granted.
// Always increments grantSeq so a concurrent refusal rollback on another card
// cannot erase this grant.
func (c *conversation) noteSessionGrant(runID string) {
	c.grantSeq++
	pt := cmp.Or(c.runs[runID].ProviderThreadID, c.activeProviderThread())
	if pt != "" {
		c.putSessionGrant(pt, c.currentNonGuestRoutes())
		return
	}
	if g := c.SessionGrantFallback; g != nil {
		if g.RunID == "" && runID != "" {
			g.RunID, c.isChanged = runID, true
		}
		return
	}
	c.SessionGrantFallback = &sessionGrant{
		RunID: runID,
		Chats: c.currentNonGuestRoutes(),
	}
	c.isChanged = true
}

// needsSessionReset reports whether dispatching a message from chat must force
// freshContext: true to clear an active acceptForSession grant before crossing
// a trust boundary (non-owner message, guest chat, or newly attached chat).
func (c *conversation) needsSessionReset(chat *chatState, isOwners, hasGuests bool) bool {
	if g := c.SessionGrantFallback; g != nil {
		if !isOwners || hasGuests || !slices.Contains(g.Chats, chat.Route) {
			return true
		}
	}
	if pt := c.activeProviderThread(); pt != "" {
		if chats, ok := c.SessionGrants[pt]; ok {
			return !isOwners || hasGuests || !slices.Contains(chats, chat.Route)
		}
	}
	return false
}

// reconcileSessionGrant promotes a fallback grant into SessionGrants once its
// granted run reports a ProviderThreadID, or clears the fallback grant once a
// freshContext reset message has actually begun running. Keyed SessionGrants
// entries are kept by providerThreadID rather than deleted eagerly so returning
// to a granted conversation after a scheduled fresh run still forces a reset.
func (c *conversation) reconcileSessionGrant() {
	g := c.SessionGrantFallback
	if g == nil {
		return
	}
	if g.RunID != "" {
		if pt := c.runs[g.RunID].ProviderThreadID; pt != "" {
			c.putSessionGrant(pt, g.Chats)
			c.SessionGrantFallback, c.isChanged = nil, true
			return
		}
	}
	for _, msgID := range g.ResetMsgs {
		for _, run := range c.runs {
			if run.UserMessageID == msgID && c.startedRun(run) {
				c.SessionGrantFallback, c.isChanged = nil, true
				return
			}
		}
	}
}

// currentRun is the run at work, or the last one.
func (c *conversation) currentRun() string {
	return cmp.Or(c.latest(isAtWork), c.latest(func(run t3.Run) bool { return run.Status != "queued" && run.Status != "rolled_back" }))
}

func isAtWork(run t3.Run) bool {
	return slices.Contains([]string{"preparing", "starting", "running", "waiting"}, run.Status)
}

// idleSince is when the thread's last work ended, whichever that was: one run can be cancelled while an earlier one, or a
// subagent or background command, goes on. It is zero while something is at work or waits, in the background or for the user
// too, and when T3 doesn't say.
func (c *conversation) idleSince() time.Time {
	isBusy := c.latest(func(run t3.Run) bool { return !isOver(run) }) != ""
	for _, request := range c.requests {
		isBusy = isBusy || request.Status == "pending" && request.ResponseCapability.Type != "not_resumable"
	}
	for _, agent := range c.agents {
		isBusy = isBusy || len(agent.PendingBackgroundTasks) > 0
	}
	for _, item := range c.items {
		if isBusy {
			break
		}
		// T3's rollback and restart recovery skip rolled-back runs' items.
		if slices.Contains([]string{"pending", "running", "waiting"}, item.Status) &&
			c.runs[item.RunID].Status != "rolled_back" && isBackgroundItem(item) {
			isBusy = true
		}
	}
	if isBusy {
		return time.Time{}
	}
	ended := at(c.runs[c.latest(func(run t3.Run) bool { return run.Status != "cancelled" })].CompletedAt)
	for _, run := range c.runs {
		if end := at(run.CompletedAt); !ended.IsZero() && end.After(ended) {
			ended = end
		}
	}
	if !ended.IsZero() {
		for _, item := range c.items {
			var end time.Time
			switch item.Type {
			case "subagent":
				end = cmp.Or(at(item.CompletedAt), at(item.UpdatedAt))
			case "command_execution", "dynamic_tool":
				end = at(item.CompletedAt)
			default:
				continue
			}
			if end.After(ended) && c.runs[item.RunID].Status != "rolled_back" && isBackgroundItem(item) {
				ended = end
			}
		}
	}
	return ended
}

// isBackgroundItem says whether a turn item can keep working after its turn ends, matching T3's pendingBackgroundTurnItems.
func isBackgroundItem(item t3.TurnItem) bool {
	switch item.Type {
	case "subagent", "command_execution":
		return true
	case "dynamic_tool":
		var input map[string]any
		if json.Unmarshal(item.Input, &input) == nil {
			if persistent, _ := input["persistent"].(bool); persistent {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func (c *conversation) latest(isWanted func(t3.Run) bool) string {
	var found t3.Run
	for _, run := range c.runs {
		if isWanted(run) && run.Ordinal > found.Ordinal {
			found = run
		}
	}
	return found.ID
}

// hasWorkAfter reports whether any non-reply tool or agent work item ran in run
// after the given item ordinal, so an earlier progress/buttons reply does not
// suppress a real closing answer produced after subsequent work.
func (c *conversation) hasWorkAfter(run string, after int64) bool {
	for _, item := range c.items {
		if item.RunID != run || item.Ordinal <= after {
			continue
		}
		switch item.Type {
		case "command_execution", "file_change", "file_search", "web_search", "subagent":
			return true
		case "dynamic_tool":
			if !isOurReplyTool(item.ToolName) {
				return true
			}
		}
	}
	return false
}

// isReplied says whether the agent answered the last chat message of a run itself with a text reply (or a board
// page publish), in this run or before a restart or a usage limit cut it. A message that came later but went into
// another run changes nothing. A reply before background work ended doesn't count: that result is still news. A
// media-only reply with empty text and no captions on a non-board chat is not recorded as Replied so the agent's
// text answer still passes on. When Antigravity was given askedForTools for a non-board run, a manually-approved
// tool reply does not suppress the agent's closing answer; a hook-approved direct reply suppresses closing text
// only when no further tool/work item ran after that reply.
func (c *conversation) isReplied(chat *chatState, run string) bool {
	asked := c.isAskedRun(chat, run)
	orig := run
	for seen := map[string]bool{}; run != "" && !seen[run]; run = continued(c.runs[run]) {
		if c.messages[chat.Pending].RunID == run && !c.isUnread(chat.Pending) && !c.isTooLate(chat, run) {
			return false
		}
		if chat.Replied == run {
			if !asked {
				return true
			}
			if chat.DirectReplied == run && !c.hasWorkAfter(run, chat.DirectRepliedAt) && (orig == run || !c.hasWorkAfter(orig, 0)) {
				return true
			}
		}
		seen[run] = true
	}
	return false
}

// isAskedRun reports whether the non-board chat's agent was told askedForTools (skip `reply` and write its answer
// as its last message) for run, so a tool reply with buttons or non-project files must not suppress closing text.
// When in doubt across a run or its continuation chain, "asked" wins.
func (c *conversation) isAskedRun(chat *chatState, run string) bool {
	if chat.isBoard() {
		return false
	}
	orig := run
	sawDirect := false
	for seen := map[string]bool{}; run != "" && !seen[run]; run = continued(c.runs[run]) {
		if mode := c.RunSheet[run]; mode == sheetReplyAsked {
			return true
		} else if mode == sheetReplyDirect {
			sawDirect = true
		}
		if msg := c.runs[run].UserMessageID; msg != "" {
			if mode := c.RunSheet[msg]; mode == sheetReplyAsked {
				return true
			} else if mode == sheetReplyDirect {
				sawDirect = true
			}
		}
		for i := len(c.fromChat[run]) - 1; i >= 0; i-- {
			if mode := c.RunSheet[c.fromChat[run][i]]; mode == sheetReplyAsked {
				return true
			} else if mode == sheetReplyDirect {
				sawDirect = true
			}
		}
		seen[run] = true
	}
	if sawDirect {
		return false
	}
	if c.agents[c.runs[orig].ProviderThreadID].Driver == "antigravity" {
		to := c.target(chat, orig)
		return !to.isBoard() && to.SheetReply != sheetReplyDirect
	}
	return false
}

// isMediaOnlyReply reports whether raw is a JSON reply input with empty text, no non-empty media captions,
// and non-empty media.
func isMediaOnlyReply(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var input struct {
		Text  string
		Media []struct {
			Caption string
		}
	}
	if json.Unmarshal(raw, &input) != nil || strings.TrimSpace(input.Text) != "" || len(input.Media) == 0 {
		return false
	}
	return !slices.ContainsFunc(input.Media, func(m struct{ Caption string }) bool { return strings.TrimSpace(m.Caption) != "" })
}

// isUnread says whether T3 still holds a message for a turn at work until the agent takes it. The place of its item
// doesn't tell: T3 gives it one when the message comes, and keeps that.
func (c *conversation) isUnread(message string) bool {
	for _, item := range c.items {
		if item.Type == "user_message" && item.MessageID == message && item.Status == "pending" {
			return true
		}
	}
	return false
}

// isTooLate says whether the chat's last message came into a run after the agent's last words there, which only close
// a reply it made here with C3's tool. T3 gives such a message a turn of its own once the run is over.
func (c *conversation) isTooLate(chat *chatState, run string) bool {
	last := c.lastWords(run).Ordinal
	var asked, came int64
	replied := chat.RepliedAt                                   // too low if an older C3 noted the reply, or T3 showed the message only after it
	isAlone := !c.holds(run, chat.isForeign, map[string]bool{}) // else a reply can have been for another chat
	for _, item := range c.items {
		switch {
		case item.RunID != run:
		case isAlone && item.Type == "dynamic_tool" && item.Status == "completed" && item.Ordinal < last &&
			isOurReplyTool(item.ToolName) && (chat.isBoard() || !isMediaOnlyReply(item.Input)):
			replied = max(replied, item.Ordinal)
		case item.Type != "user_message":
		case item.MessageID == chat.Pending:
			came = item.Ordinal
		case item.Ordinal < last && chat.isOurs(item.MessageID):
			asked = max(asked, item.Ordinal)
		}
	}
	return came > last && last > 0 && chat.Replied == run && replied >= asked
}

// lastItem is where a run has got to.
func (v *view) lastItem(run string) (last int64) {
	for _, item := range v.items {
		if item.RunID == run {
			last = max(last, item.Ordinal)
		}
	}
	return last
}

// apply takes in what T3 tells. What happened before the thread was connected causes nothing.
func (c *conversation) apply(update t3.Update, now time.Time) {
	isFirst := c.Sequence == 0
	if update.Snapshot {
		before := c.items
		c.view, c.TasksOf = newView(), nil
		for id, item := range before { // T3 doesn't have these
			if item.Type == "todo" {
				c.items[id] = item
			}
		}
		c.leaveAgent() // for all that C3 can tell
	}
	if c.TasksOf == nil {
		c.TasksOf, c.isChanged = map[string][]t3.Task{}, true
		for _, agent := range c.agents {
			c.notePending(agent)
		}
	}
	var runs []t3.Run
	var items []t3.TurnItem
	var compacted int64
	for _, event := range update.Events {
		if event.Record == nil {
			continue
		}
		was := c.thread.ModelSelection.InstanceID
		c.put(event.Record)
		if now := c.thread.ModelSelection.InstanceID; was != "" && was != now || !c.isCurrent && event.Type == "thread.provider-switched" {
			c.leaveAgent() // after a restart the view begins with the agent of now
			if !update.Snapshot && c.SessionGrantFallback != nil {
				c.SessionGrantFallback, c.isChanged = nil, true
			}
		}
		switch record := event.Record.(type) {
		case *t3.Thread:
			c.threadWords++
			if a := c.Access; a != nil && a.IsUntold && !a.IsShown && record.RuntimeMode == a.Low {
				a.IsShown, c.isChanged = true, true
			}
		case *t3.Request:
			if !update.Snapshot && c.isCurrent && record.Status == "resolved" && record.Decision == "acceptForSession" {
				c.noteSessionGrant(cmp.Or(c.askedIn(record.ID), c.currentRun()))
			}
		case *t3.ProviderThread:
			c.notePending(*record)
			c.noteConversation(*record, now)
		case *t3.Run:
			runs = append(runs, *record)
		case *t3.TurnItem:
			items = append(items, *record)
			if record.Type == "compaction" && record.Status == "completed" {
				compacted = max(compacted, record.Ordinal)
			}
			if c.isCurrent { // else its place among the others isn't known
				c.notePlan(*record)
			}
		}
	}
	slices.SortFunc(runs, func(a, b t3.Run) int { return cmp.Compare(a.Ordinal, b.Ordinal) })
	for _, run := range runs {
		c.begin(run, isFirst)
	}
	for id, by := range c.Open {
		if by == nil { // T3 shows the message a few events after the run
			c.noteStarters(c.runs[id])
		}
		c.noteRunSheet(c.runs[id])
	}
	for _, run := range runs {
		c.noteRunSheet(run)
	}
	for _, item := range items {
		for _, chat := range c.Chats {
			c.follow(chat, item, now)
		}
	}
	for _, run := range runs {
		c.end(run)
		if run.UserMessageID == c.queued {
			c.queued = ""
		}
	}
	c.noteTakenBack()
	c.noteCompacted(compacted)
	c.reconcileSessionGrant()
	c.unseen = slices.DeleteFunc(c.unseen, c.isShown)
	c.checkPending()
	for _, chat := range c.Chats {
		c.noteHeld(chat, now)
	}
	if run := c.latest(isAtWork); c.thread.RuntimeMode == "full-access" && run != "" && run != c.FullRun {
		c.FullRun, c.isChanged = run, true
	}
	if update.Sequence > 0 {
		c.Sequence = update.Sequence
	}
	if c.isCurrent {
		c.pruneDeniedFiles()
		c.pruneRunSheet()
	}
	c.isChanged = c.isChanged || isFirst
}

// runNeedsDeniedFiles says whether denied-file records for runID must still be kept.
func (c *conversation) runNeedsDeniedFiles(runID string) bool {
	if strings.HasPrefix(runID, messagePrefix) { // one of C3's own (inbound.go), for the run that it begins
		run := c.messages[runID].RunID
		return c.runSheetNeeded(runID) || run != "" && c.runNeedsDeniedFiles(run)
	}
	if p := c.PendingTimeoutCont; p != nil && p.RunID == runID { // the run after it takes them over
		return true
	}
	if _, open := c.Open[runID]; open {
		return true
	}
	if run, ok := c.runs[runID]; ok && !isOver(run) {
		return true
	}
	for _, chat := range c.Chats {
		for _, line := range chat.Outbox {
			if line.Run == runID {
				return true
			}
		}
	}
	return false
}

// pruneDeniedFiles drops denied-file records for runs that are neither open nor still referenced in any outbox.
func (c *conversation) pruneDeniedFiles() {
	if len(c.DeniedFiles) == 0 {
		return
	}
	before := len(c.DeniedFiles)
	maps.DeleteFunc(c.DeniedFiles, func(run string, _ []string) bool { return !c.runNeedsDeniedFiles(run) })
	if len(c.DeniedFiles) == 0 {
		c.DeniedFiles = nil
	}
	if len(c.DeniedFiles) != before {
		c.isChanged = true
	}
}

func (c *conversation) setRunSheet(key, mode string) {
	if key == "" || mode == "" || c.RunSheet[key] == mode {
		return
	}
	if c.RunSheet == nil {
		c.RunSheet = map[string]string{}
	}
	c.RunSheet[key], c.isChanged = mode, true
}

// noteRunSheet records the non-board sheet mode ("asked" or "direct") in effect for run once known,
// and upgrades "direct" to "asked" whenever a message in run carries "asked" (when in doubt, "asked" wins).
// For runs that no chat message started (continuations or background-woken runs), a target non-board chat
// currently on "asked" records "asked" for the new run even if its parent run was "direct".
func (c *conversation) noteRunSheet(run t3.Run) {
	if run.ID == "" || c.RunSheet[run.ID] == sheetReplyAsked {
		return
	}
	if c.RunSheet[run.UserMessageID] == sheetReplyAsked ||
		slices.ContainsFunc(c.fromChat[run.ID], func(msg string) bool { return c.RunSheet[msg] == sheetReplyAsked }) {
		c.setRunSheet(run.ID, sheetReplyAsked)
		return
	}
	if c.RunSheet[run.ID] != "" {
		return
	}
	if mode := c.RunSheet[run.UserMessageID]; mode != "" {
		c.setRunSheet(run.ID, mode)
		return
	}
	for i := len(c.fromChat[run.ID]) - 1; i >= 0; i-- {
		if mode := c.RunSheet[c.fromChat[run.ID][i]]; mode != "" {
			c.setRunSheet(run.ID, mode)
			return
		}
	}
	driver := c.agents[run.ProviderThreadID].Driver
	if !strings.HasPrefix(run.UserMessageID, messagePrefix) && (driver == "" || driver == "antigravity") {
		for _, chat := range c.Chats {
			if !chat.isBoard() && c.turnOf(chat, run.ID) != deskTurn {
				if to := c.target(chat, run.ID); !to.isBoard() && to.SheetReply == sheetReplyAsked {
					c.setRunSheet(run.ID, sheetReplyAsked)
					return
				}
			}
		}
	}
	if parent := continued(run); parent != "" {
		if mode := c.RunSheet[parent]; mode != "" {
			c.setRunSheet(run.ID, mode)
			return
		}
	}
	var inherited string
	for _, parent := range c.parents(run) {
		if mode := c.RunSheet[parent]; mode != "" {
			if mode == sheetReplyAsked {
				inherited = sheetReplyAsked
				break
			}
			inherited = mode
		}
	}
	if inherited != "" {
		c.setRunSheet(run.ID, inherited)
		return
	}
	if isAtWork(run) && driver == "antigravity" {
		for _, chat := range c.Chats {
			if !chat.isBoard() && c.turnOf(chat, run.ID) != deskTurn {
				if to := c.target(chat, run.ID); !to.isBoard() && to.SheetReply != "" {
					c.setRunSheet(run.ID, to.SheetReply)
					return
				}
			}
		}
	}
}

func (c *conversation) runSheetNeeded(key string) bool {
	if strings.HasPrefix(key, messagePrefix) {
		if slices.Contains(c.unseen, key) || c.PendingTimeoutCont != nil && key == messagePrefix+c.timeoutContID(c.PendingTimeoutCont) {
			return true
		}
		for _, chat := range c.Chats {
			if chat.Trying != nil && messagePrefix+chat.Trying.ID == key {
				return true
			}
		}
		if runID := c.messages[key].RunID; runID != "" {
			if _, open := c.Open[runID]; open {
				return true
			}
			if run, ok := c.runs[runID]; ok && !isOver(run) {
				return true
			}
		}
		for _, run := range c.runs {
			if run.UserMessageID == key && !isOver(run) {
				return true
			}
		}
		return false
	}
	if _, open := c.Open[key]; open {
		return true
	}
	if run, ok := c.runs[key]; ok && (!isOver(run) || c.LastRun-run.Ordinal < 20) {
		return true
	}
	if slices.Contains(c.taskRuns(0), key) {
		return true
	}
	for id := range c.Open {
		r := c.runs[id]
		if continued(r) == key || slices.Contains(c.parents(r), key) {
			return true
		}
	}
	return false
}

func (c *conversation) pruneRunSheet() {
	if len(c.RunSheet) == 0 {
		return
	}
	before := len(c.RunSheet)
	maps.DeleteFunc(c.RunSheet, func(key, _ string) bool { return !c.runSheetNeeded(key) })
	if len(c.RunSheet) == 0 {
		c.RunSheet = nil
	}
	if len(c.RunSheet) != before {
		c.isChanged = true
	}
}

func (c *conversation) begin(run t3.Run, isFirst bool) {
	if run.Ordinal <= c.LastRun {
		return
	}
	c.LastRun, c.isChanged, c.wasLost = run.Ordinal, true, false
	for id := range c.Open { // the thread went on, so nobody waits for one that was cut off
		if c.runs[id].Status == "cancelled" {
			c.closeRun(id)
		}
	}
	if isFirst && isOver(run) {
		return
	}
	c.Open[run.ID] = nil
	c.noteStarters(run) // a run that goes on with one cut off in the same update needs its starters
}

// closeRun takes a run from the open ones. More can come of it, also after a restart of C3.
func (c *conversation) closeRun(run string) {
	if by := c.Open[run]; len(by) > 0 {
		c.Ended = append(c.Ended[max(0, len(c.Ended)-99):], slices.Concat([]string{run}, by))
	}
	delete(c.Open, run)
	c.isChanged = true
}

// isOver says whether a run has reached a terminal state.
func isOver(run t3.Run) bool {
	return slices.Contains([]string{"completed", "failed", "interrupted", "cancelled", "rolled_back"}, run.Status)
}

// hasOpenRun says whether T3 has an active or queued run of this thread.
func (c *conversation) hasOpenRun() bool {
	return c.queued != "" || c.latest(func(run t3.Run) bool { return !isOver(run) }) != ""
}

// canSwitch says whether T3 has no active or queued run of this thread, so another agent can take over without
// cutting off a turn or getting ahead of messages that T3 already froze to the present agent.
func (c *conversation) canSwitch() bool {
	return c.isCurrent && !c.hasOpenRun()
}

func (c *conversation) canSwitchPending() bool { return c.PendingModel != nil && c.canSwitch() }

// checkPending drops a remembered agent pick if T3 archived, deleted, or changed the thread meanwhile,
// ignoring C3's own switch in flight or already applied.
func (c *conversation) checkPending() {
	p := c.PendingModel
	if p == nil || !c.isCurrent {
		return
	}
	sel := c.thread.ModelSelection
	switch {
	case c.thread.DeletedAt != "":
		c.dropPending("")
	case c.thread.ArchivedAt != "":
		c.dropPending("The switch to " + p.Done + " was dropped because the thread was archived.")
	case sel.InstanceID == p.Target.InstanceID && sel.Model == p.Target.Model || c.isSwitching: // C3's own change; who made it says so
	case sel.InstanceID != "" && sel.InstanceID != p.From.InstanceID:
		c.dropPending("This thread changed its agent in T3 meanwhile, so the switch to " + p.Done + " is off.")
	case sel.Model != "" && sel.Model != p.From.Model:
		c.dropPending("This thread changed its model in T3 meanwhile, so the switch to " + p.Done + " is off.")
	}
}

func (c *conversation) dropPending(reason string) {
	if c.PendingModel == nil {
		return
	}
	chat := c.chatAt(c.PendingModel.Chat)
	c.PendingModel, c.isChanged = nil, true
	if chat != nil {
		c.untell(chat, "model")
		if reason != "" {
			c.say(chat, reason)
		}
	}
}

// end acts on the first word that a run is over; T3 repeats it.
func (c *conversation) end(run t3.Run) {
	if _, isOpen := c.Open[run.ID]; !isOpen || !isOver(run) || run.Status == "cancelled" { // tick looks after the last
		return
	}
	c.closeRun(run.ID)
	delete(c.retrying, run.ID)
	answered := map[*chatState]bool{} // who has got the answer, or, if false, only its files
	for _, chat := range c.Chats {
		c.tellEnd(chat, run, answered)
	}
}

// tellEnd passes a run's answer on for one chat, or says how else it ended, if the run was a turn of that chat.
func (c *conversation) tellEnd(chat *chatState, run t3.Run, answered map[*chatState]bool) {
	turn := c.turnOf(chat, run.ID)
	switch {
	case turn == deskTurn || c.isMuted:
	case run.Status == "failed":
		c.sayOf(chat, run.ID, c.cardID(run.ID, goOnButton), c.failure(run.ID))
	case run.Status == "interrupted" && c.goesOnAfter(run.ID): // C3's own decline ended it
	case run.Status == "interrupted" && run.ID != c.stopped:
		c.sayOf(chat, run.ID, "", "The turn was stopped.")
	case run.Status == "interrupted" && c.has(c.stopper) && c.hears(chat) != c.hears(c.stopper): // that one has "Stopped."
		c.sayOf(chat, run.ID, "", "The turn was stopped from "+c.stopper.fullName()+".")
	case run.Status != "completed":
	case turn == mixedTurn:
		c.sayOf(chat, run.ID, "", "Something in the background finished; see T3.")
	default:
		line, files := written(c.lastWords(run.ID).Text)
		isReplied, to := c.isReplied(chat, run.ID), c.target(chat, run.ID)
		hasAll, hasFiles := answered[to]
		if hasFiles {
			line.Files, files = nil, outgoing{}
		}
		if isReplied { // the words are in the chat, the files that the last message names aren't
			line = files
		}
		if hasAll && !isReplied {
			c.asksToo(chat, to, run.ID)
		} else if !line.isEmpty() {
			answered[to] = !isReplied
			c.answer(chat, to, run.ID, line)
		} else if !isReplied && !chat.isBoard() && (c.hasChat(chat, run.ID) || continued(run) != "") && !c.hasSpoken(chat, run.ID) && !slices.Contains(c.taskRuns(0), run.ID) && !c.hasPlan(run.ID) && !c.goesOnAfter(run.ID) {
			c.say(chat, "Done, without an answer.")
		}
	}
	if turn == chatTurn && !c.isMuted && run.Status == "completed" && c.hasPlan(run.ID) {
		c.sayOf(chat, run.ID, "", planText)
	}
}

const planText = "The agent has a plan ready. Read and approve it in T3."

func (c *conversation) hasPlan(run string) bool {
	for _, item := range c.items {
		if item.Type == "proposed_plan" && item.RunID == run {
			return true
		}
	}
	return false
}

// hasSpoken says whether something of a run is in the chat already.
func (c *conversation) hasSpoken(chat *chatState, run string) bool {
	for seen := map[string]bool{}; run != "" && !seen[run]; run = continued(c.runs[run]) {
		if chat.Replied == run || chat.SpokeRun == run ||
			slices.ContainsFunc(chat.Said, func(item string) bool { return c.items[item].RunID == run }) {
			return true
		}
		seen[run] = true
	}
	return false
}

// isQueueing says whether a chat message waits in T3 for a turn of its own. What comes after it must not go into
// the turn at work. A guest's or a page's holds up nobody else.
func (c *conversation) isQueueing(chat *chatState) bool {
	for _, run := range c.runs {
		if run.Status == "queued" && run.SteerWhenReadyRunID == "" && chat.isOurs(run.UserMessageID) && isOwnID(run.UserMessageID) {
			return true
		}
	}
	return c.queued != ""
}

// hasRunOf says whether T3 has shown the run of a message.
func (c *conversation) hasRunOf(message string) bool {
	for _, run := range c.runs {
		if run.UserMessageID == message {
			return true
		}
	}
	return false
}

// isShown says whether T3 has shown a message that it took, and, for a guest's or a page's, the turn that it waits for.
func (c *conversation) isShown(message string) bool {
	run, hasRun := c.runs[c.messages[message].RunID]
	return hasRun && (isOwnID(message) || c.hasRunOf(message) || isOver(run))
}

// held are the messages that T3 holds back until somebody lets them go.
func (c *conversation) held() (messages []string) {
	for _, run := range c.runs {
		if run.Status == "queued" && run.QueueHeld {
			messages = append(messages, run.UserMessageID)
		}
	}
	return messages
}

// noteHeld tells the chat once that a message of its waits until the next one, and why.
func (c *conversation) noteHeld(chat *chatState, now time.Time) {
	if c.isStopping { // "Stopped." comes first
		return
	}
	if !slices.ContainsFunc(c.held(), chat.isOurs) {
		chat.heldSince = time.Time{}
		c.untell(chat, "resume")
		if chat.StoppedAt == 0 {
			c.untell(chat, "waiting")
		}
		return
	}
	if chat.heldSince.IsZero() {
		chat.heldSince = now
	}
	last := c.runs[c.latest(func(run t3.Run) bool { return run.Status != "queued" })]
	why := ""
	switch {
	case last.Status == "interrupted", last.ID != "" && last.ID == c.stopped:
		why = ", because the turn was stopped"
	case last.Status == "failed":
		why = ", because the turn before it failed"
	case last.Status == "cancelled", last.RestartContinuationOfRunID != "", c.wasLost:
		why = ", because T3 restarted"
	case now.Sub(chat.heldSince) < reasonPatience:
		return
	}
	c.tellWaiting(chat, why)
}

func (c *conversation) tellWaiting(chat *chatState, why string) {
	c.tell(chat, "waiting", chat.Route, "What was still waiting is held back"+why+". It goes first when you write again.")
}

func (c *conversation) lastWords(run string) (last t3.TurnItem) {
	for _, item := range c.items {
		if item.Type == "assistant_message" && item.RunID == run && item.Status == "completed" && item.Text != "" &&
			(last.ID == "" || item.Ordinal > last.Ordinal || item.Ordinal == last.Ordinal && item.ID > last.ID) {
			last = item
		}
	}
	return last
}

func (c *conversation) failure(run string) string {
	last := c.lastError(run)
	return "The turn failed: " + cmp.Or(last.Failure.Message, "T3 gives no reason.") + c.limitOf(last)
}

func (c *conversation) lastError(run string) (last t3.TurnItem) {
	for _, item := range c.items {
		if item.Type == "error" && item.RunID == run && item.Ordinal >= last.Ordinal {
			last = item
		}
	}
	return last
}

// limitOf says which usage limit ended a turn and until when, as far as T3 knows. T3 names no limit with the failure,
// so it is the one that ends at the same time.
func (c *conversation) limitOf(item t3.TurnItem) string {
	ends, err := time.Parse(time.RFC3339, item.Failure.ResetAt)
	if err != nil || !isLimit(item) {
		return ""
	}
	windows := slices.DeleteFunc(slices.Clone(c.limits), func(w window) bool {
		resets, err := time.Parse(time.RFC3339, w.ResetsAt)
		return err != nil || resets.Sub(ends).Abs() >= time.Minute
	})
	if len(windows) > 1 {
		windows = slices.DeleteFunc(windows, func(w window) bool { return w.UsedPercent < 100 })
	}
	name := ""
	if len(windows) == 1 {
		name = " “" + windows[0].Label + "”"
	}
	return "\nThe limit" + name + " ends on " + ends.Local().Format(limitEnds)
}

func isLimit(item t3.TurnItem) bool {
	return item.Type == "error" && item.Status != "running" && item.Failure.Class == "usage_limit"
}

// follow acts on what happens within a run.
func (c *conversation) follow(chat *chatState, item t3.TurnItem, now time.Time) {
	if _, isOpen := c.Open[item.RunID]; !isOpen || slices.Contains(chat.Said, item.ID) {
		return
	}
	isDone := item.Status == "completed"
	switch {
	case item.Type == "error" && item.Status == "running":
		if c.retrying[item.RunID].IsZero() {
			c.retrying[item.RunID] = now
		}
	case item.Type == "error":
		delete(c.retrying, item.RunID)
	case !isDone || c.isMuted || c.turnOf(chat, item.RunID) != chatTurn:
	case item.Type == "dynamic_tool" && strings.HasSuffix(item.ToolName, "send_to_user"):
		var input struct{ Message string }
		_ = json.Unmarshal(item.Input, &input)
		line, _ := written(input.Message)
		to := c.target(chat, item.RunID)
		if remember(&chat.Said, item.ID); to == chat || !slices.Contains(to.Said, item.ID) {
			remember(&to.Said, item.ID)
			c.answer(chat, to, item.RunID, line)
		} else {
			c.asksToo(chat, to, item.RunID)
		}
	case item.Type == "compaction" && c.isCompact(chat, item.RunID):
		remember(&chat.Said, item.ID)
		c.say(chat, "Compacted.")
	}
}

// isCompact says whether the chat asked for a compaction with this run.
func (c *conversation) isCompact(chat *chatState, run string) bool {
	message := c.messages[c.runs[run].UserMessageID]
	return strings.EqualFold(message.Text, compact) && chat.isOurs(message.ID)
}

// tick looks for what should have happened by now.
func (c *conversation) tick(now time.Time) {
	c.noteTakenBack() // after a restart the view has them already
	if !c.Anew.IsZero() && c.isCurrent && now.Sub(c.Anew) >= cmp.Or(c.anewWait, reasonPatience) {
		c.Anew, c.isChanged = time.Time{}, true
		if len(c.Chats) > 0 {
			c.say(c.Chats[0], beganAnew)
		}
	}
	for _, chat := range c.Chats {
		c.noteHeld(chat, now)
		for run, since := range c.retrying {
			if key := "retry:" + run; now.Sub(since) >= retryPatience && !slices.Contains(chat.Said, key) && c.turnOf(chat, run) == chatTurn {
				remember(&chat.Said, key)
				c.sayOf(chat, run, "", "The model can't be reached; T3 keeps trying.")
			}
		}
	}
	for id := range c.Open {
		if c.runs[id].Status != "cancelled" {
			continue
		}
		if run := c.messages[c.runs[id].UserMessageID].RunID; run != "" && run != id { // it left the queue for the turn at work
			c.closeRun(id)
			continue
		}
		patience := resumePatience
		if c.removed[id] {
			patience = reasonPatience
		}
		if c.cutOff[id].IsZero() || c.hasOpenRequest() { // a question outlives a restart, and its answer goes on
			c.cutOff[id] = now
		}
		if now.Sub(c.cutOff[id]) < patience {
			continue
		}
		c.closeRun(id)
		for _, chat := range c.Chats {
			if isChat := c.turnOf(chat, id) == chatTurn; isChat && c.removed[id] {
				c.sayOf(chat, id, "", "A message that was waiting was taken out of the queue in T3.")
			} else if isChat {
				c.sayOf(chat, id, "", "T3 cut this turn off and didn't go on with it. Send your message again if you still need it.")
			}
		}
	}
}

func (c *conversation) hasOpenRequest() bool {
	for _, request := range c.requests {
		if request.Status == "pending" {
			return true
		}
	}
	return false
}

// isTyping says whether the thread works for the chat right now. One that waits for the owner's answer doesn't.
func (c *conversation) isTyping(chat *chatState) bool {
	run := c.latest(isAtWork)
	return run != "" && !c.isMuted && !c.hasOpenRequest() && c.turnOf(chat, run) == chatTurn
}

// send puts a message into a chat's outbox, if the thread still has the chat.
func (c *conversation) send(chat *chatState, message outgoing) {
	if c.has(chat) {
		chat.Outbox, c.isChanged = append(chat.Outbox, message), true
	}
}

// hears returns the chat that gets C3's own lines about one. A board is a page, and keeps none of them, so Telegram or
// the web chat does if the thread has it.
func (c *conversation) hears(chat *chatState) *chatState {
	if chat.isBoard() && c.has(chat) && !c.Chats[0].isBoard() {
		return c.Chats[0]
	}
	return chat
}

// say puts a line of C3's own into the outbox. Where guests read the chat, the owner gets it instead.
func (c *conversation) say(chat *chatState, text string) { c.sayWith(chat, "", text) }

// sayWith is say, but the line comes as an offer's card if C3 can offer that by then.
func (c *conversation) sayWith(chat *chatState, offer, text string) {
	to := c.hears(chat)
	if to != chat {
		text = "About " + chat.selector() + ":\n" + text
	}
	c.send(to, outgoing{Text: text, IsNotice: true, Offer: offer})
}

// sayOf says how it goes with a run to a chat that asked for it, but not twice in one chat.
func (c *conversation) sayOf(chat *chatState, run, offer, text string) {
	to := c.hears(chat)
	first := slices.IndexFunc(c.Chats, func(other *chatState) bool { return c.hears(other) == to && c.turnOf(other, run) != deskTurn })
	if to == chat || first >= 0 && c.Chats[first] == chat {
		c.sayWith(chat, offer, text)
	}
}

// tell says something once, until what it is about changes, and not for a board where it is said already.
func (c *conversation) tell(chat *chatState, about, what, text string) {
	if chat.Told[about] == what || !c.has(chat) {
		return
	}
	chat.Told[about], c.isChanged = what, true
	if to := c.hears(chat); text != "" && (to == chat || to.Told[about] != what) {
		if c.say(chat, text); to == chat {
			chat.Outbox[len(chat.Outbox)-1].About = about
		}
	}
}

// untell lets tell say it again.
func (c *conversation) untell(chat *chatState, about string) {
	if _, isTold := chat.Told[about]; isTold {
		delete(chat.Told, about)
		c.isChanged = true
	}
}

var (
	threadLink = regexp.MustCompile(`\[([^\]]*)\]\(t3-thread://[^)\s]*\)`)
	localImage = regexp.MustCompile(`!\[[^\]]*\]\((/[^)\s]+)\)`)
)

const (
	fileRule = "To send files of the project folder to this chat without a question, also when you have used `reply`, end your last message with one line for each, exactly `[📎 report.pdf](/absolute/path/report.pdf)`, at most 10."
	tapRule  = "To send a file or an image to this chat, use C3's `reply` tool; guests may read here, so the user may be asked first."
)

const stayedText = "The answer to this stayed at the computer."

// answersFor is the chat that gets the answers for one: output, if the owner chose that, guests don't read it and it
// isn't going. A board's stay on the board.
func answersFor(chat, output *chatState) *chatState {
	if output == nil || chat.isBoard() || output.mayHaveGuests() || output.isLeaving {
		return chat
	}
	return output
}

// target is answersFor in a run. What a guest's or a page's words are behind stays where they came from. If a chat that
// wrote is lost, none gets it.
func (c *conversation) target(chat *chatState, run string) *chatState {
	if _, isBound := c.boundTo(run); isBound || c.isLost(chat, run) {
		return chat
	}
	return answersFor(chat, c.chatAt(c.Output))
}

// asksToo notes that an answer on its way to a chat is for one more.
func (c *conversation) asksToo(chat, to *chatState, run string) {
	for i := range slices.Backward(to.Outbox) {
		if line := &to.Outbox[i]; line.Run == run && line.IsShared && to != chat {
			line.For, c.isChanged = append(line.For, chat.Route), true
			return
		}
	}
}

// passOn gives those who asked the answer that another chat was to get for them, and can't.
func (c *conversation) passOn(line outgoing) {
	for _, route := range line.For {
		if asker := c.chatAt(route); asker != nil {
			c.answer(asker, asker, line.Run, outgoing{Text: line.Text, Images: line.Images, Files: line.Files})
		}
	}
}

// answer passes on what the agent wrote in a run that a chat asked for. If somebody typed into that run in T3, or wrote
// to it from another chat, it may be an answer to them, so guests get one line instead; that goes for a run too that C3
// doesn't know any more. Everybody gets the line if the thread has lost that other chat.
func (c *conversation) answer(chat, to *chatState, run string, line outgoing) {
	isLost := c.isLost(chat, run)
	if _, isKnown := c.runs[run]; isKnown && !isLost && to == chat && !c.holds(run, func(message t3.Message) bool { return isTyped(message) || chat.isForeign(message) }, map[string]bool{}) {
		c.forward(chat, run, line)
		return
	}
	instead, key := stayedText, "stayed:"+run
	if to != chat {
		instead = "" // its guests asked for nothing
	} else if slices.Contains(chat.Said, key) {
		instead = ""
	} else {
		remember(&chat.Said, key)
	}
	before := len(to.Outbox)
	switch {
	case !isLost && !to.HasGuests:
		if c.forward(to, run, line); len(to.Outbox) > before { // only the broker knows whether this is a chat for guests
			line := &to.Outbox[before]
			if line.IsShared, line.ForGuests = true, instead; to != chat {
				line.For = []string{chat.Route}
			}
		}
	case instead != "":
		to.Outbox = append(to.Outbox, outgoing{Text: instead, ReplyTo: c.askedOn(to, run)})
	}
	c.isChanged = true
}

// isLost says whether a chat that the thread has lost wrote into a run.
func (c *conversation) isLost(chat *chatState, run string) bool {
	return c.holds(run, func(message t3.Message) bool { return chat.isForeign(message) && c.chatOfID(message.ID) == nil }, map[string]bool{})
}

// askedOn is the last message on a board that went into a run, or into one that it goes on with: an answer on a board
// shows only as a reply to one.
func (c *conversation) askedOn(chat *chatState, run string) int64 {
	last := -1
	if chat.isBoard() {
		c.holds(run, func(message t3.Message) bool {
			last = max(last, slices.IndexFunc(chat.Asked, func(one asked) bool { return one.Message == message.ID }))
			return false
		}, map[string]bool{})
	}
	if last < 0 {
		return 0
	}
	return chat.Asked[last].ID
}

// written is what an agent wrote, as a chat gets it. T3's own links mean nothing there, and its images go along. So do the
// files that its last lines name, each as `[📎 name](/path)`; the chat sees their real names. files is what goes of it when
// the chat has an answer already: these alone.
func written(text string) (line, files outgoing) {
	lines := strings.Split(text, "\n")
	var paths, others []string
	for ; len(lines) > 0; lines = lines[:len(lines)-1] {
		last := strings.TrimRight(lines[len(lines)-1], " \t\r")
		_, path, _ := strings.Cut(last, "](")
		path, isWhole := strings.CutSuffix(path, ")")
		if isWhole && strings.HasPrefix(last, "[📎") && filepath.IsAbs(path) && !strings.Contains(path, "](") && !strings.Contains(path, ") (") {
			paths = append(paths, filepath.Clean(path))
		} else if last != "" {
			break
		}
	}
	for _, path := range slices.Backward(paths) {
		switch {
		case slices.Contains(files.Files, path):
		case len(files.Files) == 10:
			others = append(others, path)
		default:
			files.Files = append(files.Files, path)
			files.Text += "\n📎 " + filepath.Base(path)
		}
	}
	if others != nil {
		files.Text += "\n" + without("Only 10 files go at a time", others...)
	}
	text = threadLink.ReplaceAllString(strings.Join(lines, "\n"), "$1")
	text = strings.TrimSpace(localImage.ReplaceAllStringFunc(text, func(image string) string {
		line.Images = append(line.Images, localImage.FindStringSubmatch(image)[1])
		return ""
	}))
	line.Text, line.Files = strings.TrimSpace(text+files.Text), files.Files
	if line.Images != nil {
		files.Text += "\n" + without("Also in T3", line.Images...)
	}
	files.Text = strings.TrimSpace(files.Text)
	return line, files
}

func (o outgoing) isEmpty() bool { return o.Text == "" && len(o.Images)+len(o.Files) == 0 }

func (c *conversation) forward(chat *chatState, run string, line outgoing) {
	if line.ReplyTo, line.Run = c.askedOn(chat, run), run; !line.isEmpty() {
		chat.Outbox, c.isChanged = append(chat.Outbox, line), true
	}
}

// isInside says whether path is a file under folder, wherever links lead.
func isInside(path, folder string) bool {
	path, err := filepath.EvalSymlinks(path)
	if err != nil {
		return false
	}
	if folder, err = filepath.EvalSymlinks(folder); err != nil {
		return false
	}
	relative, err := filepath.Rel(folder, path)
	info, statError := os.Stat(path)
	return err == nil && filepath.IsLocal(relative) && statError == nil && info.Mode().IsRegular()
}
