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
	hasGuest map[string]bool     // the runs that a guest's went into
	removed  map[string]bool     // those that left T3's queue without a turn of their own
}

func newView() view {
	return view{runs: map[string]t3.Run{}, messages: map[string]t3.Message{}, requests: map[string]t3.Request{},
		items: map[string]t3.TurnItem{}, agents: map[string]t3.ProviderThread{}, fromChat: map[string][]string{}, hasGuest: map[string]bool{}, removed: map[string]bool{}}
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
		if strings.HasPrefix(r.ID, messagePrefix+guestMark) {
			v.hasGuest[r.RunID] = true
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
	startedBy  map[string][]string  // as in Open, but kept for runs that ended
	retrying   map[string]time.Time // since when T3 has been trying to reach the model, by run
	cutOff     map[string]time.Time // since when a run has been cancelled
	isChanged  bool                 // the state must be saved
	isCurrent  bool                 // T3 tells about the thread as it happens
	stopped    string               // the run that the chat stopped last
	isStopping bool                 // and T3 hasn't answered yet
	stops      int                  // how often it stopped one
	queued     string               // the last message that was to have a turn of its own, until T3 shows it
	unseen     []string             // the guests' messages that T3 took and hasn't shown yet
	heldSince  time.Time            // T3 holds a chat message back
	wasLost    bool                 // T3 went away since the last run began
	moves      int                  // how often the thread got another chat
	limits     []window             // of the agent's account, as they were when a turn last ran into one

	threadWords    int  // how often T3 has told of the thread itself, with its mode
	canAskOwner    bool // this broker lets nobody but the owner answer the owner's question
	hasAskedBroker bool // whether it does, for a question from before
}

func newConversation(state *threadState) *conversation {
	for _, chat := range state.Chats {
		chat.isRefused, chat.unsent = map[string]bool{}, map[string]int{}
	}
	return &conversation{view: newView(), threadState: state, startedBy: maps.Clone(state.Open), retrying: map[string]time.Time{}, cutOff: map[string]time.Time{}}
}

// taskRuns are the runs that started the background tasks still pending. After a restart the view already has what
// became of them later, so it doesn't count here.
func (c *conversation) taskRuns() []string {
	runs := []string{}
	for _, tasks := range c.TasksOf {
		for _, task := range tasks {
			run := cmp.Or(task.RunID, c.items[task.ItemID].RunID)
			if run != "" && !slices.Contains(runs, run) {
				runs = append(runs, run)
			}
		}
	}
	return runs
}

// notePending notes an agent's background tasks as T3 tells of them.
func (c *conversation) notePending(agent t3.ProviderThread) {
	if tasks := agent.PendingBackgroundTasks; !slices.Equal(tasks, c.TasksOf[agent.ID]) {
		c.TasksOf[agent.ID], c.isChanged = tasks, true
	}
}

// turnOf follows a run that T3 started back to the ones a person started. A turn of another chat is no chat turn.
func (c *conversation) turnOf(chat *chatState, run string) turn {
	return c.trace(chat, run, map[string]bool{})
}

func (c *conversation) trace(chat *chatState, id string, seen map[string]bool) turn {
	run := c.runs[id]
	request, isLateAnswer := strings.CutPrefix(run.UserMessageID, answerPrefix)
	if c.hasChat(chat, id) || chat.isOurs(run.UserMessageID) || c.wasAnsweredInChat(chat, id) ||
		isLateAnswer && slices.Contains(chat.Answers, request) {
		return chatTurn
	}
	if seen[id] {
		return deskTurn
	}
	seen[id] = true
	turns := map[turn]bool{}
	for _, parent := range c.parents(run) {
		turns[c.trace(chat, parent, maps.Clone(seen))] = true
	}
	switch {
	case turns[mixedTurn], turns[chatTurn] && turns[deskTurn]:
		return mixedTurn
	case turns[chatTurn]:
		return chatTurn
	}
	return deskTurn
}

// arrived notes that the thread's chat is another one now. What began for the former stays out of it: what waits to be
// sent is dropped, and T3 keeps the answers to messages that carry the other chat's mark.
func (c *conversation) arrived(chat *chatState, route string) {
	if chat.Route == route {
		return
	}
	if chat.Route != "" {
		chat.Outbox, chat.Pending, chat.Answers, chat.Given, chat.CameAt, chat.StoppedAt, chat.HasGuests = nil, "", nil, nil, nil, 0, false
		chat.Said = slices.DeleteFunc(chat.Said, func(key string) bool { return strings.HasPrefix(key, cardMark) }) // it is asked again here
		c.Trying, c.Closed = nil, nil
		c.endYes()
		for _, about := range []string{"held", "waiting", "resume", "away", "raise", "terminal"} {
			delete(chat.Told, about)
		}
		c.moves++
	}
	chat.Route, c.isChanged = route, true
}

// chatMark ends the id of each message from a chat, so that its answer goes to no other.
func chatMark(chat string) string {
	if chat == "" {
		return ""
	}
	return "." + digest(chat)[:8]
}

// isOurs says whether a message in T3 came from this chat.
func (chat *chatState) isOurs(message string) bool {
	_, mark, isMarked := strings.Cut(message, ".")
	return strings.HasPrefix(message, messagePrefix) && (!isMarked || chat.Route == "" || "."+mark == chatMark(chat.Route))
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
	for _, message := range c.messages {
		if message.RunID == run && isKind(message) {
			return true
		}
	}
	return slices.ContainsFunc(c.parents(c.runs[run]), func(parent string) bool { return c.holds(parent, isKind, seen) })
}

// isTyped says whether somebody wrote a message in T3 itself.
func isTyped(message t3.Message) bool {
	return message.CreatedBy == "user" && !strings.HasPrefix(message.ID, messagePrefix) && !strings.HasPrefix(message.ID, answerPrefix) &&
		!(strings.HasPrefix(message.ID, feedbackPrefix) && slices.Contains([]string{whyDenied, whyOvertaken, whyOwn}, message.Text))
}

// isForeign says whether a message came from another chat, such as one that the thread had before.
func (chat *chatState) isForeign(message t3.Message) bool {
	return strings.HasPrefix(message.ID, messagePrefix) && !chat.isOurs(message.ID)
}

// parents are the runs that a run goes on with. One that a person started has none.
func (c *conversation) parents(run t3.Run) []string {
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
// One that a guest's message went into is the guest's: his words may be behind anything the agent does in it.
func (c *conversation) isPersonal(run string) bool {
	message, isKnown := c.messages[c.runs[run].UserMessageID]
	return isKnown && message.CreatedBy == "user" && message.ScheduledTaskID == "" && !c.hasGuest[run]
}

// currentRun is the run at work, or the last one.
func (c *conversation) currentRun() string {
	return cmp.Or(c.latest(isAtWork), c.latest(func(run t3.Run) bool { return run.Status != "queued" }))
}

func isAtWork(run t3.Run) bool {
	return slices.Contains([]string{"preparing", "starting", "running", "waiting"}, run.Status)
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

// isReplied says whether the agent answered the last chat message of a run itself, in this run or before a
// restart or a usage limit cut it. A message that came later but went into another run changes nothing. A
// reply before background work ended doesn't count: that result is still news. Nor does one from Antigravity, which
// is told to use C3's tool only for files and to write its answer as its last message.
func (c *conversation) isReplied(chat *chatState, run string) bool {
	if c.agents[c.runs[run].ProviderThreadID].Driver == "antigravity" {
		return false
	}
	for seen := map[string]bool{}; run != "" && !seen[run]; run = continued(c.runs[run]) {
		if c.messages[chat.Pending].RunID == run && !c.isTooLate(chat.Pending, run) {
			return false
		}
		if chat.Replied == run {
			return true
		}
		seen[run] = true
	}
	return false
}

// isTooLate says whether a message came into a run after the agent's last words there, which only close a reply it
// made with C3's tool. T3 gives such a message a turn of its own once the run is over.
func (c *conversation) isTooLate(message, run string) bool {
	last := c.lastWords(run).Ordinal
	var asked, replied, came int64
	for _, item := range c.items {
		switch {
		case item.RunID != run:
		case item.Type == "user_message" && item.MessageID == message:
			came = item.Ordinal
		case item.Type == "user_message" && item.Ordinal < last:
			asked = max(asked, item.Ordinal)
		case item.Type == "dynamic_tool" && item.Status == "completed" && item.Ordinal < last && slices.Contains(toolNames("reply"), item.ToolName):
			replied = max(replied, item.Ordinal)
		}
	}
	return came > last && last > 0 && replied > asked
}

// apply takes in what T3 tells. What happened before the thread was connected causes nothing.
func (c *conversation) apply(update t3.Update, now time.Time) {
	chat, isFirst := c.chat(), c.Sequence == 0
	if update.Snapshot {
		c.view, c.TasksOf = newView(), nil
	}
	if c.TasksOf == nil {
		c.TasksOf, c.isChanged = map[string][]t3.Task{}, true
		for _, agent := range c.agents {
			c.notePending(agent)
		}
	}
	var runs []t3.Run
	var items []t3.TurnItem
	for _, event := range update.Events {
		if event.Record == nil {
			continue
		}
		c.put(event.Record)
		switch record := event.Record.(type) {
		case *t3.Thread:
			c.threadWords++
			if a := c.Access; a != nil && a.IsUntold && !a.IsShown && record.RuntimeMode == a.Low {
				a.IsShown, c.isChanged = true, true
			}
		case *t3.ProviderThread:
			c.notePending(*record)
		case *t3.Run:
			runs = append(runs, *record)
		case *t3.TurnItem:
			items = append(items, *record)
		}
	}
	slices.SortFunc(runs, func(a, b t3.Run) int { return cmp.Compare(a.Ordinal, b.Ordinal) })
	for _, run := range runs {
		c.begin(run, isFirst)
	}
	for _, item := range items {
		c.follow(chat, item, now)
	}
	for _, run := range runs {
		c.end(chat, run)
		if run.UserMessageID == c.queued {
			c.queued = ""
		}
	}
	c.unseen = slices.DeleteFunc(c.unseen, c.isShown)
	c.noteHeld(chat, now)
	if run := c.latest(isAtWork); c.thread.RuntimeMode == "full-access" && run != "" && run != c.FullRun {
		c.FullRun, c.isChanged = run, true
	}
	if update.Sequence > 0 {
		c.Sequence = update.Sequence
	}
	c.isChanged = c.isChanged || isFirst
}

func (c *conversation) begin(run t3.Run, isFirst bool) {
	if run.Ordinal <= c.LastRun {
		return
	}
	c.LastRun, c.isChanged, c.wasLost = run.Ordinal, true, false
	for id := range c.Open { // the thread went on, so nobody waits for one that was cut off
		if c.runs[id].Status == "cancelled" {
			delete(c.Open, id)
		}
	}
	if isFirst && isOver(run) {
		return
	}
	c.Open[run.ID] = c.taskRuns()
	c.startedBy[run.ID] = c.Open[run.ID]
}

func isOver(run t3.Run) bool {
	return slices.Contains([]string{"completed", "failed", "interrupted", "cancelled", "rolled_back"}, run.Status)
}

// end acts on the first word that a run is over; T3 repeats it.
func (c *conversation) end(chat *chatState, run t3.Run) {
	if _, isOpen := c.Open[run.ID]; !isOpen || !isOver(run) || run.Status == "cancelled" { // tick looks after the last
		return
	}
	turn := c.turnOf(chat, run.ID)
	delete(c.Open, run.ID)
	delete(c.retrying, run.ID)
	c.isChanged = true
	switch {
	case turn == deskTurn || c.isMuted:
	case run.Status == "failed":
		c.sayWith(chat, c.cardID(run.ID, goOnButton), c.failure(run.ID))
	case run.Status == "interrupted" && run.ID != c.stopped:
		c.say(chat, "The turn was stopped.")
	case run.Status != "completed":
	case turn == mixedTurn:
		c.say(chat, "Something in the background finished; see T3.")
	case !c.isReplied(chat, run.ID):
		if answer := c.lastAnswer(run.ID); answer != "" {
			c.answer(chat, run.ID, answer)
		} else if (c.hasChat(chat, run.ID) || continued(run) != "") && !c.hasSpoken(chat, run.ID) && !slices.Contains(c.taskRuns(), run.ID) && !c.hasPlan(run.ID) {
			c.say(chat, "Done, without an answer.")
		}
	}
	if turn == chatTurn && !c.isMuted && run.Status == "completed" && c.hasPlan(run.ID) {
		c.say(chat, planText)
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
	return chat.Replied == run || slices.ContainsFunc(chat.Said, func(item string) bool { return c.items[item].RunID == run })
}

// isQueueing says whether a chat message waits in T3 for a turn of its own. What comes after it must not go into
// the turn at work. A guest's holds up nobody else.
func (c *conversation) isQueueing(chat *chatState) bool {
	for _, run := range c.runs {
		if run.Status == "queued" && run.SteerWhenReadyRunID == "" && chat.isOurs(run.UserMessageID) && !isGuests(run.UserMessageID) {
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

// isShown says whether T3 has shown a guest's message that it took, and the turn that it waits for.
func (c *conversation) isShown(message string) bool {
	_, isThere := c.messages[message]
	return isThere && c.hasRunOf(message)
}

func isGuests(message string) bool { return strings.HasPrefix(message, messagePrefix+guestMark) }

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
		c.heldSince = time.Time{}
		c.untell(chat, "resume")
		if chat.StoppedAt == 0 {
			c.untell(chat, "waiting")
		}
		return
	}
	if c.heldSince.IsZero() {
		c.heldSince = now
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
	case now.Sub(c.heldSince) < reasonPatience:
		return
	}
	c.tellWaiting(chat, why)
}

func (c *conversation) tellWaiting(chat *chatState, why string) {
	c.tell(chat, "waiting", "held", "What was still waiting is held back"+why+". It goes first when you write again.")
}

func (c *conversation) lastAnswer(run string) string { return c.lastWords(run).Text }

func (c *conversation) lastWords(run string) (last t3.TurnItem) {
	for _, item := range c.items {
		if item.Type == "assistant_message" && item.RunID == run && item.Status == "completed" && item.Text != "" && item.Ordinal >= last.Ordinal {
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
		remember(&chat.Said, item.ID)
		c.answer(chat, item.RunID, input.Message)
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
	chat := c.chat()
	c.noteHeld(chat, now)
	for run, since := range c.retrying {
		if key := "retry:" + run; now.Sub(since) >= retryPatience && !slices.Contains(chat.Said, key) && c.turnOf(chat, run) == chatTurn {
			remember(&chat.Said, key)
			c.say(chat, "The model can't be reached; T3 keeps trying.")
		}
	}
	for id := range c.Open {
		if c.runs[id].Status != "cancelled" {
			continue
		}
		if run := c.messages[c.runs[id].UserMessageID].RunID; run != "" && run != id { // it left the queue for the turn at work
			delete(c.Open, id)
			c.isChanged = true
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
		delete(c.Open, id)
		c.isChanged = true
		if isChat := c.turnOf(chat, id) == chatTurn; isChat && c.removed[id] {
			c.say(chat, "A message that was waiting was taken out of the queue in T3.")
		} else if isChat {
			c.say(chat, "T3 cut this turn off and didn't go on with it. Send your message again if you still need it.")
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

// say puts a line of C3's own into the outbox. Where guests read the chat, the owner gets it instead.
func (c *conversation) say(chat *chatState, text string) {
	chat.Outbox = append(chat.Outbox, outgoing{Text: text, IsNotice: true})
	c.isChanged = true
}

// sayWith is say, but the line comes as an offer's card if C3 can offer that by then.
func (c *conversation) sayWith(chat *chatState, offer, text string) {
	c.say(chat, text)
	chat.Outbox[len(chat.Outbox)-1].Offer = offer
}

// tell says something once, until what it is about changes.
func (c *conversation) tell(chat *chatState, about, what, text string) {
	if chat.Told[about] == what {
		return
	}
	chat.Told[about], c.isChanged = what, true
	if text != "" {
		c.say(chat, text)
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

const stayedText = "The answer to this stayed at the computer."

// answer passes on what the agent wrote in a run. If somebody typed into that run in T3 it may be an answer to them,
// so guests get one line instead; and so does everybody if it holds a message from another chat.
func (c *conversation) answer(chat *chatState, run, text string) {
	isForeign := c.holds(run, chat.isForeign, map[string]bool{})
	if !isForeign && !c.holds(run, isTyped, map[string]bool{}) {
		c.forward(chat, text)
		return
	}
	instead, key := stayedText, "stayed:"+run
	if slices.Contains(chat.Said, key) {
		instead = ""
	} else {
		remember(&chat.Said, key)
	}
	before := len(chat.Outbox)
	switch {
	case !isForeign && !chat.HasGuests:
		if c.forward(chat, text); len(chat.Outbox) > before { // only the broker knows whether this is a chat for guests
			chat.Outbox[before].IsShared, chat.Outbox[before].ForGuests = true, instead
		}
	case instead != "":
		chat.Outbox = append(chat.Outbox, outgoing{Text: instead})
	}
	c.isChanged = true
}

// forward passes on what the agent wrote. T3's own links mean nothing in a chat, and of the files it
// names only images inside the thread's folder go along.
func (c *conversation) forward(chat *chatState, text string) {
	var images []string
	text = localImage.ReplaceAllStringFunc(threadLink.ReplaceAllString(text, "$1"), func(link string) string {
		path := localImage.FindStringSubmatch(link)[1]
		if !isInside(path, c.Folder) {
			return "(image: " + path + ")"
		}
		images = append(images, path)
		return ""
	})
	if text = strings.TrimSpace(text); text == "" && images == nil {
		return
	}
	chat.Outbox = append(chat.Outbox, outgoing{Text: text, Images: images})
	c.isChanged = true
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
