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
	messagePrefix = "c3:msg:"       // of the ids C3 gives its messages in T3
	guestMark     = "guest:"        // follows it when a guest wrote one of them
	answerPrefix  = "async-answer:" // T3's, of an answer that came after a restart
	compact       = "/compact"

	retryPatience  = 2 * time.Minute // how long T3 may try to reach the model before the chat is told
	resumePatience = time.Minute     // and take to go on with a run that its restart cut off
)

// view is a thread as T3 last told it.
type view struct {
	thread   t3.Thread
	runs     map[string]t3.Run
	messages map[string]t3.Message
	requests map[string]t3.Request
	items    map[string]t3.TurnItem
	agents   map[string]t3.ProviderThread
	hasChat  map[string]bool // the runs that a chat message went into
	hasGuest map[string]bool // and those that a guest's went into
}

func newView() view {
	return view{runs: map[string]t3.Run{}, messages: map[string]t3.Message{}, requests: map[string]t3.Request{},
		items: map[string]t3.TurnItem{}, agents: map[string]t3.ProviderThread{}, hasChat: map[string]bool{}, hasGuest: map[string]bool{}}
}

func (v *view) put(record any) {
	switch r := record.(type) {
	case *t3.Thread:
		v.thread = *r
	case *t3.Run:
		v.runs[r.ID] = *r
	case *t3.Message:
		v.messages[r.ID] = *r
		if strings.HasPrefix(r.ID, messagePrefix) {
			v.hasChat[r.RunID] = true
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

// taskRuns are the runs that started the background tasks still pending.
func (v *view) taskRuns() []string {
	runs := []string{}
	for _, agent := range v.agents {
		for _, task := range agent.PendingBackgroundTasks {
			run := cmp.Or(task.RunID, v.items[task.ItemID].RunID)
			if run != "" && !slices.Contains(runs, run) {
				runs = append(runs, run)
			}
		}
	}
	return runs
}

// turn says who a run answers.
type turn int

const (
	deskTurn  turn = iota // the person at T3, or nobody
	chatTurn              // the chat
	mixedTurn             // background work of a desk turn and of a chat turn together
)

// conversation follows one thread and decides what goes to its chat. It does no input or output but to
// look at the files of images.
type conversation struct {
	view
	*threadState
	isMuted   bool                 // T3 leaves out what C3 needs to tell whose turn it is
	startedBy map[string][]string  // as in Open, but kept for runs that ended
	retrying  map[string]time.Time // since when T3 has been trying to reach the model, by run
	cutOff    map[string]time.Time // since when a run has been cancelled
	isChanged bool                 // the state must be saved
	isCurrent bool                 // T3 tells about the thread as it happens
	stopped   string               // the run that the chat stopped last
}

func newConversation(state *threadState) *conversation {
	return &conversation{view: newView(), threadState: state, startedBy: maps.Clone(state.Open), retrying: map[string]time.Time{}, cutOff: map[string]time.Time{}}
}

// turnOf follows a run that T3 started back to the ones a person started.
func (c *conversation) turnOf(run string) turn { return c.trace(run, map[string]bool{}) }

func (c *conversation) trace(id string, seen map[string]bool) turn {
	run := c.runs[id]
	request, isLateAnswer := strings.CutPrefix(run.UserMessageID, answerPrefix)
	if c.hasChat[id] || strings.HasPrefix(run.UserMessageID, messagePrefix) || c.wasAnsweredInChat(id) ||
		isLateAnswer && slices.Contains(c.Answers, request) {
		return chatTurn
	}
	if seen[id] {
		return deskTurn
	}
	seen[id] = true
	turns := map[turn]bool{}
	for _, parent := range c.parents(run) {
		turns[c.trace(parent, maps.Clone(seen))] = true
	}
	switch {
	case turns[mixedTurn], turns[chatTurn] && turns[deskTurn]:
		return mixedTurn
	case turns[chatTurn]:
		return chatTurn
	}
	return deskTurn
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
func (c *conversation) wasAnsweredInChat(run string) bool {
	return slices.ContainsFunc(c.Answers, func(request string) bool {
		for _, item := range c.items {
			if item.Type == "user_input_request" && item.RequestID == request && item.RunID == run {
				return true
			}
		}
		return false
	})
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
// reply before background work ended doesn't count: that result is still news.
func (c *conversation) isReplied(run string) bool {
	for seen := map[string]bool{}; run != "" && !seen[run]; run = continued(c.runs[run]) {
		if c.messages[c.Pending].RunID == run {
			return false
		}
		if c.Replied == run {
			return true
		}
		seen[run] = true
	}
	return false
}

// apply takes in what T3 tells. What happened before the thread was connected causes nothing.
func (c *conversation) apply(update t3.Update, now time.Time) {
	isFirst := c.Sequence == 0
	if update.Snapshot {
		c.view = newView()
	}
	var runs []t3.Run
	var items []t3.TurnItem
	for _, event := range update.Events {
		if event.Record == nil {
			continue
		}
		c.put(event.Record)
		switch record := event.Record.(type) {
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
		c.follow(item, now)
	}
	for _, run := range runs {
		c.end(run)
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
	c.LastRun, c.isChanged = run.Ordinal, true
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
func (c *conversation) end(run t3.Run) {
	if _, isOpen := c.Open[run.ID]; !isOpen || !isOver(run) || run.Status == "cancelled" { // tick looks after the last
		return
	}
	turn := c.turnOf(run.ID)
	delete(c.Open, run.ID)
	delete(c.retrying, run.ID)
	c.isChanged = true
	switch {
	case turn == deskTurn || c.isMuted:
	case run.Status == "failed":
		c.say("The turn failed: " + c.failure(run.ID))
	case run.Status != "completed":
	case turn == mixedTurn:
		c.say("Something in the background finished; see T3.")
	case !c.isReplied(run.ID):
		c.forward(c.lastAnswer(run.ID))
	}
}

func (c *conversation) lastAnswer(run string) string {
	var last t3.TurnItem
	for _, item := range c.items {
		if item.Type == "assistant_message" && item.RunID == run && item.Status == "completed" && item.Text != "" && item.Ordinal >= last.Ordinal {
			last = item
		}
	}
	return last.Text
}

func (c *conversation) failure(run string) string {
	var last t3.TurnItem
	for _, item := range c.items {
		if item.Type == "error" && item.RunID == run && item.Ordinal >= last.Ordinal {
			last = item
		}
	}
	return cmp.Or(last.Failure.Message, "T3 gives no reason.")
}

// follow acts on what happens within a run.
func (c *conversation) follow(item t3.TurnItem, now time.Time) {
	if _, isOpen := c.Open[item.RunID]; !isOpen || slices.Contains(c.Said, item.ID) {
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
	case !isDone || c.isMuted || c.turnOf(item.RunID) != chatTurn:
	case item.Type == "dynamic_tool" && strings.HasSuffix(item.ToolName, "send_to_user"):
		var input struct{ Message string }
		_ = json.Unmarshal(item.Input, &input)
		remember(&c.Said, item.ID)
		c.forward(input.Message)
	case item.Type == "compaction" && c.isCompact(item.RunID):
		remember(&c.Said, item.ID)
		c.say("Compacted.")
	}
}

// isCompact says whether the chat asked for a compaction with this run.
func (c *conversation) isCompact(run string) bool {
	message := c.messages[c.runs[run].UserMessageID]
	return message.Text == compact && strings.HasPrefix(message.ID, messagePrefix)
}

// tick looks for what should have happened by now.
func (c *conversation) tick(now time.Time) {
	for run, since := range c.retrying {
		if key := "retry:" + run; now.Sub(since) >= retryPatience && !slices.Contains(c.Said, key) && c.turnOf(run) == chatTurn {
			remember(&c.Said, key)
			c.say("The model can't be reached; T3 keeps trying.")
		}
	}
	for id := range c.Open {
		if c.runs[id].Status != "cancelled" {
			continue
		}
		if c.cutOff[id].IsZero() || c.hasOpenRequest() { // a question outlives a restart, and its answer goes on
			c.cutOff[id] = now
		}
		if now.Sub(c.cutOff[id]) < resumePatience {
			continue
		}
		delete(c.Open, id)
		c.isChanged = true
		if c.turnOf(id) == chatTurn {
			c.say("T3 cut this turn off and didn't go on with it. Send your message again if you still need it.")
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

// say puts a line of C3's own into the outbox.
func (c *conversation) say(text string) {
	c.Outbox = append(c.Outbox, outgoing{Text: text})
	c.isChanged = true
}

// tell says something once, until what it is about changes.
func (c *conversation) tell(about, what, text string) {
	if c.Told[about] == what {
		return
	}
	c.Told[about], c.isChanged = what, true
	if text != "" {
		c.say(text)
	}
}

// untell lets tell say it again.
func (c *conversation) untell(about string) {
	if _, isTold := c.Told[about]; isTold {
		delete(c.Told, about)
		c.isChanged = true
	}
}

var (
	threadLink = regexp.MustCompile(`\[([^\]]*)\]\(t3-thread://[^)\s]*\)`)
	localImage = regexp.MustCompile(`!\[[^\]]*\]\((/[^)\s]+)\)`)
)

// forward passes on what the agent wrote. T3's own links mean nothing in a chat, and of the files it
// names only images inside the thread's folder go along.
func (c *conversation) forward(text string) {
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
	c.Outbox = append(c.Outbox, outgoing{Text: text, Images: images})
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
