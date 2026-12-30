package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const workBeat = 30 * time.Second // how often the broker hears of work that doesn't change

// teller is what a thread needs to tell the broker of its work.
type teller struct {
	isHeard bool // the broker takes it
	telling sync.Mutex
	tales   map[string]tale // the last that the broker took, by chat
}

type tale struct {
	run  string // the last one of the turn
	work c3types.Work
	at   time.Time
}

// showWork tells what each chat's turn does. The broker makes a list of it for the chat.
func (m *member) showWork() {
	for m.isHeard && m.ctx.Err() == nil {
		m.tellWork()
		m.rest(m.delay)
	}
}

// tellWork is for each second, and before anything goes to a chat: the list of a turn is gone as its answer comes.
func (m *member) tellWork() {
	if !m.isHeard {
		return
	}
	places := m.places()
	m.telling.Lock()
	defer m.telling.Unlock()
	maps.DeleteFunc(m.tales, func(chat string, _ tale) bool { _, isHeld := places[chat]; return !isHeld })
	var news []tale
	m.runner.mu.Lock()
	providers := m.runner.knownProviders
	m.runner.mu.Unlock()
	m.locked(func() {
		m.conversation.knownProviders = providers
		current := m.shownRun()
		for _, chat := range m.Chats {
			if _, isHeld := places[chat.Route]; isHeld {
				last := m.tales[chat.Route]
				news = append(news, m.talesFor(chat, current, &last)...)
				m.tales[chat.Route] = last
			}
		}
	})
	for _, next := range news {
		if m.conn.WriteJSON(ipc.WorkUpdateMsg{Op: ipc.OpWorkUpdate, Work: next.work}) == nil {
			next.at = time.Now()
			m.tales[next.work.Chat] = next
		}
	}
}

// shownRun is currentRun, without runs taken back or cancelled before they started.
func (c *conversation) shownRun() string {
	return cmp.Or(c.latest(isAtWork), c.latest(func(run t3.Run) bool {
		return run.Status != "queued" && run.Status != "rolled_back" && (run.Status != "cancelled" || run.StartedAt != "")
	}))
}

// isGoing says whether more is to come: a subagent can work on after the turn.
func isGoing(work c3types.Work) bool {
	return work.State == c3types.WorkRunning || slices.ContainsFunc(work.Steps, func(step c3types.Step) bool { return step.Status == c3types.StepRunning })
}

// talesFor is what a chat has to hear: first of the turn it was told of last, when that isn't the current one.
func (c *conversation) talesFor(chat *chatState, current string, last *tale) (news []tale) {
	if last.run == current && !isGoing(last.work) && isOver(c.runs[current]) {
		return nil
	}
	tales := []tale{{run: current, work: c.workFor(chat, current)}}
	if isGoing(last.work) && last.work.Turn != tales[0].work.Turn {
		tales = []tale{{run: last.run, work: c.workFor(chat, last.run)}, tales[0]}
	}
	for _, next := range tales {
		isSame := reflect.DeepEqual(last.work, next.work)
		switch {
		case next.work.Turn == "", !c.isCurrent && isGoing(next.work): // no turn of the chat; T3 is away, or tells again what went before
		case isSame && (!isGoing(next.work) || time.Since(last.at) < workBeat):
			last.run = next.run
		default:
			news = append(news, next)
		}
	}
	return news
}

// workFor is what the turn with a run does or did, empty if that is no turn of the chat, or if the chat may have guests.
func (c *conversation) workFor(chat *chatState, id string) (work c3types.Work) {
	if _, isKnown := c.runs[id]; c.isMuted || !isKnown || chat.mayHaveGuests() || c.turnOf(chat, id) != chatTurn {
		return work
	}
	runs := []string{id} // with those that this one goes on with
	for before := continued(c.runs[id]); before != "" && !slices.Contains(runs, before); before = continued(c.runs[before]) {
		runs = append(runs, before)
	}
	first := runs[len(runs)-1]
	work = c3types.Work{Chat: chat.Route, Turn: first, Began: at(c.runs[first].StartedAt), State: c3types.WorkRunning, Model: modelLabel(c.knownProviders, c.runs[id].ModelSelection), Steps: c.stepsOf(runs)}
	if _, isAwaited := c.Open[id]; !isOver(c.runs[id]) || c.runs[id].Status == "cancelled" && isAwaited { // T3 can go on with it after a restart
		return work
	}
	work.State = cmp.Or(map[string]string{"completed": c3types.WorkDone, "failed": c3types.WorkFailed}[c.runs[id].Status], c3types.WorkStopped)
	for i := range work.Steps {
		if step := &work.Steps[i]; step.Kind != c3types.StepAgent && step.Status == c3types.StepRunning { // only a subagent's work goes on
			step.Status = c3types.StepCompleted
		}
	}
	return work
}

func (c *conversation) stepsOf(runs []string) (steps []c3types.Step) {
	var items []t3.TurnItem
	for _, item := range c.items {
		if slices.Contains(runs, item.RunID) {
			items = append(items, item)
		}
	}
	slices.SortFunc(items, func(a, b t3.TurnItem) int {
		return cmp.Or(cmp.Compare(c.runs[a.RunID].Ordinal, c.runs[b.RunID].Ordinal), cmp.Compare(a.Ordinal, b.Ordinal), cmp.Compare(a.ID, b.ID))
	})
	for _, item := range items {
		if step, isStep := stepOf(item); isStep {
			step.Words, step.Object = strings.ReplaceAll(step.Words, c.Folder+"/", ""), strings.ReplaceAll(step.Object, c.Folder+"/", "")
			steps = append(steps, step)
		}
	}
	if last := len(steps) - 1; last >= 0 && steps[last].Kind == c3types.StepSaid { // the answer, or it can be
		steps = steps[:last]
	}
	return steps
}

// notePlan keeps each to-do as it begins, as an item of its own, because T3's list only says how all of them stand now.
func (v *view) notePlan(list t3.TurnItem) {
	var todos []struct{ Text, Status string }
	_ = json.Unmarshal(list.Steps, &todos)
	for i, todo := range todos {
		id := "~" + list.ID + "/" + todo.Text // sorts behind the item that it has its place from
		if _, isNoted := v.items[id]; !isNoted && todo.Status == "running" {
			v.items[id] = t3.TurnItem{ID: id, Type: "todo", RunID: list.RunID, Ordinal: v.lastItem(list.RunID), Text: fmt.Sprintf("%d of %d: %s", i+1, len(todos), todo.Text)}
		}
	}
}

// stepStatus is what an item's status means for its step. Any other is over.
var stepStatus = map[string]string{"pending": c3types.StepRunning, "running": c3types.StepRunning, "waiting": c3types.StepRunning, "failed": c3types.StepFailed}

var (
	firstSentence = regexp.MustCompile(`^.*?[.?!](?:\s|$)`)
	inShell       = regexp.MustCompile(`^\S*/(?:ba|z)?sh -l?c (?:'(.*)'|"(.*)")$`)
	toolServer    = regexp.MustCompile(`^.*__`)

	// silentTools serve the agent, T3 or C3 itself.
	silentTools = regexp.MustCompile(`^(?:ToolSearch|TaskCreate|TaskUpdate|TaskList|TodoWrite)$|t3_background_wait|orchestrator_capabilities|delegate_task|(?:^|_)c3_(?:t3|c3)`)
	toolKinds   = []struct {
		names *regexp.Regexp
		kind  string
	}{
		{regexp.MustCompile(`(?i)read|view`), c3types.StepRead},
		{regexp.MustCompile(`(?i)grep|glob|search|find`), c3types.StepSearch},
		{regexp.MustCompile(`(?i)fetch|browse`), c3types.StepOpen},
		{regexp.MustCompile(`(?i)edit|write|patch`), c3types.StepEdit},
	}
)

// stepOf makes a step of an item. It is false for one that isn't the agent's doing, or whose words aren't finished.
func stepOf(item t3.TurnItem) (step c3types.Step, isStep bool) {
	step = c3types.Step{ID: item.ID, Kind: c3types.StepTool, Status: cmp.Or(stepStatus[item.Status], c3types.StepCompleted), Words: oneLine(item.Title, 200), Began: at(item.StartedAt)}
	does := func(kind, object string) {
		step.Kind, step.Object, step.Words = kind, object, ""
	}
	switch item.Type {
	case "user_message", "notification", "approval_request", "user_input_request", "secret_request", "error", "proposed_plan", "todo_list", "run_interrupt_request":
		return step, false
	case "reasoning", "assistant_message":
		text := strings.TrimSpace(strings.NewReplacer("**", "", "`", "").Replace(item.Text))
		if step.Status != c3types.StepCompleted || text == "" {
			return step, false
		}
		if step.Kind, step.Words = c3types.StepSaid, oneLine(text, 600); item.Type == "reasoning" { // of a thought its heading or first sentence
			line, _, _ := strings.Cut(text, "\n")
			step.Kind, step.Words = c3types.StepThought, oneLine(cmp.Or(firstSentence.FindString(line), line), 200)
		}
	case "todo":
		step.Kind, step.Words = c3types.StepPlan, oneLine(item.Text, 200)
	case "compaction":
		step.Words = "Compact the context"
	case "subagent":
		step.Kind, step.Words = c3types.StepAgent, "Subagent: "+oneLine(cmp.Or(item.Title, item.Prompt), 100)
	case "command_execution":
		command := oneLine(shellCommand(item), 0)
		if inner := inShell.FindStringSubmatch(command); inner != nil {
			command = inner[1] + inner[2]
		}
		does(c3types.StepRun, oneLine(command, 60))
	case "file_search":
		does(c3types.StepSearch, oneLine(item.Pattern, 60))
	case "web_search":
		step.Kind, step.Words = c3types.StepSearch, "Search the web: "+oneLine(strings.Join(item.Patterns, ", "), 60)
	case "file_change":
		paths := []string{}
		for _, change := range item.Changes {
			paths = append(paths, change.Path)
		}
		does(c3types.StepEdit, oneLine(cmp.Or(strings.Join(paths, ", "), item.FileName), 200))
	case "dynamic_tool":
		if silentTools.MatchString(item.ToolName) {
			return step, false
		}
		var input struct{ Description, File_path, Path, Pattern, Query, URL string }
		_ = json.Unmarshal(item.Input, &input) // what can't be read is left out
		object := cmp.Or(input.File_path, input.Path, oneLine(cmp.Or(input.Pattern, input.Query, input.URL), 60))
		step.Words = cmp.Or(step.Words, "Use "+toolServer.ReplaceAllString(item.ToolName, ""))
		for _, tool := range toolKinds {
			if object != "" && tool.names.MatchString(item.ToolName) {
				does(tool.kind, object)
				break
			}
		}
		item.Description = cmp.Or(item.Description, input.Description)
	}
	if words := oneLine(item.Description, 200); words != "" { // the agent's own go first
		step.Words, step.Object = words, ""
	}
	return step, step.Words != "" || step.Kind != c3types.StepTool
}

// modelLabel names the model of a run, with its agent in brackets when another ready agent of the same driver exists.
// Where T3's agent list doesn't name it, it returns "" rather than an id.
func modelLabel(providers []provider, sel t3.Model) string {
	at := slices.IndexFunc(providers, func(p provider) bool { return sel.InstanceID != "" && p.InstanceID == sel.InstanceID })
	if at < 0 || sel.Model == "" {
		return ""
	}
	p := providers[at]
	mAt := slices.IndexFunc(p.Models, func(mod model) bool { return mod.Slug == sel.Model && mod.Name != "" })
	if mAt < 0 {
		return ""
	}
	if p.Driver != "" && p.DisplayName != "" && slices.ContainsFunc(providers, func(o provider) bool { return o.InstanceID != p.InstanceID && o.Driver == p.Driver && o.isReady() }) {
		return p.Models[mAt].Name + " (" + p.DisplayName + ")"
	}
	return p.Models[mAt].Name
}

// oneLine cuts what is longer than most, unless that is 0.
func oneLine(text string, most int) string {
	text = strings.Join(strings.Fields(text), " ")
	if runes := []rune(text); most > 0 && len(runes) > most {
		return strings.TrimSpace(string(runes[:most])) + "…"
	}
	return text
}
