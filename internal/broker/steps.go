package broker

import (
	"cmp"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
)

// The card for looking closer at what the agent of a chat's thread did, and the one for the messages that wait for it. Nothing
// of it is stored, and all of a step is asked for at a tap on it.

const (
	t3ViewSteps   = "steps"   // the newest, or with a number those from there on
	t3ViewChanges = "changes" // on /t3's card: opens the list of changed files
	t3ViewStep    = "step-"   // with a number: all of one
	t3PickNow     = "now-"    // these and t3PickWake too, for a message that waits
	t3PickOut     = "out-"
	t3PickClose   = "close" // which also takes the words out of the chat
	stepsClosed   = "🔍 Closed."
	stepsShown    = 10
	mostInput     = 400 // characters, of the 4000 that a card has
	mostOutput    = 2400
)

var stepNames = map[string]string{
	c3types.StepRead: "📖 **Read**", c3types.StepSearch: "🔎 **Search**", c3types.StepOpen: "🌐 **Open**", c3types.StepEdit: "✏️ **Edit**",
	c3types.StepRun: "🖥 **Command**", c3types.StepAgent: "🤖 **Subagent**", c3types.StepTool: "🔧 **Tool**", ipc.T3IsMessage: "📥 **Message**", ipc.T3IsFile: "📝 **Changed**",
}

var stepEnds = map[string]struct{ sign, after string }{
	c3types.StepRunning: {"⏳ ", "running for"}, c3types.StepFailed: {"❌ ", "failed after"}, c3types.WorkStopped: {"⏹ ", "stopped after"}, c3types.StepCompleted: {"", "done after"},
	ipc.T3IsQueued: {"", "waits for its turn"}, ipc.T3IsHeld: {"⏸ ", "T3 holds it back"},
}

var stepOffers = map[string]string{t3PickNow: "▶️ Send it now", t3PickOut: "🗑 Take it out", t3PickWake: wakeLabel}

// stepLists are the three kinds of list, by what the adapter is asked for.
var stepLists = map[string]struct{ title, none string }{
	ipc.T3Steps:   {"🔍 **What the agent did**, the last first: %d to %d of %d. Tap a step to see what went in and what came out.", "🔍 The agent has done nothing for this chat yet that C3 could show."},
	ipc.T3Waiting: {"📥 **What waits in T3**, the next first: %d to %d of %d. Tap a message to read it, send it now or take it out.", "📥 No message for the agent waits in T3."},
	ipc.T3Changes: {"📝 **What the agent changed**: %d to %d of %d. Tap a file to see its diff.", "📝 The last five turns for this chat changed no files that C3 could show."},
}

// stepList stays as it is while a card has it, so that a number means the same step on all of the card's views.
type stepList struct {
	action string // of the adapter, that lists them
	all    []ipc.T3Step
	shown  string      // the last list on the card
	open   string      // what the card of one says
	offers []string    // what can be done with that one
	closes *time.Timer // takes all of it out of the chat as the card ends
}

func (b *Broker) postSteps(target RouteKey, action string) error {
	holder, isHeld := b.Routes.Holder(target)
	if !isHeld || holder.Thread == "" || !holder.IsAlive() {
		return errors.New("This chat has no T3 thread. Send /t3 to connect one.")
	}
	if b.isGuestChat(target) {
		return errors.New("What the thread does isn't shown in a chat with guests.")
	}
	card := &t3Card{target: target, chat: target, expireAt: time.Now().Add(PairTTL), thread: holder.Thread, markup: c3types.MarkupMarkdown}
	card.steps = &stepList{action: action, shown: t3ViewSteps}
	var err error
	if card.steps.all, err = b.askSteps(card, ""); err != nil {
		return fmt.Errorf("The list can't be shown: %w", err)
	}
	card.steps.closes = time.AfterFunc(PairTTL, func() { b.closeSteps(card) })
	if err = b.showT3Card(card, func(id string) (string, [][]c3types.Button) { return card.view(id, t3ViewSteps, time.Now()) }); err != nil {
		card.steps.closes.Stop()
	}
	return err
}

func (b *Broker) closeSteps(card *t3Card) {
	defer recoverGoroutine("broker.closeSteps")
	card.mu.Lock()
	defer card.mu.Unlock()
	b.useUpT3Card(card.id)
	b.endT3Card(card, stepsClosed)
}

func (b *Broker) askSteps(card *t3Card, item string) ([]ipc.T3Step, error) {
	chat := ipc.RouteID(card.target.Channel, card.target.ChatID, topicPointer(card.target))
	answer, err := b.askT3(t3ListLimit, ipc.T3Request{Action: card.steps.action, ThreadID: card.thread, Chat: chat, Item: item})
	if err == nil && b.threadOf(card) == nil { // the answer can take long
		err = errors.New("the chat has another thread now")
	}
	return answer.Steps, err
}

// stepOf reads a choice about one step.
func (c *t3Card) stepOf(choice string) (kind string, at int) {
	for _, kind := range []string{t3ViewStep, t3PickNow, t3PickOut, t3PickWake} {
		number, isIts := strings.CutPrefix(choice, kind)
		if at, err := strconv.Atoi(number); isIts && err == nil && c.steps != nil && at >= 0 && at < len(c.steps.all) {
			return kind, at
		}
	}
	return "", 0
}

// stepsView is a view of the steps in Markdown, or "" if it is none.
func (c *t3Card) stepsView(name string, now time.Time, add func(label, choice string)) (text string) {
	l := c.steps
	if kind, at := c.stepOf(name); kind != "" {
		for _, offer := range l.offers {
			add(stepOffers[offer], offer+strconv.Itoa(at))
		}
		add("‹ Back", l.shown)
		add("✖ Close", t3PickClose)
		return l.open
	}
	number, isList := strings.CutPrefix(name, t3ViewSteps)
	from, err := strconv.Atoi(cmp.Or(number, "0"))
	if l == nil || !isList || err != nil || from < 0 || from > 0 && from >= len(l.all) {
		return ""
	}
	l.shown = name
	to := min(from+stepsShown, len(l.all))
	for i, step := range l.all[from:to] {
		sign, _, _ := strings.Cut(stepNames[step.Kind], " ")
		label := shortened(permLine(stepText(step)), 60)
		if step.Kind == ipc.T3IsFile {
			label = shortenedLeft(permLine(withoutKeysIn(step.Object)), max(20, 60-utf16Len(step.Words)-1))
			if step.Words != "" {
				label += " " + step.Words
			}
		}
		add(stepEnds[step.Status].sign+sign+" "+label, t3ViewStep+strconv.Itoa(from+i))
	}
	if from > 0 {
		add("‹ Newer", t3ViewSteps+strconv.Itoa(max(from-stepsShown, 0)))
	}
	if to < len(l.all) {
		add("Older ›", t3ViewSteps+strconv.Itoa(to))
	}
	add("✖ Close", t3PickClose)
	if len(l.all) == 0 {
		return stepLists[l.action].none
	}
	title := fmt.Sprintf(stepLists[l.action].title, from+1, to, len(l.all))
	if l.action == ipc.T3Changes && !l.all[0].Ended.IsZero() {
		title = strings.Replace(title, ":", ", "+t3Age(now.Sub(l.all[0].Ended))+":", 1)
	}
	if l.action == ipc.T3Changes && len(l.all) == ipc.T3MostFiles {
		title += " The list ends there; the turn can have changed more."
	}
	return title
}

func stepText(step ipc.T3Step) string {
	return withoutKeysIn(cmp.Or(step.Words, strings.TrimSpace(workVerbs[step.Kind]+step.Object)))
}

func withoutKeysIn(text string) string { return withoutKeys([]channel.WorkLine{{Text: text}})[0].Text }

// tapStep does what a tap on a step asks for, or asks for all of it and shows it. A later tap on the card wins over one that
// took long.
func (b *Broker) tapStep(card *t3Card, id, kind, choice string, at, shown int) {
	defer recoverGoroutine("broker.tapStep")
	if kind == "" { // the button on the card for /t3
		b.t3Command(card.target, choice)
		return
	}
	if kind == t3PickWake && b.threadOf(card) != nil {
		b.wake(card.target)
	}
	isAsleep := card.steps.action == ipc.T3Waiting && b.isAsleepByNow(b.threadOf(card), false)
	isAct := kind == t3PickOut || kind == t3PickNow && !isAsleep
	text, offers := "It can't be shown: ", []string{}
	if !isAct {
		steps, err := b.askSteps(card, card.steps.all[at].ID)
		if err != nil {
			text += inText(sentenceOf(err))
		} else if len(steps) == 0 {
			text += errT3Left.Error() + "."
		} else if text = wholeStep(steps[0], time.Now()); isAsleep {
			text, offers = text+"\n😴 The thread sleeps. Wake it first.", []string{t3PickWake, t3PickOut}
		} else if card.steps.action == ipc.T3Waiting {
			offers = []string{t3PickNow, t3PickOut}
		}
	}
	card.mu.Lock()
	isLast := b.t3CardOf(id) == card && card.shown == shown
	if isLast && isAct {
		b.useUpT3Card(id)
	} else if isLast {
		card.steps.open, card.steps.offers = text, offers
		text, buttons := card.view(id, t3ViewStep+strconv.Itoa(at), time.Now())
		b.editT3Card(card, text, buttons)
	}
	card.mu.Unlock()
	if isLast && isAct {
		b.actOnT3(card, kind, "", card.steps.all[at].ID)
	}
}

// wholeStep is what the card of one step says. All words from outside stand behind a bar, and what came out folds.
func wholeStep(step ipc.T3Step, now time.Time) string {
	end := stepEnds[step.Status].after
	if step.Status != c3types.StepRunning {
		now = step.Ended
	}
	if step.Kind == ipc.T3IsMessage {
		return stepNames[step.Kind] + " · " + end + barred(withoutKeysIn(step.Input), "\n│ ", mostOutput, false)
	}
	if step.Kind == ipc.T3IsFile {
		text := stepNames[step.Kind] + " · " + inCode(shortenedLeft(permLine(withoutKeysIn(step.Object)), 200))
		if step.Words != "" {
			text += " (" + step.Words + ")"
		}
		if strings.TrimSpace(step.Output) == "" {
			return text + "\nNo diff."
		}
		return text + barred(withoutKeysIn(step.Output), "\n> │ ", mostOutput, false) + "||"
	}
	if step.Began.IsZero() || now.Before(step.Began) {
		end, _, _ = strings.Cut(end, " ")
	} else {
		end += " " + now.Sub(step.Began).Round(100*time.Millisecond).String()
	}
	if step.Exit != 0 {
		end += fmt.Sprintf(", exit code %d", step.Exit)
	}
	text := stepNames[step.Kind] + " · " + end
	if step.Words != "" {
		text += "\n│ " + inText(shortened(permLine(withoutKeysIn(step.Words)), 200))
	}
	if step.Input != "" {
		text += barred(withoutKeysIn(step.Input), "\n│ ", mostInput, false)
	}
	switch {
	case strings.TrimSpace(step.Output) != "":
		return text + barred(withoutKeysIn(step.Output), "\n> │ ", mostOutput, true) + "||"
	case step.Status == c3types.StepRunning:
		return text + "\nNo output yet."
	}
	return text + "\nNo output."
}

// barred puts a bar before each line of an agent's text, as code. It keeps what a card can hold of the beginning, or of the end.
func barred(text, bar string, most int, isEnd bool) string {
	lines := strings.Split(strings.Trim(text, "\n"), "\n")
	for i, line := range lines {
		lines[i] = permLine(strings.TrimRight(line, " \t\r"))
	}
	text = strings.Join(lines, "\n")
	kept := string(utf16.Decode(cutTo(utf16.Encode([]rune(strings.Join(cutTo(lines, most/25, isEnd), "\n"))), most, isEnd)))
	switch {
	case kept == text:
	case isEnd:
		kept = "…" + kept
	default:
		kept += "…"
	}
	return strings.ReplaceAll(bar+strings.ReplaceAll(inCode(kept), "\n", "`"+bar+"`"), "``", "") // an empty line has none
}

func cutTo[T any](all []T, most int, isEnd bool) []T {
	if isEnd {
		return all[max(len(all)-most, 0):]
	}
	return all[:min(len(all), most)]
}

// shortenedLeft keeps the end of a path, where the file's name is.
func shortenedLeft(text string, most int) string {
	if utf16Len(text) <= most {
		return text
	}
	return "…" + strings.TrimPrefix(string(utf16.Decode(cutTo(utf16.Encode([]rune(text)), most-1, true))), "\uFFFD")
}
