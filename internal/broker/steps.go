package broker

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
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

// t3QueuedCard is the in-memory one-tap waiting card shown in Telegram when an owner's message
// queues behind an active T3 turn. Nothing of it is stored on disk; it stays live until cleared,
// acted on, disconnected, or the broker stops.
type t3QueuedCard struct {
	runID        string
	preview      string
	count        int
	restartsTurn bool
	inFlight     bool // guarded by card.mu: true while T3SendNow / T3SendAll / T3TakeOut is in flight
	done         bool // guarded by card.mu: true once resolved or dismissed
}

const (
	queuedSteerLabel       = "⚡ Steer now"
	queuedInterruptLabel   = "⚡ Interrupt & send"
	queuedCancelLabel      = "🗑 Cancel"
	queuedCancelHeadLabel  = "🗑 Cancel oldest"
	queuedClosedText       = "⏳ No longer waiting."
	queuedStillWaitingText = "⏳ Still waiting — use /t3 waiting."
	queuedGoneErr          = "this message doesn't wait in T3 any more"
)

func (c *t3Card) queuedView(id string) (text string, buttons [][]c3types.Button) {
	q := c.queued
	preview := shortened(strings.Join(strings.Fields(oneLine(withoutKeysIn(q.preview))), " "), 80)
	switch {
	case preview != "" && q.count > 1:
		text = fmt.Sprintf("⏳ Queued: “%s” (+%d more in /t3 waiting)", preview, q.count-1)
	case preview != "":
		text = fmt.Sprintf("⏳ Queued: “%s”", preview)
	case q.count > 1:
		text = fmt.Sprintf("⏳ Queued behind the current turn (+%d more in /t3 waiting).", q.count-1)
	default:
		text = "⏳ Queued behind the current turn."
	}
	sendLabel, cancelLabel := queuedSteerLabel, queuedCancelLabel
	switch {
	case q.count > 1 && q.restartsTurn:
		sendLabel = fmt.Sprintf("%s all (%d)", queuedInterruptLabel, q.count)
	case q.count > 1:
		sendLabel = fmt.Sprintf("⚡ Steer all now (%d)", q.count)
	case q.restartsTurn:
		sendLabel = queuedInterruptLabel
	}
	if q.count > 1 {
		cancelLabel = queuedCancelHeadLabel // the one that the card shows, and no other
	}
	return text, [][]c3types.Button{ // two in a row are cut off on a phone
		{{Text: sendLabel, Data: t3CardPrefix + id + ":" + t3PickNow}},
		{{Text: cancelLabel, Data: t3CardPrefix + id + ":" + t3PickOut}},
	}
}

func (b *Broker) queuedLock(target RouteKey) *sync.Mutex {
	b.t3.cardsMu.Lock()
	defer b.t3.cardsMu.Unlock()
	if b.t3.queuedLocks == nil {
		b.t3.queuedLocks = map[RouteKey]*sync.Mutex{}
	}
	mu := b.t3.queuedLocks[target]
	if mu == nil {
		mu = &sync.Mutex{}
		b.t3.queuedLocks[target] = mu
	}
	return mu
}

// handleT3Queued updates or clears the in-memory waiting card for a non-guest Telegram chat.
func (b *Broker) handleT3Queued(stub *Stub, raw []byte) {
	if stub == nil || stub.Thread == "" {
		return
	}
	var msg ipc.T3QueuedMsg
	if json.Unmarshal(raw, &msg) != nil || msg.Chat == "" {
		return
	}
	var target RouteKey
	found := false
	for _, held := range b.Routes.Snapshot() {
		if held.Stub == stub && ipc.RouteID(held.Key.Channel, held.Key.ChatID, topicPointer(held.Key)) == msg.Chat {
			target, found = held.Key, true
			break
		}
	}
	if !found || target.Channel != "telegram" {
		return
	}
	if holder, isHeld := b.Routes.Holder(target); !isHeld || holder != stub {
		return
	}
	b.t3.cardsMu.Lock()
	if b.t3.queuedStop {
		b.t3.cardsMu.Unlock()
		return
	}
	if b.t3.queuedGen == nil {
		b.t3.queuedGen = map[RouteKey]uint64{}
	}
	if b.t3.queuedBy == nil {
		b.t3.queuedBy = map[RouteKey]string{}
	}
	b.t3.queuedGen[target]++
	b.t3.queuedBy[target] = stub.Thread
	gen := b.t3.queuedGen[target]
	b.t3.queuedEnds.Add(1)
	b.t3.cardsMu.Unlock()
	go b.syncQueuedCard(target, stub, msg, gen)
}

func (b *Broker) syncQueuedCard(target RouteKey, stub *Stub, msg ipc.T3QueuedMsg, gen uint64) {
	defer b.t3.queuedEnds.Done()
	defer recoverGoroutine("broker.syncQueuedCard")
	mu := b.queuedLock(target)
	mu.Lock()
	defer mu.Unlock()

	isLatest := func() bool {
		b.t3.cardsMu.Lock()
		defer b.t3.cardsMu.Unlock()
		return !b.t3.queuedStop && b.t3.queuedGen[target] == gen
	}
	if !isLatest() {
		return
	}
	if prev := b.takeQueuedCard(target, ""); prev != nil {
		b.dismissQueuedCardWith(prev, queuedClosedText)
	}
	if msg.RunID == "" || b.isGuestChat(target) {
		return
	}
	if holder, isHeld := b.Routes.Holder(target); !isHeld || holder != stub || !holder.IsConnected() {
		return
	}
	if !isLatest() {
		return
	}
	card := &t3Card{
		target: target,
		chat:   target,
		thread: stub.Thread,
		queued: &t3QueuedCard{
			runID:        msg.RunID,
			preview:      msg.Preview,
			count:        max(msg.Count, 1),
			restartsTurn: msg.RestartsTurn,
		},
	}
	if err := b.showT3Card(card, func(id string) (string, [][]c3types.Button) { return card.queuedView(id) }); err != nil {
		log.Printf("t3 waiting card for %s: %v", routeKeyStr(target), err)
		return
	}
	var discard *t3Card
	fallback := queuedClosedText
	var switchedThread bool
	b.t3.cardsMu.Lock()
	if b.t3.cards[card.id] == card {
		disconnected := !stub.IsConnected()
		if b.t3.queuedStop || b.t3.queuedGen[target] != gen || disconnected {
			delete(b.t3.cards, card.id)
			discard = card
			if b.t3.queuedStop || disconnected || b.t3.queuedBy[target] != stub.Thread {
				fallback = queuedStillWaitingText
			} else {
				switchedThread = true
			}
		} else {
			if b.t3.queuedCards == nil {
				b.t3.queuedCards = map[RouteKey]*t3Card{}
			}
			b.t3.queuedCards[target] = card
		}
	}
	b.t3.cardsMu.Unlock()
	if discard != nil {
		if switchedThread {
			if holder, held := b.Routes.Holder(target); !held || holder.Thread != stub.Thread {
				fallback = queuedStillWaitingText
			}
		}
		b.dismissQueuedCardWith(discard, fallback)
	}
}

// actOnQueued promotes all that a waiting card counts, or cancels its head queued run. A refusal keeps the card
// alive and clickable with an alert; only success or a run that already left the queue retires it.
func (b *Broker) actOnQueued(card *t3Card, id, act, runID, callbackID string) {
	defer recoverGoroutine("broker.actOnQueued")
	doing := t3Acts[act]
	holder, isHeld := b.Routes.Holder(card.target)
	if !isHeld || holder.CLI != "t3" || holder.Thread != card.thread {
		card.mu.Lock()
		card.queued.inFlight = false
		if !card.queued.done {
			card.queued.done = true
			b.useUpT3Card(id)
			b.endT3Card(card, "⌛ "+doing.not+": the chat doesn't have this thread any more. Send /t3 again.")
		}
		card.mu.Unlock()
		b.answerPermCallback(card.chat, callbackID, shortened(doing.not+": the chat doesn't have this thread any more.", 190), true)
		return
	}
	req := ipc.T3Request{
		Action:   doing.action,
		ThreadID: card.thread,
		Item:     runID,
		Chat:     ipc.RouteID(card.target.Channel, card.target.ChatID, topicPointer(card.target)),
	}
	if act == t3PickNow && card.queued.count > 1 {
		req.Action = ipc.T3SendAll
	}
	answer, err := b.askT3(t3ListLimit, req)
	if err == nil {
		text := cmp.Or(answer.Text, doing.now)
		card.mu.Lock()
		card.queued.inFlight = false
		if !card.queued.done {
			card.queued.done = true
			b.useUpT3Card(id)
			b.endT3Card(card, text)
		}
		card.mu.Unlock()
		b.answerPermCallback(card.chat, callbackID, shortened(text, 190), false)
		return
	}
	if err.Error() == queuedGoneErr {
		text := "❌ " + doing.not + ": " + sentenceOf(err)
		card.mu.Lock()
		card.queued.inFlight = false
		if !card.queued.done {
			card.queued.done = true
			b.useUpT3Card(id)
			b.endT3Card(card, text)
		}
		card.mu.Unlock()
		b.answerPermCallback(card.chat, callbackID, shortened(text, 190), true)
		return
	}
	alert := "❌ " + doing.not + ": " + sentenceOf(err)
	if errors.Is(err, errT3Slow) || errors.Is(err, errT3Left) || answer.IsUnsure {
		alert = "❔ " + err.Error() + ". Check /t3 waiting."
	}
	card.mu.Lock()
	card.queued.inFlight = false
	card.mu.Unlock()
	b.answerPermCallback(card.chat, callbackID, shortened(alert, 190), true)
}

func (b *Broker) takeQueuedCard(target RouteKey, thread string) *t3Card {
	b.t3.cardsMu.Lock()
	defer b.t3.cardsMu.Unlock()
	card := b.t3.queuedCards[target]
	if card == nil || thread != "" && card.thread != thread {
		return nil
	}
	delete(b.t3.queuedCards, target)
	delete(b.t3.cards, card.id)
	return card
}

func (b *Broker) dismissQueuedCardWith(card *t3Card, fallback string) {
	card.mu.Lock()
	defer card.mu.Unlock()
	if card.queued == nil || card.queued.done {
		return
	}
	card.queued.done = true
	if card.messageID == 0 {
		return
	}
	if err := b.withShower(card.chat, func(shower channel.WorkShower) error {
		return shower.RemoveWork(card.chat.ChatID, card.messageID)
	}); err == nil {
		return
	}
	b.endT3Card(card, fallback)
}

// hasQueuedCardForRoute reports whether a route change should clear or invalidate a waiting card.
func (b *Broker) hasQueuedCardForRoute(target RouteKey, next *Stub) bool {
	b.t3.cardsMu.Lock()
	defer b.t3.cardsMu.Unlock()
	card := b.t3.queuedCards[target]
	_, hasGen := b.t3.queuedGen[target]
	if card == nil && !hasGen {
		return false
	}
	if next != nil && next.CLI == "t3" {
		if card != nil && card.thread == next.Thread {
			return false
		}
		if card == nil && b.t3.queuedBy[target] == next.Thread {
			return false
		}
	}
	return true
}

// clearQueuedCard dismisses any open waiting card for target unless its thread matches keepThread.
// Map/generation state updates synchronously under cardsMu while Telegram cleanup runs asynchronously
// so slow channel calls never stall the broker's single route-change dispatcher.
func (b *Broker) clearQueuedCard(target RouteKey, keepThread string) {
	b.t3.cardsMu.Lock()
	card := b.t3.queuedCards[target]
	if keepThread != "" && card != nil && card.thread == keepThread {
		b.t3.cardsMu.Unlock()
		return
	}
	_, hadGen := b.t3.queuedGen[target]
	if (hadGen || card != nil) && (keepThread == "" || b.t3.queuedBy[target] != keepThread) {
		if b.t3.queuedGen == nil {
			b.t3.queuedGen = map[RouteKey]uint64{}
		}
		b.t3.queuedGen[target]++
	}
	if card != nil {
		delete(b.t3.queuedCards, target)
		delete(b.t3.cards, card.id)
		b.t3.queuedEnds.Add(1)
	}
	b.t3.cardsMu.Unlock()
	if card == nil {
		return
	}
	go func() {
		defer b.t3.queuedEnds.Done()
		defer recoverGoroutine("broker.clearQueuedCard")
		mu := b.queuedLock(target)
		mu.Lock()
		defer mu.Unlock()
		b.dismissQueuedCardWith(card, queuedStillWaitingText)
	}()
}

// clearQueuedCardsForStub clears open or in-flight waiting cards for a disconnected T3 thread stub
// unless a newer live connection for the same thread already holds the route.
func (b *Broker) clearQueuedCardsForStub(stub *Stub) {
	defer recoverGoroutine("broker.clearQueuedCardsForStub")
	if stub == nil || stub.Thread == "" {
		return
	}
	seen := map[RouteKey]bool{}
	var routes []RouteKey
	b.t3.cardsMu.Lock()
	for target, card := range b.t3.queuedCards {
		if card != nil && card.thread == stub.Thread && !seen[target] {
			seen[target] = true
			routes = append(routes, target)
		}
	}
	for target, thread := range b.t3.queuedBy {
		if thread == stub.Thread && !seen[target] {
			seen[target] = true
			routes = append(routes, target)
		}
	}
	b.t3.cardsMu.Unlock()
	for _, target := range routes {
		keepThread := ""
		if holder, ok := b.Routes.Holder(target); ok && holder != stub && holder.IsConnected() {
			if holder.Thread == stub.Thread {
				continue
			}
			if holder.CLI == "t3" {
				keepThread = holder.Thread
			}
		}
		b.clearQueuedCard(target, keepThread)
	}
}

// stopQueuedCards dismisses all open waiting cards and waits for any in-flight
// waiting-card sends or dismissals during an ordered broker shutdown, bounding
// Telegram cleanup to workWait so shutdown cannot wedge.
func (b *Broker) stopQueuedCards() {
	type openCard struct {
		target RouteKey
		card   *t3Card
	}
	var open []openCard
	b.t3.cardsMu.Lock()
	b.t3.queuedStop = true
	for target := range b.t3.queuedGen {
		b.t3.queuedGen[target]++
	}
	for target, card := range b.t3.queuedCards {
		if card != nil {
			delete(b.t3.cards, card.id)
			open = append(open, openCard{target: target, card: card})
		}
		delete(b.t3.queuedCards, target)
	}
	b.t3.cardsMu.Unlock()
	var wg sync.WaitGroup
	for _, item := range open {
		wg.Go(func() {
			defer recoverGoroutine("broker.stopQueuedCards")
			mu := b.queuedLock(item.target)
			mu.Lock()
			defer mu.Unlock()
			b.dismissQueuedCardWith(item.card, queuedStillWaitingText)
		})
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		b.t3.queuedEnds.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(workWait):
	}
}
