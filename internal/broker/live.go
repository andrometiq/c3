package broker

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
)

const (
	workBeat     = time.Second      // how often the lists are looked at
	workGap      = 3 * time.Second  // before the first message, as a shorter turn needs no list, and between two changes
	workRenew    = 20 * time.Second // for a list without a message, which the channel lets go otherwise
	workRetry    = 30 * time.Second // after a failure
	workPatience = 2 * time.Minute  // with a host that says nothing more
	workWait     = 3 * time.Second  // for an end, at most
	workStop     = 8 * time.Second  // for all ends as the broker stops, and one last try

	maxWorkLines = 30 // of a message
	maxWorkText  = 3500
	maxWorkWords = 600 // of a step
	maxWorkLine  = 120 // of a line that several steps share
)

// workVerbs stand before the object of a step.
var workVerbs = map[string]string{c3types.StepRead: "Read ", c3types.StepSearch: "Search ", c3types.StepOpen: "Open ", c3types.StepEdit: "Edit ", c3types.StepRun: "Run "}

// workLists show what agents do now, in the chats whose channel can (channel.WorkShower). All of it is in memory only: see
// "Chat notices" in AGENTS.md. No channel is called under mu.
type workLists struct {
	starts   sync.Once
	mu       sync.Mutex
	chats    map[RouteKey]*workList
	since    time.Time // the broker began; what was done before has been told
	isEnding bool      // and stops
}

// workList is one chat's.
type workList struct {
	drawing sync.Mutex // one drawer at a time; no other chat waits for it
	host    *Stub
	next    c3types.Work // as the host last told it
	heard   time.Time
	workTurn
}

// workTurn has one message at a time, which grows until it is full, something else comes below it, or the work ends. Then it is
// folded, and what comes later begins the next.
type workTurn struct {
	work   c3types.Work // the host can be at the next one already
	ended  time.Time    // something comes below the message, or came as there was none
	isOver bool         // the turn is told; a message now is about what goes on in the background

	id    int64           // of the message, 0 if the channel needs none
	told  map[string]bool // the finished steps that are on the messages before
	from  time.Time
	shown workPage

	drawn, after time.Time // last (zero without a message), and not again before
}

// takeWork takes a host's word on what its turn does.
func (b *Broker) takeWork(stub *Stub, raw []byte) {
	var update ipc.WorkUpdateMsg
	if json.Unmarshal(raw, &update) != nil {
		return
	}
	work, now, l := update.Work, time.Now(), &b.work
	chats := stub.Routes()
	place := slices.IndexFunc(chats, func(chat RouteKey) bool {
		return b.holds(stub, chat) && ipc.RouteID(chat.Channel, chat.ChatID, topicPointer(chat)) == work.Chat
	})
	if place < 0 {
		return
	}
	l.starts.Do(func() { go b.showWork() })
	l.mu.Lock()
	defer l.mu.Unlock()
	list := l.chats[chats[place]]
	if list == nil {
		list = &workList{workTurn: workTurn{work: work, from: work.Began}}
		if work.Began.Before(l.since) || now.Sub(work.Began) > workPatience { // the chat has had a list of it
			list.leave(now, work.Steps)
		}
		l.chats[chats[place]] = list
	}
	list.host, list.next, list.heard = stub, work, now
	if work.Turn == list.work.Turn {
		list.work = work
	}
}

func (b *Broker) holds(stub *Stub, chat RouteKey) bool {
	holder, _ := b.Routes.Holder(chat)
	return holder == stub && stub.IsConnected()
}

// foldWork folds a chat's list before an answer comes below it, but holds that up no longer than workWait.
func (b *Broker) foldWork(chat RouteKey) {
	b.work.mu.Lock()
	list := b.work.chats[chat]
	isDue := list != nil && (list.drawn.IsZero() || list.ended.IsZero())
	if isDue {
		list.ended = time.Now()
	}
	b.work.mu.Unlock()
	if isDue {
		b.drawNow(map[RouteKey]*workList{chat: list})
	}
}

// withShower asks a chat's channel. One that is gone, shows no lists or panics has refused.
func (b *Broker) withShower(chat RouteKey, ask func(channel.WorkShower) error) (err error) {
	defer recoverGoroutine("the list of what an agent does")
	err = channel.ErrRefused
	ch, _ := b.Channel(chat.Channel)
	if shower, canShow := ch.(channel.WorkShower); canShow {
		err = ask(shower)
	}
	return err
}

// leave ends the message, if there is one. Those of the steps that are finished are told now.
func (l *workTurn) leave(now time.Time, steps []c3types.Step) {
	if l.told == nil {
		l.told = map[string]bool{}
	}
	for _, step := range steps {
		if step.Status != c3types.StepRunning {
			l.told[step.ID] = true
		}
	}
	l.id, l.shown, l.from, l.drawn, l.ended = 0, workPage{}, now, time.Time{}, time.Time{}
}

// workPage is what a message has. With an end it is over.
type workPage struct {
	end    string
	lines  []channel.WorkLine
	shares string // the kind of the last line, if a step of the same kind can join it
	steps  []c3types.Step
	tools  int
	isFull bool // the next message has the rest
}

// page has all that isn't told yet. What it has no room for goes to the next message, but not if that would mostly say again
// what still runs: then it is only counted.
func (l *workTurn) page(now time.Time) (p workPage) {
	more := 0
	for _, step := range l.work.Steps {
		if l.told[step.ID] {
			continue
		}
		text := shortened(cmp.Or(step.Words, strings.TrimSpace(workVerbs[step.Kind]+step.Object)), maxWorkWords)
		switch running, size := p.count(); {
		case more == 0 && p.join(step):
		case more == 0 && len(p.lines) < maxWorkLines && size+utf16Len(text) <= maxWorkText:
			p.lines, p.shares = append(p.lines, channel.WorkLine{Kind: step.Kind, Status: c3types.StepCompleted, Text: text}), ""
			if step.Object != "" {
				p.shares = step.Kind
			}
		case more == 0 && l.work.State == c3types.WorkRunning && running <= len(p.lines)/2:
			p.isFull = true
			return p
		default:
			if more++; more == 1 {
				p.lines = append(p.lines, channel.WorkLine{Status: c3types.StepCompleted})
			}
			p.lines[len(p.lines)-1].Text = fmt.Sprintf("and %d more", more)
		}
		line := &p.lines[len(p.lines)-1]
		if step.Status == c3types.StepRunning || step.Status == c3types.StepFailed && line.Status != c3types.StepRunning { // it runs while one step does
			line.Status = step.Status
		}
		if step.Status == c3types.StepRunning && !step.Began.IsZero() {
			line.Minutes = max(line.Minutes, int(now.Sub(step.Began).Minutes()))
		}
		p.steps = append(p.steps, step)
		if !slices.Contains([]string{c3types.StepThought, c3types.StepSaid, c3types.StepPlan}, step.Kind) {
			p.tools++
		}
	}
	return p
}

// join writes a step's object on the last line, if that is of the same kind and has room.
func (p *workPage) join(step c3types.Step) bool {
	if step.Object == "" || step.Kind != p.shares {
		return false
	}
	line := &p.lines[len(p.lines)-1]
	joined := line.Text
	if !strings.Contains(joined, step.Object) {
		joined += ", " + step.Object
	}
	if utf16Len(joined) > maxWorkLine {
		return false
	}
	line.Text = joined
	return true
}

// count says how many lines run, and how long all are.
func (p *workPage) count() (running, size int) {
	for _, line := range p.lines {
		size += utf16Len(line.Text)
		if line.Status == c3types.StepRunning {
			running++
		}
	}
	return running, size
}

func (p *workPage) isRunning() bool {
	running, _ := p.count()
	return running > 0
}

// look says what a chat is to show now, nil if it has that already or nothing is to be shown. newest is the last message there.
func (b *Broker) look(chat RouteKey, list *workList, isThere, isGuests bool, newest int64, now time.Time) (drawing *workPage) {
	l := &b.work
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.chats[chat] != list {
		return nil
	}
	isCut := l.isEnding || isGuests || !b.holds(list.host, chat) || now.Sub(list.heard) > workPatience // whatever runs
	isLive := true
	switch {
	case now.Before(list.after) && !l.isEnding:
	case !list.drawn.IsZero():
		drawing = list.goOn(isCut, newest, now)
	default:
		drawing, isLive = list.begin(isCut, now)
	}
	if !isThere || !isLive {
		delete(l.chats, chat)
		return nil
	}
	if drawing != nil && isGuests {
		drawing.lines = list.shown.lines // nothing that they haven't seen
	}
	return drawing
}

// begin is for a list without a message. isLive says whether one can still come.
func (l *workList) begin(isCut bool, now time.Time) (drawing *workPage, isLive bool) {
	switch {
	case isCut:
		return nil, false
	case l.next.Turn != l.work.Turn:
		l.workTurn = workTurn{work: l.next, from: now}
	case l.work.State != c3types.WorkRunning && !l.isOver: // no message comes after the end, but for what still runs
		l.leave(now, l.work.Steps)
		l.isOver = true
	}
	page := l.page(now)
	switch {
	case l.isOver && !page.isRunning():
		return nil, false
	case len(page.lines) == 0, now.Sub(l.from) < workGap, now.Sub(l.ended) < workGap:
		return nil, true
	}
	l.ended = time.Time{}
	return &page, true
}

// goOn is for a message that is there.
func (l *workList) goOn(isCut bool, newest int64, now time.Time) *workPage {
	page := l.page(now)
	if len(page.lines) == 0 { // the host lost them
		page = l.shown
	}
	isEnd := isCut || !l.ended.IsZero() || l.next.Turn != l.work.Turn || page.isFull || l.isOver && !page.isRunning() ||
		!l.isOver && (l.work.State != c3types.WorkRunning || l.id != 0 && newest > l.id)
	isNews := !slices.Equal(page.lines, l.shown.lines) || l.id == 0 && now.Sub(l.drawn) >= workRenew
	switch {
	case l.id == 0 && !l.ended.IsZero() && now.Sub(l.ended) > workWait: // it would come below the answer now
		l.leave(now, page.steps)
		return nil
	case isEnd:
		page.end = workEnd(l.work.State, now.Sub(l.from), page.tools)
	case !isNews, now.Sub(l.drawn) < workGap:
		return nil
	}
	return &page
}

func workEnd(state string, spent time.Duration, tools int) string {
	many := func(count int, what string) string {
		return fmt.Sprint(count, " ", what, map[bool]string{false: "s"}[count == 1])
	}
	end := cmp.Or(map[string]string{c3types.WorkStopped: "Stopped after ", c3types.WorkFailed: "Failed after "}[state], "Worked for ")
	if spent < time.Minute {
		end += many(int(spent.Seconds()), "second")
	} else {
		end += many(int(spent.Minutes()), "minute")
	}
	if tools > 0 {
		end += ", " + many(tools, "step")
	}
	return end
}

// showWork draws the lists beside the chats' workers, so no answer waits for one.
func (b *Broker) showWork() {
	for b.ctx.Err() == nil {
		b.drawWork(time.Now())
		time.Sleep(workBeat)
	}
}

// drawWork shows each chat what is new, but for those that are still at the last. Nobody has to wait for it.
func (b *Broker) drawWork(now time.Time) *sync.WaitGroup {
	b.work.mu.Lock()
	defer b.work.mu.Unlock()
	drawn := &sync.WaitGroup{}
	for chat, list := range b.work.chats {
		if list.drawing.TryLock() {
			drawn.Go(func() {
				defer list.drawing.Unlock()
				b.drawChat(chat, list, now)
			})
		}
	}
	return drawn
}

// drawNow draws these at once, but holds up what comes after it no longer than workWait.
func (b *Broker) drawNow(lists map[RouteKey]*workList) {
	var drawn sync.WaitGroup
	for chat, list := range lists {
		drawn.Go(func() {
			list.drawing.Lock()
			defer list.drawing.Unlock()
			b.drawChat(chat, list, time.Now())
		})
	}
	done := make(chan struct{})
	go func() {
		drawn.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(workWait):
	}
}

// drawChat is for one that has list.drawing.
func (b *Broker) drawChat(chat RouteKey, list *workList, now time.Time) {
	l := &b.work
	defer recoverGoroutineThen("showing what an agent does", func() { // it goes on with the host's next word
		l.mu.Lock()
		defer l.mu.Unlock()
		delete(l.chats, chat)
	})
	var newest int64
	err := b.withShower(chat, func(shower channel.WorkShower) error {
		newest = shower.LastMessage(chat.ChatID, topicPointer(chat))
		return nil
	})
	if drawing := b.look(chat, list, err == nil, b.isGuestChat(chat), newest, now); drawing != nil {
		b.show(chat, list, drawing, now)
	}
}

func (b *Broker) show(chat RouteKey, list *workList, drawing *workPage, now time.Time) {
	l, id, lines := &b.work, int64(0), withoutKeys(drawing.lines)
	l.mu.Lock()
	message, isLate := list.id, drawing.end == "" && !list.ended.IsZero() // an answer comes meanwhile
	l.mu.Unlock()
	if isLate {
		return
	}
	err := b.withShower(chat, func(shower channel.WorkShower) (err error) {
		id, err = shower.ShowWork(chat.ChatID, topicPointer(chat), message, lines, drawing.end)
		return err
	})
	l.note(list, drawing, id, err, now)
}

// note takes in what became of a drawing. After a failure it comes again if the message is there; the lines of a new one are lost.
func (l *workLists) note(list *workList, drawing *workPage, id int64, err error, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	isEnd := drawing.end != ""
	isLost := list.drawn.IsZero() || errors.Is(err, channel.ErrRefused) || list.id == 0 && isEnd // which would come below the answer now
	switch {
	case errors.Is(err, channel.ErrNotNow):
		return
	case err != nil:
		list.after = now.Add(workRetry)
	case !isEnd:
		list.id, list.shown, list.drawn = id, *drawing, now
	}
	if isLost && err != nil || err == nil && isEnd {
		list.leave(now, drawing.steps)
	}
}

// isShown says whether a chat has a list that keeps up, which tells more than typing.
func (l *workLists) isShown(chat RouteKey) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	list := l.chats[chat]
	return list != nil && time.Since(list.drawn) < 2*workRetry
}

// stopWork folds the open messages before the broker ends, so that nothing says that it runs when it doesn't. A chat with many
// can't take all at once.
func (b *Broker) stopWork() {
	b.work.mu.Lock()
	b.work.isEnding = true
	for _, list := range b.work.chats {
		list.ended = time.Now()
	}
	b.work.mu.Unlock()
	for end := time.Now().Add(workStop); time.Now().Before(end); time.Sleep(workBeat) {
		b.work.mu.Lock()
		lists := maps.Clone(b.work.chats)
		maps.DeleteFunc(lists, func(_ RouteKey, list *workList) bool { return list.drawn.IsZero() })
		b.work.mu.Unlock()
		begun := time.Now()
		if len(lists) == 0 {
			return
		}
		if b.drawNow(lists); time.Since(begun) >= workWait {
			return
		}
	}
}
