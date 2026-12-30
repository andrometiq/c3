package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

// stopsTurns matches a message for which T3 ends the turn that it is sent into.
var stopsTurns = regexp.MustCompile(`^\s*/goal(\s|$)`)

var errNotWaiting = errors.New("this message doesn't wait in T3 any more")

var catchesUp = time.Second

// waiting lists the messages in T3's queue for a thread, the next first, or tells one. What an agent's finished work put there
// goes in by itself, and another chat's messages aren't for this one to read.
func (r *runner) waiting(request ipc.T3Request) (m *member, told []ipc.T3Step, err error) {
	if m, err = r.member(request.ThreadID); err != nil {
		return nil, nil, err
	}
	m.locked(func() {
		chat := m.readerAt(request.Chat)
		if chat == nil {
			err = errNotShown
			return
		}
		runs := []t3.Run{}
		for id, run := range m.runs {
			message := m.messages[run.UserMessageID]
			isAutomatic := message.DelegatedCompletion.ParentRunID != "" || message.Notification.Source.Kind != ""
			if run.Status == "queued" && run.SteerWhenReadyRunID == "" && message.ID != "" && !isAutomatic && m.isFor(chat, id) {
				runs = append(runs, run)
			}
		}
		slices.SortFunc(runs, func(a, b t3.Run) int {
			return cmp.Or(cmp.Compare(a.QueuePosition, b.QueuePosition), cmp.Compare(a.Ordinal, b.Ordinal))
		})
		for _, run := range runs {
			text, status := linkOfNote.ReplaceAllString(m.messages[run.UserMessageID].Text, ""), ipc.T3IsQueued
			if run.QueueHeld {
				status = ipc.T3IsHeld
			}
			told = append(told, ipc.T3Step{Step: c3types.Step{ID: run.ID, Kind: ipc.T3IsMessage, Status: status, Words: oneLine(text, 200)}, Input: text})
		}
	})
	if err == nil && request.Item != "" {
		if told = slices.DeleteFunc(told, func(one ipc.T3Step) bool { return one.ID != request.Item }); len(told) == 0 {
			err = errNotWaiting
		}
	}
	return m, told, err
}

// actOnWaiting has one of those messages go in now, or never, or all that the chat's waiting card counts go in as one. T3 looks
// again whether they still wait.
func (r *runner) actOnWaiting(ctx context.Context, request ipc.T3Request, answer *ipc.T3Answer) error {
	ctx, cancel := context.WithTimeout(ctx, actWithin)
	defer cancel()
	m, _, err := r.waiting(request)
	if err != nil {
		return err
	}
	if err := m.lockHanding(ctx); err != nil {
		return err
	}
	defer m.handing.Unlock()
	command := map[string]any{"type": "queued-run.cancel", "commandId": "c3:cmd:" + request.ID, "threadId": m.id, "runId": request.Item}
	if request.Action == ipc.T3TakeOut {
		answer.Text = "🗑 Taken out. The agent won't get it."
		if err = r.give(ctx, command); err != nil {
			return err
		}
		return m.change(func() {
			delete(m.Open, request.Item) // else the chat hears of it once more (tick)
			for _, chat := range m.Chats {
				if chat.Sheet == m.runs[request.Item].UserMessageID {
					chat.NeedsSheet, chat.SheetReply = true, ""
				}
			}
			m.IsFresh, m.isChanged = m.IsFresh || m.Fresh != "" && m.Fresh == m.runs[request.Item].UserMessageID, true
		})
	}
	mode, _, err := m.settleAccess(ctx, nil, false) // before a message goes in, as in dispatch, and before a guest's that T3 held back
	if err != nil {
		return err
	}
	several := gathered{}
	if request.Action == ipc.T3SendAll {
		defer m.holdCard(request.Chat)() // else each step of this would bring another
		if several, err = m.gather(ctx, request, mode); err != nil {
			return err
		}
		request.Item = cmp.Or(several.run, request.Item)
		command["runId"] = request.Item
	}
	r.mu.Lock()
	drivers := maps.Clone(r.drivers)
	r.mu.Unlock()
	undo, hasBegun := func() {}, false
	saved := m.change(func() {
		working, chat, message := m.latest(isAtWork), m.chatAt(request.Chat), m.messages[m.runs[request.Item].UserMessageID]
		err = m.whyNotNow(chat, mode, message.Text)
		switch {
		case chat != nil && several.sent > 1 && m.hasBegun(request.Item):
			hasBegun, err = true, nil
		case err != nil:
		case working == "":
			command["type"], answer.Text = "queued-run.start", several.say("✅ Its turn begins. What T3 held back with it follows.", "✅ A turn begins with %s. What T3 held back with that follows.")
		default:
			delete(command, "runId")
			command["type"], command["queuedRunId"], command["targetRunId"] = "queued-message.promote-to-steer", request.Item, working
			if restartsOnSteer(m.activeDriver(working, drivers)) {
				answer.Text = several.say("✅ Interrupting the current turn and sending it now.", "✅ Interrupting the current turn and sending %s now.")
			} else {
				answer.Text = several.say("✅ It goes into the turn at work.", "✅ Sending %s into the turn at work.")
			}
		}
		if err == nil && chat.isOurs(message.ID) { // the agent's last words are for it, even if it has replied to an earlier one
			was := chat.Pending
			undo = func() {
				if chat.Pending == message.ID {
					chat.Pending, m.isChanged = was, true
				}
			}
			chat.Pending, m.isChanged = message.ID, true
		}
	})
	if err = cmp.Or(err, saved); err != nil {
		return err
	}
	if !hasBegun {
		err = r.give(ctx, command)
		if several.sent > 1 && errors.As(err, new(*t3.CallError)) { // the turn before can have ended meanwhile
			hasBegun = m.comesTo(ctx, func() bool { return m.hasBegun(request.Item) })
		}
	}
	switch {
	case hasBegun:
		answer.Text, err = several.say("", "✅ A turn begins with %s."), nil
	case err != nil && !errors.Is(err, t3.ErrLost): // then T3 may have done it
		_ = m.change(undo)
	}
	if err == nil && request.Action == ipc.T3SendAll {
		m.locked(func() { m.noteGone(request.Item) })
	}
	return err
}

// whyNotNow says why a chat's messages can't go in now, or nil. The caller holds the store's lock.
func (m *member) whyNotNow(chat *chatState, mode string, texts ...string) error {
	working := m.latest(isAtWork)
	switch {
	case chat == nil:
		return errNotConnected
	case !m.isCurrent || m.view.thread.RuntimeMode != mode:
		return t3.ErrDown
	case m.hasOpenRequest(): // T3 can take the message for a no
		return errors.New("the agent waits for you; answer its card first")
	case working == "":
		return nil
	case working == m.stopped:
		return errors.New("the turn at work is just being stopped; try again in a moment")
	case slices.ContainsFunc(texts, stopsTurns.MatchString) && len(texts) > 1:
		return errors.New("one of them is a /goal, for which T3 would stop the turn at work. Send the others from /t3 waiting")
	case slices.ContainsFunc(texts, stopsTurns.MatchString) || strings.EqualFold(strings.TrimSpace(m.messages[m.runs[working].UserMessageID].Text), compact):
		return errors.New("T3 would stop the turn at work for it. It gets its own after that")
	case m.isClosed(chat, mode):
		return errors.New("the turn at work isn't one that this message may go into. It gets its own after that")
	}
	return nil
}

// gathered says what gather made one message of.
type gathered struct {
	run       string // that begins with it, or "" if nothing was to gather
	sent, all int    // how many messages are in it, of how many that wait
}

// say words what happens to one message, or to several, which it names in place of %s.
func (g gathered) say(one, several string) string {
	switch {
	case g.all < 2:
		return one
	case g.sent == g.all:
		return fmt.Sprintf(several, fmt.Sprintf("all %d queued messages", g.all))
	case g.sent == 1:
		return fmt.Sprintf(several, fmt.Sprintf("the first of %d queued messages", g.all)) + " The next can't go in together with it, so it still waits."
	}
	return fmt.Sprintf(several, fmt.Sprintf("the first %d of %d queued messages", g.sent, g.all)) + " The next can't go in together with them, so it still waits."
}

// gather makes one message of all that the chat's waiting card counts, in the first of them. One by one, each would
// interrupt most agents again. The first has everybody's words before any other goes, so whatever fails, T3 still has
// each of them, and another try goes on from there. The caller holds handing, so no more come meanwhile.
func (m *member) gather(ctx context.Context, request ipc.T3Request, mode string) (several gathered, err error) {
	var runs []t3.Run
	m.locked(func() {
		chat := m.chatAt(request.Chat)
		if chat == nil {
			err = errNotConnected
			return
		}
		runs = m.queuedOf(chat)
		var texts []string
		for _, run := range runs {
			texts = append(texts, m.messages[run.UserMessageID].Text)
		}
		if len(runs) > 1 {
			err = m.whyNotNow(chat, mode, texts...)
		}
	})
	if err != nil || len(runs) < 2 {
		return several, err
	}
	waiting, err := m.readQueue(ctx, runs)
	if err != nil {
		return several, err
	}
	if len(waiting) == 0 {
		return several, errNotWaiting
	}
	first := waiting[0]
	count, all := merge(waiting)
	several = gathered{first.run, count, len(waiting)}
	if count < 2 {
		return several, nil
	}
	if all.words != first.words {
		text, about := all.about.over(all.words)
		if err := m.give(ctx, map[string]any{"type": "queued-run.edit", "commandId": "c3:cmd:" + request.ID + ":edit", "threadId": m.id, "runId": first.run,
			"text": text, "context": about, "attachments": append([]json.RawMessage{}, all.files...)}); err != nil {
			return several, err
		}
		m.locked(func() { // T3 tells of it a moment later, and until then a card would show the old words
			message := m.messages[first.id]
			message.Text = text
			m.messages[first.id] = message
		})
	}
	if err := m.change(func() { // what C3 told the agent with one of them, it tells with the first now
		for _, one := range waiting[1:count] {
			for _, chat := range m.Chats {
				if chat.Sheet == one.id {
					chat.Sheet, m.isChanged = first.id, true
				}
			}
			if m.RunSheet[first.id] != sheetReplyAsked {
				m.setRunSheet(first.id, m.RunSheet[one.id])
			}
		}
	}); err != nil {
		return several, err
	}
	for _, one := range waiting[1:count] {
		if err := m.takeMerged(ctx, request.ID, first, one); err != nil {
			return several, err
		}
	}
	return several, nil
}

// takeMerged takes a message out of T3's queue whose words are in the first now.
func (m *member) takeMerged(ctx context.Context, id string, first, one queuedMessage) error {
	err := m.give(ctx, map[string]any{"type": "queued-run.cancel", "commandId": "c3:cmd:" + id + ":cancel:" + one.run, "threadId": m.id, "runId": one.run})
	isOut := err == nil
	if errors.As(err, new(*t3.CallError)) && m.comesTo(ctx, func() bool { return m.runs[one.run].Status != "queued" }) { // somebody did it in T3
		m.locked(func() { isOut = m.runs[one.run].Status == "cancelled" })
		err = nil
	}
	if err != nil {
		return err
	}
	return m.change(func() {
		if isOut {
			delete(m.Open, one.run) // else the chat hears that it was taken out (tick)
		}
		for _, chat := range m.Chats {
			if chat.Pending == one.id {
				chat.Pending = first.id
			}
		}
		m.noteGone(one.run)
		m.isChanged = true
	})
}

// hasBegun says whether a run has left T3's queue for a turn of its own. The caller holds the store's lock.
func (m *member) hasBegun(run string) bool {
	return !slices.Contains([]string{"", "queued", "cancelled"}, m.runs[run].Status)
}

// comesTo waits a moment for what T3 tells of the thread to catch up with what it answered.
func (m *member) comesTo(ctx context.Context, holds func() bool) bool {
	soon, cancel := context.WithTimeout(ctx, catchesUp)
	defer cancel()
	return until(soon, func() (isSo bool) {
		m.locked(func() { isSo = holds() })
		return isSo
	})
}

// noteGone leaves a run out of the waiting card, though T3 can show for another moment that it waits. The caller holds the
// store's lock.
func (m *member) noteGone(run string) {
	if m.goneQueued == nil {
		m.goneQueued = map[string]bool{}
	}
	m.goneQueued[run] = true
}

// holdCard leaves a chat's waiting card as it is until the caller lets it go on.
func (m *member) holdCard(route string) (letGo func()) {
	m.locked(func() { m.heldCard = route })
	return func() {
		m.locked(func() { m.heldCard = "" })
		wake(m.hasNews)
	}
}

// restartsOnSteer reports whether steering into a running turn interrupts and restarts the turn
// (Antigravity, ACP, and other non-native-steer drivers) rather than steering natively (Claude Code, Codex).
func restartsOnSteer(driver string) bool {
	return driver != "claudeAgent" && driver != "codex"
}

// activeDriver resolves the driver of the active run. The caller holds the store's lock.
func (m *member) activeDriver(working string, drivers map[string]string) string {
	if working == "" {
		return ""
	}
	run := m.runs[working]
	return cmp.Or(
		m.agents[run.ProviderThreadID].Driver,
		drivers[cmp.Or(run.ModelSelection.InstanceID, m.view.thread.ModelSelection.InstanceID)],
	)
}

// queuedOf returns what the waiting card of a chat counts, the next first: the owner's own messages from a Telegram chat without
// guests that T3 starts by itself after the turn at work, and that C3 saw come. The caller holds the store's lock.
func (m *member) queuedOf(chat *chatState) (queued []t3.Run) {
	if !chat.isTelegram() || chat.mayHaveGuests() || m.isMuted || m.isShut(chat) {
		return nil
	}
	for _, run := range m.runs {
		msg := m.messages[run.UserMessageID]
		isAuto := msg.DelegatedCompletion.ParentRunID != "" || msg.Notification.Source.Kind != ""
		if run.Status == "queued" && !run.QueueHeld && run.SteerWhenReadyRunID == "" &&
			msg.ID != "" && chat.isOurs(run.UserMessageID) && isOwnID(run.UserMessageID) &&
			!isAuto && !m.seededQueued[run.ID] && !m.notedMsgs[run.UserMessageID] && !m.goneQueued[run.ID] {
			queued = append(queued, run)
		}
	}
	slices.SortFunc(queued, func(a, b t3.Run) int {
		return cmp.Or(cmp.Compare(a.QueuePosition, b.QueuePosition), cmp.Compare(a.Ordinal, b.Ordinal))
	})
	return queued
}

// tellQueued updates or clears the broker's in-memory waiting card for each non-guest Telegram chat
// whose owner message is currently queued in T3 behind an active turn. It always names and acts on
// the oldest (next-in-FIFO) queued message, skips pure reaction/tap events, and retries failed writes
// on the next state change.
func (m *member) tellQueued() {
	if !m.canQueueCard {
		return
	}
	places := m.places()
	var frames []ipc.T3QueuedMsg
	m.runner.mu.Lock()
	drivers := maps.Clone(m.runner.drivers)
	m.runner.mu.Unlock()
	m.locked(func() {
		if !m.isKnown || !m.isCurrent {
			return
		}
		if m.queuedNoted == nil {
			m.queuedNoted = map[string]ipc.T3QueuedMsg{}
		}
		maps.DeleteFunc(m.queuedNoted, func(route string, _ ipc.T3QueuedMsg) bool {
			_, isHeld := places[route]
			return !isHeld || m.chatAt(route) == nil
		})
		maps.DeleteFunc(m.seededQueued, func(id string, _ bool) bool { return m.runs[id].Status != "queued" })
		maps.DeleteFunc(m.goneQueued, func(id string, _ bool) bool {
			return m.runs[id].Status != "queued" || m.runs[id].SteerWhenReadyRunID != ""
		})
		maps.DeleteFunc(m.notedMsgs, func(msgID string, _ bool) bool {
			if m.messages[msgID].ID == "" {
				return false
			}
			for _, run := range m.runs {
				if run.Status == "queued" && run.UserMessageID == msgID {
					return false
				}
			}
			return true
		})
		working := m.latest(isAtWork)
		restarts := restartsOnSteer(m.activeDriver(working, drivers))
		for _, chat := range m.Chats {
			if _, isHeld := places[chat.Route]; !isHeld {
				continue
			}
			prev := m.queuedNoted[chat.Route]
			if chat.Route == m.heldCard {
				continue
			}
			var queued []t3.Run
			if working != "" {
				queued = m.queuedOf(chat)
			}
			if len(queued) == 0 {
				if prev.RunID != "" {
					frames = append(frames, ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: chat.Route})
				}
				continue
			}
			head := queued[0]
			preview := oneLine(linkOfNote.ReplaceAllString(m.messages[head.UserMessageID].Text, ""), 80)
			next := ipc.T3QueuedMsg{
				Op:           ipc.OpT3Queued,
				Chat:         chat.Route,
				RunID:        head.ID,
				Preview:      preview,
				Count:        len(queued),
				RestartsTurn: restarts,
			}
			if prev == next {
				continue
			}
			frames = append(frames, next)
		}
	})
	for _, frame := range frames {
		if m.conn.WriteJSON(frame) == nil {
			m.locked(func() {
				if m.queuedNoted == nil {
					m.queuedNoted = map[string]ipc.T3QueuedMsg{}
				}
				m.queuedNoted[frame.Chat] = frame
			})
		}
	}
}
