package main

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

// stopsTurns matches a message for which T3 ends the turn that it is sent into.
var stopsTurns = regexp.MustCompile(`^\s*/goal(\s|$)`)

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
			err = errors.New("this message doesn't wait in T3 any more")
		}
	}
	return m, told, err
}

// actOnWaiting has one of those messages go in now, or never. T3 looks again whether it still waits.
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
	r.mu.Lock()
	drivers := maps.Clone(r.drivers)
	r.mu.Unlock()
	undo := func() {}
	saved := m.change(func() {
		working, chat, message := m.latest(isAtWork), m.chatAt(request.Chat), m.messages[m.runs[request.Item].UserMessageID]
		switch {
		case chat == nil:
			err = errNotConnected
		case !m.isCurrent || m.view.thread.RuntimeMode != mode:
			err = t3.ErrDown
		case m.hasOpenRequest(): // T3 can take the message for a no
			err = errors.New("the agent waits for you; answer its card first")
		case working == "":
			command["type"], answer.Text = "queued-run.start", "✅ Its turn begins. What T3 held back with it follows."
		case working == m.stopped:
			err = errors.New("the turn at work is just being stopped; try again in a moment")
		case stopsTurns.MatchString(message.Text) || strings.EqualFold(strings.TrimSpace(m.messages[m.runs[working].UserMessageID].Text), compact):
			err = errors.New("T3 would stop the turn at work for it. It gets its own after that")
		case m.isClosed(chat, mode):
			err = errors.New("the turn at work isn't one that this message may go into. It gets its own after that")
		default:
			delete(command, "runId")
			command["type"], command["queuedRunId"], command["targetRunId"] = "queued-message.promote-to-steer", request.Item, working
			if restartsOnSteer(m.activeDriver(working, drivers)) {
				answer.Text = "✅ Interrupting the current turn and sending it now."
			} else {
				answer.Text = "✅ It goes into the turn at work."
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
	if err = r.give(ctx, command); err != nil && !errors.Is(err, t3.ErrLost) { // then T3 may have done it
		_ = m.change(undo)
	}
	return err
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
			var queued []t3.Run
			if working != "" && chat.isTelegram() && !chat.mayHaveGuests() && !m.isMuted && !m.isShut(chat) {
				for _, run := range m.runs {
					msg := m.messages[run.UserMessageID]
					isAuto := msg.DelegatedCompletion.ParentRunID != "" || msg.Notification.Source.Kind != ""
					if run.Status == "queued" && !run.QueueHeld && run.SteerWhenReadyRunID == "" &&
						msg.ID != "" && chat.isOurs(run.UserMessageID) && isOwnID(run.UserMessageID) &&
						!isAuto && !m.seededQueued[run.ID] && !m.notedMsgs[run.UserMessageID] {
						queued = append(queued, run)
					}
				}
				slices.SortFunc(queued, func(a, b t3.Run) int {
					return cmp.Or(cmp.Compare(a.QueuePosition, b.QueuePosition), cmp.Compare(a.Ordinal, b.Ordinal))
				})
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
