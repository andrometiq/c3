package main

import (
	"cmp"
	"context"
	"errors"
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
			answer.Text = "✅ It goes into the turn at work."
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
