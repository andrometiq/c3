package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	listedSteps = 100
	toldOfStep  = 200_000 // characters each way: the broker looks for keys in more than it shows, so none is cut in two
)

var errNotShown = errors.New("what the thread does can't be shown in this chat")

// steps lists what the thread's agent did, the last first, or tells all of one, which only T3 has.
func (r *runner) steps(ctx context.Context, request ipc.T3Request) (told []ipc.T3Step, err error) {
	m, err := r.member(request.ThreadID)
	if err != nil {
		return nil, err
	}
	m.locked(func() {
		chat := m.readerAt(request.Chat)
		if chat == nil {
			err = errNotShown
			return
		}
		runs := slices.DeleteFunc(slices.Collect(maps.Keys(m.runs)), func(run string) bool { return m.runs[run].Status == "rolled_back" || !m.isFor(chat, run) })
		for _, step := range slices.Backward(m.stepsOf(runs)) {
			if slices.Contains([]string{c3types.StepThought, c3types.StepSaid, c3types.StepPlan}, step.Kind) {
				continue
			}
			step.Status = m.endOf(m.items[step.ID])
			told = append(told, ipc.T3Step{Step: step})
		}
	})
	if err != nil || request.Item == "" {
		return told[:min(len(told), listedSteps)], err
	}
	asked := slices.IndexFunc(told, func(step ipc.T3Step) bool { return step.ID == request.Item })
	if asked < 0 {
		return nil, errors.New("T3 doesn't have this step any more")
	}
	var got struct{ Item json.RawMessage }
	if err := r.server.Call(ctx, "orchestration.getTurnItem", map[string]any{"threadId": m.id, "itemId": request.Item}, &got); err != nil {
		return nil, err
	}
	var item t3.TurnItem
	var more struct {
		Input, Output, Results json.RawMessage
		Result                 string
		ExitCode               int
	}
	if _ = json.Unmarshal(got.Item, &item); item.ID != request.Item {
		return nil, errors.New("T3 doesn't have this step any more")
	}
	_ = json.Unmarshal(got.Item, &more) // what can't be read is left out
	step := told[asked]
	m.locked(func() { step.Status = m.endOf(item) })
	step.Ended, step.Exit, step.Input = at(item.CompletedAt), more.ExitCode, cmp.Or(givenTo(item), inLines(more.Input))
	step.Output = cmp.Or(item.DiffStr, item.NewStr, more.Result, inLines(more.Output), inLines(more.Results))
	step.Input = strings.ToValidUTF8(step.Input[:min(len(step.Input), toldOfStep)], "")
	step.Output = strings.ToValidUTF8(step.Output[max(len(step.Output)-toldOfStep, 0):], "")
	return []ipc.T3Step{step}, nil
}

// isFor says whether a run may be shown in a chat: never one that another chat has a part in, and one that somebody
// typed into in T3's own window only in the owner's private chat.
func (c *conversation) isFor(chat *chatState, run string) bool {
	isGroup := strings.HasPrefix(chat.Route, "telegram/-")
	return !c.holds(run, chat.isForeign, map[string]bool{}) && (!isGroup || !c.isShared(chat, run))
}

// readerAt is the chat with a name if it may read what the thread does, else nil.
func (c *conversation) readerAt(route string) *chatState {
	if chat := c.chatAt(route); chat != nil && !chat.mayHaveGuests() && !c.isMuted {
		return chat
	}
	return nil
}

// endOf is how an item ended, if it did. What a turn leaves open is over with it, but for a subagent's work.
func (c *conversation) endOf(item t3.TurnItem) string {
	switch status := cmp.Or(stepStatus[item.Status], c3types.StepCompleted); {
	case item.Status == "cancelled" || item.Status == "interrupted":
		return c3types.WorkStopped
	case status == c3types.StepRunning && item.Type != "subagent" && isOver(c.runs[item.RunID]):
		return c3types.StepCompleted
	default:
		return status
	}
}

func givenTo(item t3.TurnItem) string {
	switch item.Type {
	case "command_execution":
		return shellCommand(item)
	case "file_change":
		if len(item.Changes) == 0 {
			item.Changes = []t3.Change{{Operation: item.Operation, Path: item.FileName}}
		}
		return changedFiles(item)
	}
	return cmp.Or(item.Prompt, item.Pattern, strings.Join(item.Patterns, "\n"))
}

// inLines writes a JSON value as a person reads it, and a text as it is.
func inLines(value json.RawMessage) string {
	var text string
	if json.Unmarshal(value, &text) == nil { // also for null
		return text
	}
	var lines bytes.Buffer
	_ = json.Indent(&lines, value, "", "  ")
	return lines.String()
}
