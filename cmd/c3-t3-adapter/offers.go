package main

import (
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/t3"
)

const (
	goOnButton = "Go on when it ends"
	killButton = "Kill the agent"

	limitEnds = "Mon 2 Jan at 15:04."
	stuckText = "The agent still works, 15 seconds after /stop."
	killText  = " You can kill it; work that it hasn't saved is lost then."
)

var stopPatience time.Duration = 15 // multiples of m.delay (seconds in production)

// offers are the cards for what C3 itself can do about a run: a line of its own with one button. A chat that guests
// read gets none, and the owner the line alone.
func (m *member) offers(chat *chatState, now time.Time) (offers []card) {
	if !chat.isTelegram() || chat.mayHaveGuests() || m.isMuted || m.isShut(chat) {
		return nil
	}
	offer := func(id, run, button, line, more string, isOpen bool) {
		if isTapped := chat.tapped[id] != ""; !chat.isClosed(id) && (isOpen || isTapped) {
			offers = append(offers, card{id: id, item: t3.TurnItem{ID: id, RunID: run}, text: line + more, line: line, button: button, isDone: isTapped})
		}
	}
	run := m.latest(func(run t3.Run) bool {
		return run.Status != "queued" && run.Status != "cancelled" && run.Status != "rolled_back"
	})
	limit := m.lastError(run)
	if ends, err := time.Parse(time.RFC3339, limit.Failure.ResetAt); err == nil && isLimit(limit) && m.runs[run].Status == "failed" && m.isAskedFor(run) {
		offer(m.cardID(run, goOnButton), run, goOnButton, m.failure(run), "", now.Before(ends) && !m.isGoingOn(run))
	}
	if _, off := m.server.Offers(); off[t3.ForceStop] == "" {
		offer(m.killID(), m.Stuck, killButton, m.stuckLine(chat), killText, isAtWork(m.runs[m.Stuck]))
	}
	if a := m.Access; a != nil && a.Card != "" {
		offer(a.Card, "", keepButton, a.line(), "", m.canAskOwner && (a.IsUntold || m.view.thread.RuntimeMode == a.Low)) // somebody can change it in T3 meanwhile
	}
	return offers
}

func (m *member) hasOffer(chat *chatState, id string) bool {
	return slices.ContainsFunc(m.offers(chat, time.Now()), func(c card) bool { return c.id == id })
}

func (c *conversation) killID() string { return c.cardID(c.Stuck, killButton, fmt.Sprint(c.Offers)) }

// isGoingOn says whether T3 goes on with a run by itself when its usage limit ends.
func (c *conversation) isGoingOn(run string) bool {
	recovery := c.view.thread.LimitRecovery
	return recovery.RunID == run && recovery.AutoResume
}

// takeUp does what an offer's button says, and tells what came of it. While T3 can't be reached, the next look tries again.
func (m *member) takeUp(chat *chatState, c card) {
	do := m.goOn
	switch c.button {
	case killButton:
		do = m.kill
	case keepButton:
		do = m.keep
	}
	done, came, err := do(c)
	if errors.Is(err, t3.ErrLost) {
		m.rest(m.delay) // the thread's events broke off too; isCurrent is to show that before another try
	}
	_ = m.change(func() {
		if err != nil {
			delete(m.calls, c.about())
			m.isUnsure[c.id] = m.isUnsure[c.id] || errors.Is(err, t3.ErrLost)
			return
		}
		m.calls[c.about()] = came
		m.close(chat, c.id)
		if done != "" {
			m.say(chat, done)
		}
	})
	if err == nil {
		wake(m.hasNews)
	}
}

// goOn has T3 go on with a run when its usage limit ends.
func (m *member) goOn(c card) (done string, came call, err error) {
	var resetAt string
	run := c.item.RunID
	m.locked(func() { resetAt = m.lastError(run).Failure.ResetAt })
	err = m.give(m.ctx, map[string]any{"type": "thread.metadata.update", "commandId": "c3:cmd:" + rand.Text(), "threadId": m.id,
		"limitRecovery": map[string]any{"runId": run, "resetAt": resetAt, "autoResume": true}})
	var refused *t3.CallError
	if errors.As(err, &refused) {
		return "T3 won't go on by itself: " + refused.Reason, declined, nil
	}
	ends, _ := time.Parse(time.RFC3339, resetAt)
	return "T3 goes on with this turn by itself when the limit ends, on " + ends.Local().Format(limitEnds), taken, err
}

// watchStop tells when the agent still works a while after /stop: the chat that sent it, and those that asked for the
// turn. A later /stop has a watch of its own.
func (m *member) watchStop(chat *chatState, run string, stop int) {
	isKnown := false // T3 may be away just now
	for m.rest(stopPatience * m.delay); m.ctx.Err() == nil && !isKnown; m.rest(m.delay) {
		_ = m.change(func() {
			now := m.latest(isAtWork)
			isSame := now == run || m.hasStop(now) // the stop can come before C3 has heard of the run
			if isKnown = m.isCurrent; isKnown && m.has(chat) && m.stops == stop && now != "" && isSame {
				m.Stuck = now
				m.Offers++
				m.tellStuck(now)
			}
		})
	}
}

func (c *conversation) tellStuck(run string) {
	for _, chat := range c.Chats {
		if chat == c.stopper {
			c.sayWith(chat, c.killID(), stuckText)
		} else if c.hears(chat) != c.hears(c.stopper) && c.turnOf(chat, run) == chatTurn {
			c.sayOf(chat, run, c.killID(), c.stuckLine(chat))
		}
	}
}

func (c *conversation) stuckLine(chat *chatState) string {
	if !c.has(c.stopper) || c.hears(chat) == c.hears(c.stopper) {
		return stuckText
	}
	return stuckText + " The /stop came from " + c.stopper.fullName() + "."
}

// hasStop says whether T3 was asked to stop a run, and that still counts.
func (c *conversation) hasStop(run string) bool {
	for _, item := range c.items {
		if item.Type == "run_interrupt_request" && item.RunID == run && item.Status != "cancelled" {
			return true
		}
	}
	return false
}

// kill ends the agent's process. T3 can only do that if it has one for this thread alone. It would also end an idle
// agent with its background work, so C3 looks each time whether the turn still goes on.
func (m *member) kill(c card) (done string, came call, err error) {
	run := c.item.RunID
	var isCurrent, isOver, isUnsure bool
	m.locked(func() { isCurrent, isOver, isUnsure = m.isCurrent, !isAtWork(m.runs[run]), m.isUnsure[c.id] })
	const lost = "The turn is over. C3 can't tell whether T3 killed the agent, because its answer got lost."
	switch {
	case !isCurrent:
		return "", 0, t3.ErrDown
	case isOver && isUnsure:
		return lost, 0, nil
	case isOver:
		return "", 0, nil
	}
	var result struct{ Outcome string }
	err = m.server.Call(m.ctx, "orchestration.forceStopThread", map[string]any{"threadId": m.id, "runId": run}, &result)
	var refused *t3.CallError
	switch {
	case errors.As(err, &refused) && refused.Reason == "superseded" && isUnsure:
		return lost, 0, nil
	case errors.As(err, &refused) && refused.Reason == "superseded":
		return "Nothing was killed: a new turn has begun.", declined, nil
	case errors.As(err, &refused):
		return strings.TrimSpace("T3 couldn't kill the agent. " + refused.Reason), declined, nil
	}
	switch result.Outcome {
	case "killed":
		done = "The agent was killed. Your next message starts it again."
	case "releasing":
		done = "The turn has ended; the agent is still shutting down."
	case "shared":
		done = "The turn has ended, but nothing was killed: the agent's process works for other threads too. Stop those to end it."
	default:
		done = "The turn has ended, and T3 closed the agent's session. It names no process that it killed."
	}
	return done, taken, err
}

// whyOver says why an offer is over that did nothing.
func (m *member) whyOver(chat *chatState, c card) string {
	switch run := c.item.RunID; {
	case m.calls[c.about()] == declined:
		return "T3 refused"
	case m.isUnsure[c.id]:
		return "Not known whether T3 did it"
	case chat.Told["T3"] != "":
		return "T3 can't be reached"
	case c.button == keepButton:
		return "No longer open"
	case c.button == killButton && isAtWork(m.runs[run]):
		return "There is a newer one"
	case c.button == killButton:
		return "The turn is over"
	case m.isGoingOn(run):
		return "T3 goes on by itself"
	case m.currentRun() != run:
		return "Another turn has begun"
	}
	return "The limit has ended"
}
