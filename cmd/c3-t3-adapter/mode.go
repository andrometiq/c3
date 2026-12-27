package main

import (
	"context"
	"errors"
	"slices"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	nextFullText  = "Your next message starts with full access. The agent then asks nobody, whichever operator writes here."
	laterFullText = "When this turn is over, your next message starts with full access. The agent then asks nobody, whichever operator writes here."
	staysFullText = "Full access stays. The agent asks nobody, whichever operator writes here."
	turnGoesOn    = " The turn at work goes on as it began."
)

var (
	errOnlyIdle     = errors.New("T3 changes that only when the thread is idle. Tap again then")
	errNoSuchMode   = errors.New("this agent can't have that mode from here")
	errOtherAgent   = errors.New("the thread has another agent now. Send /t3 again")
	errNoFullAccess = errors.New("this chat can't have full access, or C3 can't tell whether it has guests")
)

// modesFor are the modes that any operator can give a thread with that kind of agent. Full access is never one of them.
// An agent for which T3 says yes to everything on Auto has only the mode in which it asks.
func modesFor(driver string) []string {
	if low := lowFor(driver); low != "auto" {
		return []string{low}
	}
	return slices.Clone(strictness)
}

// chooseMode sets the mode that an operator chose on /t3's page. That ends the owner's yes to full access.
func (r *runner) chooseMode(ctx context.Context, request ipc.T3Request, answer *ipc.T3Answer) error {
	ctx, cancel := context.WithTimeout(ctx, actWithin)
	defer cancel()
	m, err := r.member(request.ThreadID)
	if err != nil {
		return err
	}
	if err := m.lockHanding(ctx); err != nil {
		return err
	}
	defer m.handing.Unlock()
	m.settling.Lock()
	defer m.settling.Unlock()
	agent := m.known().ModelSelection.InstanceID
	kind, err := m.driver(ctx, agent)
	if err != nil {
		return err
	}
	var thread t3.Thread
	var isCurrent, isIts, isAtTurn, isBusy, isInDoubt bool
	m.locked(func() {
		thread, isCurrent, isIts = m.view.thread, m.isCurrent, m.chatAt(request.Chat) != nil
		isInDoubt = m.Access != nil && (m.Access.IsInDoubt || m.Access.IsUntold) // T3 may have another mode than it showed last
		isAtTurn = m.latest(isAtWork) != ""
		isBusy = isAtTurn || len(m.taskRuns(0)) > 0
	})
	switch {
	case !isIts:
		return errNotConnected
	case !isCurrent:
		return t3.ErrDown
	case thread.ModelSelection.InstanceID != agent:
		return errOtherAgent
	case !slices.Contains(modesFor(kind), request.Mode):
		return errNoSuchMode
	}
	isNew := thread.RuntimeMode != request.Mode
	if isNew || isInDoubt {
		err = m.setMode(ctx, request.Mode)
	}
	m.locked(func() { isCurrent = m.isCurrent })
	if errors.Is(err, t3.ErrDown) && isCurrent { // T3 took it, and hasn't shown it
		err = context.DeadlineExceeded
	}
	if errors.As(err, new(*t3.CallError)) { // so nothing changed, and the yes stands
		if isRefusal(err) && isBusy {
			return errOnlyIdle
		}
		return err
	}
	if saved := m.change(func() {
		if err != nil { // T3 may have done it
			m.endYes()
		} else if m.Access != nil {
			m.Access, m.isChanged = nil, true
		}
	}); err != nil || saved != nil {
		return errors.Join(err, saved)
	}
	if answer.Text = "Now: " + modeNames[request.Mode] + "."; isNew && isAtTurn {
		answer.Text += turnGoesOn
	}
	return nil
}

// giveFull notes the owner's yes to full access, which their tap on /t3's page is: the broker checks that it was theirs.
// Like the one under C3's question (keep), it changes nothing in T3. settleAccess raises the mode right before the next
// message that may have it.
func (r *runner) giveFull(ctx context.Context, request ipc.T3Request, answer *ipc.T3Answer) error {
	ctx, cancel := context.WithTimeout(ctx, actWithin)
	defer cancel()
	m, err := r.member(request.ThreadID)
	if err != nil {
		return err
	}
	if err := m.lockHanding(ctx); err != nil {
		return err
	}
	defer m.handing.Unlock()
	var chat *chatState
	var isOpen bool // C3 doesn't know yet what became of an earlier change of the mode
	m.locked(func() { chat, isOpen = m.telegram(), m.Access != nil && (m.Access.IsUntold || m.Access.IsInDoubt) })
	if chat == nil || chat.Route != request.Chat {
		return errNotConnected
	}
	if isOpen {
		if _, _, err := m.settleAccess(ctx, nil, false); err != nil {
			return err
		}
	}
	m.settling.Lock()
	defer m.settling.Unlock()
	word := m.brokerOnAccess(ctx, request.Chat)
	if word != ipc.FullAccessAsk && word != ipc.FullAccessKeep {
		return errNoFullAccess
	}
	saved := m.change(func() {
		thread, was := m.view.thread, m.Access
		switch {
		case m.telegram() != chat:
			err = errNotConnected
		case !m.isCurrent || was != nil && was.IsUntold && !was.IsShown: // C3 is taking a mode away
			err = t3.ErrDown
		case request.Instance == "" || thread.ModelSelection.InstanceID != request.Instance:
			err = errOtherAgent
		case chat.mayHaveGuests():
			err = errNoFullAccess
		}
		if err != nil {
			return
		}
		yes := &access{Mode: fullMode, Low: thread.RuntimeMode, Stage: accessWanted}
		answer.Text = nextFullText
		if was != nil {
			yes.IsInDoubt, yes.Later = was.IsInDoubt, was.Later
		}
		if thread.RuntimeMode == fullMode {
			yes.Stage, answer.Text = accessKept, staysFullText
		} else if m.Strict = thread.RuntimeMode; m.latest(isAtWork) != "" {
			answer.Text = laterFullText
		}
		m.Access, m.isChanged = yes, true
		m.untell(chat, "raise")
	})
	return errors.Join(err, saved)
}
