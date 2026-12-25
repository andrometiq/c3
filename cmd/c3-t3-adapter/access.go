package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"maps"
	"slices"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	fullMode   = "full-access"
	keepButton = "Keep full access"

	nowAutoText       = "This thread had full access. C3 set it to Auto, so risky steps are asked first; how much it asks depends on the agent."
	nowSupervisedText = "With this agent T3 approves everything on Auto, as with full access. C3 set the thread to Supervised, so it asks first."
	keptText          = "OK. When this work is done, your next message brings full access back. The agent then asks nobody first, whichever operator writes here. To stop this question for good here, send /t3."
)

// access is what C3 did to a thread's mode in the chat that it has, and what the owner said to that.
type access struct {
	Mode  string // that the thread had
	Low   string // that C3 gives it instead
	Card  string // the id of the question to the owner, another one each time; empty when none is open
	Stage string // of the owner's yes; empty without one

	IsUntold  bool   // C3 is taking Mode away, and no chat has heard of it yet
	IsInDoubt bool   // C3 tried to bring Mode back, and can't tell whether T3 did
	Later     string // a message that T3 took after that: once T3 shows it, the mode that it shows is the one it has
}

const (
	accessWanted = "wanted" // the owner tapped, and Mode isn't back yet
	accessKept   = "kept"   // it is back
)

func (a *access) line() string {
	if a.Low == "auto" {
		return nowAutoText
	}
	return nowSupervisedText
}

// endYes ends the owner's yes and the question for it: a guest wrote, or the thread has another chat. What C3 still
// has to put right in T3, or to tell, stays.
func (c *conversation) endYes() {
	if a := c.Access; a != nil {
		if a.Stage, a.Card, c.isChanged = "", "", true; !a.IsUntold && !a.IsInDoubt {
			c.Access = nil
		}
	}
}

// settleAccess settles how freely the agent may do what comes from the chat next. It returns the mode that the thread
// has then, and what it told the chat. An agent that a chat steers asks before risky steps, unless the owner has said
// otherwise, for this thread or for the whole chat. A guest's words never get more than that.
//
// Only dispatch may raise the mode, and only on the owner's tap: a chat's place on the owner's list keeps C3 from
// lowering, no more.
func (m *member) settleAccess(ctx context.Context, messages []c3types.Inbound, isDispatch bool) (mode, said string, err error) {
	m.settling.Lock()
	defer m.settling.Unlock()
	var thread t3.Thread
	var isCurrent bool
	var blocked *t3.CallError
	m.locked(func() { thread, isCurrent, blocked = m.view.thread, m.isCurrent, m.blocked })
	switch { // the thread may have got full access that C3 hasn't heard of
	case !isCurrent && blocked != nil:
		return "", "", &t3.CallError{Method: blocked.Method, Request: blocked.Request, Reason: blocked.Reason} // no message is refused, so all are kept
	case !isCurrent:
		return "", "", t3.ErrDown
	}
	kind, err := m.driver(ctx, thread.ModelSelection.InstanceID)
	if err != nil {
		return "", "", err
	}
	low := "auto"
	if kind == "acpRegistry" { // for these T3 answers every request itself with yes, on Auto too
		low = "approval-required"
	}
	isRisky := func(mode string) bool { return mode == fullMode || mode == "auto" && low != "auto" }
	hasGuest := slices.ContainsFunc(messages, isFromGuest)
	if mode, err := m.endDoubt(ctx, hasGuest, func(mode string) string {
		if isRisky(mode) {
			return low
		}
		return mode
	}); mode != "" || err != nil {
		return mode, "", err
	}

	var route string
	var known access
	var isDue, isIdle, isGuestWaiting bool
	if err := m.change(func() {
		mode, route = m.view.thread.RuntimeMode, m.chat().Route
		if a := m.Access; a != nil {
			switch isDue = a.IsUntold && mode == a.Low && mode == low; { // Low can be from another agent
			case isDue: // only T3's answer to that was lost
			case mode != a.Mode && (mode != a.Low || a.Stage == accessKept): // somebody changed it in T3, and that counts
				m.Access, m.isChanged = nil, true
			case mode == a.Mode && a.Stage == accessWanted:
				a.Stage, m.isChanged = accessKept, true
			}
		}
		if m.Access != nil {
			known = *m.Access
		}
		isIdle, isGuestWaiting = m.latest(isAtWork) == "", m.isGuestWaiting()
	}); err != nil {
		return "", "", err
	}
	mayRaise := isDispatch && known.Stage == accessWanted && isIdle && !isGuestWaiting
	if !isRisky(mode) && !mayRaise && !isDue {
		return mode, "", nil
	}
	word := ipc.FullAccessNever
	if !hasGuest {
		word = m.brokerOnAccess(ctx, route)
	}
	isAllowed := word == ipc.FullAccessKeep || word == ipc.FullAccessAsk && known.Stage != ""
	switch {
	case isDue:
		return mode, known.line(), m.tellLow(route, word)
	case mayRaise && isAllowed:
		return m.raise(ctx, known.Mode, mode)
	case !isRisky(mode):
		return mode, "", nil
	case isAllowed && !isGuestWaiting && !known.IsUntold: // else T3 may have lowered it, and not shown that yet
		return mode, "", m.change(func() {
			if known.Stage == "" { // the owner put the chat on the list since
				m.Access, m.isChanged = nil, true
			}
		})
	}
	next := access{Mode: mode, Low: low, IsUntold: true}
	if err := m.change(func() {
		if m.Access != nil { // the yes can have ended while the broker was asked
			next.Stage = m.Access.Stage
		}
		m.Access, m.isChanged = &next, true
	}); err != nil {
		return "", "", err
	}
	err = m.setMode(ctx, low)
	var refused *t3.CallError
	if errors.As(err, &refused) { // so C3 did nothing, and what comes next in T3 is somebody else's
		if err := m.change(func() {
			known.Stage = m.Access.Stage // the yes can have ended meanwhile
			if m.Access, m.isChanged = &known, true; known.Stage == "" {
				m.endYes()
			}
		}); err != nil {
			return "", "", err
		}
	}
	switch {
	case isRefusal(err): // T3 may do so while the agent works
		return "", "", errFull
	case err != nil:
		return "", "", err
	}
	return low, next.line(), m.tellLow(route, word)
}

func isRefusal(err error) bool {
	var refused *t3.CallError
	return errors.As(err, &refused) && !refused.LacksRight
}

// endDoubt makes sure of the mode that a thread has, before anything else goes on. Where T3 may have raised it, C3
// lowers it, and goes on when T3 shows that. A guest's message ends the owner's yes first. The mode that it returns, if
// any, is where it ends for now.
func (m *member) endDoubt(ctx context.Context, hasGuest bool, safe func(mode string) string) (mode string, err error) {
	var isInDoubt, isYes bool
	var route string
	if err := m.change(func() {
		if hasGuest {
			m.endYes()
		}
		mode, route = m.view.thread.RuntimeMode, m.chat().Route
		if a := m.Access; a != nil && a.IsInDoubt {
			if _, isShown := m.messages[a.Later]; isShown {
				m.noDoubt()
			} else {
				isInDoubt, isYes = true, a.Stage != ""
			}
		}
	}); err != nil || !isInDoubt {
		return "", err
	}
	switch err := m.setMode(ctx, safe(mode)); {
	case isRefusal(err) && isYes && slices.Contains([]string{ipc.FullAccessKeep, ipc.FullAccessAsk}, m.brokerOnAccess(ctx, route)):
		return mode, nil // it holds up nothing that the owner wants to run freely
	case isRefusal(err):
		return "", errFull
	case err != nil:
		return "", err
	}
	return "", m.change(m.noDoubt)
}

func (c *conversation) noDoubt() {
	c.Access.IsInDoubt, c.Access.Later, c.isChanged = false, "", true
	if c.Access.Stage == "" {
		c.endYes()
	}
}

// tellLow tells the chat that C3 lowered the mode, and asks the owner if they want to keep it. If the thread has
// another chat by now, that one is told with its next message.
func (m *member) tellLow(route, word string) error {
	return m.change(func() {
		m.FullRun, m.isChanged = m.latest(isAtWork), true
		a, chat := m.Access, m.chat()
		if a == nil || chat.Route != route {
			return
		}
		a.IsUntold = false
		switch {
		case word == ipc.FullAccessNever:
			m.Access = nil
			m.say(chat, a.line())
		case a.Stage != "": // the yes stands, and brings the mode back when it can
			a.Stage = accessWanted
			m.say(chat, a.line())
		default: // the button comes only once this broker has given a clear answer (offers.go)
			a.Card = rand.Text()
			m.sayWith(chat, a.Card, a.line())
		}
	})
}

// raise gives a thread back what the owner wants it to keep. When T3 refuses, the message goes in all the same.
func (m *member) raise(ctx context.Context, high, low string) (mode, said string, err error) {
	hasLeft := false // the chat
	if err := m.change(func() {
		if hasLeft = m.Access == nil || m.Access.Stage == ""; !hasLeft {
			m.Access.IsInDoubt, m.isChanged = true, true
		}
	}); err != nil || hasLeft {
		return "", "", cmp.Or(err, t3.ErrDown)
	}
	err = m.setMode(ctx, high)
	var refused *t3.CallError
	if errors.As(err, &refused) { // T3 can have done it all the same
		name := map[string]string{"auto": "Auto", "approval-required": "Supervised"}[low]
		return low, "", m.change(func() {
			m.tell(m.chat(), "raise", refused.Reason, "T3 doesn't give full access back now: "+refused.Reason+" Your message went in on "+name+".")
		})
	}
	if err != nil {
		return "", "", err
	}
	if err := m.change(func() {
		if hasLeft = m.Access.Stage == ""; !hasLeft { // else the doubt stays, and has the mode lowered again
			m.Access.Stage, m.Access.IsInDoubt, m.isChanged = accessKept, false, true
		}
	}); err != nil || hasLeft {
		return "", "", cmp.Or(err, t3.ErrDown)
	}
	return high, "", nil
}

// setMode returns once T3 has told of the change with the thread's events too, so that C3 never goes by an older word.
func (m *member) setMode(ctx context.Context, mode string) error {
	var before int
	m.locked(func() { before = m.threadWords })
	if err := m.server.Call(ctx, "orchestration.dispatchCommand", map[string]any{"type": "thread.runtime-mode.set", "commandId": "c3:cmd:" + rand.Text(),
		"threadId": m.id, "runtimeMode": mode}, nil); err != nil {
		return err
	}
	if !m.waitFor(ctx, endKnownWithin, func() bool { return m.threadWords > before && m.view.thread.RuntimeMode == mode }) {
		return t3.ErrDown
	}
	return nil
}

// whyFull says why a message has to wait for T3 to lower the mode.
func (c *conversation) whyFull() string {
	switch {
	case c.view.thread.RuntimeMode == fullMode:
		return "This thread has full access, and T3 doesn't change that while it works."
	case c.Access != nil && c.Access.IsInDoubt:
		return "T3 may have given this thread its full access back, and doesn't change the mode while it works."
	}
	return "With this agent T3 approves everything on Auto, and doesn't change that while it works."
}

// brokerOnAccess asks C3's broker whether a thread may keep full access in the chat that it has. Without a clear
// answer it is "", which allows nothing.
func (m *member) brokerOnAccess(ctx context.Context, route string) string {
	result := m.session.CallTool(ctx, m.conn, ipc.ToolFullAccess, map[string]any{"only_route": route})
	word := resultText(result)
	if result.IsError || !slices.Contains([]string{ipc.FullAccessKeep, ipc.FullAccessAsk, ipc.FullAccessNever}, word) {
		return ""
	}
	m.locked(func() { m.canAskOwner = word != ipc.FullAccessNever })
	return word
}

// askBroker asks it for an owner's question from before this connection: an older broker would let any operator tap.
func (m *member) askBroker() {
	places := m.places()
	m.locked(func() {
		route := m.chat().Route
		if _, isHeld := places[route]; isHeld && !m.hasAskedBroker && m.Access != nil && m.Access.Card != "" {
			m.hasAskedBroker = true
			m.working.Go(func() { m.brokerOnAccess(m.ctx, route); wake(m.hasNews) })
		}
	})
}

// isGuestWaiting says whether T3 may still start a turn by itself that a guest's message is behind, also one from a
// chat that the thread had before. T3 gives a turn the mode that the thread has as it starts.
func (c *conversation) isGuestWaiting() bool {
	due := append(c.taskRuns(), slices.Collect(maps.Keys(c.Open))...)
	for id, run := range c.runs {
		if run.Status == "queued" || c.isGoingOn(id) {
			due = append(due, id)
		}
	}
	return len(c.unseen) > 0 || slices.ContainsFunc(due, func(run string) bool {
		return isGuests(c.runs[run].UserMessageID) || c.holds(run, func(message t3.Message) bool { return isGuests(message.ID) }, map[string]bool{})
	})
}

// keep notes the owner's tap. It changes nothing in T3: while a turn runs, T3 may refuse that, and a guest's message
// may be on its way in.
func (m *member) keep(c card) (done string, came call, err error) {
	return done, came, m.change(func() {
		if m.Access != nil && m.Access.Card == c.id {
			m.Access.Card, m.Access.Stage, m.isChanged = "", accessWanted, true
			m.untell(m.chat(), "raise")
			done, came = keptText, taken
		}
	})
}
