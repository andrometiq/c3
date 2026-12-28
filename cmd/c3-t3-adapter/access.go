package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	fullMode   = "full-access"
	keepButton = "Full access for this thread"

	nowAutoText       = "This thread had full access. C3 set it to Auto, so risky steps are asked first; how much it asks depends on the agent."
	forPageText       = "A page's script sent the agent something, and that never runs with full access. So C3 took it away until your next message. This is said once."
	nowStricterText   = "This thread had full access. C3 set it to %s, so it asks first."
	nowSupervisedText = "With this agent T3 approves everything on Auto, as with full access. C3 set the thread to Supervised, so it asks first."
	keptText          = "OK. When this work is done, your next message brings full access back. The agent then asks nobody first, whichever operator writes here. To stop this question for good here, send /t3."
)

// access is what C3 did to a thread's mode in the chat that it has, and what the owner said to that. lower alone sets
// Mode and Low, and Mode stays what the thread had before C3 took anything. Only the owner's tap begins a yes. It goes
// between wanted and kept as C3 takes the mode and gives it back, and it ends with a guest, a move, another agent, a chat
// that may not have it, or a change in T3 by somebody else (isChangedInT3); a call that T3 refuses ends nothing.
type access struct {
	Mode  string // that the thread had
	Low   string // that C3 gives it instead
	Card  string // the id of the question to the owner, another one each time; empty when none is open
	Stage string // of the owner's yes; empty without one

	IsUntold  bool   // C3 is taking Mode away, and no chat has heard of it yet
	IsShown   bool   // T3 has shown Low since
	IsInDoubt bool   // C3 tried to bring Mode back, and can't tell whether T3 did
	Later     string // a message that T3 took after that: once T3 shows it, the mode that it shows is the one it has
}

const (
	accessWanted = "wanted" // the owner tapped, and Mode isn't back yet
	accessKept   = "kept"   // it is back; when C3 takes it away once more, the yes is accessWanted again
)

var modeNames = map[string]string{"approval-required": "Supervised", "auto-accept-edits": "Auto-accept edits", "auto": "Auto", fullMode: "Full access"}

// strictness has the modes in which T3 asks, the strictest first.
var strictness = []string{"approval-required", "auto-accept-edits", "auto"}

func (a *access) line() string {
	switch {
	case a.Low == "auto":
		return nowAutoText
	case a.Mode == fullMode:
		return fmt.Sprintf(nowStricterText, modeNames[a.Low])
	}
	return nowSupervisedText
}

// endYes ends the owner's yes and the question for it: a guest wrote, or the thread has another chat. What C3 still
// has to put right in T3, or to tell, stays.
func (c *conversation) endYes() {
	if c.Access != nil {
		c.dropYes()
		c.isChanged = true
	}
}

func (s *threadState) dropYes() {
	if a := s.Access; !a.IsUntold && !a.IsInDoubt {
		s.Access = nil
	} else {
		a.Stage, a.Card = "", ""
	}
}

// leaveAgent ends every yes as the thread gets another agent, which full access for the one before gives nothing.
func (c *conversation) leaveAgent() {
	c.endYes()
	if a := c.Access; a != nil && a.Mode == fullMode {
		a.Mode = a.Low
	}
}

func (s *threadState) hasYes() bool { return s.Access != nil && s.Access.Stage != "" }

// settleAccess settles how freely the agent may do what comes from the chat next. It returns the mode that the thread
// has then, and what it told the chat. An agent that a chat steers asks before risky steps, unless the owner has said
// otherwise, for this thread or for the whole chat. A guest's words never get more than that, nor do a page's. But those
// don't end the owner's yes: it brings the mode back with the owner's own next message.
//
// Only dispatch may raise the mode, and only on the owner's tap: a chat's place on the owner's list keeps C3 from
// lowering, no more.
func (m *member) settleAccess(ctx context.Context, messages []c3types.Inbound, isDispatch bool) (mode, said string, err error) {
	m.settling.Lock()
	defer m.settling.Unlock()
	var thread t3.Thread
	var isCurrent bool
	var blocked *t3.CallError
	var strict string
	m.locked(func() { thread, isCurrent, blocked, strict = m.view.thread, m.isCurrent, m.blocked, m.Strict })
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
	low := stricter(lowFor(kind), strict)
	isRisky := func(mode string) bool { return mode == fullMode || mode == "auto" && lowFor(kind) != "auto" }
	hasGuest, isOwners := slices.ContainsFunc(messages, isFromGuest), allOf(messages, isOwn)
	if mode, err := m.endDoubt(ctx, hasGuest, isOwners, func(mode string) string {
		if isRisky(mode) {
			return low
		}
		return mode
	}); mode != "" || err != nil {
		return mode, "", err
	}

	var route string // empty: no chat can say yes
	var known access
	var from *chatState // who wrote
	var isDue, isIdle, isOtherWaiting bool
	if err := m.change(func() {
		if mode = m.view.thread.RuntimeMode; m.telegram() != nil {
			route = m.telegram().Route
		}
		if len(messages) > 0 {
			from = m.chatOf(&messages[0])
		}
		if a := m.Access; a != nil {
			switch isDue = a.IsUntold && mode == a.Low && mode == low; { // Low can be from another agent
			case isDue: // only T3's answer to that was lost
			case m.isChangedInT3(mode):
				m.Access, m.isChanged = nil, true
			case mode == a.Mode && a.Stage == accessWanted && !a.IsUntold: // else T3 may have lowered it, and not shown that yet
				a.Stage, m.isChanged = accessKept, true
			}
		}
		if m.Access != nil {
			known = *m.Access
		}
		isIdle, isOtherWaiting = m.latest(isAtWork) == "", m.isOtherWaiting()
	}); err != nil {
		return "", "", err
	}
	mayRaise := isDispatch && known.Stage == accessWanted && mode != known.Mode && isIdle && !isOtherWaiting
	if !isRisky(mode) && !mayRaise && !isDue {
		return mode, "", nil
	}
	word := ipc.FullAccessNever
	if !hasGuest {
		word = m.brokerOnAccess(ctx, route)
	}
	m.locked(func() {
		isCurrent = m.view.thread.RuntimeMode == mode && m.view.thread.ModelSelection.InstanceID == thread.ModelSelection.InstanceID &&
			(m.Access == nil && known == access{} || m.Access != nil && *m.Access == known)
	})
	if !isCurrent { // the caller tries again
		return "", "", t3.ErrDown
	}
	isAllowed := isOwners && (word == ipc.FullAccessKeep || word == ipc.FullAccessAsk && known.Stage != "")
	switch {
	case isDue:
		return mode, known.line(), m.tellLow(from, route, word, isOwners)
	case mayRaise && isAllowed:
		return m.raise(ctx, known.Mode, mode)
	case !isRisky(mode):
		return mode, "", nil
	case isAllowed && !isOtherWaiting && !known.IsUntold: // else T3 may have lowered it, and not shown that yet
		return mode, "", m.change(func() {
			if known.Stage == "" { // the owner put the chat on the list since
				m.Access, m.isChanged = nil, true
			}
		})
	}
	err = m.lower(ctx, mode, low)
	switch {
	case isRefusal(err): // T3 may do so while the agent works
		return "", "", errFull
	case err != nil:
		return "", "", err
	}
	return low, (&access{Mode: mode, Low: low}).line(), m.tellLow(from, route, word, isOwners)
}

// lowFor is the mode in which a kind of agent asks before risky steps.
func lowFor(driver string) string {
	if driver == "acpRegistry" || driver == unlisted { // for these T3 answers every request itself with yes, on Auto too
		return "approval-required"
	}
	return "auto"
}

// stricter is the mode to which C3 lowers a thread: the agent's own low, or strict if that asks for more.
func stricter(low, strict string) string {
	if at := slices.Index(strictness, strict); at >= 0 && at < slices.Index(strictness, low) {
		return strict
	}
	return low
}

// lower takes a thread's mode away, which the chat still has to hear. The owner's question or yes goes on, and is about
// what the thread had before C3 took anything.
func (m *member) lower(ctx context.Context, mode, low string) error {
	var was access
	if err := m.change(func() {
		if m.Access != nil {
			was = *m.Access
		}
		if m.Access == nil || m.isChangedInT3(mode) || mode == was.Mode && was.Stage == "" { // or somebody gave it back in T3
			m.Access = &access{Mode: mode, IsInDoubt: was.IsInDoubt, Later: was.Later} // T3 can still tell of a raise after this
		}
		a := m.Access
		if a.Low, a.IsUntold, a.IsShown, m.isChanged = low, true, false, true; a.Stage == accessKept {
			a.Stage = accessWanted // it has to come back
		}
	}); err != nil {
		return err
	}
	err := m.setMode(ctx, low)
	if errors.As(err, new(*t3.CallError)) { // so C3 did nothing, and what comes next in T3 is somebody else's
		return cmp.Or(m.change(func() {
			a := m.Access
			if a.Mode, a.Low, a.IsUntold, a.IsShown, m.isChanged = was.Mode, was.Low, was.IsUntold, was.IsShown, true; a.Stage != "" && was.Stage == accessKept {
				a.Stage = accessKept
			}
			if a.Stage == "" && a.Card == "" { // nothing was open, or a guest has ended it meanwhile
				m.endYes()
			}
		}), err)
	}
	return err
}

// isChangedInT3 says whether somebody gave the thread its mode in T3 after C3 had set one. That counts, and ends the
// owner's yes. While C3 can't tell whether it lowered Auto, Auto is no sign of that.
func (c *conversation) isChangedInT3(mode string) bool {
	a := c.Access
	return mode != a.Mode && (a.Stage == accessKept || mode != a.Low && !(a.IsUntold && !a.IsShown && mode == "auto"))
}

// lowerForAgent lowers a thread's mode for another agent that asks nothing on Auto. The caller holds settling until T3
// has the agent too.
func (m *member) lowerForAgent(ctx context.Context, driver string) (isLowered bool, err error) {
	low, mode, isBusy := lowFor(driver), "", false
	m.locked(func() {
		if mode, isBusy = m.view.thread.RuntimeMode, m.latest(isAtWork) != ""; !m.isCurrent {
			err = t3.ErrDown // somebody can have changed the mode
		}
	})
	switch {
	case low == "auto" || err == nil && mode != "auto":
		return false, nil
	case err != nil:
		return false, err
	case isBusy: // else T3 may take the mode alone
		return false, errFull
	}
	err = m.lower(ctx, mode, low)
	return err == nil, err
}

// lowerFor makes a thread ready for another agent, and says whether it is, and whether that took another mode. One on
// Auto could do anything with an agent that asks nothing there, and C3 gives that to no thread by itself, not even where
// the owner lets threads keep it. settleAccess tells the chat. The caller holds settling until T3 has the agent too.
func (m *member) lowerFor(ctx context.Context, chat *chatState, driver string) (isReady, isLowered bool) {
	isLowered, err := m.lowerForAgent(ctx, driver)
	if err == nil {
		return true, isLowered
	}
	_ = m.change(func() {
		if errors.Is(err, errFull) || isRefusal(err) {
			m.say(chat, "T3 changes the agent only between turns, so send /model again when this one is over, or /stop first.")
		} else {
			m.say(chat, "T3 can't be reached, so this thread keeps its agent. Look there which mode it has.")
		}
	})
	return false, false
}

func isRefusal(err error) bool {
	var refused *t3.CallError
	return errors.As(err, &refused) && !refused.LacksRight
}

// endDoubt makes sure of the mode that a thread has, before anything else goes on. Where T3 may have raised it, C3
// lowers it, and goes on when T3 shows that. A guest's message ends the owner's yes first. The mode that it returns, if
// any, is where it ends for now.
func (m *member) endDoubt(ctx context.Context, hasGuest, isOwners bool, safe func(mode string) string) (mode string, err error) {
	var isInDoubt bool
	var route string
	if err := m.change(func() {
		if hasGuest {
			m.endYes()
		}
		if mode = m.view.thread.RuntimeMode; m.telegram() != nil {
			route = m.telegram().Route
		}
		if a := m.Access; a != nil && a.IsInDoubt {
			if _, isShown := m.messages[a.Later]; isShown {
				m.noDoubt()
			} else {
				isInDoubt = true
			}
		}
	}); err != nil || !isInDoubt {
		return "", err
	}
	low := safe(mode)
	isGiven := func() (isSo bool) { m.locked(func() { isSo = m.hasYes() }); return isSo }
	switch err := m.setMode(ctx, low); {
	case isRefusal(err) && isOwners && slices.Contains([]string{ipc.FullAccessKeep, ipc.FullAccessAsk}, m.brokerOnAccess(ctx, route)) && isGiven():
		return mode, nil // it holds up nothing that the owner wants to run freely
	case isRefusal(err):
		return "", errFull
	case err != nil:
		return "", err
	}
	return "", m.change(func() {
		m.Access.Low = low // the agent can be another by now, and this change is C3's own
		m.noDoubt()
	})
}

func (c *conversation) noDoubt() {
	c.Access.IsInDoubt, c.Access.Later, c.isChanged = false, "", true
	if c.Access.Stage == "" {
		c.endYes()
	}
}

// tellLow tells the chat that C3 lowered the mode, and asks the owner if they want to keep it. If the thread has
// another chat by now, that one is told with its next message. Without a Telegram chat nobody can be asked, and the chat
// that wrote is told.
func (m *member) tellLow(from *chatState, route, word string, isOwners bool) error {
	return m.change(func() {
		m.FullRun, m.isChanged = m.latest(isAtWork), true
		a, chat := m.Access, m.telegram()
		if chat == nil && route == "" {
			if chat = from; chat == nil && len(m.Chats) > 0 {
				chat = m.Chats[0]
			}
		} else if chat == nil || chat.Route != route {
			return
		}
		if a == nil {
			return
		}
		if a.IsUntold = false; chat == nil {
			return
		}
		if a.Stage == "" && word == ipc.FullAccessKeep && !isOwners { // only a page is why, and the owner's list is a yes too
			a.Stage = accessWanted
		}
		switch {
		case word == ipc.FullAccessNever || a.Mode == a.Low: // or there is nothing to give back
			line := a.line()
			if chat.mayHaveGuests() && len(m.Chats) > 1 {
				line += " Guests can write to it from this chat, and that counts for its other chats too."
			}
			m.Access = nil
			m.say(chat, line)
		case a.Stage != "" && !isOwners:
			m.tell(chat, "page", forPageText, forPageText)
		case a.Stage != "": // the yes stands, and brings the mode back when it can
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
		return low, "", m.change(func() {
			if chat := m.telegram(); chat != nil {
				m.tell(chat, "raise", refused.Reason, "T3 doesn't give full access now: "+refused.Reason+" Your message went in on "+modeNames[low]+".")
			}
		})
	}
	if err != nil {
		return "", "", err
	}
	if err := m.change(func() {
		if hasLeft = m.Access.Stage == ""; !hasLeft { // else the doubt stays, and has the mode lowered again
			m.Access.Stage, m.Access.IsInDoubt, m.Access.IsUntold, m.isChanged = accessKept, false, false, true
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

// brokerOnAccess asks C3's broker whether a thread may keep full access in its Telegram chat. Without a clear
// answer it is "", which allows nothing. Without that chat nobody can be asked.
func (m *member) brokerOnAccess(ctx context.Context, route string) string {
	if route == "" {
		return ipc.FullAccessNever
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second) // no message goes in meanwhile
	defer cancel()
	result := m.session.CallTool(ctx, m.conn, ipc.ToolFullAccess, map[string]any{"channel": route, "only_route": route})
	word := resultText(result)
	if result.IsError || !slices.Contains([]string{ipc.FullAccessKeep, ipc.FullAccessAsk, ipc.FullAccessNever}, word) {
		return ""
	}
	m.locked(func() { m.canAskOwner = word != ipc.FullAccessNever })
	return word
}

// asksOnce ends a question to the owner that the chat had before a restart: /t3 has the same. One whose line still waits
// was never there.
func (c *conversation) asksOnce() {
	for _, chat := range c.Chats {
		if a := c.Access; a != nil && a.Card != "" && !slices.ContainsFunc(chat.Outbox, func(line outgoing) bool { return line.Offer == a.Card }) {
			c.close(chat, a.Card)
		}
	}
}

// askBroker asks it for an owner's question from before this connection: an older broker would let any operator tap.
func (m *member) askBroker() {
	places := m.places()
	m.locked(func() {
		chat := m.telegram()
		if chat == nil {
			return
		}
		if _, isHeld := places[chat.Route]; isHeld && !m.hasAskedBroker && m.Access != nil && m.Access.Card != "" {
			m.hasAskedBroker = true
			m.working.Go(func() { m.brokerOnAccess(m.ctx, chat.Route); wake(m.hasNews) })
		}
	})
}

// isOtherWaiting says whether T3 may still start a turn by itself that a guest's or a page's message is behind, also one
// from a chat that the thread had before. T3 gives a turn the mode that the thread has as it starts.
func (c *conversation) isOtherWaiting() bool {
	due := c.taskRuns(c.LastRun + 1)
	for id, by := range c.Open {
		if due = append(due, id); by == nil { // what began it can be over
			due = append(due, c.taskRuns(c.runs[id].Ordinal)...)
		}
	}
	for id, run := range c.runs {
		if run.Status == "queued" || c.isGoingOn(id) {
			due = append(due, id)
		}
	}
	return !allOf(c.unseen, isOwnID) || slices.ContainsFunc(due, func(run string) bool {
		return !isOwnID(c.runs[run].UserMessageID) || c.holds(run, func(message t3.Message) bool { return !isOwnID(message.ID) }, map[string]bool{})
	})
}

// keep notes the owner's tap. It changes nothing in T3: while a turn runs, T3 may refuse that, and a guest's message
// may be on its way in.
func (m *member) keep(c card) (done string, came call, err error) {
	return done, came, m.change(func() {
		if m.Access != nil && m.Access.Card == c.id {
			m.Access.Card, m.Access.Stage, m.isChanged = "", accessWanted, true
			if chat := m.telegram(); chat != nil {
				m.untell(chat, "raise")
			}
			done, came = keptText, taken
		}
	})
}
