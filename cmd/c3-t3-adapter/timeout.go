package main

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	whyTimedOut = "C3: permission request timed out on Telegram (owner unavailable) — leave this step pending and continue with other work or use a workspace/sandbox-safe alternative. Do not retry this same blocked command without owner approval."

	timeoutMark          = "timeout-cont:" // follows messagePrefix in the id of the message with which C3 has the agent go on
	maxTimeoutContStreak = 3               // of them in a row, with no sign of the owner between

	goOnText   = "C3: the previous approval request (%s) timed out waiting on Telegram (owner unavailable). Do not retry that same blocked command without owner approval — leave it pending, note it in your final summary, and continue with all other remaining work."
	pausedText = "⏸️ Paused auto-continuing after 3 consecutive approval timeouts. Reply or tap when ready."
	pausedTold = "timeouts" // in Told

	longestPreview = 400
)

// timeoutCont is what C3 has to do for a run that a timed-out approval ends: T3 can't tell an agent without feedback why
// it was refused, so C3 has it go on in a turn of its own.
type timeoutCont struct {
	RequestID       string
	RunID           string
	ApprovalOrdinal int64  // how far the run had got when C3 declined
	Preview         string // of what was asked, in one line and without its arguments
	Route           string // the Telegram chat that had the card
	CreatedAt       time.Time
	IsTaken         bool `json:",omitempty"` // T3 has taken the decline
	isUnderWay      bool // or is about to say so; its word on the run can come first
}

// timeoutContID is the id of the message that has the agent go on. It is the same after a restart, so T3 takes one at most.
func (c *conversation) timeoutContID(p *timeoutCont) string {
	return timeoutMark + c.cardID(p.RequestID) + chatMark(p.Route)
}

func isTimeoutCont(message string) bool {
	return strings.HasPrefix(message, messagePrefix+timeoutMark)
}

// timedOutIn is the run that such a message goes on with, or unknownRun if C3 can't tell.
func (c *conversation) timedOutIn(message string) string {
	id, _, _ := strings.Cut(strings.TrimPrefix(message, messagePrefix+timeoutMark), ".")
	for _, item := range c.items {
		if item.Type == "approval_request" && item.RunID != "" && c.cardID(item.RequestID) == id {
			return item.RunID
		}
	}
	return unknownRun
}

// isAskedIn says whether the work that such a message goes on with was asked for in a chat, as its files go there without
// a question only then. A run that nothing timed out before is no matter of this.
func (c *conversation) isAskedIn(chat *chatState, run string) bool {
	first := run
	for isTimeoutCont(c.runs[first].UserMessageID) {
		before := c.timedOutIn(c.runs[first].UserMessageID)
		if c.runs[before].Ordinal >= c.runs[first].Ordinal {
			return false
		}
		first = before
	}
	return first == run || c.turnOf(chat, first) == chatTurn
}

// timesOutAt is when C3 declines what a card asks because nobody has answered. It is zero for a card that C3 leaves alone.
func (m *member) timesOutAt(chat *chatState, c card) time.Time {
	request, cameAt := m.requests[c.item.RequestID], chat.CameAt[c.item.RequestID]
	if m.approvalTimeout <= 0 || !m.isCurrent || m.view.thread.RuntimeMode != "auto" || !chat.isTelegram() || !m.takesFrom(chat) || m.isShut(chat) ||
		c.item.Type != "approval_request" || c.button != "" || c.own != "" || !isApproval(request) || cameAt.IsZero() ||
		m.calls[request.ID] != 0 || chat.tapped[c.id] != "" || chat.isClosed(request.ID) {
		return time.Time{}
	}
	if p := m.PendingTimeoutCont; p != nil && p.RequestID != request.ID && (p.RunID != m.runOf(c.item) || !p.IsTaken && !m.isDeclined(p)) {
		return time.Time{} // one after the other: the first can end the run, and the others with it; and it must be counted before the next run's
	}
	if c.postedAt.After(cameAt) { // posted anew, as after a restart: the owner may not have seen the one before
		cameAt = c.postedAt
	}
	return cameAt.Add(m.approvalTimeout)
}

// isDeclined says whether T3 has C3's no, though its answer to that got lost.
func (c *conversation) isDeclined(p *timeoutCont) bool {
	request := c.requests[p.RequestID]
	return !p.isUnderWay && request.Status == "resolved" && request.Decision == "decline"
}

func (c *conversation) runOf(approval t3.TurnItem) string {
	return cmp.Or(approval.RunID, c.currentRun())
}

// untilTimeout is how long it is until the first card times out, 0 if none does.
func (m *member) untilTimeout() (wait time.Duration) {
	m.locked(func() {
		chat := m.telegram()
		if chat == nil {
			return
		}
		for _, c := range chat.posted {
			if at := m.timesOutAt(chat, c); !at.IsZero() {
				if left := max(time.Until(at), m.delay); wait == 0 || left < wait {
					wait = left
				}
			}
		}
	})
	return wait
}

// timeOut declines the approvals whose cards have waited too long. The caller holds showing and the store's lock.
func (m *member) timeOut(chat *chatState, now time.Time) {
	if p := m.PendingTimeoutCont; p != nil && p.Route == chat.Route && !p.IsTaken && m.isDeclined(p) && m.isCurrent {
		switch m.calls[p.RequestID] {
		case 0:
			p.isUnderWay, m.calls[p.RequestID] = true, underWay
			again := *p
			m.working.Go(func() { m.declineTimedOut(chat, again) })
		case taken: // a tap came after C3's no, and T3 took it for the same
			p.IsTaken, m.isChanged = true, true
		}
	}
	for _, c := range chat.posted {
		request := m.requests[c.item.RequestID]
		if m.isInDoubt(chat, c) {
			m.calls[request.ID] = underWay
			again := timeoutCont{RequestID: request.ID, RunID: m.runOf(c.item), Preview: m.previewOf(c.item, request)}
			m.working.Go(func() { m.declineTimedOut(chat, again) })
			continue
		}
		if at := m.timesOutAt(chat, c); at.IsZero() || now.Before(at) {
			continue
		}
		m.calls[request.ID] = underWay
		if m.isChanged = true; !slices.Contains(m.TimedOutReq, request.ID) { // else T3 may not have heard of it
			remember(&m.TimedOutReq, request.ID)
		}
		m.noteDenied(c.item)
		p := timeoutCont{RequestID: request.ID, RunID: m.runOf(c.item), Preview: m.previewOf(c.item, request), Route: chat.Route, CreatedAt: now}
		p.ApprovalOrdinal = m.lastItem(p.RunID)
		isOneMore := m.PendingTimeoutCont != nil && m.PendingTimeoutCont.RequestID != p.RequestID // in the same run
		if !request.ResponseCapability.SupportsFeedback && !isOneMore && !slices.Contains(m.TimeoutContinued, request.ID) && m.mayGoOn(&p) {
			pending := p
			pending.isUnderWay = true
			m.PendingTimeoutCont = &pending
		}
		m.working.Go(func() { m.declineTimedOut(chat, p) })
	}
}

func (m *member) declineTimedOut(chat *chatState, timedOut timeoutCont) {
	var request t3.Request
	m.locked(func() { request = m.requests[timedOut.RequestID] })
	err := m.respond(m.ctx, request.ID, declining(request, whyTimedOut))
	_ = m.change(func() {
		p := m.PendingTimeoutCont
		isIts := p != nil && p.RequestID == request.ID
		if isIts {
			p.isUnderWay = false
		}
		switch {
		case errors.As(err, new(*t3.CallError)): // somebody was faster, or T3 doesn't take it
			m.TimedOutReq = slices.DeleteFunc(m.TimedOutReq, func(id string) bool { return id == request.ID })
			if m.isChanged = true; isIts {
				m.PendingTimeoutCont = nil
			}
		case err == nil && isIts:
			p.IsTaken, m.isChanged = true, true
		case err == nil && p != nil && p.RunID == timedOut.RunID: // the run went on after the first, and asked for this
			if m.isChanged = true; timedOut.ApprovalOrdinal > p.ApprovalOrdinal { // unknown if C3 had to ask twice
				p.ApprovalOrdinal, p.CreatedAt = timedOut.ApprovalOrdinal, timedOut.CreatedAt
			}
			if both := p.Preview + "; " + timedOut.Preview; len(both) <= longestPreview {
				p.Preview = both
			} else if !strings.HasSuffix(p.Preview, "; …") {
				p.Preview += "; …"
			}
		}
	})
	m.noteCall(chat, request.ID, err)
}

// isInDoubt says whether the no that an approval got is C3's or somebody's in T3, which C3 can't tell once T3's answer to its
// own is lost. To give it again says so: T3 takes the same one twice, and none after another.
func (m *member) isInDoubt(chat *chatState, c card) bool {
	request := m.requests[c.item.RequestID]
	return m.isCurrent && c.item.Type == "approval_request" && request.Status == "resolved" && request.Decision == "decline" &&
		m.calls[request.ID] == 0 && chat.tapped[c.id] == "" && slices.Contains(m.TimedOutReq, request.ID)
}

// isDeclining says whether T3 has yet to say what became of a no of C3's.
func (m *member) isDeclining() bool {
	return slices.ContainsFunc(m.TimedOutReq, func(request string) bool { return m.calls[request] == underWay }) ||
		slices.ContainsFunc(m.Chats, func(chat *chatState) bool {
			return slices.ContainsFunc(chat.posted, func(c card) bool { return m.isInDoubt(chat, c) })
		})
}

// hasTimedOut says whether C3's decline is what ended an approval.
func (m *member) hasTimedOut(chat *chatState, c card) bool {
	request := m.requests[c.item.RequestID]
	if c.item.Type != "approval_request" || !slices.Contains(m.TimedOutReq, request.ID) || chat.tapped[c.id] == "deny" {
		return false
	}
	switch request.Status {
	case "resolved":
		return request.Decision == "decline"
	case "cancelled": // with the turn that the decline ended
		return m.calls[request.ID] == taken || !isOfRestart(request)
	}
	return m.calls[request.ID] == taken // T3 asks for the next thing already
}

// isOfRestart says whether T3's own end closed a request.
func isOfRestart(request t3.Request) bool {
	why := request.ResponseCapability.Reason
	return request.Status == "expired" || strings.Contains(why, "restart") || strings.Contains(why, "shut down") || strings.Contains(why, "session was closed")
}

// mayGoOn says whether C3 may still have the agent go on after a run that a timed-out approval ends. What C3 writes counts
// as the owner's word, so nothing that a guest or a page is behind may lead to it, nor anything that C3 can't trace; and
// whatever the owner wrote or stopped since goes first.
func (c *conversation) mayGoOn(p *timeoutCont) bool {
	run, request, chat, thread := c.runs[p.RunID], c.requests[p.RequestID], c.chatAt(p.Route), c.view.thread
	switch {
	case !c.takesFrom(chat) || thread.ArchivedAt != "" || thread.DeletedAt != "" || thread.RuntimeMode != "auto" || c.isMuted || c.IsFresh:
		return false
	case run.ID == "" || run.ID == c.stopped || c.hasStop(run.ID) || slices.Contains([]string{"cancelled", "rolled_back"}, run.Status) || isLimit(c.lastError(run.ID)):
		return false
	case run.ProviderThreadID != "" && run.ProviderThreadID != c.activeProviderThread(): // a schedule's own conversation, which the message wouldn't reach
		return false
	case c.timedOutIn(messagePrefix+c.timeoutContID(p)) != p.RunID: // then its run would count as anybody's
		return false
	case strings.HasPrefix(request.Decision, "accept") || request.Decision == "cancel" || request.Status == "expired" || request.Status == "cancelled" && !p.IsTaken && !p.isUnderWay:
		return false // the decline wasn't what ended it
	case c.hasGoneOn(p) || c.hasNewer(run):
		return false
	}
	return c.isOwnersAlone(p.RunID) && !c.needsSessionReset(chat, true, false)
}

// isOwnersAlone says whether nobody but the owner can be behind a run: no guest can write here, and no page's words led to
// it. If it began by itself, no such words may ever have come to this thread, as C3 can't always tell what woke the agent.
// Nor any of another agent's then, who may have them from a guest of its own, unless C3 can trace the run to the owner.
func (c *conversation) isOwnersAlone(run string) bool {
	if _, isBound := c.boundTo(run); isBound || slices.ContainsFunc(c.Chats, (*chatState).mayHaveGuests) || c.hasNonOwnerWork() {
		return false
	}
	if c.isOwners(run) {
		return true
	}
	isTraced := c.isTraced(run, map[string]bool{})
	for id, message := range c.messages {
		if !isOwnID(id) || isAnothers(message) && !isTraced {
			return false
		}
	}
	return true
}

// isTraced says whether a run goes back to what the owner wrote, over all that woke the agent or had it go on, with no word
// of another agent's on the way. What C3 can't tell for sure counts as no.
func (c *conversation) isTraced(run string, known map[string]bool) bool {
	if is, isKnown := known[run]; isKnown {
		return is
	}
	known[run] = false // until it is clear; it can't come from itself
	first := c.messages[c.runs[run].UserMessageID]
	from := cmp.Or(continued(c.runs[run]), first.DelegatedCompletion.ParentRunID, first.Notification.SourceRunID, first.Notification.Source.ChildThreadID)
	if isAnothers(first) || first.CreatedBy == "agent" && from == "" { // T3 doesn't name what woke it, and C3 may not know of all there was
		return false
	}
	for _, message := range c.messages { // T3 can also put what another run began into the turn at work
		if message.RunID != run || message.ID == first.ID || message.Role == "assistant" || isOwnersWord(message) || isOurFeedback(message) {
			continue
		}
		if from := cmp.Or(message.DelegatedCompletion.ParentRunID, message.Notification.SourceRunID); from == "" || !c.isTraced(from, known) {
			return false
		}
	}
	parents := c.parents(c.runs[run])
	known[run] = len(parents) == 0 && isOwnersWord(first) && !strings.HasPrefix(first.ID, answerPrefix) ||
		len(parents) > 0 && !slices.ContainsFunc(parents, func(parent string) bool { return !c.isTraced(parent, known) })
	return known[run]
}

// isAnothers says whether another agent wrote a message, and not T3 itself, which tells of something that ended here, goes
// on after a usage limit, or makes room in the agent's memory.
func isAnothers(message t3.Message) bool {
	return message.CreatedBy == "agent" && message.Role != "assistant" &&
		cmp.Or(message.Notification.Source.Kind, message.Notification.SourceRunID, message.DelegatedCompletion.ParentRunID) == "" &&
		!strings.HasPrefix(message.ID, "limit-resume:") && !strings.HasPrefix(message.ID, "idle-compact:")
}

// hasGoneOn says whether the agent said or did something in a run after C3's no. What ran beside the refused step is no
// sign of that, nor another step that C3 refused, nor what came to nothing: T3 also shows a call as failed that the no
// ended before it ran.
func (c *conversation) hasGoneOn(p *timeoutCont) bool {
	refused := map[string]bool{}
	for _, item := range c.items {
		if id := item.NativeItemRef.NativeID; item.Type == "approval_request" && item.RunID == p.RunID && id != "" && slices.Contains(c.TimedOutReq, item.RequestID) {
			refused[id] = true
		}
	}
	for _, item := range c.items {
		if item.RunID != p.RunID || item.Ordinal <= p.ApprovalOrdinal || refused[item.NativeItemRef.NativeID] {
			continue
		}
		switch item.Type {
		case "assistant_message":
			if strings.TrimSpace(item.Text) != "" {
				return true
			}
		case "command_execution", "file_change", "file_search", "web_search", "subagent", "dynamic_tool":
			began, err := time.Parse(time.RFC3339, item.StartedAt)
			isBefore := err == nil && began.Before(p.CreatedAt)
			isOpen := !slices.Contains([]string{"completed", "failed", "cancelled", "interrupted"}, item.Status)
			if !isBefore && (item.Status == "completed" || isOpen && isOver(c.runs[p.RunID])) { // open: it goes on in the background
				return true
			}
		}
	}
	return false
}

// hasNewer says whether something came after a run, or is on its way.
func (c *conversation) hasNewer(run t3.Run) bool {
	for _, other := range c.runs {
		if other.ID != run.ID && other.Status != "rolled_back" && (other.Ordinal > run.Ordinal || other.Status == "queued") {
			return true
		}
	}
	return c.queued != "" || len(c.unseen) > 0 || slices.ContainsFunc(c.Chats, func(chat *chatState) bool { return chat.Trying != nil || chat.StoppedAt != 0 })
}

// goesOnAfter says whether C3 has the agent go on after a run, or has done so: then its end isn't the end of the work.
func (c *conversation) goesOnAfter(run string) bool {
	if p := c.PendingTimeoutCont; p != nil && p.RunID == run {
		return c.mayGoOn(p)
	}
	return len(c.TimeoutContinued) > 0 && slices.ContainsFunc(c.TimeoutContinued, func(request string) bool {
		for _, item := range c.items {
			if item.Type == "approval_request" && item.RequestID == request && item.RunID == run {
				return true
			}
		}
		return false
	})
}

// step is what is next for a pending continuation.
type step int

const (
	stepWait step = iota // nothing yet
	stepSend
	stepSent // T3 has it
	stepDrop
	stepPause // too many in a row
)

func (m *member) nextStep() step {
	p := m.PendingTimeoutCont
	if p == nil || !m.isCurrent || !m.isKnown || !m.isClaimed { // until then C3 can't tell who may read the chat
		return stepWait
	}
	switch {
	case m.messages[messagePrefix+m.timeoutContID(p)].ID != "" || m.hasRunOf(messagePrefix+m.timeoutContID(p)):
		return stepSent
	case !m.mayGoOn(p) || m.nonOwnerSending > 0:
		return stepDrop
	case !isOver(m.runs[p.RunID]) || m.latest(isAtWork) != "", // T3 may still tell more of it
		!p.IsTaken || m.isDeclining(),     // or not have the decline
		m.isBehind() || len(m.pushed) > 0: // or a message have come: one for the agent goes first, a command changes nothing
		return stepWait
	case m.TimeoutContStreak >= maxTimeoutContStreak:
		return stepPause
	}
	return stepSend
}

// goOnAfterTimeout has the agent go on after a run that a timed-out approval ended, once that is over, or says why it won't.
func (m *member) goOnAfterTimeout() {
	var isDue, isThere bool
	if m.locked(func() { isThere = m.PendingTimeoutCont != nil }); !isThere {
		return
	}
	_ = m.change(func() {
		switch m.nextStep() {
		case stepSend:
			isDue = !m.isSendingOn
			m.isSendingOn = true
		case stepSent:
			m.hasSentOn(m.PendingTimeoutCont.RequestID)
		case stepDrop:
			m.dropTimeoutCont()
		case stepPause:
			m.tell(m.chatAt(m.PendingTimeoutCont.Route), pausedTold, "paused", pausedText)
			m.dropTimeoutCont()
		}
	})
	if isDue {
		m.working.Go(m.sendOn)
	}
}

func (m *member) sendOn() {
	m.handing.Lock()
	defer m.handing.Unlock()
	defer m.locked(func() { m.isSendingOn = false })
	var p timeoutCont
	var chat *chatState
	m.locked(func() {
		if m.nextStep() == stepSend {
			p = *m.PendingTimeoutCont
			chat = m.chatAt(p.Route)
		}
	})
	if chat == nil {
		return
	}
	err := m.dispatch(m.ctx, chat, handover{ID: m.timeoutContID(&p), IsRaw: true, after: &p}, nil, fmt.Sprintf(goOnText, p.Preview))
	var refused *t3.CallError
	_ = m.change(func() {
		switch {
		case m.PendingTimeoutCont == nil || m.PendingTimeoutCont.RequestID != p.RequestID: // T3 has it, or the owner was faster
		case errors.As(err, &refused): // it would only do so again
			m.dropTimeoutCont()
			m.say(chat, "An approval timed out, and T3 didn't let the agent go on after it: "+refused.Reason+"\nWrite here to have it go on.")
		case len(m.stuck) > 0, err == nil && m.nextStep() == stepSend: // a voice note waits for its words, or T3 can't take it at all
			m.dropTimeoutCont()
		}
	})
	if err != nil {
		log.Printf("t3: thread %s doesn't go on yet after an approval timed out: %v", m.id, err) // the next look tries again
	}
}

// isNextToSend says whether a continuation may still go to T3, which can take a while before that.
func (m *member) isNextToSend(p *timeoutCont) bool {
	return m.PendingTimeoutCont != nil && m.PendingTimeoutCont.RequestID == p.RequestID && m.nextStep() == stepSend && len(m.stuck) == 0
}

// hasSentOn notes that T3 has the message after an approval.
func (c *conversation) hasSentOn(request string) {
	if c.isChanged = true; !slices.Contains(c.TimeoutContinued, request) {
		remember(&c.TimeoutContinued, request)
	}
	if c.PendingTimeoutCont != nil && c.PendingTimeoutCont.RequestID == request { // else the owner wrote meanwhile, and that counts from 0
		c.TimeoutContStreak++
		c.TimeoutContAt = time.Now()
		c.dropTimeoutCont()
	}
}

func (c *conversation) dropTimeoutCont() {
	if c.PendingTimeoutCont != nil {
		c.PendingTimeoutCont, c.isChanged = nil, true
	}
}

// noteOwner notes a sign of the owner: C3 may have the agent go on by itself again.
func (c *conversation) noteOwner() {
	if c.TimeoutContStreak != 0 {
		c.TimeoutContStreak, c.isChanged = 0, true
	}
	for _, chat := range c.Chats {
		c.untell(chat, pausedTold)
	}
}

// noteOwners looks for what the owner wrote since, also in T3 itself. That goes ahead of what C3 would have the agent do.
func (m *member) noteOwners(update t3.Update) {
	for _, event := range update.Events {
		message, isMessage := event.Record.(*t3.Message)
		if !isMessage || !isOwnersWord(*message) || m.notedMsgs[message.ID] || slices.Contains(m.Noted, message.ID) || !update.Snapshot && m.isCurrent && m.messages[message.ID].ID != "" {
			continue
		}
		cameAt, _ := time.Parse(time.RFC3339, message.CreatedAt) // a snapshot has the old ones too
		if !update.Snapshot || cameAt.After(m.TimeoutContAt) {
			m.noteOwner()
		}
		if p := m.PendingTimeoutCont; p != nil && (!update.Snapshot || cameAt.After(p.CreatedAt)) {
			m.dropTimeoutCont()
		}
	}
}

// isOwnersWord says whether the owner wrote a message, in a chat or in T3.
func isOwnersWord(message t3.Message) bool {
	return message.CreatedBy == "user" && message.Role != "assistant" && message.ScheduledTaskID == "" && isOwnID(message.ID) &&
		!isTimeoutCont(message.ID) && !isOurFeedback(message)
}

// takeConfig takes the owner's settings from the broker.
func (m *member) takeConfig(raw []byte) {
	var config ipc.T3ConfigMsg
	if err := json.Unmarshal(raw, &config); err != nil {
		log.Printf("t3: the broker's settings can't be read: %v", err)
		return
	}
	m.locked(func() { m.approvalTimeout = time.Duration(max(config.ApprovalTimeoutSec, 0)) * time.Second })
	wake(m.hasNews)
}

// previewOf says in one line what an approval was for: the tool, and the program with its subcommand or the name of the
// file. It goes into a message in the owner's name, and a key can be anywhere in what a tool is given, in more ways than
// any rule finds. So it names only programs that C3 knows, scripts and the files of a file tool, and never an argument.
// What a file, a script or a target of make is called is the agent's choice, so the names are short, and in quotes.
func (c *conversation) previewOf(approval t3.TurnItem, request t3.Request) string {
	call := c.behind(approval)
	title := cmp.Or(calls[call.Type].title, kinds[cmp.Or(approval.RequestKind, request.Kind)], "a step")
	var words []string
	files := []string{call.FileName}
	if isPlain(call.ToolName) { // Antigravity's can be a whole command
		words = append(words, call.ToolName)
	}
	for _, change := range call.Changes {
		files = append(files, change.Path)
	}
	command := shellCommand(call)
	var input map[string]any
	_ = json.Unmarshal(call.Input, &input) // what can't be read is left out
	for _, name := range slices.Sorted(maps.Keys(input)) {
		switch text, _ := input[name].(string); strings.ToLower(strings.ReplaceAll(name, "_", "")) {
		case "command", "commandline", "cmd":
			command = cmp.Or(command, text)
		case "path", "filepath", "absolutepath", "targetfile", "filename":
			isOther := text == input["url"] || text == input["query"] || text == input["pattern"] // T3 calls these a path, too
			if slices.Contains(fileTools, strings.ToLower(call.ToolName)) && !isOther {
				files = append(files, text)
			}
		}
	}
	words = append(words, programsOf(command)...)
	for _, file := range files {
		if name := file[strings.LastIndexAny(file, `/\`)+1:]; isPlain(name) && !strings.Contains(file, "://") { // an address can end in a key
			words = append(words, name)
		}
	}
	if words = slices.Compact(words); len(words) == 0 {
		return title
	}
	return fmt.Sprintf("%s: %q", title, strings.Join(words[:min(len(words), 4)], " "))
}

var (
	plainWord  = regexp.MustCompile(`^[A-Za-z_.][\w.-]{0,39}$`)
	aScript    = regexp.MustCompile(`^(?:~|\.{1,2})?/(?:[\w.-]+/)*([A-Za-z_][\w-]{0,39}\.(?:sh|bash|zsh|py|js|mjs|ts|rb|pl|php))$`)
	subcommand = regexp.MustCompile(`^[a-z]{1,16}(?:-[a-z]{1,16})?$`)
	isOfShell  = regexp.MustCompile("[\"'`\\\\$(){}<>#\n]")     // after one, what looks like a program may be an argument
	isNext     = regexp.MustCompile(`(?:\s(?:&&?|\|\|?)|;)\s+`) // between two commands
	isSetting  = regexp.MustCompile(`^[A-Za-z_]\w*=`)

	fileTools = strings.Fields("read_file view_file write_file edit_file write_to_file replace_file_content multi_replace_file_content read write edit multiedit notebookedit")

	// hasSubcommands are the programs whose first word says what they do, and is never a value.
	hasSubcommands = strings.Fields("git gh docker podman kubectl helm npm pnpm yarn bun go cargo make systemctl aws gcloud az terraform apt apt-get dnf brew pip uv poetry composer bench")
	// programs are others that C3 may name. A word that isn't known could as well be the end of a key.
	programs = strings.Fields(`python python3 node deno ruby perl php java bash sh zsh npx pipx pip3 pacman cmake ninja just pytest jest tsc
		cp mv rm ln ls cat tee touch mkdir rmdir chmod chown find grep rg sed awk tar zip unzip diff patch dd kill pkill killall echo
		curl wget ssh scp rsync sftp psql mysql sqlite3 mongosh redis-cli pg_dump mysqldump service journalctl crontab launchctl reboot shutdown mount umount`)
)

func isPlain(word string) bool { return plainWord.MatchString(word) && strings.Trim(word, ".") != "" }

// programsOf names what a command runs, as far as C3 knows it, with "…" for what each is given.
func programsOf(command string) (names []string) {
	command = command[:min(len(command), 5000)]
	if inner := inShell.FindStringSubmatch(command); inner != nil {
		command = inner[1] + inner[2]
	}
	if at := isOfShell.FindStringIndex(command); at != nil {
		command = command[:at[0]] + "…"
	}
	for _, one := range isNext.Split(command, -1) {
		words := strings.Fields(one)
		for len(words) > 0 && (isSetting.MatchString(words[0]) || slices.Contains([]string{"sudo", "env", "time", "nohup"}, words[0])) {
			words = words[1:]
		}
		if len(words) == 0 {
			continue
		}
		name, rest := words[0][strings.LastIndex(words[0], "/")+1:], words[1:]
		switch script := aScript.FindStringSubmatch(words[0]); {
		case script != nil:
			name = script[1]
		case slices.Contains(hasSubcommands, name):
			if len(rest) > 0 && subcommand.MatchString(rest[0]) {
				name, rest = name+" "+rest[0], rest[1:]
			}
		case !slices.Contains(programs, name):
			continue
		}
		if len(rest) > 0 {
			name += " …"
		}
		names = append(names, name)
	}
	return names
}
