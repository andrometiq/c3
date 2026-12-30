package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf16"

	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	mostCards    = 50               // of a kind; the broker drops any beyond
	mostTries    = 30               // to send a card: some minutes
	longestCard  = 3000             // in UTF-16 units; Telegram takes 4096, with the broker's own lines
	blockedCards = 30 * time.Minute // how long a blocked command can be allowed
	mostRefusals = 3                // of C3's own tools in one run, before the user is asked to look

	cardMark = "card:" // in Said, before the id of what has no card with buttons and was told in words

	blockedText  = "Claude's own check blocked something that can't be allowed here. See T3."
	archivedText = "This T3 thread is archived. `/t3` brings it back or picks another."
	waitsText    = "The agent needs you at the computer: it waits for an answer in T3."
	takenText    = "T3 has your answer, but still waits for one. Look in T3."
	lostText     = "The agent that asked this is gone. `/stop` ends the turn."
	keyText      = "This call holds one of C3's own keys, so it isn't shown here. Look in T3, and answer there, or send /now to decline it."
	secretText   = "The agent asks for a secret. Enter it in T3, never here."

	passedText = "” isn't taken as the answer to the agent's open question, as it was written before that came or while the thread slept; it goes in afterwards. To answer, tap an option or write again."

	whyDenied    = "The user tapped Deny in chat"
	whyOwn       = "The user would have to allow this in T3. Write a short, crisp reply here as your last message: C3 passes it on to the chat."
	whyOwnFile   = "The user would have to allow this in T3. Write your reply here as your last message (put any captions in the message text), and end it with one `[📎 report.pdf](/absolute/path/report.pdf)` line per file: C3 sends project files to the chat without asking."
	whyOvertaken = "The user wrote a message in the chat instead of approving this"
)

var (
	endKnownWithin               = 2 * time.Second // when T3 refuses an answer because the request is over, it says so
	tellWithin     time.Duration = 5               // multiples of m.delay (seconds in production) before telling that T3 still waits
)

// card is one thing the chat is asked with buttons.
type card struct {
	id       string
	item     t3.TurnItem // the approval, the request with the question, or the blocked command
	question t3.Question
	text     string
	isPlain  bool   // a question that buttons can't answer: a message of its own, not a card
	isDone   bool   // the chat has decided it; T3 hasn't said yet what came of that
	isAsked  bool   // T3 is asked whether that is still what changes; a yes waits for the answer
	isShared bool   // a question that may be meant for somebody else than the chat; guests don't get it
	own      string // non-empty: why C3 declines an approval for one of its own tools that the agent can do without

	input        json.RawMessage // of an approval whose card the broker writes, with a file if it has to; text is unused then
	tool         string          // what its title calls it
	note         string          // what C3 has to say of it
	folder       string          // with server: where it runs and whose it is, by Claude's own hooks (witness.go)
	server       *ipc.MCPServer
	postedAt     time.Time
	allowSession bool // T3 explicitly offered acceptForSession, and this chat/run may show the owner-only button

	button string // of an offer of C3's own (offers.go)
	line   string // and its text for a chat that can't have the button
}

// about is what a card decides. Two of its cards never count both.
func (c *card) about() string { return cmp.Or(c.item.RequestID, c.item.ID) }

// inChat names a question in CameAt.
func (c *card) inChat() string { return c.about() + " " + c.id }

func (c *card) isQuestion() bool { return c.item.Type == "user_input_request" }

// cards is what was decided in chat, for the thread as a whole. All but showing is under the store's lock.
type cards struct {
	showing sync.Mutex // one look at a time, so that a card is posted before it is settled
	handing sync.Mutex // and one message to the agent at a time
	hasNews chan struct{}

	settling sync.Mutex // and one change of the mode (access.go); it may be taken after handing, never before

	calls         map[string]call
	since         map[string]time.Time // when something was first seen that has no card
	overtaking    string               // the last chat message, by T3's id for it
	refusal       []string             // the keys of the one that T3 refused last
	earlier       []string             // and of those that are known to be no answer
	ownRefused    map[string]int       // how often C3 declined its own tool, by run
	ownRefusedReq map[string]bool      // request ids C3 itself auto-declined via refuseOwn
	isUnsure      map[string]bool      // the cards whose answer T3 may have without C3 hearing of it
	wholes        map[string]whole     // of the calls that wait for a yes, by their ids (approval.go)
}

type call int

const (
	underWay call = iota + 1
	taken         // T3 has what the chat decided
	declined      // T3 didn't do what an offer said
)

func newCards() cards {
	return cards{hasNews: make(chan struct{}, 1), calls: map[string]call{}, since: map[string]time.Time{}, ownRefused: map[string]int{}, ownRefusedReq: map[string]bool{}, isUnsure: map[string]bool{}, wholes: map[string]whole{}}
}

// watchCards keeps the chat's cards as T3 has it, until the thread goes.
func (m *member) watchCards() {
	ticker := time.NewTicker(10 * m.delay)
	defer ticker.Stop()
	for {
		m.askBroker()
		m.showCards()
		m.tellQueued()
		m.goOnAfterTimeout()
		var timesOut <-chan time.Time
		if wait := m.untilTimeout(); wait > 0 {
			timesOut = time.After(wait)
		}
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
		case <-timesOut:
		case <-m.hasNews:
		}
	}
}

// showCards compares the cards in the chat with what T3 waits for now: it posts what is missing, settles
// what is over, and gives T3 what the chat decided. What T3 doesn't say clearly gets no card.
func (m *member) showCards() {
	m.showing.Lock()
	defer m.showing.Unlock()
	var frames []any
	places := m.places()
	show := func(chat *chatState) {
		if _, isHeld := places[chat.Route]; !m.isKnown || !isHeld || !m.isCurrent && chat.Told["T3"] == "" {
			return
		}
		wanted := m.wanted(chat, time.Now())
		count := map[bool]int{}
		chat.posted = slices.DeleteFunc(chat.posted, func(old card) bool {
			isReplaced := slices.ContainsFunc(wanted, func(c card) bool { return c.about() == old.about() })
			isOver := !slices.ContainsFunc(wanted, func(c card) bool { return c.id == old.id }) &&
				!(m.calls[old.about()] == underWay && (old.button != "" || old.item.Type == "approval_request" || old.isQuestion() && m.requests[old.about()].Status == "resolved")) && // by whom, it will tell
				!(m.calls[old.about()] == taken && old.item.Type == "approval_request" && m.requests[old.about()].Status == "pending" && !isReplaced && !m.isShut(chat)) && // T3 will say what came of it
				!m.isInDoubt(chat, old)
			if isOver {
				frames = append(frames, m.ending(chat, old, isReplaced))
				if !old.isQuestion() && m.calls[old.about()] == 0 { // T3 never got the tap, and the card now says so
					delete(chat.tapped, old.id)
				}
			} else {
				count[old.isQuestion()]++
			}
			return isOver
		})
		for _, c := range wanted {
			if c.own != "" {
				if m.calls[c.about()] == 0 {
					m.calls[c.about()] = underWay
					m.ownRefused[c.item.RunID]++
					m.ownRefusedReq[c.about()] = true
					m.setRunSheet(c.item.RunID, sheetReplyAsked)
					m.working.Go(func() { m.refuseOwn(chat, c) })
				}
				continue
			}
			line := slices.IndexFunc(chat.Outbox, func(line outgoing) bool { return line.Offer == c.id })
			isPosted := slices.ContainsFunc(chat.posted, func(old card) bool { return c.id == old.id }) ||
				line > 0 || line == 0 && chat.Outbox[0].isCard // it will be, in its turn
			if !isPosted && !c.isDone && !c.isPlain && chat.unsent[c.id] < mostTries && (count[c.isQuestion()] < mostCards || c.button != "") {
				if line == 0 {
					chat.Outbox[0].isCard = true
				}
				c.postedAt = time.Now()
				chat.posted = append(chat.posted, c)
				if c.item.Type == "approval_request" {
					m.came(chat, c.about())
				}
				frames = append(frames, c.frame(chat.Route))
				m.unsay(chat, "notice:"+c.about()) // if the card goes, that has to be said again
				m.unsay(chat, "taken:"+c.about())
				count[c.isQuestion()]++
			}
			isDecided := chat.tapped[c.id] != ""
			if c.isQuestion() {
				isDecided = m.answers(chat, c.item) != nil // each question of the request
			}
			if isDecided && m.calls[c.about()] == 0 && !(c.isAsked && (chat.tapped[c.id] == "allow" || chat.tapped[c.id] == "allow_session")) {
				m.calls[c.about()] = underWay
				m.working.Go(func() { m.decide(chat, c) })
			}
		}
		for _, request := range m.overtaken(chat) {
			m.calls[request.ID] = underWay
			m.working.Go(func() { m.noteCall(chat, request.ID, m.decline(m.ctx, request)) })
		}
		m.timeOut(chat, time.Now())
		for id := range chat.Given {
			if request, isKnown := m.requests[id]; isKnown && request.Status != "pending" && m.calls[id] != underWay {
				delete(chat.Given, id)
				m.isChanged = true
			}
		}
		for id := range chat.CameAt {
			about, _, _ := strings.Cut(id, " ")
			if request, isKnown := m.requests[about]; isKnown && request.Status != "pending" {
				delete(chat.CameAt, id)
				m.isChanged = true
			}
		}
		if thread := m.view.thread; thread.ArchivedAt != "" && thread.DeletedAt == "" && len(frames) > 0 && chat.isTelegram() {
			m.tell(chat, "held", "archived", archivedText)
		}
	}
	_ = m.change(func() {
		m.dropReports(time.Now())
		for _, chat := range m.Chats {
			show(chat) // the web chat gets the questions alone, in words, and a board nothing
		}
		if m.telegram() == nil {
			m.withoutCards(time.Now())
		}
	})
	for _, frame := range frames {
		_ = m.conn.WriteJSON(frame) // without the broker this process ends
	}
}

// withoutCards does what is left of showCards for a thread without a Telegram chat: it sends the reader to T3.
func (m *member) withoutCards(now time.Time) {
	if !m.isKnown || !m.isCurrent || len(m.Chats) == 0 {
		return
	}
	asks := map[string]t3.TurnItem{}
	for _, item := range m.items {
		if item.RequestID != "" {
			asks[item.RequestID] = item
		}
	}
	for id, request := range m.requests {
		item, chat := asks[id], m.Chats[0]
		if asker := m.lastAsker(item.RunID); asker != nil {
			chat = m.hears(asker)
		}
		why := ""
		if request.Status == "pending" && m.calls[id] == 0 && m.asksIn(item) == nil && isApproval(request) && m.ownRefused[item.RunID] < mostRefusals {
			why = m.canDoWithout(item)
		}
		switch {
		case request.Status != "pending" || m.calls[id] == taken:
			m.stillWaits(chat, request, item.RunID, now)
		case m.calls[id] == underWay || m.asksIn(item) != nil:
		case why != "":
			m.calls[id] = underWay
			m.ownRefused[item.RunID]++
			m.ownRefusedReq[id] = true
			m.setRunSheet(item.RunID, sheetReplyAsked)
			m.working.Go(func() { m.refuseOwn(chat, card{item: item, own: why}) })
		case m.hasWaited(id, tellWithin*m.delay, now):
			m.once(chat, "notice:"+id, outgoing{Text: waitsText, IsNotice: true})
		}
	}
}

// frame asks for a card. A question goes to this route alone: the broker may have moved the thread already, and there
// others can read it.
func (c *card) frame(route string) any {
	if c.button != "" {
		return ipc.AskRegisterReq{Op: ipc.OpAskRegister, AskID: c.id, Question: c.text, Options: []string{c.button}, Waits: true, NotForGuests: true, OwnerOnly: c.button == keepButton, OnlyRoute: route}
	}
	if !c.isQuestion() {
		return ipc.PermissionReq{Op: ipc.OpPermissionRequest, RequestID: c.id, ToolName: c.tool, Folder: c.folder, MCPServer: c.server, Input: c.input, Preview: c.note, Waits: true, AllowSession: c.allowSession}
	}
	var labels []string
	for _, option := range c.question.Options {
		labels = append(labels, option.Label)
	}
	return ipc.AskRegisterReq{Op: ipc.OpAskRegister, AskID: c.id, Question: c.text, Options: labels, Multi: c.question.MultiSelect, AllowSkip: true, Waits: true, NotForGuests: c.isShared, OnlyRoute: route}
}

// wanted are the cards for what T3 waits for now, in the order in which it asked.
func (m *member) wanted(chat *chatState, now time.Time) (wanted []card) {
	version, off := m.server.Offers()
	if m.isShut(chat) {
		return nil
	}
	for _, lost := range []struct {
		feature t3.Feature
		what    string
	}{{t3.Approvals, "show what it asks. Answer it in T3."}, {t3.Questions, "show its questions. Answer them in T3."}, {t3.Blocked, "tell what Claude's own check blocks. Look in T3."}} {
		if off[lost.feature] != "" && chat.isTelegram() {
			m.tell(chat, string(lost.feature), version, "T3 is now "+version+", and this C3 can't "+lost.what)
		}
	}
	hasCard, runs := map[string]bool{}, map[string]string{}
	var items []t3.TurnItem // a long thread has thousands of others
	for _, item := range m.items {
		if item.RequestID != "" || item.Type == "secret_request" || item.ToolNonExecutionKind != "" {
			items = append(items, item)
		}
	}
	slices.SortFunc(items, func(a, b t3.TurnItem) int { return cmp.Or(cmp.Compare(a.Ordinal, b.Ordinal), cmp.Compare(a.ID, b.ID)) })
	for _, item := range items {
		request := m.requests[item.RequestID]
		runs[request.ID] = item.RunID
		isOpen := request.Status == "pending" && !chat.isClosed(request.ID)
		why := ""
		if chat.isTelegram() && item.Type == "approval_request" && off[t3.Approvals] == "" && isOpen && isApproval(request) && (m.calls[request.ID] != 0 || m.ownRefused[item.RunID] < mostRefusals) {
			why = m.canDoWithout(item)
		}
		if why == whyOwnFile && (slices.ContainsFunc(chat.posted, func(old card) bool { return old.about() == request.ID }) || slices.Contains(chat.Said, cardMark+request.ID)) {
			why = ""
		}
		switch {
		case item.Type == "user_input_request" && isOpen && m.asksIn(item) != nil:
			if hasCard[request.ID] = true; m.asksIn(item) == chat {
				wanted = append(wanted, m.questions(chat, item)...)
			}
		case !chat.isTelegram(), item.Type == "approval_request" && off[t3.Approvals] != "": // all else needs buttons
		case why != "":
			hasCard[request.ID] = true
			wanted = append(wanted, card{id: m.cardID(request.ID, "own"), item: item, own: why})
		case item.Type == "approval_request" && isOpen:
			if c := m.approval(chat, item, now); c.id != "" { // once it is answered, no other card comes for it
				hasCard[request.ID], c.isDone = true, chat.tapped[c.id] != "" || m.calls[request.ID] != 0 || m.isOvertaken(item)
				wanted = append(wanted, c)
			}
		case item.Type == "secret_request" && item.SecretStatus == "pending" && off[t3.Questions] == "":
			m.once(chat, item.ID, outgoing{Text: secretText, IsNotice: true})
		case item.ToolNonExecutionKind == "automode-blocked" && off[t3.Blocked] == "" && m.isBlockOpen(chat, item, now):
			command := shellCommand(item)
			if command == "" || !m.fits(command) || inText(command) != command {
				m.once(chat, item.ID, outgoing{Text: blockedText, IsNotice: true})
				m.close(chat, item.ID)
				continue
			}
			id := m.cardID(item.ID, command)
			input, _ := json.Marshal(map[string]string{"command": command})
			wanted = append(wanted, card{id: id, item: item, text: command, input: input, tool: "Blocked by Claude's own check", isDone: chat.tapped[id] != ""})
		}
	}
	if !chat.isTelegram() {
		return wanted
	}
	for id, request := range m.requests { // give T3 time to tell the rest of it, then send the reader there
		m.stillWaits(chat, request, runs[id], now)
		feature := t3.Approvals
		if request.Kind == "user_input" {
			feature = t3.Questions
		}
		isMissing := request.Status == "pending" && !hasCard[id] && off[feature] == ""
		if isMissing && m.hasWaited(id, tellWithin*m.delay, now) && m.calls[id] == 0 && !chat.isClosed(id) {
			text := "The agent waits for an answer that can't be given here. Give it in T3."
			switch {
			case isApproval(request):
				text = "The agent waits for an answer that can't be given here. Give it in T3, or send /now to decline it."
				m.came(chat, id)
			case request.Kind != "user_input":
				text = lostText
			}
			m.once(chat, "notice:"+id, outgoing{Text: text, IsNotice: true}) // a card may still come
			m.onceInWeb("notice:"+id, cmp.Or(runs[id], m.currentRun()), waitsText)
		}
	}
	return append(wanted, m.offers(chat, now)...)
}

// stillWaits sends the reader to T3 when that has an answer and waits all the same. C3 answers a request once: T3 can ask
// for the next thing under the id of the last (Muse), and nothing tells that from the last for certain.
func (m *member) stillWaits(chat *chatState, request t3.Request, run string, now time.Time) {
	if request.Status != "pending" { // for the next question under this id
		delete(m.since, "taken "+request.ID)
		for _, chat := range m.Chats {
			m.unsay(chat, "taken:"+request.ID)
		}
	} else if m.calls[request.ID] == taken && isApproval(request) && m.hasWaited("taken "+request.ID, tellWithin*m.delay, now) {
		m.once(chat, "taken:"+request.ID, outgoing{Text: takenText, IsNotice: true})
		m.onceInWeb("taken:"+request.ID, run, takenText)
	}
}

// hasWaited says whether something was first seen that long ago, and else has the cards looked at again when it was.
func (m *member) hasWaited(id string, wait time.Duration, now time.Time) bool {
	if m.since[id].IsZero() {
		m.since[id] = now
		time.AfterFunc(wait, func() { wake(m.hasNews) })
	}
	return now.Sub(m.since[id]) >= wait
}

// isShut says whether a chat can decide nothing: the thread is closed, or the chat knows that T3 is away.
func (c *conversation) isShut(chat *chatState) bool {
	return c.view.thread.ArchivedAt != "" || c.view.thread.DeletedAt != "" || chat.Told["T3"] != ""
}

// cardID is the same after a restart, and another one for any other request or text.
func (c *conversation) cardID(parts ...string) string {
	return digest(c.id + "\n" + strings.Join(parts, "\n"))
}

// once tells a chat about something that gets no card.
func (c *conversation) once(chat *chatState, id string, line outgoing) {
	if key := cardMark + id; !slices.Contains(chat.Said, key) {
		remember(&chat.Said, key)
		c.send(chat, line)
	}
}

// unsay lets once tell that again.
func (c *conversation) unsay(chat *chatState, id string) {
	if at := slices.Index(chat.Said, cardMark+id); at >= 0 {
		chat.Said, c.isChanged = slices.Delete(chat.Said, at, at+1), true
	}
}

// onceInWeb tells the web chat that something waits in its turn. With a card, the broker says so there.
func (c *conversation) onceInWeb(about, run, text string) {
	for _, chat := range c.Chats {
		if chat.channel() == "web" && c.turnOf(chat, run) != deskTurn {
			c.once(chat, about, outgoing{Text: text, IsNotice: true})
		}
	}
}

func (chat *chatState) isClosed(id string) bool { return slices.Contains(chat.Closed, id) }

// close ends what a chat can do about a request or a blocked command.
func (c *conversation) close(chat *chatState, id string) {
	remember(&chat.Closed, id)
	c.isChanged = true
}

// isApproval says whether T3 can still take a yes or no.
func isApproval(request t3.Request) bool {
	return request.Status == "pending" && request.Kind != "user_input" && request.ResponseCapability.Type == "live"
}

func canAnswer(request t3.Request) bool {
	return request.Kind == "user_input" && slices.Contains([]string{"live", "message"}, request.ResponseCapability.Type)
}

func shellCommand(item t3.TurnItem) (command string) {
	if item.Type == "command_execution" {
		_ = json.Unmarshal(item.Input, &command)
	}
	return command
}

// canDoWithout returns the feedback with which C3 declines an approval when Antigravity asks for a tool of C3's
// that it can do without, or "" when the user should decide it. For plain text, Antigravity can write its words as
// its last message when normal mirroring delivers to the same single non-board chat; for reply with project-folder
// files in an owner's non-guest Telegram turn, it can append `[📎 name](/abs/path)` lines so C3 sends them without
// asking. Calls targeting a board (or another chat than mirroring would reach) are never auto-declined. T3 asks
// before every MCP tool of Antigravity's, and C3 must not say yes itself: T3 takes the tool's name and the request's
// text from what the tool is given, so another server's tool can look like C3's.
func (c *conversation) canDoWithout(approval t3.TurnItem) string {
	tool := c.behind(approval)
	name, isOurs := strings.CutPrefix(tool.ToolName, t3.ToolServer+".") // or by its title, when agy calls it directly
	if !isOurs {
		name, isOurs = strings.CutPrefix(strings.TrimSuffix(tool.ToolName, "?"), "Run mcp_"+t3.ToolServer+"_")
	}
	var input struct {
		Channel        string
		ReplyTo        int64 `json:"reply_to"`
		Media, Buttons []json.RawMessage
		Truncated      any // T3 has left out what it was given
	}
	isRead := json.Unmarshal(tool.Input, &input) == nil
	if approval.NativeItemRef.Driver != "antigravity" || !isOurs || !isRead || len(input.Buttons) > 0 || input.Truncated != nil {
		return ""
	}
	if len(input.Media) == 0 {
		if slices.Contains([]string{"reply", "ask", "poll", "react", "edit_message"}, name) &&
			c.canMirrorPlainReply(approval.RunID, input.Channel) {
			return whyOwn
		}
		return ""
	}
	if name == "reply" && input.ReplyTo == 0 && c.canSendOwnFiles(approval.RunID, input.Channel, input.Media) {
		return whyOwnFile
	}
	return ""
}

// canMirrorPlainReply reports whether normal end-of-turn mirroring for run will deliver plain text to the exact
// single non-board chat that channelName targets. Board replies (which need reply_to=N per part), multi-chat runs,
// mismatched output redirections, muted/lost/leaving chats, mixed turns, and shared guest turns return false so
// C3 never auto-declines a tool call whose work mirroring cannot faithfully replace.
func (c *conversation) canMirrorPlainReply(run, channelName string) bool {
	if c.isMuted {
		return false
	}
	trimmed := strings.TrimSpace(channelName)
	lower := strings.ToLower(trimmed)
	if lower == channel.BoardChannelName || strings.HasPrefix(lower, channel.BoardSelectorPrefix) {
		return false
	}
	var target *chatState
	for _, chat := range c.Chats {
		turn := c.turnOf(chat, run)
		if turn == deskTurn {
			continue
		}
		if turn != chatTurn || chat.isBoard() || c.isLost(chat, run) || c.isReplied(chat, run) {
			return false
		}
		to := c.target(chat, run)
		if to.isBoard() || to.isLeaving || to.HasGuests && c.isShared(chat, run) {
			return false
		}
		if target != nil && target != to {
			return false
		}
		target = to
	}
	if target == nil {
		return false
	}
	return trimmed == "" || target.isNamed(trimmed)
}

// canSendOwnFiles says whether every item in a reply call's media array can go out without a tap via
// `[📎 name](/abs/path)` lines in the agent's last message. It checks the turn, chat, folder, and file
// gates enforced by thread.go and run.go (including holdsC3State); the broker's openableMedia still
// enforces secret-file refusal via c3Secrets when sending.
func (c *conversation) canSendOwnFiles(run, channel string, media []json.RawMessage) bool {
	if len(media) == 0 || len(media) > 10 || c.Folder == "" || c.folderStale || c.isMuted || holdsC3State(c.Folder) {
		return false
	}
	cleanFolder := filepath.Clean(c.Folder)
	if c.view.thread.WorktreePath != "" && filepath.Clean(c.view.thread.WorktreePath) != cleanFolder {
		return false
	}
	if _, isBound := c.boundTo(run); isBound || !c.isOwners(run) {
		return false
	}
	hasTarget := false
	for _, chat := range c.Chats {
		turn := c.turnOf(chat, run)
		if turn == deskTurn {
			continue
		}
		if turn != chatTurn || !c.isAskedIn(chat, run) || c.isLost(chat, run) || c.isReplied(chat, run) {
			return false
		}
		to := c.target(chat, run)
		if !to.isTelegram() || to.mayHaveGuests() || to.isLeaving {
			return false
		}
		if channel != "" && !to.isNamed(channel) {
			return false
		}
		hasTarget = true
	}
	if !hasTarget {
		return false
	}
	for _, raw := range media {
		var item struct {
			Kind    string `json:"kind"`
			Path    string `json:"path"`
			URL     string `json:"url"`
			Caption string `json:"caption"`
			Spoiler bool   `json:"spoiler"`
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if dec.Decode(&item) != nil {
			return false
		}
		if !slices.Contains([]string{"", "file", "document"}, item.Kind) {
			return false
		}
		if item.URL != "" || item.Spoiler || item.Path == "" || !filepath.IsAbs(item.Path) {
			return false
		}
		if strings.ContainsAny(item.Path, "\n\r") || strings.Contains(item.Path, "](") || strings.Contains(item.Path, ") (") {
			return false
		}
		clean := filepath.Clean(item.Path)
		if rel, err := filepath.Rel(cleanFolder, clean); err != nil || !filepath.IsLocal(rel) {
			return false
		}
		if !isInside(item.Path, c.Folder) {
			return false
		}
		if clean != item.Path && !sameRegularFile(item.Path, clean) {
			return false
		}
		if c.isDeniedFile(run, item.Path) {
			return false
		}
	}
	return true
}

const denyAllFiles = "*"

func isOurReplyTool(toolName string) bool {
	if slices.Contains(toolNames("reply"), toolName) {
		return true
	}
	name, ok := strings.CutPrefix(strings.TrimSuffix(toolName, "?"), "Run mcp_"+t3.ToolServer+"_")
	return ok && name == "reply"
}

// noteDenied records any file paths from a user-denied C3 reply approval so partsOf never sends them
// tap-free via `[📎 ...]` or `![...]` later in the same run. When the tool input was truncated or media
// cannot be parsed, it fails closed by denying all tap-free files for that run.
func (m *member) noteDenied(approval t3.TurnItem) {
	if cur, ok := m.items[approval.ID]; ok {
		approval = cur
	}
	tool := m.behind(approval)
	runID := cmp.Or(approval.RunID, tool.RunID)
	if runID == "" {
		return
	}
	toolName, raw := tool.ToolName, tool.Input
	if one, ok := m.wholes[tool.ID]; ok && one.isAnswered && len(one.Input) > 0 && string(one.Input) != "null" {
		raw = one.Input
	}
	if id := m.requests[approval.RequestID].NativeRequestRef.NativeID; id != "" {
		if one, ok := m.reports[id]; ok && !one.isMixed && one.input != nil {
			if tool.ID == "" && isOurReplyTool(one.tool) {
				toolName, raw = one.tool, one.input
			} else if isOurReplyTool(toolName) && one.tool == toolName && isSummed(raw) {
				raw = one.input
			}
		}
	}
	if tool.ID == "" && toolName == "" && approval.NativeItemRef.Driver == "antigravity" {
		if m.DeniedFiles == nil {
			m.DeniedFiles = map[string][]string{}
		}
		if !slices.Equal(m.DeniedFiles[runID], []string{denyAllFiles}) {
			m.DeniedFiles[runID], m.isChanged = []string{denyAllFiles}, true
		}
		return
	}
	if !isOurReplyTool(toolName) {
		return
	}
	paths := m.extractDeniedPaths(raw)
	if len(paths) == 0 {
		return
	}
	if m.DeniedFiles == nil {
		m.DeniedFiles = map[string][]string{}
	}
	if slices.Contains(paths, denyAllFiles) {
		if !slices.Equal(m.DeniedFiles[runID], []string{denyAllFiles}) {
			m.DeniedFiles[runID], m.isChanged = []string{denyAllFiles}, true
		}
		return
	}
	if slices.Contains(m.DeniedFiles[runID], denyAllFiles) {
		return
	}
	for _, p := range paths {
		if !slices.Contains(m.DeniedFiles[runID], p) {
			m.DeniedFiles[runID], m.isChanged = append(m.DeniedFiles[runID], p), true
		}
	}
}

// noteResolvedDenials records denied files for approvals resolved as "decline" outside C3's own
// chat buttons/overtake paths (for example, when the user taps Deny directly in T3's UI), while
// skipping C3's own auto-declines (including across a restart).
func (m *member) noteResolvedDenials(update t3.Update) {
	if !update.Snapshot && !slices.ContainsFunc(update.Events, func(e t3.Event) bool {
		_, isReq := e.Record.(*t3.Request)
		_, isItem := e.Record.(*t3.TurnItem)
		return isReq || isItem
	}) {
		return
	}
	for _, item := range m.items {
		if item.Type != "approval_request" || item.RequestID == "" {
			continue
		}
		req := m.requests[item.RequestID]
		if req.Status != "resolved" || req.Decision != "decline" || req.Kind == "user_input" {
			continue
		}
		if !m.runNeedsDeniedFiles(item.RunID) {
			continue
		}
		wasClosed := slices.ContainsFunc(m.Chats, func(chat *chatState) bool { return chat.isClosed(req.ID) })
		if m.ownRefusedReq[req.ID] && !wasClosed {
			continue
		}
		wasPosted := slices.ContainsFunc(m.Chats, func(chat *chatState) bool {
			return slices.ContainsFunc(chat.posted, func(old card) bool { return old.about() == req.ID })
		})
		if !wasPosted && !wasClosed && m.canDoWithout(item) != "" {
			continue
		}
		m.noteDenied(item)
	}
}

func (m *member) extractDeniedPaths(raw json.RawMessage) []string {
	trimmedRaw := bytes.TrimSpace(raw)
	var input struct {
		Media     json.RawMessage `json:"media"`
		Truncated any             `json:"truncated"`
	}
	if len(trimmedRaw) == 0 || trimmedRaw[0] != '{' || json.Unmarshal(trimmedRaw, &input) != nil || input.Truncated != nil {
		return []string{denyAllFiles}
	}
	trimmed := bytes.TrimSpace(input.Media)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if isCutShort(field{value: trimmed}) {
		return []string{denyAllFiles}
	}
	var media []json.RawMessage
	if json.Unmarshal(trimmed, &media) != nil {
		return []string{denyAllFiles}
	}
	var denied []string
	add := func(p string) {
		if p == "" {
			return
		}
		clean := filepath.Clean(p)
		if !slices.Contains(denied, clean) {
			denied = append(denied, clean)
		}
		if real, err := filepath.EvalSymlinks(p); err == nil {
			real = filepath.Clean(real)
			if !slices.Contains(denied, real) {
				denied = append(denied, real)
			}
		} else if clean != p {
			if real, err := filepath.EvalSymlinks(clean); err == nil {
				real = filepath.Clean(real)
				if !slices.Contains(denied, real) {
					denied = append(denied, real)
				}
			}
		}
	}
	for _, rawItem := range media {
		var item struct {
			Path string `json:"path"`
		}
		if json.Unmarshal(rawItem, &item) != nil {
			return []string{denyAllFiles}
		}
		if item.Path == "" {
			continue
		}
		if !filepath.IsAbs(item.Path) && (m.Folder == "" || m.folderStale) {
			return []string{denyAllFiles}
		}
		add(item.Path)
		if !filepath.IsAbs(item.Path) && m.Folder != "" {
			add(filepath.Join(m.Folder, item.Path))
		}
	}
	return denied
}

func (c *conversation) isDeniedFile(run, path string) bool {
	return matchesDeniedFile(path, c.deniedFiles(run))
}

// deniedFiles are those of a run, with the ones that C3's own message brought along from the run before.
func (c *conversation) deniedFiles(run string) []string {
	return slices.Concat(c.DeniedFiles[run], c.DeniedFiles[c.runs[run].UserMessageID])
}

func matchesDeniedFile(path string, denied []string) bool {
	if len(denied) == 0 {
		return false
	}
	clean := filepath.Clean(path)
	real, realErr := filepath.EvalSymlinks(path)
	if realErr == nil {
		real = filepath.Clean(real)
	} else if clean != path {
		if r, err := filepath.EvalSymlinks(clean); err == nil {
			real, realErr = filepath.Clean(r), nil
		}
	}
	for _, d := range denied {
		if d == denyAllFiles {
			return true
		}
		dClean := filepath.Clean(d)
		if clean == dClean || (realErr == nil && real == dClean) {
			return true
		}
		if dReal, err := filepath.EvalSymlinks(d); err == nil {
			dReal = filepath.Clean(dReal)
			if clean == dReal || (realErr == nil && real == dReal) {
				return true
			}
		}
		if sameRegularFile(path, d) || (clean != path && sameRegularFile(clean, d)) {
			return true
		}
	}
	return false
}

func sameRegularFile(a, b string) bool {
	ia, errA := os.Stat(a)
	ib, errB := os.Stat(b)
	return errA == nil && errB == nil && ia.Mode().IsRegular() && ib.Mode().IsRegular() && os.SameFile(ia, ib)
}

// holdsC3State says whether folder holds or lies under C3's own state folder, matching the broker's
// openableMedia check so C3 doesn't redirect a file call that the broker would refuse without a tap.
func holdsC3State(folder string) bool {
	state, err := c3dir.State()
	if err != nil || !filepath.IsAbs(state) {
		return true
	}
	return isUnderDir(state, folder) || isUnderDir(folder, state)
}

func isUnderDir(path, folder string) bool {
	if real, err := filepath.EvalSymlinks(path); err == nil {
		path = real
	}
	info, err := os.Stat(folder)
	if err != nil {
		return false
	}
	for {
		if cur, err := os.Stat(path); err == nil && os.SameFile(cur, info) {
			return true
		}
		parent := filepath.Dir(path)
		if parent == path {
			return false
		}
		path = parent
	}
}

// behind is the one call that an approval is for, as the agent's own turn shows it. The request and its item name the
// same: Codex also asks before it types into a program that runs, and then only the item has the program's id.
func (c *conversation) behind(approval t3.TurnItem) (found t3.TurnItem) {
	id := approval.NativeItemRef.NativeID
	if id == "" || c.requests[approval.RequestID].NativeRequestRef.NativeID != id {
		return t3.TurnItem{}
	}
	for _, item := range c.items {
		isCall := slices.Contains([]string{"command_execution", "dynamic_tool", "file_change", "web_search"}, item.Type)
		if isCall && item.RunID == approval.RunID && item.NativeItemRef.NativeID == id {
			if found.ID != "" {
				return t3.TurnItem{}
			}
			found = item
		}
	}
	return found
}

// fits says whether a card shows all of a blocked command: it isn't too long, and nothing in it is invisible.
func (m *member) fits(command string) bool {
	return len(utf16.Encode([]rune(command+m.Folder))) <= longestCard && !strings.ContainsFunc(command, c3types.IsUnseen)
}

// isBlockOpen says whether a command that Claude's own check blocked may still be allowed: for a while, in a
// turn of a chat, until it is tried again or a person writes something else in this chat or in T3.
func (c *conversation) isBlockOpen(chat *chatState, blocked t3.TurnItem, now time.Time) bool {
	at, _ := time.Parse(time.RFC3339, blocked.CompletedAt) // without a time it counts as long ago
	if now.Sub(at) >= blockedCards || blocked.Status != "failed" || c.runs[blocked.RunID].Status == "rolled_back" || c.IsFresh || chat.isClosed(blocked.ID) ||
		!slices.ContainsFunc(c.Chats, func(asker *chatState) bool { return c.turnOf(asker, blocked.RunID) == chatTurn }) {
		return false
	}
	isWritten := func(message t3.Message) bool {
		return c.isWritten(message) && isOwnID(message.ID) && !chat.isForeign(message)
	}
	for _, item := range c.items {
		isSame := item.ID != blocked.ID && item.Type == blocked.Type && string(item.Input) == string(blocked.Input)
		if isSame && (item.Ordinal > blocked.Ordinal || slices.Contains([]string{"pending", "running", "waiting"}, item.Status)) {
			return false
		}
		if item.Type == "user_message" && item.Ordinal > blocked.Ordinal && isWritten(c.messages[item.MessageID]) {
			return false
		}
	}
	for _, message := range c.messages { // one that waits for its turn
		if c.runs[message.RunID].Ordinal > c.runs[blocked.RunID].Ordinal && isWritten(message) {
			return false
		}
	}
	return true
}

// isWritten says whether a person wrote a message, and didn't only answer a card.
func (c *conversation) isWritten(message t3.Message) bool {
	return message.CreatedBy == "user" && !strings.HasPrefix(message.ID, answerPrefix) && !strings.HasPrefix(message.ID, feedbackPrefix) && !isTimeoutCont(message.ID)
}

// questions are the cards of a request, up to the first question that has no answer. One that buttons can't
// answer is a plain message; the next message here answers either.
func (m *member) questions(chat *chatState, item t3.TurnItem) (asked []card) {
	for i, question := range item.Questions {
		text, labels := strings.TrimSpace(question.Header+"\n"+question.Question), []string{}
		for _, option := range question.Options {
			if labels = append(labels, option.Label); option.Description != "" {
				text += "\n• " + option.Label + ": " + option.Description
			}
		}
		c := card{id: m.cardID(item.RequestID, fmt.Sprint(i), text, strings.Join(labels, "\n")), item: item, question: question, isShared: m.isShared(chat, item.RunID)}
		_, isGiven := chat.Given[item.RequestID][c.id]
		c.isDone = isGiven
		slices.Sort(labels)
		hasButtons := chat.isTelegram() && len(labels) > 0 && labels[0] != "" && len(slices.Compact(labels)) == len(question.Options) && !chat.isRefused[c.id]
		c.isPlain, c.text = !hasButtons, text+"\n\nOr write your own answer here."
		if asked = append(asked, c); isGiven {
			continue
		}
		if c.isPlain {
			for _, option := range question.Options {
				if option.Description == "" {
					text += "\n• " + option.Label
				}
			}
			// The agent's words, so guests may read them as they may its answers.
			m.once(chat, c.id, outgoing{Text: text + "\n\nYour next message here is the answer.", IsShared: c.isShared, IsAsking: true, Asks: c.inChat()})
		}
		break
	}
	return asked
}

// asksIn returns the chat that gets an open question of the agent's: where the answers go for the one that asked for the
// run, or else for the thread's first. One that it is on its way to keeps it, whoever writes into the run after that. It is
// nil if none can: a board never does.
func (m *member) asksIn(item t3.TurnItem) *chatState {
	if _, off := m.server.Offers(); item.Type != "user_input_request" || off[t3.Questions] != "" || !canAnswer(m.requests[item.RequestID]) {
		return nil
	}
	may := func(chat *chatState) bool { return !chat.isBoard() && !m.isPrivate(chat, item.RunID) }
	isThis := func(asked string) bool { return strings.HasPrefix(asked, item.RequestID+" ") }
	for _, chat := range m.Chats {
		if may(chat) && (slices.ContainsFunc(slices.Collect(maps.Keys(chat.CameAt)), isThis) ||
			slices.ContainsFunc(chat.Outbox, func(line outgoing) bool { return isThis(line.Asks) }) ||
			slices.ContainsFunc(chat.posted, func(c card) bool { return c.isQuestion() && isThis(c.inChat()) })) {
			return chat
		}
	}
	at := slices.IndexFunc(m.Chats, may)
	if at < 0 {
		return nil
	}
	chat := m.Chats[at]
	if asker := m.lastAsker(item.RunID); asker != nil && may(m.hears(asker)) {
		chat = m.hears(asker)
	}
	if to := m.target(chat, item.RunID); may(to) {
		return to
	}
	return chat
}

// isPrivate says whether a chat with guests isn't to see what the agent asks in a run: somebody wrote to it in T3, or
// from another chat.
func (c *conversation) isPrivate(chat *chatState, run string) bool {
	return chat.mayHaveGuests() && c.isShared(chat, run)
}

func (c *conversation) isShared(chat *chatState, run string) bool {
	return c.turnOf(chat, run) != chatTurn ||
		c.holds(run, func(message t3.Message) bool { return isTyped(message) || chat.isForeign(message) }, map[string]bool{})
}

// answers are what the chat said to a request's questions as they read now, or nil while one has no answer.
func (m *member) answers(chat *chatState, item t3.TurnItem) map[string]any {
	asked, answers := m.questions(chat, item), map[string]any{}
	for _, c := range asked {
		if !c.isDone {
			return nil
		}
		answers[c.question.ID] = chat.Given[item.RequestID][c.id]
	}
	return answers
}

// ending says how a card ended, by T3's word alone, or that another one has what T3 says now.
func (m *member) ending(chat *chatState, c card, isReplaced bool) any {
	request := m.requests[c.item.RequestID]
	outcome, reason := "not_run", ""
	_, hasLanded := m.messages[messagePrefix+c.id+chatMark(chat.Route)]
	switch {
	case c.button != "" && m.calls[c.about()] == taken:
		outcome = "accepted"
	case c.item.Type == "command_execution" && (hasLanded || chat.tapped[c.id] == "sent"):
		outcome = "allow"
	case c.item.Type == "command_execution" && chat.tapped[c.id] == "deny":
		outcome = "deny"
	case c.item.Type == "command_execution":
		reason = "No longer open"
	case m.hasTimedOut(chat, c):
		outcome, reason = "timed_out", "Owner unavailable"
	case request.Status != "resolved" && (m.view.thread.ArchivedAt != "" || m.view.thread.DeletedAt != ""):
		reason = "The thread is closed"
	case c.button != "":
		reason = m.whyOver(chat, c)
	case request.Status == "cancelled", request.Status == "expired", request.Decision == "cancel":
		reason = "The turn was stopped"
		if isOfRestart(request) {
			reason = "T3 restarted"
		} else if run := c.item.RunID; request.Status == "cancelled" && !c.isQuestion() && isAtWork(m.runs[run]) && m.stopped != run {
			outcome, reason = "unknown", "" // the agent took it back, as when a hook of the user's answered; it may have run
		}
	case request.Status == "resolved" && c.isQuestion():
		outcome = "answered"
		if m.calls[request.ID] == taken {
			outcome = cmp.Or(chat.tapped[c.id], "accepted")
		}
	case request.Status == "resolved" && request.Decision == "acceptForSession":
		outcome = "allow"
		if m.canPermSession {
			outcome = "allow_session"
		}
	case request.Status == "resolved" && strings.HasPrefix(request.Decision, "accept"):
		outcome = "allow"
	case request.Status == "resolved" && request.Decision == "decline" && chat.tapped[c.id] == "" && m.calls[request.ID] != 0:
		reason = "A message came instead"
	case request.Status == "resolved" && request.Decision == "decline":
		outcome = "deny"
	case request.Status == "resolved":
		outcome = "answered"
	case m.calls[request.ID] == taken && !c.isQuestion(): // T3 asks for the next thing already
		if outcome = chat.tapped[c.id]; outcome == "" {
			outcome, reason = "not_run", "A message came instead"
		} else if outcome == "allow_session" && !m.canPermSession {
			outcome = "allow"
		}
	case m.isUnsure[c.id] && !chat.isClosed(request.ID):
		outcome = "unknown"
	case isReplaced:
		reason = "The next card replaces it"
	default:
		reason = "Answer it in T3"
	}
	if !c.isQuestion() && c.button == "" {
		return ipc.PermissionSettledMsg{Op: ipc.OpPermissionSettled, RequestID: c.id, Outcome: outcome, Reason: reason}
	}
	if outcome == "not_run" {
		outcome = "closed"
	}
	return ipc.AskSettledMsg{Op: ipc.OpAskSettled, AskID: c.id, Outcome: outcome, Reason: reason}
}

// chatWith returns the chat that a card is in, nil if none has it now.
func (c *conversation) chatWith(id string) *chatState {
	for _, chat := range c.Chats {
		if slices.ContainsFunc(chat.posted, func(c card) bool { return c.id == id }) {
			return chat
		}
	}
	return nil
}

// tap takes what the chat decided on a card. It counts only while the card is in the chat, was not decided yet,
// and T3 still waits for exactly what it shows.
func (m *member) tap(id string, decide func(*chatState, card)) {
	_ = m.change(func() {
		chat := m.chatWith(id)
		if chat == nil {
			return
		}
		for _, c := range m.wanted(chat, time.Now()) {
			if c.id == id && !c.isDone {
				decide(chat, c)
			}
		}
	})
	wake(m.hasNews)
}

// takeCardFrame takes what the broker says about a card.
func (m *member) takeCardFrame(raw []byte) {
	var frame struct {
		Op        ipc.Op
		RequestID string `json:"request_id"`
		Behavior  string
		AskID     string `json:"ask_id"`
		OK        bool
		Answer    ipc.AskAnswer

		IsGuestChat bool   `json:"is_guest_chat"`
		OnlyRoute   string `json:"only_route"`
	}
	if json.Unmarshal(raw, &frame) != nil {
		return
	}
	switch frame.Op {
	case ipc.OpPermissionVerdict:
		switch frame.Behavior {
		case "allow", "allow_session", "deny":
			m.tap(frame.RequestID, func(chat *chatState, c card) {
				if frame.Behavior == "allow_session" && !c.allowSession {
					return
				}
				chat.tapped[c.id] = frame.Behavior
				if frame.Behavior != "deny" {
					m.noteOwner()
				} else if p := m.PendingTimeoutCont; p != nil && p.RequestID == c.item.RequestID && !p.IsTaken { // C3's own no didn't reach T3
					m.dropTimeoutCont()
				}
			})
		case ipc.PermissionRefused:
			_ = m.change(func() {
				if chat := m.chatWith(frame.RequestID); chat != nil {
					m.noteRefused(chat, frame.RequestID)
				}
			})
		case ipc.PermissionUnsent: // the next look posts it again, for a few minutes
			_ = m.change(func() {
				chat := m.chatWith(frame.RequestID)
				if chat == nil {
					return
				}
				chat.posted = slices.DeleteFunc(chat.posted, func(c card) bool {
					if c.id != frame.RequestID {
						return false
					}
					if chat.unsent[c.id]++; chat.unsent[c.id] == mostTries {
						m.came(chat, c.about())
						m.say(chat, "An approval is open, but its card can't be sent. Give it in T3, or send /now to decline it.")
						m.onceInWeb("notice:"+c.about(), c.item.RunID, waitsText)
					}
					return true
				})
			})
		}
	case ipc.OpAskRegistered:
		_ = m.change(func() {
			chat := m.chatWith(frame.AskID)
			if chat == nil && frame.IsGuestChat { // of the agent's own question C3 has no card
				chat = m.chatAt(frame.OnlyRoute)
			}
			if chat == nil {
				return
			}
			isLine := len(chat.Outbox) > 0 && chat.Outbox[0].isCard && chat.Outbox[0].Offer == frame.AskID
			if frame.OK {
				if isLine {
					chat.Outbox, m.isChanged = chat.Outbox[1:], true
				}
				if at := slices.IndexFunc(chat.posted, func(c card) bool { return c.id == frame.AskID && c.isQuestion() }); at >= 0 {
					m.came(chat, chat.posted[at].inChat())
				}
				return
			}
			if frame.OnlyRoute != "" && !frame.IsGuestChat { // the thread has another chat; a later look asks there, once C3 has heard of it
				if frame.OnlyRoute == chat.Route {
					chat.posted = slices.DeleteFunc(chat.posted, func(c card) bool { return c.id == frame.AskID })
					if isLine {
						chat.Outbox[0].isCard = false
					}
				}
				return
			}
			if isLine { // it goes without the button
				m.close(chat, frame.AskID)
				chat.Outbox[0].Offer, chat.Outbox[0].isCard = "", false
			}
			chat.posted = slices.DeleteFunc(chat.posted, func(c card) bool {
				if c.id == frame.AskID && c.button != "" && !isLine {
					m.close(chat, c.id)
					m.say(chat, c.line)
				}
				chat.isRefused[frame.AskID] = chat.isRefused[frame.AskID] || c.id == frame.AskID && !frame.IsGuestChat
				return c.id == frame.AskID
			})
			chat.HasGuests, m.isChanged = chat.HasGuests || frame.IsGuestChat, true // the chat became one after the attach
		})
		if !frame.OK && (frame.OnlyRoute == "" || frame.IsGuestChat) {
			wake(m.hasNews)
		}
	case ipc.OpAskResult:
		m.tap(frame.AskID, func(chat *chatState, c card) {
			if c.button != "" {
				if slices.Equal(frame.Answer.Selected, []string{c.button}) {
					chat.tapped[c.id] = "accepted"
				}
				return
			}
			values := []string{}
			for _, label := range frame.Answer.Selected {
				values = append(values, valueOf(c.question, label))
			}
			switch {
			case frame.Answer.Skipped: // T3 refuses to dismiss a question, so it gets the words that every other agent gets
				m.noteAnswer(chat, c, "(skipped)")
			case c.question.MultiSelect && len(values) > 0:
				m.noteAnswer(chat, c, values)
			case c.question.MultiSelect:
				m.noteAnswer(chat, c, "None of these")
			case len(values) == 1:
				m.noteAnswer(chat, c, values[0])
			}
		})
	}
}

// noteRefused tells a chat in words of something whose card would show one of C3's own keys. It isn't tried again.
func (m *member) noteRefused(chat *chatState, id string) {
	at := slices.IndexFunc(chat.posted, func(c card) bool { return c.id == id })
	if at < 0 {
		return
	}
	text, item := keyText, chat.posted[at].item
	about := chat.posted[at].about()
	if item.Type == "command_execution" { // no request of T3's stands behind it
		text = blockedText
		m.close(chat, item.ID)
	}
	chat.posted, chat.unsent[id] = slices.Delete(chat.posted, at, at+1), mostTries
	if item.RequestID != "" {
		m.came(chat, item.RequestID)
	}
	if m.once(chat, about, outgoing{Text: text, IsNotice: true}); item.RequestID != "" {
		m.onceInWeb("notice:"+item.RequestID, item.RunID, waitsText)
	}
}

// valueOf is what T3 takes for one of a question's options, or for anything else that was written.
func valueOf(question t3.Question, answer string) string {
	for _, option := range question.Options {
		if strings.EqualFold(option.Label, strings.TrimSpace(answer)) {
			return cmp.Or(option.Value, option.Label)
		}
	}
	return answer
}

func (m *member) noteAnswer(chat *chatState, asked card, answer any) {
	if chat.Given == nil {
		chat.Given = map[string]map[string]any{}
	}
	if chat.Given[asked.about()] == nil {
		chat.Given[asked.about()] = map[string]any{}
	}
	chat.Given[asked.about()][asked.id], m.isChanged = answer, true
	m.noteOwner()
}

// came notes when a question is in the chat, as the broker says. One that comes again after a restart was there before.
func (m *member) came(chat *chatState, id string) {
	if chat.CameAt == nil {
		chat.CameAt = map[string]time.Time{}
	}
	if chat.CameAt[id].IsZero() {
		chat.CameAt[id], m.isChanged = time.Now(), true
	}
}

// askAgain lets every open question come to the chat anew: what waited there from before must not answer one.
func (c *conversation) askAgain(chat *chatState) {
	for id := range chat.CameAt {
		if _, asked, has := strings.Cut(id, " "); has {
			chat.Said = slices.DeleteFunc(chat.Said, func(key string) bool { return key == cardMark+asked })
		}
	}
	chat.CameAt, c.isChanged = nil, true
}

// wokeAt lets the open questions count from the waking on: what was written while the thread slept answers none. And what a
// /stop held back goes in. The broker tells of a waking at each connect again.
func (m *member) wokeAt(at time.Time) {
	_ = m.change(func() {
		if !at.After(m.Woken) {
			return
		}
		m.Woken, m.isChanged = at, true
		for _, chat := range m.Chats {
			chat.StoppedAt = 0
			for id, cameAt := range chat.CameAt {
				if strings.Contains(id, " ") && cameAt.Before(at) {
					chat.CameAt[id] = at
				}
			}
		}
	})
}

// takeAnswers looks for the answer to an open question among all the messages that wait, so that none is stuck
// behind one that T3 doesn't take.
func (m *member) takeAnswers(ctx context.Context) {
	var waiting []*ipc.InboundMsg
	m.locked(func() { waiting = slices.Clone(m.pushed) })
	for _, push := range waiting {
		var chat *chatState
		m.locked(func() { chat = m.chatOf(&push.Inbound) })
		batch := batches([]c3types.Inbound{push.Inbound})
		if word, _ := commandOf(&batch[0][0]); word != "" || len(batch) > 1 || chat == nil {
			continue
		}
		if isAnswer, err := m.takeAnswer(ctx, chat, keysOf(&push.Inbound), batch[0]); isAnswer && err == nil {
			m.finish(push)
		}
	}
}

// takeAnswer uses a chat message as the answer to the question that is open, if one is. A guest answers none. What
// was written before the question came isn't one either, nor what is meant for an empty context, nor what comes from a
// chat that no question goes to.
func (m *member) takeAnswer(ctx context.Context, chat *chatState, keys []string, batch []c3types.Inbound) (isAnswer bool, err error) {
	if !allOf(batch, isOwn) {
		return false, nil
	}
	open := func() card {
		for _, c := range m.wanted(chat, time.Now()) {
			if c.isQuestion() && !c.isDone {
				return c
			}
		}
		return card{}
	}
	var asked card
	var isForOther, isCurrent bool
	var blocked *t3.CallError
	batch = slices.DeleteFunc(slices.Clone(batch), isNoted)
	_ = m.change(func() {
		if asked, isCurrent, blocked = open(), m.isCurrent, m.blocked; asked.id == "" || len(batch) == 0 || slices.Contains(m.Handed, keys[0]) {
			isForOther = true
			return
		}
		cameAt, isThere := chat.CameAt[asked.inChat()]
		if chat.Trying != nil && slices.Contains(chat.Trying.Keys, keys[0]) || slices.Contains(m.refusal, keys[0]) || slices.Contains(m.earlier, keys[0]) { // the chat knows that it waits
			isForOther = true
			return
		}
		isForOther = !isThere || m.IsFresh || slices.ContainsFunc(batch, func(in c3types.Inbound) bool { return !isAfter(in.Timestamp, cameAt) })
		if isForOther {
			remember(&m.earlier, keys[0]) // it is told once
			m.say(chat, "“"+beginning(batch[0].Text)+passedText)
		}
	})
	switch {
	case isForOther:
		return false, nil
	case !isCurrent && blocked != nil:
		return false, &t3.CallError{Method: blocked.Method, Request: blocked.Request, Reason: blocked.Reason}
	case !isCurrent: // whether it is still open will show
		return false, t3.ErrDown
	}
	var lines []string
	for i := range batch {
		if text := c3types.RenderInboundBody(&batch[i]); text != "" {
			if origin := batch[i].ForwardOrigin; origin != nil { // somebody else's words, so no option either
				text = fmt.Sprintf("(forwarded from %s) %s", origin.Name, text)
			}
			lines = append(lines, text)
		}
		for _, attachment := range batch[i].Attachments {
			if attachment.Kind != "voice" { // its words are in the text
				path := m.session.CallTool(ctx, m.conn, "download_attachment", map[string]any{"file_id": attachment.FileID})
				lines = append(lines, "("+attachment.Kind+" from the chat: "+resultText(path)+")")
			}
		}
	}
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	err = m.change(func() {
		if isAnswer = m.isCurrent && m.has(chat) && open().id == asked.id; isAnswer { // files take a while
			m.noteAnswer(chat, asked, valueOf(asked.question, strings.Join(lines, "\n")))
			chat.tapped[asked.id] = "chat"
			m.markHanded(keys)
		}
	})
	wake(m.hasNews)
	return isAnswer, err
}

// beginning is enough of a message to know it by.
func beginning(text string) string {
	text = strings.Join(strings.Fields(text), " ")
	if text == "" {
		return "Your message"
	}
	if runes := []rune(text); len(runes) > 40 {
		return strings.TrimSpace(string(runes[:40])) + "…"
	}
	return text
}

// isAfter says whether a message was written after a question came to the chat. Telegram counts whole seconds, and
// nobody answers within the same one. There is no allowance for clocks that differ: a tap always counts.
func isAfter(written, cameAt time.Time) bool {
	return written.IsZero() || written.Truncate(time.Second).After(cameAt)
}

// decide gives T3 what the chat decided on a card.
func (m *member) decide(chat *chatState, c card) {
	var err error
	switch {
	case !m.hasStill(chat): // the next one is asked itself
		err = t3.ErrDown
	case c.button != "":
		m.takeUp(chat, c)
		return
	case c.item.Type == "command_execution":
		err = m.answerBlocked(chat, c)
	case c.isQuestion():
		var answers map[string]any
		var isNoted bool
		m.locked(func() {
			answers, isNoted = m.answers(chat, m.items[c.item.ID]), slices.Contains(chat.Answers, c.about())
		})
		if answers == nil { // T3 asks something else by now
			err = t3.ErrDown
			break
		}
		if !isNoted && errors.Is(m.answered(chat, c.about()), errElsewhere) { // before T3 has it: the turn can end while it takes this in
			err = t3.ErrDown
			break
		}
		_, _, _ = m.settleAccess(m.ctx, nil, false) // T3 may refuse that while the turn goes on, which waits for this
		err = m.respond(m.ctx, c.about(), map[string]any{"answers": answers})
	default:
		var request t3.Request
		var verdict string
		m.locked(func() { request, verdict = m.requests[c.about()], chat.tapped[c.id] })
		if verdict == "" { // the chat has just gone, and its word with it
			err = t3.ErrDown
			break
		}
		var decision map[string]any
		var prevGrants map[string][]string
		var prevFallback *sessionGrant
		var notedSeq uint64
		var notedGrant bool
		switch verdict {
		case "allow":
			decision = map[string]any{"decision": "accept"}
		case "allow_session":
			var canSession bool
			_ = m.change(func() {
				canSession = c.allowSession && !m.hasNonOwnerWork() && !slices.ContainsFunc(m.Chats, (*chatState).mayHaveGuests)
				if canSession {
					prevGrants = cloneSessionGrants(m.SessionGrants)
					prevFallback = m.SessionGrantFallback.clone()
					m.noteSessionGrant(cmp.Or(c.item.RunID, m.currentRun()))
					notedSeq = m.grantSeq
					notedGrant = true
				} else {
					delete(chat.tapped, c.id)
				}
			})
			if !canSession {
				err = t3.ErrDown
				break
			}
			decision = map[string]any{"decision": "acceptForSession"}
		case "deny":
			_ = m.change(func() { m.noteDenied(c.item) })
			decision = declining(request, whyDenied)
		default:
			err = t3.ErrDown
		}
		if decision != nil {
			err = m.respond(m.ctx, request.ID, decision)
			m.locked(func() { m.isUnsure[c.id] = m.isUnsure[c.id] || errors.Is(err, t3.ErrLost) })
		}
		m.noteCall(chat, c.about(), err)
		if notedGrant && errors.As(err, new(*t3.CallError)) {
			_ = m.change(func() {
				if m.grantSeq != notedSeq {
					return // another live session approval arrived meanwhile; do not erase it
				}
				if cur := m.requests[c.about()]; cur.Status == "resolved" && cur.Decision == "acceptForSession" {
					return
				}
				m.SessionGrants, m.SessionGrantFallback, m.isChanged = prevGrants, prevFallback, true
			})
		}
		return
	}
	m.noteCall(chat, c.about(), err)
}

func (m *member) refuseOwn(chat *chatState, c card) {
	var request t3.Request
	m.locked(func() { request = m.requests[c.about()] })
	m.noteCall(chat, c.about(), m.respond(m.ctx, c.about(), declining(request, cmp.Or(c.own, whyOwn))))
}

// respond answers a request. T3 drops a command whose id it knows, so it takes one answer at most, also after a restart.
func (m *member) respond(ctx context.Context, request string, answer map[string]any) error {
	payload := map[string]any{"type": "runtime-request.respond", "commandId": "c3:cmd:" + m.cardID(request), "threadId": m.id, "requestId": request}
	maps.Copy(payload, answer)
	return m.server.Call(ctx, "orchestration.dispatchCommand", payload, nil)
}

func declining(request t3.Request, why string) map[string]any {
	decision := map[string]any{"decision": "decline"}
	if request.ResponseCapability.SupportsFeedback {
		decision["feedback"] = why
	}
	return decision
}

// noteCall keeps how T3 took a decision. One that may not have reached it is given again, and T3 drops a repeat.
// One that it refuses although it still waits must be made in T3.
func (m *member) noteCall(chat *chatState, about string, err error) {
	var refused *t3.CallError
	isOver := func() bool { return m.requests[about].Status != "pending" && m.requests[about].ID != "" }
	if errors.As(err, &refused) {
		m.waitFor(m.ctx, endKnownWithin, isOver)
	}
	_ = m.change(func() {
		switch {
		case err == nil:
			m.calls[about] = taken
			return
		case refused == nil:
			delete(m.calls, about)
			return
		}
		isTyped := false
		for id := range chat.Given[about] {
			isTyped = isTyped || chat.tapped[id] == "chat"
		}
		for _, one := range slices.Concat(m.Chats, m.Past) { // the chat can have gone meanwhile
			one.Answers = slices.DeleteFunc(one.Answers, func(request string) bool { return request == about })
		}
		delete(m.calls, about)
		delete(chat.Given, about)
		if m.isChanged = true; !isOver() {
			if !chat.isClosed(about) {
				m.close(chat, about)
				m.say(chat, "T3 didn't take that answer. Give it in T3.")
			}
		} else if isTyped {
			m.say(chat, "T3 had an answer already. Send your message again if the agent should still have it.")
		}
	})
	if err == nil || refused != nil { // else the next look gives it again
		wake(m.hasNews)
	}
}

// answerBlocked tells the agent, in a turn of its own, that it may run a command after all. A message that goes
// into the turn at work isn't enough for Claude's check.
func (m *member) answerBlocked(chat *chatState, c card) error {
	var isDenied bool
	if m.locked(func() { isDenied = chat.tapped[c.id] == "deny" }); isDenied {
		return m.change(func() { m.close(chat, c.item.ID) })
	}
	m.handing.Lock()
	defer m.handing.Unlock()
	var isCurrent, isOpen bool
	var mark string
	m.locked(func() {
		isCurrent, isOpen, mark = m.isCurrent && chat.tapped[c.id] == "allow", m.isBlockOpen(chat, c.item, time.Now()), chatMark(chat.Route) // a tap goes with its chat
	})
	switch {
	case !isCurrent:
		return t3.ErrDown
	case !isOpen:
		return nil
	}
	fence := "```"
	for strings.Contains(c.text, fence) {
		fence += "`"
	}
	text := fmt.Sprintf("I approve this exact command, once:\n%s\n%s\n%[1]s\nRun it now.", fence, c.text)
	err := m.dispatch(m.ctx, chat, handover{ID: c.id + mark, IsRaw: true, IsTap: true}, nil, text)
	if err == nil {
		m.locked(func() { chat.tapped[c.id] = "sent" }) // the next message may close the card before T3 shows this one
	}
	return err
}

// makeWay declines the approvals that a /now barge-in finds open, since the turn can't take it in before that,
// and closes the cards of blocked commands on any operator message. Normal messages queue behind the active turn
// instead of barging in, so they leave open approvals untouched. A delayed /now written before an approval card
// appeared in chat does not auto-decline that approval and queues instead. One whose answer is on its way keeps that.
func (m *member) makeWay(ctx context.Context, chat *chatState, send handover, messages []c3types.Inbound, mode string) (bool, error) {
	if !chat.isTelegram() || !allOf(messages, isOwn) || !slices.ContainsFunc(messages, func(in c3types.Inbound) bool { return !in.IsEvent() }) {
		return true, nil
	}
	isBargeIn := send.IsNow && !send.IsFresh
	if isBargeIn {
		isAnswered := func() bool {
			return !slices.ContainsFunc(slices.Collect(maps.Values(m.requests)), func(request t3.Request) bool { return isApproval(request) && m.calls[request.ID] == underWay })
		}
		if !m.waitFor(ctx, 2*time.Minute, isAnswered) {
			return false, t3.ErrDown
		}
	}
	var open []t3.Request
	isElsewhere, blockedByNewerApproval := false, false
	if err := m.change(func() {
		if isElsewhere = !m.takesFrom(chat); isElsewhere { // it says nothing about what the next chat is asked
			return
		}
		for _, item := range m.items {
			if item.ToolNonExecutionKind == "automode-blocked" && m.isBlockOpen(chat, item, time.Now()) {
				m.close(chat, item.ID)
			}
		}
		if !isBargeIn || m.IsFresh || m.hasQuestion() { // queues behind the active turn; leave open approvals alone
			return
		}
		if m.overtaking = ""; m.isClosed(chat, mode) { // it doesn't go into the turn that asks
			return
		}
		// Match takeAnswer's CameAt guard: don't let a delayed /now written before an approval appeared auto-decline it.
		for _, request := range m.requests {
			if !isApproval(request) || m.calls[request.ID] != 0 || chat.isClosed(request.ID) {
				continue
			}
			cameAt, isThere := chat.CameAt[request.ID]
			if slices.ContainsFunc(messages, func(in c3types.Inbound) bool {
				return !in.IsEvent() && !in.Timestamp.IsZero() && (!isThere || !isAfter(in.Timestamp, cameAt))
			}) {
				blockedByNewerApproval = true
				return
			}
		}
		m.overtaking = messagePrefix + send.ID
		open = m.overtaken(chat)
		for _, request := range open {
			m.calls[request.ID] = underWay
		}
	}); err != nil || isElsewhere {
		return false, cmp.Or(err, errElsewhere)
	}
	if blockedByNewerApproval {
		return false, nil
	}
	for i, request := range open {
		err := m.decline(ctx, request)
		if err != nil && !errors.As(err, new(*t3.CallError)) { // T3 may have heard nothing, so these can still be decided
			m.locked(func() {
				for _, left := range open[i:] {
					delete(m.calls, left.ID)
				}
			})
			return false, err
		}
		m.locked(func() { m.calls[request.ID] = taken })
	}
	wake(m.hasNews)
	return true, nil
}

func (m *member) decline(ctx context.Context, request t3.Request) error {
	_ = m.change(func() {
		for _, item := range m.items {
			if item.Type == "approval_request" && item.RequestID == request.ID {
				m.noteDenied(item)
			}
		}
	})
	return m.respond(ctx, request.ID, declining(request, whyOvertaken))
}

// overtaken are the open approvals that the last chat message came after.
func (m *member) overtaken(chat *chatState) (open []t3.Request) {
	if m.overtaking == "" || !chat.isTelegram() {
		return nil
	}
	approvals := map[string]t3.TurnItem{}
	for _, item := range m.items {
		if item.Type == "approval_request" {
			approvals[item.RequestID] = item
		}
	}
	for _, id := range slices.Sorted(maps.Keys(m.requests)) {
		if request := m.requests[id]; isApproval(request) && m.calls[id] == 0 && !chat.isClosed(id) && chat.tapped[m.approval(chat, approvals[id], time.Now()).id] == "" && m.isOvertaken(approvals[id]) {
			open = append(open, request)
		}
	}
	return open
}

// isOvertaken says whether the last chat message is on its way into an approval's turn, or came into it after the
// agent had begun what the approval is for. Those of one batch are asked one after another, so declining the first
// isn't enough.
func (m *member) isOvertaken(approval t3.TurnItem) bool {
	message, isThere := m.messages[m.overtaking]
	if m.overtaking == "" || isThere && message.RunID != approval.RunID {
		return false
	}
	begun := cmp.Or(m.behind(approval).Ordinal, approval.Ordinal)
	for _, item := range m.items {
		if item.Type == "user_message" && item.MessageID == m.overtaking {
			return begun < item.Ordinal
		}
	}
	return !isThere
}

// hasQuestion says whether the agent waits for an answer.
func (c *conversation) hasQuestion() bool {
	return slices.ContainsFunc(slices.Collect(maps.Values(c.requests)), func(request t3.Request) bool { return request.Status == "pending" && request.Kind == "user_input" })
}
