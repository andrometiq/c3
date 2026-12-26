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
	"sync"
	"time"
	"unicode"
	"unicode/utf16"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	mostCards    = 50               // of a kind; the broker drops any beyond
	mostTries    = 30               // to send a card: some minutes
	longestCard  = 3000             // in UTF-16 units; Telegram takes 4096, with the broker's own lines
	blockedCards = 30 * time.Minute // how long a blocked command can be allowed
	mostRefusals = 3                // of C3's own tools in one run, before the user is asked to look
	longestWhy   = 200              // characters of an agent's reason
	tellWithin   = 5                // seconds in which T3 tells all of a request; after that it gets no card

	cardMark = "card:" // in Said, before the id of what has no card with buttons and was told in words

	blockedText  = "Claude's own check blocked something that can't be allowed here. See T3."
	archivedText = "This T3 thread is archived. `/t3` brings it back or picks another."
	waitsText    = "The agent needs you at the computer: it waits for an answer in T3."
	keyText      = "This call holds one of C3's own keys, so it isn't shown here. Look in T3, and answer there, or write here to decline it."
	unsureText   = "\n\nT3 doesn't say whether it runs outside the sandbox."
	secretText   = "The agent asks for a secret. Enter it in T3, never here."

	passedText = "” isn't taken as the answer to the agent's open question, as it was written before that came or while the thread slept; it goes in afterwards. To answer, tap an option or write again."

	whyDenied    = "The user tapped Deny in chat"
	whyOwn       = "The user would have to allow this in T3. Write what you wanted to say here, as your last message: C3 passes it on to the chat."
	whyOvertaken = "The user wrote a message in the chat instead of approving this"
)

// toolName is one that can stand in C3's own words.
var toolName = regexp.MustCompile(`^[\w.:-]{1,80}$`)

var endKnownWithin = 2 * time.Second // when T3 refuses an answer because the request is over, it says so

// card is one thing the chat is asked with buttons.
type card struct {
	id       string
	item     t3.TurnItem // the approval, the request with the question, or the blocked command
	question t3.Question
	text     string
	isPlain  bool // a question that buttons can't answer: a message of its own, not a card
	isDone   bool // the chat has decided it; T3 hasn't said yet what came of that
	isShared bool // a question that may be meant for somebody else than the chat; guests don't get it
	isOwn    bool // an approval for one of C3's tools that the agent can do without: C3 declines it

	input        json.RawMessage // of an approval whose card the broker writes, with a file if it has to; text is unused then
	tool, folder string          // with server: whose input that is, by Claude's own hooks (witness.go)
	server       *ipc.MCPServer
	isUnsure     bool // T3 leaves out what Claude's shell is given beside the command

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

	calls      map[string]call
	since      map[string]time.Time // when something was first seen that has no card
	overtaking string               // the last chat message, by T3's id for it
	refusal    []string             // the keys of the one that T3 refused last
	earlier    []string             // and of those that are known to be no answer
	ownRefused map[string]int       // how often C3 declined its own tool, by run
	isUnsure   map[string]bool      // the offers that T3 may have carried out without C3 hearing of it
}

type call int

const (
	underWay call = iota + 1
	taken         // T3 has what the chat decided
	declined      // T3 didn't do what an offer said
)

func newCards() cards {
	return cards{hasNews: make(chan struct{}, 1), calls: map[string]call{}, since: map[string]time.Time{}, ownRefused: map[string]int{}, isUnsure: map[string]bool{}}
}

// watchCards keeps the chat's cards as T3 has it, until the thread goes.
func (m *member) watchCards() {
	ticker := time.NewTicker(10 * m.delay)
	defer ticker.Stop()
	for {
		m.askBroker()
		m.showCards()
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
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
			isOver := !slices.ContainsFunc(wanted, func(c card) bool { return c.id == old.id }) &&
				!(m.calls[old.about()] == underWay && (old.button != "" || old.item.Type == "approval_request" || old.isQuestion() && m.requests[old.about()].Status == "resolved")) && // by whom, it will tell
				!(m.calls[old.about()] == taken && old.item.Type == "approval_request" && m.requests[old.about()].Status == "pending" && !m.isShut(chat)) // T3 will say what came of it
			if isOver {
				frames = append(frames, m.ending(chat, old))
				if !old.isQuestion() && m.calls[old.about()] == 0 { // T3 never got the tap, and the card now says so
					delete(chat.tapped, old.id)
				}
			} else {
				count[old.isQuestion()]++
			}
			return isOver
		})
		for _, c := range wanted {
			if c.isOwn {
				if m.calls[c.about()] == 0 {
					m.calls[c.about()] = underWay
					m.ownRefused[c.item.RunID]++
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
				chat.posted = append(chat.posted, c)
				frames = append(frames, c.frame(chat.Route))
				if at := slices.Index(chat.Said, cardMark+"notice:"+c.about()); at >= 0 { // if the card goes, that has to be said again
					chat.Said, m.isChanged = slices.Delete(chat.Said, at, at+1), true
				}
				count[c.isQuestion()]++
			}
			isDecided := chat.tapped[c.id] != ""
			if c.isQuestion() {
				isDecided = m.answers(chat, c.item) != nil // each question of the request
			}
			if isDecided && m.calls[c.about()] == 0 {
				m.calls[c.about()] = underWay
				m.working.Go(func() { m.decide(chat, c) })
			}
		}
		for _, request := range m.overtaken(chat) {
			if m.calls[request.ID] == 0 {
				m.calls[request.ID] = underWay
				m.working.Go(func() { m.noteCall(chat, request.ID, m.decline(m.ctx, request)) })
			}
		}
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
		switch {
		case request.Status != "pending" || m.calls[id] != 0 || m.asksIn(item) != nil:
		case isApproval(request) && m.canDoWithout(item) && m.ownRefused[item.RunID] < mostRefusals:
			m.calls[id] = underWay
			m.ownRefused[item.RunID]++
			m.working.Go(func() { m.refuseOwn(chat, card{item: item}) })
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
		title, note := cmp.Or(c.tool, "run this command"), ""
		if c.item.Type == "command_execution" {
			title = "Blocked by Claude's own check"
		}
		if c.isUnsure {
			note = unsureText
		}
		return ipc.PermissionReq{Op: ipc.OpPermissionRequest, RequestID: c.id, ToolName: title, Folder: c.folder, MCPServer: c.server, Input: c.input, Preview: note + why(c.item.Reason), Waits: true, MessageDeclines: true}
	}
	var labels []string
	for _, option := range c.question.Options {
		labels = append(labels, option.Label)
	}
	return ipc.AskRegisterReq{Op: ipc.OpAskRegister, AskID: c.id, Question: c.text, Options: labels, Multi: c.question.MultiSelect, AllowSkip: true, Waits: true, NotForGuests: c.isShared, OnlyRoute: route}
}

// why is the agent's reason, on one line of its own and in quotes that it can't close: it could otherwise look like
// another command, or like C3's word on this one.
func why(reason string) string {
	reason = strings.Map(func(r rune) rune {
		switch {
		case unicode.Is(unicode.Quotation_Mark, r), strings.ContainsRune("″‶ʺˮ❝❞", r):
			return '\''
		case unicode.IsSpace(r):
			return ' '
		case c3types.IsUnseen(r):
			return -1
		}
		return r
	}, reason)
	if reason = strings.Join(strings.Fields(reason), " "); reason == "" {
		return ""
	}
	if runes := []rune(reason); len(runes) > longestWhy {
		reason = strings.TrimSpace(string(runes[:longestWhy])) + "…"
	}
	return "\n\nWhy, in the agent's words: “" + reason + "”"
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
	hasCard, tools, runs := map[string]bool{}, map[string]string{}, map[string]string{}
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
		switch {
		case item.Type == "user_input_request" && isOpen && m.asksIn(item) != nil:
			if hasCard[request.ID] = true; m.asksIn(item) == chat {
				wanted = append(wanted, m.questions(chat, item)...)
			}
		case !chat.isTelegram(), item.Type == "approval_request" && off[t3.Approvals] != "": // all else needs buttons
		case item.Type == "approval_request" && isOpen && isApproval(request) && m.canDoWithout(item) && (m.calls[request.ID] != 0 || m.ownRefused[item.RunID] < mostRefusals):
			hasCard[request.ID] = true
			wanted = append(wanted, card{id: m.cardID(request.ID, "own"), item: item, isOwn: true})
		case item.Type == "approval_request" && isOpen:
			tools[request.ID] = m.behind(item, "dynamic_tool").ToolName
			if c := m.approval(chat, item, now); c.id != "" {
				hasCard[request.ID], c.isDone = true, chat.tapped[c.id] != "" || m.isOvertaken(item)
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
			wanted = append(wanted, card{id: id, item: item, text: command, input: asInput(command, ""), isDone: chat.tapped[id] != ""})
		}
	}
	if !chat.isTelegram() {
		return wanted
	}
	for id, request := range m.requests { // give T3 time to tell the rest of it, then send the reader there
		feature := t3.Approvals
		if request.Kind == "user_input" {
			feature = t3.Questions
		}
		isMissing := request.Status == "pending" && !hasCard[id] && off[feature] == ""
		if isMissing && m.hasWaited(id, tellWithin*m.delay, now) && m.calls[id] == 0 && !chat.isClosed(id) {
			text := "The agent waits for an answer that can't be given here. Give it in T3"
			if toolName.MatchString(tools[id]) { // T3 can leave out parts of what a tool is given and not say so
				text = "The agent asks to use “" + strings.ReplaceAll(tools[id], ".", " ") + "”. Look in T3 what for, and answer there"
			}
			if isApproval(request) {
				text += ", or write here to decline it"
			}
			m.once(chat, "notice:"+id, outgoing{Text: text + ".", IsNotice: true}) // a card may still come
			m.onceInWeb(id, cmp.Or(runs[id], m.currentRun()))
		}
	}
	return append(wanted, m.offers(chat, now)...)
}

// hasWaited says whether something was first seen that long ago, and else has the cards looked at again when it was.
func (m *member) hasWaited(id string, wait time.Duration, now time.Time) bool {
	if m.since[id].IsZero() {
		m.since[id] = now
		time.AfterFunc(wait, func() { wake(m.hasNews) })
	}
	return now.Sub(m.since[id]) >= wait
}

// approval is the card of a request with all of what a yes would run, or none while that isn't certain. A yes counts
// only for the card with the same id.
func (m *member) approval(chat *chatState, item t3.TurnItem, now time.Time) card {
	request := m.requests[item.RequestID]
	c := card{id: m.cardID(request.ID, item.Prompt), item: item, text: item.Prompt, isUnsure: item.NativeItemRef.Driver == "claudeAgent"}
	isShell := m.isShellCommand(item, request)
	// A card stays as it is when the hooks' word comes after it.
	isOut := isShell && (chat.tapped[c.id] != "" || slices.ContainsFunc(chat.posted, func(old card) bool { return old.id == c.id }))
	seen, isSeen := m.witnessed(item, request)
	command := seen.command()
	switch {
	case isSeen && (isShell || strings.TrimSpace(command) != "") && command != item.Prompt: // T3 names a call by its command
		return card{}
	case isSeen && !isOut:
		return card{id: m.cardID(request.ID, seen.mark), item: item, tool: seen.tool, folder: seen.folder, server: seen.server, input: seen.input}
	case !isShell, c.isUnsure && !isOut && !m.hasWaited("report "+request.ID, m.delay, now):
		return card{}
	}
	command = shellCommand(m.behind(item, "command_execution"))
	if c.input = asInput(command, strings.TrimPrefix(item.Prompt[len(command):], "\n")); c.input == nil {
		return card{}
	}
	return c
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

// onceInWeb tells the web chat that something waits in its turn. With a card, the broker says so there.
func (c *conversation) onceInWeb(request, run string) {
	for _, chat := range c.Chats {
		if chat.channel() == "web" && c.turnOf(chat, run) != deskTurn {
			c.once(chat, "notice:"+request, outgoing{Text: waitsText, IsNotice: true})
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

// isShellCommand says whether an approval is certain to be for the shell command it names, and names all of it.
// T3 gives other tools the same kind, with no more than a title, so the command itself must be there too. What T3
// takes for a monitor may be another tool, given one command to show and another to run.
//
// Only of Claude Code and Codex is it known that the command is their shell's. Of Antigravity and the other agents that
// speak ACP, T3 calls every tool with an argument "command" a shell command, also another server's, and drops its title
// and its other arguments; with OpenCode the tool's name decides. Codex asks for input to a running program under the
// program's command, so such a request has an id that isn't the command's.
func (m *member) isShellCommand(item t3.TurnItem, request t3.Request) bool {
	if !slices.Contains([]string{"claudeAgent", "codex"}, item.NativeItemRef.Driver) || request.NativeRequestRef.NativeID != item.NativeItemRef.NativeID {
		return false
	}
	behind := m.behind(item, "command_execution")
	command := shellCommand(behind)
	return !behind.Monitor && item.RequestKind == "command" && request.Kind == "command" && isApproval(request) && command != "" &&
		(item.Prompt == command || strings.HasPrefix(item.Prompt, command+"\n")) // Codex adds where it runs
}

// canDoWithout says whether Antigravity asks for a tool of C3's whose words it can as well write as its last message,
// which C3 passes on in a turn of a chat, unless it names one that didn't ask. T3 asks before every MCP tool of Antigravity's, and C3 must not say yes itself: T3 takes the
// tool's name and the request's text from what the tool is given, so another server's tool can look like C3's.
func (c *conversation) canDoWithout(approval t3.TurnItem) bool {
	tool := c.behind(approval, "dynamic_tool")
	name, isOurs := strings.CutPrefix(tool.ToolName, t3.ToolServer+".") // or by its title, when agy calls it directly
	if !isOurs {
		name, isOurs = strings.CutPrefix(strings.TrimSuffix(tool.ToolName, "?"), "Run mcp_"+t3.ToolServer+"_")
	}
	var input struct {
		Channel        string
		Media, Buttons []json.RawMessage
		Truncated      any // T3 has left out what it was given
	}
	isRead := json.Unmarshal(tool.Input, &input) == nil
	isAsker := slices.ContainsFunc(c.Chats, func(chat *chatState) bool {
		return c.turnOf(chat, approval.RunID) == chatTurn && (input.Channel == "" || chat.isNamed(input.Channel))
	})
	return approval.NativeItemRef.Driver == "antigravity" && isOurs && slices.Contains([]string{"reply", "ask", "poll", "react", "edit_message"}, name) &&
		isRead && len(input.Media)+len(input.Buttons) == 0 && input.Truncated == nil && isAsker
}

// behind is the command or tool that an approval is for, as the agent's own turn shows it.
func (c *conversation) behind(approval t3.TurnItem, kind string) (found t3.TurnItem) {
	for _, item := range c.items {
		if item.Type == kind && item.RunID == approval.RunID && item.NativeItemRef.NativeID == approval.NativeItemRef.NativeID && item.NativeItemRef.NativeID != "" {
			if found.ID != "" {
				return t3.TurnItem{}
			}
			found = item
		}
	}
	return found
}

// asInput has the broker write the card of a command. What T3 adds for Codex, such as where the command runs and what it
// may reach, is a field of its own: a line of the command could look like it. It is nil for what is too long to send.
func asInput(command, added string) json.RawMessage {
	fields := map[string]string{"command": command}
	if added != "" {
		fields["from T3"] = added
	}
	input, err := json.Marshal(fields)
	if err != nil || len(input) > ipc.MaxAskReport {
		return nil
	}
	return input
}

// fits says whether a card shows all of a blocked command: it isn't too long, and nothing in it is invisible.
func (m *member) fits(command string) bool {
	return len(utf16.Encode([]rune(command+m.Folder))) <= longestCard && !strings.ContainsFunc(command, c3types.IsUnseen)
}

// isBlockOpen says whether a command that Claude's own check blocked may still be allowed: for a while, in a
// turn of a chat, until it is tried again or a person writes something else in this chat or in T3.
func (c *conversation) isBlockOpen(chat *chatState, blocked t3.TurnItem, now time.Time) bool {
	at, _ := time.Parse(time.RFC3339, blocked.CompletedAt) // without a time it counts as long ago
	if now.Sub(at) >= blockedCards || blocked.Status != "failed" || c.IsFresh || chat.isClosed(blocked.ID) ||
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
	return message.CreatedBy == "user" && !strings.HasPrefix(message.ID, answerPrefix) && !strings.HasPrefix(message.ID, feedbackPrefix)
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

// ending says how a card ended, by T3's word alone.
func (m *member) ending(chat *chatState, c card) any {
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
	case request.Status != "resolved" && (m.view.thread.ArchivedAt != "" || m.view.thread.DeletedAt != ""):
		reason = "The thread is closed"
	case c.button != "":
		reason = m.whyOver(chat, c)
	case request.Status == "cancelled", request.Status == "expired", request.Decision == "cancel":
		reason = "The turn was stopped"
		why := request.ResponseCapability.Reason
		if request.Status == "expired" || strings.Contains(why, "restart") || strings.Contains(why, "shut down") || strings.Contains(why, "session was closed") {
			reason = "T3 restarted"
		} else if run := c.item.RunID; request.Status == "cancelled" && !c.isQuestion() && isAtWork(m.runs[run]) && m.stopped != run {
			outcome, reason = "unknown", "" // the agent took it back, as when a hook of the user's answered; it may have run
		}
	case request.Status == "resolved" && c.isQuestion():
		outcome = "answered"
		if m.calls[request.ID] == taken {
			outcome = cmp.Or(chat.tapped[c.id], "accepted")
		}
	case request.Status == "resolved" && strings.HasPrefix(request.Decision, "accept"):
		outcome = "allow"
	case request.Status == "resolved" && request.Decision == "decline" && chat.tapped[c.id] == "" && m.calls[request.ID] != 0:
		reason = "A message came instead"
	case request.Status == "resolved" && request.Decision == "decline":
		outcome = "deny"
	case request.Status == "resolved":
		outcome = "answered"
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
		case "allow", "deny":
			m.tap(frame.RequestID, func(chat *chatState, c card) { chat.tapped[c.id] = frame.Behavior })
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
						m.say(chat, "An approval is open, but its card can't be sent. Give it in T3, or write here to decline it.")
						m.onceInWeb(c.about(), c.item.RunID)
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
	if m.once(chat, about, outgoing{Text: text, IsNotice: true}); item.RequestID != "" {
		m.onceInWeb(item.RequestID, item.RunID)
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
		_, asked, _ := strings.Cut(id, " ")
		chat.Said = slices.DeleteFunc(chat.Said, func(key string) bool { return key == cardMark+asked })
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
				if cameAt.Before(at) {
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
	batch = slices.DeleteFunc(slices.Clone(batch), isNoted)
	_ = m.change(func() {
		if asked, isCurrent = open(), m.isCurrent; asked.id == "" || len(batch) == 0 || slices.Contains(m.Handed, keys[0]) {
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
		err = m.respond(m.ctx, c.about(), "answers", map[string]any{"answers": answers})
	default:
		var request t3.Request
		var verdict string
		m.locked(func() { request, verdict = m.requests[c.about()], chat.tapped[c.id] })
		if verdict == "" { // the chat has just gone, and its word with it
			err = t3.ErrDown
			break
		}
		decision := map[string]any{"decision": "accept"}
		if verdict != "allow" {
			decision = declining(request, whyDenied)
		}
		err = m.respond(m.ctx, request.ID, verdict, decision)
	}
	m.noteCall(chat, c.about(), err)
}

func (m *member) refuseOwn(chat *chatState, c card) {
	var request t3.Request
	m.locked(func() { request = m.requests[c.about()] })
	m.noteCall(chat, c.about(), m.respond(m.ctx, c.about(), "own", declining(request, whyOwn)))
}

func (m *member) respond(ctx context.Context, request, mark string, answer map[string]any) error {
	payload := map[string]any{"type": "runtime-request.respond", "commandId": "c3:cmd:" + m.cardID(request, mark), "threadId": m.id, "requestId": request}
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

// makeWay declines the approvals that a chat message finds open, since the turn can't take it in before that,
// and closes the cards of blocked commands. The cards are in Telegram, so only an operator's own message there does: any
// other waits for a turn of its own.
func (m *member) makeWay(ctx context.Context, chat *chatState, send handover, messages []c3types.Inbound, mode string) error {
	if !chat.isTelegram() || !allOf(messages, isOwn) || !slices.ContainsFunc(messages, func(in c3types.Inbound) bool { return !in.IsEvent() }) {
		return nil
	}
	var open []t3.Request
	isElsewhere := false
	if err := m.change(func() {
		if isElsewhere = !m.takesFrom(chat); isElsewhere { // it says nothing about what the next chat is asked
			return
		}
		for _, item := range m.items {
			if item.ToolNonExecutionKind == "automode-blocked" && m.isBlockOpen(chat, item, time.Now()) {
				m.close(chat, item.ID)
			}
		}
		if m.overtaking = ""; m.mustWait(chat, mode) { // it doesn't go into the turn that asks
			return
		}
		m.overtaking = messagePrefix + send.ID
		open = m.overtaken(chat)
		for _, request := range open {
			m.calls[request.ID] = underWay
		}
	}); err != nil || isElsewhere {
		return cmp.Or(err, errElsewhere)
	}
	for i, request := range open {
		err := m.decline(ctx, request)
		if err != nil && !errors.As(err, new(*t3.CallError)) { // T3 may have heard nothing, so these can still be decided
			m.locked(func() {
				for _, left := range open[i:] {
					delete(m.calls, left.ID)
				}
			})
			return err
		}
		m.locked(func() { m.calls[request.ID] = taken })
	}
	wake(m.hasNews)
	return nil
}

func (m *member) decline(ctx context.Context, request t3.Request) error {
	return m.respond(ctx, request.ID, "message", declining(request, whyOvertaken))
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
		if request := m.requests[id]; isApproval(request) && !chat.isClosed(id) && chat.tapped[m.approval(chat, approvals[id], time.Now()).id] == "" && m.isOvertaken(approvals[id]) {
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
	begun := approval.Ordinal
	for _, kind := range []string{"command_execution", "dynamic_tool", "file_change", "web_search"} {
		begun = cmp.Or(m.behind(approval, kind).Ordinal, begun)
	}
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
