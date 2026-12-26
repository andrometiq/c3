package broker

import (
	"cmp"
	"errors"
	"log"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/sessionrecord"
	"github.com/Andrometiq/c3/internal/t3"
)

// t3Session is a terminal session that a chat has, or had.
type t3Session struct {
	ipc.T3Session
	cameAt    time.Time // when it was connected last; zero: it is here now
	usedAt    time.Time // when it was used last; zero: C3 can't tell
	boards    []string
	hasThread bool   // one goes on with it already
	isIn      string // how the card names the other chat that this thread has; empty: none
}

const (
	t3AnswerStillOpen = "It is still open in a terminal. Close it there, then tap again."

	t3ViewSessions = "sessions"
	t3ViewSession  = "session" // and its number on the card
	t3ViewRecent   = "recent"
	t3PickSession  = "closed" // and its number: the operator says that the terminal is closed
	t3PickSure     = "sure"   // and once more, for a session that was used a moment ago
)

// sessionsForT3 are the terminal sessions that could go on in T3 in this chat: of each agent the one that has it, or had
// it last. The one that has it comes first, then the latest. Only the broker's own records count, also of a session that
// lost the chat to another agent's.
func (b *Broker) sessionsForT3(chat RouteKey) (sessions []*t3Session) {
	b.releaseDeadHolder(chat) // else the thread would take the chat from it, and that ends its record
	holder, isHeld := b.Routes.Holder(chat)
	if isHeld && holder.CLI == "t3" {
		return nil
	}
	for agent := range t3.SessionAgents {
		if isHeld && holder.sessionFamily() == agent {
			continue
		}
		var last *t3Session
		for id, record := range b.Mappings().SessionAttachmentsByCLI[agent] {
			routes := routeRefsFromSessionAttachment(record)
			hasChat := slices.ContainsFunc(routes, func(route mappings.RouteRef) bool { return routeKeyFromRef(route) == chat })
			record.Detached = false // it only doesn't get the chat back by itself
			if hasChat && record.Recoverable(time.Now(), SessionAttachmentTTL) && (last == nil || record.LastAttachedAt.After(last.cameAt)) {
				last = &t3Session{T3Session: ipc.T3Session{Agent: agent, ID: id, Folder: record.CWD}, cameAt: record.LastAttachedAt, boards: b.openBoardsOf(routes)}
			}
		}
		if last != nil {
			last.usedAt = sessionrecord.LastUsed(agent, last.ID)
			sessions = append(sessions, last)
		}
	}
	slices.SortFunc(sessions, func(a, b *t3Session) int { return b.lastTime().Compare(a.lastTime()) })
	if !isHeld {
		return sessions
	}
	agent, id := holder.sessionFamily(), holder.StableSessionIDValue()
	if _, isKnown := t3.SessionAgents[agent]; isKnown && id != "" {
		record, _ := b.Mappings().LookupSessionAttachment(agent, id)
		here := &t3Session{T3Session: ipc.T3Session{Agent: agent, ID: id, Folder: holder.CWD}, boards: b.openBoardsOf(routeRefsFromSessionAttachment(record))}
		sessions = slices.Insert(sessions, 0, here)
	}
	return sessions
}

// lastTime is when the session was used last, or if C3 can't tell, when it came to the chat.
func (s *t3Session) lastTime() time.Time {
	if s.usedAt.IsZero() {
		return s.cameAt
	}
	return s.usedAt
}

func (b *Broker) openBoardsOf(routes []mappings.RouteRef) (names []string) {
	keeper, err := b.boardKeeper()
	for _, route := range routes {
		if key := routeKeyFromRef(route); err == nil && isBoardRoute(key) {
			if board, isKnown := keeper.BoardByNumber(key.ChatID); isKnown && !board.IsClosed {
				names = append(names, board.Name)
			}
		}
	}
	return names
}

// inTerminals are the sessions that terminals have open now, in whatever chat or in none, and that a thread could be in
// too. Two programs in one conversation would split it.
func (b *Broker) inTerminals() (open []ipc.T3Session) {
	return slices.DeleteFunc(b.openSessions(), func(session ipc.T3Session) bool { return !t3.SharesRecord(session.Agent) })
}

// openSessions are all that terminals have open now.
func (b *Broker) openSessions() (open []ipc.T3Session) {
	stubs := b.Stubs.Snapshot()
	for _, held := range b.Routes.Snapshot() { // one that is reconnecting has only its chat
		stubs = append(stubs, held.Stub)
	}
	for _, stub := range stubs {
		session := ipc.T3Session{Agent: stub.sessionFamily(), ID: stub.StableSessionIDValue()}
		if session.ID != "" && stub.IsAlive() && !slices.Contains(open, session) {
			open = append(open, session)
		}
	}
	return open
}

func (b *Broker) isInTerminal(session ipc.T3Session) bool {
	return slices.Contains(b.openSessions(), ipc.T3Session{Agent: session.Agent, ID: session.ID})
}

func (c *t3Card) sessionName(session *ipc.T3Session) string {
	name := "this chat's "
	if c.target.HasTopic {
		name = "this topic's "
	}
	if c.about != "" {
		name = strings.Replace(name, "this", "that", 1)
	}
	return name + surfaceLabel(session.Agent) + " session"
}

// sessionAt is the session that a choice with its number names, or nil.
func (c *t3Card) sessionAt(choice, kind string) *t3Session {
	for i, session := range c.sessions {
		if choice == kind+strconv.Itoa(i) {
			return session
		}
	}
	return nil
}

// sessionTime is the session's last time.
func (c *t3Card) sessionTime(session *t3Session, now time.Time) string {
	at := session.lastTime().Local()
	switch {
	case session.cameAt.IsZero() && c.about != "":
		return "there now"
	case session.cameAt.IsZero():
		return "here now"
	case at.YearDay() != now.Local().YearDay() || now.Sub(at) > 24*time.Hour:
		return at.Format("2 Jan 15:04")
	}
	return at.Format("15:04")
}

// sessionsView lists the sessions, if there are several.
func (c *t3Card) sessionsView(now time.Time, add func(label, choice string)) string {
	for i, session := range c.sessions {
		add(surfaceLabel(session.Agent)+" · "+filepath.Base(session.Folder)+" · "+c.sessionTime(session, now), t3ViewSession+strconv.Itoa(i))
	}
	add("‹ Back", t3ViewStart)
	return "Which session should go on in T3?"
}

// sessionView is the page about one terminal session.
func (c *t3Card) sessionView(session *t3Session, now time.Time, add func(label, choice string)) string {
	last, here := c.sessionTime(session, now), "here"
	if !session.usedAt.IsZero() {
		last = "last used " + last
	} else if !session.cameAt.IsZero() {
		last = "connected " + last
	}
	if c.about != "" {
		here = "there"
	}
	text := "Go on in T3 with " + c.sessionName(&session.T3Session) + "?\n\n" + filepath.Base(session.Folder) + " · " + last + "\nIt keeps its whole memory."
	if !session.hasThread {
		text += " In T3 it works on Auto, whatever it had in the terminal."
	}
	text += " What waits " + here + " goes in."
	if !session.hasThread { // T3's own import takes them in
		text += " T3's window won't show the old messages."
	}
	if t3.SessionAgents[session.Agent].GetsCopy {
		text += "\nT3 works on a copy. What happens there doesn't come back to the terminal."
	}
	if session.isIn != "" {
		text += "\nIt goes on in T3 already, in " + session.isIn + ". Its thread leaves that chat and moves " + here + "."
	}
	if len(session.boards) > 0 {
		text += "\nIts boards stay with the old session for now: " + strings.Join(session.boards, ", ") + "."
	}
	add("It is closed, go on", t3PickSession+strconv.Itoa(slices.Index(c.sessions, session)))
	if len(c.sessions) > 1 {
		add("‹ Back", t3ViewSessions)
	} else {
		add("‹ Back", t3ViewStart)
	}
	return text + "\n\nClose it in the terminal first."
}

// askAgainT3 gives a card that was used up back, with one more question that ask puts into it, unless a newer one took
// its place. A late tap on a button that it had before is no answer, so it gets a new id.
func (b *Broker) askAgainT3(card *t3Card, view string, ask func()) {
	id, err := newAutoRequestID()
	if err != nil {
		log.Printf("/t3: %v", err)
		return
	}
	card.mu.Lock()
	defer card.mu.Unlock()
	ask()
	card.expireAt = time.Now().Add(PairTTL)
	text, buttons := card.view(id, view, time.Now())
	b.t3.cardsMu.Lock()
	if b.t3.newest[card.target] > card.number { // also one that is used up by now
		text, buttons = t3AnswerGone, [][]c3types.Button{}
	} else {
		card.id, b.t3.cards[id] = id, card
	}
	b.t3.cardsMu.Unlock()
	b.editT3Card(card, text, buttons)
}

// takeBackFromT3 has T3 let go of a conversation that a terminal has open now, before the terminal gets its own chats
// back, if it does. The adapter finds the threads: only T3 knows which conversation each is in. Where T3 is at work, or
// doesn't do it, the thread keeps its chats. One of them hears of it, the Telegram chat if there is one. lost is a
// thread's chat that the terminal has already.
func (b *Broker) takeBackFromT3(terminal *Stub, getsChats bool, lost ...RouteEntry) {
	agent, id := terminal.sessionFamily(), terminal.StableSessionIDValue()
	if !t3.SharesRecord(agent) || id == "" {
		return
	}
	held := slices.DeleteFunc(b.Routes.Snapshot(), func(held RouteEntry) bool { return held.Stub.Thread == "" || !held.Stub.IsAlive() })
	req := ipc.T3Request{Action: ipc.T3Release, Session: &ipc.T3Session{Agent: agent, ID: id}}
	for _, one := range lost {
		held, req.ThreadID = append(held, one), one.Stub.Thread
	}
	if len(held) == 0 { // so a terminal never waits for T3 where nobody uses it
		return
	}
	chats := map[string][]RouteEntry{}
	slices.SortFunc(held, func(a, b RouteEntry) int { return cmp.Compare(boardNumber(a.Key), boardNumber(b.Key)) })
	for _, one := range held {
		if chats[one.Stub.Thread] == nil {
			req.Threads = append(req.Threads, one.Stub.Thread)
		}
		chats[one.Stub.Thread] = append(chats[one.Stub.Thread], one)
	}
	hasAdapter := func() bool { b.t3.mu.Lock(); defer b.t3.mu.Unlock(); return b.t3.conn != nil }
	for wait := 0; !hasAdapter() && wait < 20; wait++ { // its threads are here, and its own connection comes with them
		time.Sleep(50 * time.Millisecond)
	}
	answer, err := b.askT3(t3ReleaseLimit, req)
	if err != nil {
		log.Printf("t3: C3 can't tell whether a thread has the conversation that a terminal opened: %v", err)
		if len(lost) == 0 && !errors.Is(err, errT3Slow) { // the threads claim their chats again when it is back, and hear of the terminal then
			return
		}
	}
	var routes []mappings.RouteRef
	if record, isKnown := b.lookupSessionAttachment(agent, id); isKnown && getsChats && record.Recoverable(time.Now(), SessionAttachmentTTL) {
		routes = routeRefsFromSessionAttachment(record)
	}
	isIts := func(chat RouteEntry) bool { // the terminal's, by its own record; a board is its owner's
		return slices.Contains(lost, chat) || !isBoardRoute(chat.Key) && slices.ContainsFunc(routes, func(route mappings.RouteRef) bool { return routeKeyFromRef(route) == chat.Key })
	}
	for _, thread := range req.Threads {
		one := chats[thread][0]
		isLost, isFreed := slices.Contains(lost, one), slices.Contains(answer.Freed, thread)
		orElse, stays := ". Or stop that in T3, then "+b.takeOverWords(one.Key), ", so this chat stays with its thread. To have it in the terminal, "+b.takeOverWords(one.Key)
		if isLost {
			stays = ". The terminal has this chat now, so look in T3 for what its thread still says."
			orElse = ", or stop that in T3" + stays
			if isFreed && b.tombstoneSessionAttachment(one.Stub.sessionFamily(), one.Stub.StableSessionIDValue()) { // as if it had released the chat
				_ = b.SaveMappings()
			}
		}
		var text string
		switch {
		case err != nil:
			text = "⚠️ A conversation was opened in a terminal, and T3 didn't tell in time whether it is the one of this chat. If it is, close it there: two programs at once would split it."
			if isLost {
				text += strings.TrimPrefix(stays, ".")
			}
		case slices.Contains(answer.Busy, thread):
			text = "⚠️ This conversation was opened in a terminal, but in T3 something is at work or waits in it. Close the terminal" + orElse
		case slices.Contains(answer.Unasked, thread):
			text = "T3 isn't running or doesn't answer" + stays
		case slices.Contains(answer.Refused, thread):
			text = "⚠️ This conversation was opened in a terminal, but C3 couldn't end T3's agent in it" + stays
		case !isFreed:
			continue
		case isIts(one):
			text = "This conversation goes on in a terminal, and this chat went with it. /t3 brings it back."
		case isBoardRoute(one.Key):
			text = "This conversation goes on in a terminal, so its thread let go of this board."
		default:
			text = "This conversation goes on in a terminal, so its thread let go of this chat. /t3 connects another."
		}
		if isFreed {
			text += b.boardsWithNobody(slices.DeleteFunc(chats[thread], isIts))
		}
		line := c3types.ReplyArgs{Channel: one.Key.Channel, ChatID: one.Key.ChatID, TopicID: topicPointer(one.Key), Text: text, Markup: c3types.MarkupNone}
		if isBoardRoute(one.Key) { // a reply would stay in the board's log
			line.Notice = c3types.NoticeWarning
		}
		go b.sendNoticeOrLog(line) // the terminal waits
	}
}

// boardNumber puts a thread's boards in order, after its other chats.
func boardNumber(chat RouteKey) int64 {
	if isBoardRoute(chat) {
		return chat.ChatID
	}
	return 0
}

// boardsWithNobody says what became of the boards that a thread let go of. No terminal gets one by itself.
func (b *Broker) boardsWithNobody(chats []RouteEntry) string {
	var names []string
	for _, chat := range chats {
		if isBoardRoute(chat.Key) {
			names = append(names, b.nonTopicRouteName(chat.Key))
		}
	}
	switch len(names) {
	case 0:
		return ""
	case 1:
		return "\nNobody has its board " + names[0] + " now. To give it back, tell an agent: attach to +" + names[0] + "."
	}
	return "\nNobody has its boards now: " + strings.Join(names, ", ") + ". To give one back, tell an agent: attach to +" + names[0] + "."
}

// lostToTerminals are the chats in a thread's record that it doesn't get back because a terminal was faster, as after a
// restart.
func (b *Broker) lostToTerminals(thread *Stub) (lost []RouteEntry) {
	record, isKnown := b.lookupSessionAttachment(thread.sessionFamily(), thread.StableSessionIDValue())
	if !isKnown || !record.Recoverable(time.Now(), SessionAttachmentTTL) {
		return nil
	}
	for _, route := range routeRefsFromSessionAttachment(record) {
		key := routeKeyFromRef(route)
		if holder, isHeld := b.Routes.Holder(key); isHeld && holder.IsAlive() && t3.SharesRecord(holder.sessionFamily()) {
			lost = append(lost, RouteEntry{Key: key, Stub: thread})
		}
	}
	return lost
}

// settleLostChats is for a thread that lost chats to terminals: if one of these has the thread's own conversation, all
// goes as if it had been opened later.
func (b *Broker) settleLostChats(lost []RouteEntry) {
	for _, one := range lost {
		holder, isHeld := b.Routes.Holder(one.Key)
		if !isHeld {
			continue
		}
		for end := time.Now().Add(t3NameLimit); holder.StableSessionIDValue() == "" && holder.IsAlive() && time.Now().Before(end); { // it takes its chat first, then says who it is
			time.Sleep(50 * time.Millisecond)
		}
		if !one.Stub.HasRoute(one.Key) { // else /t3 gave it back meanwhile
			b.takeBackFromT3(holder, true, one)
		}
	}
}

// takeOverWords tell how a terminal gets a chat that a thread keeps. By itself it gets only one that nobody has.
func (b *Broker) takeOverWords(chat RouteKey) string {
	if isBoardRoute(chat) { // nobody takes one from a session that is alive
		return "have its thread detach it, and tell the agent there: attach to +" + b.nonTopicRouteName(chat) + "."
	}
	name := "dm"
	if chat.Channel == "web" {
		name = "web"
	} else if chat.HasTopic {
		topic, _ := b.Mappings().LookupTopicByID(chat.Channel, chat.ChatID, chat.TopicID)
		if topic.Name == "" { // C3 has forgotten it
			return "tell the agent there to attach to this topic by its name. It asks before it takes the chat over."
		}
		name = "“" + topic.Name + "”"
		if first, _ := b.Mappings().LookupTopicInDefaultGroup(chat.Channel, topic.Name); first != topic {
			name += " in the group “" + topic.Group + "”"
		}
	}
	return "tell the agent there: attach to " + name + ". It asks before it takes the chat over."
}

// recoverMissing gives a session that has only some of its recorded chats the others as well, such as a topic that a
// thread kept while the session got its board back. It says whether that changed anything.
func (b *Broker) recoverMissing(stub *Stub) bool {
	record, isKnown := b.lookupSessionAttachment(stub.sessionFamily(), stub.StableSessionIDValue())
	if !isKnown || !record.Recoverable(time.Now(), SessionAttachmentTTL) {
		return false
	}
	var missing []RouteKey
	for _, route := range routeRefsFromSessionAttachment(record) {
		if key := routeKeyFromRef(route); !stub.HasRoute(key) {
			missing = append(missing, key)
		}
	}
	if len(missing) == 0 {
		return false
	}
	b.takeBackFromT3(stub, true)
	had := len(stub.Routes())
	b.reclaimRecordedBoards(stub, record, missing)
	if len(stub.Routes()) == had {
		return false
	}
	b.noteRecovery(stub)
	return true
}
