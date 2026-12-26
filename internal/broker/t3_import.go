package broker

import (
	"errors"
	"log"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// t3Agents are the agents whose terminal sessions T3 can go on with.
var t3Agents = []string{"claude", "codex"}

// t3Session is the terminal session that a chat has, or had last.
type t3Session struct {
	ipc.T3Session
	cameAt    time.Time // when it was connected last; zero: it is here now
	boards    []string
	hasThread bool   // one goes on with it already
	isIn      string // how the card names the other chat that this thread has; empty: none
}

const (
	t3AnswerStillOpen = "It is still open in a terminal. Close it there, then tap again."

	t3ViewSession = "session"
	t3ViewRecent  = "recent"
	t3PickSession = "closed" // the operator says that the terminal is closed
	t3PickSure    = "sure"   // and once more, for a session that was used a moment ago
)

// sessionForT3 is the terminal session that could go on in T3 in this chat, or nil. Only the broker's own records count.
func (b *Broker) sessionForT3(chat RouteKey) *t3Session {
	b.releaseDeadHolder(chat) // else the thread would take the chat from it, and that ends its record
	if holder, isHeld := b.Routes.Holder(chat); isHeld {
		agent, id := holder.sessionFamily(), holder.StableSessionIDValue()
		if !slices.Contains(t3Agents, agent) || id == "" {
			return nil
		}
		record, _ := b.Mappings().LookupSessionAttachment(agent, id)
		return &t3Session{T3Session: ipc.T3Session{Agent: agent, ID: id, Folder: holder.CWD}, boards: b.openBoardsOf(routeRefsFromSessionAttachment(record))}
	}
	var last *t3Session
	for _, agent := range t3Agents {
		for id, record := range b.Mappings().SessionAttachmentsByCLI[agent] {
			routes := routeRefsFromSessionAttachment(record)
			hasChat := slices.ContainsFunc(routes, func(route mappings.RouteRef) bool { return routeKeyFromRef(route) == chat })
			if hasChat && record.Recoverable(time.Now(), SessionAttachmentTTL) && (last == nil || record.LastAttachedAt.After(last.cameAt)) {
				last = &t3Session{T3Session: ipc.T3Session{Agent: agent, ID: id, Folder: record.CWD}, cameAt: record.LastAttachedAt, boards: b.openBoardsOf(routes)}
			}
		}
	}
	return last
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

// inTerminals are the sessions that terminals have open now, in whatever chat or in none. Two programs in one
// conversation would split it.
func (b *Broker) inTerminals() (open []ipc.T3Session) {
	stubs := b.Stubs.Snapshot()
	for _, held := range b.Routes.Snapshot() { // one that is reconnecting has only its chat
		stubs = append(stubs, held.Stub)
	}
	for _, stub := range stubs {
		session := ipc.T3Session{Agent: stub.sessionFamily(), ID: stub.StableSessionIDValue()}
		if slices.Contains(t3Agents, session.Agent) && session.ID != "" && stub.IsAlive() && !slices.Contains(open, session) {
			open = append(open, session)
		}
	}
	return open
}

func (b *Broker) isInTerminal(session ipc.T3Session) bool {
	return slices.Contains(b.inTerminals(), ipc.T3Session{Agent: session.Agent, ID: session.ID})
}

func (c *t3Card) sessionName() string {
	name := "this chat's "
	if c.target.HasTopic {
		name = "this topic's "
	}
	if c.about != "" {
		name = strings.Replace(name, "this", "that", 1)
	}
	return name + surfaceLabel(c.session.Agent) + " session"
}

// sessionView is the page about the terminal session.
func (c *t3Card) sessionView(now time.Time, add func(label, choice string)) string {
	last, here := "here now", "here"
	if at := c.session.cameAt; !at.IsZero() { // C3 doesn't note when it left
		last = "connected " + at.Local().Format("15:04")
		if at.Local().YearDay() != now.Local().YearDay() || now.Sub(at) > 24*time.Hour {
			last = "connected " + at.Local().Format("2 Jan 15:04")
		}
	}
	if c.about != "" {
		last, here = strings.Replace(last, "here", "there", 1), "there"
	}
	text := "Go on in T3 with " + c.sessionName() + "?\n\n" + filepath.Base(c.session.Folder) + " · " + last + "\nIt keeps its whole memory."
	if !c.session.hasThread {
		text += " In T3 it works on Auto, whatever it had in the terminal."
	}
	text += " What waits " + here + " goes in. T3's window won't show the old messages."
	if c.session.isIn != "" {
		text += "\nIt goes on in T3 already, in " + c.session.isIn + ". Its thread leaves that chat and moves " + here + "."
	}
	if len(c.session.boards) > 0 {
		text += "\nIts boards stay with the old session for now: " + strings.Join(c.session.boards, ", ") + "."
	}
	add("It is closed, go on", t3PickSession)
	add("‹ Back", t3ViewStart)
	return text + "\n\nClose it in the terminal first."
}

// askAgainT3 gives a card that was used up back, with one more question, unless a newer one took its place. A late tap on
// a button that it had before is no answer, so it gets a new id.
func (b *Broker) askAgainT3(card *t3Card) {
	id, err := newAutoRequestID()
	if err != nil {
		log.Printf("/t3: %v", err)
		return
	}
	card.mu.Lock()
	defer card.mu.Unlock()
	card.wasRecent, card.expireAt = true, time.Now().Add(PairTTL)
	text, buttons := card.view(id, t3ViewRecent, time.Now())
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
// doesn't do it, the thread keeps its chat, which hears why. lost is a thread whose chat the terminal has already.
func (b *Broker) takeBackFromT3(terminal *Stub, getsChats bool, lost ...RouteEntry) {
	agent, id := terminal.sessionFamily(), terminal.StableSessionIDValue()
	if !slices.Contains(t3Agents, agent) || id == "" {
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
	for _, one := range held {
		req.Threads = append(req.Threads, one.Stub.Thread)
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
	for _, one := range held {
		isLost := slices.Contains(lost, one)
		orElse, stays := ". Or stop that in T3, then "+b.takeOverWords(one.Key), ", so this chat stays with its thread. To have it in the terminal, "+b.takeOverWords(one.Key)
		if isLost {
			stays = ". The terminal has this chat now, so look in T3 for what its thread still says."
			orElse = ", or stop that in T3" + stays
			if slices.Contains(answer.Freed, one.Stub.Thread) && b.tombstoneSessionAttachment(one.Stub.sessionFamily(), one.Stub.StableSessionIDValue()) { // as if it had released the chat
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
		case slices.Contains(answer.Busy, one.Stub.Thread):
			text = "⚠️ This conversation was opened in a terminal, but in T3 something is at work or waits in it. Close the terminal" + orElse
		case slices.Contains(answer.Unasked, one.Stub.Thread):
			text = "T3 isn't running or doesn't answer" + stays
		case slices.Contains(answer.Refused, one.Stub.Thread):
			text = "⚠️ This conversation was opened in a terminal, but C3 couldn't end T3's agent in it" + stays
		case !slices.Contains(answer.Freed, one.Stub.Thread):
			continue
		case slices.ContainsFunc(routes, func(route mappings.RouteRef) bool { return routeKeyFromRef(route) == one.Key }):
			text = "This conversation goes on in a terminal, and this chat went with it. /t3 brings it back."
		default:
			text = "This conversation goes on in a terminal, so its thread let go of this chat. /t3 connects another."
		}
		go b.sendNoticeOrLog(c3types.ReplyArgs{Channel: one.Key.Channel, ChatID: one.Key.ChatID, TopicID: topicPointer(one.Key), Text: text, Markup: c3types.MarkupNone}) // the terminal waits
	}
}

// settleLostChat is for a thread that doesn't get its chat back because a terminal was faster, as after a restart: if
// that has the thread's own conversation, all goes as if it had been opened later.
func (b *Broker) settleLostChat(thread *Stub) {
	record, isKnown := b.lookupSessionAttachment(thread.sessionFamily(), thread.StableSessionIDValue())
	if !isKnown || !record.Recoverable(time.Now(), SessionAttachmentTTL) {
		return
	}
	for _, route := range routeRefsFromSessionAttachment(record) {
		key := routeKeyFromRef(route)
		if holder, isHeld := b.Routes.Holder(key); isHeld && holder.IsAlive() && slices.Contains(t3Agents, holder.sessionFamily()) {
			for end := time.Now().Add(t3NameLimit); holder.StableSessionIDValue() == "" && holder.IsAlive() && time.Now().Before(end); { // it takes its chat first, then says who it is
				time.Sleep(50 * time.Millisecond)
			}
			if thread.HasRoute(key) { // /t3 gave it back meanwhile
				return
			}
			b.takeBackFromT3(holder, true, RouteEntry{Key: key, Stub: thread})
		}
	}
}

// takeOverWords tell how a terminal gets a chat that a thread keeps. By itself it gets only one that nobody has.
func (b *Broker) takeOverWords(chat RouteKey) string {
	name := "dm"
	if chat.HasTopic {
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
