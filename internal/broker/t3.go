package broker

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

// t3Adapter is c3-t3-adapter as the broker sees it: the process it keeps running while T3 support is on,
// that process's own connection, and the /t3 cards that wait for a tap.
type t3Adapter struct {
	switching sync.Mutex // one start or stop at a time
	stop      func()     // nil: not started

	mu      sync.Mutex
	state   string
	conn    *ipc.Conn
	waiting map[string]chan ipc.T3Answer
	taken   map[RouteKey]*Stub // who lost a chat that /t3 is connecting now; nil: nobody so far

	calls t3Calls

	cardsMu     sync.Mutex // never held over a call to Telegram
	cards       map[string]*t3Card
	made        int                      // cards so far
	newest      map[RouteKey]int         // the number of a chat's last card, news aside
	queuedLocks map[RouteKey]*sync.Mutex // per-chat serialization for waiting-card Telegram calls; map guarded by cardsMu
	queuedCards map[RouteKey]*t3Card     // open in-memory waiting card per chat; guarded by cardsMu
	queuedGen   map[RouteKey]uint64      // monotonic generation per chat; guarded by cardsMu
	queuedBy    map[RouteKey]string      // thread ID of latest queued-card update per chat; guarded by cardsMu
	queuedStop  bool                     // broker is stopping; no new waiting cards; guarded by cardsMu
	queuedEnds  sync.WaitGroup           // in-flight waiting-card sends and dismissals waited on by stopQueuedCards
}

var (
	t3FirstPause   = time.Second // before the adapter starts again
	t3LongestPause = 5 * time.Minute
	t3ListLimit    = 15 * time.Second
	t3ConnectLimit = time.Minute
	t3ReleaseLimit = 5 * time.Second  // a terminal waits 8 for its chats
	t3NameLimit    = 15 * time.Second // a session that has just started knows its id only after a few
)

const t3FailuresBeforeNotice = 5 // in a row, about half a minute

// RestartT3Adapter ends the adapter, if it runs, and starts it if T3 support is on.
func (b *Broker) RestartT3Adapter() {
	b.t3.switching.Lock()
	defer b.t3.switching.Unlock()
	b.stopT3AdapterLocked()
	if !t3.IsOn() {
		return
	}
	setup, err := t3.LoadSetup()
	if err == nil && setup == nil {
		err = errors.New("its setup is missing; run `c3-broker t3 on` again")
	}
	if err != nil {
		log.Printf("t3: the adapter was not started: %v", err)
		b.setT3State("not started: " + err.Error())
		return
	}
	ctx, cancel := context.WithCancel(b.ctx)
	done := make(chan struct{})
	b.setT3State("starting")
	go func() {
		defer close(done)
		b.keepT3AdapterRunning(ctx, setup.Adapter)
	}()
	b.t3.stop = func() { cancel(); <-done }
}

// StopT3Adapter returns once the adapter has ended.
func (b *Broker) StopT3Adapter() {
	b.t3.switching.Lock()
	defer b.t3.switching.Unlock()
	b.stopT3AdapterLocked()
}

func (b *Broker) stopT3AdapterLocked() {
	if b.t3.stop != nil {
		b.t3.stop()
		b.t3.stop = nil
	}
	b.setT3State("not running, T3 support is off")
}

func (b *Broker) setT3State(state string) {
	b.t3.mu.Lock()
	defer b.t3.mu.Unlock()
	b.t3.state = state
}

func (b *Broker) keepT3AdapterRunning(ctx context.Context, path string) {
	pause, failures := t3FirstPause, 0
	for {
		started := time.Now()
		err := b.runT3Adapter(ctx, path)
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) > t3LongestPause { // it did work
			pause, failures = t3FirstPause, 0
		}
		failures++
		ended := "it ended by itself"
		if err != nil {
			ended = err.Error()
		}
		log.Printf("t3: the adapter stopped: %s; it starts again in %v", ended, pause)
		b.setT3State(fmt.Sprintf("stopped (%s), starts again within %v", ended, pause))
		if failures == t3FailuresBeforeNotice {
			b.tellOwner("⚠️ C3's adapter for T3 keeps stopping (" + ended + "), so T3 threads get no messages from chat; they wait in the queue. C3 keeps trying. `c3-broker t3 status` tells more.")
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(pause):
		}
		pause = min(2*pause, t3LongestPause)
	}
}

func (b *Broker) runT3Adapter(ctx context.Context, path string) error {
	command := exec.CommandContext(ctx, path, "run")
	command.Stdout, command.Stderr = log.Writer(), log.Writer()
	command.Cancel = func() error { return command.Process.Signal(syscall.SIGTERM) }
	command.WaitDelay = 2 * time.Second // then it is killed
	if err := command.Start(); err != nil {
		return err
	}
	b.setT3State(fmt.Sprintf("running, pid %d", command.Process.Pid))
	return command.Wait()
}

// handleT3Adapter serves `c3-broker t3`.
func (b *Broker) handleT3Adapter(conn *ipc.Conn, raw []byte) {
	var req ipc.T3AdapterReq
	if json.Unmarshal(raw, &req) == nil && req.Restart {
		b.RestartT3Adapter()
	}
	b.t3.mu.Lock()
	state := b.t3.state
	b.t3.mu.Unlock()
	_ = conn.WriteJSON(ipc.T3AdapterReply{Op: ipc.OpT3AdapterReply, State: state})
}

// serveT3Adapter reads the adapter's own connection until it ends.
func (b *Broker) serveT3Adapter(conn *ipc.Conn, raw []byte) {
	var hello ipc.T3Hello
	if json.Unmarshal(raw, &hello) != nil {
		return
	}
	if warning := ipc.BrokerProtocolWarning("t3", hello.PID, hello.ProtocolVersion); warning != "" {
		log.Print(warning)
	}
	b.t3.mu.Lock()
	b.t3.conn = conn
	b.t3.mu.Unlock()
	defer func() {
		b.t3.mu.Lock()
		defer b.t3.mu.Unlock()
		if b.t3.conn != conn {
			return
		}
		b.t3.conn = nil
		for id, answer := range b.t3.waiting {
			close(answer)
			delete(b.t3.waiting, id)
		}
	}()
	for {
		raw, err := conn.ReadFrame()
		if err != nil {
			return
		}
		if op, _ := ipc.PeekOp(raw); op == ipc.OpT3News {
			go b.tellT3News(conn, raw)
			continue
		}
		var answer ipc.T3Answer
		if json.Unmarshal(raw, &answer) != nil || answer.Op != ipc.OpT3Answer {
			continue
		}
		b.t3.mu.Lock()
		waiting := b.t3.waiting[answer.ID]
		delete(b.t3.waiting, answer.ID)
		b.t3.mu.Unlock()
		if waiting != nil {
			waiting <- answer // has room for the one answer
		}
	}
}

// After these the adapter may still do, or have done, what it was asked.
var (
	errT3Slow = errors.New("T3 didn't answer in time")
	errT3Left = errors.New("C3's adapter for T3 stopped before it answered")
)

// askT3 sends one request to the adapter and waits for its answer.
func (b *Broker) askT3(limit time.Duration, req ipc.T3Request) (ipc.T3Answer, error) {
	id, err := newAutoRequestID()
	if err != nil {
		return ipc.T3Answer{}, err
	}
	req.Op, req.ID = ipc.OpT3Request, id
	waiting := make(chan ipc.T3Answer, 1)
	b.t3.mu.Lock()
	conn := b.t3.conn
	if conn != nil {
		if b.t3.waiting == nil {
			b.t3.waiting = map[string]chan ipc.T3Answer{}
		}
		b.t3.waiting[id] = waiting
	}
	b.t3.mu.Unlock()
	if conn == nil {
		return ipc.T3Answer{}, errors.New("C3's adapter for T3 isn't running; `c3-broker t3 status` tells more")
	}
	defer func() {
		b.t3.mu.Lock()
		defer b.t3.mu.Unlock()
		delete(b.t3.waiting, id)
	}()
	if err := conn.WriteJSON(req); err != nil {
		return ipc.T3Answer{}, errors.New("C3's adapter for T3 has just stopped")
	}
	select {
	case answer, isOpen := <-waiting:
		if !isOpen {
			return answer, errT3Left
		}
		if answer.Err != "" {
			return answer, errors.New(answer.Err)
		}
		return answer, nil
	case <-time.After(limit):
		return ipc.T3Answer{}, errT3Slow
	}
}

// t3CardPrefix is the callback_data namespace of /t3's card, shared with the
// telegram channel via internal/c3types.
const t3CardPrefix = c3types.CallbackPrefixT3

// What one view of the card shows at most.
const (
	t3CardThreads = 8
	t3CardFolders = 6
)

// t3Card connects one chat to a thread. It first asks whether to start a thread or to go on with one, and
// changes in place. The tap that picks a thread or a folder uses it up.
type t3Card struct {
	// mu is held over what is sent or edited: a fast tap waits for the message's id, and a view can't overwrite
	// what a pick shows.
	mu          sync.Mutex
	id          string
	number      int
	target      RouteKey       // the chat to connect
	about       string         // says so when the card stands elsewhere
	holder      string         // who had the chat when the card was made
	thread      string         // the thread that had it then, if one had
	taken       string         // tells who loses the chat
	folders     []string       // where a new thread can start: the chat's own folder if C3 knows it, else those of T3's projects
	hasMore     bool           // T3 has more projects than the card shows
	threads     []ipc.T3Thread // the recent ones, then the older ones that somebody looked at
	older       string         // from where on T3 has more of those
	archived    []ipc.T3Thread
	found       []ipc.T3Thread    // by /t3 find
	query       string            // with this
	missing     string            // what it couldn't search
	chats       map[string]string // by thread id, how the card names the other chat that has the thread
	sessions    []*t3Session      // the terminal sessions that can go on in T3 here
	recent      *ipc.T3Session    // the one that was used a moment ago, while the card asks about that
	hasArchived bool              // T3 told the archived ones
	isNews      bool              // it is about one thread, and no later card replaces it
	news        string            // and says this
	canSwitch   bool              // C3 knows its owner, who can switch the news on and off here
	isTelling   bool              // and they are on
	canTrust    bool              // the owner can let threads keep full access in this chat
	isTrusted   bool              // and does
	page        *t3Page           // what is known of the thread that has the chat, once somebody looked
	commands    *commandList      // of the thread's agent, on the card for /commands
	steps       *stepList         // of that agent, on the card for looking closer
	queued      *t3QueuedCard     // compact one-tap waiting card for a message queued behind an active turn
	markup      c3types.Markup    // none if empty
	asked       t3Question        // before an act on that thread
	shown       int               // how many views it has had: one that took long to make doesn't replace a later one
	chat        RouteKey          // where the card stands
	messageID   int64
	expireAt    time.Time
}

// The choices that only show another view.
const (
	t3ViewStart   = "start"
	t3ViewThreads = "threads"
	t3ViewFolders = "folders"

	t3NewsOn  = "tell" // these switch as well
	t3NewsOff = "hush"
	t3KeepOn  = "keep"
	t3KeepOff = "ask"
)

// view is the card's text and buttons, or no text for a view that it doesn't have.
func (c *t3Card) view(id, name string, now time.Time) (text string, buttons [][]c3types.Button) {
	add := func(label, choice string) {
		buttons = append(buttons, []c3types.Button{{Text: label, Data: t3CardPrefix + id + ":" + choice}})
	}
	list, from, isList := c.listAt(name)
	thread, inList, at, isThread := c.threadAt(name)
	switch {
	case c.isNews:
		text = c.news
		if chat := c.chats[c.threads[0].ID]; chat != "" {
			text += "\n\nThe thread is now in " + chat + ", and leaves that chat if you connect it here."
		}
		add("Connect it here", "0")
	case name == t3ViewStart:
		text = "Connect this chat to T3 Code."
		if c.about != "" {
			text = "Connect it to T3 Code."
		}
		if c.taken != "" {
			text += "\n\n" + c.taken
		}
		if c.thread != "" {
			add("⚙️ This thread", t3ViewThis)
			add("⌨️ Commands", t3ViewCommands)
			if c.about == "" { // else guests may be in the chat
				add("🔍 Look closer", t3ViewSteps)
				add("📝 What changed", t3ViewChanges)
			}
		}
		if len(c.sessions) == 1 {
			add("⤴ Go on in T3 with this session", t3ViewSession+"0")
		} else if len(c.sessions) > 1 {
			add("⤴ Go on in T3 with a session", t3ViewSessions)
		}
		if len(c.folders) == 1 {
			add("➕ Start a new thread in "+filepath.Base(c.folders[0]), "in0")
		} else if len(c.folders) > 1 {
			add("➕ Start a new thread", t3ViewFolders)
		} else {
			text += "\n\nT3 has no open project, so C3 can't start a new thread. Open one in T3, then send /t3 again."
		}
		if len(c.threads) > 0 || c.older != "" {
			add("💬 Continue a thread", t3ViewThreads)
		} else {
			add("🗄 Archived threads", t3ViewThreads+t3ListArchived+"0")
		}
		if c.isTelling {
			text += "\n\nC3 writes to your private chat when another thread waits for you, fails or hits a limit."
			add("🔕 Stop telling me about other threads", t3NewsOff)
		} else if c.canSwitch {
			add("🔔 Tell me about other threads", t3NewsOn)
		}
		where, topics := "this chat", ""
		if c.target.ChatID < 0 {
			where, topics = "this group", ", in every topic. If a guest writes here, that ends"
		}
		if c.isTrusted {
			text += "\n\nThreads with full access keep it in " + where + topics + "."
			add("🔒 Ask about full access again", t3KeepOff)
		} else if c.canTrust {
			add("🔓 Every thread in "+where+" keeps full access", t3KeepOn)
		}
	case isList && (list != t3ListFound || c.query != ""):
		text = c.listView(list, from, now, add)
	case isThread && thread.State == ipc.T3IsArchived:
		text = "“" + t3ThreadName(thread) + "” is archived."
		add("Bring it back and connect it", t3PickBack+name)
		add("‹ Back", t3ViewThreads+inList+strconv.Itoa(at))
	case name == t3ViewFolders && len(c.folders) > 1:
		text = "In which folder should the new thread start?\n"
		for i, name := range folderNames(c.folders) {
			text += fmt.Sprintf("\n%d. %s", i+1, name)
			add(fmt.Sprintf("%d. %s", i+1, name), fmt.Sprintf("in%d", i))
		}
		if c.hasMore {
			text += "\n\nT3 has more projects. For those, start the thread in T3 and pick it here."
		}
		add("‹ Back", t3ViewStart)
	case name == t3ViewThis && c.page != nil:
		text = c.pageView(add)
	case name == t3ViewMode && c.hasModes():
		text = c.modeView(add)
	case name == t3ViewAsked && c.asked.act != "":
		text = c.asked.text
		add(t3Acts[c.asked.act].anyway, t3PickAnyway)
		add("‹ Back", t3ViewStart)
	case name == t3ViewSessions && len(c.sessions) > 1:
		text = c.sessionsView(now, add)
	case c.sessionAt(name, t3ViewSession) != nil:
		text = c.sessionView(c.sessionAt(name, t3ViewSession), now, add)
	case name == t3ViewRecent && c.recent != nil:
		text = "It was used a minute ago. Is it closed? Two programs at once would split the conversation."
		add("Yes, it is closed", t3PickSure)
		add("‹ Back", t3ViewStart)
	default:
		if text = cmp.Or(c.commandsView(name, add), c.stepsView(name, now, add)); text == "" {
			return "", nil
		}
	}
	if c.about != "" {
		text = c.about + "\n\n" + text
	}
	return text, buttons
}

// folderNames are short names for folders. A group reads them, so a name has only as much of the path as tells it
// from the others.
func folderNames(folders []string) []string {
	var names []string
	for _, folder := range folders {
		name, above := filepath.Base(folder), filepath.Dir(folder)
		isShared := func(other string) bool { return other != folder && strings.HasSuffix(other, "/"+name) }
		for slices.ContainsFunc(folders, isShared) && above != filepath.Dir(above) {
			name, above = filepath.Join(filepath.Base(above), name), filepath.Dir(above)
		}
		names = append(names, name)
	}
	return names
}

// pick is what a choice asks of the adapter, and its name for the operator.
func (c *t3Card) pick(choice string) (req ipc.T3Request, name string, isPick bool) {
	for i, folder := range c.folders {
		if choice == fmt.Sprintf("in%d", i) {
			return ipc.T3Request{Action: ipc.T3New, Folder: folder}, "a new thread in " + filepath.Base(folder), true
		}
	}
	place, isBack := strings.CutPrefix(choice, t3PickBack)
	if thread, _, _, isThread := c.threadAt(place); isThread && isBack == (thread.State == ipc.T3IsArchived) { // else the card asks first
		req = ipc.T3Request{Action: ipc.T3Connect, ThreadID: thread.ID}
		if isBack {
			req.Action = ipc.T3Unarchive
		}
		return req, "“" + t3ThreadName(thread) + "”", true
	}
	if choice == t3PickSure && c.recent != nil {
		return ipc.T3Request{Action: ipc.T3Import, Session: c.recent, IsSure: true}, c.sessionName(c.recent), true
	}
	if session := c.sessionAt(choice, t3PickSession); session != nil {
		return ipc.T3Request{Action: ipc.T3Import, Session: &session.T3Session}, c.sessionName(&session.T3Session), true
	}
	return req, "", false
}

const (
	t3AnswerGone        = "⌛ This choice is no longer valid. Send the command again."
	t3AnswerNotOperator = "Only an operator can choose this."
	t3AnswerNotOwner    = "Only the owner of this C3 can do this."
)

// t3Command is /t3 in a chat, from an operator: a card to start a thread there or to go on with one, with "find" and
// some words the threads that have them, or with "name" and a name after it, that name for the thread that the chat has.
func (b *Broker) t3Command(target RouteKey, rest string) {
	defer recoverGoroutine("broker.t3Command")
	say := func(text string) {
		b.sendNoticeOrLog(c3types.ReplyArgs{Channel: target.Channel, ChatID: target.ChatID, TopicID: topicPointer(target), Text: text, Markup: c3types.MarkupNone})
	}
	var err error
	if words := strings.Fields(rest); len(words) == 0 {
		err = b.postT3Card(target, "")
	} else if strings.EqualFold(words[0], "find") {
		query := strings.Join(words[1:], " ")
		if err = checkT3Query(query); err == nil {
			err = b.postT3Card(target, query)
		}
	} else if strings.EqualFold(words[0], "commands") {
		err = b.postCommands(target, strings.Join(words[1:], " "))
	} else if action := strings.ToLower(words[0]); action == ipc.T3Steps || action == ipc.T3Waiting || action == ipc.T3Changes {
		err = b.postSteps(target, action)
	} else if strings.EqualFold(words[0], "name") || strings.EqualFold(words[0], "rename") {
		name := strings.Join(words[1:], " ")
		if err = b.nameT3Thread(target, name); err == nil {
			say("✅ This chat's thread is now called “" + name + "” in T3.")
		}
	} else {
		err = errors.New("Send /t3 alone to connect a thread, /t3 find and some words to look for one, or /t3 name and a new name to rename the one that this chat has.")
	}
	if err != nil {
		log.Printf("/t3 for %s: %v", routeKeyStr(target), err)
		say(err.Error())
	}
}

const (
	t3LongestName = 100 // characters
	t3NameLength  = 40  // of a folder or a chat in a list, which has to fit in one message
)

func (b *Broker) nameT3Thread(target RouteKey, name string) error {
	switch {
	case !t3.IsOn():
		return errT3Off
	case name == "":
		return errors.New("Put the new name behind it, such as: /t3 name Invoice fixes")
	case utf8.RuneCountInString(name) > t3LongestName:
		return fmt.Errorf("That name is too long. %d characters are the most.", t3LongestName)
	}
	holder, isHeld := b.Routes.Holder(target)
	if !isHeld || holder.CLI != "t3" || !holder.IsAlive() {
		return errors.New("This chat has no T3 thread. Send /t3 to connect one.")
	}
	answer, err := b.askT3(t3ListLimit, ipc.T3Request{Action: ipc.T3Name, ThreadID: holder.Thread, Title: name})
	switch {
	case errors.Is(err, errT3Slow) || errors.Is(err, errT3Left) || answer.IsUnsure:
		return fmt.Errorf("❔ %w. C3 doesn't know whether the thread has the new name; look in T3.", err)
	case err != nil:
		return fmt.Errorf("❌ Not renamed: %w", err)
	}
	return nil
}

var errT3Off = errors.New("T3 support is off. `c3-broker t3 on`, on the computer, turns it on.")

// postT3Card sends the card, which begins with what a query finds if there is one.
func (b *Broker) postT3Card(target RouteKey, query string) error {
	if !t3.IsOn() {
		return errT3Off
	}
	if b.t3Attach(target) == nil {
		return errors.New("A T3 thread can be connected to a topic or to the owner's private chat. Send /t3 there. In a topic of that chat it works once the owner has sent /private.")
	}
	chat, about, ok := b.promptChat(target)
	if !ok {
		return errNoOwner
	}
	folder := b.folderOf(target)
	if info, err := os.Stat(folder); err != nil || !info.IsDir() { // T3 cleans up old worktrees
		folder = ""
	}
	sessions, req := b.sessionsForT3(target), ipc.T3Request{Action: ipc.T3Threads, Folder: folder}
	for _, session := range sessions {
		req.Sessions = append(req.Sessions, session.T3Session)
	}
	answer, err := b.askT3(t3ListLimit, req)
	if err != nil {
		return fmt.Errorf("T3's threads can't be shown: %w", err)
	}
	card := &t3Card{target: target, about: about, chat: chat, expireAt: time.Now().Add(PairTTL), chats: b.t3Chats(target, chat),
		threads: answer.Threads, older: answer.Older, folders: answer.Folders[:min(len(answer.Folders), t3CardFolders)], hasMore: len(answer.Folders) > t3CardFolders}
	if folder != "" {
		card.folders, card.hasMore = []string{folder}, false
	}
	if rows, _ := b.noticeSnapshot(target); len(rows) > 0 && b.offersT3(target) {
		card.taken = "What you wrote waits, and goes in first."
	}
	if answer.CanImport {
		card.sessions = sessions
		for i, thread := range answer.HasEach[:min(len(answer.HasEach), len(sessions))] {
			sessions[i].hasThread, sessions[i].isIn = thread != "", card.chats[thread]
		}
	}
	var holderName string
	if card.holder, holderName = b.t3Holder(target); card.holder != "" {
		card.taken = holderName + " has it now and loses it to the thread you pick."
	}
	for _, held := range b.Routes.Snapshot() {
		if held.Stub.CLI != "t3" || !held.Stub.IsAlive() || held.Key != target {
			continue
		}
		card.thread, card.taken = held.Stub.Thread, "A T3 thread has it now. It stays in T3, but leaves this chat."
		if at := slices.IndexFunc(card.threads, func(thread ipc.T3Thread) bool { return thread.ID == card.thread }); at >= 0 {
			card.taken = "Now it has “" + t3ThreadName(card.threads[at]) + "”. That thread stays in T3, but leaves this chat."
		}
		if about == "" {
			card.taken += "\n\nTo rename it instead, send /t3 name and the new name."
		}
	}
	_, card.canSwitch = b.Mappings().Owner()
	card.isTelling = card.canSwitch && b.Mappings().T3.TellOfOthers
	card.canTrust = b.mayKeepFullAccess(target)
	card.isTrusted = card.canTrust && b.Mappings().IsTrustedChat(target.ChatID)
	first := t3ViewStart
	if query != "" {
		if err := b.findForT3Card(card, query); err != nil {
			return err
		}
		first = t3ViewThreads + t3ListFound + "0"
	}
	return b.showT3Card(card, func(id string) (string, [][]c3types.Button) { return card.view(id, first, time.Now()) })
}

const t3InWeb = "the web chat"

// t3Chats names, by thread, the chats other than target that T3's threads have, for a card that stands in chat. Boards
// don't count: a thread keeps those.
func (b *Broker) t3Chats(target, chat RouteKey) map[string]string {
	chats := map[string]string{}
	for _, held := range b.Routes.Snapshot() {
		if held.Stub.CLI != "t3" || !held.Stub.IsAlive() || held.Key == target || isBoardRoute(held.Key) {
			continue
		}
		if held.Key.Channel == "web" {
			if chats[held.Stub.Thread] == "" { // a topic beside it says more
				chats[held.Stub.Thread] = t3InWeb
			}
			continue
		}
		chats[held.Stub.Thread] = "another chat"
		if (chat.ChatID > 0 || held.Key.ChatID == chat.ChatID) && !b.isHidden(held.Key, chat.ChatID) { // a group doesn't hear of the owner's other chats
			chats[held.Stub.Thread] = "“" + shortened(pingTopicLabel(b, held.Key), t3NameLength) + "”"
		}
	}
	return chats
}

// showT3Card sends a new card. Its buttons work once this is done.
func (b *Broker) showT3Card(card *t3Card, view func(id string) (string, [][]c3types.Button)) error {
	id, err := newAutoRequestID()
	if err != nil {
		return err
	}
	text, buttons := view(id)
	chat := card.chat
	if b.isGuestChat(chat) {
		return errors.New(t3HasGuests)
	}
	ch, err := b.Channel(chat.Channel)
	if err != nil {
		return err
	}
	card.mu.Lock()
	defer card.mu.Unlock()
	b.t3.cardsMu.Lock()
	if b.t3.cards == nil {
		b.t3.cards = map[string]*t3Card{}
	}
	b.t3.made++
	card.id, card.number, b.t3.cards[id] = id, b.t3.made, card
	b.t3.cardsMu.Unlock()
	card.messageID, err = sendPrompt(ch, c3types.ReplyArgs{Channel: chat.Channel, ChatID: chat.ChatID, TopicID: topicPointer(chat), Text: text, Markup: cmp.Or(card.markup, c3types.MarkupNone), Buttons: buttons})
	b.t3.cardsMu.Lock()
	defer b.t3.cardsMu.Unlock()
	if err != nil {
		delete(b.t3.cards, id)
		return err
	}
	if b.t3.newest == nil {
		b.t3.newest = map[RouteKey]int{}
	}
	isMenu := !card.isNews && card.queued == nil
	if isMenu {
		b.t3.newest[card.target] = max(card.number, b.t3.newest[card.target])
	}
	for old, other := range b.t3.cards {
		otherIsMenu := !other.isNews && other.queued == nil
		if other.target == card.target && other.number < card.number && isMenu && otherIsMenu || !other.expireAt.IsZero() && time.Now().After(other.expireAt) {
			delete(b.t3.cards, old)
			if other.steps != nil {
				other.steps.closes.Reset(0)
			}
		}
	}
	return nil
}

// t3CardOf is the card with an id while it is valid.
func (b *Broker) t3CardOf(id string) *t3Card {
	b.t3.cardsMu.Lock()
	defer b.t3.cardsMu.Unlock()
	if card := b.t3.cards[id]; card != nil && (card.expireAt.IsZero() || time.Now().Before(card.expireAt)) {
		return card
	}
	return nil
}

// resolveT3Card answers a tap on /t3's card. It runs on the chat's worker, which connecting needs too, so
// the rest happens beside it.
func (b *Broker) resolveT3Card(chat RouteKey, tap *c3types.CallbackEvent) {
	if !b.Mappings().IsUserAllowed(tap.Actor.UserID) {
		log.Printf("/t3: tap by %d in %s refused", tap.Actor.UserID, routeKeyStr(chat))
		b.answerPermCallback(chat, tap.CallbackID, t3AnswerNotOperator, true)
		return
	}
	id, choice, _ := strings.Cut(strings.TrimPrefix(tap.Data, t3CardPrefix), ":")
	card := b.t3CardOf(id)
	if card != nil {
		card.mu.Lock()
		defer card.mu.Unlock()
	}
	// It may be used up meanwhile, or the chat have guests by now, and those have their cards elsewhere.
	isValid := card != nil && b.t3CardOf(id) == card && card.chat == chat && card.messageID == tap.MessageID
	if isValid {
		where, _, ok := b.promptChat(card.target)
		isValid = ok && where == chat
	}
	if choice == t3PickClose { // what an agent put out leaves the chat, also when the card is over or C3 was restarted since
		b.useUpT3Card(id)
		b.answerPermCallback(chat, tap.CallbackID, "", false)
		b.endT3Card(&t3Card{chat: chat, messageID: tap.MessageID}, stepsClosed)
		return
	}
	if !isValid {
		b.answerPermCallback(chat, tap.CallbackID, t3AnswerGone, true)
		return
	}
	isNewsSwitch, isKeepSwitch, problem := choice == t3NewsOn || choice == t3NewsOff, choice == t3KeepOn || choice == t3KeepOff, ""
	if owner, isKnown := b.Mappings().Owner(); (isNewsSwitch || isKeepSwitch || choice == t3PickFull) && (!isKnown || owner != tap.Actor.UserID) {
		b.answerPermCallback(chat, tap.CallbackID, t3AnswerNotOwner, true)
		return
	}
	if isMode := choice == t3PickFull || t3Acts[choice].mode != ""; isMode && !card.hasModes() || choice == t3PickFull && !b.mayKeepFullAccess(card.target) {
		b.answerPermCallback(chat, tap.CallbackID, t3AnswerGone, true)
		return
	}
	switch {
	case isNewsSwitch:
		b.switchT3News(choice == t3NewsOn)
		card.isTelling, choice = choice == t3NewsOn, t3ViewStart
	case isKeepSwitch && b.mayKeepFullAccess(card.target): // it may have guests since the card was sent
		problem = b.trustChat(card.target.ChatID, choice == t3KeepOn)
		card.isTrusted, choice = choice == t3KeepOn, t3ViewStart
	}
	card.shown++
	question := card.asked // any other choice forgets it, and a late yes then does nothing
	if card.asked = (t3Question{}); choice != t3PickSure {
		card.recent = nil
	}
	if kind, at := card.commandOf(choice); kind != "" || choice == t3ViewCommands && card.commands == nil {
		b.answerPermCallback(chat, tap.CallbackID, "", false)
		go b.tapCommand(card, id, kind, at, card.shown, tap.Actor)
		return
	}
	if kind, at := card.stepOf(choice); kind != "" || (choice == t3ViewSteps || choice == t3ViewChanges) && card.steps == nil {
		b.answerPermCallback(chat, tap.CallbackID, "", false)
		go b.tapStep(card, id, kind, choice, at, card.shown)
		return
	}
	if choice == t3ViewThis && card.thread != "" {
		b.answerPermCallback(chat, tap.CallbackID, "", false)
		go b.showT3Page(card, id, card.shown)
		return
	}
	if list, from, isList := card.listAt(choice); isList && !card.isNews && card.needsT3(list, from) {
		req := ipc.T3Request{Action: ipc.T3Older, Cursor: card.older}
		if list == t3ListArchived {
			req = ipc.T3Request{Action: ipc.T3Archived}
		}
		b.answerPermCallback(chat, tap.CallbackID, "", false)
		go b.showT3List(card, id, card.shown, req, choice)
		return
	}
	if card.queued != nil {
		if choice != t3PickNow && choice != t3PickOut {
			b.answerPermCallback(chat, tap.CallbackID, t3AnswerGone, true)
			return
		}
		if choice == t3PickNow && b.isAsleepByNow(b.threadOf(card), false) {
			b.answerPermCallback(chat, tap.CallbackID, "😴 The thread sleeps. Send /wake first.", true)
			return
		}
		if card.queued.inFlight {
			b.answerPermCallback(chat, tap.CallbackID, "Already working on it…", false)
			return
		}
		card.queued.inFlight = true
		runID := card.queued.runID
		go b.actOnQueued(card, id, choice, runID, tap.CallbackID)
		return
	}
	act, agreed := choice, ""
	if choice == t3PickAnyway {
		act, agreed = question.act, question.asked
	}
	if doing := t3Acts[act]; doing.action != "" && act != t3PickNow && act != t3PickOut && card.thread != "" {
		b.useUpT3Card(id)
		b.answerPermCallback(chat, tap.CallbackID, doing.now, false)
		go b.actOnT3(card, act, agreed, "")
		return
	}
	req, name, isPick := card.pick(choice)
	hasMoved := false // the thread got a chat since the news, which the owner is to know first
	if isPick && card.isNews {
		now := b.t3Chats(card.target, chat)
		hasMoved = now[req.ThreadID] != "" && now[req.ThreadID] != card.chats[req.ThreadID]
		card.chats = now
	}
	if !isPick || hasMoved {
		text, buttons := card.view(id, choice, time.Now())
		if text == "" {
			b.answerPermCallback(chat, tap.CallbackID, t3AnswerGone, true)
			return
		}
		b.answerPermCallback(chat, tap.CallbackID, problem, problem != "")
		b.editT3Card(card, text, buttons)
		return
	}
	if req.Action == ipc.T3Import && b.isInTerminal(*req.Session) {
		b.answerPermCallback(chat, tap.CallbackID, t3AnswerStillOpen, true)
		return
	}
	b.useUpT3Card(id)
	b.answerPermCallback(chat, tap.CallbackID, "Connecting…", false)
	go func() {
		defer recoverGoroutine("broker.connectT3")
		b.connectT3(card, req, name)
	}()
}

func (b *Broker) useUpT3Card(id string) {
	b.t3.cardsMu.Lock()
	defer b.t3.cardsMu.Unlock()
	if card := b.t3.cards[id]; card != nil {
		if card.steps != nil {
			card.steps.closes.Stop()
		}
		if card.queued != nil {
			if b.t3.queuedCards[card.target] == card {
				delete(b.t3.queuedCards, card.target)
			}
		}
	}
	delete(b.t3.cards, id)
}

// endT3Card leaves a last text on a card that was used up.
func (b *Broker) endT3Card(card *t3Card, text string) {
	if card.about != "" {
		text = card.about + "\n\n" + text
	}
	b.editT3Card(card, text, [][]c3types.Button{})
}

func (b *Broker) connectT3(card *t3Card, req ipc.T3Request, name string) {
	say := func(text string) { b.endT3Card(card, text) }
	b.releaseDeadHolder(card.target) // else the takeover would end its record
	holder, _ := b.t3Holder(card.target)
	if holder != "" && holder != card.holder {
		say("⌛ Not connected: another session took this chat since. Send /t3 again.")
		return
	}
	if req.Action == ipc.T3Import && b.isInTerminal(*req.Session) { // opened since the tap
		say("❌ Not connected: this conversation is open in a terminal. Close it there, then send /t3 again.")
		return
	}
	say("Connecting to " + name + "…")
	if req.Action != ipc.T3New && req.Action != ipc.T3Import {
		req.Open = b.inTerminals()
	}
	req.Attach = b.t3Attach(card.target)
	if req.Action == ipc.T3Import && req.Attach != nil && holder == "" { // whoever comes meanwhile may be this very session
		req.Attach.Steal = false
	}
	b.setT3Taken(card.target, nil)
	answer, err := b.askT3(t3ConnectLimit, req)
	result := strings.TrimSpace("✅ Connected to " + name + ".\n" + answer.Text)
	switch {
	case errors.Is(err, errT3Slow) || errors.Is(err, errT3Left) || answer.IsUnsure:
		result = "❔ " + name + ": " + err.Error() + ". C3 doesn't know whether it worked; look at the topic or send /t3 again."
	case err != nil:
		result = "❌ Not connected to " + name + ": " + err.Error()
	}
	if err != nil && req.Action != ipc.T3Unarchive { // that has T3's own words, which are for the chat only
		log.Printf("/t3: %s: %v", routeKeyStr(card.target), err)
	}
	if err == nil && !answer.IsRecent {
		b.wake(card.target) // the card says that what waits here goes in
	}
	lost := b.takeT3Taken(card.target)
	if answer.IsRecent && err == nil {
		b.askAgainT3(card, t3ViewRecent, func() { card.recent = req.Session })
		return
	}
	if lost != nil && t3Identity(lost) != holder {
		result += "\n\nThis chat was taken from " + surfaceLabel(lost.CLI) + ", which got it after your tap."
	}
	if err == nil && req.Action == ipc.T3Import && t3.SharesRecord(req.Session.Agent) && b.isInTerminal(*req.Session) { // opened while it went in
		result += "\n\n⚠️ This conversation is open in a terminal too. Close it there, or the two split it."
	}
	say(result)
}

const t3HasGuests = "This chat has guests by now. Send /t3 again; the card goes to the owner's private chat."

// editT3Card changes what a card shows. T3's answer can come late, and guests don't read it.
func (b *Broker) editT3Card(card *t3Card, text string, buttons [][]c3types.Button) {
	if b.isGuestChat(card.chat) {
		text, buttons = t3HasGuests, [][]c3types.Button{}
	}
	text = shortened(text, 4000) // T3's own words can be too long for one message
	if _, err := b.editKeyboardMessage(card.chat, card.messageID, text, buttons, cmp.Or(card.markup, c3types.MarkupNone)); err != nil {
		log.Printf("/t3 card edit: %v", err)
	}
}

func (b *Broker) setT3Taken(chat RouteKey, from *Stub) {
	b.t3.mu.Lock()
	defer b.t3.mu.Unlock()
	if b.t3.taken == nil {
		b.t3.taken = map[RouteKey]*Stub{}
	}
	b.t3.taken[chat] = from
}

// takeT3Taken ends the watch that setT3Taken began.
func (b *Broker) takeT3Taken(chat RouteKey) *Stub {
	b.t3.mu.Lock()
	defer b.t3.mu.Unlock()
	from := b.t3.taken[chat]
	delete(b.t3.taken, chat)
	return from
}

func (b *Broker) isConnectingT3(chat RouteKey) bool {
	b.t3.mu.Lock()
	defer b.t3.mu.Unlock()
	_, isConnecting := b.t3.taken[chat]
	return isConnecting
}

// noteT3Takeover hears from tryClaim that a session took a chat from another.
func (b *Broker) noteT3Takeover(chat RouteKey, by, from *Stub) {
	if b.isConnectingT3(chat) && by.CLI == "t3" && from.IsAlive() {
		b.setT3Taken(chat, from)
	}
}

// t3Attach is the request that claims a chat for a thread, or nil if no session can have that chat. The
// operator saw on the card who loses the chat, so it takes over.
func (b *Broker) t3Attach(target RouteKey) *ipc.AttachReq {
	telegram, isConfigured := b.Mappings().Channels[target.Channel]
	req := &ipc.AttachReq{Op: ipc.OpAttach, Channel: target.Channel, Steal: true}
	switch {
	case target.Channel != "telegram" || !isConfigured || b.isStrangersTopic(target):
		return nil
	case target.HasTopic:
		req.TopicID, req.ChatID, req.Group = topicPointer(target), target.ChatID, b.groupName(target.ChatID)
	case target.ChatID == telegram.DMChatID:
		req.Target, req.ChatID = "dm", target.ChatID // a topic can have that name
	default:
		return nil
	}
	return req
}

// t3Holder is the session that has a chat now, as a value to compare and as a name.
func (b *Broker) t3Holder(key RouteKey) (identity, name string) {
	stub, isHeld := b.Routes.Holder(key)
	if !isHeld || !stub.IsAlive() {
		return "", ""
	}
	return t3Identity(stub), surfaceLabel(stub.CLI)
}

func t3Identity(stub *Stub) string { return stub.identity().String() }

// folderOf is the folder of the session that has a topic, else of the last one that had it, or "".
func (b *Broker) folderOf(key RouteKey) (folder string) {
	if stub, isHeld := b.Routes.Holder(key); isHeld && stub.CWD != "" {
		return stub.CWD
	}
	var latest time.Time
	for cwd, mapping := range b.Mappings().Mappings {
		if MakeRouteKey(mapping.Channel, mapping.ChatID, &mapping.TopicID) == key && (folder == "" || mapping.LastAttachedAt.After(latest)) {
			folder, latest = cwd, mapping.LastAttachedAt
		}
	}
	return folder
}

// t3Title is a thread's title on one line, cut to a number of characters as Telegram counts them.
func t3Title(thread ipc.T3Thread, most int) string {
	title := strings.Join(strings.Fields(thread.Title), " ")
	switch title {
	case "", "New thread", "New conversation": // T3's names for one without a name; here they read as an offer
		title = "Unnamed thread"
	}
	return shortened(title, most)
}

func shortened(text string, most int) string {
	if utf16Len(text) <= most {
		return text
	}
	runes := []rune(text)
	runes = runes[:min(len(runes), most)]
	for utf16Len(string(runes)) >= most {
		runes = runes[:len(runes)-1]
	}
	return string(runes) + "…"
}

// t3Age tells how long ago a thread was used.
func t3Age(age time.Duration) string {
	switch {
	case age < time.Minute:
		return "just now"
	case age < time.Hour:
		return fmt.Sprintf("%d min ago", int(age.Minutes()))
	case age < 24*time.Hour:
		return fmt.Sprintf("%d h ago", int(age.Hours()))
	case age < 48*time.Hour:
		return "1 day ago"
	}
	return fmt.Sprintf("%d days ago", int(age.Hours())/24)
}

func t3ThreadName(thread ipc.T3Thread) string {
	title := t3Title(thread, 40)
	if thread.Folder != "" {
		title += " · " + shortened(filepath.Base(thread.Folder), t3NameLength)
	}
	return title
}
