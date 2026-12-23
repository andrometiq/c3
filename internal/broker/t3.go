package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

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

	cardsMu sync.Mutex
	cards   map[string]*t3Card
}

var (
	t3FirstPause   = time.Second // before the adapter starts again
	t3LongestPause = 5 * time.Minute
	t3ListLimit    = 15 * time.Second
	t3ConnectLimit = time.Minute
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

// t3CardPrefix is the callback_data namespace of /t3's card. The telegram channel mirrors it (t3TapDataPrefix)
// so that resolveT3Card answers the tap.
const t3CardPrefix = "c3:t3:"

const t3CardThreads = 8

// t3Card offers threads for one chat. Its first tap uses it up.
type t3Card struct {
	target    RouteKey // the chat to connect
	about     string   // says so when the card stands elsewhere
	holder    string   // who had the chat when the card was made
	folder    string
	threads   []ipc.T3Thread
	chat      RouteKey // where the card stands
	messageID int64
	expireAt  time.Time
}

const (
	t3AnswerGone        = "⌛ This choice is no longer valid. Send /t3 again."
	t3AnswerNotOperator = "Only an operator can choose this."
)

// t3Command is /t3 in a chat, from an operator: a card with T3's recent threads and "New thread".
func (b *Broker) t3Command(target RouteKey) {
	defer recoverGoroutine("broker.t3Command")
	if err := b.postT3Card(target); err != nil {
		log.Printf("/t3 for %s: %v", routeKeyStr(target), err)
		b.sendNoticeOrLog(c3types.ReplyArgs{Channel: target.Channel, ChatID: target.ChatID, TopicID: topicPointer(target), Text: err.Error(), Markup: c3types.MarkupNone})
	}
}

func (b *Broker) postT3Card(target RouteKey) error {
	if !t3.IsOn() {
		return errors.New("T3 support is off. `c3-broker t3 on`, on the computer, turns it on.")
	}
	if b.t3Attach(target) == nil {
		return errors.New("A T3 thread can be connected to a topic or to the owner's private chat. Send /t3 there.")
	}
	chat, about, ok := b.promptChat(target)
	if !ok {
		return errNoOwner
	}
	folder := b.folderOf(target)
	answer, err := b.askT3(t3ListLimit, ipc.T3Request{Action: ipc.T3Threads, Folder: folder})
	if err != nil {
		return fmt.Errorf("T3's threads can't be shown: %w", err)
	}
	card := &t3Card{target: target, about: about, folder: folder, chat: chat, expireAt: time.Now().Add(PairTTL),
		threads: answer.Threads[:min(len(answer.Threads), t3CardThreads)]}
	id, err := newAutoRequestID()
	if err != nil {
		return err
	}
	text := "Which T3 thread should this chat be connected to?"
	if about != "" {
		text = about + "\n\nWhich T3 thread should it be connected to?"
	}
	var holderName string
	if card.holder, holderName = b.t3Holder(target); card.holder != "" {
		text += "\n\n" + holderName + " has it now and loses it to the thread you pick."
	}
	var buttons [][]c3types.Button
	for i, thread := range card.threads {
		buttons = append(buttons, []c3types.Button{{Text: t3ThreadName(thread), Data: fmt.Sprintf("%s%s:%d", t3CardPrefix, id, i)}})
	}
	if folder != "" {
		buttons = append(buttons, []c3types.Button{{Text: "➕ New thread in " + filepath.Base(folder), Data: t3CardPrefix + id + ":new"}})
	} else if len(buttons) > 0 {
		text += "\n\nC3 knows no folder for this chat, so it can't offer a new thread."
	} else {
		return errors.New("T3 has no threads yet, and C3 knows no folder for this chat to make one in. Make a thread in T3 first.")
	}
	ch, err := b.Channel(chat.Channel)
	if err != nil {
		return err
	}
	// The lock is held over the send, so a fast tap waits for the message's id.
	b.t3.cardsMu.Lock()
	defer b.t3.cardsMu.Unlock()
	card.messageID, err = ch.SendReply(c3types.ReplyArgs{Channel: chat.Channel, ChatID: chat.ChatID, TopicID: topicPointer(chat), Text: text, Markup: c3types.MarkupNone, Buttons: buttons})
	if err != nil {
		return err
	}
	for old, other := range b.t3.cards {
		if other.target == target || time.Now().After(other.expireAt) {
			delete(b.t3.cards, old)
		}
	}
	if b.t3.cards == nil {
		b.t3.cards = map[string]*t3Card{}
	}
	b.t3.cards[id] = card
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
	b.t3.cardsMu.Lock()
	card := b.t3.cards[id]
	if card == nil || time.Now().After(card.expireAt) || card.chat != chat || card.messageID != tap.MessageID {
		b.t3.cardsMu.Unlock()
		b.answerPermCallback(chat, tap.CallbackID, t3AnswerGone, true)
		return
	}
	delete(b.t3.cards, id)
	b.t3.cardsMu.Unlock()
	req, name := ipc.T3Request{Action: ipc.T3New, Folder: card.folder}, "a new thread in "+filepath.Base(card.folder)
	for i, thread := range card.threads {
		if choice == fmt.Sprint(i) {
			req, name = ipc.T3Request{Action: ipc.T3Connect, ThreadID: thread.ID, Folder: card.folder}, "“"+t3ThreadName(thread)+"”"
		}
	}
	b.answerPermCallback(chat, tap.CallbackID, "Connecting…", false)
	go func() {
		defer recoverGoroutine("broker.connectT3")
		b.connectT3(card, req, name)
	}()
}

func (b *Broker) connectT3(card *t3Card, req ipc.T3Request, name string) {
	say := func(text string) {
		if card.about != "" {
			text = card.about + "\n\n" + text
		}
		if _, err := b.editKeyboardMessage(card.chat, card.messageID, text, [][]c3types.Button{}, c3types.MarkupNone); err != nil {
			log.Printf("/t3 card edit: %v", err)
		}
	}
	holder, _ := b.t3Holder(card.target)
	if holder != "" && holder != card.holder {
		say("⌛ Not connected: another session took this chat since. Send /t3 again.")
		return
	}
	say("Connecting to " + name + "…")
	req.Attach = b.t3Attach(card.target)
	b.setT3Taken(card.target, nil)
	answer, err := b.askT3(t3ConnectLimit, req)
	result := strings.TrimSpace("✅ Connected to " + name + ".\n" + answer.Text)
	switch {
	case errors.Is(err, errT3Slow) || errors.Is(err, errT3Left):
		result = "❔ " + name + ": " + err.Error() + ". C3 doesn't know whether it worked; look at the topic or send /t3 again."
	case err != nil:
		result = "❌ Not connected to " + name + ": " + err.Error()
	}
	if err != nil {
		log.Printf("/t3: %s: %v", routeKeyStr(card.target), err)
	}
	if lost := b.takeT3Taken(card.target); lost != nil && t3Identity(lost) != holder {
		result += "\n\nThis chat was taken from " + surfaceLabel(lost.CLI) + ", which got it after your tap."
	}
	say(result)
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

// noteT3Takeover hears from tryClaim that a session took a chat from another.
func (b *Broker) noteT3Takeover(chat RouteKey, by, from *Stub) {
	b.t3.mu.Lock()
	_, isConnecting := b.t3.taken[chat]
	b.t3.mu.Unlock()
	if isConnecting && by.CLI == "t3" && from.IsAlive() {
		b.setT3Taken(chat, from)
	}
}

// t3Attach is the request that claims a chat for a thread, or nil if no session can have that chat. The
// operator saw on the card who loses the chat, so it takes over.
func (b *Broker) t3Attach(target RouteKey) *ipc.AttachReq {
	telegram, isConfigured := b.Mappings().Channels[target.Channel]
	req := &ipc.AttachReq{Op: ipc.OpAttach, Channel: target.Channel, Steal: true}
	switch {
	case target.Channel != "telegram" || !isConfigured:
		return nil
	case target.HasTopic:
		req.TopicID, req.ChatID, req.Group = topicPointer(target), target.ChatID, b.groupName(target.ChatID)
	case target.ChatID == telegram.DMChatID:
		req.Target = "dm"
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

func t3Identity(stub *Stub) string { return fmt.Sprintf("%s %d %s", stub.CLI, stub.PID, stub.CWD) }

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

// t3ThreadName fits a button.
func t3ThreadName(thread ipc.T3Thread) string {
	title := strings.Join(strings.Fields(thread.Title), " ")
	if title == "" {
		title = "Untitled"
	}
	if runes := []rune(title); len(runes) > 40 {
		title = string(runes[:39]) + "…"
	}
	if thread.Folder != "" {
		title += " · " + filepath.Base(thread.Folder)
	}
	return title
}
