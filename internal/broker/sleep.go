package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/osutil"
)

const (
	asleepText      = "😴 Asleep. What you write now waits here until you wake it."
	asleepThereText = "😴 Asleep. New messages wait until you send /wake in its Telegram chat."                 // where a tap can't wake it
	asleepAloneText = "😴 Asleep. New messages wait until /t3 connects its thread to a Telegram chat of yours." // it has none any more
	asleepStillText = "😴 It is asleep already."
	onlyT3Text      = "/sleep works for T3 threads only."
	awakeText       = "☀️ It is awake."
	nobodyHereText  = "Nobody is connected here."
	notStoppedText  = "T3 isn't reachable, so nothing was stopped."

	wakeLabel = "☀️ Wake"
	wakeTap   = c3types.CallbackPrefixSleep + "wake" // for whoever has the chat by then, so that a button never gets old
	sleepTap  = c3types.CallbackPrefixSleep + "sleep"
)

// sleepAfter is how long after its last work, or its last waking, a thread falls asleep by itself. What the agent's provider
// keeps of the thread in its cache is usually gone by then.
const sleepAfter = time.Hour

// sleeping are the T3 threads whose messages stay in the queue until somebody wakes them. They are kept in sleep.json,
// by thread and not by chat: what sleeps is the agent, with all its chats.
type sleeping struct {
	mu      sync.Mutex
	path    string
	threads map[string]sleepRecord // nil until the file was read
}

type sleepRecord struct {
	Since   time.Time `json:"since,omitzero"`     // zero: it is awake
	ByClock bool      `json:"by_clock,omitempty"` // it fell asleep by itself, and Since is when its last work ended
	Woken   time.Time `json:"woken,omitzero"`     // the last time
	Hour    time.Time `json:"hour,omitzero"`      // when the hour began: then, or as the first of what waited went in
}

func (r sleepRecord) isAsleep() bool { return !r.Since.IsZero() }

// isOwed says whether nothing of what waited at the waking has gone in yet, as when the adapter was away.
func (r sleepRecord) isOwed() bool { return r.Hour.Before(r.Woken) }

func sleepKey(stub *Stub) string { return stub.sessionFamily() + " " + stub.StableSessionIDValue() }

// loadSleep reads the file once, under mu. A damaged one is put aside, and all are awake.
func (b *Broker) loadSleep() {
	s := &b.sleep
	if s.threads != nil {
		return
	}
	s.threads = map[string]sleepRecord{}
	folder, err := c3dir.State()
	if err != nil {
		log.Printf("sleep: no folder: %v", err)
		return
	}
	s.path = filepath.Join(folder, "sleep.json")
	data, err := os.ReadFile(s.path)
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	threads := map[string]sleepRecord{}
	if err == nil {
		err = json.Unmarshal(data, &threads)
	}
	if err != nil {
		aside := s.path + ".damaged-" + time.Now().Format("20060102-150405")
		err = errors.Join(err, os.Rename(s.path, aside))
		log.Printf("sleep: all threads are awake, as the list can't be read; it is now %s: %v", aside, err)
		return
	}
	maps.Copy(s.threads, threads)
	maps.DeleteFunc(s.threads, func(key string, _ sleepRecord) bool { // C3 has forgotten the session
		family, id, _ := strings.Cut(key, " ")
		_, isKnown := b.Mappings().LookupSessionAttachment(family, id)
		return !isKnown
	})
	if len(s.threads) < len(threads) { // or one that comes back would sleep at the next start
		if err := s.save(); err != nil {
			log.Printf("sleep: the list still has threads that are gone: %v", err)
		}
	}
}

// save writes the file, under mu.
func (s *sleeping) save() error {
	if s.path == "" {
		return errors.New("C3 has no folder for it")
	}
	data, err := json.Marshal(s.threads)
	if err == nil {
		err = os.MkdirAll(filepath.Dir(s.path), 0o700)
	}
	if err == nil {
		err = osutil.WriteFileAtomic(s.path, data, 0o600)
	}
	return err
}

// sleepOf returns what is kept of a session's sleep. Only T3 threads can sleep.
func (b *Broker) sleepOf(stub *Stub) (record sleepRecord) {
	if stub == nil || stub.Thread == "" {
		return record
	}
	b.sleep.mu.Lock()
	defer b.sleep.mu.Unlock()
	b.loadSleep()
	return b.sleep.threads[sleepKey(stub)]
}

func (b *Broker) isAsleep(stub *Stub) bool { return b.sleepOf(stub).isAsleep() }

// changeSleep edits a thread's record, or leaves it as it was when that can't be saved.
func (b *Broker) changeSleep(stub *Stub, edit func(*sleepRecord) (isChanged bool)) (isChanged bool, err error) {
	b.sleep.mu.Lock()
	defer b.sleep.mu.Unlock()
	b.loadSleep()
	key := sleepKey(stub)
	before := b.sleep.threads[key]
	record := before
	if !edit(&record) {
		return false, nil
	}
	b.sleep.threads[key] = record
	if err := b.sleep.save(); err != nil {
		b.sleep.threads[key] = before
		return false, err
	}
	if record.isAsleep() && !before.isAsleep() {
		for _, chat := range stub.Routes() {
			b.HeldNotices.clearEpisode(chat) // the next message that waits gets the line about sleep
		}
	}
	return true, nil
}

// putToSleep keeps from the thread what comes from now on. What was pushed before goes in.
func (b *Broker) putToSleep(stub *Stub) (isNew bool, err error) {
	if b.Queue == nil {
		return false, errors.New("its queue is off")
	}
	return b.changeSleep(stub, func(record *sleepRecord) bool {
		isNew := !record.isAsleep()
		if isNew {
			record.Since = time.Now().Round(0)
		}
		return isNew
	})
}

// isAsleepByNow says whether what comes for a thread now has to wait. There is no timer: this is where one finds that the hour
// is over, and that is kept only if something really waits (isWaiting). So the chat always hears of it.
func (b *Broker) isAsleepByNow(stub *Stub, isWaiting bool) (isAsleep bool) {
	if stub == nil || stub.Thread == "" {
		return false
	}
	hasNoClock := b.Queue == nil || slices.ContainsFunc(stub.Routes(), b.isGuestChat) || !b.isInTelegram(stub) // who can't wake it
	_, err := b.changeSleep(stub, func(record *sleepRecord) bool {
		isDue := !record.isAsleep() && !record.isOwed() && !hasNoClock && !stub.idleSince.IsZero()
		for _, last := range []time.Time{stub.idleSince, stub.pushedAt, record.Hour} {
			isDue = isDue && time.Since(last) >= sleepAfter
		}
		isAsleep = record.isAsleep() || isDue
		if !isDue || !isWaiting {
			return false
		}
		record.Since, record.ByClock = stub.idleSince, true
		return true
	})
	if err != nil {
		log.Printf("sleep: %s stays awake: %v", sleepKey(stub), err)
	}
	return isAsleep && err == nil
}

// notePush counts what goes to a thread as work, as T3 shows its turn only later.
func (b *Broker) notePush(stub *Stub) {
	b.sleep.mu.Lock()
	defer b.sleep.mu.Unlock()
	stub.pushedAt = time.Now().Round(0) // the monotonic clock stands still while the machine sleeps
	if record := b.sleep.threads[sleepKey(stub)]; record.isOwed() {
		record.Hour = stub.pushedAt // not Woken, or the next connect would hear of another waking
		b.sleep.threads[sleepKey(stub)] = record
		if err := b.sleep.save(); err != nil {
			log.Printf("sleep: %v", err) // it stays awake a little longer after a restart of C3
		}
	}
}

// isInTelegram says whether a session has a chat where the owner can wake it. The web chat and boards have no commands, and
// in a guest's private chat only the guest writes.
func (b *Broker) isInTelegram(stub *Stub) bool {
	return slices.ContainsFunc(stub.Routes(), func(chat RouteKey) bool {
		return chat.Channel == "telegram" && (chat.ChatID < 0 || !b.isGuestChat(chat))
	})
}

// noteIdle takes the adapter's word on when the thread's last work ended.
func (b *Broker) noteIdle(stub *Stub, raw []byte) {
	var idle ipc.SessionIdleMsg
	if err := json.Unmarshal(raw, &idle); err != nil {
		return
	}
	b.sleep.mu.Lock()
	defer b.sleep.mu.Unlock()
	stub.idleSince = idle.Since
}

// gated returns the thread that has a chat, with its sleepGate locked. While one waits for that, it can get another connection.
func (b *Broker) gated(chat RouteKey) *Stub {
	for {
		stub, isHeld := b.Routes.Holder(chat)
		if !isHeld || stub.Thread == "" {
			return nil
		}
		stub.sleepGate.Lock()
		if now, _ := b.Routes.Holder(chat); now == stub {
			return stub
		}
		stub.sleepGate.Unlock()
	}
}

// wake lets in what waits for the thread that has a chat, and says how much that is. The thread's adapter hears it, and looks at
// the queue before it hands over any push. So no push may go out between the end of the sleep and this word: it would overtake
// what is older. One that was awake is told too, or its next connect would tell it, and lift a /stop that came in between.
func (b *Broker) wake(chat RouteKey) (int, bool) { return b.wakeKeeping(chat, 0) }

func (b *Broker) wakeKeeping(chat RouteKey, keepMsg int64) (waited int, wasAsleep bool) {
	stub := b.gated(chat)
	if stub == nil {
		return 0, false
	}
	defer stub.sleepGate.Unlock()
	if b.Queue == nil {
		return 0, false
	}
	routes := stub.Routes()
	for _, route := range routes {
		waited += b.pendingArrived(route)
	}
	b.sleep.mu.Lock()
	b.loadSleep()
	key := sleepKey(stub)
	wasAsleep = b.sleep.threads[key].isAsleep()
	record := sleepRecord{Woken: time.Now().Round(0)}
	if waited == 0 {
		record.Hour = record.Woken // the hour runs anew, also for one that was awake
	}
	b.sleep.threads[key] = record
	err := b.sleep.save()
	b.sleep.mu.Unlock()
	b.notices.mu.Lock()
	for _, route := range routes {
		if r := b.notices.routes[route]; r != nil {
			r.sleep, r.sleepGen = sleepRecord{}, r.sleepGen+1
			if id := r.sleepMsg; id != 0 {
				r.sleepMsg = 0
				if route != chat || id != keepMsg {
					go b.removeSleepLine(route, id)
				}
			}
		}
	}
	b.notices.mu.Unlock()
	if err != nil {
		log.Printf("sleep: that %s was woken is forgotten after a restart of C3: %v", key, err)
	}
	if conn, _ := stub.ConnValue().(*ipc.Conn); conn != nil { // without one it looks as it connects
		if err := conn.WriteJSON(ipc.SessionAwakeMsg{Op: ipc.OpSessionAwake, Since: record.Woken}); err != nil {
			log.Printf("sleep: %s wasn't told that it is awake: %v", key, err)
		}
	}
	return waited, wasAsleep
}

// tellToLook has the adapter of a T3 thread that is awake look at its chats' queues. The time is the last waking's, so the
// thread isn't woken anew. False means that it wasn't told: it looks as it wakes, or as it connects again.
func (b *Broker) tellToLook(thread *Stub) bool {
	record := b.sleepOf(thread)
	conn, _ := thread.ConnValue().(*ipc.Conn)
	return !record.isAsleep() && conn != nil && conn.WriteJSON(ipc.SessionAwakeMsg{Op: ipc.OpSessionAwake, Since: record.Woken}) == nil
}

func (b *Broker) removeSleepLine(chat RouteKey, message int64) {
	if err := b.withShower(chat, func(shower channel.WorkShower) error {
		return shower.RemoveWork(chat.ChatID, message)
	}); err != nil {
		log.Printf("sleep: delete line %d in %s: %v", message, routeKeyStr(chat), err)
	}
}

// sleepLine tells a chat that its thread sleeps. A guest chat's goes to the owner's chat, which another session may have.
func (b *Broker) sleepLine(chat RouteKey, record sleepRecord, waiting int) (text string, buttons [][]c3types.Button) {
	if holder, isHeld := b.Routes.Holder(chat); isHeld && !b.isInTelegram(holder) {
		return asleepAloneText, nil
	}
	if chat.Channel != "telegram" || b.isGuestChat(chat) {
		return asleepThereText, nil
	}
	wait := fmt.Sprintf("%d messages wait here", waiting)
	if waiting == 1 {
		wait = "1 message waits here"
	}
	switch {
	case waiting == 0:
		text = asleepText
	case record.ByClock:
		text = fmt.Sprintf("😴 Asleep since its last work %s. %s.", t3Age(time.Since(record.Since)), wait)
	default:
		text = fmt.Sprintf("😴 Asleep. %s until you wake it.", wait)
	}
	return text, [][]c3types.Button{{{Text: wakeLabel, Data: wakeTap}}}
}

// asTap gives a command to its chat's worker as a tap on a line's button comes there. So all of them take effect in the order
// in which they came, and after the messages before them.
func (h *BrokerHost) asTap(in *c3types.Inbound, data string) (isTaken bool) {
	tap := *in
	tap.Kind, tap.Event = c3types.InboundCallback, &c3types.InboundEvent{Callback: &c3types.CallbackEvent{Actor: in.Sender, Data: data}}
	return h.Emit(&tap)
}

// resolveSleepTap does what a tap says, or a command that came as one. The line of a tapped button says what came of it.
func (b *Broker) resolveSleepTap(chat RouteKey, in c3types.Inbound) {
	tap := in.Event.Callback
	switch {
	case !b.Mappings().IsUserAllowed(tap.Actor.UserID):
		log.Printf("sleep: tap by %d in %s refused", tap.Actor.UserID, routeKeyStr(chat))
		b.answerPermCallback(chat, tap.CallbackID, t3AnswerNotOperator, true)
	case tap.Data == sleepTap:
		b.sleepCommand(chat)
	case tap.MessageID == 0:
		b.sayOfSleep(chat, b.wakeWords(chat), nil)
	default:
		text := b.wakeWordsKeeping(chat, tap.MessageID)
		b.answerPermCallback(chat, tap.CallbackID, "", false)
		if _, err := b.editKeyboardMessage(chat, tap.MessageID, text, [][]c3types.Button{}, c3types.MarkupNone); err != nil {
			log.Printf("sleep: line edit: %v", err)
		}
	}
}

func (b *Broker) sleepCommand(chat RouteKey) {
	holder, isHeld := b.Routes.Holder(chat)
	var text string
	var buttons [][]c3types.Button
	switch {
	case !isHeld:
		text = nobodyHereText
	case holder.Thread == "":
		text = onlyT3Text
	default:
		switch isNew, err := b.putToSleep(holder); {
		case err != nil:
			text = "It stays awake, as C3 can't keep your messages back: " + err.Error()
		case !isNew:
			text = asleepStillText
		default:
			text, buttons = b.sleepLine(chat, sleepRecord{}, 0)
		}
	}
	var gen uint64
	var prev int64
	if len(buttons) > 0 {
		b.notices.mu.Lock()
		r := b.routeNoticeLocked(chat)
		gen, prev = r.sleepGen, r.sleepMsg
		b.notices.mu.Unlock()
	}
	if id := b.sayOfSleep(chat, text, buttons); len(buttons) > 0 {
		b.notices.mu.Lock()
		drop := b.routeNoticeLocked(chat).replaceSleepLine(id, gen, prev)
		b.notices.mu.Unlock()
		if drop != 0 {
			go b.removeSleepLine(chat, drop)
		}
	}
}

func (b *Broker) sayOfSleep(chat RouteKey, text string, buttons [][]c3types.Button) int64 {
	id, err := b.sendNotice(c3types.ReplyArgs{Channel: chat.Channel, ChatID: chat.ChatID, TopicID: topicPointer(chat), Text: text, Markup: c3types.MarkupNone, Buttons: buttons, Notice: c3types.NoticeWarning})
	if err != nil {
		log.Printf("notice failed route=%s: %v", routeKeyStr(chat), err)
		return 0
	}
	return id
}

// wakeWords wakes who has the chat now, and says what came of it.
func (b *Broker) wakeWords(chat RouteKey) string { return b.wakeWordsKeeping(chat, 0) }

func (b *Broker) wakeWordsKeeping(chat RouteKey, keepMsg int64) string {
	_, isHeld := b.Routes.Holder(chat)
	waited, wasAsleep := b.wakeKeeping(chat, keepMsg)
	switch {
	case !isHeld:
		return nobodyHereText
	case !wasAsleep:
		return awakeText
	case waited == 0:
		return "☀️ Awake. Nothing was waiting."
	case waited == 1:
		return "☀️ Awake. Giving it your message."
	}
	return fmt.Sprintf("☀️ Awake. Giving it your %d messages.", waited)
}

type sleepCommandKind int

const (
	sleepCommandWait  sleepCommandKind = iota // waits in the queue
	sleepCommandNow                           // passes at once while asleep
	sleepCommandEmpty                         // passes at once only when bare and nothing waits
)

// sleepCommands are the chat commands that can pass while a T3 thread sleeps.
var sleepCommands = map[string]sleepCommandKind{
	"/stop":    sleepCommandNow,
	"/model":   sleepCommandNow,
	"/effort":  sleepCommandNow,
	"/options": sleepCommandNow,
	"/web":     sleepCommandNow,
	"/compact": sleepCommandNow,
	"/new":     sleepCommandEmpty,
	"/clear":   sleepCommandEmpty,
}

func (b *Broker) hasWaiting(stub *Stub) bool {
	if b.Queue == nil {
		return false
	}
	for _, route := range stub.Routes() {
		if b.Queue.StatusFor(queueRouteKey(route)).Pending > 0 {
			return true
		}
	}
	return false
}

// passesAsleep passes a command that works while a T3 thread sleeps straight to its adapter, without waking it.
// When /new or /clear must wait behind earlier messages, it returns isDone=false with a short notice to send once stored.
func (b *Broker) passesAsleep(chat RouteKey, in *c3types.Inbound) (isDone bool, queuedNotice string) {
	if in.IsEvent() {
		return false, ""
	}
	word, rest := commandIn(in.Text)
	name := strings.ToLower(word)
	kind := sleepCommands[name]
	if kind == sleepCommandWait || kind == sleepCommandEmpty && rest != "" || len(in.Attachments) > 0 || in.ForwardOrigin != nil || isBoardFromPageInbound(in) || b.isFromGuest(in) {
		return false, ""
	}
	stub := b.gated(chat) // a waking in another chat comes before it or after it
	if stub == nil {
		return false, ""
	}
	if !b.isAsleepByNow(stub, false) {
		stub.sleepGate.Unlock()
		return false, ""
	}
	if kind == sleepCommandEmpty && b.hasWaiting(stub) {
		stub.sleepGate.Unlock()
		return false, name + " waits in the queue, as earlier messages are for the old session."
	}
	isTold := false
	if conn, _ := stub.ConnValue().(*ipc.Conn); conn != nil {
		isTold = conn.WriteJSON(ipc.InboundMsg{Op: ipc.OpInbound, Inbound: *in}) == nil
	}
	stub.sleepGate.Unlock()
	if !isTold {
		text := fmt.Sprintf("T3 isn't reachable, so %s did nothing.", name)
		if name == "/stop" {
			text = notStoppedText
		}
		b.sayOfSleep(chat, text, nil)
	}
	return true, ""
}
