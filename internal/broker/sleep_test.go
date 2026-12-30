package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// sleepRig is a topic with a T3 thread. The messages are numbered, and the thread's agent notes what it gets.
type sleepRig struct {
	*testing.T
	b     *Broker
	ch    *fakeChannel
	next  int64
	agent *sleepAgent
	ended time.Time // the agent's last work, as its adapter tells

	stored sync.Map      // the messages that C3 has kept, by their ids
	words  chan struct{} // a voice note has its words once this is closed
}

// sleepAgent is a session behind a stand-in for T3's adapter, which works as the real one does: once the broker has said
// which chat it has, it looks at the queue before it hands over any push. It gives a row once, and takes what it gave.
type sleepAgent struct {
	peer  *ipc.Conn
	ended chan struct{}
	t3    sync.Mutex // held while T3 is slow

	mu     sync.Mutex
	got    []int
	pushed []string
	asks   []ipc.AskResultMsg
	woken  time.Time       // as the last answer to a claim said
	since  time.Time       // as the last word to look said
	hasRow map[string]bool // also after a restart
	frames []string
}

func newSleepRig(t *testing.T) *sleepRig {
	t.Helper()
	rig := &sleepRig{T: t, agent: &sleepAgent{hasRow: map[string]bool{}}}
	rig.b, rig.ch = t3Broker(t)
	rig.b.mutateMappings(func(mf *mappings.MappingsFile) {
		telegram := mf.Channels["telegram"]
		telegram.DebounceMS = 5
		mf.Channels["telegram"] = telegram
	})
	rig.listens()
	rig.connect()
	rig.attach(rig.agent)
	return rig
}

func (rig *sleepRig) connect() {
	rig.agent.run(connectThread(rig.T, rig.b, "one"))
}

// listens notes what C3 keeps. The words of a voice note take a while, and are its file's name.
func (rig *sleepRig) listens() {
	for _, name := range []string{"telegram", "web"} {
		rig.b.SetPersistedCallback(name, func(in *c3types.Inbound) { rig.stored.Store(in.MessageID, true) })
	}
	rig.b.Plugins.OnVoiceReceived(func(_ context.Context, voice c3types.VoicePayload) (string, error) {
		if rig.words != nil {
			<-rig.words
		}
		time.Sleep(time.Duration(rand.Intn(40)) * time.Millisecond)
		return voice.FileID, nil
	})
}

func (rig *sleepRig) hasStored() bool {
	for id := range rig.next {
		if _, isStored := rig.stored.Load(id + 1); !isStored {
			return false
		}
	}
	return true
}

func (rig *sleepRig) attach(agent *sleepAgent) {
	rig.Helper()
	rig.asks(agent, ipc.AttachReq{Op: ipc.OpAttach, Name: "c3", Steal: true})
}

func (rig *sleepRig) asks(agent *sleepAgent, chat ipc.AttachReq) {
	rig.Helper()
	before := agent.count("chat")
	if err := agent.peer.WriteJSON(chat); err != nil {
		rig.Fatal(err)
	}
	waitUntil(rig.T, "the attach", func() bool { return agent.count("chat") > before })
}

// addsWeb gives the thread the web chat too, and returns it.
func (rig *sleepRig) addsWeb() (web *fakeChannel) {
	rig.Helper()
	web = &fakeChannel{}
	registerTestChannel(rig.b, &webFakeChannel{fakeChannel: web, link: "https://device.example/auth#test-token"})
	rig.b.mutateMappings(func(mf *mappings.MappingsFile) {
		telegram := mf.Channels["telegram"]
		telegram.MasterUserID = guestTestOwner
		mf.Channels["telegram"], mf.Channels["web"] = telegram, mappings.ChannelConfig{DebounceMS: 5}
	})
	rig.asks(rig.agent, ipc.AttachReq{Op: ipc.OpAttach, Expr: "+web"})
	if chats := rig.holder().Routes(); !slices.Contains(chats, sleepTestWeb) {
		rig.Fatalf("the thread has %v", chats)
	}
	return web
}

var sleepTestWeb = RouteKey{Channel: "web", ChatID: guestTestOwner}

func (rig *sleepRig) writesInWeb(n int) {
	for range n {
		rig.next++
		in := messageFrom(guestTestOwner, guestTestOwner, rig.next, fmt.Sprintf("§%d", rig.next))
		in.Channel = "web"
		NewBrokerHost(rig.b, "web").Emit(in)
	}
}

// isThrough says whether the thread has all that was written, in both chats.
func (rig *sleepRig) isThrough() bool {
	return rig.hasStored() && len(queuedRows(rig.T, rig.b, t3TestTopic))+len(queuedRows(rig.T, rig.b, sleepTestWeb)) == 0
}

// recover is what the thread's next connection asks for.
func (rig *sleepRig) recover() {
	rig.Helper()
	rig.connect()
	if err := rig.agent.peer.WriteJSON(ipc.SessionIdleMsg{Op: ipc.OpSessionIdle, Since: rig.ended}); err != nil {
		rig.Fatal(err)
	}
	if err := rig.agent.peer.WriteJSON(ipc.RecoverSessionReq{Op: ipc.OpRecoverSession, StableSessionID: "one", CWD: "/work"}); err != nil {
		rig.Fatal(err)
	}
	waitUntil(rig.T, "the topic", func() bool {
		holder, _ := rig.b.Routes.Holder(t3TestTopic)
		return holder != nil && holder.Thread == "one"
	})
}

// restartAdapter returns once the new one has looked at the queue.
func (rig *sleepRig) restartAdapter() {
	rig.Helper()
	_ = rig.agent.peer.Close()
	<-rig.agent.ended
	before := rig.agent.count("look")
	rig.recover()
	waitUntil(rig.T, "the look", func() bool { return rig.agent.count("look") > before })
}

func (rig *sleepRig) restart() {
	rig.Helper()
	rig.restartBroker()
	rig.recover()
}

func (rig *sleepRig) restartBroker() {
	rig.Helper()
	waitUntil(rig.T, "the last message", func() bool { return rig.hasStored() }) // Telegram would send it again
	rig.b.Shutdown()
	_ = rig.agent.peer.Close()
	<-rig.agent.ended
	rig.b = restartBoardBroker(rig.T, rig.b, false)
	rig.listens()
	rig.b.Voice.RecoverPending()
}

var sleepMark = regexp.MustCompile(`§(\d+)`)

func (a *sleepAgent) give(text string, rows ...string) {
	a.t3.Lock()
	defer a.t3.Unlock()
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(rows) > 0 && !slices.ContainsFunc(rows, func(row string) bool { return !a.hasRow[row] }) {
		return
	}
	for _, row := range rows {
		a.hasRow[row] = true
	}
	for _, found := range sleepMark.FindAllStringSubmatch(text, -1) {
		number, _ := strconv.Atoi(found[1])
		a.got = append(a.got, number)
	}
}

func (a *sleepAgent) run(peer *ipc.Conn) {
	frames, ended := make(chan []byte, 10_000), make(chan struct{})
	a.peer, a.ended = peer, ended
	go func() {
		defer close(frames)
		for {
			raw, err := peer.ReadFrame()
			if err != nil {
				return
			}
			kind := ""
			switch op, _ := ipc.PeekOp(raw); op {
			case ipc.OpInbound:
				if kind = "push"; strings.Contains(string(raw), " was taken by ") {
					kind = "lost"
				} else {
					var push ipc.InboundMsg
					if json.Unmarshal(raw, &push) == nil {
						a.mu.Lock()
						a.pushed = append(a.pushed, push.Inbound.Text)
						a.mu.Unlock()
					}
				}
			case ipc.OpAskResult:
				kind = "ask_result"
				var answer ipc.AskResultMsg
				if json.Unmarshal(raw, &answer) == nil {
					a.mu.Lock()
					a.asks = append(a.asks, answer)
					a.mu.Unlock()
				}
			case ipc.OpRecoverSessionResult, ipc.OpAttached:
				kind = "chat"
				var answer ipc.RecoverSessionResp
				_ = json.Unmarshal(raw, &answer)
				a.mu.Lock()
				a.woken = answer.AwakeSince
				a.mu.Unlock()
			case ipc.OpSessionAwake:
				kind = "awake"
				var awake ipc.SessionAwakeMsg
				_ = json.Unmarshal(raw, &awake)
				a.mu.Lock()
				a.since = awake.Since
				a.mu.Unlock()
			case ipc.OpPermissionVerdict:
				kind = "verdict"
			case ipc.OpFetchQueueResult:
				kind = "look"
			}
			a.mu.Lock()
			a.frames = append(a.frames, kind)
			a.mu.Unlock()
			frames <- raw
		}
	}()
	go func() {
		defer close(ended)
		a.work(peer, frames)
	}()
}

func (a *sleepAgent) work(peer *ipc.Conn, frames <-chan []byte) {
	var pushes []ipc.InboundMsg
	var looked *ipc.FetchQueueResp
	var chats []ipc.RouteRef
	isBehind := false
	next := func() bool {
		raw, isOpen := <-frames
		switch op, _ := ipc.PeekOp(raw); op {
		case ipc.OpInbound:
			var push ipc.InboundMsg
			_ = json.Unmarshal(raw, &push)
			if push.Inbound.Kind == c3types.InboundSystem { // another session has the chat
				isLost := func(channel string, chatID int64, topic *int64) bool {
					return ipc.RouteID(channel, chatID, topic) == push.Inbound.Event.System.Route
				}
				chats = slices.DeleteFunc(chats, func(chat ipc.RouteRef) bool { return isLost(chat.Channel, chat.ChatID, chat.TopicID) })
				pushes = slices.DeleteFunc(pushes, func(push ipc.InboundMsg) bool {
					return isLost(push.Inbound.Channel, push.Inbound.ChatID, push.Inbound.TopicID)
				})
			} else {
				pushes = append(pushes, push)
			}
		case ipc.OpRecoverSessionResult, ipc.OpAttached:
			var answer ipc.RecoverSessionResp
			_ = json.Unmarshal(raw, &answer)
			isBehind, chats = true, answer.Routes
		case ipc.OpSessionAwake:
			isBehind = true
		case ipc.OpFetchQueueResult:
			looked = &ipc.FetchQueueResp{}
			_ = json.Unmarshal(raw, looked)
		}
		return isOpen
	}
	for next() {
		for len(chats) > 0 && (isBehind || len(pushes) > 0) {
			if isBehind {
				isBehind = false
				isEnding := false
				for _, chat := range slices.Clone(chats) {
					looked = nil
					_ = peer.WriteJSON(ipc.FetchQueueReq{Op: ipc.OpFetchQueue, ID: "look", Channel: ipc.RouteID(chat.Channel, chat.ChatID, chat.TopicID), All: true, Identities: true})
					for looked == nil {
						if !next() {
							return
						}
					}
					isEnding = isEnding || looked.Err != "" && slices.Contains(chats, chat)
					var taken []ipc.FetchReceiptMember
					for i, in := range looked.Messages {
						if !strings.Contains(in.Text, ": transcription in progress") { // C3 pushes the words
							a.give(in.Text, looked.Members[i].RecordID)
							taken = append(taken, looked.Members[i])
						}
					}
					_ = peer.WriteJSON(ipc.FetchTakeMsg{Op: ipc.OpFetchTake, Members: taken})
				}
				if isEnding { // C3 is, or another session took the chat; nothing goes in before a look
					isBehind = true
					break
				}
				continue
			}
			push := pushes[0]
			pushes = pushes[1:]
			if in := push.Inbound; !slices.ContainsFunc(chats, func(chat ipc.RouteRef) bool {
				return ipc.RouteID(chat.Channel, chat.ChatID, chat.TopicID) == ipc.RouteID(in.Channel, in.ChatID, in.TopicID)
			}) {
				continue // it is still in the queue of a chat that this session is only getting
			}
			if row := eventMessage(&push.Inbound); row != nil {
				push.Inbound = *row
			}
			a.give(push.Inbound.Text, push.RecordIDs...)
			_ = peer.WriteJSON(ipc.InboundDeliveredMsg{Op: ipc.OpInboundDelivered, UpdateID: push.Inbound.MessageID, OK: true, Count: push.Covered, DeliveryToken: push.DeliveryToken})
		}
	}
}

func (a *sleepAgent) has() []int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.got)
}

func (a *sleepAgent) pushedTexts() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.pushed)
}

func (a *sleepAgent) askResults() []ipc.AskResultMsg {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.asks)
}

func (a *sleepAgent) kinds() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(a.frames), func(kind string) bool { return kind == "" })
}

func (a *sleepAgent) count(kind string) (n int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, frame := range a.frames {
		if frame == kind {
			n++
		}
	}
	return n
}

func (rig *sleepRig) in(text string) *c3types.Inbound {
	in := messageFrom(guestTestGroup, guestTestOwner, rig.next, text)
	in.TopicID = topicPointer(t3TestTopic)
	return in
}

// says writes as Telegram's poll does.
func (rig *sleepRig) says(text string) {
	host := NewBrokerHost(rig.b, "telegram")
	if _, isCommand := host.HandleCommand(rig.in(text)); !isCommand {
		host.Emit(rig.in(text))
	}
}

func (rig *sleepRig) writes(n int) {
	for range n {
		rig.next++
		rig.says(fmt.Sprintf("§%d", rig.next))
	}
}

func (rig *sleepRig) speaks() {
	rig.next++
	voice := rig.in("")
	voice.Attachments = []c3types.Attachment{{Kind: "voice", FileID: fmt.Sprintf("§%d", rig.next)}}
	NewBrokerHost(rig.b, "telegram").Emit(voice)
}

func (rig *sleepRig) taps(data string, userID int64) {
	in := rig.in("")
	in.Kind, in.Sender.UserID = c3types.InboundCallback, userID
	in.Event = &c3types.InboundEvent{Callback: &c3types.CallbackEvent{CallbackID: "cb", MessageID: 900, Data: data, Actor: in.Sender}}
	NewBrokerHost(rig.b, "telegram").Emit(in)
}

func (rig *sleepRig) holder() *Stub {
	rig.Helper()
	holder, isHeld := rig.b.Routes.Holder(t3TestTopic)
	if !isHeld {
		rig.Fatal("nobody has the topic")
	}
	return holder
}

// ends has the thread's adapter tell when its last work ended. That was after the last push.
func (rig *sleepRig) ends(ended time.Time) {
	rig.Helper()
	rig.catchesUp() // with the last take
	rig.ended = ended
	if err := rig.agent.peer.WriteJSON(ipc.SessionIdleMsg{Op: ipc.OpSessionIdle, Since: ended}); err != nil {
		rig.Fatal(err)
	}
	holder := rig.holder()
	waitUntil(rig.T, "the report", func() bool {
		rig.b.sleep.mu.Lock()
		defer rig.b.sleep.mu.Unlock()
		holder.pushedAt = time.Time{}
		return holder.idleSince.Equal(ended)
	})
}

// wokenAgo sets the last waking back.
func (rig *sleepRig) wokenAgo(age time.Duration) {
	rig.Helper()
	if _, err := rig.b.changeSleep(rig.holder(), func(record *sleepRecord) bool {
		woken := time.Now().Add(-age)
		if !record.isOwed() {
			record.Hour = woken
		}
		record.Woken = woken
		return true
	}); err != nil {
		rig.Fatal(err)
	}
}

func (rig *sleepRig) sleeps() {
	rig.Helper()
	rig.says("/sleep")
	if rig.catchesUp(); !rig.b.isAsleep(rig.holder()) {
		rig.Fatal("it is awake after /sleep")
	}
}

// catchesUp waits until each chat's worker is through with all that it was given.
func (rig *sleepRig) catchesUp() {
	rig.Helper()
	for _, chat := range rig.holder().Routes() {
		if _, err := rig.b.noticeSnapshot(chat); err != nil {
			rig.Fatal(err)
		}
	}
}

func (rig *sleepRig) wakes() {
	rig.Helper()
	rig.says("/wake")
	waitUntil(rig.T, "the waking", func() bool { return !rig.b.isAsleep(rig.holder()) })
}

func (rig *sleepRig) waits(n int) {
	rig.Helper()
	waitUntil(rig.T, fmt.Sprintf("%d messages in the queue", n), func() bool { return len(queuedRows(rig.T, rig.b, t3TestTopic)) == n })
}

// expect waits for the last of n messages, and wants them all, in order and once.
func (rig *sleepRig) expect(n int) {
	rig.Helper()
	var wants []int
	for i := range n {
		wants = append(wants, i+1)
	}
	waitUntil(rig.T, "the messages", func() bool { return len(rig.agent.has()) >= n })
	rig.waits(0)
	rig.catchesUp()
	if got := rig.agent.has(); !slices.Equal(got, wants) {
		rig.Fatalf("the agent has %v, want 1 to %d", got, n)
	}
}

// expectAsleep gives a push that shouldn't be the time to arrive.
func (rig *sleepRig) expectAsleep(wants ...int) {
	rig.Helper()
	time.Sleep(50 * time.Millisecond)
	if got := rig.agent.has(); !slices.Equal(got, wants) {
		rig.Fatalf("asleep, the agent has %v, want %v", got, wants)
	}
}

func (rig *sleepRig) hears(text string) (sent c3types.ReplyArgs) {
	rig.Helper()
	waitUntil(rig.T, "“"+text+"”", func() bool {
		replies := rig.ch.sendRepliesSnapshot()
		i := slices.IndexFunc(replies, func(reply c3types.ReplyArgs) bool { return reply.Text == text })
		if i >= 0 {
			sent = replies[i]
		}
		return i >= 0
	})
	return sent
}

func TestASleepingThreadGetsNothing(t *testing.T) {
	rig := newSleepRig(t)
	rig.words = make(chan struct{})
	rig.speaks()
	rig.waits(1)
	rig.b.HeldNotices.reserveHeld(t3TestTopic) // the chat has had a line about messages that wait
	rig.sleeps()
	if line := rig.hears(asleepText); len(line.Buttons) != 1 || line.Buttons[0][0].Data != wakeTap {
		t.Errorf("the line has the buttons %v", line.Buttons)
	}
	close(rig.words)
	waitUntil(t, "the words", func() bool { return strings.HasSuffix(queuedRows(t, rig.b, t3TestTopic)[0].Text, "§1") })
	rig.writes(2)
	rig.waits(3)
	rig.taps("§4", guestTestOwner)
	rig.waits(4)
	reaction := rig.in("")
	reaction.Kind = c3types.InboundReaction
	reaction.Event = &c3types.InboundEvent{Reaction: &c3types.ReactionEvent{MessageID: 900, Added: []string{"§5"}, Actor: reaction.Sender}}
	NewBrokerHost(rig.b, "telegram").Emit(reaction)
	rig.waits(5)
	stored := make(chan error, 1)
	rig.next = 6
	upload := rig.in("§6")
	upload.Attachments = []c3types.Attachment{{Kind: "document", FileID: "up-1"}}
	rig.b.Workers.Submit(t3TestTopic, Job{Kind: JobUpload, Upload: &UploadJob{Inbound: upload, ResultCh: stored}})
	if err := <-stored; err != nil {
		t.Fatal(err)
	}
	rig.writes(1)
	rig.waits(7)
	rig.expectAsleep()
	if n, _ := rig.b.backlogSummary(t3TestTopic); n != 0 {
		t.Errorf("an attach tells of %d messages", n)
	}
	if notes := drawNotes(rig.b.statusCardFor(t3TestTopic)); !strings.Contains(notes, "😴 Asleep since ") {
		t.Errorf("/status doesn't say that it sleeps: %s", notes)
	}
	rig.wakes()
	rig.expect(7)
	rig.hears("☀️ Awake. Giving it your 7 messages.")
	lines := 0
	for _, reply := range rig.ch.sendRepliesSnapshot() {
		if strings.HasPrefix(reply.Text, "😴 Asleep.") {
			lines++
		} else if strings.HasPrefix(reply.Text, "📨 Held") {
			t.Errorf("the chat got “%s”", reply.Text)
		}
	}
	if lines < 2 { // the answer, and at least one with a count
		t.Errorf("the chat was told %d times that it sleeps", lines)
	}
}

func TestSleepAnswers(t *testing.T) {
	rig := newSleepRig(t)
	rig.says("/wake")
	rig.hears(awakeText)
	rig.sleeps()
	rig.says("/sleep")
	rig.hears(asleepStillText)
	rig.wakes()
	rig.hears("☀️ Awake. Nothing was waiting.")
	if _, err := new(Broker).putToSleep(rig.holder()); err == nil {
		t.Error("it sleeps without a queue")
	}

	other := &sleepAgent{hasRow: map[string]bool{}}
	rig.sleeps()
	rig.steal(other)
	rig.says("/sleep")
	rig.hears(onlyT3Text)
	rig.writes(1)
	waitUntil(t, "the message at the other session", func() bool { return slices.Equal(other.has(), []int{1}) })
	rig.b.Routes.Release(t3TestTopic, rig.holder().ConnID)
	rig.says("/sleep")
	rig.hears(nobodyHereText)
}

// steal gives the topic to a session in a terminal.
func (rig *sleepRig) steal(other *sleepAgent) {
	rig.Helper()
	peer, _ := peerPair(rig.T, rig.b)
	helloAck(rig.T, peer, "/work/claude")
	other.run(peer)
	before := rig.agent.count("lost")
	rig.attach(other)
	waitUntil(rig.T, "the loss of the chat", func() bool { return rig.agent.count("lost") > before })
}

func TestAFetchWhileAsleepStopsAtTheLastPush(t *testing.T) {
	rig := newSleepRig(t)
	rig.agent.t3.Lock()
	rig.writes(1)
	waitUntil(t, "the push", func() bool { return rig.agent.count("push") == 1 })
	rig.sleeps()
	rig.writes(1)
	rig.waits(2)
	if shown := lookOverIPC(t, rig.b, rig.holder()); len(shown.Messages) != 1 || shown.Messages[0].Text != "§1" || shown.Remaining != 0 {
		t.Errorf("with a push on its way it sees %+v", shown)
	}
	rig.agent.t3.Unlock()
	rig.waits(1)
	if shown := lookOverIPC(t, rig.b, rig.holder()); len(shown.Messages) != 0 {
		t.Errorf("it sees %+v", shown)
	}
	rig.expectAsleep(1)
	rig.wakes()
	rig.expect(2)
}

func TestWakeSignalsBeforeAnyPush(t *testing.T) {
	rig := newSleepRig(t)
	for range 30 {
		rig.sleeps()
		rig.writes(2)
		rig.waits(2)
		rig.agent.mu.Lock()
		rig.agent.frames = nil
		rig.agent.mu.Unlock()
		rig.says("/wake")
		rig.writes(1)
		rig.expect(int(rig.next))
		frames := slices.DeleteFunc(rig.agent.kinds(), func(kind string) bool { return kind == "look" }) // one can be from before
		if len(frames) == 0 || frames[0] != "awake" {
			t.Fatalf("the adapter got %q", frames)
		}
	}
}

func TestSleepOutlastsARestart(t *testing.T) {
	rig := newSleepRig(t)
	rig.sleeps()
	rig.writes(1)
	rig.waits(1)
	rig.restart()
	rig.writes(1)
	rig.waits(2)
	rig.expectAsleep()
	rig.wakes()
	rig.expect(2)

	path := filepath.Join(os.Getenv("XDG_STATE_HOME"), "c3", "sleep.json")
	put := func(text string) {
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	put(`{"t3#thread one":{"since":"2026-05-01T10:00:00Z"},"t3#thread gone":{"since":"2026-05-01T10:00:00Z"}}`)
	rig.restart()
	if !rig.b.isAsleep(rig.holder()) || len(rig.b.sleep.threads) != 1 {
		t.Errorf("a session that C3 has forgotten is kept: %v", rig.b.sleep.threads)
	}
	if kept, _ := os.ReadFile(path); strings.Contains(string(kept), "gone") {
		t.Errorf("the file still has it: %s", kept)
	}
	put(`{"t3#thread one`)
	rig.restart()
	rig.writes(1)
	rig.expect(3)
	if aside, _ := filepath.Glob(path + ".damaged-*"); len(aside) != 1 {
		t.Errorf("the damaged list is not put aside: %q", aside)
	}
}

const (
	threeHours      = "😴 Asleep since its last work 3 h ago. 1 message waits here."
	threeHoursTwo   = "😴 Asleep since its last work 3 h ago. 2 messages wait here."
	threeHoursThree = "😴 Asleep since its last work 3 h ago. 3 messages wait here."
	asleepOne       = "😴 Asleep. 1 message waits here until you wake it."
)

func (rig *sleepRig) lines(text string) (n int) {
	for _, reply := range rig.ch.sendRepliesSnapshot() {
		if reply.Text == text {
			n++
		}
	}
	return n
}

func TestAnIdleThreadFallsAsleepAtTheNextMessage(t *testing.T) {
	rig := newSleepRig(t)
	rig.ends(time.Now().Add(-59 * time.Minute))
	rig.writes(1)
	rig.expect(1)
	rig.ends(time.Now().Add(-3 * time.Hour))
	if rig.expectAsleep(1); rig.b.isAsleep(rig.holder()) || rig.lines(threeHours) > 0 {
		t.Fatal("it isn't quiet")
	}
	rig.next++
	rig.taps("§2", guestTestOwner)
	rig.writes(1)
	rig.waits(2)
	if line := rig.hears(threeHoursTwo); len(line.Buttons) != 1 || line.Buttons[0][0].Data != wakeTap {
		t.Errorf("the line has the buttons %v", line.Buttons)
	}
	rig.writes(1)
	rig.waits(3)
	rig.hears(threeHoursThree)
	rig.restartAdapter()
	rig.expectAsleep(1)
	if n := rig.lines(threeHoursThree); n != 1 {
		t.Errorf("the chat was told %d times", n)
	}
	rig.taps(wakeTap, guestTestOwner)
	rig.expect(4)
}

// Its adapter was away as the message came, and the chat has had a line about that.
func TestAnIdleThreadFallsAsleepAtItsLook(t *testing.T) {
	rig := newSleepRig(t)
	second := MakeRouteKey("telegram", guestTestOwner, nil)
	claimConfirmed(t, rig.b, rig.holder(), second)
	rig.ends(time.Now().Add(-3 * time.Hour))
	rig.wokenAgo(0)
	_ = rig.agent.peer.Close()
	<-rig.agent.ended
	waitUntil(t, "the end of the connection", func() bool { return rig.holder().ConnValue() == nil })
	rig.writes(1)
	rig.next = 2
	NewBrokerHost(rig.b, "telegram").Emit(messageFrom(guestTestOwner, guestTestOwner, 2, "§2"))
	waitUntil(t, "both lines", func() bool { return rig.lines(heldReplyText("telegram", 1)) == 2 })
	rig.wokenAgo(2 * time.Hour)
	rig.recover()
	waitUntil(t, "both lines about sleep", func() bool { return rig.lines(threeHours) == 2 })
	rig.expectAsleep()
	if n := rig.lines(threeHours); n != 2 {
		t.Errorf("the chats were told %d times", n)
	}
	rig.wakes()
	rig.expect(2)
}

func TestWakingHoldsForAnHour(t *testing.T) {
	rig := newSleepRig(t)
	rig.ends(time.Now().Add(-3 * time.Hour))
	rig.says("/wake")
	rig.hears(awakeText)
	waitUntil(t, "the word to the adapter", func() bool { return rig.agent.count("awake") == 1 }) // its next connect would lift a later /stop
	rig.writes(1)
	rig.expect(1)
	rig.restart()
	rig.writes(1)
	rig.expect(2)
	rig.agent.mu.Lock()
	if woken := rig.b.sleepOf(rig.holder()).Woken; time.Since(woken) > time.Minute || !rig.agent.woken.Equal(woken) {
		t.Errorf("woken at %v, the adapter hears %v after a restart", woken, rig.agent.woken)
	}
	rig.agent.mu.Unlock()
	rig.ends(rig.ended)
	rig.wokenAgo(61 * time.Minute)
	rig.writes(1)
	rig.hears(threeHours)
	rig.expectAsleep(1, 2)
}

func TestTheClockLeavesGuestsAlone(t *testing.T) {
	rig := newSleepRig(t)
	guests := MakeRouteKey("telegram", guestTestAsha, nil)
	claimConfirmed(t, rig.b, rig.holder(), guests)
	rig.ends(time.Now().Add(-3 * time.Hour))
	rig.writes(1)
	rig.expect(1)
}

// Neither a look at an empty queue nor a /stop keeps anything back. So nobody hears of a sleep, and there is none.
func TestItSleepsOnlyWhenSomethingWaits(t *testing.T) {
	rig := newSleepRig(t)
	rig.wokenAgo(3 * time.Hour)
	rig.writes(1)
	rig.expect(1) // nobody has said when its work ended
	rig.ends(time.Now().Add(-3 * time.Hour))
	rig.says("/stop")
	waitUntil(t, "the /stop", func() bool { return rig.agent.count("push") == 2 })
	rig.restartAdapter()
	rig.ends(time.Time{}) // the owner works in T3's window
	rig.writes(1)
	rig.expect(2)
}

func TestWhatItGotCountsAsWork(t *testing.T) {
	const rest = 300 * time.Millisecond // of the hour
	rig := newSleepRig(t)
	rig.agent.t3.Lock() // T3 isn't there yet, so nobody knows of the hours before
	rig.writes(1)
	waitUntil(t, "the push", func() bool { return rig.agent.count("push") == 1 })
	rig.ends(time.Now().Add(-3 * time.Hour))
	if shown := lookOverIPC(t, rig.b, rig.holder()); len(shown.Messages) != 1 {
		t.Errorf("it sees %+v", shown)
	}
	rig.agent.t3.Unlock()
	rig.expect(1)
	if rig.b.isAsleep(rig.holder()) {
		t.Fatal("it sleeps over a message that goes in")
	}
	rig.writes(1)
	rig.expect(2) // the push before was an old one, but it went in only now

	rig.ends(time.Now().Add(rest - sleepAfter))
	rig.writes(1)
	rig.expect(3)
	time.Sleep(rest)
	rig.writes(1)
	rig.expect(4) // before T3 shows the turn of the one before

	_ = rig.agent.peer.Close()
	<-rig.agent.ended
	waitUntil(t, "the end of the connection", func() bool { return rig.holder().ConnValue() == nil })
	rig.writes(1)
	rig.hears(heldReplyText("telegram", 1))
	rig.ended = time.Now().Add(rest - sleepAfter)
	rig.recover()
	rig.expect(5)
	time.Sleep(rest)
	rig.writes(1)
	rig.expect(6)
}

// The owner wakes it while T3 is closed, and opens T3 in the morning.
func TestAWakingHoldsUntilTheQueueWasTaken(t *testing.T) {
	rig := newSleepRig(t)
	rig.sleeps()
	rig.writes(2)
	rig.waits(2)
	_ = rig.agent.peer.Close()
	<-rig.agent.ended
	waitUntil(t, "the end of the connection", func() bool { return rig.holder().ConnValue() == nil })
	rig.wakes()
	rig.hears("☀️ Awake. Giving it your 2 messages.")
	rig.wokenAgo(2 * time.Hour)
	rig.ended = time.Now().Add(-3 * time.Hour)
	rig.recover()
	rig.expect(2)
	rig.restartAdapter() // the hour began as it got them, also for one that comes back before it has the other chats'
	rig.writes(1)
	rig.expect(3)
	rig.ends(rig.ended)
	rig.wokenAgo(2 * time.Hour)
	rig.writes(1)
	rig.hears(threeHours)
	rig.expectAsleep(1, 2, 3)
}

// The web chat has no commands, so what waits there comes with the waking in the topic.
func TestAllChatsOfAThreadSleep(t *testing.T) {
	rig := newSleepRig(t)
	web := rig.addsWeb()
	hears := func(text string) {
		t.Helper()
		waitUntil(t, "“"+text+"” in the web chat", func() bool {
			return slices.ContainsFunc(web.sendRepliesSnapshot(), func(reply c3types.ReplyArgs) bool { return reply.Text == text && reply.Buttons == nil })
		})
	}
	rig.sleeps()
	rig.writes(1)
	rig.writesInWeb(2)
	hears(asleepThereText)
	stop := messageFrom(guestTestOwner, guestTestOwner, 900, "/stop")
	stop.Channel = "web"
	NewBrokerHost(rig.b, "web").Emit(stop)
	waitUntil(t, "the /stop", func() bool { return rig.agent.count("push") == 1 })
	rig.expectAsleep()
	rig.wakes()
	rig.hears("☀️ Awake. Giving it your 3 messages.")
	waitUntil(t, "all three", func() bool { return len(rig.agent.has()) == 3 && rig.isThrough() })

	rig.ends(time.Now().Add(-3 * time.Hour))
	rig.wokenAgo(2 * time.Hour)
	rig.writesInWeb(1) // it finds that the hour is over, for the topic too
	waitUntil(t, "the sleep", func() bool { return rig.b.isAsleep(rig.holder()) })
	rig.writes(1)
	rig.hears(threeHours)
	if got := rig.agent.has(); len(got) != 3 {
		t.Fatalf("asleep, the agent has %v", got)
	}

	thread, other := rig.holder(), &sleepAgent{hasRow: map[string]bool{}}
	rig.steal(other)
	rig.writesInWeb(1)
	hears(asleepAloneText) // nobody could wake it from its chats, so it has no clock either
	rig.b.sleep.mu.Lock()
	clear(rig.b.sleep.threads)
	rig.b.sleep.mu.Unlock()
	if rig.b.isAsleepByNow(thread, true) {
		t.Error("it falls asleep where nobody can wake it")
	}

	for chat, wants := range map[RouteKey]string{MakeRouteKey("telegram", guestTestAsha, nil): asleepAloneText, MakeRouteKey("telegram", -200, nil): asleepThereText} {
		rig.b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(-200) }) // the owner can write in that one
		claimConfirmed(t, rig.b, thread, chat)
		if text, buttons := rig.b.sleepLine(chat, sleepRecord{}, 0); text != wants || buttons != nil {
			t.Errorf("in %v the line is %q with %v", chat, text, buttons)
		}
		rig.b.Routes.Release(chat, thread.ConnID)
		thread.RemoveRoute(chat)
	}
}

// Before the thread's adapter is there, C3 can only say that it holds a message.
func TestAMessageBeforeTheAdapterGetsTheLineToo(t *testing.T) {
	for _, line := range []string{threeHours, asleepOne} {
		rig := newSleepRig(t)
		if line == asleepOne {
			rig.sleeps()
			rig.hears(asleepText)
		}
		rig.ends(time.Now().Add(-3 * time.Hour))
		before := rig.lines(line)
		rig.restartBroker()
		rig.writes(1)
		rig.hears(heldReplyText("telegram", 1))
		rig.recover()
		waitUntil(t, line, func() bool { return rig.lines(line) == before+1 })
		rig.restartAdapter()
		if rig.expectAsleep(); rig.lines(line) != before+1 {
			t.Errorf("the chat was told again: %s", line)
		}
		rig.wakes()
		rig.expect(1)
	}
}

// heldReadbacks is a channel that shows a voice note's words, and with them how much is held. It takes its time for that.
type heldReadbacks struct {
	*fakeChannel
	held chan int
}

func (c heldReadbacks) SendReadback(c3types.ReadbackArgs) (int64, error) { return 1, nil }

func (c heldReadbacks) SendReadbackWithHeld(_ c3types.ReadbackArgs, held int) (int64, error) {
	c.held <- held
	return 1, nil
}

func TestAVoiceNoteGetsTheLineToo(t *testing.T) {
	for _, line := range []string{threeHours, asleepOne} {
		rig := newSleepRig(t)
		channel := heldReadbacks{rig.ch, make(chan int)}
		registerTestChannel(rig.b, channel)
		if rig.ends(time.Now().Add(-3 * time.Hour)); line == asleepOne {
			rig.sleeps()
			rig.hears(asleepText)
		}
		before := rig.lines(line)
		rig.speaks()
		waitUntil(t, "the sleep", func() bool { return rig.b.isAsleep(rig.holder()) })
		rig.waits(1)
		rig.catchesUp()
		if held := <-channel.held; held > 0 {
			t.Errorf("with its words the chat hears that %d are held", held)
		}
		waitUntil(t, line, func() bool { return rig.lines(line) == before+1 })
	}
}

// The thread gets another connection while somebody wakes it, and that has looked at the queue already.
func TestAWakeReachesTheNewConnection(t *testing.T) {
	rig := newSleepRig(t)
	rig.sleeps()
	rig.writes(2)
	waitUntil(t, "both messages", func() bool { return rig.b.pendingArrived(t3TestTopic) == 2 })
	rig.catchesUp()
	old := rig.holder()
	old.sleepGate.Lock()
	woken := make(chan string)
	go func() { woken <- rig.b.wakeWords(t3TestTopic) }()
	time.Sleep(20 * time.Millisecond)
	rig.restartAdapter()
	old.sleepGate.Unlock()
	if text := <-woken; text != "☀️ Awake. Giving it your 2 messages." {
		t.Errorf("the chat hears “%s”", text)
	}
	rig.writes(1)
	rig.expect(3)
}

func TestCommandsComeInTheirTurn(t *testing.T) {
	rig := newSleepRig(t)
	rig.b.mutateMappings(func(mf *mappings.MappingsFile) {
		telegram := mf.Channels["telegram"]
		telegram.DebounceMS = 5_000
		mf.Channels["telegram"] = telegram
	})
	rig.writes(1)
	rig.sleeps()
	rig.expect(1)
	rig.writes(1)
	rig.says("/wake")
	rig.hears("☀️ Awake. Giving it your message.")
	rig.expect(2)

	rig.sleeps()
	rig.writes(1)
	before := len(rig.agent.kinds())
	rig.says("/stop")
	rig.says("/wake")
	rig.expect(3)
	if kinds := rig.agent.kinds()[before:]; len(kinds) < 2 || kinds[0] != "push" || kinds[1] != "awake" {
		t.Errorf("after a /stop and a /wake the adapter got %q", kinds)
	}

	for _, command := range []string{"/sleep", "/wake", "/stop"} {
		in := rig.in(command)
		in.ForwardOrigin = &c3types.ForwardOrigin{Name: "somebody"}
		if _, isCommand := NewBrokerHost(rig.b, "telegram").HandleCommand(in); isCommand {
			t.Errorf("a forwarded %s counts", command)
		}
	}
}

func TestASleepingThreadHasNoOtherWayToItsMessages(t *testing.T) {
	rig := newSleepRig(t)
	rig.sleeps()
	rig.writes(1)
	rig.waits(1)
	for _, ack := range []bool{true, false} {
		result := make(chan FetchResult, 1)
		rig.b.Workers.Submit(t3TestTopic, Job{Kind: JobFetch, Fetch: &FetchJob{All: true, Ack: ack, Owner: rig.holder(), ResultCh: result}})
		if got := <-result; got.Err != nil || len(got.Messages)+got.Remaining > 0 {
			t.Errorf("a plain fetch gives %+v", got)
		}
	}
	topic := int64(999)
	source := MakeRouteKey("telegram", guestTestGroup, &topic)
	if err := rig.b.Queue.Append(queueRouteKey(source), messageFrom(guestTestGroup, guestTestOwner, 50, "§2")); err != nil {
		t.Fatal(err)
	}
	if res, err := rig.b.Drain(DrainSpec{Source: source, Target: t3TestTopic, SourceName: "other", TargetName: "c3"}); err != nil || res.NudgeSent || !res.NoticeSent {
		t.Errorf("a drain told the thread: %+v %v", res, err)
	}
	if got, want := rig.drainNotices(), []string{"↩︎ 1 drained in from «other» — 2 total queued. The T3 thread here gets them once you wake it."}; !slices.Equal(got, want) {
		t.Errorf("the topic reads %q, want %q", got, want)
	}
	rig.expectAsleep()
	rig.wakes()
	rig.expect(2)

	rig.sleeps()
	rig.b.Queue = nil
	rig.b.wake(t3TestTopic)
}

// The adapter of a T3 thread leaves out the notice that other agents read, so only a word to look brings it what was drained.
func TestAThreadGetsWhatIsDrainedIntoItsTopicAtOnce(t *testing.T) {
	rig := newSleepRig(t)
	rig.wakes() // the adapter knows this time, and the drain must not tell of another
	waitUntil(t, "the first waking", func() bool { return rig.agent.count("awake") == 1 })
	woken := rig.b.sleepOf(rig.holder())
	frames := len(rig.agent.kinds())

	topic := int64(999)
	source := MakeRouteKey("telegram", guestTestGroup, &topic)
	for i := range int64(2) {
		if err := rig.b.Queue.Append(queueRouteKey(source), messageFrom(guestTestGroup, guestTestOwner, 50+i, fmt.Sprintf("§%d", i+1))); err != nil {
			t.Fatal(err)
		}
	}
	res, err := rig.b.Drain(DrainSpec{Source: source, Target: t3TestTopic, SourceName: "other", TargetName: "c3"})
	if err != nil || !res.NudgeSent || res.NoticeSent {
		t.Errorf("the drain: %+v %v", res, err)
	}
	rig.expect(2)
	if got := rig.agent.kinds()[frames:]; !slices.Equal(got, []string{"awake", "look"}) {
		t.Errorf("the adapter got %q, want one word to look and the look", got)
	}
	rig.agent.mu.Lock()
	since := rig.agent.since
	rig.agent.mu.Unlock()
	if !since.Equal(woken.Woken) || since.IsZero() { // another time would count as another waking
		t.Errorf("the adapter hears that the thread is awake since %v, want %v", since, woken.Woken)
	}
	for _, sent := range rig.ch.sendRepliesSnapshot() {
		if strings.Contains(sent.Text, "fetch_queue") {
			t.Errorf("the topic reads %q", sent.Text)
		}
	}
	if now := rig.b.sleepOf(rig.holder()); now != woken {
		t.Errorf("the drain changed the thread's sleep from %+v to %+v", woken, now)
	}
}

// drainNotices are the lines on drains in the topics.
func (rig *sleepRig) drainNotices() (notices []string) {
	for _, sent := range rig.ch.sendRepliesSnapshot() {
		if strings.Contains(sent.Text, "drained in from") {
			notices = append(notices, sent.Text)
		}
	}
	return notices
}

// A broker that is about to restart starts nothing any more, and an adapter that is away hears nothing. The thread looks at its
// queue as it connects again, and has no fetch_queue that the topic could tell it to run.
func TestADrainThatAThreadIsNotToldOf(t *testing.T) {
	for name, change := range map[string]func(*sleepRig){
		"the broker restarts": func(rig *sleepRig) { rig.b.prompts.draining.Store(true) },
		"the adapter is away": func(rig *sleepRig) { rig.holder().MarkDisconnected() },
	} {
		t.Run(name, func(t *testing.T) {
			rig := newSleepRig(t)
			frames := len(rig.agent.kinds())
			topic := int64(999)
			source := MakeRouteKey("telegram", guestTestGroup, &topic)
			if err := rig.b.Queue.Append(queueRouteKey(source), messageFrom(guestTestGroup, guestTestOwner, 50, "§1")); err != nil {
				t.Fatal(err)
			}
			change(rig)
			res, err := rig.b.Drain(DrainSpec{Source: source, Target: t3TestTopic, SourceName: "other", TargetName: "c3"})
			if err != nil || res.NudgeSent || !res.NoticeSent || res.Appended != 1 {
				t.Errorf("the drain: %+v %v", res, err)
			}
			if got, want := rig.drainNotices(), []string{"↩︎ 1 drained in from «other» — 1 total queued. The T3 thread here gets them by itself."}; !slices.Equal(got, want) {
				t.Errorf("the topic reads %q, want %q", got, want)
			}
			time.Sleep(20 * time.Millisecond)
			if got := rig.agent.kinds()[frames:]; slices.Contains(got, "awake") { // a look of the start may still come
				t.Errorf("the adapter got %q", got)
			}
		})
	}
}

func TestTheTopicOfADeadSleeperIsFree(t *testing.T) {
	b, _ := t3Broker(t)
	dead := &Stub{ConnID: 99, CLI: "t3", PID: 999_999_999, Thread: "one", stableSessionID: "one"}
	claimConfirmed(t, b, dead, t3TestTopic)
	if _, err := b.putToSleep(dead); err != nil {
		t.Fatal(err)
	}
	in := messageFrom(guestTestGroup, guestTestOwner, 1, "§1")
	in.TopicID = topicPointer(t3TestTopic)
	NewBrokerHost(b, "telegram").Emit(in)
	waitUntil(t, "the release", func() bool { _, isHeld := b.Routes.Holder(t3TestTopic); return !isHeld })
}

func TestOnlyOperatorsSleepAndWake(t *testing.T) {
	rig := newSleepRig(t)
	in := rig.in("/sleep")
	in.Sender.UserID = guestTestMember
	if NewBrokerHost(rig.b, "telegram").HandleCommand(in); rig.b.isAsleep(rig.holder()) {
		t.Fatal("a guest put it to sleep")
	}
	rig.sleeps()
	rig.writes(1)
	rig.waits(1)
	worker := &RouteWorker{key: t3TestTopic, broker: rig.b}
	tap := rig.in("")
	tap.Kind = c3types.InboundCallback
	tap.Event = &c3types.InboundEvent{Callback: &c3types.CallbackEvent{MessageID: 900, Data: wakeTap, Actor: c3types.Sender{UserID: guestTestMember}}}
	if worker.flushEvent(t.Context(), tap); !rig.b.isAsleep(rig.holder()) {
		t.Fatal("a guest's tap woke it")
	}
	rig.taps(wakeTap, guestTestOwner)
	rig.expect(1)
	waitUntil(t, "the line's new text", func() bool { return lastEdit(rig.ch) == "☀️ Awake. Giving it your message." })
}

func TestStopPassesWhileAsleep(t *testing.T) {
	rig := newSleepRig(t)
	busy := make(chan FetchResult) // the chat's worker waits until somebody reads this
	rig.b.Workers.Submit(t3TestTopic, Job{Kind: JobFetch, Fetch: &FetchJob{Owner: rig.holder(), ResultCh: busy}})
	rig.says("/sleep")
	rig.writes(1)
	rig.says("/stop")
	<-busy
	waitUntil(t, "the /stop", func() bool { return rig.agent.count("push") == 1 })
	rig.waits(1)
	holder := rig.holder()
	holder.sleepGate.Lock() // somebody wakes it in another chat
	rig.says("/stop")
	if time.Sleep(20 * time.Millisecond); rig.agent.count("push") != 1 {
		t.Error("a /stop passes a waking")
	}
	holder.sleepGate.Unlock()
	waitUntil(t, "the second /stop", func() bool { return rig.agent.count("push") == 2 })
	_ = rig.agent.peer.Close()
	waitUntil(t, "the end of the connection", func() bool { return rig.holder().ConnValue() == nil })
	rig.says("/stop")
	rig.hears(notStoppedText)
}

func TestApprovalsPassWhileAsleep(t *testing.T) {
	rig := newSleepRig(t)
	rig.sleeps()
	before := len(rig.ch.sendRepliesSnapshot())
	if err := rig.agent.peer.WriteJSON(ipc.PermissionReq{Op: ipc.OpPermissionRequest, RequestID: "req", ToolName: "Bash", Preview: "go test", Waits: true}); err != nil {
		t.Fatal(err)
	}
	var allow string
	waitUntil(t, "the card", func() bool {
		for _, reply := range rig.ch.sendRepliesSnapshot()[before:] {
			if len(reply.Buttons) > 0 && reply.Buttons[0][0].Data != wakeTap {
				allow = reply.Buttons[0][0].Data
			}
		}
		return allow != ""
	})
	rig.taps(allow, guestTestOwner)
	waitUntil(t, "the verdict", func() bool { return rig.agent.count("verdict") == 1 })
}

func TestAPickOnT3WakesWhatItConnects(t *testing.T) {
	rig, other := newSleepRig(t), &sleepAgent{hasRow: map[string]bool{}}
	answers := map[string]ipc.T3Answer{ipc.T3Unarchive: {Err: "already gone"}, ipc.T3Import: {IsRecent: true}}
	standInRun(t, rig.b, func(req ipc.T3Request) ipc.T3Answer {
		if req.Action == ipc.T3Connect { // the adapter looks before it answers
			looks := rig.agent.count("look")
			rig.asks(rig.agent, *req.Attach)
			waitUntil(t, "the look", func() bool { return rig.agent.count("look") > looks })
			if time.Sleep(50 * time.Millisecond); len(rig.agent.has()) > 0 {
				t.Error("asleep, it has what was pushed to the other session")
			}
		}
		return answers[req.Action]
	})
	picks := func(action string) {
		holder, _ := rig.b.t3Holder(t3TestTopic)
		rig.b.connectT3(&t3Card{chat: t3TestTopic, target: t3TestTopic, holder: holder}, ipc.T3Request{Action: action, Session: &ipc.T3Session{}}, "One")
	}
	sendT3(t, rig.b, rig.ch) // the cards before this one
	rig.sleeps()
	for action := range answers {
		if picks(action); !rig.b.isAsleep(rig.holder()) {
			t.Fatalf("%s connected nothing, and it is awake", action)
		}
	}
	other.t3.Lock()
	defer other.t3.Unlock()
	rig.steal(other)
	rig.writes(1)
	waitUntil(t, "the push", func() bool { return other.count("push") == 1 })
	picks(ipc.T3Connect)
	if rig.expect(1); rig.lines(asleepText) != 1 {
		t.Error("the chat hears that it sleeps as it is connected")
	}
}

// Whatever happens in whatever order: asleep, the agent gets nothing that was written since, and in the end every message
// has reached it, or the session that had the chat then, once and in the order of its chat. Only voice notes can be late.
func TestSleepRandomSteps(t *testing.T) {
	for seed := range 10 {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			random := rand.New(rand.NewSource(int64(seed)))
			rig, other := newSleepRig(t), &sleepAgent{hasRow: map[string]bool{}}
			rig.addsWeb()
			var steps []string
			sleptAt, isAsleep, isSlow := int64(0), false, false
			isVoice, isInWeb := map[int]bool{}, map[int]bool{}
			hurry := func() {
				if isSlow {
					rig.agent.t3.Unlock()
				}
				isSlow = false
			}
			for range 30 {
				step := []string{"write", "write", "write", "write", "/sleep", "/sleep", "/wake", "/wake", "slow", "broker", "adapter", "stolen", "an hour", "an hour", "work", "work", "speak", "speak", "web", "web", "web"}[random.Intn(21)]
				steps = append(steps, step)
				switch step {
				case "write":
					rig.writes(1 + random.Intn(3))
				case "speak":
					rig.speaks()
					isVoice[int(rig.next)] = true
				case "web":
					rig.writesInWeb(1)
					isInWeb[int(rig.next)] = true
				case "/sleep":
					rig.sleeps()
					if !isAsleep {
						sleptAt, isAsleep = rig.next, true
					}
				case "/wake":
					woken := make(chan struct{})
					go func() {
						defer close(woken)
						rig.b.wakeWords(t3TestTopic)
					}()
					isAsleep = false
					if random.Intn(2) == 0 {
						rig.writes(1)
					}
					<-woken
				case "an hour":
					if hurry(); !isAsleep { // what goes in now would count as work
						waitUntil(t, "the end of its work", rig.isThrough)
						sleptAt, isAsleep = rig.next, true
					}
					rig.ends(time.Now().Add(-2 * sleepAfter))
					rig.wokenAgo(2 * sleepAfter)
					if random.Intn(2) == 0 {
						steps = append(steps, "adapter")
						rig.restartAdapter()
					}
				case "work": // the owner's, in T3's window
					if rig.ends(time.Time{}); !rig.b.isAsleep(rig.holder()) {
						isAsleep = false
					} else if rig.next == sleptAt && rig.b.sleepOf(rig.holder()).ByClock {
						t.Fatalf("it sleeps though nothing has come: %v", steps)
					}
				case "slow":
					hurry()
					rig.agent.t3.Lock()
					isSlow = true
				case "broker":
					hurry()
					rig.restart()
				case "adapter":
					hurry()
					rig.restartAdapter()
				case "stolen":
					hurry()
					rig.steal(other)
					rig.writes(1)
					rig.attach(rig.agent)
				}
				time.Sleep(time.Duration(random.Intn(15)) * time.Millisecond)
				if got := rig.agent.has(); isAsleep && len(got) > 0 && int64(slices.Max(got)) > sleptAt {
					t.Fatalf("asleep since %d, it got %v: %v", sleptAt, got, steps)
				}
			}
			hurry()
			rig.wakes()
			waitUntil(t, fmt.Sprintf("the end of %v", steps), rig.isThrough)
			missing := map[int]bool{}
			for i := range int(rig.next) {
				missing[i+1] = true
			}
			for _, got := range [][]int{rig.agent.has(), other.has()} {
				if len(slices.Compact(slices.Sorted(slices.Values(got)))) != len(got) {
					t.Errorf("twice: %v", got)
				}
				for _, number := range got { // both can have what was on its way as the chat was stolen
					delete(missing, number)
				}
				for _, isElsewhere := range []bool{true, false} {
					if inOne := slices.DeleteFunc(slices.Clone(got), func(number int) bool { return isVoice[number] || isInWeb[number] == isElsewhere }); !slices.IsSorted(inOne) {
						t.Errorf("not in order: %v of %v", inOne, got)
					}
				}
			}
			if len(missing) > 0 || t.Failed() {
				t.Fatalf("%v never came, after %v", missing, steps)
			}
		})
	}
}

type sleepMsg struct {
	id      int64
	chatID  int64
	text    string
	buttons [][]c3types.Button
}

// sleepChannel is a Telegram channel that numbers replies, echoes voice transcripts, and deletes messages via WorkShower.
type sleepChannel struct {
	*fakeChannel
	mu        sync.Mutex
	nextID    int64
	live      []sleepMsg
	deleted   []int64
	heldSeen  []int
	removeErr error
	onSend    func(c3types.ReplyArgs)
}

var (
	_ channel.WorkShower         = (*sleepChannel)(nil)
	_ channel.ReadbackSender     = (*sleepChannel)(nil)
	_ channel.HeldReadbackSender = (*sleepChannel)(nil)
)

func newSleepChannel(rig *sleepRig) *sleepChannel {
	ch := &sleepChannel{fakeChannel: rig.ch}
	registerTestChannel(rig.b, ch)
	return ch
}

func (c *sleepChannel) SendReply(args c3types.ReplyArgs) (int64, error) {
	c.mu.Lock()
	hook := c.onSend
	c.mu.Unlock()
	if hook != nil {
		hook(args)
	}
	if _, err := c.fakeChannel.SendReply(args); err != nil {
		return 0, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	c.live = append(c.live, sleepMsg{id: c.nextID, chatID: args.ChatID, text: args.Text, buttons: args.Buttons})
	return c.nextID, nil
}

func (c *sleepChannel) SendReadback(args c3types.ReadbackArgs) (int64, error) {
	return c.SendReadbackWithHeld(args, 0)
}

func (c *sleepChannel) SendReadbackWithHeld(args c3types.ReadbackArgs, held int) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	c.heldSeen = append(c.heldSeen, held)
	c.live = append(c.live, sleepMsg{id: c.nextID, chatID: args.ChatID, text: "transcript:" + args.Transcript})
	return c.nextID, nil
}

func (c *sleepChannel) ShowWork(int64, *int64, int64, []channel.WorkLine, int, string) (int64, error) {
	return 0, nil
}

func (c *sleepChannel) LastMessage(int64, *int64) int64 { return 0 }

func (c *sleepChannel) RemoveWork(_ int64, message int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.removeErr != nil {
		return c.removeErr
	}
	c.deleted = append(c.deleted, message)
	c.live = slices.DeleteFunc(c.live, func(m sleepMsg) bool { return m.id == message })
	return nil
}

func (c *sleepChannel) shownIn(chatID int64) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, m := range c.live {
		if m.chatID == chatID {
			out = append(out, m.text)
		}
	}
	return out
}

func (c *sleepChannel) liveIn(chatID int64) []sleepMsg {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []sleepMsg
	for _, m := range c.live {
		if m.chatID == chatID {
			out = append(out, m)
		}
	}
	return out
}

func (c *sleepChannel) deletedSnapshot() []int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.deleted)
}

func TestSleepLineMovesWithEachMessage(t *testing.T) {
	rig := newSleepRig(t)
	ch := newSleepChannel(rig)
	rig.ends(time.Now().Add(-3 * time.Hour))

	rig.writes(1)
	waitUntil(t, "1 waiting", func() bool { return slices.Equal(ch.shownIn(guestTestGroup), []string{threeHours}) })
	rig.writes(1)
	waitUntil(t, "2 waiting", func() bool { return slices.Equal(ch.shownIn(guestTestGroup), []string{threeHoursTwo}) })
	rig.writes(1)
	waitUntil(t, "3 waiting", func() bool { return slices.Equal(ch.shownIn(guestTestGroup), []string{threeHoursThree}) })

	live := ch.liveIn(guestTestGroup)
	if len(live) != 1 || len(live[0].buttons) != 1 || live[0].buttons[0][0].Data != wakeTap {
		t.Fatalf("live messages = %+v", live)
	}
	// Tapping the Wake button edits that line and does not delete it.
	tap := rig.in("")
	tap.Kind = c3types.InboundCallback
	tap.Event = &c3types.InboundEvent{Callback: &c3types.CallbackEvent{CallbackID: "cb", MessageID: live[0].id, Data: wakeTap, Actor: tap.Sender}}
	NewBrokerHost(rig.b, "telegram").Emit(tap)
	rig.expect(3)
	waitUntil(t, "edited wake line", func() bool { return lastEdit(rig.ch) == "☀️ Awake. Giving it your 3 messages." })
	if slices.Contains(ch.deletedSnapshot(), live[0].id) {
		t.Errorf("tapped sleep line %d was deleted", live[0].id)
	}
}

func TestSleepVoiceTranscriptThenLine(t *testing.T) {
	rig := newSleepRig(t)
	ch := newSleepChannel(rig)
	rig.sleeps()
	waitUntil(t, "sleep command answer", func() bool { return slices.Equal(ch.shownIn(guestTestGroup), []string{asleepText}) })
	rig.writes(1)
	waitUntil(t, "1 waiting", func() bool { return slices.Equal(ch.shownIn(guestTestGroup), []string{asleepOne}) })
	rig.speaks()
	want := []string{"transcript:§2", "😴 Asleep. 2 messages wait here until you wake it."}
	waitUntil(t, "transcript then sleep line", func() bool { return slices.Equal(ch.shownIn(guestTestGroup), want) })
	ch.mu.Lock()
	heldSeen := slices.Clone(ch.heldSeen)
	ch.mu.Unlock()
	if !slices.Equal(heldSeen, []int{0}) {
		t.Errorf("voice readback held counts = %v, want [0]", heldSeen)
	}
}

func TestSleepFailedDeleteKeepsWorking(t *testing.T) {
	rig := newSleepRig(t)
	ch := newSleepChannel(rig)
	ch.mu.Lock()
	ch.removeErr = errors.New("telegram 429")
	ch.mu.Unlock()

	rig.sleeps()
	waitUntil(t, "sleep command answer", func() bool { return slices.Equal(ch.shownIn(guestTestGroup), []string{asleepText}) })
	rig.writes(1)
	waitUntil(t, "1 waiting", func() bool { return slices.Contains(ch.shownIn(guestTestGroup), asleepOne) })
	rig.writes(1)
	const two = "😴 Asleep. 2 messages wait here until you wake it."
	waitUntil(t, "2 waiting", func() bool { return slices.Contains(ch.shownIn(guestTestGroup), two) })

	ch.mu.Lock()
	ch.removeErr = nil
	ch.mu.Unlock()
	rig.writes(1)
	const three = "😴 Asleep. 3 messages wait here until you wake it."
	waitUntil(t, "3 waiting replaces 2", func() bool {
		shown := ch.shownIn(guestTestGroup)
		return slices.Contains(shown, three) && !slices.Contains(shown, two)
	})
	rig.wakes()
	rig.expect(3)
	waitUntil(t, "wake deletes line 3", func() bool { return !slices.Contains(ch.shownIn(guestTestGroup), three) })
}

func TestSleepWakeCommandDeletesLine(t *testing.T) {
	rig := newSleepRig(t)
	ch := newSleepChannel(rig)

	rig.sleeps()
	waitUntil(t, "sleep command answer", func() bool { return slices.Equal(ch.shownIn(guestTestGroup), []string{asleepText}) })
	rig.writes(1)
	waitUntil(t, "1 waiting", func() bool { return slices.Equal(ch.shownIn(guestTestGroup), []string{asleepOne}) })
	rig.wakes()
	rig.expect(1)
	waitUntil(t, "wake command deletes sleep line", func() bool {
		return slices.Equal(ch.shownIn(guestTestGroup), []string{"☀️ Awake. Giving it your message."})
	})

	// Waking via wake (the path /t3 uses) also deletes the sleep line.
	rig.sleeps()
	waitUntil(t, "second sleep answer", func() bool { return slices.Contains(ch.shownIn(guestTestGroup), asleepText) })
	rig.writes(1)
	waitUntil(t, "second 1 waiting", func() bool {
		shown := ch.shownIn(guestTestGroup)
		return slices.Contains(shown, asleepOne) && !slices.Contains(shown, asleepText)
	})
	rig.b.wake(t3TestTopic)
	rig.expect(2)
	waitUntil(t, "t3 wake deletes sleep line", func() bool {
		return !slices.ContainsFunc(ch.shownIn(guestTestGroup), func(s string) bool { return strings.HasPrefix(s, "😴 Asleep") })
	})
}

func TestSleepWakeWhileLineIsSent(t *testing.T) {
	rig := newSleepRig(t)
	ch := newSleepChannel(rig)
	rig.ends(time.Now().Add(-3 * time.Hour))

	sending, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	ch.mu.Lock()
	ch.onSend = func(args c3types.ReplyArgs) {
		if strings.HasPrefix(args.Text, "😴 Asleep") {
			once.Do(func() { close(sending) })
			<-release
		}
	}
	ch.mu.Unlock()

	rig.writes(1)
	<-sending
	rig.wakes() // must not wait for the slow sleep-line send
	close(release)
	rig.expect(1)
	waitUntil(t, "in-flight sleep line deleted", func() bool {
		return len(ch.deletedSnapshot()) >= 1 && !slices.ContainsFunc(ch.shownIn(guestTestGroup), func(s string) bool {
			return strings.HasPrefix(s, "😴 Asleep")
		})
	})
}

func TestSleepCommandAnswerIsReplaced(t *testing.T) {
	rig := newSleepRig(t)
	ch := newSleepChannel(rig)
	rig.sleeps()
	waitUntil(t, "sleep command answer", func() bool { return slices.Equal(ch.shownIn(guestTestGroup), []string{asleepText}) })
	rig.writes(1)
	waitUntil(t, "replaced by count line", func() bool { return slices.Equal(ch.shownIn(guestTestGroup), []string{asleepOne}) })
}

func TestSleepGuestsAndBoardsUnchanged(t *testing.T) {
	rig := newSleepRig(t)
	ch := newSleepChannel(rig)

	guestChat := MakeRouteKey("telegram", -200, nil)
	rig.b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.AddGuestGroup(-200)
		telegram := mf.Channels["telegram"]
		telegram.MasterUserID = guestTestOwner
		mf.Channels["telegram"] = telegram
		mf.Channels[channel.BoardChannelName] = mappings.ChannelConfig{DebounceMS: 5}
	})
	claimConfirmed(t, rig.b, rig.holder(), guestChat)

	boards := &fakeBoardChannel{fakeChannel: &fakeChannel{}}
	registerTestChannel(rig.b, boards)
	rig.asks(rig.agent, ipc.AttachReq{Op: ipc.OpAttach, Expr: "+board:plan"})
	board, ok := boards.BoardByName("plan")
	if !ok {
		t.Fatal("board not created")
	}

	rig.sleeps()
	waitUntil(t, "sleep command answer", func() bool { return slices.Equal(ch.shownIn(guestTestGroup), []string{asleepText}) })

	// Owner's Telegram topic replaces its line on each waiting message.
	rig.writes(1)
	waitUntil(t, "owner 1 waiting", func() bool { return slices.Equal(ch.shownIn(guestTestGroup), []string{asleepOne}) })
	rig.writes(1)
	const two = "😴 Asleep. 2 messages wait here until you wake it."
	waitUntil(t, "owner 2 waiting", func() bool { return slices.Equal(ch.shownIn(guestTestGroup), []string{two}) })

	// Guest group keeps one asleepThereText notice per backlog (forwarded to owner DM) and never deletes it.
	for i := int64(1); i <= 2; i++ {
		NewBrokerHost(rig.b, "telegram").Emit(messageFrom(-200, guestTestMember, 500+i, fmt.Sprintf("guest-%d", i)))
		waitUntil(t, "guest message queued", func() bool { return len(queuedRows(t, rig.b, guestChat)) == int(i) })
		if i == 1 {
			waitUntil(t, "guest asleep notice", func() bool {
				return slices.ContainsFunc(ch.shownIn(guestTestOwner), func(s string) bool { return strings.HasSuffix(s, asleepThereText) })
			})
		}
	}

	// Board keeps one asleepThereText notice per cooldown/backlog.
	boardKey := boardRouteKey(board.Number)
	for i := int64(1); i <= 2; i++ {
		in := messageFrom(board.Number, guestTestOwner, 600+i, fmt.Sprintf("board-%d", i))
		in.Channel = channel.BoardChannelName
		NewBrokerHost(rig.b, channel.BoardChannelName).Emit(in)
		waitUntil(t, "board message queued", func() bool { return len(queuedRows(t, rig.b, boardKey)) == int(i) })
		if i == 1 {
			waitUntil(t, "board asleep notice", func() bool {
				return slices.ContainsFunc(boards.sendRepliesSnapshot(), func(r c3types.ReplyArgs) bool { return r.Text == asleepThereText && r.Buttons == nil })
			})
		}
	}

	time.Sleep(50 * time.Millisecond)
	guestNotices := ch.liveIn(guestTestOwner)
	if len(guestNotices) != 1 || !strings.HasSuffix(guestNotices[0].text, asleepThereText) || len(guestNotices[0].buttons) != 0 {
		t.Fatalf("guest notices = %+v, want 1 asleepThereText with no buttons", guestNotices)
	}
	boardReplies := boards.sendRepliesSnapshot()
	if len(boardReplies) != 1 || boardReplies[0].Text != asleepThereText || len(boardReplies[0].Buttons) != 0 {
		t.Fatalf("board replies = %+v, want 1 asleepThereText with no buttons", boardReplies)
	}

	rig.wakes()
	waitUntil(t, "owner sleep line deleted", func() bool {
		return !slices.ContainsFunc(ch.shownIn(guestTestGroup), func(s string) bool { return strings.HasPrefix(s, "😴 Asleep") })
	})
	if slices.Contains(ch.deletedSnapshot(), guestNotices[0].id) {
		t.Errorf("guest notice %d was deleted on wake", guestNotices[0].id)
	}
}

func TestSleepCommandsPassWithoutWaking(t *testing.T) {
	rig := newSleepRig(t)
	rig.sleeps()
	rig.writes(1)
	rig.waits(1)

	cmds := []string{
		"/model",
		"/model sonnet",
		"/MODEL@mybot opus",
		"/effort",
		"/effort high",
		"/options",
		"/options fastMode",
		"/web",
		"/web off",
		"/compact",
	}
	for _, cmd := range cmds {
		rig.next++
		rig.says(cmd)
	}
	waitUntil(t, "all commands pushed", func() bool { return len(rig.agent.pushedTexts()) == len(cmds) })
	if got := rig.agent.pushedTexts(); !slices.Equal(got, cmds) {
		t.Fatalf("pushed = %q, want %q", got, cmds)
	}
	if !rig.b.isAsleep(rig.holder()) {
		t.Fatal("thread woke up on a sleep-passing command")
	}
	rig.waits(1) // none of the commands entered the queue
	rig.expectAsleep()
	rig.wakes()
	rig.expect(1)

	// Idle by clock with nothing waiting yet: /model passes without recording a sleep, and the next message still sleeps.
	rig.ends(time.Now().Add(-3 * time.Hour))
	rig.wokenAgo(2 * time.Hour)
	before := len(rig.agent.pushedTexts())
	rig.next++
	rig.says("/model haiku")
	waitUntil(t, "clock-idle /model pushed", func() bool { return len(rig.agent.pushedTexts()) == before+1 })
	if rig.b.isAsleep(rig.holder()) {
		t.Fatal("passing /model with empty queue recorded sleep")
	}
	rig.writes(1)
	waitUntil(t, "subsequent message sleeps", func() bool { return rig.b.isAsleep(rig.holder()) })
	rig.waits(1)
}

// Taps on /model, /effort, /options, /web travel via OpAskRegister ("ask:<id>:<idx>") -> resolveAsk -> OpAskResult,
// bypassing the sleep gate, while generic agent buttons still wait in the queue.
func TestSleepAskTapsCountWhileOtherTapsWait(t *testing.T) {
	rig := newSleepRig(t)
	rig.sleeps()
	rig.writes(1)
	rig.waits(1)

	route := ipc.RouteID(t3TestTopic.Channel, t3TestTopic.ChatID, topicPointer(t3TestTopic))
	beforeReplies := len(rig.ch.sendRepliesSnapshot())
	if err := rig.agent.peer.WriteJSON(ipc.AskRegisterReq{
		Op:           ipc.OpAskRegister,
		AskID:        "mdl12345",
		Question:     "Which model for this thread? Now: Small",
		Options:      []string{"Small", "Large"},
		OnlyRoute:    route,
		NotForGuests: true,
	}); err != nil {
		t.Fatal(err)
	}
	var askData string
	waitUntil(t, "ask keyboard sent", func() bool {
		for _, reply := range rig.ch.sendRepliesSnapshot()[beforeReplies:] {
			if strings.HasPrefix(reply.Text, "Which model") && len(reply.Buttons) >= 2 {
				askData = reply.Buttons[1][0].Data
				return true
			}
		}
		return false
	})
	if !strings.HasPrefix(askData, askCallbackPrefix) {
		t.Fatalf("ask button data = %q, want prefix %q", askData, askCallbackPrefix)
	}
	// Tap the ask button: resolves immediately via OpAskResult without waking.
	rig.taps(askData, guestTestOwner)
	waitUntil(t, "OpAskResult delivered", func() bool { return len(rig.agent.askResults()) == 1 })
	if got := rig.agent.askResults()[0]; got.AskID != "mdl12345" || !slices.Equal(got.Answer.Selected, []string{"Large"}) {
		t.Fatalf("ask result = %+v", got)
	}
	if !rig.b.isAsleep(rig.holder()) {
		t.Fatal("ask tap woke thread")
	}
	rig.waits(1) // ask tap was NOT queued

	// Generic tap (not ask:/perm:/c3:) still waits in the queue while asleep.
	rig.next++
	rig.taps("§2", guestTestOwner)
	rig.waits(2)
	rig.expectAsleep()
	rig.wakes()
	rig.expect(2)
}

func TestSleepNewAndClear(t *testing.T) {
	rig := newSleepRig(t)
	rig.addsWeb()
	rig.sleeps()

	// Empty queue across all chats: bare /new and /clear pass immediately without waking.
	for _, cmd := range []string{"/new", "/clear"} {
		rig.next++
		rig.says(cmd)
	}
	waitUntil(t, "bare /new and /clear passed", func() bool { return len(rig.agent.pushedTexts()) == 2 })
	if got := rig.agent.pushedTexts(); !slices.Equal(got, []string{"/new", "/clear"}) {
		t.Fatalf("pushed = %q", got)
	}
	if !rig.b.isAsleep(rig.holder()) || len(queuedRows(t, rig.b, t3TestTopic)) != 0 {
		t.Fatal("expected thread still asleep with empty queue")
	}

	// /new and /clear with words carry a user message, so they always wait in the queue even when empty.
	rig.next++
	rig.says("/new start fresh")
	rig.waits(1)
	if len(rig.agent.pushedTexts()) != 2 {
		t.Fatalf("/new with words passed while asleep: %q", rig.agent.pushedTexts())
	}

	// With a message waiting in the same chat: bare /new and /clear stay in the queue with a short notice.
	rig.next++
	rig.says("/new")
	rig.hears("/new waits in the queue, as earlier messages are for the old session.")
	rig.next++
	rig.says("/clear")
	rig.hears("/clear waits in the queue, as earlier messages are for the old session.")
	rig.waits(3)
	if len(rig.agent.pushedTexts()) != 2 {
		t.Fatalf("queued /new or /clear passed while messages waited: %q", rig.agent.pushedTexts())
	}
	rows := queuedRows(t, rig.b, t3TestTopic)
	if got := []string{rows[0].Text, rows[1].Text, rows[2].Text}; !slices.Equal(got, []string{"/new start fresh", "/new", "/clear"}) {
		t.Fatalf("queue order = %q", got)
	}

	// Drain via wake, sleep again, queue in web chat only: /new in Telegram must still stay queued.
	rig.wakes()
	waitUntil(t, "queue drained", rig.isThrough)
	rig.sleeps()
	rig.writesInWeb(1)
	waitUntil(t, "web message queued", func() bool { return len(queuedRows(t, rig.b, sleepTestWeb)) == 1 })
	beforePushed := len(rig.agent.pushedTexts())
	beforeNotice := rig.lines("/new waits in the queue, as earlier messages are for the old session.")
	rig.next++
	rig.says("/new")
	waitUntil(t, "/new notice when web waits", func() bool {
		return rig.lines("/new waits in the queue, as earlier messages are for the old session.") == beforeNotice+1
	})
	rig.waits(1)
	if len(rig.agent.pushedTexts()) != beforePushed {
		t.Fatalf("/new passed while web chat had waiting messages: %q", rig.agent.pushedTexts()[beforePushed:])
	}
}

func TestSleepCommandsRefusedForGuestsForwardsFilesAndPages(t *testing.T) {
	rig := newSleepRig(t)
	boards := &fakeBoardChannel{fakeChannel: &fakeChannel{}}
	registerTestChannel(rig.b, boards)
	rig.b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.Channels[channel.BoardChannelName] = mappings.ChannelConfig{DebounceMS: 5}
	})
	rig.asks(rig.agent, ipc.AttachReq{Op: ipc.OpAttach, Expr: "+board:plan"})
	board, ok := boards.BoardByName("plan")
	if !ok {
		t.Fatal("board not created")
	}
	rig.sleeps()

	host := NewBrokerHost(rig.b, "telegram")
	for _, cmd := range []string{"/model sonnet", "/effort high", "/options on", "/web", "/compact", "/new", "/clear", "/stop"} {
		// Guest sender (direct Emit, bypassing HandleCommand's silent drop too)
		rig.next++
		guest := rig.in(cmd)
		guest.Sender.UserID = guestTestMember
		host.Emit(guest)

		// Forwarded command
		rig.next++
		fwd := rig.in(cmd)
		fwd.ForwardOrigin = &c3types.ForwardOrigin{Name: "someone"}
		host.Emit(fwd)

		// Command with file attachment
		rig.next++
		withFile := rig.in(cmd)
		withFile.Attachments = []c3types.Attachment{{Kind: "document", FileID: "doc-1"}}
		host.Emit(withFile)

		// From a board's page
		rig.next++
		page := messageFrom(board.Number, guestTestOwner, rig.next, cmd)
		page.Channel = channel.BoardChannelName
		page.FromPage = true
		NewBrokerHost(rig.b, channel.BoardChannelName).Emit(page)
	}
	rig.catchesUp()
	time.Sleep(50 * time.Millisecond)
	if got := rig.agent.pushedTexts(); len(got) != 0 {
		t.Fatalf("ineligible commands passed while asleep: %q", got)
	}
	if !rig.b.isAsleep(rig.holder()) {
		t.Fatal("thread woke up")
	}
}

func TestSleepCommandsWhenDisconnectedAndAfterRestart(t *testing.T) {
	rig := newSleepRig(t)
	rig.sleeps()
	_ = rig.agent.peer.Close()
	<-rig.agent.ended
	waitUntil(t, "connection closed", func() bool { return rig.holder().ConnValue() == nil })

	for _, tc := range []struct{ cmd, want string }{
		{"/stop", notStoppedText},
		{"/model sonnet", "T3 isn't reachable, so /model did nothing."},
		{"/effort high", "T3 isn't reachable, so /effort did nothing."},
		{"/options on", "T3 isn't reachable, so /options did nothing."},
		{"/web off", "T3 isn't reachable, so /web did nothing."},
		{"/compact", "T3 isn't reachable, so /compact did nothing."},
		{"/new", "T3 isn't reachable, so /new did nothing."},
		{"/clear", "T3 isn't reachable, so /clear did nothing."},
	} {
		rig.next++
		rig.says(tc.cmd)
		rig.hears(tc.want)
	}
	rig.catchesUp()
	if rows := queuedRows(t, rig.b, t3TestTopic); len(rows) != 0 {
		t.Fatalf("disconnected commands entered queue: %+v", rows)
	}

	// Restart broker and reconnect: none of those commands was queued or runs now.
	rig.restart()
	rig.expectAsleep()
	if got := rig.agent.pushedTexts(); len(got) != 0 {
		t.Fatalf("commands replayed after restart: %q", got)
	}

	// Connected command: delivered once, not left in queue.
	rig.next++
	rig.says("/model opus")
	waitUntil(t, "/model opus pushed", func() bool { return len(rig.agent.pushedTexts()) == 1 })
	rig.catchesUp()
	if got := rig.agent.pushedTexts(); !slices.Equal(got, []string{"/model opus"}) {
		t.Fatalf("pushed = %q", got)
	}
	if rows := queuedRows(t, rig.b, t3TestTopic); len(rows) != 0 {
		t.Fatalf("passed command also left in queue: %+v", rows)
	}

	// Restart broker + adapter after command passed: never done twice.
	rig.restart()
	rig.wakes()
	rig.catchesUp()
	time.Sleep(50 * time.Millisecond)
	if got := rig.agent.pushedTexts(); !slices.Equal(got, []string{"/model opus"}) {
		t.Fatalf("command replayed after broker+adapter restart: %q", got)
	}
}

func TestSleepCommandsOrderAndConcurrentWake(t *testing.T) {
	rig := newSleepRig(t)
	rig.addsWeb()
	rig.sleeps()
	rig.writes(1)
	rig.waits(1)

	// Two commands right after each other keep exact order.
	rig.next++
	rig.says("/model sonnet")
	rig.next++
	rig.says("/effort high")
	waitUntil(t, "both commands pushed", func() bool { return len(rig.agent.pushedTexts()) == 2 })
	if got := rig.agent.pushedTexts(); !slices.Equal(got, []string{"/model sonnet", "/effort high"}) {
		t.Fatalf("order = %q", got)
	}

	// Command followed immediately by /wake in the same chat: push arrives before awake.
	rig.agent.mu.Lock()
	rig.agent.frames = nil
	rig.agent.mu.Unlock()
	rig.next++
	rig.says("/compact")
	rig.says("/wake")
	rig.expect(1)
	frames := slices.DeleteFunc(rig.agent.kinds(), func(kind string) bool { return kind == "look" })
	if len(frames) < 2 || frames[0] != "push" || frames[1] != "awake" {
		t.Fatalf("same-chat /compact then /wake frames = %q", frames)
	}

	// Concurrent command from web chat and /wake from Telegram: serialized by sleepGate, never lost or doubled.
	for range 15 {
		rig.sleeps()
		rig.writes(1)
		rig.waits(1)
		rig.agent.mu.Lock()
		rig.agent.frames = nil
		rig.agent.pushed = nil
		rig.agent.mu.Unlock()

		rig.next++
		cmdMsg := messageFrom(guestTestOwner, guestTestOwner, rig.next, "/model haiku")
		cmdMsg.Channel = "web"
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			NewBrokerHost(rig.b, "web").Emit(cmdMsg)
		}()
		go func() {
			defer wg.Done()
			rig.b.wakeWords(t3TestTopic)
		}()
		wg.Wait()
		waitUntil(t, "all drained", rig.isThrough)
		waitUntil(t, "model command delivered", func() bool {
			return slices.Contains(rig.agent.pushedTexts(), "/model haiku")
		})
		count := 0
		for _, text := range rig.agent.pushedTexts() {
			if text == "/model haiku" {
				count++
			}
		}
		if count != 1 {
			t.Fatalf("/model haiku delivered %d times", count)
		}
		frames := slices.DeleteFunc(rig.agent.kinds(), func(kind string) bool { return kind == "look" })
		if !slices.Contains(frames, "awake") || !slices.Contains(frames, "push") {
			t.Fatalf("missing frame in %q", frames)
		}
	}
}

func TestSleepBrokerCommandsWork(t *testing.T) {
	rig := newSleepRig(t)
	rig.sleeps()
	rig.writes(1)
	rig.waits(1)

	host := NewBrokerHost(rig.b, "telegram")
	for _, cmd := range []string{"/status", "/queue", "/drain", "/watch", "/t3", "/t3 find foo", "/t3 name New Name", "/t3 steps", "/t3 changes", "/t3 waiting", "/private"} {
		rig.next++
		if _, handled := host.HandleCommand(rig.in(cmd)); !handled {
			t.Errorf("%q was not handled by broker while asleep", cmd)
		}
	}
	if !rig.b.isAsleep(rig.holder()) {
		t.Fatal("broker command woke sleeping thread")
	}
	rig.waits(1)
}
