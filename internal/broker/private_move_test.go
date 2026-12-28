package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/t3"
)

var privateTestTopic = func() RouteKey { topic := int64(101); return MakeRouteKey("telegram", guestTestOwner, &topic) }()

// moving is a broker with private topics whose topic 281 is in a group and has two messages that wait.
type moving struct {
	*testing.T
	b      *Broker
	ch     *privateChannel
	status ipc.AgentStatus

	refusal string // of a thread to connect
	isLost  bool   // the answer to connect
	thread  chan []byte
	awake   atomic.Int32 // how often the thread was told to look for messages
}

func newMoving(t *testing.T) *moving {
	b, ch := privateBroker(t)
	b.usePrivateTopics()
	pace := movePace
	movePace = 0
	t.Cleanup(func() { movePace = pace })
	m := &moving{T: t, b: b, ch: ch, status: ipc.AgentStatus{State: "idle"}, thread: make(chan []byte, 1)}
	for i, text := range []string{"one", "two"} {
		in := messageFrom(guestTestGroup, guestTestOwner, int64(i+1), text)
		in.TopicID = topicPointer(t3TestTopic)
		if err := b.Queue.Append(queueRouteKey(t3TestTopic), in); err != nil {
			t.Fatal(err)
		}
	}
	return m
}

// hasThread gives the topic to a T3 thread, which has the web chat beside it.
func (m *moving) hasThread() {
	m.Helper()
	registerTestChannel(m.b, &webFakeChannel{fakeChannel: &fakeChannel{}, link: "https://device.example/auth#test-token"})
	m.b.mutateMappings(func(mf *mappings.MappingsFile) { mf.Channels["web"] = mappings.ChannelConfig{} })
	conn := connectThreadIn(m.T, m.b, "thread:1", "/work")
	recoverThread(m.T, conn, "thread:1")
	mustAttach(m.T, conn, ipc.AttachReq{Name: "c3", Group: "main"})
	mustAttach(m.T, conn, ipc.AttachReq{Expr: "+web"})
	go func() {
		for {
			raw, err := conn.ReadFrame()
			if err != nil {
				return
			}
			switch op, _ := ipc.PeekOp(raw); op {
			case ipc.OpAttached:
				m.thread <- raw
			case ipc.OpSessionAwake:
				m.awake.Add(1)
			}
		}
	}()
	standInRun(m.T, m.b, func(req ipc.T3Request) ipc.T3Answer {
		switch {
		case req.Action == ipc.T3Status:
			return ipc.T3Answer{Status: &m.status}
		case req.Action != ipc.T3Connect:
			return ipc.T3Answer{}
		case m.refusal != "":
			return ipc.T3Answer{Err: m.refusal}
		}
		var attached ipc.AttachedMsg
		if err := conn.WriteJSON(req.Attach); err != nil || json.Unmarshal(<-m.thread, &attached) != nil || !attached.OK {
			return ipc.T3Answer{Err: fmt.Sprint(err, attached.Err)}
		}
		if m.isLost {
			return ipc.T3Answer{Err: "T3 didn't answer in time"}
		}
		return ipc.T3Answer{}
	})
}

// taps taps a button of the list, waits until nothing moves any more, and returns what the list says then.
func (m *moving) taps(data string) string {
	m.Helper()
	before := len(m.ch.editCallsSnapshot())
	m.b.resolveMoveTap(MakeRouteKey("telegram", guestTestOwner, nil), &c3types.CallbackEvent{CallbackID: "cb", MessageID: 900, Actor: c3types.Sender{UserID: guestTestOwner}, Data: data})
	m.b.moving.Lock()
	defer m.b.moving.Unlock()
	if edits := m.ch.editCallsSnapshot(); len(edits) > before {
		return edits[len(edits)-1].Text
	}
	return ""
}

const moveC3 = "c3:move:-100:281"

// waits are the messages of both topics, each with the number of times it is in the first and in the second.
func (m *moving) waits() string {
	m.Helper()
	counts := map[string][2]int{}
	for i, key := range []RouteKey{t3TestTopic, privateTestTopic} {
		rows, err := m.b.Queue.PeekTracked(queueRouteKey(key), -1)
		if err != nil {
			m.Fatal(err)
		}
		for _, row := range rows {
			text := row.Inbound.Text[strings.LastIndex(row.Inbound.Text, "\n")+1:]
			count := counts[text]
			count[i]++
			counts[text] = count
		}
	}
	said := ""
	for _, text := range slices.Sorted(maps.Keys(counts)) {
		said += fmt.Sprint(text, counts[text], " ")
	}
	return said
}

const (
	atTheOld = "one[1 0] two[1 0] "
	atTheNew = "one[0 1] two[0 1] "
	atBoth   = "one[1 1] two[1 1] "
)

func (m *moving) holds(thread string) (chats []string) {
	for _, held := range m.b.Routes.Snapshot() {
		if held.Stub.Thread == thread {
			chats = append(chats, held.Key.Channel+" "+formatInt64(held.Key.ChatID))
		}
	}
	slices.Sort(chats)
	return chats
}

// movedOnce checks all that a finished move leaves.
func (m *moving) movedOnce(said string) {
	m.Helper()
	if !strings.HasPrefix(said, "✅ c3 is here now.\n") || strings.Contains(said, "❌") {
		m.Errorf("the list says %q", said)
	}
	if got := m.waits(); got != atTheNew {
		m.Errorf("messages: %q", got)
	}
	saved, err := mappings.Read(mustDefaultPath(m.T))
	if err != nil {
		m.Fatal(err)
	}
	raw, _ := json.Marshal([]any{saved.Mappings, saved.SessionAttachments, saved.SessionAttachmentsByCLI})
	if strings.Contains(string(raw), `"topic_id":281`) {
		m.Errorf("still remembered in the old topic: %s", raw)
	}
	if _, isThere := saved.LookupTopicByID("telegram", guestTestGroup, 281); isThere || len(saved.LookupTopicAcrossGroups("telegram", "c3")) != 1 {
		m.Errorf("topics: %+v", saved.Channels["telegram"].Topics)
	}
	links := map[string]int{}
	for _, sent := range m.ch.sendRepliesSnapshot() {
		if strings.Contains(sent.Text, "fetch_queue") {
			m.Errorf("a chat reads %q", sent.Text)
		}
		if strings.Contains(sent.Text, "link/") {
			links[fmt.Sprint(sent.ChatID, " ", topicOrZero(sent.TopicID), " ", sent.Text[strings.Index(sent.Text, "link/"):])]++
		}
	}
	if want := map[string]int{"42 101 link/-100/281": 1, "-100 281 link/42/101": 1}; !maps.Equal(links, want) {
		m.Errorf("links: %v, want %v", links, want)
	}
}

func TestATopicMovesWithItsThreadAndWhatWaits(t *testing.T) {
	m := newMoving(t)
	m.hasThread()
	m.status.Work = []ipc.AgentWork{{Title: "a dev server"}} // goes on in the thread
	m.movedOnce(m.taps(moveC3))
	if got := fmt.Sprint(m.holds("thread:1")); got != "[telegram 42 web 42]" {
		t.Errorf("the thread has %s", got)
	}
	waitUntil(t, "the thread to be told to look", func() bool { return m.awake.Load() == 1 })
	if said := m.taps(moveC3); !strings.HasPrefix(said, "Nothing moved.") || m.ch.created() != 1 || m.waits() != atTheNew {
		t.Errorf("a second tap: %q, %d topics made, %s", said, m.ch.created(), m.waits())
	}
}

func TestATopicWithoutASessionMovesAndItsSessionFollows(t *testing.T) {
	m := newMoving(t)
	standInRun(t, m.b, twoT3Threads)
	topic := int64(281)
	old := mappings.RouteRef{Channel: "telegram", ChatID: guestTestGroup, TopicID: &topic, Name: "c3", Group: "main"}
	m.b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.UpsertSessionAttachment("claude", "s1", mappings.SessionAttachment{Channel: "telegram", ChatID: guestTestGroup, TopicID: &topic, Name: "c3", Group: "main",
			LastAttachedAt: time.Now(), Routes: []mappings.RouteRef{old}, Output: &old})
	})
	m.movedOnce(m.taps(moveC3))
	stub := &Stub{CLI: "claude", PID: os.Getpid(), ConnID: 77}
	stub.SetStableSessionID("s1")
	if key, _, _, ok := m.b.recoverSession(stub); !ok || key != privateTestTopic {
		t.Errorf("the session that had it comes back to %v, %v", key, ok)
	}
	if folder := m.b.folderOf(privateTestTopic); !strings.HasSuffix(folder, "/shop") {
		t.Errorf("the topic's folder is %q", folder)
	}
}

// blockSaving has every save of mappings.json fail until undo.
func (m *moving) blockSaving() (undo func()) {
	path := mustDefaultPath(m.T)
	if err := errors.Join(os.Rename(path, path+".kept"), os.Mkdir(path, 0o700)); err != nil {
		m.Fatal(err)
	}
	return func() {
		if err := errors.Join(os.Remove(path), os.Rename(path+".kept", path)); err != nil {
			m.Fatal(err)
		}
	}
}

// Wherever a move stops, each message is somewhere, the topic is still on the list, and moving it again ends well.
func TestAStoppedMoveLosesNothingAndGoesOn(t *testing.T) {
	afterCopy := func(do func()) (undo func()) {
		drainTestHookAfterCopy = do
		return func() { drainTestHookAfterCopy = nil }
	}
	for name, stop := range map[string]struct {
		breaks         func(*moving) (undo func())
		waits          string
		hasMovedThread bool
	}{
		"topics are off": {func(m *moving) func() { m.ch.off = errors.New("off"); return func() { m.ch.off = nil } }, atTheOld, false},
		"Telegram makes no topic": {func(m *moving) func() {
			m.ch.createReturnErr = errors.New("no")
			return func() { m.ch.createReturnErr = nil }
		}, atTheOld, false},
		"the new topic isn't saved":  {(*moving).blockSaving, atTheOld, false},
		"the thread doesn't connect": {func(m *moving) func() { m.refusal = "no"; return func() { m.refusal = "" } }, atTheOld, false},
		"C3 dies with both copies":   {func(m *moving) func() { return afterCopy(func() { panic("a crash") }) }, atBoth, true},
		"no place for what waits yet": {func(m *moving) func() {
			m.b.Workers.Stop()
			q := m.b.Queue
			m.b.Queue = nil
			return func() {
				m.b.Queue = q
				m.b.Workers = NewWorkerPool(m.b.ctx, defaultWorkerIdle, m.b)
			}
		}, atTheOld, false},
	} {
		for _, hasThread := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, thread %v", name, hasThread), func(t *testing.T) {
				if name == "the thread doesn't connect" && !hasThread {
					t.Skip("nothing to connect")
				}
				m := newMoving(t)
				if hasThread {
					m.hasThread()
				} else {
					standInRun(t, m.b, twoT3Threads)
				}
				undo := stop.breaks(m)
				said := m.taps(moveC3)
				undo()
				if name != "C3 dies with both copies" && !strings.HasPrefix(said, "❌ c3 stays: ") {
					t.Errorf("the list says %q", said)
				}
				if got := m.waits(); got != stop.waits {
					t.Errorf("messages after the failure: %q, want %q", got, stop.waits)
				}
				if _, isHeld := m.b.Routes.Holder(privateTestTopic); isHeld != (stop.hasMovedThread && hasThread) {
					t.Errorf("a session has the new topic: %v", isHeld)
				}
				if topics := m.b.movableTopics(); !slices.ContainsFunc(topics, func(topic movable) bool { return topic.data == moveC3 }) {
					t.Errorf("no longer on the list: %+v", topics)
				}
				made := m.ch.created()
				if m.ch.createCalls = nil; made == 1 && name != "Telegram makes no topic" {
					m.ch.createCalls = make([]createCall, 1) // a second one would get another number
				}
				m.movedOnce(m.taps(moveC3))
				if hasThread {
					waitUntil(t, "the thread to be told to look", func() bool { return m.awake.Load() == 1 })
				}
			})
		}
	}
}

// The list and the messages are right at once, and after a restart another move puts the rest right.
func TestAMoveWhoseEndIsNotSavedCanBeRepeated(t *testing.T) {
	m := newMoving(t)
	m.hasThread()
	undo := func() {}
	drainTestHookAfterCopy = func() { undo = m.blockSaving() }
	said := m.taps(moveC3)
	drainTestHookAfterCopy = nil
	undo()
	if !strings.HasPrefix(said, "✅ c3 is here now.") || m.waits() != atTheNew {
		t.Fatalf("%q, %s", said, m.waits())
	}
	saved, err := mappings.Read(mustDefaultPath(t))
	if err != nil {
		t.Fatal(err)
	}
	m.b.SetMappings(saved) // as after a restart
	m.ch.mu.Lock()
	m.ch.replyCalls = nil
	m.ch.mu.Unlock()
	m.movedOnce(m.taps(moveC3))
	if got := m.ch.created(); got != 1 {
		t.Errorf("%d topics made", got)
	}
}

func TestAnAnswerThatGetsLostIsNoFailure(t *testing.T) {
	m := newMoving(t)
	m.hasThread()
	m.isLost = true
	m.movedOnce(m.taps(moveC3))
}

func TestATopicStaysWhileItIsInUse(t *testing.T) {
	stays := func(m *moving, why string) {
		m.Helper()
		if said := m.taps(moveC3); !strings.HasPrefix(said, "❌ c3 stays: ") || !strings.Contains(said, why) {
			m.Errorf("the list says %q, want %q", said, why)
		}
		if m.waits() != atTheOld || m.ch.created() != 0 {
			m.Errorf("%s, and %d topics made", m.waits(), m.ch.created())
		}
	}
	m := newMoving(t)
	m.hasThread()
	for _, status := range []ipc.AgentStatus{{State: "working"}, {State: "idle", NeedsUser: true}} {
		m.status = status
		stays(m, "works or waits")
	}
	m.status = ipc.AgentStatus{State: "idle", HasUnsent: true}
	stays(m, "owes that chat an answer")
	m.status = ipc.AgentStatus{State: "idle"}
	rows, _ := m.b.Queue.PeekTracked(queueRouteKey(t3TestTopic), -1)
	stub, _ := m.b.Routes.Holder(t3TestTopic)
	m.b.attempts.open(attemptRecord{Token: "token", Route: t3TestTopic, Transport: "channel", Holder: shadowHolder(stub), Members: []attemptMember{{ID: rows[0].RecordID, Revision: rowRevision(rows[0])}}}, time.Now())
	stays(m, "on its way")

	m = newMoving(t)
	if answer := attaches(t, m.b, ipc.AttachReq{Name: "c3", Group: "main"}); !answer.OK {
		t.Fatal(answer.Err)
	}
	stays(m, "Claude Code has it")

	stays(newMoving(t), "adapter for T3 isn't running")

	m = newMoving(t)
	if err := t3.SetOn(false); err != nil {
		t.Fatal(err)
	}
	in := messageFrom(guestTestGroup, guestTestOwner, 3, "")
	in.TopicID, in.Attachments = topicPointer(t3TestTopic), []c3types.Attachment{{Kind: "voice", FileID: "f"}}
	if _, err := m.b.Queue.AppendTracked(queueRouteKey(t3TestTopic), in, "f"); err != nil {
		t.Fatal(err)
	}
	if said := m.taps(moveC3); !strings.Contains(said, "voice note") {
		t.Errorf("the list says %q", said)
	}
}

func TestTopicsOfTheSameNameStayApart(t *testing.T) {
	for _, hasThread := range []bool{true, false} {
		m := newMoving(t)
		if hasThread {
			m.hasThread()
		} else if err := t3.SetOn(false); err != nil {
			t.Fatal(err)
		}
		m.b.mutateMappings(func(mf *mappings.MappingsFile) {
			mf.UpsertTopic("telegram", mappings.Topic{ChatID: guestTestOwner, TopicID: 101, Name: "c3", Group: "private"})
		})
		if said := m.taps(moveC3); !strings.Contains(said, "another topic of that name") || m.waits() != atTheOld || m.ch.created() != 0 {
			t.Errorf("into a project of the private chat, thread %v: %q, %s", hasThread, said, m.waits())
		}
	}

	m := newMoving(t)
	if err := t3.SetOn(false); err != nil {
		t.Fatal(err)
	}
	m.b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.UpsertTopic("telegram", mappings.Topic{ChatID: guestTestGroup, TopicID: 5, Name: "c3", Group: "main"})
	})
	if said := m.taps("c3:move:-100:5"); !strings.HasPrefix(said, "✅ c3 is here now.") {
		t.Fatal(said)
	}
	if said := m.taps(moveC3); !strings.Contains(said, "another topic of that name") || m.waits() != atTheOld {
		t.Errorf("two groups' topics: %q, %s", said, m.waits())
	}
}

// The owner can rename or delete the new topic before the move is tried again.
func TestAnotherTryFindsItsTopic(t *testing.T) {
	stopped := func() *moving {
		m := newMoving(t)
		if err := t3.SetOn(false); err != nil {
			t.Fatal(err)
		}
		drainTestHookAfterCopy = func() { panic("a crash") }
		m.taps(moveC3)
		drainTestHookAfterCopy = nil
		return m
	}
	m := stopped()
	NewBrokerHost(m.b, "telegram").NameTopic(guestTestOwner, 101, "renamed", guestTestOwner)
	if said := m.taps(moveC3); !strings.HasPrefix(said, "✅ c3 is here now.") || m.ch.created() != 1 || m.waits() != atTheNew {
		t.Errorf("a renamed topic: %q, %d made, %s", said, m.ch.created(), m.waits())
	}

	m = stopped()
	m.ch.validateErr = errors.New("no network")
	if said := m.taps(moveC3); !strings.Contains(said, "no network") || m.ch.created() != 1 {
		t.Errorf("nobody knows whether it is there: %q, %d made", said, m.ch.created())
	}
	m.ch.validateErr = fmt.Errorf("thread not found: %w", channel.ErrRefused)
	said := m.taps(moveC3)
	_, isListed := m.b.Mappings().LookupTopicByID("telegram", guestTestOwner, 101)
	if topic, _ := m.b.Mappings().LookupTopicInGroup("telegram", "private", "c3"); !strings.HasPrefix(said, "✅ c3 is here now.") || topic.TopicID != 102 || isListed {
		t.Errorf("a deleted topic: %q, now %+v, still listed %v", said, topic, isListed)
	}
}

func TestASleepingThreadMovesInItsSleep(t *testing.T) {
	m := newMoving(t)
	m.hasThread()
	stub, _ := m.b.Routes.Holder(t3TestTopic)
	if _, err := m.b.changeSleep(stub, func(record *sleepRecord) bool { record.Since = time.Now(); return true }); err != nil || !m.b.isAsleep(stub) {
		t.Fatalf("it is awake: %v", err)
	}
	m.movedOnce(m.taps(moveC3))
	if !m.b.isAsleep(stub) || m.awake.Load() != 0 {
		t.Error("the move woke it")
	}
}

func TestTheOutcomeSaysThatWatchesStay(t *testing.T) {
	for count, want := range map[int]string{1: "✅ c3 is here now. Its watch stays there.\n", 2: "✅ c3 is here now. 2 watches stay there.\n"} {
		m := newMoving(t)
		if err := t3.SetOn(false); err != nil {
			t.Fatal(err)
		}
		for range count {
			if _, err := m.b.watches.add(watch{Chat: t3TestTopic, At: time.Now().Add(time.Hour)}); err != nil {
				t.Fatal(err)
			}
		}
		if said := m.taps(moveC3); !strings.HasPrefix(said, want) {
			t.Errorf("the list says %q", said)
		}
	}
}

// Telegram takes about one message a second, and may take none for a while.
func TestAMessageDuringTheMoveComesAlong(t *testing.T) {
	m := newMoving(t)
	m.hasThread()
	drainTestHookAfterCopy = func() {
		drainTestHookAfterCopy = nil
		late := messageFrom(guestTestGroup, guestTestOwner, 99, "zlate")
		late.TopicID = topicPointer(t3TestTopic)
		if err := m.b.Queue.Append(queueRouteKey(t3TestTopic), late); err != nil {
			t.Error(err)
		}
	}
	m.taps(moveC3)
	if got := m.waits(); got != atTheNew+"zlate[0 1] " {
		t.Errorf("messages: %q", got)
	}
	waitUntil(t, "the thread to be told of both", func() bool { return m.awake.Load() == 2 })
}

// The thread can begin something while Telegram makes the topic.
func TestAMoveLooksAgainBeforeItConnects(t *testing.T) {
	m := newMoving(t)
	m.hasThread()
	m.ch.onCreate = func() { m.status.State = "working" }
	if said := m.taps(moveC3); !strings.Contains(said, "works or waits") || len(m.holds("thread:1")) != 2 || m.waits() != atTheOld {
		t.Errorf("%q, %s", said, m.waits())
	}
	if holder, _ := m.b.Routes.Holder(t3TestTopic); holder == nil {
		t.Error("the thread left its topic")
	}
}

func TestAMoveTapCountsOnlyInTheOwnersChatWithTopics(t *testing.T) {
	m := newMoving(t)
	if err := t3.SetOn(false); err != nil {
		t.Fatal(err)
	}
	m.b.resolveMoveTap(t3TestTopic, &c3types.CallbackEvent{CallbackID: "cb", MessageID: 901, Actor: c3types.Sender{UserID: guestTestOwner}, Data: moveC3})
	m.b.moving.Lock()
	m.b.moving.Unlock()
	m.b.mutateMappings(func(mf *mappings.MappingsFile) { delete(mf.Channels["telegram"].Groups, "private") })
	if said := m.taps(moveC3); said != "" || len(m.ch.editCallsSnapshot()) != 0 || m.ch.created() != 0 || m.waits() != atTheOld {
		t.Errorf("%q, %d topics made, %s", said, m.ch.created(), m.waits())
	}
}

func TestAMoveOfManyIsPacedAndItsOutcomeArrives(t *testing.T) {
	m := newMoving(t)
	if err := t3.SetOn(false); err != nil {
		t.Fatal(err)
	}
	m.b.mutateMappings(func(mf *mappings.MappingsFile) {
		clear(mf.Mappings)
		for id := range int64(3) {
			mf.UpsertTopic("telegram", mappings.Topic{ChatID: guestTestGroup, TopicID: id + 1, Name: fmt.Sprint("p", id), Group: "main"})
			mf.Mappings[fmt.Sprint("/", id)] = mappings.Mapping{Channel: "telegram", ChatID: guestTestGroup, TopicID: id + 1, LastAttachedAt: time.Now().Add(-time.Duration(id) * time.Hour)}
		}
	})
	movePace, m.ch.editErr, m.ch.busy = 50*time.Millisecond, errors.New("Too Many Requests"), 2
	start := time.Now()
	m.taps(moveAllInUse)
	if took := time.Since(start); took < 2*movePace+3*5*movePace {
		t.Errorf("all was done in %v", took)
	}
	shown := []string{}
	for _, edit := range m.ch.editCallsSnapshot() {
		shown = append(shown, strings.SplitN(edit.Text, "\n", 2)[0])
	}
	if got := strings.Join(shown, "|"); got != "Moving… 1 of 3. If this stops, send /private again.|Moving… 2 of 3. If this stops, send /private again.|Moving… 3 of 3. If this stops, send /private again.|✅ p0 is here now." {
		t.Errorf("the list showed %s", got)
	}
	replies := m.ch.sendRepliesSnapshot()
	if last := replies[len(replies)-1]; !strings.HasPrefix(last.Text, "✅ p0 is here now.\n✅ p1 is here now.\n✅ p2 is here now.\n") || last.ChatID != guestTestOwner || len(last.Buttons) != 2 {
		t.Errorf("the last message: %+v", last)
	}
}

func TestTheListHasTheOwnersTopicsByLastUse(t *testing.T) {
	m := newMoving(t)
	if err := t3.SetOn(false); err != nil {
		t.Fatal(err)
	}
	used := func(topic int64, days int) mappings.Mapping {
		return mappings.Mapping{Channel: "telegram", ChatID: guestTestGroup, TopicID: topic, LastAttachedAt: time.Now().Add(-time.Duration(days) * 24 * time.Hour)}
	}
	m.b.mutateMappings(func(mf *mappings.MappingsFile) {
		clear(mf.Mappings)
		for id, name := range map[int64]string{1: "old", 2: "fresh", 3: "recent"} {
			mf.UpsertTopic("telegram", mappings.Topic{ChatID: guestTestGroup, TopicID: id, Name: name, Group: "main"})
		}
		mf.UpsertTopic("telegram", mappings.Topic{ChatID: -300, TopicID: 1, Name: "guests", Group: "guests"})
		mf.AddGuestGroup(-300)
		mf.Mappings["/a"], mf.Mappings["/b"], mf.Mappings["/c"] = used(1, 40), used(2, 1), used(3, 5)
	})
	list := saysPrivate(t, m.b, m.ch, guestTestOwner, guestTestOwner, nil)
	labels := []string{}
	for _, row := range list.Buttons {
		labels = append(labels, row[0].Text)
	}
	if got := strings.Join(labels, "|"); got != "Move all that were used in the last 30 days|fresh · 1 day ago|recent · 5 days ago|old · 40 days ago|c3" {
		t.Errorf("the list: %s", got) // feature-x is in a group that C3 doesn't let in
	}
	m.b.resolveMoveTap(MakeRouteKey("telegram", guestTestOwner, nil), &c3types.CallbackEvent{CallbackID: "cb", MessageID: 900, Actor: c3types.Sender{UserID: guestTestSecondOperator}, Data: moveAllInUse})
	if !m.b.moving.TryLock() {
		t.Fatal("somebody else's tap moves topics")
	}
	m.b.moving.Unlock()
	if said := m.taps(moveAllInUse); !strings.HasPrefix(said, "✅ fresh is here now.\n✅ recent is here now.\n\n") || m.waits() != atTheOld {
		t.Errorf("all in use: %q", said)
	}
	if len(m.b.movableTopics()) != 2 {
		t.Errorf("left: %+v", m.b.movableTopics())
	}
}
