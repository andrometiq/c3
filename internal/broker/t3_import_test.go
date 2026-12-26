package broker

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

const (
	terminalID     = "0b7c-41"
	threadOfClaude = ipc.T3SessionThread + "claude:" + terminalID
	goOnButton     = "⤴ Go on in T3 with this session =session0"
)

// sessionTest is a topic whose last session was one of Claude Code in a terminal.
type sessionTest struct {
	*Broker
	ch       *fakeChannel
	taps     *permFakeChannel
	requests chan ipc.T3Request // but for those that list the threads
	answer   func(ipc.T3Request) ipc.T3Answer
	leftAt   time.Time
}

func newSessionTest(t *testing.T) *sessionTest {
	t.Helper()
	b, _ := t3Broker(t)
	taps := &permFakeChannel{fakeChannel: fakeChannel{caps: &c3types.Capabilities{Channel: "telegram", EditMessages: true, InlineKeyboards: true}, replyReturnID: 900}}
	b.chMu.Lock()
	b.channels["telegram"] = &channelRegistration{Channel: taps}
	b.chMu.Unlock()
	x := &sessionTest{Broker: b, ch: &taps.fakeChannel, taps: taps, requests: make(chan ipc.T3Request, 10), leftAt: time.Now().Add(-time.Second),
		answer: func(ipc.T3Request) ipc.T3Answer { return ipc.T3Answer{Text: "Use it in one place at a time."} }}
	x.remember("claude", terminalID, x.leftAt, nil)
	standInRun(t, b, func(req ipc.T3Request) ipc.T3Answer {
		if req.Action == ipc.T3Threads {
			list := twoT3Threads(req)
			list.CanImport = true
			return list
		}
		x.requests <- req
		return x.answer(req)
	})
	return x
}

// remember has the broker know a session that had the topic.
func (x *sessionTest) remember(agent, id string, leftAt time.Time, edit func(*mappings.SessionAttachment)) {
	record := mappings.SessionAttachment{Channel: "telegram", ChatID: guestTestGroup, TopicID: topicPointer(t3TestTopic), Name: "shop", CWD: "/work/shop", LastAttachedAt: leftAt}
	if edit != nil {
		edit(&record)
	}
	x.mutateMappings(func(mf *mappings.MappingsFile) { mf.UpsertSessionAttachment(agent, id, record) })
}

func (x *sessionTest) record(t *testing.T) mappings.SessionAttachment {
	t.Helper()
	record, isThere := x.Mappings().LookupSessionAttachment("claude", terminalID)
	if !isThere {
		t.Fatal("the terminal's record is gone")
	}
	return record
}

// inTerminal is a session of a program in a terminal, which has the chat.
func (x *sessionTest) inTerminal(agent, id string, pid int, chat RouteKey) *Stub {
	stub := &Stub{CLI: agent, PID: pid, ConnID: uint64(900 + chat.TopicID), CWD: "/work/live"}
	stub.SetStableSessionID(id)
	x.Routes.Claim(chat, stub)
	stub.AddRoute(chat)
	return stub
}

func (x *sessionTest) tap(card c3types.ReplyArgs, choice string) (alert string) {
	before := len(x.taps.answersSnapshot())
	tapT3(x.Broker, card, choice, guestTestOwner, 900)
	if answers := x.taps.answersSnapshot(); len(answers) > before && answers[len(answers)-1].ShowAlert {
		return answers[len(answers)-1].Text
	}
	return ""
}

func (x *sessionTest) waitForCard(t *testing.T, start string) string {
	t.Helper()
	waitUntil(t, "the card to say "+start, func() bool { return strings.HasPrefix(lastEdit(x.ch), start) })
	return lastEdit(x.ch)
}

func (x *sessionTest) asksNothing(t *testing.T) {
	t.Helper()
	time.Sleep(20 * time.Millisecond)
	if len(x.requests) != 0 {
		t.Errorf("the adapter was asked for %+v", <-x.requests)
	}
}

func TestATopicsTerminalSessionGoesOnInT3(t *testing.T) {
	x := newSessionTest(t)
	card := sendT3(t, x.Broker, x.ch)
	if !strings.HasPrefix(t3Labels(card.Buttons), goOnButton+"|") {
		t.Fatalf("buttons: %s", t3Labels(card.Buttons))
	}
	x.tap(card, "session0")
	want := "Go on in T3 with this topic's Claude Code session?\n\nshop · connected " + x.leftAt.Format("15:04") +
		"\nIt keeps its whole memory. In T3 it works on Auto, whatever it had in the terminal. What waits here goes in. T3's window won't show the old messages.\n\nClose it in the terminal first."
	edits := x.ch.editCallsSnapshot()
	if page := edits[len(edits)-1]; page.Text != want || t3Labels(page.Buttons) != "It is closed, go on =closed0|‹ Back =start" {
		t.Errorf("the page: %q with %s", page.Text, t3Labels(page.Buttons))
	}
	x.tap(card, "closed0")
	if got := x.waitForCard(t, "✅"); got != "✅ Connected to this topic's Claude Code session.\nUse it in one place at a time." {
		t.Errorf("the result: %q", got)
	}
	req := <-x.requests
	if req.Action != ipc.T3Import || req.Session == nil || *req.Session != (ipc.T3Session{Agent: "claude", ID: terminalID, Folder: "/work/shop"}) || req.IsSure || req.ThreadID != "" {
		t.Errorf("asked for %+v, %+v", req, req.Session)
	}
	if req.Attach == nil || *req.Attach.TopicID != 281 || req.Attach.Steal {
		t.Errorf("claims with %+v", req.Attach)
	}
}

func TestWhichSessionsCanGoOnInT3(t *testing.T) {
	ago := func(days int) time.Time { return time.Now().Add(-time.Duration(days) * 24 * time.Hour) }
	forget := func(x *sessionTest) {
		x.mutateMappings(func(mf *mappings.MappingsFile) { mf.SessionAttachmentsByCLI = nil })
	}
	const terminals = "claude 0b7c-41 /work/shop"
	other := t3TestTopic
	other.TopicID++
	for name, test := range map[string]struct {
		edit func(*testing.T, *sessionTest)
		want string // agent, id and folder of each; "" for no button
	}{
		"one of Claude Code": {nil, terminals},
		"the newest of each": {func(_ *testing.T, x *sessionTest) {
			x.remember("codex", "older", ago(2), nil)
			x.remember("codex", "newer", time.Now(), nil)
			x.remember("claude", "old", ago(1), nil)
		}, "codex newer /work/shop|" + terminals},
		"Claude's is the newest": {func(_ *testing.T, x *sessionTest) { x.remember("codex", "older", ago(2), nil) }, terminals + "|codex older /work/shop"},
		"the topic beside a board": {func(_ *testing.T, x *sessionTest) {
			forget(x)
			x.remember("claude", "two", ago(1), func(record *mappings.SessionAttachment) {
				record.Routes = []mappings.RouteRef{{Channel: "telegram", ChatID: guestTestGroup, TopicID: topicPointer(t3TestTopic)}, {Channel: channel.BoardChannelName, ChatID: 1}}
				record.Channel, record.ChatID, record.TopicID = channel.BoardChannelName, 1, nil
			})
		}, "claude two /work/shop"},
		"one that is here now": {func(_ *testing.T, x *sessionTest) {
			x.remember("codex", "live", ago(3), nil)
			x.remember("codex", "newer", ago(0), nil)
			x.inTerminal("codex", "live", os.Getpid(), t3TestTopic)
		}, "codex live /work/live|" + terminals},
		"one whose program ended": {func(t *testing.T, x *sessionTest) { x.inTerminal("claude", terminalID, deadPID(t), t3TestTopic) }, terminals},
		"another agent took the topic": {func(_ *testing.T, x *sessionTest) {
			x.remember("claude", terminalID, ago(0), func(record *mappings.SessionAttachment) { record.Detached = true })
		}, terminals},
		"it did so 31 days ago": {func(_ *testing.T, x *sessionTest) {
			x.remember("claude", terminalID, ago(31), func(record *mappings.SessionAttachment) { record.Detached = true })
		}, ""},
		"31 days ago": {func(_ *testing.T, x *sessionTest) { x.remember("claude", terminalID, ago(31), nil) }, ""},
		"of another topic": {func(_ *testing.T, x *sessionTest) {
			x.remember("claude", terminalID, ago(0), func(record *mappings.SessionAttachment) { record.TopicID = topicPointer(other) })
		}, ""},
		"one of Antigravity":  {func(_ *testing.T, x *sessionTest) { x.remember("agy", "a", ago(1), nil) }, terminals + "|agy a /work/shop"},
		"Antigravity is here": {func(_ *testing.T, x *sessionTest) { x.inTerminal("agy", "a", os.Getpid(), t3TestTopic) }, "agy a /work/live|" + terminals},
		"one of Grok":         {func(_ *testing.T, x *sessionTest) { forget(x); x.remember("grok", "a", ago(0), nil) }, ""},
		"Grok is here":        {func(_ *testing.T, x *sessionTest) { x.inTerminal("grok", "a", os.Getpid(), t3TestTopic) }, terminals},
		"one without a name":  {func(_ *testing.T, x *sessionTest) { x.inTerminal("claude", "", os.Getpid(), t3TestTopic) }, ""},
		"a thread has the chat": {func(_ *testing.T, x *sessionTest) {
			x.Routes.Claim(t3TestTopic, &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 71, Thread: threadOfClaude})
		}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			x := newSessionTest(t)
			if test.edit != nil {
				test.edit(t, x)
			}
			var got []string
			for _, session := range x.sessionsForT3(t3TestTopic) {
				got = append(got, session.Agent+" "+session.ID+" "+session.Folder)
			}
			if strings.Join(got, "|") != test.want {
				t.Errorf("found %q, want %q", got, test.want)
			}
			if hasButton := strings.Contains(t3Labels(sendT3(t, x.Broker, x.ch).Buttons), "⤴"); hasButton != (test.want != "") {
				t.Errorf("the button is there: %v", hasButton)
			}
		})
	}
	t.Run("T3 can't", func(t *testing.T) {
		b, ch := t3Broker(t)
		(&sessionTest{Broker: b}).remember("claude", terminalID, time.Now(), nil)
		standInRun(t, b, twoT3Threads)
		card := sendT3(t, b, ch)
		if strings.Contains(t3Labels(card.Buttons), goOnButton) {
			t.Error("the button is there")
		}
		if tapT3(b, card, "closed0", guestTestOwner, 900); len(ch.editCallsSnapshot()) != 0 {
			t.Errorf("a choice that the card never offered: %s", lastEdit(ch))
		}
	})
}

func TestWithSeveralSessionsTheOperatorChooses(t *testing.T) {
	x := newSessionTest(t)
	leftAt := time.Now().Add(-72 * time.Hour)
	x.remember("codex", "two", leftAt, func(record *mappings.SessionAttachment) { record.CWD, record.Detached = "/work/till", true })
	page := func(card c3types.ReplyArgs, choice string) (text, labels string) {
		x.tap(card, choice)
		edits := x.ch.editCallsSnapshot()
		return edits[len(edits)-1].Text, t3Labels(edits[len(edits)-1].Buttons)
	}
	card := sendT3(t, x.Broker, x.ch)
	if got := t3Labels(card.Buttons); !strings.HasPrefix(got, "⤴ Go on in T3 with a session =sessions|") {
		t.Fatalf("buttons: %s", got)
	}
	want := "Claude Code · shop · " + x.leftAt.Format("15:04") + " =session0|Codex · till · " + leftAt.Format("2 Jan 15:04") + " =session1|‹ Back =start"
	if text, labels := page(card, "sessions"); text != "Which session should go on in T3?" || labels != want {
		t.Errorf("the list: %q with %s", text, labels)
	}
	if text, labels := page(card, "session1"); !strings.HasPrefix(text, "Go on in T3 with this topic's Codex session?\n\ntill · connected ") || labels != "It is closed, go on =closed1|‹ Back =sessions" {
		t.Errorf("the page: %q with %s", text, labels)
	}
	page(card, "session0") // a tap counts for the page that it was on
	x.answer = func(req ipc.T3Request) ipc.T3Answer { return ipc.T3Answer{IsRecent: !req.IsSure} }
	x.tap(card, "closed1")
	x.waitForCard(t, "It was used a minute ago.")
	edits := x.ch.editCallsSnapshot()
	card.Buttons = edits[len(edits)-1].Buttons
	x.tap(card, "sure")
	x.waitForCard(t, "✅ Connected to this topic's Codex session.")
	for _, isSure := range []bool{false, true} {
		if req := <-x.requests; req.IsSure != isSure || *req.Session != (ipc.T3Session{Agent: "codex", ID: "two", Folder: "/work/till"}) {
			t.Errorf("asked for %+v, %+v", req, req.Session)
		}
	}
}

// T3's Antigravity gets a copy, so the terminal and T3 don't get in each other's way later. Only while it is copied nobody
// may write.
func TestAnAntigravitySessionGoesOnAsACopy(t *testing.T) {
	x := newSessionTest(t)
	x.mutateMappings(func(mf *mappings.MappingsFile) { mf.SessionAttachmentsByCLI = nil })
	stub := x.inTerminal("agy", "a", os.Getpid(), t3TestTopic)
	card := sendT3(t, x.Broker, x.ch)
	x.tap(card, "session0")
	if got := lastEdit(x.ch); !strings.Contains(got, "\nT3 works on a copy. What happens there doesn't come back to the terminal.\n") {
		t.Errorf("the page: %q", got)
	}
	if got := x.tap(card, "closed0"); got != t3AnswerStillOpen {
		t.Errorf("while it is open: %q", got)
	}
	stub.PID = deadPID(t)
	x.tap(card, "closed0")
	x.waitForCard(t, "✅ Connected to this topic's Antigravity session.")
	<-x.requests

	x.inThread(ipc.T3SessionThread+"agy:a", t3TestTopic, nil)
	other := t3TestTopic
	other.TopicID++
	x.takeBackFromT3(x.inTerminal("agy", "a", os.Getpid(), other), true)
	x.asksNothing(t)
}

// The other agent is at work in the topic, and the card says that it loses it.
func TestASessionGoesOnWhereAnotherAgentIs(t *testing.T) {
	x := newSessionTest(t)
	x.inTerminal("codex", "live", os.Getpid(), t3TestTopic)
	card := sendT3(t, x.Broker, x.ch)
	if !strings.Contains(card.Text, "Codex has it now and loses it to the thread you pick.") {
		t.Errorf("the card: %q", card.Text)
	}
	if got := x.tap(card, "closed0"); got != t3AnswerStillOpen {
		t.Errorf("the one that is here: %q", got)
	}
	x.tap(card, "closed1")
	x.waitForCard(t, "✅ Connected to this topic's Claude Code session.")
	if req := <-x.requests; req.Session.ID != terminalID || !req.Attach.Steal {
		t.Errorf("asked for %+v, %+v", req.Session, req.Attach)
	}
}

// Nothing may be asked of the adapter while the conversation is open in a terminal, wherever that is.
func TestAnOpenSessionDoesNotGoOnInT3(t *testing.T) {
	other := t3TestTopic
	other.TopicID++
	for name, chat := range map[string]RouteKey{"here": t3TestTopic, "in another topic": other} {
		t.Run(name, func(t *testing.T) {
			x := newSessionTest(t)
			stub := x.inTerminal("claude", terminalID, os.Getpid(), chat)
			card := sendT3(t, x.Broker, x.ch)
			x.tap(card, "session0")
			if got := x.tap(card, "closed0"); got != t3AnswerStillOpen {
				t.Errorf("the tap is answered with %q", got)
			}
			x.asksNothing(t)
			stub.PID = deadPID(t)
			if got := x.tap(card, "closed0"); got != "" { // the card stayed
				t.Errorf("then with %q", got)
			}
			x.waitForCard(t, "✅")
			if record := x.record(t); record.Detached {
				t.Error("the terminal's record has ended, so it wouldn't get its topic back")
			}
			if holder, isHeld := x.Routes.Holder(t3TestTopic); isHeld { // the thread would take the topic from it, and that ends its record
				t.Errorf("the topic is still held by %s", holder.identity())
			}
		})
	}
	t.Run("without a chat", func(t *testing.T) {
		x := newSessionTest(t)
		x.mutateMappings(func(mf *mappings.MappingsFile) { mf.AutoAttachOnResume = boolPtr(false) })
		card := sendT3(t, x.Broker, x.ch)
		_, done, _ := recoverViaPeer(t, x.Broker, "/work/shop", terminalID)
		defer done()
		if got := x.tap(card, "closed0"); got != t3AnswerStillOpen {
			t.Errorf("the tap is answered with %q", got)
		}
		x.asksNothing(t)
	})
	t.Run("another agent's session with the same id", func(t *testing.T) {
		x := newSessionTest(t)
		x.inTerminal("codex", terminalID, os.Getpid(), other)
		if got := x.tap(sendT3(t, x.Broker, x.ch), "closed0"); got != "" {
			t.Errorf("the tap is answered with %q", got)
		}
		x.waitForCard(t, "✅")
	})
	t.Run("opened after the tap", func(t *testing.T) {
		x := newSessionTest(t)
		x.sendCardAndConnect(t, func(card *t3Card) (ipc.T3Request, string) {
			req, name, _ := card.pick("closed0")
			x.inTerminal("claude", terminalID, os.Getpid(), other)
			return req, name
		})
		x.waitForCard(t, "❌ Not connected: this conversation is open in a terminal.")
		x.asksNothing(t)
	})
	t.Run("another session has the chat meanwhile", func(t *testing.T) {
		x := newSessionTest(t)
		card := sendT3(t, x.Broker, x.ch)
		x.inTerminal("codex", "new", os.Getpid(), t3TestTopic)
		x.tap(card, "closed0")
		x.waitForCard(t, "⌛ Not connected: another session took this chat since.")
		x.asksNothing(t)
	})
}

func (x *sessionTest) sendCardAndConnect(t *testing.T, pick func(*t3Card) (ipc.T3Request, string)) {
	t.Helper()
	sent := sendT3(t, x.Broker, x.ch)
	id, _, _ := strings.Cut(strings.TrimPrefix(sent.Buttons[0][0].Data, t3CardPrefix), ":")
	card := x.t3CardOf(id)
	card.mu.Lock() // it is there once it was sent
	card.mu.Unlock()
	req, name := pick(card)
	x.connectT3(card, req, name)
}

// Only the adapter can tell which conversation a thread is in, so it gets the sessions that are open.
func TestTheAdapterHearsWhatIsOpenInTerminals(t *testing.T) {
	x := newSessionTest(t)
	other := t3TestTopic
	x.inTerminal("claude", terminalID, os.Getpid(), other)
	other.TopicID++
	x.inTerminal("codex", "two", os.Getpid(), other)
	other.TopicID++
	x.inTerminal("codex", "gone", deadPID(t), other)
	other.TopicID++
	x.inTerminal("agy", "three", os.Getpid(), other)
	want := []ipc.T3Session{{Agent: "claude", ID: terminalID}, {Agent: "codex", ID: "two"}}
	isWanted := func(got []ipc.T3Session) bool {
		return len(got) == 2 && slices.Contains(got, want[0]) && slices.Contains(got, want[1])
	}
	x.sendCardAndConnect(t, func(*t3Card) (ipc.T3Request, string) {
		return ipc.T3Request{Action: ipc.T3Connect, ThreadID: "thread:1"}, "“it”"
	})
	if req := <-x.requests; !isWanted(req.Open) {
		t.Errorf("a pick: %+v", req.Open)
	}

	other.TopicID++
	thread := &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 71, Thread: "thread:1"}
	x.Routes.Claim(other, thread)
	thread.AddRoute(other)
	if got := x.recovers(t, thread, "thread:1"); !isWanted(got.InTerminals) {
		t.Errorf("a thread that has a chat: %+v", got)
	}
	if got := x.recovers(t, &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 72, Thread: "thread:2"}, "thread:2"); got.InTerminals != nil {
		t.Errorf("a thread without one: %+v", got)
	}
	other.TopicID++
	if got := x.recovers(t, x.inTerminal("grok", "x", os.Getpid(), other), "x"); got.InTerminals != nil {
		t.Errorf("a terminal: %+v", got)
	}
}

// recovers is the broker's answer to a connection that says who it is.
func (x *sessionTest) recovers(t *testing.T, stub *Stub, id string) (answer ipc.RecoverSessionResp) {
	t.Helper()
	return x.recoversIn(t, stub, id, 1)
}

// recoversIn is recovers for an answer that comes in several.
func (x *sessionTest) recoversIn(t *testing.T, stub *Stub, id string, count int, between ...func(ipc.RecoverSessionResp)) (answer ipc.RecoverSessionResp) {
	t.Helper()
	peer, conn := net.Pipe()
	defer peer.Close()
	defer conn.Close()
	go x.handleRecoverSession(ipc.NewConn(conn), stub, []byte(`{"stable_session_id":"`+id+`"}`), nil)
	reader := ipc.NewConn(peer)
	for n := range count {
		answer = ipc.RecoverSessionResp{}
		if err := json.Unmarshal(readOp(t, reader, ipc.OpRecoverSessionResult), &answer); err != nil {
			t.Fatal(err)
		}
		if n < len(between) {
			between[n](answer)
		}
	}
	return answer
}

func TestASessionUsedAMomentAgoIsAskedAboutOnce(t *testing.T) {
	x := newSessionTest(t)
	card := sendT3(t, x.Broker, x.ch)
	if x.tap(card, "sure"); len(x.ch.editCallsSnapshot()) != 0 {
		t.Errorf("sure before the question: %s", lastEdit(x.ch))
	}
	id, _, _ := strings.Cut(strings.TrimPrefix(card.Buttons[0][0].Data, t3CardPrefix), ":")
	made := x.t3CardOf(id)
	x.answer = func(req ipc.T3Request) ipc.T3Answer {
		if !req.IsSure {
			made.mu.Lock() // the look took so long that the card's time is up
			made.expireAt = time.Now().Add(-time.Second)
			made.mu.Unlock()
		}
		return ipc.T3Answer{IsRecent: !req.IsSure}
	}
	x.tap(card, "closed0")
	x.waitForCard(t, "It was used a minute ago. Is it closed? Two programs at once would split the conversation.")
	edits := x.ch.editCallsSnapshot()
	if got := t3Labels(edits[len(edits)-1].Buttons); got != "Yes, it is closed =sure|‹ Back =start" {
		t.Errorf("buttons: %s", got)
	}
	if got := x.tap(card, "sure"); got != t3AnswerGone { // a tap from before the question
		t.Errorf("the card's old id still counts: %q", got)
	}
	card.Buttons = edits[len(edits)-1].Buttons
	x.tap(card, "sure")
	x.waitForCard(t, "✅")
	if first, second := <-x.requests, <-x.requests; first.IsSure || !second.IsSure || *second.Session != *first.Session {
		t.Errorf("asked for %+v, then %+v", first, second)
	}
	if got := x.tap(card, "sure"); got != t3AnswerGone {
		t.Errorf("a third tap: %q", got)
	}

	x.answer = func(ipc.T3Request) ipc.T3Answer { return ipc.T3Answer{} }
	var newer c3types.ReplyArgs
	x.sendCardAndConnect(t, func(card *t3Card) (ipc.T3Request, string) {
		newer = sendT3(t, x.Broker, x.ch) // while the adapter looks at the session
		x.askAgainT3(card, t3ViewRecent, func() { card.recent = &ipc.T3Session{Agent: "claude", ID: terminalID} })
		return ipc.T3Request{}, ""
	})
	if edits := x.ch.editCallsSnapshot(); !slices.ContainsFunc(edits, func(edit c3types.EditArgs) bool { return edit.Text == t3AnswerGone }) {
		t.Errorf("the older card says %q", lastEdit(x.ch))
	}
	if x.tap(newer, "sure") != t3AnswerGone {
		t.Error("the newer card took the older one's question")
	}
	before := len(x.ch.editCallsSnapshot())
	x.tap(newer, "closed0")
	waitUntil(t, "the newer card's result", func() bool {
		return len(x.ch.editCallsSnapshot()) >= before+2 && strings.HasPrefix(lastEdit(x.ch), "✅")
	})
}

// A session keeps a chat for weeks after it was connected. What the operator remembers is when they used it.
func TestTheCardTellsWhenTheSessionWasUsedLast(t *testing.T) {
	home := t.TempDir()
	t.Setenv("CLAUDE_CONFIG_DIR", home)
	folder, used := filepath.Join(home, "projects", "-work-shop"), time.Now().Add(-72*time.Hour)
	path := filepath.Join(folder, terminalID+".jsonl")
	if err := errors.Join(os.MkdirAll(folder, 0o700), os.WriteFile(path, []byte("{}\n"), 0o600), os.Chtimes(path, used, used)); err != nil {
		t.Fatal(err)
	}
	x := newSessionTest(t)
	x.remember("claude", terminalID, used.Add(-240*time.Hour), nil)
	x.remember("codex", "came-later", used.Add(-24*time.Hour), nil)
	card := sendT3(t, x.Broker, x.ch)
	x.tap(card, "sessions")
	if sessions := x.sessionsForT3(t3TestTopic); len(sessions) != 2 || sessions[0].ID != terminalID {
		t.Errorf("the one that was used last isn't the first: %v", sessions)
	}
	x.tap(card, "session0")
	if got := lastEdit(x.ch); !strings.Contains(got, "shop · last used "+used.Format("2 Jan 15:04")+"\n") {
		t.Errorf("the card: %q", got)
	}
}

func TestTheAdaptersReasonAgainstASessionIsShown(t *testing.T) {
	x := newSessionTest(t)
	x.answer = func(ipc.T3Request) ipc.T3Answer {
		return ipc.T3Answer{Err: "C3 can't find this session's record, so nothing was done."}
	}
	x.tap(sendT3(t, x.Broker, x.ch), "closed0")
	x.waitForCard(t, "❌ Not connected to this topic's Claude Code session: C3 can't find this session's record, so nothing was done.")
	if x.record(t).Detached {
		t.Error("the terminal's record has ended")
	}
}

func TestOnlyAnOperatorTakesASessionIntoT3(t *testing.T) {
	x := newSessionTest(t)
	card := sendT3(t, x.Broker, x.ch)
	tapT3(x.Broker, card, "closed0", guestTestMember, 900)
	if answers := x.taps.answersSnapshot(); answers[len(answers)-1].Text != t3AnswerNotOperator {
		t.Errorf("a guest's tap: %+v", answers)
	}
	x.asksNothing(t)
	x.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
	card = sendT3(t, x.Broker, x.ch)
	if card.ChatID != guestTestOwner || card.TopicID != nil {
		t.Fatalf("with guests, the card is in %d", card.ChatID)
	}
	x.tap(card, "session0")
	if got := lastEdit(x.ch); !strings.Contains(got, "Go on in T3 with that topic's Claude Code session?\n\nshop · connected ") || !strings.Contains(got, "What waits there goes in.") {
		t.Errorf("the page: %q", got)
	}
}

// The session's thread can have another chat, and the tap takes it from there.
func TestTheSessionsPageNamesTheChatThatItsThreadHas(t *testing.T) {
	b, ch := t3Broker(t)
	x := &sessionTest{Broker: b, ch: ch}
	x.remember("claude", terminalID, time.Now(), nil)
	other := t3TestTopic
	other.TopicID++
	x.inThread("thread:1", other, nil)
	has, onAuto := "thread:1", "In T3 it works on Auto"
	standInRun(t, b, func(req ipc.T3Request) ipc.T3Answer {
		list := twoT3Threads(req)
		if list.CanImport = true; len(req.Sessions) == 1 && req.Sessions[0].ID == terminalID {
			list.HasEach = []string{has}
		}
		return list
	})
	const oldMessages = "T3's window won't show the old messages."
	const says = "\nIt goes on in T3 already, in “topic-282”. Its thread leaves that chat and moves here.\n"
	page := func() string {
		tapT3(b, sendT3(t, b, ch), "session0", guestTestOwner, 900)
		return lastEdit(ch)
	}
	if got := page(); !strings.Contains(got, says) || strings.Contains(got, onAuto) || strings.Contains(got, oldMessages) { // it may be T3's own import
		t.Errorf("the page: %q", got)
	}
	has = "thread:2" // it has no chat
	if got := page(); strings.Contains(got, "already") || strings.Contains(got, onAuto) {
		t.Errorf("with a thread that has no chat: %q", got)
	}
	has = ""
	if got := page(); !strings.Contains(got, "Go on in T3 with") || strings.Contains(got, "already") || !strings.Contains(got, onAuto) || !strings.Contains(got, oldMessages) {
		t.Errorf("without such a thread: %q", got)
	}
}

func TestASessionIsEnoughForACard(t *testing.T) {
	b, ch := t3Broker(t)
	(&sessionTest{Broker: b}).remember("claude", terminalID, time.Now(), nil)
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.Mappings = nil }) // no folder
	standInRun(t, b, func(ipc.T3Request) ipc.T3Answer { return ipc.T3Answer{CanImport: true} })
	if card := sendT3(t, b, ch); !strings.HasPrefix(t3Labels(card.Buttons), goOnButton) {
		t.Errorf("buttons: %s", t3Labels(card.Buttons))
	}
}

func TestTheSessionsPageNamesItsBoards(t *testing.T) {
	x := newSessionTest(t)
	boards := &fakeBoardChannel{fakeChannel: &fakeChannel{}}
	if err := x.RegisterChannel(boards); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"plan", "old", "tracker"} {
		if _, _, err := boards.CreateBoard(name, channel.BoardOwner{}); err != nil {
			t.Fatal(err)
		}
	}
	boards.boards[1].IsClosed = true
	long := time.Now().Add(-72 * time.Hour)
	x.remember("claude", terminalID, long, func(record *mappings.SessionAttachment) {
		record.Routes = []mappings.RouteRef{{Channel: "telegram", ChatID: guestTestGroup, TopicID: topicPointer(t3TestTopic)}}
		for number := range int64(4) {
			record.Routes = append(record.Routes, mappings.RouteRef{Channel: channel.BoardChannelName, ChatID: number + 1})
		}
	})
	x.tap(sendT3(t, x.Broker, x.ch), "session0")
	if got := lastEdit(x.ch); !strings.Contains(got, "won't show the old messages.\nIts boards stay with the old session for now: plan, tracker.\n\nClose it") || !strings.Contains(got, " · connected "+long.Format("2 Jan 15:04")+"\n") {
		t.Errorf("the page: %q", got)
	}
}

const (
	wentWithIt    = "This conversation goes on in a terminal, and this chat went with it. /t3 brings it back."
	leftChat      = "This conversation goes on in a terminal, so its thread let go of this chat. /t3 connects another."
	keptAtWork    = "⚠️ This conversation was opened in a terminal, but in T3 something is at work or waits in it. Close the terminal. Or stop that in T3, then tell the agent there: attach to “shop”. It asks before it takes the chat over."
	keptAsRefused = "⚠️ This conversation was opened in a terminal, but C3 couldn't end T3's agent in it, so this chat stays with its thread. To have it in the terminal, tell the agent there: attach to “shop”. It asks before it takes the chat over."
	isUnsureText  = "⚠️ A conversation was opened in a terminal, and T3 didn't tell in time whether it is the one of this chat. If it is, close it there: two programs at once would split it."
	keptAsOff     = "T3 isn't running or doesn't answer, so this chat stays with its thread. To have it in the terminal, tell the agent there: attach to “shop”. It asks before it takes the chat over."
)

// inThread has a T3 thread hold a chat. If T3 is idle, the adapter lets go of it when it is asked to.
func (x *sessionTest) inThread(thread string, chat RouteKey, isIdle *atomic.Bool) *Stub {
	stub := &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 71, Thread: thread}
	x.Routes.Claim(chat, stub)
	stub.AddRoute(chat)
	x.answer = func(req ipc.T3Request) ipc.T3Answer {
		switch {
		case req.Action != ipc.T3Release:
			return ipc.T3Answer{Err: "not that"}
		case req.Session.ID != terminalID:
			return ipc.T3Answer{}
		case !isIdle.Load():
			return ipc.T3Answer{Busy: []string{thread}}
		}
		x.Routes.Release(chat, stub.ConnID)
		return ipc.T3Answer{Freed: []string{thread}}
	}
	return stub
}

func (x *sessionTest) has(chat RouteKey) string {
	if holder, isHeld := x.Routes.Holder(chat); isHeld {
		return holder.CLI
	}
	return ""
}

// waitForNotice waits until a chat was told something about the terminal.
func (x *sessionTest) waitForNotice(t *testing.T, chat RouteKey, text string) {
	t.Helper()
	waitUntil(t, "the chat to hear "+text, func() bool {
		return slices.ContainsFunc(x.ch.sendRepliesSnapshot(), func(sent c3types.ReplyArgs) bool {
			return sent.Text == text && MakeRouteKey("telegram", sent.ChatID, sent.TopicID) == chat
		})
	})
}

func TestASessionGoesBackToItsTerminal(t *testing.T) {
	other := t3TestTopic
	other.TopicID++
	var isIdle atomic.Bool
	isIdle.Store(true)
	for name, test := range map[string]struct {
		chat   RouteKey
		edit   func(*sessionTest)
		notice string
		holder string // of the topic, then
	}{
		"its topic":              {t3TestTopic, nil, wentWithIt, "claude"},
		"the thread has another": {other, nil, leftChat, "claude"},
		"the record is too old":  {t3TestTopic, func(x *sessionTest) { x.remember("claude", terminalID, time.Now().Add(-31*24*time.Hour), nil) }, leftChat, ""},
		"it shall not get its chat back": {t3TestTopic, func(x *sessionTest) {
			x.mutateMappings(func(mf *mappings.MappingsFile) { mf.AutoAttachOnResume = boolPtr(false) })
		}, leftChat, ""},
	} {
		t.Run(name, func(t *testing.T) {
			x := newSessionTest(t)
			x.inThread("thread:1", test.chat, &isIdle)
			if test.edit != nil {
				test.edit(x)
			}
			_, done, answer := recoverViaPeer(t, x.Broker, "/work/shop", terminalID)
			defer done()
			if got := x.has(t3TestTopic); got != test.holder || answer.Recovered != (test.holder == "claude") {
				t.Errorf("the topic is held by %q; %+v", got, answer)
			}
			x.waitForNotice(t, test.chat, test.notice)
			if req := <-x.requests; req.Action != ipc.T3Release || *req.Session != (ipc.T3Session{Agent: "claude", ID: terminalID}) || !slices.Equal(req.Threads, []string{"thread:1"}) || len(x.requests) != 0 {
				t.Errorf("asked for %+v, and %d more", req, len(x.requests))
			}
		})
	}
}

// withBoards has a thread or a terminal's record hold boards that the thread made, by their names.
func (x *sessionTest) withBoards(t *testing.T, stub *Stub, names ...string) (boards *fakeBoardChannel, refs []mappings.RouteRef) {
	t.Helper()
	boards = &fakeBoardChannel{fakeChannel: &fakeChannel{}}
	if err := x.RegisterChannel(boards); err != nil {
		t.Fatal(err)
	}
	for i, name := range names {
		if _, _, err := boards.CreateBoard(name, channel.BoardOwner{CLI: "t3#thread", SessionID: stub.Thread}); err != nil {
			t.Fatal(err)
		}
		refs = append(refs, mappings.RouteRef{Channel: channel.BoardChannelName, ChatID: int64(i + 1)})
	}
	return boards, refs
}

// A thread gives all its chats up at once. One of them hears so, and what became of the boards, which no terminal gets.
func TestAThreadsBoardsStayWithNobody(t *testing.T) {
	const oneBoard = "\nNobody has its board board:plan now. To give it back, tell an agent: attach to +board:plan."
	const twoBoards = "\nNobody has its boards now: board:plan, board:notes. To give one back, tell an agent: attach to +board:plan."
	other := t3TestTopic
	other.TopicID++
	for name, test := range map[string]struct {
		chat   *RouteKey // beside the boards
		boards []string
		isBusy bool
		notice string
	}{
		"with the terminal's topic": {&t3TestTopic, []string{"plan"}, false, wentWithIt + oneBoard},
		"with another":              {&other, []string{"plan", "notes"}, false, leftChat + twoBoards},
		"alone":                     {nil, []string{"plan"}, false, "This conversation goes on in a terminal, so its thread let go of this board." + oneBoard},
		"at work":                   {&other, []string{"plan", "notes"}, true, "Close the terminal. Or stop that in T3, then tell the agent there to attach to this topic by its name. It asks before it takes the chat over."},
		"at work, alone":            {nil, []string{"plan"}, true, "Close the terminal. Or stop that in T3, then have its thread detach it, and tell the agent there: attach to +board:plan."},
	} {
		t.Run(name, func(t *testing.T) {
			x := newSessionTest(t)
			stub := &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 71, Thread: "thread:1"}
			boards, refs := x.withBoards(t, stub, test.boards...)
			record, _ := x.Mappings().LookupSessionAttachment("claude", terminalID)
			x.remember("claude", terminalID, x.leftAt, func(old *mappings.SessionAttachment) { // it had one of them before the thread
				old.Routes = append(routeRefsFromSessionAttachment(record), refs[0])
			})
			for _, ref := range refs {
				key := routeKeyFromRef(ref)
				x.Routes.Claim(key, stub)
				stub.AddRoute(key)
			}
			if test.chat != nil {
				x.Routes.Claim(*test.chat, stub)
				stub.AddRoute(*test.chat)
			}
			x.answer = func(ipc.T3Request) ipc.T3Answer {
				if test.isBusy {
					return ipc.T3Answer{Busy: []string{"thread:1"}}
				}
				x.Routes.ReleaseAllByConnID(stub.ConnID)
				return ipc.T3Answer{Freed: []string{"thread:1"}}
			}
			_, done, _ := recoverViaPeer(t, x.Broker, "/work/shop", terminalID)
			defer done()
			if req := <-x.requests; !slices.Equal(req.Threads, []string{"thread:1"}) {
				t.Errorf("asked for %v", req.Threads)
			}
			said := func() []c3types.ReplyArgs {
				return slices.DeleteFunc(slices.Concat(x.ch.sendRepliesSnapshot(), boards.sendRepliesSnapshot()), func(sent c3types.ReplyArgs) bool { return !strings.Contains(sent.Text, "conversation") })
			}
			waitUntil(t, "a word on it", func() bool { return len(said()) > 0 })
			time.Sleep(20 * time.Millisecond)
			want := boardRouteKey(1)
			if test.chat != nil {
				want = *test.chat
			}
			if got := said(); len(got) != 1 || MakeRouteKey(got[0].Channel, got[0].ChatID, got[0].TopicID) != want || (got[0].Notice != "") != (test.chat == nil) || !test.isBusy && got[0].Text != test.notice || !strings.HasSuffix(got[0].Text, test.notice) {
				t.Errorf("said %+v", got)
			}
			for _, ref := range refs {
				if holder := x.has(routeKeyFromRef(ref)); test.isBusy != (holder == "t3") {
					t.Errorf("board %d is held by %q", ref.ChatID, holder)
				}
			}
		})
	}
}

// After a restart the thread gets its board back, but a terminal was faster with the topic.
func TestAThreadThatLostOneOfItsChatsIsSettled(t *testing.T) {
	for name, test := range map[string]struct {
		answer ipc.T3Answer
		left   int // of its chats
	}{
		"idle":                 {ipc.T3Answer{Freed: []string{"thread:1"}}, 0},
		"at work":              {ipc.T3Answer{Busy: []string{"thread:1"}}, 1},
		"another conversation": {ipc.T3Answer{}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			x, stub := newSessionTest(t), &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 78, Thread: "thread:1"}
			_, refs := x.withBoards(t, stub, "plan")
			x.remember("t3#thread", "thread:1", time.Now(), func(record *mappings.SessionAttachment) {
				record.Routes = append(routeRefsFromSessionAttachment(*record), refs[0])
			})
			x.inTerminal("claude", terminalID, os.Getpid(), t3TestTopic)
			hasHeard := make(chan struct{})
			x.answer = func(ipc.T3Request) ipc.T3Answer {
				select { // what waits for the board has to go there before the thread can let go
				case <-hasHeard:
				case <-time.After(2 * time.Second):
					t.Error("the thread doesn't hear that it still has the board")
				}
				if test.left == 0 {
					x.Routes.ReleaseAllByConnID(stub.ConnID)
					stub.ClearRoutes()
				}
				return test.answer
			}
			answer := x.recoversIn(t, stub, "thread:1", 2, func(first ipc.RecoverSessionResp) {
				if len(first.Routes) != 1 || first.InTerminals != nil {
					t.Errorf("at first the thread hears %+v", first)
				}
				close(hasHeard)
			})
			if len(x.requests) != 1 {
				t.Fatalf("asked %d times", len(x.requests))
			}
			if req := <-x.requests; req.ThreadID != "thread:1" || !slices.Equal(req.Threads, []string{"thread:1"}) {
				t.Errorf("asked for %+v", req)
			}
			if len(answer.Routes) != test.left || len(answer.InTerminals) != test.left || (answer.Output != nil) != (test.left == 1) {
				t.Errorf("the thread hears %+v", answer)
			}
			if test.answer.Freed != nil {
				x.waitForNotice(t, t3TestTopic, wentWithIt+"\nNobody has its board board:plan now. To give it back, tell an agent: attach to +board:plan.")
			}
			x.recovers(t, stub, "thread:1") // as it does after each change
			if test.left == 1 {
				x.asksNothing(t)
			}
		})
	}
}

// Boards don't move with /t3, so the card names only the chat that the thread leaves.
func TestTheCardDoesNotNameAThreadsBoards(t *testing.T) {
	x, stub := newSessionTest(t), &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 78, Thread: "thread:1"}
	_, refs := x.withBoards(t, stub, "a", "b", "c", "d")
	for _, ref := range refs {
		x.Routes.Claim(routeKeyFromRef(ref), stub)
	}
	dm := RouteKey{Channel: "telegram", ChatID: guestTestOwner}
	if got := x.t3Chats(t3TestTopic, dm); len(got) != 0 {
		t.Errorf("with boards alone: %v", got)
	}
	x.Routes.Claim(dm, stub)
	if got := x.t3Chats(t3TestTopic, dm); got["thread:1"] != "“dm”" {
		t.Errorf("with a chat too: %v", got)
	}
}

// asks sends what the agent in a terminal asks of attach, and returns the answer.
func (x *sessionTest) asks(t *testing.T, terminal *ipc.Conn, req ipc.AttachReq) (attached ipc.AttachedMsg) {
	t.Helper()
	req.Op = ipc.OpAttach
	if err := terminal.WriteJSON(req); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(readOp(t, terminal, ipc.OpAttached), &attached); err != nil {
		t.Fatal(err)
	}
	return attached
}

func TestAThreadAtWorkKeepsItsChatFromTheTerminal(t *testing.T) {
	for name, test := range map[string]struct {
		answer ipc.T3Answer
		notice string
	}{
		"at work":           {ipc.T3Answer{Busy: []string{"thread:1"}}, keptAtWork},
		"T3 can't be asked": {ipc.T3Answer{Unasked: []string{"thread:1"}}, keptAsOff},
		"T3 won't do it":    {ipc.T3Answer{Refused: []string{"thread:1"}}, keptAsRefused},
	} {
		t.Run(name, func(t *testing.T) {
			x := newSessionTest(t)
			x.mutateMappings(func(mf *mappings.MappingsFile) {
				mf.UpsertTopic("telegram", mappings.Topic{ChatID: guestTestGroup, TopicID: t3TestTopic.TopicID, Name: "shop", Group: "main"})
			})
			x.inThread("thread:1", t3TestTopic, nil)
			x.answer = func(ipc.T3Request) ipc.T3Answer { return test.answer }
			terminal, done, answer := recoverViaPeer(t, x.Broker, "/work/shop", terminalID)
			defer done()
			if answer.Recovered || x.has(t3TestTopic) != "t3" {
				t.Errorf("the topic is held by %q; %+v", x.has(t3TestTopic), answer)
			}
			x.waitForNotice(t, t3TestTopic, test.notice)
			if x.record(t).Detached {
				t.Error("the terminal's record has ended")
			}
			// what the words advise
			if asked := x.asks(t, terminal, ipc.AttachReq{Name: "shop"}); asked.OK || !asked.NeedsConfirmation || x.has(t3TestTopic) != "t3" {
				t.Fatalf("no question: %+v", asked)
			}
			if attached := x.asks(t, terminal, ipc.AttachReq{Name: "shop", Steal: true}); !attached.OK || x.has(t3TestTopic) != "claude" {
				t.Errorf("then the topic is held by %q; %+v", x.has(t3TestTopic), attached)
			}
		})
	}
	t.Run("the work has ended", func(t *testing.T) { // then a bare attach is enough
		x, isIdle := newSessionTest(t), new(atomic.Bool)
		x.inThread("thread:1", t3TestTopic, isIdle)
		terminal, done, _ := recoverViaPeer(t, x.Broker, "/work/shop", terminalID)
		defer done()
		isIdle.Store(true)
		if attached := x.asks(t, terminal, ipc.AttachReq{}); !attached.OK || x.has(t3TestTopic) != "claude" {
			t.Errorf("the topic is held by %q; %+v", x.has(t3TestTopic), attached)
		}
		x.waitForNotice(t, t3TestTopic, wentWithIt)
	})
}

// The words for an attach have to find this chat and no other.
func TestTheWordsForATakeOverNameTheChat(t *testing.T) {
	x := newSessionTest(t)
	other := RouteKey{Channel: "telegram", ChatID: -200, TopicID: 7, HasTopic: true}
	x.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.UpsertTopic("telegram", mappings.Topic{ChatID: guestTestGroup, TopicID: t3TestTopic.TopicID, Name: "shop", Group: "main"})
		mf.UpsertTopic("telegram", mappings.Topic{ChatID: other.ChatID, TopicID: other.TopicID, Name: "shop", Group: "side"})
	})
	unknown := other
	unknown.TopicID++
	for chat, want := range map[RouteKey]string{unknown: "attach to this topic by its name.", t3TestTopic: "attach to “shop”.", other: "attach to “shop” in the group “side”.", {Channel: "telegram", ChatID: guestTestOwner}: "attach to dm.", {Channel: "web", ChatID: guestTestOwner}: "attach to web."} {
		if got := x.takeOverWords(chat); !strings.Contains(got, want) {
			t.Errorf("%+v: %q", chat, got)
		}
	}
}

// /t3's list says where else a thread is. A topic says more than the web chat beside it.
func TestWhichChatACardNames(t *testing.T) {
	x := newSessionTest(t)
	both := x.inThread("thread:1", t3TestTopic, nil)
	webChat, other := RouteKey{Channel: "web", ChatID: guestTestOwner}, RouteKey{Channel: "telegram", ChatID: -200, TopicID: 7, HasTopic: true}
	stub := x.inThread("thread:2", webChat, nil)
	for range 5 { // the order of routes is by chance
		if got := x.t3Chats(other, other); got["thread:1"] != "another chat" || got["thread:2"] != "the web chat" {
			t.Fatalf("%q", got)
		}
	}
	stub.RemoveRoute(webChat)
	x.Routes.Release(webChat, stub.ConnID)
	if _, ok := x.Routes.Claim(webChat, both); !ok {
		t.Fatal("not claimed")
	}
	for range 5 {
		if got := x.t3Chats(other, other); got["thread:1"] != "another chat" {
			t.Fatalf("%q", got)
		}
	}
}

// After `c3-broker t3 off`, or when the adapter crashed, its threads are only names.
func TestAThreadWhoseAdapterEndedKeepsNothing(t *testing.T) {
	x := newSessionTest(t)
	x.inThread("thread:1", t3TestTopic, nil).PID = deadPID(t)
	x.answer = func(ipc.T3Request) ipc.T3Answer { return ipc.T3Answer{Busy: []string{"thread:1"}} }
	_, done, answer := recoverViaPeer(t, x.Broker, "/work/shop", terminalID)
	defer done()
	if !answer.Recovered || x.has(t3TestTopic) != "claude" {
		t.Errorf("the topic is held by %q; %+v", x.has(t3TestTopic), answer)
	}
	x.asksNothing(t)
	if sent := x.ch.sendRepliesSnapshot(); slices.ContainsFunc(sent, func(one c3types.ReplyArgs) bool { return strings.Contains(one.Text, "T3") }) {
		t.Errorf("said %+v", sent)
	}
}

// After a restart of the broker the terminal can be faster than the thread that had the chat.
func TestAThreadThatLostItsChatToItsTerminalIsSettled(t *testing.T) {
	const looksInT3 = " The terminal has this chat now, so look in T3 for what its thread still says."
	was := t3ReleaseLimit
	t.Cleanup(func() { t3ReleaseLimit = was })
	ids := []string{"thread:1"}
	for name, test := range map[string]struct {
		holder string
		answer ipc.T3Answer
		notice string // "" if nothing is said
	}{
		"idle":                 {"claude", ipc.T3Answer{Freed: ids}, wentWithIt},
		"at work":              {"claude", ipc.T3Answer{Busy: ids}, "⚠️ This conversation was opened in a terminal, but in T3 something is at work or waits in it. Close the terminal, or stop that in T3." + looksInT3},
		"T3 can't be asked":    {"claude", ipc.T3Answer{Unasked: ids}, "T3 isn't running or doesn't answer." + looksInT3},
		"T3 won't do it":       {"claude", ipc.T3Answer{Refused: ids}, "⚠️ This conversation was opened in a terminal, but C3 couldn't end T3's agent in it." + looksInT3},
		"no answer":            {"claude", ipc.T3Answer{Op: "none"}, isUnsureText + looksInT3},
		"another conversation": {"claude", ipc.T3Answer{}, ""},
		"another agent":        {"agy", ipc.T3Answer{Freed: ids}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			x, goOn := newSessionTest(t), make(chan bool)
			if t3ReleaseLimit = was; test.answer.Op != "" {
				t3ReleaseLimit = 50 * time.Millisecond
			}
			x.remember("t3#thread", "thread:1", time.Now(), nil)
			terminal := x.inTerminal(test.holder, "", os.Getpid(), t3TestTopic)
			time.AfterFunc(100*time.Millisecond, func() { terminal.SetStableSessionID(terminalID) })
			x.answer = func(ipc.T3Request) ipc.T3Answer {
				if test.answer.Op != "" {
					<-goOn
				}
				return test.answer
			}
			answer := x.recovers(t, &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 78, Thread: "thread:1"}, "thread:1")
			close(goOn)
			if len(answer.Routes) != 0 || x.has(t3TestTopic) != test.holder {
				t.Errorf("the topic is held by %q; %+v", x.has(t3TestTopic), answer)
			}
			if test.holder == "agy" {
				x.asksNothing(t)
			} else if len(x.requests) != 1 { // once it has its answer, it drops what it still had to say
				t.Fatalf("asked %d times before the thread had its answer", len(x.requests))
			} else if req := <-x.requests; req.Action != ipc.T3Release || req.ThreadID != "thread:1" || req.Session.ID != terminalID {
				t.Errorf("asked for %+v", req)
			}
			if thread, _ := x.Mappings().LookupSessionAttachment("t3#thread", "thread:1"); thread.Detached != (test.holder == "claude" && test.answer.Freed != nil) {
				t.Errorf("the thread's own record has ended: %v", thread.Detached) // else a bare attach there takes the topic back
			}
			if test.notice != "" {
				x.waitForNotice(t, t3TestTopic, test.notice)
			} else if sent := x.ch.sendRepliesSnapshot(); len(sent) != 0 {
				t.Errorf("said %+v", sent)
			}
		})
	}
}

// A had the topic, then B, then A again. All of that can be within an hour, and across a restart of the broker.
func TestTheLastSessionOfAChatIsTheOneThatHadItLast(t *testing.T) {
	x := newSessionTest(t)
	x.remember("claude", terminalID, time.Now().Add(-40*time.Minute), nil)
	x.remember("claude", "session-b", time.Now().Add(-20*time.Minute), nil)
	stub := &Stub{CLI: "claude", PID: os.Getpid(), ConnID: 77, CWD: "/work/shop"}
	if got := x.recovers(t, stub, terminalID); !got.Recovered {
		t.Fatalf("it didn't get the topic back: %+v", got)
	}
	stub.PID = deadPID(t)
	if last := x.sessionsForT3(t3TestTopic); len(last) != 1 || last[0].ID != terminalID {
		t.Errorf("the card offers %+v", last)
	}
}

// The web chat is one per owner. That another session has it now says nothing about who had the topic last.
func TestTheWebChatDoesNotHideTheLastSession(t *testing.T) {
	x, web := newSessionTest(t), RouteKey{Channel: "web", ChatID: 1}
	x.remember("claude", terminalID, time.Now().Add(-40*time.Minute), func(r *mappings.SessionAttachment) {
		r.Routes = []mappings.RouteRef{{Channel: "telegram", ChatID: r.ChatID, TopicID: r.TopicID, Name: "shop"}, {Channel: "web", ChatID: 1, Name: "web"}}
	})
	x.remember("claude", "session-b", time.Now().Add(-20*time.Minute), nil)
	x.inTerminal("claude", "session-c", os.Getpid(), web)
	stub := &Stub{CLI: "claude", PID: os.Getpid(), ConnID: 77, CWD: "/work/shop"}
	if got := x.recovers(t, stub, terminalID); !got.Recovered || !stub.HasRoute(t3TestTopic) || stub.HasRoute(web) {
		t.Fatalf("it should get its topic only: %+v", got)
	}
	stub.PID = deadPID(t)
	if last := x.sessionsForT3(t3TestTopic); len(last) != 1 || last[0].ID != terminalID {
		t.Errorf("the card offers %+v", last)
	}
}

// The session's board comes back while its topic stays with the thread. A bare attach then gets the topic as well.
func TestABareAttachGetsTheMissingTopic(t *testing.T) {
	x, isIdle := newSessionTest(t), new(atomic.Bool)
	boards := &fakeBoardChannel{fakeChannel: &fakeChannel{}}
	if err := x.RegisterChannel(boards); err != nil {
		t.Fatal(err)
	}
	if _, _, err := boards.CreateBoard("plan", channel.BoardOwner{CLI: "claude", SessionID: terminalID, CWD: "/work/shop"}); err != nil {
		t.Fatal(err)
	}
	topic, board := mappings.RouteRef{Channel: "telegram", ChatID: guestTestGroup, TopicID: topicPointer(t3TestTopic), Name: "shop"}, mappings.RouteRef{Channel: channel.BoardChannelName, ChatID: 1}
	x.remember("claude", terminalID, x.leftAt, func(record *mappings.SessionAttachment) {
		record.Routes, record.Output = []mappings.RouteRef{topic, board}, &topic
	})
	x.inThread("thread:1", t3TestTopic, isIdle)
	terminal, done, answer := recoverViaPeer(t, x.Broker, "/work/shop", terminalID)
	defer done()
	if answer.Channel != channel.BoardChannelName || x.has(t3TestTopic) != "t3" {
		t.Fatalf("the topic is held by %q; %+v", x.has(t3TestTopic), answer)
	}
	if attached := x.asks(t, terminal, ipc.AttachReq{}); !attached.OK || !attached.AlreadyAttached || attached.Channel != channel.BoardChannelName || x.has(t3TestTopic) != "t3" {
		t.Errorf("while T3 is at work: %+v", attached)
	}
	isIdle.Store(true)
	x.remember("codex", "session-b", time.Now(), nil) // it had the topic since
	before := x.record(t).LastAttachedAt
	if attached := x.asks(t, terminal, ipc.AttachReq{}); !attached.OK || attached.AlreadyAttached || attached.Channel != "telegram" || len(attached.Routes) != 2 || x.has(t3TestTopic) != "claude" {
		t.Errorf("then: %+v", attached)
	}
	if !x.record(t).LastAttachedAt.After(before) {
		t.Error("another session could still pass for the last one in the topic")
	}
	for len(x.requests) > 0 {
		<-x.requests
	}
	other := t3TestTopic
	other.TopicID++
	x.inThread("thread:2", other, isIdle)
	if attached := x.asks(t, terminal, ipc.AttachReq{}); !attached.OK || attached.Channel != "telegram" || len(attached.Routes) != 2 {
		t.Errorf("with all of its chats: %+v", attached)
	}
	x.asksNothing(t)
}

// The adapter knows of no thread in that conversation, or doesn't answer in time.
func TestOtherThreadsKeepTheirChats(t *testing.T) {
	was := t3ReleaseLimit
	t.Cleanup(func() { t3ReleaseLimit = was })
	for name, limit := range map[string]time.Duration{"another conversation": was, "no answer": 50 * time.Millisecond} {
		t.Run(name, func(t *testing.T) {
			x, goOn := newSessionTest(t), make(chan bool)
			x.inThread(threadOfClaude, t3TestTopic, new(atomic.Bool))
			t3ReleaseLimit = limit
			x.answer = func(ipc.T3Request) ipc.T3Answer {
				if limit != was {
					<-goOn
				}
				return ipc.T3Answer{}
			}
			_, done, answer := recoverViaPeer(t, x.Broker, "/work/shop", terminalID)
			defer done()
			close(goOn)
			time.Sleep(20 * time.Millisecond)
			sent := x.ch.sendRepliesSnapshot()
			if answer.Recovered || x.has(t3TestTopic) != "t3" || limit == was && len(sent) != 0 || x.record(t).Detached {
				t.Errorf("the topic is held by %q; %+v; said %+v", x.has(t3TestTopic), answer, sent)
			}
			if limit != was { // then both may be in it
				x.waitForNotice(t, t3TestTopic, isUnsureText)
			}
		})
	}
}

// Without a thread that has a chat, a terminal starts as fast as ever.
func TestATerminalDoesNotWaitForT3ThatNobodyUses(t *testing.T) {
	x, other := newSessionTest(t), t3TestTopic
	other.TopicID++
	x.inTerminal("codex", "two", os.Getpid(), other)
	_, done, answer := recoverViaPeer(t, x.Broker, "/work/shop", terminalID)
	defer done()
	if !answer.Recovered {
		t.Errorf("answered %+v", answer)
	}
	x.asksNothing(t)
}

// A terminal that has another chat already, or that let go of its own, doesn't get the thread's.
func TestATerminalThatWantsNoChatStillEndsTheThread(t *testing.T) {
	for name, isDetached := range map[string]bool{"it has another": false, "it let go": true} {
		t.Run(name, func(t *testing.T) {
			x, isIdle := newSessionTest(t), new(atomic.Bool)
			isIdle.Store(true)
			x.inThread(threadOfClaude, t3TestTopic, isIdle)
			stub := &Stub{CLI: "claude", PID: os.Getpid(), ConnID: 5}
			if stub.SetExplicitlyDetached(isDetached); !isDetached {
				other := t3TestTopic
				other.TopicID++
				x.Routes.Claim(other, stub)
				stub.AddRoute(other)
			}
			peer, conn := net.Pipe()
			defer peer.Close()
			defer conn.Close()
			go func() { _, _ = io.Copy(io.Discard, peer) }()
			x.handleRecoverSession(ipc.NewConn(conn), stub, []byte(`{"stable_session_id":"`+terminalID+`"}`), nil)
			x.waitForNotice(t, t3TestTopic, leftChat)
			if got := x.has(t3TestTopic); got != "" {
				t.Errorf("the topic is held by %q", got)
			}
		})
	}
}

// The broker has just started: the adapter's threads can be back before its own connection.
func TestATerminalWaitsForTheAdaptersOwnConnection(t *testing.T) {
	x, isIdle := newSessionTest(t), new(atomic.Bool)
	isIdle.Store(true)
	x.inThread("thread:1", t3TestTopic, isIdle)
	x.t3.mu.Lock()
	conn := x.t3.conn
	x.t3.conn = nil
	x.t3.mu.Unlock()
	time.AfterFunc(100*time.Millisecond, func() {
		x.t3.mu.Lock()
		defer x.t3.mu.Unlock()
		x.t3.conn = conn
	})
	_, done, answer := recoverViaPeer(t, x.Broker, "/work/shop", terminalID)
	defer done()
	if !answer.Recovered || x.has(t3TestTopic) != "claude" {
		t.Errorf("the topic is held by %q; %+v", x.has(t3TestTopic), answer)
	}
}

// A thread that lost its chat waits for T3's word, but its connection has other things to read.
func TestALostChatDoesNotStopTheThreadsConnection(t *testing.T) {
	x, goOn := newSessionTest(t), make(chan bool)
	x.remember("t3#thread", "thread:1", time.Now(), nil)
	x.inTerminal("claude", terminalID, os.Getpid(), t3TestTopic)
	x.answer = func(ipc.T3Request) ipc.T3Answer { <-goOn; return ipc.T3Answer{Freed: []string{"thread:1"}} }
	peer, conn := net.Pipe()
	defer peer.Close()
	defer conn.Close()
	isRead := make(chan bool)
	go func() {
		x.handleRecoverSession(ipc.NewConn(conn), &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 78, Thread: "thread:1"}, []byte(`{"stable_session_id":"thread:1"}`), nil)
		close(isRead)
	}()
	select {
	case <-isRead:
	case <-time.After(2 * time.Second):
		t.Error("nothing more is read until T3 has answered")
	}
	close(goOn)
	readOp(t, ipc.NewConn(peer), ipc.OpRecoverSessionResult)
	<-isRead
}

// A terminal says who it is only once its first hook ran, and that can take seconds. Of others C3 needs no name.
func TestALostChatWaitsForTheTerminalsName(t *testing.T) {
	for holder, isLate := range map[string]bool{"claude": true, "agy": false} {
		t.Run(holder, func(t *testing.T) {
			x := newSessionTest(t)
			x.remember("t3#thread", "thread:1", time.Now(), nil)
			terminal := x.inTerminal(holder, "", os.Getpid(), t3TestTopic)
			x.answer = func(ipc.T3Request) ipc.T3Answer { return ipc.T3Answer{Freed: []string{"thread:1"}} }
			if isLate {
				time.AfterFunc(1500*time.Millisecond, func() { terminal.SetStableSessionID(terminalID) })
			}
			start := time.Now()
			x.recovers(t, &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 78, Thread: "thread:1"}, "thread:1")
			if isLate {
				x.waitForNotice(t, t3TestTopic, wentWithIt)
			} else if x.asksNothing(t); time.Since(start) > time.Second {
				t.Errorf("it waited %v for a name that says nothing", time.Since(start))
			}
		})
	}
}

// /t3 gave the thread its chat back while the terminal's name was awaited.
func TestAChatThatCameBackIsNotLost(t *testing.T) {
	x := newSessionTest(t)
	x.remember("t3#thread", "thread:1", time.Now(), nil)
	terminal := x.inTerminal("claude", "", os.Getpid(), t3TestTopic)
	thread := &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 78, Thread: "thread:1"}
	time.AfterFunc(100*time.Millisecond, func() {
		thread.AddRoute(t3TestTopic)
		terminal.SetStableSessionID(terminalID)
	})
	if answer := x.recovers(t, thread, "thread:1"); len(answer.Routes) != 1 {
		t.Errorf("it hears %+v, and would give the chat up", answer)
	}
	x.asksNothing(t)
}

// "dm" is also a name that a topic can have, and /t3 in the direct chat means that chat.
func TestASessionGoesOnInTheDirectChatInSpiteOfATopicOfThatName(t *testing.T) {
	x := newSessionTest(t)
	x.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.UpsertTopic("telegram", mappings.Topic{ChatID: guestTestGroup, TopicID: 9, Name: "dm", Group: "main"})
	})
	chat := RouteKey{Channel: "telegram", ChatID: guestTestOwner}
	req := x.t3Attach(chat)
	if req == nil {
		t.Fatal("no attach")
	}
	req.Steal = false // as for a session: it asks before it takes a chat
	thread, done, _ := recoverViaPeer(t, x.Broker, "/work/shop", "another")
	defer done()
	if asked := x.asks(t, thread, ipc.AttachReq{Target: "dm"}); !asked.NeedsConfirmation {
		t.Errorf("an agent that says only dm: %+v", asked)
	}
	if attached := x.asks(t, thread, *req); !attached.OK || attached.NeedsConfirmation {
		t.Errorf("answered %+v", attached)
	}
}

// The newer card was used up while the adapter looked at the older one's session.
func TestAnOlderCardDoesNotComeBackAfterANewerOneWasUsed(t *testing.T) {
	x := newSessionTest(t)
	x.sendCardAndConnect(t, func(card *t3Card) (ipc.T3Request, string) {
		newer := sendT3(t, x.Broker, x.ch)
		id, _, _ := strings.Cut(strings.TrimPrefix(newer.Buttons[0][0].Data, t3CardPrefix), ":")
		x.t3.cardsMu.Lock()
		delete(x.t3.cards, id)
		x.t3.cardsMu.Unlock()
		x.askAgainT3(card, t3ViewRecent, func() { card.recent = &ipc.T3Session{Agent: "claude", ID: terminalID} })
		return ipc.T3Request{}, ""
	})
	if edits := x.ch.editCallsSnapshot(); !slices.ContainsFunc(edits, func(edit c3types.EditArgs) bool { return edit.Text == t3AnswerGone }) {
		t.Errorf("the older card says %q", lastEdit(x.ch))
	}
}

// Another agent has the chat, so the thread takes it over; the conversation is opened in a terminal as it goes in.
func TestTheCardSaysThatTheConversationIsOpenInATerminalToo(t *testing.T) {
	x := newSessionTest(t)
	elsewhere := t3TestTopic
	elsewhere.TopicID += 5
	x.inTerminal("codex", "live", os.Getpid(), t3TestTopic)
	card := sendT3(t, x.Broker, x.ch)
	x.answer = func(ipc.T3Request) ipc.T3Answer {
		x.inTerminal("claude", terminalID, os.Getpid(), elsewhere)
		return ipc.T3Answer{Text: "ok"}
	}
	x.tap(card, "closed1")
	if got := x.waitForCard(t, "✅"); !strings.Contains(got, "open in a terminal too") {
		t.Errorf("the card: %q", got)
	}
}
