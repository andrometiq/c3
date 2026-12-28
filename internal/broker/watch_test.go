package broker

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/mappings"
)

// watchChat is the topic of the tests; watchRig is a broker with a clock that only they move.
var watchChat = MakeRouteKey("telegram", guestTestGroup, ptrI64Val(281))

type watchRig struct {
	*testing.T
	b     *Broker
	ch    *watchChannel
	mu    sync.Mutex
	clock time.Time
}

// watchChannel is a Telegram of which parts can be out of reach.
type watchChannel struct {
	permFakeChannel
	isDown, isTopicGone bool
	isAnswerLost        bool   // a message arrives, and C3 can't know it
	tries               int    // while it is down
	onSend              func() // before a post of a watch
	before              func(c3types.ReplyArgs)
}

func (c *watchChannel) SendReply(args c3types.ReplyArgs) (int64, error) {
	if c.before != nil {
		c.before(args)
	}
	switch {
	case c.isDown:
		c.tries++
		return 0, errors.New("no network")
	case c.isTopicGone && args.TopicID != nil:
		return 0, refusal("message thread not found")
	}
	if c.onSend != nil && strings.HasPrefix(args.Text, "👁 ") {
		c.onSend()
	}
	id, err := c.fakeChannel.SendReply(args)
	if c.isAnswerLost {
		return 0, errors.New("no answer in time")
	}
	return id, err
}

// refusal is an answer of Telegram's that the chat doesn't take a message.
type refusal string

func (r refusal) Error() string        { return string(r) }
func (r refusal) Is(target error) bool { return target == channel.ErrRefused }

func newWatchRig(t *testing.T) *watchRig {
	t.Helper()
	isolateUploadState(t)
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	rig := &watchRig{T: t, clock: time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC)}
	rig.ch = &watchChannel{}
	rig.ch.caps, rig.ch.replyReturnID = &c3types.Capabilities{Channel: "telegram", EditMessages: true, InlineKeyboards: true}, 900
	rig.restart()
	if err := os.MkdirAll(filepath.Join(os.Getenv("XDG_CONFIG_HOME"), "c3"), 0o700); err != nil {
		t.Fatal(err)
	}
	return rig
}

func (rig *watchRig) restart() {
	rig.Helper()
	if rig.b != nil {
		rig.b.Shutdown()
	}
	mf := guestMappings()
	mf.AddAllowedUser(guestTestSecondOperator)
	rig.b = newTestBroker(rig.T, mf)
	registerTestChannel(rig.b, rig.ch)
	w := rig.b.watches
	w.now, w.lookLimit, w.postLimit = rig.now, time.Minute, time.Minute // no computer is that slow
	rig.Cleanup(rig.b.Shutdown)
}

func (rig *watchRig) now() time.Time {
	rig.mu.Lock()
	defer rig.mu.Unlock()
	return rig.clock
}

// after moves the clock and has C3 look.
func (rig *watchRig) after(wait time.Duration) {
	rig.mu.Lock()
	rig.clock = rig.clock.Add(wait)
	rig.mu.Unlock()
	rig.b.lookAtWatches(false)
}

func (rig *watchRig) says(text string) {
	rig.b.watchCommand(watchChat, strings.TrimSpace(strings.TrimPrefix(text, "/watch")), rig.now(), false)
}

// sent returns what the chat got since the last call.
func (rig *watchRig) sent() (texts []string) {
	rig.ch.mu.Lock()
	defer rig.ch.mu.Unlock()
	for _, reply := range rig.ch.replyCalls {
		text := reply.Text
		if reply.ChatID == guestTestOwner {
			text = "to the owner: " + text
		}
		texts = append(texts, text)
	}
	rig.ch.replyCalls = nil
	return texts
}

func (rig *watchRig) expect(what string, wants ...string) {
	rig.Helper()
	got := rig.sent()
	isRight := len(got) == len(wants)
	for i := 0; isRight && i < len(wants); i++ {
		isRight = strings.Contains(got[i], wants[i])
	}
	if !isRight {
		rig.Fatalf("%s: the chat got %q, want %q", what, got, wants)
	}
}

func (rig *watchRig) write(path, text string) {
	rig.Helper()
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		rig.Fatal(err)
	}
}

func (rig *watchRig) list() []watch {
	rig.Helper()
	list, _, err := rig.b.watches.of(isAnyWatch)
	if err != nil {
		rig.Fatal(err)
	}
	return list
}

// session is an agent that holds the chat.
func (rig *watchRig) session() (call func(args map[string]any) (text string, isRefused bool)) {
	rig.Helper()
	stub := rig.b.Stubs.Register("claude", os.Getpid(), rig.TempDir(), nil)
	claimConfirmed(rig.T, rig.b, stub, watchChat)
	stub.SetOutputRoute(watchChat)
	return func(args map[string]any) (string, bool) {
		answer := toolCallForTest(rig.T, rig.b, stub, "1", "watch", args)
		if answer.Error != nil {
			return answer.Error.Message, true
		}
		return resultText(rig.T, answer), false
	}
}

func watchFilePath(t *testing.T) string {
	t.Helper()
	return filepath.Join(os.Getenv("XDG_STATE_HOME"), "c3", "watches.json")
}

func TestWatchTimes(t *testing.T) {
	zone, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		t.Skip(err)
	}
	now := time.Date(2026, 3, 28, 18, 30, 20, 0, zone) // the night before the clocks go forward
	for text, want := range map[string]string{
		"18:31": "2026-03-28 18:31 CET", " 19:00 ": "2026-03-28 19:00 CET", "18:30": "2026-03-29 18:30 CEST", "8:05": "2026-03-29 08:05 CEST",
		"2026-10-24 07:00": "2026-10-24 07:00 CEST", "2026-10-24T07:00": "2026-10-24 07:00 CEST",
		"20m": "2026-03-28 18:50 CET", "in 20m": "2026-03-28 18:50 CET", "1h30m": "2026-03-28 20:00 CET", "In 8h": "2026-03-29 03:30 CEST",
		"2:30": "", "2026-10-25 02:30": "", // not there that night, or twice
		"2026-03-28 18:00": "", "2027-06-01 10:00": "", "9000h": "", "0m": "", "-5m": "", "5ms": "", "90": "", "24:00": "", "18.30": "", "18:3": "", "6:30pm": "", "18:30 UTC": "",
		"28.12. 18:30": "", "2026-02-30 10:00": "", "tomorrow": "", "": "", "in ": "", "2026-03-30": "", "2026-03-30T10:00Z": "",
	} {
		got, err := watchTime(text, now)
		if shown := got.Format("2006-01-02 15:04 MST"); err != nil && want != "" || err == nil && shown != want {
			t.Errorf("%q = %s, %v; want %q", text, shown, err, want)
		}
	}
	for text, want := range map[string]string{
		"19:00 call  the\nbank": "19:00 call the bank", "in 20m tea": "18:50 tea", "20m": "18:50 ", "2026-03-28 19:15 a 5 o'clock": "19:15 a 5 o'clock",
		"19:00 5 eggs": "19:00 5 eggs", "19:00 onwards": "19:00 onwards", "19:00 money": "19:00 money", "19:00 est. costs": "19:00 est. costs", "19:00 (Bea) call": "19:00 (Bea) call",
		"19:00 Mon call": "", "19:00 next Monday call": "", "19:00 every day call": "", "19:00 daily call": "", "19:00 in 2 days call": "", "19:00 31.12. call": "", "19:00 CET call": "", "19:00 on Monday call": "",
		"19:00 this Friday": "", "19:00 Each week": "", "19:00 weekly": "", "19:00 monthly": "", "19:00 at home": "", "19:00 from now": "", "19:00 until 20:00": "", "19:00 till late": "", "19:00 (Tue) call": "", "19:00 Thurs. call": "", "19:00 saturdays": "",
		"19:00 31 Dec call": "", "19:00 31. call": "", "19:00 December 31": "", "19:00 Sept 1": "", "19:00 1st": "", "19:00 12/31": "", "19:00 2 days": "", "19:00 6 pm": "", "19:00 5pm": "", "19:00 UTC+2 call": "", "19:00 +0200": "", "19:00 EST": "", "19:00 a.m. call": "", "19:00 PDT.": "",
		"1h 30": "", "1h 30 call": "", "1h and 30 minutes tea": "", "1h and a half": "", "10:00 p. m.": "", "10:00 a m call": "", "8:00 evening": "", "8:00 Morning run": "", "12:00 noon": "", "3:00 afternoon": "", "9:00 night": "", "12:00 midnight": "",
		"18:40 everyday call": "", "19:00 weekdays": "", "19:00 weekend": "", "19:00 weekends": "", "19:00 coming Friday": "", "19:00 the day after tomorrow": "", "19:00 - tomorrow": "", "19:00 – – tomorrow": "", "19:00 [tomorrow] x": "", "19:00 -tomorrow": "",
		"19:00 PT": "", "19:00 ET call": "", "19:00 CT": "", "19:00 (MT)": "", "19:00 and 20:00 pills": "", "19:00 - 20:00 call": "",
		"19:00 - call": "19:00 - call", "19:00 the bank": "19:00 the bank", "19:00 and call": "19:00 and call", "19:00 a man": "19:00 a man", "19:00 nightmare": "19:00 nightmare", "20m 😀": "18:50 😀",
		"6:30 pm call": "", "19:00 tomorrow call": "", "1h 30m call": "", "19:00 20:00 call": "", "19:00 2026-04-01 call": "", "19:00 Monday, call": "", "19:00 UTC": "", "in the evening": "", "call": "", "": "",
	} {
		at, note, err := splitWatchTime(text, now)
		if got := at.Format("15:04 ") + note; err != nil && want != "" || err == nil && got != want {
			t.Errorf("%q = %q, %v; want %q", text, got, err, want)
		}
	}
	if clock := newWatches().now().String(); strings.Contains(clock, "m=") {
		t.Errorf("the clock %s has Go's own reading, which stands still while the computer sleeps", clock)
	}
}

func TestAWatchByHandSaysWhatC3Understood(t *testing.T) {
	rig := newWatchRig(t)
	in := messageFrom(guestTestGroup, guestTestOwner, 1, "/watch@bot at 11:00 call the bank")
	in.TopicID, in.Timestamp = topicPointer(watchChat), rig.now()
	if reply, isHandled := NewBrokerHost(rig.b, "telegram").HandleCommand(in); !isHandled || reply != "" {
		t.Fatalf("/watch = (%q, %v)", reply, isHandled)
	}
	waitUntil(t, "the watch", func() bool { return len(rig.ch.sendRepliesSnapshot()) == 1 })
	rig.expect("made", "👁 Watch 1: Wed 11 Mar 2026, 11:00 UTC\n│ call the bank")
	rig.says("/watch file " + rig.TempDir() + "/build.log")
	rig.expect("a file", "/build.log is there (it isn't now)")
	for text, want := range map[string]string{"/watch run": "that is no command", "/watch file x/build.log": "full path", "/watch file ~root/x": "full path", "/watch at noon": "can't tell which time", "/watch often": watchUsage} {
		rig.says(text)
		rig.expect(text, want)
	}
	rig.b.watchCommand(watchChat, "at 18:30 call", rig.now(), true)
	rig.expect("an edited message", watchNoEdits)
	if len(rig.list()) != 2 {
		t.Errorf("there are %d watches, want 2", len(rig.list()))
	}
	if runtime.GOOS != "windows" {
		if info, err := os.Stat(watchFilePath(t)); err != nil || info.Mode().Perm() != 0o600 {
			t.Errorf("watches.json: %v, %v", info, err)
		}
	}
}

func TestAWatchFiresOnceAcrossARestart(t *testing.T) {
	for _, kind := range []string{"time", "file"} {
		for _, stopped := range []string{"before it was seen", "between writing and ticking off", "after"} {
			t.Run(kind+", "+stopped, func(t *testing.T) {
				rig := newWatchRig(t)
				path, words := filepath.Join(t.TempDir(), "build.log"), "tea"
				if kind == "file" {
					words = "build.log is there now"
					rig.says("/watch file " + path)
				} else {
					rig.says("/watch at 12:20 tea")
				}
				rig.after(time.Minute)
				rig.expect("made", "👁 Watch 1: ")
				rig.write(path, "x")
				atPost := []byte{}
				if rig.ch.onSend = func() { atPost, _ = os.ReadFile(watchFilePath(t)) }; stopped != "before it was seen" {
					rig.after(20 * time.Minute)
					rig.expect("the event", words)
					if !strings.Contains(string(atPost), `"untold"`) {
						t.Fatalf("it wasn't written down before the post: %s", atPost)
					}
				} else {
					rig.mu.Lock()
					rig.clock = rig.clock.Add(20 * time.Minute)
					rig.mu.Unlock()
				}
				if stopped == "between writing and ticking off" {
					rig.write(watchFilePath(t), string(atPost))
				}
				rig.restart()
				rig.after(0)
				if stopped != "after" {
					rig.expect("after the restart", words)
				}
				rig.after(time.Hour)
				rig.expect("later")
				if left := rig.list(); len(left) != 0 {
					t.Errorf("still there: %+v", left)
				}
			})
		}
	}
}

func TestALateWatchSaysSo(t *testing.T) {
	rig := newWatchRig(t)
	rig.says("/watch at 12:20 asleep")
	rig.says("/watch at 14:00 off")
	rig.says("/watch at 16:00 offline")
	rig.after(0)
	rig.sent()
	rig.mu.Lock()
	rig.clock = rig.clock.Add(time.Hour)
	rig.mu.Unlock()
	rig.b.lookAtWatches(true)
	rig.expect("after a sleep", "👁 (40 min late: the computer was asleep) asleep")
	rig.mu.Lock()
	rig.clock = rig.clock.Add(2 * time.Hour)
	rig.mu.Unlock()
	rig.restart()
	rig.after(0)
	rig.expect("after a restart", "👁 (60 min late: C3 was off) off")
	rig.ch.isDown = true
	rig.after(time.Hour)
	first := rig.ch.tries
	for range 11 {
		rig.after(watchFileEvery)
	}
	if rig.ch.tries != first {
		t.Errorf("%d tries within a minute, want %d", rig.ch.tries, first)
	}
	rig.after(watchFileEvery)
	if rig.ch.tries == first {
		t.Error("no second try after a minute")
	}
	rig.after(24 * time.Minute)
	rig.ch.isDown = false
	rig.after(watchRetryMost)
	rig.expect("without a network", "👁 (30 min late: the chat couldn't be reached) offline")
	rig.after(time.Hour)
	rig.expect("told once")

	// Written while C3 was off: the time counts from then.
	rig.b.watchCommand(watchChat, "at 20m tea", rig.now().Add(-time.Hour), false)
	rig.after(0)
	rig.expect("an old message", "Watch 4: Tue 10 Mar 2026, 16:50 UTC\n│ tea", "(40 min late) tea")
}

func TestAFileThatIsReplacedDeletedAndMadeAgain(t *testing.T) {
	rig := newWatchRig(t)
	call, folder := rig.session(), t.TempDir()
	path := filepath.Join(folder, "build.log")
	rig.write(path, "one")
	if text, isRefused := call(map[string]any{"do": "add", "file": path, "repeat": true, "note": "look"}); isRefused || !strings.Contains(text, "build.log changes, each time") {
		t.Fatal(text)
	}
	rig.sent()
	steps := []struct {
		do   func() error
		want string
	}{
		{func() error { return nil }, ""},
		{func() error { return os.WriteFile(path, []byte("three"), 0o600) }, "build.log changed\n│ look"},
		{func() error { // as long and as old as the one before
			old, err := os.Stat(path)
			other := filepath.Join(folder, "other")
			return errors.Join(err, os.WriteFile(other, []byte("eerht"), 0o600), os.Chtimes(other, old.ModTime(), old.ModTime()), os.Rename(other, path))
		}, "build.log changed"},
		{func() error { return os.Remove(path) }, "build.log is gone"},
		{func() error { return nil }, ""},
		{func() error { return os.WriteFile(path, nil, 0o600) }, "build.log is there now"},
	}
	for i, step := range steps {
		if err := step.do(); err != nil {
			t.Fatal(err)
		}
		wants := []string{}
		if step.want != "" {
			wants = append(wants, step.want)
		}
		rig.after(watchFileEvery)
		rig.expect(fmt.Sprint("step ", i), wants...)
	}
}

func TestWatchLimits(t *testing.T) {
	rig := newWatchRig(t)
	for i := range mostWatches + 1 {
		chat := MakeRouteKey("telegram", guestTestGroup, ptrI64Val(int64(i/mostWatchesAChat)))
		if i == mostWatchesAChat { // still the first chat
			if _, err := rig.b.startWatch(watch{Chat: MakeRouteKey("telegram", guestTestGroup, ptrI64Val(0)), At: rig.now()}); err == nil || !strings.Contains(err.Error(), "this chat has 10") {
				t.Fatalf("one more in a chat: %v", err)
			}
		}
		_, err := rig.b.startWatch(watch{Chat: chat, At: rig.now(), Note: strings.Repeat("ü", watchNoteLimit)})
		if i < mostWatches && err != nil || i == mostWatches && (err == nil || !strings.Contains(err.Error(), "C3 has 30")) {
			t.Fatalf("watch %d: %v", i+1, err)
		}
	}
	if text, buttons := rig.b.watchList(MakeRouteKey("telegram", guestTestOwner, nil)); utf16Len(text) > 4096 || len(buttons) != mostWatches {
		t.Errorf("the owner's list has %d characters and %d buttons", utf16Len(text), len(buttons))
	}
	for _, note := range []string{strings.Repeat("ü", watchNoteLimit+1)} {
		if _, err := rig.b.newWatch(watchChat, rig.now(), "", "", note); err == nil {
			t.Error("a note of any length was taken")
		}
	}
}

// isNoWatch: a greeting or a word about held messages comes when it likes.
func isNoWatch(text string) bool { return !strings.HasPrefix(text, "👁 ") }

// busyWatch has an event at each look, and somebody writes before each.
func busyWatch(t *testing.T, looks int, writer int64, isReacting bool) (rig *watchRig, posts []time.Time) {
	rig = newWatchRig(t)
	size := int64(0)
	rig.b.watches.stat = func(string) (fileState, error) { size++; return fileState{IsThere: true, Size: size}, nil }
	if text, isRefused := rig.session()(map[string]any{"do": "add", "file": "/x/build.log", "repeat": true}); isRefused {
		t.Fatal(text)
	}
	rig.sent()
	rig.ch.onSend = func() { posts = append(posts, rig.now()) }
	for range looks {
		in := messageFrom(guestTestGroup, writer, 1, "hello")
		in.TopicID = topicPointer(watchChat)
		if writer == guestTestOwner && isReacting {
			in = &c3types.Inbound{Channel: in.Channel, ChatID: in.ChatID, TopicID: in.TopicID, ConvKind: in.ConvKind, Sender: in.Sender, Kind: c3types.InboundReaction,
				Event: &c3types.InboundEvent{Reaction: &c3types.ReactionEvent{MessageID: 1, Added: []string{"👍"}}}}
		}
		NewBrokerHost(rig.b, "telegram").Emit(in)
		rig.after(watchFileEvery)
	}
	return rig, posts
}

func TestABusyWatchIsToldLessAndLess(t *testing.T) {
	rig, posts := busyWatch(t, 1200, guestTestOwner, false)
	if len(posts) < 85 || len(posts) > 100 {
		t.Fatalf("%d posts in 100 minutes", len(posts))
	}
	for i := 1; i < len(posts); i++ {
		if gap, want := posts[i].Sub(posts[i-1]), time.Second<<(i/watchPosts); gap < want || gap > want+2*watchFileEvery {
			t.Fatalf("post %d came %v after the one before, want about %v", i+1, gap, want)
		}
	}
	texts := slices.DeleteFunc(rig.sent(), isNoWatch)
	if text := texts[len(texts)-1]; !strings.Contains(text, " more since the last post)") {
		t.Errorf("the last post doesn't count what it stands for: %q", text)
	}
	if busy := (&watch{Posts: 1000}); busy.pace() != time.Hour {
		t.Errorf("the slowest pace is %v", busy.pace())
	}
	rig.after(2 * time.Hour) // its last event was long ago, so this one begins anew
	rig.sent()
	rig.after(2 * time.Hour)
	if posts := rig.list()[0].Posts; posts > 2 {
		t.Errorf("after hours of rest it still counts %d posts", posts)
	}
}

// Neither a guest's word counts nor the owner's reaction.
func TestAWatchThatNobodyAnswersPauses(t *testing.T) {
	t.Run("a guest writes", func(t *testing.T) { testPause(t, guestTestAsha) })
	t.Run("the owner reacts", func(t *testing.T) { testPause(t, guestTestOwner) })
}

func testPause(t *testing.T, writer int64) {
	rig, _ := busyWatch(t, 200, writer, true)
	texts, events := slices.DeleteFunc(rig.sent(), isNoWatch), 0
	for _, text := range texts {
		if events++; strings.Contains(text, "more since") {
			more := 0
			_, _ = fmt.Sscanf(text[strings.Index(text, "(")+1:], "%d", &more)
			events += more
		}
	}
	if last := texts[len(texts)-1]; events != watchUnheard || !strings.Contains(last, "⏸ Watch 1 is paused") {
		t.Fatalf("%d events were told, the last with %q", events, last)
	}
	if text, buttons := rig.b.watchList(watchChat); !strings.Contains(text, "paused") || len(buttons) != 2 {
		t.Fatalf("the list: %q with %v", text, buttons)
	} else if got := rig.tap(watchChat, buttons[0][0].Data, guestTestOwner); got != "It goes on." {
		t.Fatalf("Go on: %q", got)
	}
	for range watchUnheard - 1 {
		rig.after(time.Hour)
	}
	if texts := slices.DeleteFunc(rig.sent(), isNoWatch); len(texts) != watchUnheard-1 || strings.Contains(texts[len(texts)-1], "paused") {
		t.Errorf("Go on didn't begin the count anew: %q", texts)
	}
}

func (rig *watchRig) tap(chat RouteKey, data string, userID int64) string {
	rig.Helper()
	before := len(rig.ch.answersSnapshot())
	in := &c3types.Inbound{Channel: chat.Channel, ChatID: chat.ChatID, TopicID: topicPointer(chat), Kind: c3types.InboundCallback,
		Event: &c3types.InboundEvent{Callback: &c3types.CallbackEvent{CallbackID: "cb", MessageID: rig.ch.replyReturnID, Data: data, Actor: c3types.Sender{UserID: userID}}}}
	worker := &RouteWorker{key: chat, broker: rig.b}
	worker.flushEvent(rig.Context(), in)
	answers := rig.ch.answersSnapshot()[before:]
	if len(answers) != 1 {
		rig.Fatalf("the tap got %d answers", len(answers))
	}
	return answers[0].Text
}

func TestStopButtons(t *testing.T) {
	rig := newWatchRig(t)
	rig.says("/watch at 18:30 one")
	rig.says("/watch at 19:30 two")
	stop := rig.ch.sendRepliesSnapshot()[0].Buttons[0][0].Data
	rig.sent()
	elsewhere, owners := MakeRouteKey("telegram", guestTestGroup, ptrI64Val(9)), MakeRouteKey("telegram", guestTestOwner, nil)
	const gone = "⌛ This watch is gone already."
	for _, test := range []struct {
		chat   RouteKey
		data   string
		userID int64
		want   string
	}{
		{watchChat, stop, guestTestMember, t3AnswerNotOperator}, {watchChat, stop, guestTestAsha, t3AnswerNotOperator}, {elsewhere, stop, guestTestOwner, gone},
		{watchChat, stop + "1", guestTestOwner, gone}, {watchChat, watchCardPrefix + "stop:1", guestTestOwner, gone}, {watchChat, watchCardPrefix, guestTestOwner, gone},
		{watchChat, stop, guestTestSecondOperator, "Stopped."}, {watchChat, stop, guestTestOwner, gone},
	} {
		if got := rig.tap(test.chat, test.data, test.userID); got != test.want {
			t.Errorf("a tap on %s by %d = %q, want %q", test.data, test.userID, got, test.want)
		}
	}
	rig.expect("the stop", "👁 Stopped: Watch 1: Tue 10 Mar 2026, 18:30 UTC\n│ one")
	text, buttons := rig.b.watchList(owners)
	if !strings.Contains(text, "2: telegram · c3: two: Tue 10 Mar 2026, 19:30 UTC") || len(buttons) != 1 {
		t.Fatalf("the owner's list: %q, %v", text, buttons)
	}
	if got := rig.tap(owners, buttons[0][0].Data, guestTestOwner); got != "Stopped." || !strings.HasPrefix(lastEdit(&rig.ch.fakeChannel), "No watches here.") {
		t.Errorf("a stop in the list = %q, the list then: %q", got, lastEdit(&rig.ch.fakeChannel))
	}
	rig.after(12 * time.Hour)
	rig.expect("after they were stopped")
	rig.says("/watch at 18:30 three")
	if left := rig.list(); len(left) != 1 || left[0].ID != 3 {
		t.Errorf("a number was used again: %+v", left)
	}
}

func TestADamagedListIsPutAsideAndTold(t *testing.T) {
	for name, content := range map[string]string{"cut": `{"version":1,"watches":[{"id":1`, "empty": "", "null": "null", "of another kind": `{"version":1,"watches":[null]}`,
		"number 0": `{"version":2,"watches":[{"id":0,"file":"/x"}]}`, "one number twice": `{"version":2,"watches":[{"id":1,"file":"/x"},{"id":1,"file":"/y"}]}`,
		"posts": `{"version":2,"watches":[{"id":1,"file":"/x","posts":-10}]}`, "unheard": `{"version":2,"watches":[{"id":1,"file":"/x","unheard":-10}]}`,
		"more": `{"version":2,"watches":[{"id":1,"file":"/x","event":{"more":-1}}]}`, "waits for nothing": `{"version":2,"watches":[{"id":1}]}`, "next": `{"version":2,"next":-1}`,
		"allowed without a command": `{"version":2,"watches":[{"id":1,"file":"/x","command":{"allowed":true}}]}`,
		"no pace":                   `{"version":2,"watches":[{"id":1,"command":{"text":"ls","folder":"/","words":["/bin/ls"]}}]}`,
		"a slow pace":               `{"version":2,"watches":[{"id":1,"command":{"text":"ls","folder":"/","words":["/bin/ls"],"every":86400000000001}}]}`,
		"no program":                `{"version":2,"watches":[{"id":1,"command":{"text":"ls","folder":"/","every":60000000000}}]}`,
		"any program":               `{"version":2,"watches":[{"id":1,"command":{"text":"ls","folder":"/","words":["ls"],"every":60000000000}}]}`,
		"a folder of C3's own":      `{"version":2,"watches":[{"id":1,"command":{"text":"ls","words":["/bin/ls"],"every":60000000000,"folder":"."}}]}`,
		"failures":                  `{"version":2,"watches":[{"id":1,"command":{"text":"ls","folder":"/","words":["/bin/ls"],"every":60000000000,"failures":-1}}]}`} {
		t.Run(name, func(t *testing.T) {
			rig := newWatchRig(t)
			if err := os.MkdirAll(filepath.Dir(watchFilePath(t)), 0o700); err != nil {
				t.Fatal(err)
			}
			rig.write(watchFilePath(t), content)
			rig.ch.isDown = true
			rig.after(0)
			rig.restart()
			rig.ch.isDown = false
			rig.after(0)
			rig.expect("the owner hears it", "to the owner: ⚠️ C3's list of watches was damaged")
			rig.after(time.Hour)
			rig.expect("once")
			aside, _ := filepath.Glob(watchFilePath(t) + ".damaged-*")
			if len(aside) != 1 {
				t.Fatalf("put aside: %v", aside)
			}
			if kept, _ := os.ReadFile(aside[0]); string(kept) != content {
				t.Errorf("what is kept is %q", kept)
			}
			rig.says("/watch at 18:30 again")
			rig.expect("a new one", "Watch 1")
		})
	}
	t.Run("of a newer C3", func(t *testing.T) {
		rig := newWatchRig(t)
		if err := os.MkdirAll(filepath.Dir(watchFilePath(t)), 0o700); err != nil {
			t.Fatal(err)
		}
		const newer = `{"version":3,"watches":{"of":"another shape"}}`
		rig.write(watchFilePath(t), newer)
		rig.ch.isDown = true
		rig.after(0)
		rig.ch.isDown = false
		rig.after(time.Minute)
		rig.after(time.Hour)
		rig.expect("once", "to the owner: ⚠️ C3's watches don't run: a newer C3")
		rig.says("/watch at 18:30 x")
		rig.expect("no new one", "No watch was made: a newer C3")
		if text, isRefused := rig.session()(map[string]any{"do": "stop", "id": 1}); !isRefused || !strings.HasPrefix(text, "a newer C3") || strings.Contains(text, errWatchGone.Error()) {
			t.Errorf("stop = %q", text)
		}
		if kept, _ := os.ReadFile(watchFilePath(t)); string(kept) != newer {
			t.Errorf("it was changed to %q", kept)
		}
	})
}

func TestAPanicInTheLoopLeavesNoLock(t *testing.T) {
	rig := newWatchRig(t)
	rig.says("/watch at 12:20 tea")
	rig.sent()
	rig.b.watches.now = func() time.Time { panic("in a look") }
	rig.b.lookAtWatches(false)
	if !rig.b.watches.mu.TryLock() {
		t.Fatal("the watches stand still for good")
	}
	rig.b.watches.now = rig.now
	rig.b.watches.mu.Unlock()
	rig.after(20 * time.Minute)
	rig.expect("the event", "tea")
}

// A list that began anew uses the numbers again, even in the same second.
func TestAnOldButtonDoesNotStopANewWatch(t *testing.T) {
	rig := newWatchRig(t)
	rig.says("/watch at 12:20 tea")
	_, old := rig.b.watchList(watchChat)
	rig.sent()
	rig.b.Shutdown()
	if err := os.Remove(watchFilePath(t)); err != nil {
		t.Fatal(err)
	}
	rig.restart()
	rig.says("/watch at 12:20 other")
	rig.expect("made", "Watch 1")
	if got := rig.tap(watchChat, old[0][0].Data, guestTestOwner); got != "⌛ This watch is gone already." || len(rig.list()) != 1 {
		t.Errorf("the old button: %q", got)
	}
}

func TestAWatchThatCannotBeSavedOrShownIsNotMade(t *testing.T) {
	rig := newWatchRig(t)
	rig.ch.isTopicGone = true
	rig.b.mutateMappings(func(mf *mappings.MappingsFile) {
		telegram := mf.Channels["telegram"]
		telegram.MasterUserID = 0
		mf.Channels["telegram"] = telegram
	}) // no owner to tell
	rig.says("/watch at 18:30 x")
	rig.ch.isTopicGone = false
	if left := rig.list(); len(left) != 0 {
		t.Errorf("nobody can have seen it, and it is there: %+v", left)
	}
	if err := os.RemoveAll(filepath.Dir(watchFilePath(t))); err != nil {
		t.Fatal(err)
	}
	rig.write(filepath.Dir(watchFilePath(t)), "no folder")
	rig.says("/watch at 18:30 x")
	rig.expect("not saved", "No watch was made: the watch can't be saved")
	if left := rig.list(); len(left) != 0 {
		t.Errorf("it is there all the same: %+v", left)
	}

	rig = newWatchRig(t)
	rig.b.mutateMappings(func(mf *mappings.MappingsFile) {
		telegram := mf.Channels["telegram"]
		telegram.MasterUserID = 0
		mf.Channels["telegram"] = telegram
		mf.AddGuestGroup(guestTestGroup)
	})
	if _, err := rig.b.startWatch(watch{Chat: watchChat, File: "/x"}); !errors.Is(err, errNoOwner) || len(rig.list()) != 0 {
		t.Errorf("a guest chat without an owner who could see it: %v, %+v", err, rig.list())
	}
}

func TestATopicThatIsGone(t *testing.T) {
	rig := newWatchRig(t)
	rig.says("/watch at 12:20 tea")
	rig.sent()
	rig.ch.isTopicGone = true
	rig.after(20 * time.Minute)
	rig.expect("the owner's chat", "to the owner: ⚠️ C3 couldn't say this in telegram · c3 (message thread not found):\n👁 tea")
	rig.after(time.Hour)
	rig.expect("once")
}

func TestAWatchInAGuestChatNeedsTheOwnersTap(t *testing.T) {
	rig := newWatchRig(t)
	rig.b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
	call := rig.session()
	add := map[string]any{"do": "add", "at": "20m", "note": "tea"}
	ask := func() (allow string) {
		t.Helper()
		if text, isRefused := call(add); isRefused || !strings.Contains(text, "asked the owner") {
			t.Fatal(text)
		}
		cards := rig.ch.sendRepliesSnapshot()
		return cards[len(cards)-1].Buttons[0][0].Data
	}
	allow := ask()
	rig.expect("the card", "to the owner: 👁 A session in \"telegram · c3\" wants a watch. What it tells comes here.\n\n⚠️ Guests write to that session in \"guest group main › c3\".\n\nTue 10 Mar 2026, 12:20 UTC\n│ tea")
	if text, isRefused := call(add); !isRefused || !strings.Contains(text, "asks for this already") {
		t.Errorf("a second card: %q", text)
	}
	owners := MakeRouteKey("telegram", guestTestOwner, nil)
	rig.tap(owners, allow, guestTestSecondOperator)
	if left := rig.list(); len(left) != 0 {
		t.Fatalf("made without the owner: %+v", left)
	}
	rig.tap(owners, allow, guestTestOwner)
	rig.expect("made", "to the owner: About guest group main › c3:\n👁 Watch 1: ")
	for _, do := range []string{"list", "read", "stop"} {
		if text, isRefused := call(map[string]any{"do": do, "id": 1}); !isRefused || strings.Contains(text, "tea") {
			t.Errorf("%s = %q", do, text)
		}
	}
	rig.after(20 * time.Minute)
	rig.expect("the event", "to the owner: About guest group main › c3:\n👁 tea")
	allow = ask()
	rig.after(time.Hour / 2)
	rig.tap(owners, allow, guestTestOwner)
	if left := rig.list(); len(left) != 0 || !strings.Contains(lastEdit(&rig.ch.fakeChannel), "the time is over") {
		t.Errorf("a tap after the time: %+v, %q", left, lastEdit(&rig.ch.fakeChannel))
	}
}

func TestTheWatchToolRefuses(t *testing.T) {
	rig := newWatchRig(t)
	call := rig.session()
	secret := strings.Repeat("s3cret", 5)
	config := filepath.Join(os.Getenv("XDG_CONFIG_HOME"), "c3", "mappings.json")
	rig.write(config, `{"bot_token": "`+secret+`"}`)
	link := filepath.Join(t.TempDir(), "harmless")
	if err := os.Symlink(config, link); err != nil {
		if runtime.GOOS == "windows" {
			t.Skipf("symlinks unavailable on Windows: %v", err)
		}
		t.Fatal(err)
	}
	for _, test := range []struct {
		args map[string]any
		want string
	}{
		{map[string]any{"do": "add", "at": "20m", "chat_id": -200}, "chat_id is not a tool argument"},
		{map[string]any{"do": "add", "at": "20m", "topic_id": nil}, "topic_id is not a tool argument"},
		{map[string]any{"do": "add", "at": "20m", "channel": "feature-x"}, "is not held by this session"},
		{map[string]any{"do": "add", "at": "20m", "chat": "feature-x"}, `no argument "chat"`},
		{map[string]any{"do": "add", "at": 20}, `can't read the argument "at"`},
		{map[string]any{"do": "add", "at": "20m", "repeat": "yes"}, `can't read the argument "repeat"`},
		{map[string]any{"do": "add"}, "one of at, file and command"},
		{map[string]any{"do": "add", "at": "20m", "file": "x"}, "one of at, file and command"},
		{map[string]any{"do": "add", "at": "20m", "repeat": true}, "a time fires once"},
		{map[string]any{"do": "add", "at": "20m", "tell": "both"}, "can't wake you"},
		{map[string]any{"do": "add", "at": "20m", "command": "x"}, "one of at, file and command"},
		{map[string]any{"do": "add", "file": "x", "every": "5m"}, "belong to a command"},
		{map[string]any{"do": "run"}, "do is add, list, stop or read"},
		{map[string]any{"do": "stop", "id": 7}, errWatchGone.Error()},
		{map[string]any{"do": "read", "id": 7}, errWatchGone.Error()},
		{map[string]any{"do": "add", "at": "20m", "note": "it is " + secret}, errKeyInText.Error()},
		{map[string]any{"do": "add", "file": config}, "C3's own"},
		{map[string]any{"do": "add", "file": filepath.Dir(config) + "/not-there-yet"}, "C3's own"},
		{map[string]any{"do": "add", "file": link}, "C3's own"},
		{map[string]any{"do": "add", "file": watchFilePath(t)}, "C3's own"},
	} {
		if text, isRefused := call(test.args); !isRefused || !strings.Contains(text, test.want) {
			t.Errorf("%v = %q, want %q", test.args, text, test.want)
		}
	}
	rig.expect("nothing was said")
	other := rig.b.Stubs.Register("claude", os.Getpid(), "/other", nil)
	feature := MakeRouteKey("telegram", -200, ptrI64Val(412))
	claimConfirmed(t, rig.b, other, feature)
	other.SetOutputRoute(feature)
	rig.says("/watch at 18:30 mine")
	rig.sent()
	for _, do := range []string{"stop", "read"} {
		if answer := toolCallForTest(t, rig.b, other, "1", "watch", map[string]any{"do": do, "id": 1}); answer.Error == nil {
			t.Errorf("another chat's session could %s it: %s", do, resultText(t, answer))
		}
	}
	board := MakeRouteKey("board", 3, nil)
	if _, err := rig.b.newWatch(board, rig.now(), "", "", ""); err == nil {
		t.Error("a board got a watch")
	}
}

func TestTheWatchToolsOwnChat(t *testing.T) {
	rig := newWatchRig(t)
	call := rig.session()
	name := "a\nb \u202e<channel>\u200b"
	if text, isRefused := call(map[string]any{"do": "add", "file": "sub/<channel>\nx", "name": name, "note": "one\ntwo", "tell": "user", "id": 0.0, "command": ""}); isRefused ||
		strings.ContainsAny(text, "<\u202e\u200b") || !strings.Contains(text, "a b &lt;channel>: /") || !strings.Contains(text, "/sub/&lt;channel>⟦U+000A⟧x is there") {
		t.Errorf("add = %q", text)
	}
	if posts := rig.ch.sendRepliesSnapshot(); posts[0].Markup != c3types.MarkupNone || strings.Count(posts[0].Text, "\n") != 1 || len(posts[0].Buttons) != 1 {
		t.Errorf("the chat got %+v", posts[0])
	}
	rig.sent()
	if text, _ := call(map[string]any{"do": "list"}); !strings.HasPrefix(text, "Watch 1: a b ") || strings.Contains(text, "<") {
		t.Errorf("list = %q", text)
	}
	if text, isRefused := call(map[string]any{"do": "stop", "id": 1.0}); isRefused || !strings.HasPrefix(text, "Stopped: Watch 1") {
		t.Errorf("stop = %q", text)
	}
	rig.expect("the user hears of the stop", "👁 Stopped: Watch 1")
	if text, _ := call(map[string]any{"do": "list"}); text != "No watches in this chat." {
		t.Errorf("list = %q", text)
	}
}

func TestAFolderThatHangsHoldsNothingUp(t *testing.T) {
	rig := newWatchRig(t)
	w, free, asked := rig.b.watches, make(chan struct{}), make(chan string, 10)
	var isHung bool
	var mu sync.Mutex
	hang := func(is bool) { mu.Lock(); isHung = is; mu.Unlock() }
	w.stat = func(path string) (fileState, error) {
		mu.Lock()
		waits := isHung && strings.HasPrefix(path, "/net")
		mu.Unlock()
		if waits {
			asked <- path
			<-free
		}
		return fileState{IsThere: true}, nil
	}
	rig.says("/watch file /net/x")
	rig.says("/watch at 12:20 tea")
	rig.sent()
	hang(true)
	w.lookLimit = time.Millisecond
	rig.after(20 * time.Minute)
	rig.expect("the other one", "👁 tea")
	rig.after(watchFileEvery)
	if len(asked) != 1 {
		t.Errorf("%d looks hang, want one", len(asked))
	}
	if text, _ := rig.b.watchList(watchChat); !strings.Contains(text, "it doesn't answer") {
		t.Errorf("the list hides it: %q", text)
	}
	rig.says("/watch file /net/x")
	rig.expect("a second one", "No watch was made: C3 can't look at that file: it doesn't answer")
	hang(false)
	close(free)
	waitUntil(t, "the look to end", func() bool { w.mu.Lock(); defer w.mu.Unlock(); return len(w.looks) == 0 })
	w.stat = func(path string) (fileState, error) { return fileState{}, errors.New("permission denied") }
	w.lookLimit = time.Minute
	rig.after(watchFileEvery)
	rig.expect("what can't be seen is no change")
}

func TestTheWatchLoop(t *testing.T) {
	rig := newWatchRig(t)
	ended := make(chan struct{})
	go func() { rig.b.runWatches(); close(ended) }()
	defer func() { rig.b.Shutdown(); <-ended }() // it writes into the test's folder
	waitUntil(t, "the first round", func() bool {
		rig.b.watches.mu.Lock()
		defer rig.b.watches.mu.Unlock()
		return !rig.b.watches.started.IsZero()
	})
	rig.says("/watch at 12:20 tea")
	rig.mu.Lock()
	rig.clock = rig.clock.Add(20 * time.Minute)
	rig.mu.Unlock()
	rig.says("/watch at 23:00 x") // wakes it
	waitUntil(t, "the event", func() bool {
		return slices.ContainsFunc(rig.ch.sendRepliesSnapshot(), func(reply c3types.ReplyArgs) bool { return reply.Text == "👁 tea" })
	})
	waitUntil(t, "it to be ticked off", func() bool {
		found, _, _ := rig.b.watches.of(func(watch *watch) bool { return watch.IsUntold })
		return len(found) == 0
	})
	if wait := rig.b.watches.pause(); wait != watchClock {
		t.Errorf("it waits %v for a time that is hours away, and a sleep in between would go unseen", wait)
	}
	rig.says("/watch at 12:20 x")
	rig.says("/watch file /x/y")
	if wait := rig.b.watches.pause(); wait != watchFileEvery {
		t.Errorf("it waits %v between two looks at a file", wait)
	}
}

// In a bubble the clock runs by itself, and only while all wait.
func TestTheWatchLoopWakesInTimeAndNoticesASleep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rig := newWatchRig(t)
		var slept atomic.Int64
		rig.b.watches.now = func() time.Time { return time.Now().Add(time.Duration(slept.Load())).Round(0) }
		posts := make(chan string, 10)
		rig.ch.onSend = func() { posts <- time.Now().Format("15:04:05") }
		begun := time.Now()
		rig.b.StartWatches()
		rig.b.watchCommand(watchChat, "at 20m7s tea", begun, false)
		<-posts
		if at := <-posts; at != begun.Add(20*time.Minute+7*time.Second).Format("15:04:05") {
			t.Errorf("begun at %s, told at %s", begun.Format("15:04:05"), at)
		}
		rig.b.watchCommand(watchChat, "at 30m tea", time.Now(), false)
		<-posts
		synctest.Wait()
		rig.sent()
		slept.Store(int64(2 * time.Hour))
		<-posts
		synctest.Wait()
		rig.expect("after a sleep", "min late: the computer was asleep) tea")
	})
}

func TestC3sOwnFilesThroughALink(t *testing.T) {
	rig := newWatchRig(t)
	call, folder := rig.session(), t.TempDir()
	state := filepath.Dir(watchFilePath(t))
	if err := os.MkdirAll(filepath.Join(state, "sub", "deep"), 0o700); err != nil {
		t.Fatal(err)
	}
	own := filepath.Join(state, "sub", "log")
	rig.write(own, "x")
	link := func(to, name string) string {
		t.Helper()
		path := filepath.Join(folder, name)
		if err := os.Symlink(to, path); err != nil {
			if runtime.GOOS == "windows" {
				t.Skipf("symlinks unavailable on Windows: %v", err)
			}
			t.Fatal(err)
		}
		return path
	}
	outward := filepath.Join(state, "sub", "outward")
	if err := os.Symlink(folder, outward); err != nil {
		if runtime.GOOS == "windows" {
			t.Skipf("symlinks unavailable on Windows: %v", err)
		}
		t.Fatal(err)
	}
	inside := link(filepath.Join(state, "sub"), "folder")
	for _, path := range []string{link(own, "file"), link(state, "state"), inside, inside + "/log", inside + "/deep", inside + "/not-there-yet", inside + "/no/way", inside + "/outward", link(inside, "twice")} {
		if text, isRefused := call(map[string]any{"do": "add", "file": path, "repeat": true}); !isRefused || !strings.Contains(text, errC3sOwn.Error()) || strings.Contains(text, folder) {
			t.Errorf("%s: %q", path, text)
		}
	}

	later := filepath.Join(folder, "later")
	if text, isRefused := call(map[string]any{"do": "add", "file": later, "repeat": true}); isRefused {
		t.Fatal(text)
	}
	rig.after(0)
	rig.sent()
	link(own, "later")
	for range 130 {
		rig.write(own, rig.now().String())
		rig.after(time.Minute)
	}
	rig.expect("told once, after an hour", "👁 C3 hasn't been able to look at this for an hour: "+errC3sOwn.Error()+". It goes on trying.\nWatch 1: ")
	if text, _ := rig.b.watchList(watchChat); !strings.Contains(text, "C3's own") {
		t.Errorf("the list: %q", text)
	}
	if err := os.Remove(later); err != nil {
		t.Fatal(err)
	}
	rig.after(watchFileEvery)
	rig.write(later, "x")
	rig.after(watchFileEvery)
	rig.expect("another file there", "later is there now")
	if err := os.Remove(later); err != nil {
		t.Fatal(err)
	}
	link(own, "later")
	rig.after(time.Hour)
	rig.expect("the hour begins anew")
	rig.after(time.Hour)
	rig.expect("and is told again", "👁 C3 hasn't been able to look at this for an hour")
}

func TestAGuestChatElsewhereCountsToo(t *testing.T) {
	guests := MakeRouteKey("telegram", -200, ptrI64Val(412))
	for name, reach := range map[string]func(rig *watchRig, stub *Stub){
		"held by this connection": func(rig *watchRig, stub *Stub) { claimConfirmed(rig.T, rig.b, stub, guests) },
		"held by another one of the session": func(rig *watchRig, stub *Stub) {
			other := rig.b.Stubs.Register("claude", os.Getpid(), stub.CWD, nil)
			for _, stub := range []*Stub{stub, other} {
				stub.SetStableSessionID("one")
			}
			claimConfirmed(rig.T, rig.b, other, guests)
		},
	} {
		t.Run(name, func(t *testing.T) {
			rig := newWatchRig(t)
			rig.b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guests.ChatID) })
			stub := rig.b.Stubs.Register("claude", os.Getpid(), rig.TempDir(), nil)
			claimConfirmed(t, rig.b, stub, watchChat)
			stub.SetOutputRoute(watchChat)
			reach(rig, stub)
			rig.says("/watch at 18:30 private")
			rig.sent()
			for _, do := range []string{"list", "read", "stop"} {
				if answer := toolCallForTest(t, rig.b, stub, "1", "watch", map[string]any{"do": do, "id": 1}); answer.Error == nil {
					t.Errorf("%s = %q", do, resultText(t, answer))
				}
			}
			if text := resultText(t, toolCallForTest(t, rig.b, stub, "1", "watch", map[string]any{"do": "add", "at": "20m"})); !strings.Contains(text, "asked the owner") {
				t.Fatalf("add = %q", text)
			}
			card := rig.ch.sendRepliesSnapshot()[0]
			rig.expect("the card", "wants a watch. What it tells comes there.\n\n⚠️ Guests write to that session in \"guest group ")
			rig.tap(MakeRouteKey("telegram", guestTestOwner, nil), card.Buttons[0][0].Data, guestTestOwner)
			rig.expect("made in its own chat", "👁 Watch 2: ")
			if canRunTasks {
				answer := toolCallForTest(t, rig.b, stub, "1", "watch", map[string]any{"do": "add", "command": "ls"})
				if posts := rig.sent(); answer.Error != nil || len(posts) != 1 || !strings.HasPrefix(posts[0], "to the owner: ") || !strings.Contains(posts[0], "⚠️ Guests write to that session in \"guest group ") {
					t.Errorf("the card of a command: %q, %+v", posts, answer.Error)
				}
			}
		})
	}
}

func TestAChannelWithoutButtons(t *testing.T) {
	rig := newWatchRig(t)
	web := &webFakeChannel{fakeChannel: &fakeChannel{caps: &c3types.Capabilities{Channel: "web"}}}
	registerTestChannel(rig.b, web)
	stub, chat := rig.b.Stubs.Register("claude", os.Getpid(), rig.TempDir(), nil), MakeRouteKey("web", guestTestOwner, nil)
	claimConfirmed(t, rig.b, stub, chat)
	stub.SetOutputRoute(chat)
	path := filepath.Join(t.TempDir(), "log")
	text := resultText(t, toolCallForTest(t, rig.b, stub, "1", "watch", map[string]any{"do": "add", "file": path, "repeat": true}))
	if !strings.Contains(text, "without a button: stop it when they ask you to") || strings.Contains(text, "with its button") {
		t.Errorf("the agent hears %q", text)
	}
	rig.write(path, "x")
	rig.after(watchFileEvery)
	posts := web.sendRepliesSnapshot()
	if len(posts) != 2 {
		t.Fatalf("the web chat got %+v", posts)
	}
	for _, post := range posts {
		if len(post.Buttons) != 0 || !strings.HasSuffix(post.Text, "\n\nTo stop it, ask the agent here or send /watch in the private chat with the bot.") {
			t.Errorf("the web chat got %+v", post)
		}
	}
	if text, buttons := rig.b.watchList(MakeRouteKey("telegram", guestTestOwner, nil)); !strings.Contains(text, "1: web") || len(buttons) != 1 {
		t.Errorf("the private chat's list: %q, %v", text, buttons)
	}
}

func TestAClockThatIsSetBack(t *testing.T) {
	rig := newWatchRig(t)
	call, path := rig.session(), filepath.Join(t.TempDir(), "log")
	if text, isRefused := call(map[string]any{"do": "add", "file": path, "repeat": true}); isRefused {
		t.Fatal(text)
	}
	rig.sent()
	rig.write(path, "x")
	rig.after(watchFileEvery)
	rig.expect("before", "is there now")
	rig.write(path, "xx")
	rig.after(-24 * time.Hour)
	rig.expect("the last post was in the future", "changed")
	rig.write(path, "xxx")
	rig.ch.isDown = true
	rig.after(watchFileEvery)
	rig.ch.isDown = false
	rig.after(-24 * time.Hour)
	rig.expect("the next try was a day away", "changed")
}

func TestAWatchThatWasNeverShownIsShownFirst(t *testing.T) {
	rig := newWatchRig(t)
	kept := []byte{}
	rig.ch.onSend = func() { rig.b.lookAtWatches(false); kept, _ = os.ReadFile(watchFilePath(t)) } // the loop leaves it to startWatch
	rig.says("/watch at 12:20 tea")
	rig.expect("shown once", "👁 Watch 1: ")
	rig.after(0)
	rig.expect("and not again")
	rig.ch.onSend = nil
	rig.b.Shutdown()
	rig.write(watchFilePath(t), string(kept))
	rig.restart()
	rig.after(time.Hour)
	rig.expect("shown before it is told", "👁 Watch 1: Tue 10 Mar 2026, 12:20 UTC\n│ tea", "👁 (40 min late: C3 was off) tea")
}

// broken has C3's folder be a file for a while, so that nothing can be saved.
func (rig *watchRig) broken(during func()) {
	rig.Helper()
	folder := filepath.Dir(watchFilePath(rig.T))
	if err := os.Rename(folder, folder+"-aside"); err != nil {
		rig.Fatal(err)
	}
	rig.write(folder, "no folder")
	during()
	if err := errors.Join(os.Remove(folder), os.Rename(folder+"-aside", folder)); err != nil {
		rig.Fatal(err)
	}
}

func TestWhatCannotBeSavedIsSaidAndTriedAgain(t *testing.T) {
	rig := newWatchRig(t)
	call := rig.session()
	rig.says("/watch at 18:30 one")
	rig.says("/watch at 18:30 two")
	rig.broken(func() {
		if text, isRefused := call(map[string]any{"do": "stop", "id": 1}); isRefused || !strings.HasPrefix(text, "Stopped: Watch 1") || !strings.HasSuffix(text, watchUnsaved) {
			t.Errorf("stop = %q", text)
		}
		rig.after(watchFileEvery)
	})
	if kept, _ := os.ReadFile(watchFilePath(t)); !strings.Contains(string(kept), `"one"`) {
		t.Fatal("it was saved all the same")
	}
	rig.after(watchFileEvery)
	if kept, _ := os.ReadFile(watchFilePath(t)); strings.Contains(string(kept), `"one"`) || !strings.Contains(string(kept), `"two"`) {
		t.Errorf("the next look saved %s", kept)
	}
}

func TestAnEntryThatIsUntoldWithoutAnEvent(t *testing.T) {
	rig := newWatchRig(t)
	rig.says("/watch at 12:20 tea")
	kept, err := os.ReadFile(watchFilePath(t))
	if err != nil {
		t.Fatal(err)
	}
	rig.write(watchFilePath(t), strings.Replace(string(kept), `"id": 1,`, `"id": 1, "untold": true,`, 1))
	rig.restart()
	rig.after(0)
	rig.sent()
	rig.after(20 * time.Minute)
	rig.expect("it fires", "👁 tea")
}

func TestLooksThatHangAreCapped(t *testing.T) {
	rig := newWatchRig(t)
	free := make(chan struct{})
	defer close(free)
	rig.b.watches.stat = func(path string) (fileState, error) {
		if strings.HasPrefix(path, "/net") {
			<-free
		}
		return fileState{}, nil
	}
	rig.b.watches.lookLimit = time.Millisecond
	for i := range mostHanging {
		rig.says(fmt.Sprintf("/watch file /net/%d", i))
	}
	rig.sent()
	rig.b.watches.lookLimit = time.Minute
	rig.says("/watch file /tmp/x")
	rig.expect("one more", "No watch was made: C3 waits for 10 files or folders that don't answer")
}

func TestAChatThatIsNoLongerAllowed(t *testing.T) {
	rig := newWatchRig(t)
	rig.says("/watch at 12:20 tea")
	rig.sent()
	rig.b.mutateMappings(func(mf *mappings.MappingsFile) { mf.Allowlist.Groups = nil })
	rig.after(20 * time.Minute)
	rig.expect("the owner hears it", "to the owner: ⚠️ C3 couldn't say this in telegram · c3 (C3's allowlist no longer admits it):\n👁 tea")
}

func TestWithoutAKnownOwner(t *testing.T) {
	for _, isGuests := range []bool{false, true} {
		rig := newWatchRig(t)
		rig.says("/watch at 12:20 tea")
		rig.sent()
		rig.b.mutateMappings(func(mf *mappings.MappingsFile) {
			telegram := mf.Channels["telegram"]
			telegram.MasterUserID = 0
			mf.Channels["telegram"] = telegram
			mf.AddAllowedUser(0)
			if isGuests {
				mf.AddGuestGroup(guestTestGroup)
			}
		})
		rig.ch.isTopicGone = !isGuests
		rig.after(20 * time.Minute)
		rig.expect("nobody is there to hear it")
		if left := rig.list(); len(left) != 1 || !left[0].IsUntold {
			t.Errorf("it counts as told: %+v", left)
		}
	}
}

func TestAFileThatChangedWhileC3WasOff(t *testing.T) {
	rig := newWatchRig(t)
	path := filepath.Join(t.TempDir(), "log")
	rig.says("/watch file " + path)
	rig.after(0)
	rig.sent()
	rig.write(path, "x")
	rig.restart()
	rig.after(time.Hour)
	rig.expect("after the restart", "log is there now while C3 was off")
}

func TestAStopDuringAPost(t *testing.T) {
	rig := newWatchRig(t)
	rig.says("/watch at 12:20 one")
	rig.says("/watch at 12:20 two")
	rig.sent()
	rig.ch.onSend = func() {
		rig.ch.onSend = nil
		_, _, _ = rig.b.watches.change(1, isAnyWatch, func(*watch) { rig.b.watches.drop(1) })
	}
	rig.after(20 * time.Minute)
	rig.after(watchChatPace)
	rig.expect("both", "one", "two")
	if left := rig.list(); len(left) != 0 {
		t.Errorf("still there: %+v", left)
	}
}

func TestASlowChatHoldsUpNoOther(t *testing.T) {
	rig := newWatchRig(t)
	size := atomic.Int64{}
	rig.b.watches.stat = func(string) (fileState, error) { return fileState{IsThere: true, Size: size.Load()}, nil }
	slow, isSlow, free := MakeRouteKey("telegram", guestTestOwner, nil), atomic.Bool{}, make(chan struct{})
	for _, wanted := range []watch{
		{Chat: slow, File: "/x/log", IsRepeated: true, Seen: fileState{IsThere: true}}, {Chat: slow, At: rig.now().Add(time.Hour), Note: "next"}, {Chat: watchChat, At: rig.now().Add(time.Hour), Note: "tea"},
	} {
		if _, err := rig.b.startWatch(wanted); err != nil {
			t.Fatal(err)
		}
	}
	rig.after(0)
	rig.sent()
	rig.ch.before = func(args c3types.ReplyArgs) {
		if args.TopicID == nil && isSlow.Load() {
			<-free
		}
	}
	isSlow.Store(true)
	rig.b.watches.postLimit = time.Millisecond
	begun := time.Now()
	size.Store(1)
	rig.after(watchFileEvery) // hangs
	size.Store(2)
	rig.after(time.Hour)
	waitUntil(t, "the other chat's", func() bool { return len(rig.ch.sendRepliesSnapshot()) == 1 })
	rig.expect("only that", "👁 tea")
	size.Store(3)
	rig.after(watchFileEvery)
	if waited := time.Since(begun); waited > 15*time.Second {
		t.Errorf("the rounds waited %v for the slow chat", waited)
	}
	rig.b.watches.postLimit = time.Minute
	isSlow.Store(false)
	close(free)
	waitUntil(t, "the slow post", func() bool {
		rig.b.watches.mu.Lock()
		defer rig.b.watches.mu.Unlock()
		return len(rig.b.watches.posting) == 0
	})
	rig.after(time.Hour)
	rig.after(watchFileEvery)
	rig.expect("then in turn", "to the owner: 👁 /x/log changed", "next", "to the owner: 👁 /x/log changed, Tue 10 Mar 2026, 13:00 UTC (1 more since the last post)")
}

// Telegram has the message, but its answer doesn't come. The user then sees a watch, so there must be one.
func TestAWatchWhoseShowingIsUncertain(t *testing.T) {
	rig := newWatchRig(t)
	rig.ch.isAnswerLost = true
	rig.says("/watch at 12:20 tea")
	rig.ch.isAnswerLost = false
	rig.expect("shown, and C3 can't know", "👁 Watch 1: ", watchUnshown)
	rig.after(59 * time.Second)
	rig.expect("not at once")
	rig.after(time.Second)
	rig.expect("shown again", "👁 Watch 1: ")
	call := rig.session()
	rig.ch.isDown = true
	if text, isRefused := call(map[string]any{"do": "add", "at": "30m", "note": "bank"}); isRefused || !strings.HasPrefix(text, watchUnshown) || !strings.Contains(text, "bank") {
		t.Errorf("the agent hears %q", text)
	}
	rig.ch.isDown = false
	rig.after(20 * time.Minute)
	rig.expect("both", "👁 Watch 2: ", "👁 tea")
}

func TestAPanicWhileAWatchIsShown(t *testing.T) {
	rig := newWatchRig(t)
	rig.ch.onSend = func() { rig.ch.onSend = nil; panic("in a send") }
	rig.says("/watch at 12:20 tea")
	select {
	case <-rig.b.watches.wake:
	default:
		t.Error("the loop isn't woken after a watch was shown")
	}
	rig.after(time.Minute)
	rig.expect("shown by the loop", "👁 Watch 1: ")
	rig.ch.onSend = func() { rig.ch.onSend = nil; panic("in a send") }
	rig.after(20 * time.Minute)
	if !rig.b.watches.mu.TryLock() {
		t.Fatal("a panic during a post left the lock")
	}
	rig.b.watches.mu.Unlock()
	rig.after(time.Minute)
	rig.expect("the event", "tea")
}

// The loop runs once between the making of a watch and its showing, and again after it.
func TestTheLoopIsWokenAfterAWatchWasShown(t *testing.T) {
	rig := newWatchRig(t)
	rig.ch.onSend = func() {
		select {
		case <-rig.b.watches.wake: // the one of add
		default:
		}
	}
	rig.says("/watch at 12:20 tea")
	select {
	case <-rig.b.watches.wake:
	default:
		t.Error("an event that came meanwhile waits for the next round")
	}
}

// Only a chat that doesn't take the message has the owner hear it. After any other failure it waits.
func TestAPauseOfTelegramsIsNoChatThatIsGone(t *testing.T) {
	rig := newWatchRig(t)
	rig.says("/watch at 12:20 tea")
	rig.sent()
	isPaused := true
	rig.ch.before = func(args c3types.ReplyArgs) { rig.ch.isDown = isPaused && args.TopicID != nil }
	rig.after(20 * time.Minute)
	rig.expect("nobody hears it instead")
	isPaused = false
	rig.after(5 * time.Minute)
	rig.expect("the chat, later", "👁 (5 min late: the chat couldn't be reached) tea")
}

func TestManyBusyWatchesOfAChatTakeTurns(t *testing.T) {
	rig := newWatchRig(t)
	size := atomic.Int64{}
	rig.b.watches.stat = func(string) (fileState, error) { return fileState{IsThere: true, Size: size.Add(1)}, nil }
	call := rig.session()
	for i := range mostWatchesAChat {
		if text, isRefused := call(map[string]any{"do": "add", "file": fmt.Sprintf("/x/%d", i), "repeat": true}); isRefused {
			t.Fatal(text)
		}
	}
	rig.sent()
	heard, counts, events := map[string]bool{}, 0, 0
	for range 12 {
		rig.after(watchFileEvery)
		posts := slices.DeleteFunc(rig.sent(), isNoWatch)
		if len(posts) != 1 {
			t.Fatalf("%d posts at once: %q", len(posts), posts)
		}
		heard[strings.Fields(posts[0])[1]] = true
		events++
		if _, more, isMany := strings.Cut(posts[0], "("); isMany {
			_, _ = fmt.Sscanf(more, "%d more", &counts)
			events += counts
		}
	}
	if len(heard) != mostWatchesAChat || events < 60 {
		t.Errorf("heard of %d watches and %d events", len(heard), events)
	}
	rig.after(time.Second)
	rig.expect("sooner than the chat's pace")
	for i, want := range []time.Duration{watchChatPace, watchClock} {
		w := newWatches()
		w.file.Watches = []*watch{{At: w.now().Add(time.Hour), IsUntold: i == 0}}
		if got := w.pause(); got != want {
			t.Errorf("the loop waits %v, want %v", got, want)
		}
	}
}

func TestWhyAnEventIsToldLate(t *testing.T) {
	rig := newWatchRig(t)
	path := filepath.Join(t.TempDir(), "build.log")
	rig.says("/watch at 12:20 tea")
	rig.says("/watch file " + path)
	rig.after(0)
	rig.write(path, "x")
	rig.sent()
	rig.ch.isDown = true
	rig.after(20 * time.Minute)
	rig.mu.Lock()
	rig.clock = rig.clock.Add(time.Hour)
	rig.mu.Unlock()
	rig.restart()
	rig.ch.isDown = false
	rig.after(0)
	rig.after(watchFileEvery)
	rig.expect("both", "👁 (60 min late: C3 was off) tea", "build.log is there now, Tue 10 Mar 2026, 12:20 UTC (C3 was off since)")
	rig.says("/watch file " + path)
	rig.write(path, "xx")
	rig.sent()
	for _, isDown := range []bool{true, false} { // it changed while C3 was off, and C3 ends again before it can say so
		rig.restart()
		rig.ch.isDown = isDown
		rig.after(time.Hour)
	}
	if posts := rig.sent(); len(posts) != 1 || !strings.Contains(posts[0], "changed while C3 was off, ") || strings.Contains(posts[0], "since)") {
		t.Errorf("one reason is enough: %q", posts)
	}
}

func TestABlindTimeEndsDuringThePost(t *testing.T) {
	rig := newWatchRig(t)
	isBlind := false
	rig.b.watches.stat = func(string) (fileState, error) {
		if isBlind {
			return fileState{}, errors.New("stale handle")
		}
		return fileState{IsThere: true}, nil
	}
	rig.says("/watch file /net/x")
	rig.sent()
	blind := func(what string) {
		t.Helper()
		isBlind = true
		rig.after(watchFileEvery)
		rig.after(time.Hour)
		rig.expect(what, "hasn't been able to look at this for an hour")
	}
	rig.ch.onSend = func() { rig.ch.onSend = nil; isBlind = false; rig.b.lookAtWatches(false) }
	blind("the first time")
	rig.after(watchFileEvery)
	if left := rig.list()[0]; left.IsBlind || !left.BlindSince.IsZero() {
		t.Errorf("the file is back, and the watch says %+v", left)
	}
	blind("the second time")
	isBlind = false
	rig.after(watchFileEvery)
	isBlind = true
	rig.after(watchFileEvery)
	rig.after(-24 * time.Hour) // somebody sets the clock back
	rig.after(time.Hour)
	rig.expect("an hour is an hour", "hasn't been able to look at this for an hour")
}

// A second trouble can come while the owner hears of the first.
func TestANoticeThatChangedDuringItsPost(t *testing.T) {
	rig := newWatchRig(t)
	w := rig.b.watches
	rig.list() // reads the file
	w.file.Notice = "first"
	rig.ch.before = func(c3types.ReplyArgs) { rig.ch.before = nil; w.mu.Lock(); w.file.Notice = "second"; w.mu.Unlock() }
	rig.after(0)
	rig.after(0)
	rig.after(0)
	rig.expect("each once", "to the owner: first", "to the owner: second")
}

func TestTheOwnersListFitsOneMessage(t *testing.T) {
	rig := newWatchRig(t)
	for i := range mostWatches {
		chat := MakeRouteKey("telegram", guestTestGroup, ptrI64Val(int64(i/mostWatchesAChat)))
		if _, err := rig.b.startWatch(watch{Chat: chat, File: "/x/" + strings.Repeat("😀", 100), Note: strings.Repeat("😀", watchNoteLimit)}); err != nil {
			t.Fatal(err)
		}
	}
	if text, _ := rig.b.watchList(MakeRouteKey("telegram", guestTestOwner, nil)); utf16Len(text) >= 4096 || strings.Count(text, "\n") != mostWatches {
		t.Errorf("%d UTF-16 units: %s", utf16Len(text), text)
	}
	for _, text := range []string{"short", strings.Repeat("ab", 60), "ab" + strings.Repeat("😀", 15) + "z", "ab" + strings.Repeat("😀", 60) + "z"} {
		if cut := cutRow(text, 21); utf16Len(cut) > 21 || utf16Len(text) > 21 && utf16Len(cut) < 19 || !strings.HasPrefix(cut, text[:2]) || !strings.HasSuffix(cut, text[len(text)-1:]) {
			t.Errorf("%q is cut to %q", text, cut)
		}
	}
}

// What the watches of a guest chat say goes to the owner's private chat, so a word there counts for them.
func TestAWordOfTheOwnersCountsForGuestChats(t *testing.T) {
	rig := newWatchRig(t)
	rig.b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
	rig.list()
	other := MakeRouteKey("telegram", -200, ptrI64Val(412))
	w := rig.b.watches
	w.file.Watches = []*watch{{ID: 1, Chat: watchChat, File: "/x", Unheard: 7}, {ID: 2, Chat: other, File: "/x", Unheard: 7}}
	in := messageFrom(guestTestOwner, guestTestOwner, 1, "hello")
	NewBrokerHost(rig.b, "telegram").Emit(in)
	if list := rig.list(); list[0].Unheard != 0 || list[1].Unheard != 7 {
		t.Errorf("unheard: %d in the guest chat, %d in another", list[0].Unheard, list[1].Unheard)
	}
}

// A clock time counts from when it was written, also when C3 reads it a moment later.
func TestATimeThatPassedOnTheWay(t *testing.T) {
	rig := newWatchRig(t)
	rig.after(20 * time.Second)
	rig.b.watchCommand(watchChat, "at 12:00 tea", rig.now().Add(-30*time.Second), false)
	rig.expect("made", "👁 Watch 1: Tue 10 Mar 2026, 12:00 UTC")
	rig.after(0)
	rig.expect("the event", "👁 tea")
}
