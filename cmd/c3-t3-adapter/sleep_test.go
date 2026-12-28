package main

import (
	"fmt"
	"math/rand"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

// sleepyChat is a chat whose thread can sleep: C3 then pushes nothing. The messages are numbered.
type sleepyChat struct {
	*fakeBroker
	next    int64
	sleptAt int64 // the last message before the sleep
	isVoice map[int64]bool
	isInWeb map[int64]bool
}

func (s *sleepyChat) writes(count int) { s.writesIn(alpha(), count) }

func (s *sleepyChat) writesIn(route ipc.RouteRef, count int) {
	var batch []c3types.Inbound
	for range count {
		s.next++
		batch = append(batch, from(route, s.next, fmt.Sprintf("§%d", s.next)))
	}
	if !s.isAsleep {
		s.push(batch...)
		return
	}
	s.set(func() { s.queue = append(s.queue, batch...) })
}

func (s *sleepyChat) sleeps() {
	if !s.isAsleep {
		s.sleptAt = s.next
	}
	s.set(func() { s.isAsleep = true })
}

func (s *sleepyChat) wakes() { s.wakesAt(time.Now()) }

func (s *sleepyChat) wakesAt(at time.Time) {
	s.set(func() {
		s.isAsleep = false
		_ = s.conn.WriteJSON(ipc.SessionAwakeMsg{Op: ipc.OpSessionAwake, Since: at})
	})
}

var numbered = regexp.MustCompile(`§(\d+)`)

func numbersOf(server *fakeT3) (numbers []int64) {
	for _, text := range server.texts() {
		for _, found := range numbered.FindAllStringSubmatch(text, -1) {
			number, _ := strconv.ParseInt(found[1], 10, 64)
			numbers = append(numbers, number)
		}
	}
	return numbers
}

// expectAll wants all messages, once and in the order of their chat. Only the voice notes among them can be late.
func (s *sleepyChat) expectAll(t *testing.T, server *fakeT3, after ...string) {
	t.Helper()
	waitForEmptyQueue(t, s.fakeBroker)
	settle()
	got := numbersOf(server)
	all := slices.Compact(slices.Sorted(slices.Values(got)))
	if len(all) != len(got) || int64(len(all)) != s.next {
		t.Fatalf("T3 got %v of %d messages after %v", got, s.next, after)
	}
	for _, isElsewhere := range []bool{true, false} {
		if inOne := slices.DeleteFunc(slices.Clone(got), func(number int64) bool { return s.isVoice[number] || s.isInWeb[number] == isElsewhere }); !slices.IsSorted(inOne) {
			t.Fatalf("T3 got %v of %v after %v", inOne, got, after)
		}
	}
}

// A message that comes after the waking is pushed past the queue, where others wait behind a voice note without words.
func TestATextDoesNotOvertakeBehindAVoiceNote(t *testing.T) {
	server, chat, _ := connectedChat(t)
	s := &sleepyChat{fakeBroker: chat}
	s.sleeps()
	want := []int64{1}
	chat.set(func() {
		chat.queue = []c3types.Inbound{voiceNote(1)}
		for id := int64(2); id <= 62; id++ { // more than go in at once
			chat.queue = append(chat.queue, message(id, fmt.Sprintf("§%d", id)))
			want = slices.Insert(want, len(want)-1, id)
		}
	})
	s.wakes()
	settle()
	chat.push(message(63, "§63"))
	want = slices.Insert(want, len(want)-1, 63)
	eventually(t, "the texts", func() bool { return slices.Equal(numbersOf(server), want[:62]) })
	chat.hears(1, "§1")
	waitForEmptyQueue(t, chat)
	settle()
	if got := numbersOf(server); !slices.Equal(got, want) {
		t.Errorf("T3 got %v", got)
	}
}

func TestAVoiceNoteHoldsUpOnlyItsOwnChat(t *testing.T) {
	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	chat.more = []ipc.RouteRef{webChat()}
	startAdapter(t, server, folder)
	s := &sleepyChat{fakeBroker: chat}
	s.sleeps()
	chat.set(func() { chat.queue = []c3types.Inbound{voiceNote(1), message(2, "§2"), from(webChat(), 3, "§3")} })
	s.wakes()
	eventually(t, "the web chat's", func() bool { return slices.Equal(numbersOf(server), []int64{3}) })
	chat.push(from(webChat(), 4, "§4")) // it says nothing of the topic's voice note
	eventually(t, "the web chat's next", func() bool { return len(numbersOf(server)) == 2 })
	settle()
	chat.hears(1, "§1")
	waitForEmptyQueue(t, chat)
	settle()
	if got := numbersOf(server); !slices.Equal(got, []int64{3, 4, 1, 2}) {
		t.Errorf("T3 got %v", got)
	}
}

// The words of a voice note can be the answer to a question, and nothing is handed over then.
func TestAnAnswerByVoiceLetsTheNextOnesIn(t *testing.T) {
	server, chat, _, m := asking(t)
	voice, later := voiceNote(2), time.Now().Add(5*time.Second)
	voice.Timestamp = later
	chat.set(func() { chat.queue = append(chat.queue, voice, writtenAt(3, "§3", later)) })
	_ = m.askWhichChats()
	eventually(t, "the look", func() bool {
		m.handing.Lock()
		defer m.handing.Unlock()
		return len(m.stuck) > 0
	})
	chat.hears(2, "yes")
	eventually(t, "the answer and the text", func() bool { return len(server.answers()) == 1 && slices.Equal(numbersOf(server), []int64{3}) })
}

func TestALongLookThatFailsDoublesNothing(t *testing.T) {
	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	chat.more = []ipc.RouteRef{webChat(), board(1), board(2), board(3), board(4)}
	startAdapter(t, server, folder)
	s, hasFailed := &sleepyChat{fakeBroker: chat}, false
	s.sleeps()
	s.writes(45)
	for _, route := range chat.more {
		s.writesIn(route, 45)
	}
	server.refuses(func(command map[string]any) error {
		if text, _ := command["text"].(string); hasFailed || !strings.Contains(text, "§270") {
			return nil
		}
		hasFailed = true
		return t3.ErrDown
	})
	s.wakes()
	waitForEmptyQueue(t, chat)
	if settle(); len(numbersOf(server)) != 270 {
		t.Errorf("T3 got %d of 270 messages", len(numbersOf(server)))
	}
}

func TestAVoiceNoteHeardDuringTheLookComesOnce(t *testing.T) {
	server, chat, _ := connectedChat(t)
	s := &sleepyChat{fakeBroker: chat}
	s.sleeps()
	chat.set(func() { chat.queue = []c3types.Inbound{message(1, "§1"), voiceNote(2), message(3, "§3")} })
	server.set(func() {
		server.onDispatch = func(map[string]any) {
			server.onDispatch = nil
			chat.hears(2, "§2")
		}
	})
	s.wakes()
	s.next = 3
	s.expectAll(t, server)
}

// asking is a chat where a question of the agent's is open.
func asking(t *testing.T) (*fakeT3, *fakeBroker, *sleepyChat, *member) {
	server, chat, adapter := chatting(t)
	server.tell(askedAt(asks("a", 10, "["+remove+"]"), time.Now(), "run:1")...)
	eventually(t, "the card", func() bool { return len(chat.received()) == 1 })
	return server, chat, &sleepyChat{fakeBroker: chat}, adapter.members[threadID]
}

// A reaction or a tap that had to wait is a message of C3's, without a number. In one look with an answer it stays apart.
func TestReactionsWrittenAsleep(t *testing.T) {
	server, chat, s, _ := asking(t)
	for range 2 {
		s.sleeps()
		chat.set(func() { chat.queue = append(chat.queue, writtenNext(0, "[reaction] thumbs up")) })
		s.wakesAt(time.Now().Add(3 * time.Second))
		waitForEmptyQueue(t, chat)
	}
	settle()
	if n := strings.Count(strings.Join(server.texts(), "\n"), "thumbs up"); n != 2 {
		t.Errorf("T3 got %d of 2 reactions", n)
	}
	if lines := chat.received(); len(lines) != 1 {
		t.Errorf("the chat was told %q", lines[1:])
	}
	s.sleeps()
	chat.set(func() {
		chat.queue = append(chat.queue, writtenNext(0, "[button] tapped Deploy"), writtenAt(3, "yes", time.Now().Add(5*time.Second)))
	})
	s.wakesAt(time.Now().Add(3 * time.Second))
	waitForEmptyQueue(t, chat)
	settle()
	if !strings.Contains(strings.Join(server.texts(), "\n"), "tapped Deploy") {
		t.Errorf("T3 got %q and the answers %q", server.texts(), server.answers())
	}
}

func TestWakingLiftsAStop(t *testing.T) {
	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	chat.more = []ipc.RouteRef{webChat()}
	a := startAdapter(t, server, folder)
	s := &sleepyChat{fakeBroker: chat, isInWeb: map[int64]bool{2: true}}
	stopsAt := func(id int64) {
		m := a.members[threadID]
		_ = m.change(func() {
			for _, chat := range m.Chats {
				chat.StoppedAt, m.isChanged = id, true
			}
		})
	}
	stopsAt(9)
	s.writes(1)
	s.writesIn(webChat(), 1)
	settle()
	if got := numbersOf(server); len(got) > 0 {
		t.Fatalf("after a /stop, T3 got %v", got)
	}
	woken := time.Now()
	chat.set(func() { chat.woken = woken }) // the adapter missed it, and hears it at its next connect
	_ = a.members[threadID].askWhichChats()
	s.expectAll(t, server)

	stopsAt(9)
	s.writes(1)
	_ = a.members[threadID].askWhichChats()
	settle()
	if got := numbersOf(server); len(got) != 2 {
		t.Errorf("an old waking lifts a new /stop: T3 got %v", got)
	}
}

func TestWakeRandomSteps(t *testing.T) {
	for seed := range 15 {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			random := rand.New(rand.NewSource(int64(seed)))
			server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
			chat.more = []ipc.RouteRef{webChat()}
			a := startAdapter(t, server, folder)
			s := &sleepyChat{fakeBroker: chat, isVoice: map[int64]bool{}, isInWeb: map[int64]bool{}}
			var steps []string
			var unheard []int64
			hears := func() {
				chat.hears(unheard[0], fmt.Sprintf("§%d", unheard[0]))
				unheard = unheard[1:]
			}
			for range 15 {
				step := []string{"write", "write", "write", "write 60", "/sleep", "/sleep", "/wake", "/wake", "adapter", "speak", "words", "words", "web", "web"}[random.Intn(14)]
				steps = append(steps, step)
				switch step {
				case "write":
					s.writes(1 + random.Intn(3))
				case "web":
					s.writesIn(webChat(), 1)
					s.isInWeb[s.next] = true
				case "write 60":
					if s.isAsleep {
						s.writes(60)
					}
				case "speak":
					s.next++
					unheard, s.isVoice[s.next] = append(unheard, s.next), true
					chat.set(func() { chat.queue = append(chat.queue, voiceNote(s.next)) })
				case "words":
					if len(unheard) > 0 {
						hears()
					}
				case "/sleep":
					s.sleeps()
				case "/wake":
					s.wakes()
				case "adapter":
					a.stop()
					a = newAdapter(t, server, folder)
					m := a.members[threadID]
					eventually(t, "the topic is back", func() bool { return m.topic() == "alpha" })
				}
				if random.Intn(3) == 0 {
					settle()
				}
				if got := numbersOf(server); s.isAsleep && len(got) > 0 && slices.Max(got) > s.sleptAt {
					t.Fatalf("asleep since %d, T3 got %v after %v", s.sleptAt, got, steps)
				}
			}
			s.wakes()
			for len(unheard) > 0 {
				hears()
			}
			s.expectAll(t, server, steps...)
			a.stop()
		})
	}
}

// Who writes to a thread that sleeps can't know of the question that is open there.
func TestWhatWasWrittenAsleepIsNoAnswer(t *testing.T) {
	server, chat, s, _ := asking(t)
	s.sleeps()
	chat.set(func() { chat.queue = append(chat.queue, writtenNext(2, "yes")) })
	s.wakesAt(time.Now().Add(3 * time.Second))
	eventually(t, "the word about it", func() bool { return slices.Contains(chat.received(), "“yes"+passedText) })
	settle()
	if got := server.answers(); len(got) > 0 {
		t.Fatalf("T3 got %q", got)
	}
	chat.push(writtenAt(3, "no", time.Now().Add(5*time.Second)))
	eventually(t, "the answer", func() bool { return len(server.answers()) == 1 })
}

// Its turn can still run. The /stop comes past the queue, and a new adapter hasn't looked at that yet.
func TestStopReachesASleepingThread(t *testing.T) {
	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	a := startAdapter(t, server, folder)
	s := &sleepyChat{fakeBroker: chat}
	s.writes(1)
	waitForEmptyQueue(t, chat)
	s.sleeps()
	s.writes(2)
	a.stop()
	a = newAdapter(t, server, folder)
	m := a.members[threadID]
	eventually(t, "the topic is back", func() bool { return m.topic() == "alpha" })
	chat.set(func() { _ = chat.conn.WriteJSON(ipc.InboundMsg{Op: ipc.OpInbound, Inbound: message(9, "/stop")}) })
	eventually(t, "the stop", func() bool { return slices.Contains(server.kinds(), "thread.stop") })
	settle()
	if got := numbersOf(server); len(got) != 1 {
		t.Errorf("asleep, T3 got %v", got)
	}
	s.wakes()
	s.expectAll(t, server)
}

// What T3 tells again of the time before says nothing, and the broker hears of the end before the first look.
func TestTheAdapterReportsTheEndAfterARestart(t *testing.T) {
	const first, second = "2026-05-01T10:00:00Z", "2026-05-01T12:00:00Z"
	ended := func(number int, at string) string {
		return strings.Replace(runIs(fmt.Sprint("run:", number), number, "completed", "desk"), "}", `,"completedAt":"`+at+`"}`, 1)
	}
	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	a := startAdapter(t, server, folder)
	hears := func(wants ...string) {
		t.Helper()
		eventually(t, fmt.Sprintf("%q", wants), func() (isSo bool) {
			chat.set(func() { isSo = slices.Equal(chat.heard, wants) })
			return isSo
		})
		chat.set(func() { chat.heard = nil })
	}
	hears("look")
	server.tell(ended(1, first))
	hears(first)
	a.stop()
	server.tell(runIs("run:2", 2, "running", "desk"), ended(2, first), runIs("run:3", 3, "running", "desk"),
		runIs("run:4", 4, "cancelled", "desk"), strings.Replace(ended(3, second), "completed", "cancelled", 1))
	newAdapter(t, server, folder)
	hears(second, "look")

	for name, work := range map[string][2]string{
		"a turn":               {runIs("run:3", 3, "running", "desk"), ended(3, second)},
		"a queued turn":        {runIs("run:3", 3, "queued", "desk"), ended(3, second)},
		"no time":              {runIs("run:3", 3, "completed", "desk"), ended(3, second)},
		"an approval":          {requestIs("a", "command", "pending", ""), requestIs("a", "command", "resolved", "")},
		"a question":           {requestIs("q", "user_input", "pending", ""), requestIs("q", "user_input", "resolved", "")},
		"background work":      {`provider-thread.updated {"id":"p","pendingBackgroundTasks":[{"taskId":"t"}]}`, `provider-thread.updated {"id":"p","pendingBackgroundTasks":[]}`},
		"pending subagent":     {subagent("sp", "run:3", "pending"), subagent("sp", "run:3", "completed")},
		"running subagent":     {subagent("sr", "run:3", "running"), subagent("sr", "run:3", "completed")},
		"waiting subagent":     {subagent("sw", "run:3", "waiting"), subagent("sw", "run:3", "completed")},
		"running command":      {`turn-item.updated {"id":"item:cmdr","type":"command_execution","runId":"run:3","status":"running","input":"sleep 60"}`, `turn-item.updated {"id":"item:cmdr","type":"command_execution","runId":"run:3","status":"completed","input":"sleep 60"}`},
		"running dynamic tool": {`turn-item.updated {"id":"item:toolr","type":"dynamic_tool","runId":"run:3","status":"running","toolName":"monitor","input":{"persistent":false}}`, `turn-item.updated {"id":"item:toolr","type":"dynamic_tool","runId":"run:3","status":"completed","toolName":"monitor","input":{"persistent":false}}`},
	} {
		t.Log(name)
		server.tell(work[0])
		hears("")
		server.tell(work[1])
		hears(second)
	}
}

func TestSubagentAndBackgroundWorkKeepThreadAwakeAndAdvanceIdleSince(t *testing.T) {
	const (
		runEnd   = "2026-05-01T10:00:00Z"
		sub1End  = "2026-05-01T11:30:00Z"
		sub2End  = "2026-05-01T11:45:00Z"
		cmdEnd   = "2026-05-01T12:15:00Z"
		toolEnd  = "2026-05-01T12:30:00Z"
		orphanAt = "2026-05-01T12:45:00Z"
		laterAt  = "2026-05-01T13:30:00Z"
	)
	endedRun := func(id string, ordinal int, status, completedAt string) string {
		raw := runIs(id, ordinal, status, "desk")
		if completedAt != "" {
			raw = strings.Replace(raw, "}", `,"completedAt":"`+completedAt+`"}`, 1)
		}
		return raw
	}
	subEvent := func(id, runID, status, completedAt, updatedAt string) string {
		parts := []string{fmt.Sprintf(`"id":%q,"type":"subagent","status":%q`, id, status)}
		if runID != "" {
			parts = append(parts, fmt.Sprintf(`"runId":%q`, runID))
		}
		if completedAt != "" {
			parts = append(parts, fmt.Sprintf(`"completedAt":%q`, completedAt))
		}
		if updatedAt != "" {
			parts = append(parts, fmt.Sprintf(`"updatedAt":%q`, updatedAt))
		}
		return "turn-item.updated {" + strings.Join(parts, ",") + "}"
	}

	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	// Seed a rolled-back run (with running subagent, command, and dynamic tool) and a completed run whose subagent is still running.
	server.tell(
		endedRun("run:1", 1, "rolled_back", runEnd),
		subEvent("item:rb", "run:1", "running", "", ""),
		`turn-item.updated {"id":"item:rbcmd","type":"command_execution","runId":"run:1","status":"running","input":"sleep 99"}`,
		`turn-item.updated {"id":"item:rbtool","type":"dynamic_tool","runId":"run:1","status":"running","toolName":"monitor","input":{"persistent":false}}`,
		endedRun("run:2", 2, "completed", runEnd),
		subEvent("item:s1", "run:2", "running", "", runEnd),
	)
	a := startAdapter(t, server, folder)
	hears := func(wants ...string) {
		t.Helper()
		eventually(t, fmt.Sprintf("%q", wants), func() (isSo bool) {
			chat.set(func() { isSo = slices.Equal(chat.heard, wants) })
			return isSo
		})
		chat.set(func() { chat.heard = nil })
	}

	// On initial snapshot while item:s1 is running, the adapter must NOT report runEnd; broker keeps zero idleSince.
	hears("look")

	// Restarting the adapter while item:s1 is waiting still keeps idleSince zero across snapshot recovery.
	a.stop()
	server.tell(subEvent("item:s1", "run:2", "waiting", "", "2026-05-01T10:30:00Z"))
	a = newAdapter(t, server, folder)
	hears("look")

	// A second pending subagent keeps the thread busy even after item:s1 finishes.
	server.tell(subEvent("item:s2", "run:2", "pending", "", "2026-05-01T11:00:00Z"))
	server.tell(subEvent("item:s1", "run:2", "completed", sub1End, sub1End))
	settle()
	chat.set(func() {
		if len(chat.heard) != 0 {
			t.Fatalf("reported idle while second subagent still pending: %q", chat.heard)
		}
	})

	// When item:s2 is interrupted with only updatedAt (no completedAt), idleSince advances to sub2End (not runEnd).
	server.tell(subEvent("item:s2", "run:2", "interrupted", "", sub2End))
	hears(sub2End)

	// A later updatedAt touch on already-completed item:s1 must NOT push idleSince past sub2End,
	// because completedAt takes precedence over updatedAt.
	server.tell(subEvent("item:s1", "run:2", "completed", sub1End, laterAt))
	// A rolled-back run's subagent completing later must NOT advance idleSince either.
	server.tell(subEvent("item:rb", "run:1", "completed", laterAt, laterAt))
	// An idle (parked) subagent must NOT mark the thread busy.
	server.tell(subEvent("item:parked", "run:2", "idle", "", runEnd))
	// A persistent dynamic_tool (e.g. a daemon monitor) must NOT keep the thread busy or advance idleSince.
	server.tell(`turn-item.updated {"id":"item:persist","type":"dynamic_tool","runId":"run:2","status":"running","toolName":"monitor","input":{"persistent":true}}`)
	// A finished command_execution or dynamic_tool with only updatedAt (no completedAt) must NOT advance idleSince.
	server.tell(
		`turn-item.updated {"id":"item:cmd-upd","type":"command_execution","runId":"run:2","status":"completed","input":"echo hi","updatedAt":"`+laterAt+`"}`,
		`turn-item.updated {"id":"item:tool-upd","type":"dynamic_tool","runId":"run:2","status":"completed","toolName":"monitor","input":{"persistent":false},"updatedAt":"`+laterAt+`"}`,
	)
	settle()
	chat.set(func() {
		if len(chat.heard) != 0 {
			t.Fatalf("unexpected idle update from completed updatedAt / rolled-back / idle / persistent / no-completedAt items: %q", chat.heard)
		}
	})

	// A background command_execution keeps the thread busy even when PendingBackgroundTasks is empty (as with Codex),
	// and advances idleSince to its completedAt when finished.
	server.tell(`turn-item.updated {"id":"item:cmd","type":"command_execution","runId":"run:2","status":"running","input":"sleep 60"}`)
	hears("")
	server.tell(`turn-item.updated {"id":"item:cmd","type":"command_execution","runId":"run:2","status":"completed","input":"sleep 60","completedAt":"` + cmdEnd + `"}`)
	hears(cmdEnd)

	// A non-persistent background dynamic_tool keeps the thread busy and advances idleSince to its completedAt.
	server.tell(`turn-item.updated {"id":"item:tool","type":"dynamic_tool","runId":"run:2","status":"running","toolName":"monitor","input":{"persistent":false}}`)
	hears("")
	server.tell(`turn-item.updated {"id":"item:tool","type":"dynamic_tool","runId":"run:2","status":"completed","toolName":"monitor","input":{"persistent":false},"completedAt":"` + toolEnd + `"}`)
	hears(toolEnd)

	// A persistent dynamic_tool completing later still does not advance idleSince.
	server.tell(`turn-item.updated {"id":"item:persist","type":"dynamic_tool","runId":"run:2","status":"completed","toolName":"monitor","input":{"persistent":true},"completedAt":"` + laterAt + `"}`)
	settle()
	chat.set(func() {
		if len(chat.heard) != 0 {
			t.Fatalf("persistent dynamic_tool advanced idleSince: %q", chat.heard)
		}
	})

	// A subagent item with empty runId still keeps the thread busy while active and advances idleSince when finished.
	server.tell(subEvent("item:orphan", "", "running", "", ""))
	hears("")
	server.tell(subEvent("item:orphan", "", "completed", orphanAt, orphanAt))
	hears(orphanAt)

	// Preserves the "no time" rule: if the latest non-cancelled run has no completedAt, idleSince stays zero.
	server.tell(endedRun("run:3", 3, "completed", ""))
	hears("")
	a.stop()
}

// pushDirect sends a sleep-passing command over OpInbound with Covered=0 (not in the broker's queue).
func (b *fakeBroker) pushDirect(in c3types.Inbound) {
	b.set(func() { _ = b.conn.WriteJSON(ipc.InboundMsg{Op: ipc.OpInbound, Inbound: in}) })
}

func TestSleepModelEffortOptionsWebAndTaps(t *testing.T) {
	server, chat, _ := chatWithEffort(t, levels+","+fast, `[]`)
	s := &sleepyChat{fakeBroker: chat}
	s.sleeps()
	s.writes(2)

	// Named /model, /effort, /options act at once without waking.
	chat.pushDirect(message(10, "/model large"))
	eventually(t, "model large set", func() bool {
		return slices.Contains(chat.received(), "This thread now uses Large.")
	})
	chat.pushDirect(message(11, "/effort low"))
	eventually(t, "effort low set", func() bool {
		return slices.Contains(chat.received(), "The effort is now Low. It counts at the latest from the next turn that a message starts.")
	})
	chat.pushDirect(message(12, "/options on"))
	eventually(t, "fast mode set", func() bool {
		return slices.Contains(chat.received(), "Fast mode is now on. It counts at the latest from the next turn that a message starts.")
	})

	// Interactive /model with button tap acts at once via Ask without waking.
	chat.set(func() { chat.tap = "Small" })
	chat.pushDirect(message(13, "/model"))
	eventually(t, "interactive model set", func() bool {
		return slices.Contains(chat.received(), "This thread now uses Small.")
	})

	// /web and /web off act at once without waking.
	chat.pushDirect(message(14, "/web"))
	eventually(t, "web attached", func() bool {
		return slices.ContainsFunc(chat.received(), func(line string) bool { return strings.HasPrefix(line, "This thread has the web chat too.") })
	})
	chat.pushDirect(message(15, "/web off"))
	eventually(t, "web detached", func() bool {
		return slices.Contains(chat.received(), "The web chat is off this thread.")
	})

	settle()
	if got := numbersOf(server); len(got) != 0 {
		t.Fatalf("waiting messages ran while asleep: %v", got)
	}
	s.wakes()
	s.expectAll(t, server)
}

func TestSleepCompactWithoutWaking(t *testing.T) {
	server, chat, _ := connectedChat(t)
	s := &sleepyChat{fakeBroker: chat}
	s.sleeps()
	s.writes(2)

	compactMsgID := make(chan string, 1)
	server.set(func() {
		server.onDispatch = func(cmd map[string]any) {
			if text, _ := cmd["text"].(string); text == "/compact" {
				if id, _ := cmd["messageId"].(string); id != "" {
					select {
					case compactMsgID <- id:
					default:
					}
				}
			}
		}
	})
	chat.pushDirect(message(10, "/compact"))
	var msgID string
	select {
	case msgID = <-compactMsgID:
	case <-time.After(5 * time.Second):
		t.Fatal("never happened: /compact dispatched")
	}
	server.tell(
		`turn-item.updated {"id":"item:c","type":"compaction","runId":"run:1","status":"completed","ordinal":2}`,
		runIs("run:1", 1, "completed", msgID),
	)
	eventually(t, "Compacted. notice", func() bool { return slices.Contains(chat.received(), "Compacted.") })
	settle()
	if got := numbersOf(server); len(got) != 0 {
		t.Fatalf("waiting messages ran during /compact while asleep: %v", got)
	}
	s.wakes()
	s.expectAll(t, server)
}

func TestSleepNewEmptyVsQueued(t *testing.T) {
	t.Run("empty queue acts at once without waking", func(t *testing.T) {
		server, chat, _ := connectedChat(t)
		s := &sleepyChat{fakeBroker: chat}
		s.sleeps()

		chat.pushDirect(message(10, "/new"))
		eventually(t, "/new acknowledged", func() bool {
			return slices.Contains(chat.received(), "Your next message starts with an empty context.")
		})
		s.writes(1)
		settle()
		if got := numbersOf(server); len(got) != 0 {
			t.Fatalf("message ran while asleep after /new: %v", got)
		}
		s.wakes()
		s.expectAll(t, server)
		var fresh bool
		for _, cmd := range server.taken() {
			if cmd["type"] == "message.dispatch" {
				fresh, _ = cmd["freshContext"].(bool)
			}
		}
		if !fresh {
			t.Fatal("first message after asleep /new did not get freshContext=true")
		}
	})

	t.Run("queued behind waiting message preserves old session", func(t *testing.T) {
		server, chat, _ := connectedChat(t)
		s := &sleepyChat{fakeBroker: chat}
		s.sleeps()
		chat.set(func() {
			chat.queue = []c3types.Inbound{
				message(1, "§1"),
				message(2, "/new"),
				message(3, "§2"),
			}
		})
		s.wakes()
		waitForEmptyQueue(t, chat)
		settle()
		var dispatches []map[string]any
		for _, cmd := range server.taken() {
			if cmd["type"] == "message.dispatch" {
				dispatches = append(dispatches, cmd)
			}
		}
		if len(dispatches) != 2 {
			t.Fatalf("dispatches = %d, want 2", len(dispatches))
		}
		if fresh, _ := dispatches[0]["freshContext"].(bool); fresh || !strings.Contains(dispatches[0]["text"].(string), "§1") {
			t.Errorf("first dispatch = %+v, want §1 without freshContext", dispatches[0])
		}
		if fresh, _ := dispatches[1]["freshContext"].(bool); !fresh || !strings.Contains(dispatches[1]["text"].(string), "§2") {
			t.Errorf("second dispatch = %+v, want §2 with freshContext", dispatches[1])
		}
	})
}

func TestSleepBackToBackCommandsAndWakeOrder(t *testing.T) {
	t.Run("model then effort then wake then message", func(t *testing.T) {
		server, chat, adapter := chatWithEffort(t, levels, `[]`)
		m := adapter.members[threadID]
		s := &sleepyChat{fakeBroker: chat}
		s.sleeps()
		s.writes(2)
		// Also verify StoppedAt doesn't block direct sleep commands or deadlock wake.
		_ = m.change(func() { m.chat().StoppedAt, m.isChanged = 5, true })

		// Lock handing briefly so all four frames arrive in listen() before deliverNext() starts.
		m.handing.Lock()
		chat.set(func() {
			_ = chat.conn.WriteJSON(ipc.InboundMsg{Op: ipc.OpInbound, Inbound: message(10, "/model large")})
			_ = chat.conn.WriteJSON(ipc.InboundMsg{Op: ipc.OpInbound, Inbound: message(11, "/effort low")})
			chat.isAsleep = false
			_ = chat.conn.WriteJSON(ipc.SessionAwakeMsg{Op: ipc.OpSessionAwake, Since: time.Now()})
			s.next++
			after := message(s.next, fmt.Sprintf("§%d", s.next))
			chat.queue = append(chat.queue, after)
			chat.covered["after"] = []int64{after.MessageID}
			_ = chat.conn.WriteJSON(ipc.InboundMsg{Op: ipc.OpInbound, Inbound: after, Covered: 1, DeliveryToken: "after"})
		})
		eventually(t, "frames queued in adapter", func() (ok bool) {
			m.locked(func() { ok = len(m.pushed) == 3 && len(m.wakes) == 1 })
			return ok
		})
		m.handing.Unlock()

		s.expectAll(t, server)
		taken := server.taken()
		if len(taken) < 3 {
			t.Fatalf("taken = %v", taken)
		}
		if taken[0]["type"] != "thread.model-selection.set" || taken[0]["modelSelection"].(t3.Model).Model != "large" {
			t.Fatalf("first command = %+v, want /model large", taken[0])
		}
		secondSel, ok := taken[1]["modelSelection"].(t3.Model)
		if taken[1]["type"] != "thread.model-selection.set" || !ok || secondSel.Model != "large" || !slices.Contains(secondSel.Options, t3.Option{ID: "effort", Value: "low"}) {
			t.Fatalf("second command = %+v, want /effort low on large", taken[1])
		}
		if taken[2]["type"] != "message.dispatch" {
			t.Fatalf("third command = %+v, want message.dispatch", taken[2])
		}
	})

	t.Run("compact then wake keeps compact first", func(t *testing.T) {
		server, chat, adapter := connectedChat(t)
		m := adapter.members[threadID]
		s := &sleepyChat{fakeBroker: chat}
		s.sleeps()
		s.writes(2)

		m.handing.Lock()
		chat.set(func() {
			_ = chat.conn.WriteJSON(ipc.InboundMsg{Op: ipc.OpInbound, Inbound: message(10, "/compact")})
			chat.isAsleep = false
			_ = chat.conn.WriteJSON(ipc.SessionAwakeMsg{Op: ipc.OpSessionAwake, Since: time.Now()})
		})
		eventually(t, "compact and wake queued", func() (ok bool) {
			m.locked(func() { ok = len(m.pushed) == 1 && len(m.wakes) == 1 })
			return ok
		})
		m.handing.Unlock()

		s.expectAll(t, server)
		texts := server.texts()
		if len(texts) < 2 || texts[0] != "/compact" {
			t.Fatalf("texts = %q, want /compact first", texts)
		}
	})

	t.Run("interactive /model does not block following /effort", func(t *testing.T) {
		server, chat, _ := chatWithEffort(t, levels, `[]`)
		s := &sleepyChat{fakeBroker: chat}
		s.sleeps()
		asking, holdTap := make(chan struct{}), make(chan struct{})
		var conn *ipc.Conn
		chat.set(func() {
			conn = chat.conn
			chat.tap = "Large"
			chat.beforeTap = func() { close(asking); <-holdTap }
		})
		chat.pushDirect(message(10, "/model"))
		select {
		case <-asking:
		case <-time.After(5 * time.Second):
			t.Fatal("/model never asked")
		}
		// Send /effort low while /model's Ask is still open (fakeBroker.serve is parked in beforeTap).
		_ = conn.WriteJSON(ipc.InboundMsg{Op: ipc.OpInbound, Inbound: message(11, "/effort low")})
		eventually(t, "/effort low applied in T3 while /model waits for tap", func() bool {
			for _, cmd := range server.taken() {
				if sel, ok := cmd["modelSelection"].(t3.Model); ok && slices.Contains(sel.Options, t3.Option{ID: "effort", Value: "low"}) {
					return true
				}
			}
			return false
		})
		close(holdTap)
		eventually(t, "/model finishes after tap", func() bool {
			return slices.Contains(chat.received(), "This thread now uses Large.")
		})
	})

	t.Run("replayed direct command after adapter restart is not done twice", func(t *testing.T) {
		server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
		server.set(func() {
			server.providers = `{"instanceId":"claude","models":[{"slug":"small","name":"Small"},{"slug":"large","name":"Large"}]}`
		})
		a := startAdapter(t, server, folder)
		server.tell(`thread.updated {"id":"thread:1","runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small","options":[]}}`)
		waitForThread(t, a, "initial", func(thread t3.Thread) bool { return thread.ModelSelection.Model == "small" })
		s := &sleepyChat{fakeBroker: chat}
		s.sleeps()

		chat.pushDirect(message(20, "/model large"))
		eventually(t, "model large applied", func() bool {
			return slices.Contains(chat.received(), "This thread now uses Large.")
		})
		a.stop()
		a = newAdapter(t, server, folder)
		eventually(t, "topic reattached", func() bool { return a.members[threadID].topic() == "alpha" })
		before := len(server.taken())
		chat.pushDirect(message(20, "/model large"))
		settle()
		if len(server.taken()) != before {
			t.Fatalf("replayed /model ran again after restart: %v", server.taken()[before:])
		}
		a.stop()
	})
}

func refuseCompact(server *fakeT3) {
	server.refuses(func(c map[string]any) error {
		if text, _ := c["text"].(string); strings.Contains(text, "/compact") {
			return &t3.CallError{Reason: "Not while a turn runs."}
		}
		return nil
	})
}

func TestStopPassesRefusedCompactAsleep(t *testing.T) {
	server, chat, _ := connectedChat(t)
	s := &sleepyChat{fakeBroker: chat}
	s.writes(1)
	waitForTexts(t, server, 1)
	waitForEmptyQueue(t, chat)
	s.sleeps()
	s.writes(1)
	refuseCompact(server)

	chat.pushDirect(message(10, "/compact"))
	eventually(t, "compact refusal notice", func() bool { return len(chat.received()) > 0 })
	chat.pushDirect(message(11, "/stop"))
	eventually(t, "/stop reaches T3", func() bool { return slices.Contains(server.kinds(), "thread.stop") })
	settle()
	if got := numbersOf(server); !slices.Equal(got, []int64{1}) {
		t.Fatalf("asleep waiting message ran: %v", got)
	}
}

func TestStopPassesCompactHeldByFullAccessAsleep(t *testing.T) {
	a := withMode(t, "claudeAgent", "auto")
	a.says("one")
	a.inT3("full-access")
	s := &sleepyChat{fakeBroker: a.chat}
	s.sleeps()

	a.chat.pushDirect(message(50, "/compact"))
	eventually(t, "full-access hold notice", func() bool { return len(a.chat.received()) > 0 })
	settle()
	a.chat.pushDirect(message(51, "/stop"))
	eventually(t, "/stop reaches T3", func() bool { return slices.Contains(a.server.kinds(), "thread.stop") })
}

func TestWakeAndStopPassRefusedCompact(t *testing.T) {
	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	chat.more = []ipc.RouteRef{webChat()}
	startAdapter(t, server, folder)
	s := &sleepyChat{fakeBroker: chat, isInWeb: map[int64]bool{2: true}}
	s.writes(1)
	waitForTexts(t, server, 1)
	waitForEmptyQueue(t, chat)
	s.sleeps()
	s.writesIn(webChat(), 1)
	refuseCompact(server)

	chat.pushDirect(message(10, "/compact"))
	eventually(t, "compact refusal notice", func() bool { return len(chat.received()) > 0 })
	s.wakes()
	eventually(t, "web chat message delivered after wake", func() bool { return slices.Equal(numbersOf(server), []int64{1, 2}) })

	chat.push(message(12, "/stop"))
	eventually(t, "/stop after wake reaches T3 and clears queue", func() bool {
		return slices.Contains(server.kinds(), "thread.stop") && chat.queued() == 0
	})
}

func TestNonOwnerStopCannotBypassRefusedCompact(t *testing.T) {
	forwarded := message(13, "/stop")
	forwarded.ForwardOrigin = &c3types.ForwardOrigin{Kind: "user", Name: "other"}
	attached := message(14, "/stop")
	attached.Attachments = []c3types.Attachment{{Kind: "document", FileID: "f1"}}
	fromPage := message(15, "/stop")
	fromPage.FromPage = true
	rawGuest := message(16, "/stop")
	rawGuest.Sender = c3types.Sender{UserID: 7, Username: "ann", Guest: "ann"}

	for name, in := range map[string]c3types.Inbound{
		"marked guest": fromGuest(12, "/stop"),
		"raw guest":    rawGuest,
		"forwarded":    forwarded,
		"attached":     attached,
		"from page":    fromPage,
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, _ := connectedChat(t)
			s := &sleepyChat{fakeBroker: chat}
			s.writes(1)
			waitForTexts(t, server, 1)
			waitForEmptyQueue(t, chat)
			s.sleeps()
			refuseCompact(server)

			chat.pushDirect(message(10, "/compact"))
			eventually(t, "compact refusal notice", func() bool { return len(chat.received()) > 0 })
			chat.pushDirect(in)
			settle()
			if slices.Contains(server.kinds(), "thread.stop") {
				t.Fatalf("%s /stop reached T3: %v", name, server.kinds())
			}
		})
	}
}

func TestStopPassesUnstoredOrdinaryMessageAwake(t *testing.T) {
	a := withMode(t, "claudeAgent", "auto")
	a.says("one")
	a.inT3("full-access")
	a.chat.pushDirect(message(50, "an ordinary message"))
	eventually(t, "full-access hold notice", func() bool { return len(a.chat.received()) > 0 })
	settle()
	a.chat.pushDirect(message(51, "/stop"))
	eventually(t, "/stop passes unstored message", func() bool { return slices.Contains(a.server.kinds(), "thread.stop") })
}
