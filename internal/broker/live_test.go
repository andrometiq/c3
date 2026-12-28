package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// workChannel keeps a chat's lists as they stand there. newest is the number of the last message.
type workChannel struct {
	fakeChannel
	newest int64
	shown  map[int64]string
	refuse error

	isBroken, isBrokenToShow bool // it panics
	onShow                   func()
	showsIn                  func(chat int64, isEnd bool) // instead of showing or deleting it
}

func (c *workChannel) LastMessage(int64, *int64) int64 {
	if c.isBroken {
		panic("broken")
	}
	return c.newest
}

func (c *workChannel) ShowWork(chat int64, _ *int64, message int64, lines []channel.WorkLine, minutes int, model string) (int64, error) {
	if c.showsIn != nil {
		c.showsIn(chat, false)
		return 1, nil
	}
	if c.onShow != nil {
		c.onShow()
	}
	if c.isBroken || c.isBrokenToShow {
		panic("broken")
	}
	if c.refuse != nil {
		return 0, c.refuse
	}
	if message == 0 {
		c.newest++
		message = c.newest
	}
	text := []string{}
	for _, line := range lines {
		text = append(text, line.Text+map[string]string{"running": " …", "failed": " ❌"}[line.Status])
	}
	var foot []string
	if minutes > 0 {
		foot = append(foot, fmt.Sprint(minutes, " min"))
	}
	if model != "" {
		foot = append(foot, model)
	}
	if len(foot) > 0 {
		text = append(text, strings.Join(foot, " · "))
	}
	c.shown[message] = strings.Join(text, " / ")
	return message, nil
}

func (c *workChannel) RemoveWork(chat, message int64) error {
	if c.showsIn != nil {
		c.showsIn(chat, true)
		return nil
	}
	if c.onShow != nil {
		c.onShow()
	}
	if c.isBroken || c.isBrokenToShow {
		panic("broken")
	}
	if c.refuse != nil {
		return c.refuse
	}
	delete(c.shown, message)
	return nil
}

func tool(id, status, verb, object string) c3types.Step {
	return c3types.Step{ID: id, Kind: strings.ToLower(verb), Status: status, Object: object}
}

// workChat is a chat whose lists the test draws itself, by a clock that starts with the turn.
type workChat struct {
	*testing.T
	*workChannel
	broker *Broker
	holder *Stub
	key    RouteKey
	begun  time.Time
	now    time.Time // as it was last drawn
}

func newWorkChat(t *testing.T) *workChat {
	c := &workChat{T: t, workChannel: &workChannel{shown: map[int64]string{}}, key: MakeRouteKey("telegram", -100, nil), begun: time.Now()}
	c.now = c.begun
	c.broker = brokerWithGenericChannel(t, mfWithTelegram(), c.workChannel)
	t.Cleanup(func() { c.broker.Shutdown() })
	c.holder = claimedHolder(t, c.broker, c.key)
	c.broker.work.starts.Do(func() {})
	c.broker.work.since = c.begun.Add(-time.Hour)
	return c
}

func (c *workChat) tell(turn, state string, steps ...c3types.Step) {
	raw, _ := json.Marshal(ipc.WorkUpdateMsg{Op: ipc.OpWorkUpdate, Work: c3types.Work{Chat: "telegram/-100", Turn: turn, State: state, Began: c.begun, Steps: steps}})
	c.broker.takeWork(c.holder, raw)
}

// lines is a message with a line for each of the steps.
func (c *workChat) lines(steps ...c3types.Step) string {
	words := []string{}
	for _, step := range steps {
		words = append(words, step.Words)
	}
	return strings.Join(words, " / ")
}

func (c *workChat) at(seconds int) time.Time {
	return c.begun.Add(time.Duration(seconds) * time.Second)
}

// after draws, and compares the chat's messages.
func (c *workChat) after(seconds int, want ...string) {
	c.Helper()
	c.now = c.at(seconds)
	c.broker.drawWork(c.now).Wait()
	got := []string{}
	for id := int64(1); id <= c.newest; id++ {
		if text, ok := c.shown[id]; ok {
			got = append(got, text)
		}
	}
	if !slices.Equal(got, want) {
		c.Fatalf("after %d s:\n%s\nwant\n%s", seconds, strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func (c *workChat) isLeft(want bool) {
	c.Helper()
	if got := len(c.broker.work.chats) > 0; got != want {
		c.Fatalf("the chat has a list: %v", got)
	}
}

var thought = c3types.Step{ID: "a", Kind: c3types.StepThought, Status: c3types.StepCompleted, Words: "I read it"}

func TestAListGrowsAndEnds(t *testing.T) {
	c := newWorkChat(t)
	c.tell("1", c3types.WorkRunning, thought)
	c.after(1)
	c.tell("1", c3types.WorkRunning, thought, tool("b", "completed", "Read", "a.go"), tool("c", "running", "Read", "b.go"))
	c.after(3, "I read it / Read a.go, b.go …")
	c.tell("1", c3types.WorkRunning, thought, tool("b", "completed", "Read", "a.go"), tool("c", "failed", "Read", "b.go"), tool("d", "running", "Run", "x"))
	c.after(5, "I read it / Read a.go, b.go …") // three seconds between two changes
	c.refuse = channel.ErrNotNow
	c.after(6, "I read it / Read a.go, b.go …")
	c.refuse = nil
	c.after(7, "I read it / Read a.go, b.go ❌ / Run x …")
	c.newest, c.shown[2] = 2, "the person's message"
	c.after(10, "the person's message")
	all := []c3types.Step{thought, tool("b", "completed", "Read", "a.go"), tool("c", "failed", "Read", "b.go"), tool("d", "running", "Run", "x"),
		{ID: "e", Kind: c3types.StepSaid, Status: c3types.StepCompleted, Words: "Now the rest."}}
	c.tell("1", c3types.WorkRunning, all...)
	c.after(20, "the person's message", "Run x … / Now the rest.")
	all[3].Status = c3types.StepCompleted
	c.tell("1", c3types.WorkStopped, all...)
	c.after(23, "the person's message")
	c.after(27, "the person's message")
	c.isLeft(false)
}

func TestAListsChannelIsGoneOrPanics(t *testing.T) {
	for name, breaks := range map[string]func(*workChat){
		"gone":   func(c *workChat) { c.broker.channels = map[string]*channelRegistration{} },
		"panics": func(c *workChat) { c.isBroken = true },
	} {
		t.Run(name, func(t *testing.T) {
			c := newWorkChat(t)
			c.tell("1", c3types.WorkRunning, tool("b", "running", "Run", "x"))
			c.after(3, "Run x …")
			channels := c.broker.channels
			breaks(c)
			c.after(7, "Run x …")
			c.isLeft(false)
			if c.broker.work.isShown(c.key) { // hangs if the lock is held
				t.Error("a list that is gone counts as shown")
			}
			c.broker.channels, c.isBroken = channels, false
			c.begun = c.begun.Add(time.Minute)
			c.tell("2", c3types.WorkRunning, tool("c", "running", "Run", "y"))
			c.after(4, "Run x …", "Run y …")
		})
	}
}

func TestAListPanicsOnlyWhileItShows(t *testing.T) {
	c := newWorkChat(t)
	if err := c.broker.withShower(c.key, func(channel.WorkShower) error { panic("broken") }); !errors.Is(err, channel.ErrRefused) {
		t.Errorf("a channel's panic costs more than its own list: %v", err)
	}
	c.tell("1", c3types.WorkRunning, tool("b", "running", "Run", "x"))
	c.isBrokenToShow = true
	c.after(3)
	c.isBrokenToShow = false
	c.tell("1", c3types.WorkRunning, tool("b", "running", "Run", "x"), tool("c", "running", "Run", "y"))
	c.after(34, "Run x, y …") // what was lost isn't told again, but what still runs is
}

func TestAListIsNotForGuests(t *testing.T) {
	c := newWorkChat(t)
	c.tell("1", c3types.WorkRunning, tool("b", "running", "Run", "x"))
	c.after(3, "Run x …")
	c.broker.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(c.key.ChatID) })
	c.tell("1", c3types.WorkRunning, tool("b", "completed", "Run", "x"), tool("c", "running", "Run", "secret"))
	c.after(7)
	c.tell("1", c3types.WorkRunning, tool("b", "completed", "Run", "x"), tool("c", "running", "Run", "secret"))
	c.after(20)
	c.isLeft(false)
}

func TestAListAtAnOrderedStop(t *testing.T) {
	c := newWorkChat(t)
	c.tell("1", c3types.WorkRunning, tool("b", "running", "Run", "x"))
	c.after(3, "Run x …")
	c.broker.stopWork()
	if len(c.shown) != 0 {
		t.Error(c.shown)
	}
	c.tell("2", c3types.WorkRunning, tool("c", "running", "Run", "y"))
	c.broker.drawWork(c.at(20)).Wait()
	if c.newest != 1 || len(c.shown) != 0 {
		t.Errorf("a list begins as the broker ends: %v", c.shown)
	}
}

// The lists of all topics share the limit of a private chat.
func TestListsThatTheChatTakesLaterAreDeletedAtAStop(t *testing.T) {
	c := newWorkChat(t)
	c.tell("1", c3types.WorkRunning, tool("b", "running", "Run", "x"))
	c.after(3, "Run x …")
	tries := 0
	c.onShow = func() {
		if tries++; tries < 3 {
			c.refuse = channel.ErrNotNow
		} else {
			c.refuse = nil
		}
	}
	c.broker.stopWork()
	if tries != 3 || len(c.shown) != 0 {
		t.Errorf("after %d tries: %v", tries, c.shown)
	}
}

func TestASlowListHoldsUpNothingForLong(t *testing.T) {
	c := newWorkChat(t)
	c.tell("1", c3types.WorkRunning, tool("b", "running", "Run", "x"))
	c.after(3, "Run x …")
	isFree := make(chan struct{})
	c.onShow = func() { <-isFree }
	begun := time.Now()
	c.broker.stopWork()
	if took := time.Since(begun); took < workWait || took > 2*workWait {
		t.Errorf("it took %v", took)
	}
	close(isFree)
}

func TestTheNextTurnHasItsOwnList(t *testing.T) {
	c := newWorkChat(t)
	c.tell("1", c3types.WorkRunning, tool("b", "completed", "Run", "x"))
	c.after(3, "Run x")
	begun := c.begun
	c.begun = time.Time{} // T3 doesn't say yet
	c.tell("2", c3types.WorkRunning)
	c.begun = begun
	c.after(6)
	c.after(7)
	c.tell("2", c3types.WorkRunning, tool("c", "completed", "Run", "y"))
	c.after(9)
	c.after(10, "Run y")
	c.tell("2", c3types.WorkFailed, tool("c", "completed", "Run", "y"))
	c.after(11)
}

func TestAListAfterTheBrokerBeganAnew(t *testing.T) {
	c := newWorkChat(t)
	c.broker.work.since = c.at(50)
	old := []c3types.Step{tool("b", "completed", "Read", "a.go"), tool("c", "running", "Run", "x")}
	old[1].Began = c.begun
	c.tell("1", c3types.WorkRunning, old...)
	c.after(60, "Run x … / 1 min") // of what was before only what still runs
	c.tell("1", c3types.WorkRunning, append(old, tool("d", "completed", "Read", "b.go"))...)
	c.after(64, "Run x … / Read b.go / 1 min")
}

func TestAListThatIsFull(t *testing.T) {
	c := newWorkChat(t)
	steps := []c3types.Step{thought}
	more := func(count int) {
		for range count {
			i := len(steps)
			steps = append(steps, c3types.Step{ID: fmt.Sprint(i), Kind: c3types.StepTool, Status: c3types.StepCompleted, Words: fmt.Sprintf("<%d>", i)})
		}
		c.tell("1", c3types.WorkRunning, steps...)
	}
	more(maxWorkLines - 3)
	c.after(3, c.lines(steps...))
	first := len(steps)
	more(5) // it has no room for all, so they come on the next, with none left out
	c.after(6)
	c.after(10, c.lines(steps[first:]...))
	c.newest++ // somebody's message
	last := len(steps)
	more(2)
	c.after(13)
	c.after(17, c.lines(steps[last:]...))
}

func TestAListOfATurnWithoutAStart(t *testing.T) {
	c := newWorkChat(t)
	c.begun = time.Time{}
	c.tell("1", c3types.WorkRunning, tool("b", "running", "Run", "x"))
	c.begun = c.now
	c.after(3)
	c.after(6, "Run x …")
}

func TestABacklogOfSteps(t *testing.T) {
	c := newWorkChat(t)
	steps := []c3types.Step{}
	for i := range 4*maxWorkLines + 2 {
		steps = append(steps, c3types.Step{ID: fmt.Sprint(i), Kind: c3types.StepTool, Status: c3types.StepCompleted, Words: fmt.Sprintf("<%d>", i)})
	}
	c.tell("1", c3types.WorkRunning, steps...)
	c.after(3, c.lines(steps[4*maxWorkLines:]...)) // not page after page, each for a second
	if c.newest != 1 {
		t.Errorf("%d messages", c.newest)
	}
}

func TestAStopWhileTheFirstMessageIsSent(t *testing.T) {
	c := newWorkChat(t)
	c.begun = c.begun.Add(-10 * time.Second)
	c.tell("1", c3types.WorkRunning, tool("b", "running", "Run", "x"))
	sending := make(chan struct{})
	c.onShow = func() {
		c.onShow = nil
		close(sending)
		time.Sleep(300 * time.Millisecond) // the chat answers
	}
	drawn := c.broker.drawWork(time.Now())
	<-sending
	c.broker.stopWork()
	drawn.Wait()
	if len(c.shown) != 0 {
		t.Errorf("left in the chat: %v", c.shown)
	}
}

func TestASubagentAfterTheEnd(t *testing.T) {
	c := newWorkChat(t)
	agent := c3types.Step{ID: "s", Kind: c3types.StepAgent, Status: c3types.StepRunning, Words: "Subagent: look"}
	c.tell("1", c3types.WorkRunning, thought, agent)
	c.after(3, "I read it / Subagent: look …")
	c.tell("1", c3types.WorkDone, thought, agent)
	c.after(6)
	c.newest, c.shown[2] = 2, "the answer"
	c.after(10, "the answer")
	c.after(14, "the answer", "Subagent: look …")
	c.newest, c.shown[4] = 4, "a message"
	c.after(18, "the answer", "Subagent: look …", "a message") // it stays one message, wherever it is
	agent.Status = c3types.StepCompleted
	c.tell("1", c3types.WorkDone, thought, agent)
	c.after(22, "the answer", "a message")
	c.after(26, "the answer", "a message")
	c.isLeft(false)
}

func TestAListThatFails(t *testing.T) {
	c := newWorkChat(t)
	b := tool("b", "completed", "Read", "a.go")
	c.tell("1", c3types.WorkRunning, b)
	c.refuse = errors.New("no network")
	c.after(3)
	c.refuse = nil
	d := tool("d", "completed", "Run", "x")
	c.tell("1", c3types.WorkRunning, b, d)
	c.after(10) // it waits half a minute
	c.after(33, "Run x")
	e := tool("e", "completed", "Edit", "b.go")
	c.tell("1", c3types.WorkRunning, b, d, e)
	c.refuse = errors.New("no network")
	c.after(40, "Run x")
	c.refuse = nil
	c.after(70, "Run x / Edit b.go / 1 min") // one that is there catches up
	c.tell("1", c3types.WorkRunning, b, d, e, tool("f", "completed", "Run", "y"))
	c.refuse = channel.ErrRefused // somebody deleted it
	c.after(80, "Run x / Edit b.go / 1 min")
	c.refuse = nil
	c.tell("1", c3types.WorkRunning, b, d, e, tool("f", "completed", "Run", "y"), tool("g", "completed", "Run", "z"))
	c.after(111, "Run x / Edit b.go / 1 min", "Run z / 1 min")
}

func TestAListOfAHostThatFallsSilent(t *testing.T) {
	c := newWorkChat(t)
	c.tell("1", c3types.WorkRunning, tool("b", "running", "Run", "x"))
	c.after(3, "Run x …")
	c.after(130)
	c.after(134)
	c.isLeft(false)
}

// The answer is a call of C3's tool in the turn, or comes from the host after it.
func TestAListEndsAboveTheAnswer(t *testing.T) {
	c := newWorkChat(t)
	x, y := tool("b", "completed", "Run", "x"), tool("c", "running", "Run", "y")
	sends := func(name string) {
		t.Helper()
		result := make(chan OutboundResult, 1)
		c.broker.Workers.Submit(c.key, Job{Kind: JobOutbound, Outbound: &OutboundJob{Tool: name, Args: map[string]any{"text": "42"}, ResultCh: result}})
		if sent := <-result; sent.Err != nil {
			t.Fatal(sent.Err)
		}
	}
	c.begun = c.begun.Add(-10 * time.Second)
	c.tell("1", c3types.WorkRunning, x)
	c.broker.drawWork(time.Now()).Wait()
	if c.shown[1] != "Run x" {
		t.Fatalf("%v", c.shown)
	}
	sends("reply")
	if c.newest != 1 || len(c.shown) != 0 {
		t.Fatalf("after reply: newest=%d, shown=%v", c.newest, c.shown)
	}
	sends("reply")
	c.tell("1", c3types.WorkRunning, x, y)
	c.broker.drawWork(time.Now().Add(-5 * time.Second)).Wait() // too soon for another
	if c.newest != 1 || len(c.shown) != 0 {
		t.Fatalf("too soon: newest=%d, shown=%v", c.newest, c.shown)
	}
}

func TestAListEndsWithItsSession(t *testing.T) {
	for name, goes := range map[string]func(c *workChat){
		"it lets go": func(c *workChat) { c.broker.Routes.Release(c.key, c.holder.ConnID) },
		"it is gone": func(c *workChat) { c.holder.MarkDisconnected() },
		"another has the chat": func(c *workChat) {
			c.broker.Routes.Release(c.key, c.holder.ConnID)
			c.broker.Routes.Claim(c.key, &Stub{CLI: "claude", ConnID: 8, Conn: "live"})
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := newWorkChat(t)
			c.tell("1", c3types.WorkRunning, tool("b", "running", "Run", "x"))
			c.after(3, "Run x …")
			goes(c)
			c.after(4)
			c.after(5)
			c.isLeft(false)
			if c.tell("1", c3types.WorkRunning, tool("c", "running", "Run", "y")); len(c.broker.work.chats) > 0 {
				t.Error("it is told of a chat that the session doesn't have")
			}
		})
	}
}

// A host that began anew can lack a step that it told before, or show an earlier one only later.
func TestAListWhoseToldStepIsGone(t *testing.T) {
	c := newWorkChat(t)
	a, b, e := tool("r", "completed", "Read", "a.go"), tool("b", "completed", "Run", "x"), tool("e", "completed", "Edit", "b.go")
	c.tell("1", c3types.WorkRunning, a, b)
	c.after(3, "Read a.go / Run x")
	c.newest, c.shown[2] = 2, "a message"
	c.after(4, "a message")
	c.tell("1", c3types.WorkRunning, a)
	c.after(8, "a message")
	c.tell("1", c3types.WorkRunning, thought, a, e)
	c.after(12, "a message", "I read it / Edit b.go")
}

func TestASlowListHoldsUpNoOtherChat(t *testing.T) {
	c := newWorkChat(t)
	c.begun = c.begun.Add(-10 * time.Second)
	slow, quick, web := MakeRouteKey("telegram", -1, nil), MakeRouteKey("telegram", -2, nil), MakeRouteKey("web", 1, nil)
	tell := func(key RouteKey, state string) {
		raw, _ := json.Marshal(ipc.WorkUpdateMsg{Work: c3types.Work{Chat: ipc.RouteID(key.Channel, key.ChatID, nil), Turn: "1", State: state, Began: c.begun, Steps: []c3types.Step{tool("b", "running", "Run", "x")}}})
		c.broker.takeWork(c.holder, raw)
	}
	for _, key := range []RouteKey{slow, quick, web} {
		c.broker.Routes.Claim(key, c.holder)
		c.holder.AddRoute(key)
		tell(key, c3types.WorkRunning)
	}
	hung, isFree, ends := make(chan struct{}, 9), make(chan struct{}), make(chan struct{}, 9)
	c.showsIn = func(chat int64, isEnd bool) {
		if chat == slow.ChatID {
			hung <- struct{}{}
			<-isFree
		} else if isEnd {
			ends <- struct{}{}
		}
	}
	defer close(isFree)
	c.broker.drawWork(time.Now())
	<-hung
	eventually := time.Now().Add(10 * time.Second)
	for !c.broker.work.isShown(quick) {
		if time.Now().After(eventually) {
			t.Fatal("the list of another chat waits")
		}
		time.Sleep(time.Millisecond)
	}
	begun := time.Now()
	for _, key := range []RouteKey{quick, web, c.key} { // one with a list, one that can't have any, one without
		c.broker.endWork(key)
	}
	if took := time.Since(begun); took > workWait/2 {
		t.Errorf("answers in other chats waited %v", took)
	}
	select {
	case <-ends:
	default:
		t.Error("the other list isn't deleted")
	}
}

// The first message of a list is about to go out as an answer comes.
func TestNoListAppearsBelowAnAnswer(t *testing.T) {
	c := newWorkChat(t)
	c.begun = c.begun.Add(-10 * time.Second)
	c.tell("1", c3types.WorkRunning, tool("b", "running", "Run", "x"))
	list, now := c.broker.work.chats[c.key], time.Now()
	drawing := c.broker.look(c.key, list, true, false, 0, now)
	c.broker.endWork(c.key)
	c.broker.show(c.key, list, drawing, now)
	if c.newest != 0 {
		t.Errorf("%q", c.shown)
	}
}

// For the race detector: hosts tell, lists are drawn, and the chat asks for typing, all at once.
func TestListsAreToldAndDrawnAtOnce(t *testing.T) {
	c := newWorkChat(t)
	c.begun = c.begun.Add(-time.Minute)
	var together sync.WaitGroup
	for _, do := range []func(i int){
		func(i int) {
			c.tell(fmt.Sprint(i/10), map[bool]string{true: c3types.WorkDone, false: c3types.WorkRunning}[i%10 == 9], tool(fmt.Sprint(i), "running", "Run", "x"))
		},
		func(int) { c.broker.drawWork(time.Now()).Wait() },
		func(int) { c.broker.endWork(c.key) },
		func(int) { c.broker.work.isShown(c.key) },
		func(i int) {
			if i%50 == 49 {
				c.broker.Routes.Release(c.key, c.holder.ConnID)
				c.broker.Routes.Claim(c.key, c.holder)
			}
		},
	} {
		together.Go(func() {
			for i := range 200 {
				do(i)
			}
		})
	}
	together.Wait()
	c.broker.stopWork()
	if len(c.shown) != 0 {
		t.Errorf("messages left: %v", c.shown)
	}
}

// Most turns end right after their answer. A list that begins between the two would be one message more, for a second.
func TestNoListBeginsRightAfterAnAnswer(t *testing.T) {
	c := newWorkChat(t)
	c.begun = c.begun.Add(-10 * time.Second)
	c.tell("1", c3types.WorkRunning)
	c.broker.endWork(c.key)
	c.tell("1", c3types.WorkRunning, thought)
	c.after(12)
	c.after(14, "I read it")
	c.broker.endWork(c.key)
	c.after(15)
}

func TestWhatMoreStillRunsIsCounted(t *testing.T) {
	c := newWorkChat(t)
	steps := []c3types.Step{}
	for i := range maxWorkLines + 4 {
		steps = append(steps, c3types.Step{ID: fmt.Sprint(i), Kind: c3types.StepAgent, Status: c3types.StepRunning, Words: fmt.Sprint("agent ", i)})
	}
	c.tell("1", c3types.WorkRunning, steps...)
	for seconds := 3; seconds < 60; seconds++ {
		c.broker.drawWork(c.at(seconds)).Wait()
	}
	if c.newest != 1 || !strings.HasSuffix(c.shown[1], "agent 29 … / and 4 more …") {
		t.Fatalf("%d messages: %v", c.newest, c.shown)
	}
	for i := range 20 {
		steps[i].Status = c3types.StepCompleted
	}
	c.tell("1", c3types.WorkRunning, steps...)
	c.broker.drawWork(c.at(60)).Wait()
	c.broker.drawWork(c.at(64)).Wait()
	if c.newest != 2 || len(c.shown) != 1 || !strings.HasPrefix(c.shown[2], "agent 20 …") || !strings.HasSuffix(c.shown[2], "agent 33 … / 1 min") {
		t.Errorf("with room again, %d messages: %v", c.newest, c.shown)
	}
}

func TestATurnThatEndsWithMoreThanItsListCanHave(t *testing.T) {
	c := newWorkChat(t)
	steps := []c3types.Step{thought}
	c.tell("1", c3types.WorkRunning, steps...)
	c.after(3, "I read it")
	for i := range maxWorkLines + 1 {
		steps = append(steps, c3types.Step{ID: fmt.Sprint(i), Kind: c3types.StepTool, Status: c3types.StepCompleted, Words: "x"})
	}
	c.tell("1", c3types.WorkDone, steps...)
	c.after(4)
	c.after(9)
	c.isLeft(false)
}

func TestAListIsNotTooLong(t *testing.T) {
	c := newWorkChat(t)
	steps := []c3types.Step{}
	for i := range maxWorkLines {
		steps = append(steps, c3types.Step{ID: fmt.Sprint(i), Kind: c3types.StepSaid, Status: c3types.StepCompleted, Words: strings.Repeat("👍", 700)})
	}
	c.tell("1", c3types.WorkRunning, steps...)
	c.broker.drawWork(c.at(3)).Wait()
	if length := utf16Len(c.shown[1]); length < maxWorkText/2 || length > maxWorkText+100 {
		t.Errorf("it has %d characters", length)
	}
}

func TestAListWithoutC3sKeys(t *testing.T) {
	const token = "1234567890:AAmadeUpTokenForThisTestOnly0123456"
	c := newWorkChat(t)
	config := newSecretHome(t).write("config/c3/mappings.json")
	if err := os.WriteFile(config, []byte(`{"schema_version":1,"channels":{"telegram":{"bot_token":"`+token+`"}},"mappings":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	c.tell("1", c3types.WorkRunning, thought, tool("b", "completed", "Run", "curl bot"+token), tool("c", "completed", "Read", "a.go"), tool("d", "running", "Run", "curl bot"+token[:30]+"…"))
	const hidden = "Not shown, as it holds one of C3's keys"
	c.after(3, "I read it / "+hidden+" / Read a.go / "+hidden+" …")
	shows := 0
	c.onShow = func() { shows++ }
	c.after(7, c.shown[1])
	if shows > 0 {
		t.Error("the same is shown again")
	}
}

func TestAListWhoseStepsAreGoneKeepsThem(t *testing.T) {
	c := newWorkChat(t)
	c.tell("1", c3types.WorkRunning, tool("b", "completed", "Run", "x"))
	c.after(3, "Run x")
	c.tell("1", c3types.WorkRunning)
	c.after(7, "Run x")
	c.tell("1", c3types.WorkDone)
	c.after(8)
}

// The host tells the end and the next turn in one go.
func TestAnEndIsKnownThoughTheNextTurnBegan(t *testing.T) {
	c := newWorkChat(t)
	c.tell("1", c3types.WorkRunning, tool("b", "running", "Run", "x"))
	c.after(3, "Run x …")
	c.tell("1", c3types.WorkFailed, tool("b", "failed", "Run", "x"))
	c.tell("2", c3types.WorkRunning, tool("c", "running", "Run", "y"))
	c.after(4)
	c.after(8)
	c.after(11, "Run y …")
}

func TestADeleteThatFailsForNow(t *testing.T) {
	c := newWorkChat(t)
	c.tell("1", c3types.WorkRunning, tool("b", "running", "Run", "x"))
	c.after(3, "Run x …")
	c.tell("1", c3types.WorkDone, tool("b", "completed", "Run", "x"))
	c.refuse = channel.ErrNotNow
	c.after(4, "Run x …")
	c.refuse = errors.New("no network")
	c.after(5, "Run x …")
	c.refuse = nil
	c.after(10, "Run x …")
	c.after(35)
	c.after(36)
	c.isLeft(false)

	// ErrRefused gives up and drops the open message instead of retrying forever.
	c.tell("2", c3types.WorkRunning, tool("c", "running", "Run", "y"))
	c.after(40, "Run y …")
	c.tell("2", c3types.WorkDone, tool("c", "completed", "Run", "y"))
	c.refuse = channel.ErrRefused
	c.after(41, "Run y …")
	c.refuse = nil
	c.after(80, "Run y …")
	c.isLeft(false)
}

func TestTheMinutesOfAList(t *testing.T) {
	c := newWorkChat(t)
	agent := c3types.Step{ID: "a", Kind: c3types.StepAgent, Status: "running", Words: "Subagent: look", Began: c.at(50)}
	tell := func(state string, seconds int) {
		c.tell("1", state, agent)
		c.broker.work.chats[c.key].heard = c.at(seconds)
	}
	tell(c3types.WorkRunning, 50)
	c.after(56, "Subagent: look …")
	c.after(60, "Subagent: look … / 1 min") // though nothing else is new
	c.after(100, "Subagent: look … / 1 min")
	tell(c3types.WorkDone, 120)
	c.after(121)
	c.after(125)
	c.after(129, "Subagent: look … / 1 min") // its own, as the turn is over
	tell(c3types.WorkDone, 169)
	c.after(170, "Subagent: look … / 2 min")
}

func TestAnOldListIsReplaced(t *testing.T) {
	c := newWorkChat(t)
	a, b, run := tool("a", "completed", "Read", "a.go"), tool("b", "completed", "Read", "b.go"), tool("c", "running", "Run", "x")
	c.tell("1", c3types.WorkRunning, a, run)
	c.after(3, "Read a.go / Run x …")
	keepAlive := func(seconds int) { c.broker.work.chats[c.key].heard = c.at(seconds) }
	c.tell("1", c3types.WorkRunning, a, b, run)
	keepAlive(12 * 3600)
	c.after(12*3600, "Read a.go, b.go / Run x … / 720 min") // editing doesn't reset the 24-hour clock
	keepAlive(24*3600 + 2)
	c.after(24*3600+2, "Read a.go, b.go / Run x … / 1440 min")
	keepAlive(24*3600 + 3)
	c.after(24*3600 + 3)
	keepAlive(24*3600 + 6)
	c.after(24*3600+6, "Run x … / 1440 min")
	if c.newest != 2 {
		t.Errorf("newest = %d, want 2", c.newest)
	}
}

func TestTheModelOfAList(t *testing.T) {
	c := newWorkChat(t)
	agent := c3types.Step{ID: "a", Kind: c3types.StepAgent, Status: "running", Words: "Subagent: look", Began: c.at(50)}
	tell := func(state, model string, seconds int) {
		raw, _ := json.Marshal(ipc.WorkUpdateMsg{Op: ipc.OpWorkUpdate, Work: c3types.Work{Chat: "telegram/-100", Turn: "1", State: state, Began: c.begun, Model: model, Steps: []c3types.Step{agent}}})
		c.broker.takeWork(c.holder, raw)
		c.broker.work.chats[c.key].heard = c.at(seconds)
	}
	tell(c3types.WorkRunning, "Claude Opus 5.6", 3)
	c.after(3, "Subagent: look … / Claude Opus 5.6")
	c.after(60, "Subagent: look … / 1 min · Claude Opus 5.6")
	tell(c3types.WorkRunning, "Gemini Neon (Antigravity-work)", 64)
	c.after(64, "Subagent: look … / 1 min · Gemini Neon (Antigravity-work)")
	// Once the turn ends and only a subagent runs on, the parent turn's model is not shown.
	tell(c3types.WorkDone, "Gemini Neon (Antigravity-work)", 120)
	c.after(121)
	c.after(125)
	c.after(129, "Subagent: look … / 1 min")
}
