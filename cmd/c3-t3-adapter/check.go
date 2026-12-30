package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Andrometiq/c3/internal/channel/telegram/standin"
	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	checkModel = "claude-haiku-5-5"
	checkChat  = -1001
	checkOwner = 42
	stepLimit  = 3 * time.Minute
)

// lab is a T3 and a C3 of their own, with a stand-in for Telegram. Two threads of Claude work in one folder,
// and one of Codex; each gets the topic with its number. Topic 4 gets a new thread, topic 5 one with full access,
// and topics 6 and 7 go on with a terminal session. The owner's T3 and broker are never touched.
type lab struct {
	labParts
	ctx             context.Context
	folder, address string // the address is T3's
	boards          string // the web channel's, which serves them
	bot             *standin.Bot
	client          *t3.Client
	threads         [7]string
	expected        map[int64][]string // what each topic must have got by now
	t3, broker      *program

	mu    sync.Mutex
	views map[string]*view
	calls map[string]string // thread -> its last call of a C3 tool that T3 showed as going on
}

// labParts are what a lab is made of. Without codex its step is left out; plugin is C3's folder for Claude Code.
type labParts struct{ t3Command, brokerCommand, codex, plugin, steps string }

// check plays the flows of C3's T3 support as chat traffic, with the agent that the installed T3 runs for
// Claude and this machine's login to it. What it did stays on disk if a step fails.
func check(ctx context.Context, parts labParts) (err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	folder, err := os.MkdirTemp("", "c3-t3-")
	if err != nil {
		return err
	}
	l := &lab{labParts: parts, ctx: ctx, folder: folder, calls: map[string]string{}, expected: map[int64][]string{}, views: map[string]*view{}}
	defer func() {
		for _, p := range []*program{l.broker, l.t3} {
			err = errors.Join(err, p.stop())
		}
		if err == nil {
			err = os.RemoveAll(folder)
		} else {
			err = fmt.Errorf("%w\nThe logs are in %s", err, folder)
		}
	}()
	if err := l.setUp(); err != nil {
		return err
	}
	for i, step := range []struct {
		name string
		play func() error
	}{
		{"/t3, and the agent's own attach", l.checkConnect},
		{"two threads in one folder answer their own topics", l.checkAnswers},
		{"what is typed in T3 stays in T3", l.checkDesk},
		{"/status shows the thread", l.checkStatus},
		{"typing and /t3 tell that a turn runs", l.checkWorking},
		{"one list grows with the work and is gone as the answer comes", l.checkList},
		{"a question with buttons", l.checkAsk},
		{"cards for what T3 asks", l.checkCards},
		{"a board beside the topic", l.checkBoards},
		{"the web chat beside the topic", l.checkWeb},
		{"/t3 makes a thread in another folder", l.checkNewThread},
		{"the first message in a private topic starts a thread", l.checkPrivateTopic},
		{"a thread in another folder moves to the private chat", l.checkMove},
		{"Codex proves its thread", l.checkCodex},
		{"/t3 restarts an agent, and lets go of a topic", l.checkThisThread},
		{"a file goes along", l.checkFile},
		{"/new starts with an empty context", l.checkNew},
		{"/stop ends a turn", l.checkStop},
		{"a force stop ends the agent", l.checkForceStop},
		{"/stop holds back what waits, until the next message", l.checkHeld},
		{"/t3 waiting sends a queued message now, or never", l.checkWaiting},
		{"one tap sends all that waits", l.checkSendAll},
		{"what follows /new stays behind it", l.checkAfterNew},
		{"/sleep keeps messages until the thread is woken", l.checkSleep},
		{"/model while asleep, then wake", l.checkModelAsleep},
		{"full access goes before a message comes in", l.checkFullAccess},
		{"the owner's tap keeps full access", l.checkKeep},
		{"the owner's tap on the page gives full access, and takes it back", l.checkMode},
		{"/compact", l.checkCompact},
		{"/commands lists what the agent takes, and runs one", l.checkCommands},
		{"Look closer opens a command as it runs, and after", l.checkSteps},
		{"What changed lists a turn's files and opens one diff", l.checkChanges},
		{"/effort", l.checkEffort},
		{"/model", l.checkModels},
		{"/model during a turn takes over at its end", l.checkModelDuringTurn},
		{"background work answers when it ends", l.checkBackground},
		{"an archived thread keeps its messages", l.checkArchived},
		{"/t3 archives a thread, finds it and brings it back", l.checkFind},
		{"the adapter restarts during a turn", l.checkAdapterRestart},
		{"the broker restarts", l.checkBrokerRestart},
		{"T3 restarts during a turn", l.checkT3Restart},
		{"T3 restarts with a message in its queue", l.checkQueueAfterRestart},
		{"a deleted thread says so", l.checkDeleted},
		{"a thread deleted while C3 was away", l.checkDeletedMeanwhile},
		{"a terminal session goes on in T3", l.checkImport},
		{"T3 support goes off", l.checkOff},
	} {
		if i > 0 && !slices.ContainsFunc(strings.Split(l.steps, ","), func(word string) bool { return strings.Contains(step.name, word) }) {
			continue
		}
		start := time.Now()
		if err := errors.Join(step.play(), l.checkTopics()); err != nil {
			return fmt.Errorf("%s: %w", step.name, err)
		}
		fmt.Printf("ok  %s (%.0f s)\n", step.name, time.Since(start).Seconds())
	}
	return nil
}

func (l *lab) checkConnect() error {
	if err := l.pick(1, "Continue a thread", "check 1"); err != nil {
		return err
	}
	if err := l.typeIn(2, "Call C3's attach tool with expr set to: topic2"); err != nil {
		return err
	}
	return l.expect(2, "👋 Hi! Attached")
}

// pick sends /t3 in a topic, taps the buttons and waits until one more thread is connected.
func (l *lab) pick(topic int64, buttons ...string) error {
	before := len(l.states().connected())
	l.bot.Says(topic, "/t3")
	if err := l.expect(topic, "Connect this chat to T3 Code."); err != nil {
		return err
	}
	for _, button := range buttons {
		var err error
		if l.waitFor("the button "+button, func() bool { err = l.bot.Taps(topic, button); return err == nil }) != nil {
			return err
		}
	}
	return errors.Join(l.expect(topic, "👋 Hi! Attached"), l.waitFor("the thread is connected", func() bool { return len(l.states().connected()) > before }))
}

func (l *lab) checkAnswers() error {
	l.bot.Says(1, "With C3's reply tool, send exactly: ONE")
	l.bot.Says(2, "With C3's reply tool, send exactly: TWO")
	return errors.Join(l.expect(1, "ONE"), l.expect(2, "TWO"), l.checkCall(1, "mcp__c3_t3__reply toolu_", true), l.checkCall(2, "mcp__c3_t3__reply toolu_", true))
}

// checkCall tells whether a topic's agent answered through C3's tool, and whether T3 showed the call while it
// went on: for agents that don't name their thread that is the proof of who calls.
// And whether T3 gave the agent's process the thread's id, as IsAgentGivenID says.
func (l *lab) checkCall(topic int64, want string, isGivenID bool) error {
	agents, err := l.agents(topic)
	if err != nil {
		return err
	}
	if isGiven := len(agents) > 0; isGiven != isGivenID {
		return fmt.Errorf("the agent of topic %d has its thread's id: %v", topic, isGiven)
	}
	return l.waitFor("T3 shows the running call "+want, func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		return strings.HasPrefix(l.calls[l.threads[topic-1]], want)
	})
}

// agents are the processes that T3 started with the id of a topic's thread.
func (l *lab) agents(topic int64) ([]hostid.Process, error) {
	const proc = hostid.Proc("/proc")
	server, err := proc.Lineage(l.t3.command.Process.Pid)
	if err != nil {
		return nil, err
	}
	started, err := proc.StartedByT3(server[0])
	if err != nil || len(started) == 0 {
		return nil, fmt.Errorf("T3's processes can't be seen: %v", err)
	}
	return slices.DeleteFunc(started, func(process hostid.Process) bool {
		id, _ := proc.Variable(process.PID, threadVariable)
		return id != l.threads[topic-1]
	}), nil
}

func (l *lab) checkStatus() error {
	l.bot.Says(1, "/status")
	if err := l.expect(1, "### "); err != nil {
		return err
	}
	texts := l.bot.Texts(1)
	card := texts[len(texts)-1]
	for _, part := range []string{"⚪ Idle · ", "📁 work", "Disk", "Claude through T3 · ", "Title: check 1", "Context: ", " · T3 ", "<details>"} {
		if !strings.Contains(card, part) {
			return fmt.Errorf("/status is without %q:\n%s", part, card)
		}
	}
	return nil
}

func (l *lab) checkWorking() error {
	before, others := l.bot.Typed(1), l.bot.Typed(2) // once the list is there, it takes the place of typing
	if err := l.startSleep(1, 20, "RESTED"); err != nil {
		return err
	}
	l.bot.Says(2, "/t3")
	if err := errors.Join(l.expect(2, "Connect this chat to T3 Code."), l.bot.Taps(2, "Continue a thread"),
		l.waitFor("/t3 says what the threads do", func() bool { return l.bot.Shows(2, "🟢 check 1") && l.bot.Shows(2, "⚪ check 2") }),
		l.waitFor("typing", func() bool { return l.bot.Typed(1) > before }), l.expect(1, "RESTED"),
		l.waitFor("the turn ends", func() bool { return l.atWork(1) == "" })); err != nil {
		return err
	}
	time.Sleep(2 * time.Second)
	after := l.bot.Typed(1)
	time.Sleep(6 * time.Second)
	if l.bot.Typed(1) != after || l.bot.Typed(2) != others {
		return errors.New("typing is shown where no turn runs")
	}
	return nil
}

func (l *lab) checkList() error {
	before := len(l.bot.Lists(1))
	l.bot.Says(1, "Do this one after the other, each with a call of the Bash tool in the foreground: `sleep 6; echo a`, then `sleep 7; echo b`, then `sleep 8; echo c`. Then reply with exactly: LISTED")
	if err := l.expect(1, "LISTED"); err != nil {
		return err
	}
	lists := l.bot.Lists(1)[before:]
	if len(lists) != 1 || len(lists[0]) < 3 {
		return fmt.Errorf("the lists are %q", lists)
	}
	if last := lists[0][len(lists[0])-1]; last != "" {
		return fmt.Errorf("as the answer comes, the list is %q", last)
	}
	return nil
}

func (l *lab) checkAsk() error {
	l.bot.Says(1, "Ask me with C3's ask tool whether I want tea or coffee, with the options Tea and Coffee. Then reply with exactly the one word that I picked.")
	if err := l.expect(1, ""); err != nil {
		return err
	}
	return errors.Join(l.bot.Taps(1, "Tea"), l.expect(1, "Tea"))
}

func (l *lab) checkNewThread() error {
	if err := l.pick(4, "Start a new thread in other"); err != nil {
		return err
	}
	l.bot.Says(4, "Reply with exactly the name of the folder that you work in, without its path.")
	if err := l.expect(4, "other"); err != nil {
		return err
	}
	titled := func(title string) func() bool {
		return func() bool {
			shell, err := l.client.Shell()
			return err == nil && slices.ContainsFunc(shell.Threads, func(thread t3.ThreadShell) bool { return thread.Title == title })
		}
	}
	if err := l.waitFor("T3 names the thread", func() bool { return !titled("New thread")() }); err != nil {
		return err
	}
	l.bot.Says(4, "/t3 name Invoice  fixes")
	if err := errors.Join(l.expect(4, "✅ This chat's thread is now called “Invoice fixes”"), l.waitFor("the new name", titled("Invoice fixes"))); err != nil {
		return err
	}
	l.bot.Says(4, "Reply with exactly: STILL")
	err := errors.Join(l.waitFor("the thread goes on", func() bool {
		return slices.ContainsFunc(l.bot.Texts(4), func(text string) bool { return strings.HasPrefix(text, "STILL") })
	}), l.waitFor("the name stays", titled("Invoice fixes")))
	l.expected[4] = l.bot.Texts(4) // the small model of this test sometimes answers the question before twice
	return err
}

func (l *lab) checkPrivateTopic() error {
	const topic = standin.PrivateTopic
	l.bot.Says(topic, "With C3's reply tool, send exactly: PRIVATE")
	if err := l.expect(topic, "Connect this chat to T3 Code."); err != nil {
		return err
	}
	if !l.bot.Shows(topic, "thread in work") { // T3 has more folders by now
		if err := l.tap(topic, "Start a new thread"); err != nil {
			return err
		}
	}
	return errors.Join(l.tap(topic, "work"), l.expect(topic, "👋 Hi! Attached"), l.expect(topic, "PRIVATE"))
}

func (l *lab) checkMove() error {
	const topic = standin.PrivateTopic
	l.bot.Says(topic, "/private")
	if err := errors.Join(l.expect(topic, "New projects start here"), l.tap(topic, "topic4"), l.expect(topic+1, "👋 Hi! Attached"), l.expect(topic+1, "“topic4” goes on here."), l.expect(4, "“topic4” goes on in the private chat")); err != nil {
		return err
	}
	l.bot.Says(topic+1, "With C3's reply tool, send exactly the name of the folder that you work in, without its path.")
	return l.expect(topic+1, "other")
}

func (l *lab) checkCodex() error {
	if l.codex == "" {
		return nil
	}
	if err := l.pick(3, "Continue a thread", "check 3"); err != nil {
		return err
	}
	l.bot.Says(3, "CALL HERALD")
	if err := errors.Join(l.expect(3, "HERALD"), l.checkCall(3, "c3_t3.reply call_", false)); err != nil {
		return err
	}
	l.bot.Says(3, "CALL ON telegram NAMED")
	if err := l.expect(3, "NAMED"); err != nil {
		return err
	}
	near, far := l.path("work", "near.txt"), l.path("other", "far.txt") // a file goes only from the thread's folder
	if err := errors.Join(os.WriteFile(near, []byte("KESTREL"), 0o600), os.WriteFile(far, []byte("PLOVER"), 0o600)); err != nil {
		return err
	}
	l.bot.Says(3, "SAY [📎 near.txt]("+near+") / [📎 far.txt]("+far+") END")
	return errors.Join(l.expect(3, "📎 near.txt\n📎 far.txt\n(Not sent, as it"), l.expect(3, "file near.txt: KESTREL"))
}

func (l *lab) checkDesk() error { return l.typeIn(1, "Reply with exactly: DESK") }

// typeIn sends a message as T3's own window does and waits for the end of the turn.
func (l *lab) typeIn(topic int64, text string) error {
	before := l.runs(topic)
	if err := l.write(topic, text); err != nil {
		return err
	}
	return l.waitFor("the turn ends", func() bool { return l.runs(topic) > before && l.atWork(topic) == "" })
}

func (l *lab) write(topic int64, text string) error {
	return l.dispatch(topic, "message.dispatch", map[string]any{"messageId": fmt.Sprint("check:", time.Now().UnixNano()), "text": text, "attachments": []string{}, "dispatchMode": map[string]string{"type": "queue_after_active"}})
}

func (l *lab) checkFile() error {
	l.bot.Sends(1, "Reply with exactly the word that the attached file holds.", "note.txt", "HERON")
	return l.expect(1, "HERON")
}

func (l *lab) checkNew() error {
	l.bot.Says(1, "/new Without any tool: which word did I ask you for before this message? If you see no earlier message of mine, reply with exactly: UNKNOWN")
	return l.expect(1, "UNKNOWN")
}

func (l *lab) checkStop() error {
	if err := l.startSleep(1, 100, "SLEPT"); err != nil {
		return err
	}
	l.bot.Says(1, "/stop")
	return errors.Join(l.expect(1, "Stopped."), l.waitFor("the turn ends", func() bool { return l.atWork(1) == "" }))
}

// checkForceStop asks T3 for what the button "Kill the agent" does. The button itself comes 15 seconds after a /stop
// that didn't help, and Claude Code can't be brought to that: T3 closes one that doesn't react after 10.
func (l *lab) checkForceStop() error {
	if err := l.startSleep(1, 100, "NEVER"); err != nil {
		return err
	}
	agents, err := l.agents(1)
	if err != nil || len(agents) == 0 {
		return fmt.Errorf("the agent's process can't be found: %v", err)
	}
	var result struct{ Outcome string }
	if err := l.client.Call(l.ctx, "orchestration.forceStopThread", map[string]any{"threadId": l.threads[0], "runId": l.atWork(1)}, &result); err != nil {
		return err
	}
	fmt.Printf("    T3 says %q\n", result.Outcome)
	if !slices.Contains([]string{"killed", "released", "releasing"}, result.Outcome) {
		return errors.New("C3 doesn't expect that")
	}
	if err := errors.Join(l.expect(1, "The turn was stopped."), l.waitFor("the agent's process is gone", func() bool {
		return !slices.ContainsFunc(agents, func(agent hostid.Process) bool { return isRunning(agent.PID) })
	})); err != nil {
		return err
	}
	l.bot.Says(1, "Reply with exactly: ALIVE")
	return l.expect(1, "ALIVE")
}

func (l *lab) checkCompact() error {
	l.bot.Says(1, "/compact")
	return l.expect(1, "Compacted.")
}

func (l *lab) checkCommands() error {
	l.bot.Says(1, "/commands compact")
	return errors.Join(l.expect(1, "⌨️ <b>Commands</b>"), l.taps("/compact"), l.taps("▶️ Run"), l.expect(1, "▶️ <code>/compact</code>"), l.sees("✅ Sent: <code>/compact</code>"), l.expect(1, "Compacted."))
}

func (l *lab) checkSteps() error {
	l.bot.Says(1, "Run exactly `echo HERON; sleep 20; echo STORK; exit 3` with the Bash tool, once, in the foreground. Then reply with exactly LOOKED.")
	if err := l.waitFor("the command runs", func() bool {
		return slices.ContainsFunc(slices.Collect(maps.Values(l.view(1).items)), func(item t3.TurnItem) bool { return item.Type == "command_execution" && item.Status == "running" })
	}); err != nil {
		return err
	}
	time.Sleep(8 * time.Second) // T3 tells what came out so far every few seconds
	l.bot.Says(1, "/t3")
	return errors.Join(l.taps("Look closer"), l.taps("🖥"), l.sees("<b>Command</b> · running for ", "sleep 20", "HERON</code>"), l.sees("LOOKED"),
		l.taps("‹ Back"), l.taps("🖥"), l.sees("<b>Command</b> · failed after 2", "STORK</code>"), l.taps("Close"), l.sees("🔍 Closed."), l.catchUp())
}

func (l *lab) checkChanges() error {
	repo := l.path("work", "finch")
	if err := os.MkdirAll(repo, 0o700); err != nil {
		return err
	}
	for _, args := range [][]string{{"init"}, {"commit", "--allow-empty", "--no-verify", "--no-gpg-sign", "-m", "init"}} {
		cmd := exec.CommandContext(l.ctx, "git", append([]string{"-c", "user.name=check", "-c", "user.email=check@example.invalid", "-c", "core.hooksPath=" + os.DevNull, "-c", "commit.gpgsign=false"}, args...)...)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("git %s: %w: %s", args[0], err, out)
		}
	}
	l.bot.Says(1, "Write a file named finch/changed.txt containing one line FINCH in your working folder. Then reply with exactly CHANGED.")
	for _, step := range []func() error{
		func() error { return l.expect(1, "CHANGED") }, func() error { return l.waitFor("the turn ends", func() bool { return l.atWork(1) == "" }) },
		func() error { l.bot.Says(1, "/t3"); return l.expect(1, "Connect this chat to T3 Code.") }, // an older card has the button too
		func() error { return l.taps("What changed") }, func() error { return l.sees("<b>What the agent changed</b>") },
		func() error { return l.taps("finch/changed.txt") }, func() error { return l.sees("<b>Changed</b>", "finch/changed.txt", "+FINCH</code>") },
		func() error { return l.taps("‹ Back") }, func() error { return l.taps("Close") }, func() error { return l.sees("🔍 Closed.") }, l.catchUp,
	} {
		if err := step(); err != nil {
			return err
		}
	}
	return nil
}

func (l *lab) checkEffort() error {
	before := l.view(1).thread.ModelSelection
	l.bot.Says(1, "/effort low")
	if err := errors.Join(l.expect(1, "The effort is now Low."), l.waitFor("T3 has the level, and the same model", func() bool {
		now := l.view(1).thread.ModelSelection
		return now.InstanceID == before.InstanceID && now.Model == before.Model && slices.Contains(now.Options, t3.Option{ID: "effort", Value: "low"})
	})); err != nil {
		return err
	}
	l.bot.Says(1, "/effort huge")
	if err := l.expect(1, "This model has no effort of that name. Which effort for this thread? Now: Low"); err != nil {
		return err
	}
	return errors.Join(l.bot.Taps(1, "Medium"), l.expect(1, "The effort is now Medium."))
}

func (l *lab) checkModels() error {
	l.bot.Says(1, "/model")
	if err := l.expect(1, "Which model for this thread?"); err != nil {
		return err
	}
	if err := l.bot.Taps(1, "Haiku"); err != nil {
		return err
	}
	if err := l.expect(1, "This thread now uses"); err != nil || l.codex == "" {
		return err
	}
	l.bot.Says(3, "/model") // from Codex to Claude
	for _, step := range [][2]string{{"Which model for this thread?", otherAgent}, {"Which agent should go on", "Claude"}, {"Which model of Claude", "Haiku"}} {
		if err := errors.Join(l.expect(3, step[0]), l.bot.Taps(3, step[1])); err != nil {
			return err
		}
	}
	if err := l.expect(3, "This thread now uses"); err != nil {
		return err
	}
	l.bot.Says(3, "With C3's reply tool, send exactly: SWITCHED")
	return errors.Join(l.expect(3, "SWITCHED"), l.checkCall(3, "mcp__c3_t3__reply toolu_", true))
}

func (l *lab) checkModelDuringTurn() error {
	if l.codex == "" {
		return nil
	}
	var config struct{ Providers []provider }
	if err := l.client.Call(l.ctx, "server.getConfig", map[string]any{}, &config); err != nil {
		return err
	}
	var codex provider
	for _, p := range config.Providers {
		if p.InstanceID == "codex" {
			codex = p
			break
		}
	}
	names, _ := codex.models()
	if !codex.isReady() || len(names) == 0 {
		return fmt.Errorf("Codex isn't ready in T3 (%+v)", codex)
	}
	agent := cmp.Or(codex.DisplayName, codex.Driver, codex.InstanceID)
	model := names[0].(string)

	if err := l.startSleep(1, 15, "DURING"); err != nil {
		return err
	}
	l.bot.Says(1, "/model")
	for _, step := range [][2]string{{"Which model for this thread?", otherAgent}, {"Which agent should go on", agent}, {"Which model of " + agent, model}} {
		if err := errors.Join(l.expect(1, step[0]), l.bot.Taps(1, step[1])); err != nil {
			return err
		}
	}
	if err := l.expect(1, model+" ("+agent+") takes over when this turn ends."); err != nil {
		return err
	}
	if err := l.expectInAnyOrder(1, "DURING", "This thread now uses"); err != nil {
		return err
	}
	if err := l.waitFor("T3 has Codex on topic 1", func() bool {
		return l.view(1).thread.ModelSelection.InstanceID == "codex" && l.atWork(1) == ""
	}); err != nil {
		return err
	}
	l.bot.Says(1, "/model")
	for _, step := range [][2]string{{"Which model for this thread?", otherAgent}, {"Which agent should go on", "Claude"}, {"Which model of Claude", "Haiku"}} {
		if err := errors.Join(l.expect(1, step[0]), l.bot.Taps(1, step[1])); err != nil {
			return err
		}
	}
	if err := l.expect(1, "This thread now uses"); err != nil {
		return err
	}
	return l.waitFor("T3 has Claude on topic 1", func() bool {
		return l.view(1).thread.ModelSelection.InstanceID == "claudeAgent"
	})
}

func (l *lab) checkBackground() error {
	l.bot.Says(1, "Run `sleep 15; echo over` with the Bash tool as a background command (run_in_background), don't wait for it, and reply with exactly: STARTED. Once you hear that it ended, reply with exactly: ENDED")
	if err := errors.Join(l.expect(1, "STARTED"), l.expect(1, "ENDED"), l.waitFor("the turn ends", func() bool { return l.atWork(1) == "" })); err != nil {
		return err
	}
	// T3 doesn't count a subagent among what is pending, so nothing else may be.
	l.bot.Says(1, "With the Agent tool, start one subagent in the background (run_in_background) whose whole task is to run `sleep 15` with Bash, in the foreground, and to reply DONE. Start nothing else in the background, don't wait for it, and reply with exactly: SENT. Once you hear that it ended, reply with exactly: RETURNED")
	return errors.Join(l.expect(1, "SENT"), l.expect(1, "RETURNED"))
}

func (l *lab) checkArchived() error {
	if err := l.dispatch(2, "thread.archive", nil); err != nil {
		return err
	}
	if err := l.waitFor("the thread is archived", func() bool { return l.view(2).thread.ArchivedAt != "" }); err != nil {
		return err
	}
	l.bot.Says(2, "Reply with exactly: BACK")
	if err := l.expect(2, "This T3 thread is archived."); err != nil {
		return err
	}
	return errors.Join(l.dispatch(2, "thread.unarchive", nil), l.expect(2, "BACK"))
}

func (l *lab) checkAdapterRestart() error {
	if err := l.startSleep(1, 10, "AWAKE"); err != nil {
		return err
	}
	pid, err := l.adapterPID()
	if err != nil {
		return err
	}
	if process, err := os.FindProcess(pid); err != nil || process.Kill() != nil {
		return errors.New("the adapter couldn't be killed")
	}
	l.bot.Says(2, "Reply with exactly: WAITED")
	return errors.Join(l.expect(1, "AWAKE"), l.expect(2, "WAITED"))
}

func (l *lab) checkBrokerRestart() error {
	if err := l.startSleep(1, 5, "MISSED"); err != nil {
		return err
	}
	pid, err := l.adapterPID()
	if err != nil {
		return err
	}
	if err := l.broker.stop(); err != nil {
		return err
	}
	if isRunning(pid) {
		return errors.New("the adapter goes on without a broker")
	}
	l.bot.Says(2, "Reply with exactly: KEPT")
	if err := l.waitFor("the turn ends", func() bool { return l.atWork(1) == "" }); err != nil {
		return err
	}
	if err := errors.Join(l.startBroker(), l.expect(1, ""), l.expect(2, "KEPT")); err != nil {
		return err
	}
	texts := l.bot.Texts(1) // the agent found C3's tool gone, and may say so in the answer that it wrote instead
	if last := texts[len(texts)-1]; !strings.Contains(last, "MISSED") {
		return fmt.Errorf("the topic got %q", last)
	}
	return nil
}

func isRunning(pid int) bool {
	process, err := os.FindProcess(pid)
	return err == nil && process.Signal(syscall.Signal(0)) == nil
}

// adapterPID asks C3 for the process that its broker keeps running.
func (l *lab) adapterPID() (pid int, err error) {
	err = l.waitFor("the adapter runs", func() bool {
		status, _ := l.c3("t3", "status")
		_, after, _ := strings.Cut(status, "Adapter: running, pid ")
		_, err := fmt.Sscan(after, &pid)
		return err == nil
	})
	return pid, err
}

func (l *lab) checkT3Restart() error {
	if err := l.startSleep(1, 10, "RESUMED"); err != nil {
		return err
	}
	if err := l.t3.stop(); err != nil {
		return err
	}
	l.bot.Says(2, "Reply with exactly: LATER")
	time.Sleep(2 * time.Second) // so that the adapter tries without a T3
	return errors.Join(l.startT3(), l.expect(1, "RESUMED"), l.expect(2, "LATER"))
}

func (l *lab) checkDeleted() error {
	return errors.Join(l.dispatch(2, "thread.delete", nil), l.expect(2, "This T3 thread was deleted."))
}

func (l *lab) checkOff() error {
	if !l.bot.HasCommand("status") || !l.bot.HasCommand("t3") {
		return errors.New("the bot's menu lacks C3's commands")
	}
	pid, err := l.adapterPID()
	if err != nil {
		return err
	}
	if output, err := l.c3("t3", "off"); err != nil {
		return fmt.Errorf("%w: %s", err, output)
	}
	settings, err := os.ReadFile(l.path("t3", "userdata", "settings.json"))
	if err != nil {
		return err
	}
	if strings.Contains(string(settings), t3.ToolServer) || isRunning(pid) {
		return errors.New("something of C3 is left")
	}
	return nil
}

// startSleep has the agent of a topic run a command that takes a while, and waits until it does.
func (l *lab) startSleep(topic int64, seconds int, word string) error {
	command := fmt.Sprintf("sleep %d; echo %s", seconds, word)
	l.bot.Says(topic, "Run `"+command+"` with the Bash tool, in the foreground, and when it ended reply with exactly: "+word)
	return l.waitForCommand(topic)
}

func (l *lab) waitForCommand(topic int64) error {
	return l.waitFor("the command runs", func() bool {
		run := l.atWork(topic)
		for _, item := range l.view(topic).items {
			if item.RunID == run && item.Type == "command_execution" && item.Status == "running" {
				return true
			}
		}
		return false
	})
}

// expect waits for the next message in a topic and compares how it begins.
func (l *lab) expect(topic int64, text string) error {
	l.expected[topic] = append(l.expected[topic], text)
	count := len(l.expected[topic])
	if err := l.waitFor("the topic gets "+text, func() bool { return len(l.bot.Texts(topic)) >= count }); err != nil {
		return err
	}
	if got := l.bot.Texts(topic)[count-1]; !strings.HasPrefix(got, text) {
		return fmt.Errorf("topic %d got %q, not %q", topic, got, text)
	}
	return nil
}

// expectInAnyOrder waits for the next len(wants) messages in a topic and checks that they match wants by prefix in any order.
func (l *lab) expectInAnyOrder(topic int64, wants ...string) error {
	before := len(l.expected[topic])
	l.expected[topic] = append(l.expected[topic], wants...)
	count := len(l.expected[topic])
	if err := l.waitFor(fmt.Sprintf("topic %d gets %q", topic, wants), func() bool { return len(l.bot.Texts(topic)) >= count }); err != nil {
		return err
	}
	got := l.bot.Texts(topic)[before:count]
	remaining := slices.Clone(got)
	for _, want := range wants {
		at := slices.IndexFunc(remaining, func(text string) bool { return strings.HasPrefix(text, want) })
		if at < 0 {
			return fmt.Errorf("topic %d got %q, not %q", topic, got, wants)
		}
		remaining = slices.Delete(remaining, at, at+1)
	}
	return nil
}

// checkTopics fails if a topic got more than what was expected.
func (l *lab) checkTopics() error {
	time.Sleep(2 * time.Second)
	if started, err := os.ReadFile(l.path("direct")); err == nil {
		return fmt.Errorf("T3 let an agent start its own C3: %s", started)
	}
	for _, topic := range []int64{1, 2, 3, 4, 5, 6, 7, standin.PrivateTopic, standin.PrivateTopic + 1} {
		if texts := l.bot.Texts(topic); len(texts) != len(l.expected[topic]) {
			return fmt.Errorf("topic %d got %q", topic, texts)
		}
	}
	return nil
}

// states is what the adapter has on disk.
func (l *lab) states() *store {
	states, err := openStore(l.path("state", "c3", "t3"))
	if err != nil { // never: the file is replaced in one step
		panic(err)
	}
	return states
}

func (l *lab) waitFor(what string, holds func() bool) error {
	for end := time.Now().Add(stepLimit); !holds(); time.Sleep(100 * time.Millisecond) {
		if l.ctx.Err() != nil {
			return l.ctx.Err()
		}
		if time.Now().After(end) {
			return fmt.Errorf("never happened: %s", what)
		}
	}
	return nil
}

// view returns a copy of what T3 tells about a topic's thread.
func (l *lab) view(topic int64) view {
	l.mu.Lock()
	defer l.mu.Unlock()
	copied := newView()
	v := l.views[l.threads[topic-1]]
	copied.thread = v.thread
	for _, run := range v.runs {
		copied.put(&run)
	}
	for _, item := range v.items {
		copied.put(&item)
	}
	for _, agent := range v.agents {
		copied.put(&agent)
	}
	return copied
}

func (l *lab) runs(topic int64) int { return len(l.view(topic).runs) }

func (l *lab) atWork(topic int64) string {
	for id, run := range l.view(topic).runs {
		if !slices.Contains([]string{"completed", "interrupted", "failed", "cancelled", "rolled_back"}, run.Status) {
			return id
		}
	}
	return ""
}

func (l *lab) dispatch(topic int64, kind string, fields map[string]any) error {
	command := map[string]any{"type": kind, "commandId": fmt.Sprint("check:", time.Now().UnixNano()), "threadId": l.threads[topic-1]}
	if kind == "message.dispatch" {
		command["createdBy"], command["creationSource"] = "user", "web"
	}
	for name, value := range fields {
		command[name] = value
	}
	return l.client.Call(l.ctx, "orchestration.dispatchCommand", command, nil)
}

func (l *lab) setUp() error {
	t3Folder := l.path("t3")
	for _, folder := range []string{l.path("work"), l.path("other"), l.path("codex"), l.path("bin"), filepath.Join(t3Folder, "userdata"), l.path("home"), l.path("config", "c3"), l.path("run")} {
		if err := os.MkdirAll(folder, 0o700); err != nil {
			return err
		}
	}
	if err := l.setUpCommands(); err != nil {
		return err
	}
	// C3 has a home of its own here, but T3's Claude keeps its records in the real one.
	if err := errors.Join(os.Mkdir(l.path("home", ".claude"), 0o700), os.Symlink(filepath.Join(os.Getenv("HOME"), ".claude", "projects"), l.path("home", ".claude", "projects"))); err != nil {
		return err
	}
	for _, address := range []*string{&l.address, &l.boards} {
		listener, err := net.Listen("tcp", "127.0.0.1:0") // for a port that is free
		if err != nil {
			return err
		}
		*address = listener.Addr().String()
		_ = listener.Close()
	}
	l.address = "http://" + l.address

	// Claude has none of the user's plugins and hooks, but C3's own if there is a folder for it.
	arguments := "--setting-sources project,local"
	if l.plugin != "" {
		arguments += " --plugin-dir " + l.plugin
	}
	providers := map[string]any{"claudeAgent": map[string]any{"driver": "claudeAgent", "enabled": true, "config": map[string]string{"launchArgs": arguments}}}
	for _, other := range []string{"codex", "cursor", "grok", "antigravity", "opencode", "kiro", "pi"} {
		providers[other] = map[string]any{"driver": other, "enabled": false}
	}
	if l.codex != "" {
		providers["codex"] = map[string]any{"driver": "codex", "enabled": true, "config": map[string]string{"binaryPath": l.codex, "homePath": l.path("codex")}}
		if err := l.setUpCodex(); err != nil {
			return err
		}
	}
	if err := writeJSON(filepath.Join(t3Folder, "userdata", "settings.json"), map[string]any{"providerInstances": providers}); err != nil {
		return err
	}
	if err := l.startT3(); err != nil {
		return err
	}
	if output, err := l.c3("t3", "on"); err != nil {
		return fmt.Errorf("%w: %s", err, output)
	}
	if err := os.Setenv("XDG_STATE_HOME", l.path("state")); err != nil {
		return err
	}
	setup, err := t3.LoadSetup()
	if err != nil {
		return err
	}
	keys, err := setup.Keys()
	if err != nil {
		return err
	}
	l.client = t3.NewClient(keys, func(error) {})
	go func() { _ = l.client.Run(l.ctx) }()
	go l.client.FollowShell(l.ctx)
	if err := l.makeThreads(l.path("work")); err != nil {
		return err
	}

	if l.bot, err = standin.Start(l.ctx, l.path("bot.log"), checkChat, checkOwner); err != nil {
		return err
	}
	topics := []any{}
	for i := 1; i <= 7; i++ {
		topics = append(topics, map[string]any{"chat_id": checkChat, "topic_id": i, "name": fmt.Sprint("topic", i), "group": "lab"})
	}
	config := map[string]any{
		"schema_version": 1,
		"channels": map[string]any{"telegram": map[string]any{"bot_token": "1000:check", "api_base_url": l.bot.Address, "default_group": "lab",
			"groups": map[string]any{"lab": map[string]any{"chat_id": checkChat, "title": "lab"}, "private": map[string]any{"chat_id": checkOwner}}, "dm_chat_id": checkOwner, "master_user_id": checkOwner, "topics": topics},
			"web": map[string]any{"listen": l.boards, "front": map[string]string{"origin": "https://" + boardsHost, "from": "127.0.0.1", "identity_header": boardsHeader, "operator": boardsReader}}},
		"mappings":  map[string]any{l.path("other"): map[string]any{"channel": "telegram", "chat_id": checkChat, "topic_id": 4, "name": "topic4", "group": "lab", "last_attached_at": time.Now()}},
		"plugins":   map[string]any{"stt": map[string]bool{"enabled": false}},
		"allowlist": map[string]any{"users": []int{checkOwner}, "groups": []int{checkChat}},
	}
	if err := errors.Join(writeJSON(l.path("config", "c3", "mappings.json"), config), l.startBroker()); err != nil {
		return err
	}
	return l.waitFor("the adapter is ready", func() bool { _, err := os.Stat(l.path("run", "c3", "t3.sock")); return err == nil })
}

// setUpCommands gives the lab its own PATH, with this C3 first. The adapters that agents have without T3
// only leave a sign that they were started.
func (l *lab) setUpCommands() error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	for name, command := range map[string]string{"t3": l.t3Command, "c3-broker": l.brokerCommand, "c3-t3-adapter": self} {
		if command, err = exec.LookPath(command); err == nil {
			command, err = filepath.Abs(command)
		}
		if err == nil {
			err = os.Symlink(command, l.path("bin", name))
		}
		if err != nil {
			return err
		}
	}
	for _, name := range []string{"c3-claude-adapter", "c3-codex-adapter"} {
		if err := os.WriteFile(l.path("bin", name), []byte("#!/bin/sh\necho $0 >> "+l.path("direct")+"\n"), 0o700); err != nil {
			return err
		}
	}
	return nil
}

// makeThreads starts two threads in one folder and follows them.
func (l *lab) makeThreads(work string) error {
	project := map[string]any{"type": "project.create", "commandId": "check:project", "projectId": "check-project", "title": "check", "workspaceRoot": work}
	var err error
	if waited := l.waitFor("a connection to T3", func() bool {
		err = l.client.Call(l.ctx, "projects.mutate", project, nil)
		return !errors.Is(err, t3.ErrDown)
	}); waited != nil || err != nil {
		return cmp.Or(err, waited)
	}
	for i := range 3 {
		model := map[string]string{"instanceId": "claudeAgent", "model": checkModel}
		if i == 2 {
			model = map[string]string{"instanceId": "codex", "model": "stand-in"}
			if l.codex == "" {
				break
			}
		}
		if err := l.makeThread(int64(i+1), model, "auto"); err != nil {
			return err
		}
	}
	return nil
}

func (l *lab) makeThread(topic int64, model map[string]string, mode string) error {
	var made struct{ ThreadID string }
	if err := l.client.Call(l.ctx, "orchestration.launchThread", map[string]any{"commandId": fmt.Sprint("check:thread:", topic), "creationSource": "web", "projectId": "check-project",
		"title": fmt.Sprint("check ", topic), "modelSelection": model, "runtimeMode": mode, "interactionMode": "default",
		"workspaceStrategy": map[string]string{"type": "root"}}, &made); err != nil {
		return err
	}
	v := newView()
	l.mu.Lock()
	l.threads[topic-1], l.views[made.ThreadID] = made.ThreadID, &v
	l.mu.Unlock()
	go l.follow(made.ThreadID)
	return nil
}

func (l *lab) follow(thread string) {
	after := int64(0)
	for l.ctx.Err() == nil {
		_ = l.client.Follow(l.ctx, thread, after, func(update t3.Update) error {
			l.mu.Lock()
			defer l.mu.Unlock()
			after = max(after, update.Sequence)
			for _, event := range update.Events {
				l.views[thread].put(event.Record)
				if item, isItem := event.Record.(*t3.TurnItem); isItem && item.Status == "running" && strings.Contains(item.ToolName, t3.ToolServer) {
					l.calls[thread] = item.ToolName + " " + item.NativeItemRef.NativeID
				}
			}
			return nil
		})
		time.Sleep(200 * time.Millisecond)
	}
}

func (l *lab) path(parts ...string) string {
	return filepath.Join(append([]string{l.folder}, parts...)...)
}

func writeJSON(path string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o600)
}

func (l *lab) startT3() (err error) {
	// T3 gets the real home, where Claude's login is, but nothing else of this environment.
	port := l.address[strings.LastIndex(l.address, ":")+1:]
	l.t3, err = l.start("t3", os.Getenv("HOME"), "t3", "serve", "--host", "127.0.0.1", "--port", port, "--no-browser", "--base-dir", l.path("t3"))
	if err != nil {
		return err
	}
	return l.waitFor("T3 answers", func() bool {
		answer, err := http.Get(l.address + "/.well-known/t3/environment")
		if err != nil {
			return false
		}
		_ = answer.Body.Close()
		_, err = os.Stat(l.path("t3", "userdata", "server-runtime.json")) // C3 finds T3 by it
		return answer.StatusCode == http.StatusOK && err == nil
	})
}

func (l *lab) startBroker() (err error) {
	l.broker, err = l.start("broker", l.path("home"), "c3-broker")
	if err != nil {
		return err
	}
	return l.waitFor("the broker listens", func() bool {
		conn, err := net.Dial("unix", l.path("run", "c3.sock"))
		if err != nil {
			return false
		}
		return conn.Close() == nil
	})
}

// c3 runs one of C3's commands for the owner.
func (l *lab) c3(arguments ...string) (string, error) {
	output, err := l.command(l.path("home"), "c3-broker", arguments...).CombinedOutput()
	return string(output), err
}

func (l *lab) command(home, name string, arguments ...string) *exec.Cmd {
	command := exec.Command(l.path("bin", name), arguments...)
	command.Dir = l.path("work")
	command.Env = []string{"HOME=" + home, "USER=" + os.Getenv("USER"), "PATH=" + l.path("bin") + ":" + os.Getenv("PATH"), "SHELL=/bin/sh", "LANG=C.UTF-8", "TERM=dumb", "T3CODE_HOME=" + l.path("t3"),
		"XDG_CONFIG_HOME=" + l.path("config"), "XDG_STATE_HOME=" + l.path("state"), "XDG_DATA_HOME=" + l.path("data"), "XDG_CACHE_HOME=" + l.path("cache"), "XDG_RUNTIME_DIR=" + l.path("run")}
	return command
}

// program is one that check started.
type program struct {
	command *exec.Cmd
	ended   chan struct{}
}

func (l *lab) start(name, home, path string, arguments ...string) (*program, error) {
	log, err := os.OpenFile(l.path(name+".log"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	defer log.Close()
	command := l.command(home, path, arguments...)
	command.Stdout, command.Stderr = log, log
	if err := command.Start(); err != nil {
		return nil, err
	}
	p := &program{command, make(chan struct{})}
	go func() { _ = command.Wait(); close(p.ended) }()
	return p, nil
}

func (p *program) stop() error {
	if p == nil {
		return nil
	}
	_ = p.command.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.ended:
		return nil
	case <-time.After(30 * time.Second):
		_ = p.command.Process.Kill()
		return fmt.Errorf("%s had to be killed", p.command.Path)
	}
}
