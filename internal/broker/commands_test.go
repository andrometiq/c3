package broker

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/t3"
)

// commandsTest is a topic whose thread has an agent with these commands. The status can change under way.
type commandsTest struct {
	*sessionTest
	status ipc.AgentStatus
}

func withCommands(t *testing.T, more ...ipc.AgentCommand) *commandsTest {
	t.Helper()
	x := &commandsTest{newSessionTest(t), ipc.AgentStatus{Title: "Fix the *login*", Agent: "Claude Code", Instance: "claude", State: "idle"}}
	x.Routes.Claim(t3TestTopic, &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 71, Thread: "thread:1"})
	list := append([]ipc.AgentCommand{{Name: "/goal", Description: "Set a goal"}, {Name: "/shop:review", Description: "Review\n`it` *now*", Hint: "[low|high] <branch>", Waits: true},
		{Name: "/shop:preview"}, {Name: "$draw"}, {Name: "/Model"}, {Name: "/status"}, {Name: "/bad name"}, {Name: ""}}, more...)
	x.answer = func(req ipc.T3Request) ipc.T3Answer {
		status := x.status
		if req.Action == ipc.T3Commands {
			return ipc.T3Answer{Status: &status, Commands: list, Own: []string{"stop", "model"}}
		}
		return ipc.T3Answer{Status: &status}
	}
	return x
}

func (x *commandsTest) sends(t *testing.T, text string) c3types.ReplyArgs {
	t.Helper()
	return saysT3(t, x.Broker, x.ch, text)
}

// typed are the lines that wait for the agent, with the numbers of their messages.
func (x *commandsTest) typed(t *testing.T) (lines string) {
	t.Helper()
	for _, row := range queuedRows(t, x.Broker, t3TestTopic) {
		lines += fmt.Sprintf("%d %s by %d|", row.MessageID, row.Text, row.Sender.UserID)
	}
	return lines
}

func TestCommandsListsWhatTheAgentTakes(t *testing.T) {
	x := withCommands(t)
	card := x.sends(t, "/commands@bot")
	const start = "⌨️ **Commands** · “Fix the ∗login∗”\nC3's own: `/stop` `/model` `/sleep` `/wake` `/status` `/watch` `/queue` `/drain` `/t3` `/commands`\n" +
		"> Claude Code's 4: `$draw` `/goal` `/shop:preview` `/shop:review`||\nType `/commands rev` to find one, or tap a group. Left out, as C3 can't read the name: 2."
	if card.Text != start || card.Markup != c3types.MarkupMarkdown || t3Labels(card.Buttons) != "Claude Code · 2 =cmds0|shop · 2 =cmds1" {
		t.Errorf("the card says %q with %s", card.Text, t3Labels(card.Buttons))
	}
	text, buttons := x.turns(t, card, "cmds1")
	if !strings.HasSuffix(text, "”\nshop · 2") || buttons != "/shop:preview =cmd-2|/shop:review =cmd-3|‹ All commands =cmds" {
		t.Errorf("the group: %q with %s", text, buttons)
	}
	text, buttons = x.turns(t, card, "cmd-3")
	if want := "⌨️ `/shop:review`\n│ Review 'it' ∗now∗\n│ `[low¦high] ‹branch›`\nWith words: tap `/shop:review ` to copy it, paste, add them, send."; text != want || buttons != "▶️ Run =run-3|‹ Back =cmds1" {
		t.Errorf("the command: %q with %s", text, buttons)
	}
	if text, _ = x.turns(t, card, "cmds"); text != start {
		t.Errorf("back at the start: %q", text)
	}
	for _, choice := range []string{"cmds2", "cmds-1", "cmd-4", "cmd--1", "run-9", "wake-", "cmdsx"} { // the card never offered these
		x.tap(card, choice)
	}
	if edits := len(x.ch.editCallsSnapshot()); edits != 3 {
		t.Errorf("%d edits", edits)
	}
}

func TestCommandsFindsAPartOfAName(t *testing.T) {
	var many []ipc.AgentCommand
	for i := range 25 {
		many = append(many, ipc.AgentCommand{Name: fmt.Sprintf("/plan-%s-%02d", strings.Repeat("x", 90), i)})
	}
	x := withCommands(t, many...)
	if card := x.sends(t, "/commands /REV"); !strings.HasSuffix(card.Text, "”\nWith “rev” in the name · 2") || t3Labels(card.Buttons) != "/shop:preview =cmd-27|/shop:review =cmd-28|‹ All commands =cmds" {
		t.Errorf("found %q with %s", card.Text, t3Labels(card.Buttons))
	}
	card := x.sends(t, "/commands plan")
	if !strings.HasSuffix(card.Text, "· 25\n5 more: send `/commands` with more of the name.") || len(card.Buttons) != commandsShown+1 {
		t.Errorf("found %q with %d buttons", card.Text, len(card.Buttons))
	}
	for _, row := range card.Buttons {
		if len(row[0].Data) > 64 {
			t.Errorf("%d bytes: %s", len(row[0].Data), row[0].Data)
		}
	}
	if card := x.sends(t, "/commands no*thing"); !strings.HasSuffix(card.Text, "With “no∗thing” in the name · 0") || t3Labels(card.Buttons) != "‹ All commands =cmds" {
		t.Errorf("found %q", card.Text)
	}
}

func TestRunGivesTheAgentTheLine(t *testing.T) {
	x := withCommands(t)
	card := x.sends(t, "/commands goal")
	x.turns(t, card, "cmd-1")
	x.ch.mu.Lock()
	x.ch.replyReturnID = 950
	x.ch.mu.Unlock()
	x.tap(card, "run-1")
	x.waitForCard(t, "✅ Sent: `/goal`")
	waitUntil(t, "the line", func() bool { return x.typed(t) != "" })
	if got, want := x.typed(t), fmt.Sprintf("950 /goal by %d|", guestTestOwner); got != want {
		t.Errorf("the agent gets %q, want %q", got, want)
	}
	if !slices.ContainsFunc(x.ch.sendRepliesSnapshot(), func(sent c3types.ReplyArgs) bool {
		return sent.Text == "▶️ `/goal`" && sent.ChatID == guestTestGroup && sent.TopicID != nil
	}) {
		t.Errorf("the chat shows %+v", x.ch.sendRepliesSnapshot())
	}
	if x.lastButtons() != "" {
		t.Errorf("the card keeps %s", x.lastButtons())
	}
	if alert := x.tap(card, "run-1"); alert != t3AnswerGone {
		t.Errorf("a second tap: %q", alert)
	}
}

func TestACommandTellsWhatRunWouldMeet(t *testing.T) {
	for name, test := range map[string]struct {
		change        func(*commandsTest)
		choice        string
		line, buttons string
	}{
		"at work":            {func(x *commandsTest) { x.status.State = "working" }, "3", "It runs after this turn, and what you write until then waits behind it.", "▶️ Run after this turn =run-3|‹ Back =cmds"},
		"at work, no turn":   {func(x *commandsTest) { x.status.State = "working" }, "0", "add them, send.", "▶️ Run =run-0|‹ Back =cmds"},
		"a question is open": {func(x *commandsTest) { x.status.NeedsUser = true }, "3", "The agent waits for you: answer its card first.", "‹ Back =cmds"},
		"another agent":      {func(x *commandsTest) { x.status.Instance = "codex" }, "3", "The chat has another thread or agent now. Send `/commands` again.", "‹ Back =cmds"},
		"another thread": {func(x *commandsTest) {
			x.Routes.Release(t3TestTopic, 71)
			x.Routes.Claim(t3TestTopic, &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 72, Thread: "thread:2"})
		}, "3", "The chat has another thread or agent now. Send `/commands` again.", "‹ Back =cmds"},
	} {
		t.Run(name, func(t *testing.T) {
			x := withCommands(t)
			card := x.sends(t, "/commands")
			test.change(x)
			for _, choice := range []string{"cmd-", "run-"} { // it can change between the card and the tap
				if choice == "run-" && strings.Contains(test.buttons, "Run") {
					continue
				}
				if text, buttons := x.turns(t, card, choice+test.choice); !strings.HasSuffix(text, test.line) || buttons != test.buttons {
					t.Errorf("%s: %q with %s", choice, text, buttons)
				}
			}
			if got := x.typed(t); got != "" {
				t.Errorf("the agent gets %q", got)
			}
		})
	}
}

func TestACommandWakesTheThreadFirst(t *testing.T) {
	x := withCommands(t)
	card := x.sends(t, "/commands")
	holder, _ := x.Routes.Holder(t3TestTopic)
	if _, err := x.putToSleep(holder); err != nil {
		t.Fatal(err)
	}
	if text, buttons := x.turns(t, card, "run-1"); !strings.HasSuffix(text, "😴 The thread sleeps. Wake it first.") || buttons != "☀️ Wake =wake-1|‹ Back =cmds" {
		t.Errorf("asleep: %q with %s", text, buttons)
	}
	if text, buttons := x.turns(t, card, "wake-1"); strings.Contains(text, "sleeps") || buttons != "▶️ Run =run-1|‹ Back =cmds" {
		t.Errorf("awake: %q with %s", text, buttons)
	}
}

func TestOnlyOperatorsHaveCommands(t *testing.T) {
	x := withCommands(t)
	x.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
	in := messageFrom(guestTestGroup, guestTestMember, 1, "/commands")
	in.TopicID = topicPointer(t3TestTopic)
	if reply, isHandled := NewBrokerHost(x.Broker, "telegram").HandleCommand(in); !isHandled || reply != "" {
		t.Errorf("a guest gets (%q, %v)", reply, isHandled)
	}
	x.asksNothing(t)
	card := x.sends(t, "/commands")
	if card.ChatID != guestTestOwner || card.TopicID != nil || !strings.HasPrefix(card.Text, "Session in guest group ") {
		t.Fatalf("the card is in %d: %s", card.ChatID, card.Text)
	}
	if text, _ := x.turns(t, card, "cmd-1"); !strings.Contains(text, "\nThis line and the answer go to guest group ") {
		t.Errorf("the owner reads %q", text)
	}
	tapT3(x.Broker, card, "run-1", guestTestMember, 900)
	if answers := x.taps.answersSnapshot(); answers[len(answers)-1].Text != t3AnswerNotOperator || x.typed(t) != "" {
		t.Errorf("a guest's tap: %q, and the agent gets %q", answers[len(answers)-1].Text, x.typed(t))
	}
}

func TestCommandsNeedsAThread(t *testing.T) {
	x := newSessionTest(t)
	if said := saysT3(t, x.Broker, x.ch, "/commands").Text; !strings.HasSuffix(said, "this chat has no thread. Send /t3 to connect one.") {
		t.Errorf("without a thread: %q", said)
	}
	x.asksNothing(t)
}

func TestT3HasAButtonToTheCommands(t *testing.T) {
	x := withCommands(t)
	card := sendT3(t, x.Broker, x.ch)
	before := len(x.ch.sendRepliesSnapshot())
	x.tap(card, t3ViewCommands)
	waitUntil(t, "the commands", func() bool {
		sent := x.ch.sendRepliesSnapshot()
		return len(sent) > before && strings.HasPrefix(sent[len(sent)-1].Text, "⌨️ **Commands**")
	})
}

// lately has the test change something while T3 is asked for the status.
func (x *commandsTest) lately(change func()) {
	then := x.answer
	x.answer = func(req ipc.T3Request) ipc.T3Answer {
		if req.Action == ipc.T3Status {
			change()
		}
		return then(req)
	}
}

func (x *commandsTest) isTakenBy(thread string) {
	x.Routes.Release(t3TestTopic, 71)
	x.Routes.Claim(t3TestTopic, &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 72, Thread: thread, Conn: struct{}{}})
}

// lines are those that Run wrote into the chat.
func (x *commandsTest) lines() (count int) {
	for _, sent := range x.ch.sendRepliesSnapshot() {
		if strings.HasPrefix(sent.Text, "▶️") {
			count++
		}
	}
	return count
}

func TestRunGoesOnlyToTheThreadOfTheCard(t *testing.T) {
	x := withCommands(t)
	card := x.sends(t, "/commands")
	x.lately(sync.OnceFunc(func() { x.isTakenBy("") })) // a session that is no thread, as T3 answers
	if text, _ := x.turns(t, card, "run-1"); !strings.HasSuffix(text, "The chat has another thread or agent now. Send `/commands` again.") {
		t.Errorf("the card says %q", text)
	}
	if x.typed(t) != "" || x.lines() != 0 {
		t.Errorf("the other session gets %q", x.typed(t))
	}
}

func TestALateWakeLeavesAnotherThreadAsleep(t *testing.T) {
	x := withCommands(t)
	card := x.sends(t, "/commands")
	x.isTakenBy("thread:2")
	other, _ := x.Routes.Holder(t3TestTopic)
	if _, err := x.putToSleep(other); err != nil {
		t.Fatal(err)
	}
	if text, _ := x.turns(t, card, "wake-1"); !strings.Contains(text, "another thread") || !x.isAsleepByNow(other, false) {
		t.Errorf("the card says %q, and the other thread's sleep is %v", text, x.isAsleepByNow(other, false))
	}
}

func TestQuickTapsRunACommandOnce(t *testing.T) {
	x := withCommands(t)
	card, goOn := x.sends(t, "/commands"), make(chan struct{})
	x.lately(func() { <-goOn })
	for range 5 {
		x.tap(card, "run-1")
	}
	close(goOn)
	x.waitForCard(t, "✅ Sent: `/goal`")
	for range 4 { // the others were asked for as well
		<-x.requests
	}
	time.Sleep(50 * time.Millisecond)
	if got := x.typed(t); strings.Count(got, "|") != 1 || x.lines() != 1 {
		t.Errorf("the agent gets %q after %d lines", got, x.lines())
	}
}

func TestACommandThatCannotBeStoredIsNotSent(t *testing.T) {
	x := withCommands(t)
	card := x.sends(t, "/commands")
	x.waits(t, 1)
	file := filepath.Join(filepath.Dir(x.Queue.RetentionDir()), queueRouteKey(t3TestTopic).File()+".jsonl")
	if err := os.Chmod(file, 0o400); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(file, 0o600) })
	x.tap(card, "run-1")
	x.waitForCard(t, "❌ Not sent: `/goal`. Send `/commands` again.")
	if got := x.typed(t); strings.Contains(got, "/goal") {
		t.Errorf("the agent gets %q", got)
	}
	settleNotice(t, x.Broker, t3TestTopic)
	for _, sent := range x.ch.sendRepliesSnapshot() {
		if strings.Contains(sent.Text, "storage error") && !strings.Contains(sent.Text, "card says if it was sent") {
			t.Errorf("the chat reads %q", sent.Text)
		}
	}
}

func TestALongListSaysWhatItLeavesOut(t *testing.T) {
	var many []ipc.AgentCommand
	for i := range 50 {
		many = append(many, ipc.AgentCommand{Name: fmt.Sprintf("/group%02d:%s", i, strings.Repeat("x", 90))})
	}
	card := withCommands(t, many...).sends(t, "/commands")
	if !strings.Contains(card.Text, " and 27 more||") || !strings.Contains(card.Text, " 32 more groups have no button here.") || len(card.Buttons) != commandsShown {
		t.Errorf("%d buttons under %q", len(card.Buttons), card.Text[len(card.Text)-300:])
	}
}

func TestRunNeedsAnOperatorToTheEnd(t *testing.T) {
	for name, change := range map[string]func(*mappings.MappingsFile){
		"no operator any more": func(mf *mappings.MappingsFile) { mf.Allowlist.Users = nil },
		"no chat of C3's":      func(mf *mappings.MappingsFile) { mf.Allowlist.Groups = nil },
	} {
		t.Run(name, func(t *testing.T) {
			x := withCommands(t)
			x.mutateMappings(func(mf *mappings.MappingsFile) { mf.TrustChat(guestTestGroup, true) })
			card := x.sends(t, "/commands")
			x.lately(func() { x.mutateMappings(change) })
			x.tap(card, "run-1")
			x.waitForCard(t, "❌ Not sent: `/goal`")
			if x.typed(t) != "" || x.lines() != 0 || !x.Mappings().IsTrustedChat(guestTestGroup) {
				t.Errorf("the agent gets %q after %d lines, and the chat's full access is %v", x.typed(t), x.lines(), x.Mappings().IsTrustedChat(guestTestGroup))
			}
		})
	}
}

func TestLongWordsLeaveTheCardWhole(t *testing.T) {
	long := "[here](https://example.com) **bold** " + strings.Repeat("\u2019", 600) // each is written out with eight characters
	x := withCommands(t, ipc.AgentCommand{Name: "/long", Description: long, Hint: long, Waits: true})
	x.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
	x.status.State = "working"
	text, _ := x.turns(t, x.sends(t, "/commands long"), "cmd-2")
	for _, want := range []string{"\n│ (here)(", "\n│ `[here](", "…`\nWith words:", "\nThis line and the answer go to ", "\nIt runs after this turn"} {
		if !strings.Contains(text, want) {
			t.Errorf("%q isn't in %q", want, text)
		}
	}
}

func TestWithoutT3CommandsReachesTheSession(t *testing.T) {
	x := newSessionTest(t)
	if err := t3.SetOn(false); err != nil {
		t.Fatal(err)
	}
	in := messageFrom(guestTestGroup, guestTestOwner, 1, "/commands")
	in.TopicID = topicPointer(t3TestTopic)
	if reply, isHandled := NewBrokerHost(x.Broker, "telegram").HandleCommand(in); isHandled || reply != "" {
		t.Errorf("C3 took it: (%q, %v)", reply, isHandled)
	}
}
