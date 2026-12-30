package broker

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// connectedT3Stub returns a T3 Stub backed by a real net.Pipe IPC connection so IsConnected() is true.
func connectedT3Stub(t *testing.T, connID uint64, thread string) *Stub {
	t.Helper()
	a, b := net.Pipe()
	go func() { _, _ = io.Copy(io.Discard, b) }()
	t.Cleanup(func() { _ = a.Close(); _ = b.Close() })
	return &Stub{CLI: "t3", PID: os.Getpid(), ConnID: connID, Thread: thread, Conn: ipc.NewConn(a)}
}

// withSteps is a topic whose thread's agent did these things. The one that is asked for alone comes as whole.
func withSteps(t *testing.T, whole func() ipc.T3Step, steps ...ipc.T3Step) *commandsTest {
	t.Helper()
	x := &commandsTest{newSessionTest(t), ipc.AgentStatus{}}
	x.Routes.Claim(t3TestTopic, connectedT3Stub(t, 71, "thread:1"))
	x.answer = func(req ipc.T3Request) ipc.T3Answer {
		switch {
		case req.Action != ipc.T3Steps:
			return ipc.T3Answer{}
		case req.ThreadID != "thread:1" || req.Chat != ipc.RouteID("telegram", t3TestTopic.ChatID, topicPointer(t3TestTopic)):
			return ipc.T3Answer{Err: "wrong thread or chat"}
		case req.Item == "":
			return ipc.T3Answer{Steps: steps}
		}
		one := whole()
		one.ID = req.Item
		return ipc.T3Answer{Steps: []ipc.T3Step{one}}
	}
	return x
}

var stepBegan = time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)

func aStep(kind, status, words, object string) ipc.T3Step {
	return ipc.T3Step{Step: c3types.Step{ID: "item:" + words + object, Kind: kind, Status: status, Words: words, Object: object, Began: stepBegan}}
}

func TestLookingCloserAtAStep(t *testing.T) {
	whole := aStep(c3types.StepRun, c3types.StepFailed, "Test the *typing*", "")
	whole.Ended, whole.Exit = stepBegan.Add(12*time.Second), 1
	whole.Input, whole.Output = "cd /work\ngo test ./broker | tail <b>", "--- FAIL: `Test`\n\n\tgot 3 || want 1\n"
	x := withSteps(t, func() ipc.T3Step { return whole }, aStep(c3types.StepRun, c3types.StepFailed, "Test the *typing*", ""),
		aStep(c3types.StepRead, c3types.StepRunning, "", "a.go"), aStep(c3types.StepEdit, c3types.WorkStopped, "", "b.go"))
	card := x.sends(t, "/t3 steps")
	const list = "🔍 **What the agent did**, the last first: 1 to 3 of 3. Tap a step to see what went in and what came out."
	if card.Text != list || card.Markup != c3types.MarkupMarkdown || t3Labels(card.Buttons) != "❌ 🖥 Test the *typing* =step-0|⏳ 📖 Read a.go =step-1|⏹ ✏️ Edit b.go =step-2|✖ Close =close" {
		t.Errorf("the list says %q with %s", card.Text, t3Labels(card.Buttons))
	}
	text, buttons := x.turns(t, card, "step-0")
	want := "🖥 **Command** · failed after 12s, exit code 1\n│ Test the ∗typing∗\n│ `cd /work`\n│ `go test ./broker ¦ tail ‹b>`\n> │ `--- FAIL: 'Test'`\n> │ \n> │ `\tgot 3 ¦¦ want 1`||"
	if text != want || buttons != "‹ Back =steps|✖ Close =close" {
		t.Errorf("the step says %q with %s", text, buttons)
	}
	if text, _ = x.turns(t, card, "steps"); text != list {
		t.Errorf("back at the list: %q", text)
	}
	for _, choice := range []string{"step-3", "step--1", "step-", "steps3", "steps-1", "stepsx"} { // the card never offered these
		x.tap(card, choice)
	}
	if edits := len(x.ch.editCallsSnapshot()); edits != 2 {
		t.Errorf("%d edits", edits)
	}
	x.tap(card, "close")
	if text := lastEdit(x.ch); text != "🔍 Closed." || x.lastButtons() != "" {
		t.Errorf("closed: %q with %s", text, x.lastButtons())
	}
	if alert := x.tap(card, "step-0"); alert != t3AnswerGone {
		t.Errorf("a tap after that: %q", alert)
	}
}

func TestStepsComeTenToAPage(t *testing.T) {
	var many []ipc.T3Step
	for i := range 23 {
		many = append(many, aStep(c3types.StepRun, c3types.StepCompleted, fmt.Sprintf("%d %s", i, strings.Repeat("x", 200)), ""))
	}
	x := withSteps(t, func() ipc.T3Step { return many[0] }, many...)
	card := x.sends(t, "/t3 steps")
	if len(card.Buttons) != stepsShown+2 || card.Buttons[10][0].Text != "Older ›" {
		t.Errorf("the first page has %s", t3Labels(card.Buttons))
	}
	if text, buttons := x.turns(t, card, "steps20"); !strings.Contains(text, "21 to 23 of 23") || strings.Contains(buttons, "Older") || !strings.HasSuffix(buttons, "‹ Newer =steps10|✖ Close =close") {
		t.Errorf("the last page: %q with %s", text, buttons)
	}
	if _, buttons := x.turns(t, card, "step-22"); !strings.HasPrefix(buttons, "‹ Back =steps20|") {
		t.Errorf("a step of it leads back to %s", buttons)
	}
}

func TestAStepIsCutToWhatACardHolds(t *testing.T) {
	for name, output := range map[string]string{
		"one line":     strings.Repeat("a", 9000) + "END",
		"short lines":  strings.Repeat("a\n", 9000) + "END",
		"wide letters": strings.Repeat("😀", 9000) + "END",
		"written out":  strings.Repeat("\x00", 9000) + "END",
	} {
		step := aStep(c3types.StepTool, c3types.StepCompleted, strings.Repeat("@w", 100), "")
		step.Input, step.Output = "BEGIN"+output, output
		text := wholeStep(step, stepBegan)
		if size := utf16Len(text); size > 4000 || size < 1000 || !strings.HasSuffix(text, "END`||") || !strings.Contains(strings.ReplaceAll(text, "`", ""), "> │ …") || !strings.Contains(text, "\n│ `BEGIN") {
			t.Errorf("%s: %d characters: %.80q … %q", name, size, text, text[len(text)-40:])
		}
	}
	if text := wholeStep(aStep(c3types.StepRun, c3types.StepRunning, "", ""), stepBegan.Add(3*time.Second)); text != "🖥 **Command** · running for 3s\nNo output yet." {
		t.Errorf("one that runs: %q", text)
	}
	if text := wholeStep(aStep(c3types.StepRun, c3types.StepCompleted, "", ""), stepBegan); text != "🖥 **Command** · done\nNo output." {
		t.Errorf("one without an end: %q", text)
	}
}

func TestAStepWithoutC3sKeys(t *testing.T) {
	const token = "1234567890:AAmadeUpTokenForThisTestOnly0123456"
	whole := aStep(c3types.StepRun, c3types.StepCompleted, "Call bot"+token, "")
	whole.Input, whole.Output = "curl bot"+token, token+strings.Repeat("\nmore", 2000)+token[11:]
	x := withSteps(t, func() ipc.T3Step { return whole }, whole)
	config := newSecretHome(t).write("config/c3/mappings.json")
	if err := os.WriteFile(config, []byte(`{"schema_version":1,"channels":{"telegram":{"bot_token":"`+token+`"}},"mappings":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	card := x.sends(t, "/t3 steps")
	if got := t3Labels(card.Buttons); got != "🖥 Not shown, as it holds one of C3's keys =step-0|✖ Close =close" {
		t.Errorf("the list has %s", got)
	}
	if text, _ := x.turns(t, card, "step-0"); strings.Contains(text, "AAmadeUp") || strings.Count(text, "Not shown, as it holds one of C3's keys") != 3 {
		t.Errorf("the step says %q", text)
	}
	file := ipc.T3Step{Step: c3types.Step{ID: "run:1\na", Kind: ipc.T3IsFile, Object: "bot" + token}, Output: "+" + token}
	x.answer = func(ipc.T3Request) ipc.T3Answer { return ipc.T3Answer{Steps: []ipc.T3Step{file}} }
	card = x.sends(t, "/t3 changes")
	if got := t3Labels(card.Buttons); got != "📝 Not shown, as it holds one of C3's keys =step-0|✖ Close =close" {
		t.Errorf("the list of files has %s", got)
	}
	if text, _ := x.turns(t, card, "step-0"); strings.Contains(text, "AAmadeUp") || strings.Count(text, "Not shown, as it holds one of C3's keys") != 2 {
		t.Errorf("the file says %q", text)
	}
}

// What a step put out doesn't stay in the chat: not after the card's time, not after a newer card, and not at a tap on ✖ Close
// after either, or after a restart.
func TestTheStepsLeaveTheChat(t *testing.T) {
	secret := aStep(c3types.StepRun, c3types.StepCompleted, "secret", "")
	for name, ends := range map[string]func(x *commandsTest, card c3types.ReplyArgs){
		"its time": func(x *commandsTest, card c3types.ReplyArgs) {
			id, _, _ := strings.Cut(strings.TrimPrefix(card.Buttons[0][0].Data, t3CardPrefix), ":")
			if closes := x.t3CardOf(id).steps.closes; !closes.Reset(0) { // it runs
				t.Error("nothing would have closed the card")
			}
		},
		"a newer card": func(x *commandsTest, _ c3types.ReplyArgs) { sendT3(t, x.Broker, x.ch) },
		"a restart": func(x *commandsTest, card c3types.ReplyArgs) {
			x.t3.cardsMu.Lock()
			x.t3.cards = nil
			x.t3.cardsMu.Unlock()
			if alert := x.tap(card, t3PickClose); alert != "" {
				t.Errorf("✖ Close on a dead card: %q", alert)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			x := withSteps(t, func() ipc.T3Step { return secret }, secret)
			card := x.sends(t, "/t3 steps")
			x.turns(t, card, "step-0")
			ends(x, card)
			if x.waitForCard(t, stepsClosed); x.lastButtons() != "" {
				t.Errorf("it still has %s", x.lastButtons())
			}
			if tapT3(x.Broker, card, t3PickClose, guestTestMember, 900); x.taps.answersSnapshot()[len(x.taps.answersSnapshot())-1].Text != t3AnswerNotOperator {
				t.Error("a guest can close it")
			}
		})
	}
}

func TestStepsStayAwayFromGuests(t *testing.T) {
	hasGuests := func(x *commandsTest) {
		x.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
	}
	secret := aStep(c3types.StepRun, c3types.StepCompleted, "secret", "")
	x := withSteps(t, func() ipc.T3Step { return secret }, secret)
	card := x.sends(t, "/t3 steps")
	tapT3(x.Broker, card, "step-0", guestTestMember, 900)
	if answers := x.taps.answersSnapshot(); answers[len(answers)-1].Text != t3AnswerNotOperator {
		t.Errorf("a guest's tap: %q", answers[len(answers)-1].Text)
	}
	then := x.answer
	x.answer = func(req ipc.T3Request) ipc.T3Answer { hasGuests(x); return then(req) } // they come while T3 is asked
	if text, _ := x.turns(t, card, "step-0"); text != t3HasGuests {
		t.Errorf("guests read %q", text)
	}
	if alert := x.tap(card, "steps"); alert != t3AnswerGone {
		t.Errorf("a tap among guests: %q", alert)
	}
	if said := x.sends(t, "/t3 steps"); said.ChatID != guestTestOwner || !strings.HasSuffix(said.Text, "What the thread does isn't shown in a chat with guests.") {
		t.Errorf("among guests: %q", said.Text)
	}
	if card = sendT3(t, x.Broker, x.ch); !strings.Contains(t3Labels(card.Buttons), "Commands") || strings.Contains(t3Labels(card.Buttons), "Look closer") || strings.Contains(t3Labels(card.Buttons), "What changed") {
		t.Errorf("the card about their chat has %s", t3Labels(card.Buttons))
	}
}

func TestACardOfAnotherThreadsSteps(t *testing.T) {
	step := aStep(c3types.StepRun, c3types.StepCompleted, "ls", "")
	x := withSteps(t, func() ipc.T3Step { return step }, step)
	card := x.sends(t, "/t3 steps")
	x.isTakenBy("thread:2")
	if text, buttons := x.turns(t, card, "step-0"); text != "It can't be shown: the chat has another thread now." || buttons != "‹ Back =steps|✖ Close =close" {
		t.Errorf("the card says %q with %s", text, buttons)
	}
}

func TestT3HasAButtonToTheSteps(t *testing.T) {
	for want, answer := range map[string]ipc.T3Answer{
		"🔍 The agent has done nothing for this chat yet that C3 could show.": {},
		"The list can't be shown: T3 is away":                                {Err: "T3 is away"},
	} {
		x := withSteps(t, nil)
		card := sendT3(t, x.Broker, x.ch)
		x.answer = func(ipc.T3Request) ipc.T3Answer { return answer }
		before := len(x.ch.sendRepliesSnapshot())
		x.tap(card, t3ViewSteps)
		waitUntil(t, want, func() bool {
			sent := x.ch.sendRepliesSnapshot()
			return len(sent) > before && sent[len(sent)-1].Text == want
		})
	}
}

func TestWhatWaitsInT3(t *testing.T) {
	one := func(id, status, text string) ipc.T3Step {
		return ipc.T3Step{Step: c3types.Step{ID: id, Kind: ipc.T3IsMessage, Status: status, Words: text}, Input: text + "\nand *more*"}
	}
	x := withSteps(t, nil)
	var asked ipc.T3Request
	reply := ipc.T3Answer{Text: "✅ Its turn begins."}
	x.answer = func(req ipc.T3Request) ipc.T3Answer {
		switch {
		case req.Action != ipc.T3Waiting:
			asked = req
			return reply
		case req.Item == "run:9":
			return ipc.T3Answer{Err: "this message doesn't wait in T3 any more"}
		case req.Item != "":
			return ipc.T3Answer{Steps: []ipc.T3Step{one(req.Item, ipc.T3IsHeld, "Later")}}
		}
		return ipc.T3Answer{Steps: []ipc.T3Step{one("run:7", ipc.T3IsHeld, "Later"), one("run:9", ipc.T3IsQueued, "Last")}}
	}
	card := x.sends(t, "/t3 waiting")
	if want := "📥 **What waits in T3**, the next first: 1 to 2 of 2. Tap a message to read it, send it now or take it out."; card.Text != want || t3Labels(card.Buttons) != "⏸ 📥 Later =step-0|📥 Last =step-1|✖ Close =close" {
		t.Errorf("the list: %q with %s", card.Text, t3Labels(card.Buttons))
	}
	if text, buttons := x.turns(t, card, "step-1"); text != "It can't be shown: this message doesn't wait in T3 any more." || buttons != "‹ Back =steps|✖ Close =close" {
		t.Errorf("one that went in meanwhile: %q with %s", text, buttons)
	}
	if text, buttons := x.turns(t, card, "step-0"); text != "📥 **Message** · T3 holds it back\n│ `Later`\n│ `and *more*`" || buttons != "▶️ Send it now =now-0|🗑 Take it out =out-0|‹ Back =steps|✖ Close =close" {
		t.Errorf("a message: %q with %s", text, buttons)
	}
	holder, _ := x.Routes.Holder(t3TestTopic)
	if _, err := x.putToSleep(holder); err != nil {
		t.Fatal(err)
	}
	const sleeps = "📥 **Message** · T3 holds it back\n│ `Later`\n│ `and *more*`\n😴 The thread sleeps. Wake it first."
	for _, choice := range []string{"now-0", "step-0"} { // it fell asleep after the button came, and before
		if text, buttons := x.turns(t, card, choice); text != sleeps || buttons != "☀️ Wake =wake-0|🗑 Take it out =out-0|‹ Back =steps|✖ Close =close" {
			t.Errorf("%s while the thread sleeps: %q with %s", choice, text, buttons)
		}
	}
	if text, buttons := x.turns(t, card, "wake-0"); strings.Contains(text, "sleeps") || !strings.HasPrefix(buttons, "▶️ Send it now =now-0|") || x.isAsleepByNow(holder, false) {
		t.Errorf("after ☀️ Wake: %q with %s", text, buttons)
	}
	tapT3(x.Broker, card, "out-0", guestTestMember, 900)
	if asked.Action != "" {
		t.Errorf("a guest's tap asks for %+v", asked)
	}
	x.isTakenBy("thread:2")
	if text, buttons := x.turns(t, card, "step-0"); text != "It can't be shown: the chat has another thread now." || strings.Contains(buttons, "now-0") {
		t.Errorf("another thread's: %q with %s", text, buttons)
	}
	x.Routes.Release(t3TestTopic, 72)
	x.Routes.Claim(t3TestTopic, holder)
	for i, test := range []struct{ choice, action, reply, want string }{
		{"now-0", ipc.T3SendNow, "", "✅ Its turn begins."},
		{"out-0", ipc.T3TakeOut, "T3 refused it: *no*", "❌ Not taken out: T3 refused it: ∗no∗."},
	} {
		if i > 0 {
			card = x.sends(t, "/t3 waiting")
		}
		reply.Err = test.reply
		x.tap(card, test.choice)
		x.waitForCard(t, test.want)
		if asked.Action != test.action || asked.Item != "run:7" || asked.ThreadID != "thread:1" || asked.Chat == "" {
			t.Errorf("%s asks for %+v", test.choice, asked)
		}
		if alert := x.tap(card, test.choice); alert != t3AnswerGone {
			t.Errorf("a second tap: %q", alert)
		}
	}
}

func TestWhatChanged(t *testing.T) {
	ended := time.Now().Add(-10 * time.Minute)
	longPath := "very/deeply/nested/directory/structure/that/must/be/shortened/from/the/left/important.go"
	files := []ipc.T3Step{
		{Step: c3types.Step{ID: "run:2\n" + longPath, Kind: ipc.T3IsFile, Object: longPath, Words: "+12 −3"}, Ended: ended},
		{Step: c3types.Step{ID: "run:2\nassets/logo.png", Kind: ipc.T3IsFile, Object: "assets/logo.png"}, Ended: ended},
	}
	x := withSteps(t, nil)
	x.answer = func(req ipc.T3Request) ipc.T3Answer {
		switch {
		case req.Action != ipc.T3Changes:
			return ipc.T3Answer{}
		case req.Item == "":
			return ipc.T3Answer{Steps: files}
		}
		one := files[0]
		one.Output = "diff --git a/x b/x\n@@ -1 +1 @@\n-old\n+new\n" + strings.Repeat("+more\n", 200) + "+END"
		return ipc.T3Answer{Steps: []ipc.T3Step{one}}
	}
	card := x.sends(t, "/t3 changes")
	const wantList = "📝 **What the agent changed**, 10 min ago: 1 to 2 of 2. Tap a file to see its diff."
	if card.Text != wantList || card.Markup != c3types.MarkupMarkdown {
		t.Errorf("list says %q", card.Text)
	}
	if first := card.Buttons[0][0].Text; !strings.HasPrefix(first, "📝 …") || !strings.HasSuffix(first, "/important.go +12 −3") {
		t.Errorf("long path button: %q", first)
	}
	if second := card.Buttons[1][0].Text; second != "📝 assets/logo.png" {
		t.Errorf("binary button: %q", second)
	}
	text, buttons := x.turns(t, card, "step-0")
	if !strings.HasPrefix(text, "📝 **Changed** · `"+longPath+"` (+12 −3)\n> │ `diff --git a/x b/x`\n> │ `@@ -1 +1 @@`\n> │ `-old`\n> │ `+new`") ||
		!strings.HasSuffix(text, "…`||") || strings.Contains(text, "+END") || buttons != "‹ Back =steps|✖ Close =close" {
		t.Errorf("diff view: %q with %s", text, buttons)
	}
	if back, _ := x.turns(t, card, "steps"); back != wantList {
		t.Errorf("back at list: %q", back)
	}
	// Button on /t3 card opens What changed too, and empty list shows one line.
	t3Card := sendT3(t, x.Broker, x.ch)
	x.answer = func(ipc.T3Request) ipc.T3Answer { return ipc.T3Answer{} }
	before := len(x.ch.sendRepliesSnapshot())
	x.tap(t3Card, t3ViewChanges)
	waitUntil(t, "empty changes card", func() bool {
		sent := x.ch.sendRepliesSnapshot()
		return len(sent) > before && sent[len(sent)-1].Text == "📝 The last five turns for this chat changed no files that C3 could show."
	})
}

func TestWaitingCardLifecycleAndDriverLabels(t *testing.T) {
	x := withSteps(t, nil)
	holder, _ := x.Routes.Holder(t3TestTopic)
	route := ipc.RouteID("telegram", t3TestTopic.ChatID, topicPointer(t3TestTopic))

	var asked ipc.T3Request
	reply := ipc.T3Answer{Text: "✅ It goes into the turn at work."}
	x.answer = func(req ipc.T3Request) ipc.T3Answer {
		asked = req
		return reply
	}

	sendQueued := func(msg ipc.T3QueuedMsg) {
		msg.Op, msg.Chat = ipc.OpT3Queued, route
		raw, _ := json.Marshal(msg)
		x.handleT3Queued(holder, raw)
	}
	waitCard := func(before int) c3types.ReplyArgs {
		t.Helper()
		waitUntil(t, "waiting card sent", func() bool { return len(x.ch.sendRepliesSnapshot()) > before })
		sent := x.ch.sendRepliesSnapshot()
		return sent[len(sent)-1]
	}

	// Native-steer driver (Claude/Codex): "⚡ Steer now" + "🗑 Cancel", with message preview.
	before := len(x.ch.sendRepliesSnapshot())
	sendQueued(ipc.T3QueuedMsg{RunID: "run:2", Preview: "fix the build", Count: 1, RestartsTurn: false})
	card1 := waitCard(before)
	if card1.Text != "⏳ Queued: “fix the build”" {
		t.Errorf("card1 text = %q", card1.Text)
	}
	if got, want := rowsOf(card1), []string{"⚡ Steer now", "🗑 Cancel"}; !slices.Equal(got, want) {
		t.Fatalf("card1 rows = %q, want %q", got, want)
	}
	// Tap "⚡ Steer now" -> promotes via T3SendNow and stale second tap returns t3AnswerGone.
	x.tap(card1, t3PickNow)
	x.waitForCard(t, "✅ It goes into the turn at work.")
	if asked.Action != ipc.T3SendNow || asked.Item != "run:2" || asked.ThreadID != "thread:1" || asked.Chat != route {
		t.Errorf("promote asked %+v", asked)
	}
	if alert := x.tap(card1, t3PickNow); alert != t3AnswerGone {
		t.Errorf("stale tap after promote = %q", alert)
	}

	// Restart-on-steer driver (Antigravity/ACP): "⚡ Interrupt & send" + "🗑 Cancel".
	before = len(x.ch.sendRepliesSnapshot())
	sendQueued(ipc.T3QueuedMsg{RunID: "run:3", Preview: "run tests", Count: 1, RestartsTurn: true})
	card2 := waitCard(before)
	if got, want := rowsOf(card2), []string{"⚡ Interrupt & send", "🗑 Cancel"}; !slices.Equal(got, want) {
		t.Fatalf("card2 rows = %q, want %q", got, want)
	}
	// Tap "🗑 Cancel" -> cancels via T3TakeOut.
	reply = ipc.T3Answer{Text: "🗑 Taken out. The agent won't get it."}
	x.tap(card2, t3PickOut)
	x.waitForCard(t, "🗑 Taken out. The agent won't get it.")
	if asked.Action != ipc.T3TakeOut || asked.Item != "run:3" {
		t.Errorf("cancel asked %+v", asked)
	}

	// Stale tap when T3 already started the run -> adapter error retires card cleanly.
	before = len(x.ch.sendRepliesSnapshot())
	sendQueued(ipc.T3QueuedMsg{RunID: "run:4", Preview: "already running", Count: 1, RestartsTurn: false})
	card3 := waitCard(before)
	reply = ipc.T3Answer{Err: "this message doesn't wait in T3 any more"}
	x.tap(card3, t3PickNow)
	x.waitForCard(t, "❌ Not sent: this message doesn't wait in T3 any more.")

	// Multiple queued messages: names the oldest with (+N more in /t3 waiting) and supersedes cleanly.
	before = len(x.ch.sendRepliesSnapshot())
	sendQueued(ipc.T3QueuedMsg{RunID: "run:5", Preview: "first queued", Count: 1, RestartsTurn: false})
	card4 := waitCard(before)
	before = len(x.ch.sendRepliesSnapshot())
	sendQueued(ipc.T3QueuedMsg{RunID: "run:5", Preview: "first queued", Count: 2, RestartsTurn: false})
	card5 := waitCard(before)
	if card5.Text != "⏳ Queued: “first queued” (+1 more in /t3 waiting)" {
		t.Errorf("card5 text = %q", card5.Text)
	}
	if alert := x.tap(card4, t3PickNow); alert != t3AnswerGone {
		t.Errorf("superseded card tap = %q", alert)
	}

	// Clearing (RunID=="") when queued run starts on its own dismisses the card and invalidates taps.
	editsBefore := len(x.ch.editCallsSnapshot())
	sendQueued(ipc.T3QueuedMsg{RunID: ""})
	waitUntil(t, "cleared waiting card", func() bool { return len(x.ch.editCallsSnapshot()) > editsBefore })
	if alert := x.tap(card5, t3PickNow); alert != t3AnswerGone {
		t.Errorf("cleared card tap = %q", alert)
	}
}

// rowsOf are the buttons of a card, a row in each line; two in one row are cut off on a phone.
func rowsOf(card c3types.ReplyArgs) (rows []string) {
	for _, row := range card.Buttons {
		var labels []string
		for _, button := range row {
			labels = append(labels, button.Text)
		}
		rows = append(rows, strings.Join(labels, " | "))
	}
	return rows
}

// With several messages waiting, one tap sends them all, and Cancel takes out the one that the card shows.
func TestWaitingCardForSeveralMessages(t *testing.T) {
	for name, test := range map[string]struct {
		restarts bool
		rows     []string
		tap      string
		action   string
		answer   ipc.T3Answer
		alert    string // a refusal: the card stays
	}{
		"all go into the turn": {false, []string{"⚡ Steer all now (3)", "🗑 Cancel oldest"}, t3PickNow, ipc.T3SendAll,
			ipc.T3Answer{Text: "✅ Sending all 3 queued messages into the turn at work."}, ""},
		"all interrupt it": {true, []string{"⚡ Interrupt & send all (3)", "🗑 Cancel oldest"}, t3PickNow, ipc.T3SendAll,
			ipc.T3Answer{Text: "✅ Interrupting the current turn and sending all 3 queued messages now."}, ""},
		"the oldest goes out": {true, []string{"⚡ Interrupt & send all (3)", "🗑 Cancel oldest"}, t3PickOut, ipc.T3TakeOut,
			ipc.T3Answer{Text: "🗑 Taken out. The agent won't get it."}, ""},
		"not now": {true, []string{"⚡ Interrupt & send all (3)", "🗑 Cancel oldest"}, t3PickNow, ipc.T3SendAll,
			ipc.T3Answer{Err: "the agent waits for you; answer its card first"}, "❌ Not sent: the agent waits for you; answer its card first."},
		"nobody knows": {true, []string{"⚡ Interrupt & send all (3)", "🗑 Cancel oldest"}, t3PickNow, ipc.T3SendAll,
			ipc.T3Answer{Err: "The connection to T3 ended before it answered", IsUnsure: true}, "❔ The connection to T3 ended before it answered. Check /t3 waiting."},
	} {
		t.Run(name, func(t *testing.T) {
			x := withSteps(t, nil)
			holder, _ := x.Routes.Holder(t3TestTopic)
			route := ipc.RouteID("telegram", t3TestTopic.ChatID, topicPointer(t3TestTopic))
			asked := make(chan ipc.T3Request, 5)
			x.answer = func(req ipc.T3Request) ipc.T3Answer {
				asked <- req
				return test.answer
			}
			raw, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route, RunID: "run:2", Preview: "first", Count: 3, RestartsTurn: test.restarts})
			before := len(x.ch.sendRepliesSnapshot())
			x.handleT3Queued(holder, raw)
			waitUntil(t, "waiting card sent", func() bool { return len(x.ch.sendRepliesSnapshot()) > before })
			card := x.ch.sendRepliesSnapshot()[before]
			if card.Text != "⏳ Queued: “first” (+2 more in /t3 waiting)" || !slices.Equal(rowsOf(card), test.rows) {
				t.Fatalf("the card is %q with %q, want %q", card.Text, rowsOf(card), test.rows)
			}
			answers := len(x.taps.answersSnapshot())
			x.tap(card, test.tap)
			waitUntil(t, "the tap is answered", func() bool { return len(x.taps.answersSnapshot()) > answers })
			if got := <-asked; got.Action != test.action || got.Item != "run:2" || got.ThreadID != "thread:1" || got.Chat != route || len(asked) > 0 {
				t.Errorf("the adapter was asked for %+v", got)
			}
			if test.alert == "" {
				x.waitForCard(t, test.answer.Text)
				if alert := x.tap(card, test.tap); alert != t3AnswerGone {
					t.Errorf("a second tap says %q", alert)
				}
				return
			}
			if got := x.taps.answersSnapshot()[answers]; got.Text != test.alert || !got.ShowAlert {
				t.Errorf("the tap says %+v, want %q", got, test.alert)
			}
			id, _, _ := strings.Cut(strings.TrimPrefix(card.Buttons[0][0].Data, t3CardPrefix), ":")
			if x.t3CardOf(id) == nil {
				t.Error("the card is gone")
			}
		})
	}
}

func TestWaitingCardLongTurnStaysLivePastPairTTL(t *testing.T) {
	x := withSteps(t, nil)
	holder, _ := x.Routes.Holder(t3TestTopic)
	route := ipc.RouteID("telegram", t3TestTopic.ChatID, topicPointer(t3TestTopic))

	x.answer = func(req ipc.T3Request) ipc.T3Answer {
		if req.Action == ipc.T3SendNow {
			return ipc.T3Answer{Text: "✅ It goes into the turn at work."}
		}
		return ipc.T3Answer{}
	}

	before := len(x.ch.sendRepliesSnapshot())
	raw, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route, RunID: "run:2", Preview: "long turn follow-up", Count: 1})
	x.handleT3Queued(holder, raw)
	waitUntil(t, "waiting card sent", func() bool { return len(x.ch.sendRepliesSnapshot()) > before })
	cardReply := x.ch.sendRepliesSnapshot()[len(x.ch.sendRepliesSnapshot())-1]

	id, _, _ := strings.Cut(strings.TrimPrefix(cardReply.Buttons[0][0].Data, t3CardPrefix), ":")
	card := x.t3CardOf(id)
	if card == nil {
		t.Fatal("waiting card not registered")
	}
	if !card.expireAt.IsZero() {
		t.Fatalf("waiting card set expireAt=%v; active waiting cards must not expire on PairTTL", card.expireAt)
	}

	// Opening a fresh /t3 card runs showT3Card's expiry sweep; the active waiting card must remain live.
	editsBefore := len(x.ch.editCallsSnapshot())
	_ = sendT3(t, x.Broker, x.ch)
	if len(x.ch.editCallsSnapshot()) != editsBefore {
		t.Fatalf("active waiting card was falsely edited during /t3 sweep: %+v", x.ch.editCallsSnapshot()[editsBefore:])
	}
	if x.t3CardOf(id) != card {
		t.Fatal("active waiting card was removed from registry")
	}

	// Tapping it still promotes cleanly.
	x.tap(cardReply, t3PickNow)
	x.waitForCard(t, "✅ It goes into the turn at work.")
}

func TestWaitingCardRefusedTapKeepsCardLiveAndClickable(t *testing.T) {
	x := withSteps(t, nil)
	holder, _ := x.Routes.Holder(t3TestTopic)
	route := ipc.RouteID("telegram", t3TestTopic.ChatID, topicPointer(t3TestTopic))

	refuse := true
	x.answer = func(req ipc.T3Request) ipc.T3Answer {
		if refuse {
			return ipc.T3Answer{Err: "the agent waits for you; answer its card first"}
		}
		return ipc.T3Answer{Text: "✅ It goes into the turn at work."}
	}

	before := len(x.ch.sendRepliesSnapshot())
	raw, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route, RunID: "run:2", Preview: "after approval", Count: 1})
	x.handleT3Queued(holder, raw)
	waitUntil(t, "waiting card sent", func() bool { return len(x.ch.sendRepliesSnapshot()) > before })
	cardReply := x.ch.sendRepliesSnapshot()[len(x.ch.sendRepliesSnapshot())-1]
	id, _, _ := strings.Cut(strings.TrimPrefix(cardReply.Buttons[0][0].Data, t3CardPrefix), ":")

	// Refused Promote: sends callback alert with refusal reason, does NOT edit or retire the card.
	editsBefore := len(x.ch.editCallsSnapshot())
	answersBefore := len(x.taps.answersSnapshot())
	x.tap(cardReply, t3PickNow)
	waitUntil(t, "refusal callback alert", func() bool { return len(x.taps.answersSnapshot()) > answersBefore })
	ans := x.taps.answersSnapshot()[len(x.taps.answersSnapshot())-1]
	if !ans.ShowAlert || !strings.Contains(ans.Text, "answer its card first") {
		t.Fatalf("refusal callback = %+v, want ShowAlert with refusal reason", ans)
	}
	if len(x.ch.editCallsSnapshot()) != editsBefore {
		t.Fatalf("refused tap edited the waiting card: %+v", x.ch.editCallsSnapshot()[editsBefore:])
	}
	if x.t3CardOf(id) == nil {
		t.Fatal("refused tap retired the waiting card")
	}

	// Once the approval is answered, tapping the SAME card succeeds and retires it.
	refuse = false
	x.tap(cardReply, t3PickNow)
	x.waitForCard(t, "✅ It goes into the turn at work.")
	if alert := x.tap(cardReply, t3PickNow); alert != t3AnswerGone {
		t.Errorf("second tap after success = %q, want %q", alert, t3AnswerGone)
	}
}

func TestWaitingCardCleanedUpOnShutdownAndRouteChanges(t *testing.T) {
	openCard := func(t *testing.T, x *commandsTest, runID string) (c3types.ReplyArgs, string) {
		t.Helper()
		holder, _ := x.Routes.Holder(t3TestTopic)
		route := ipc.RouteID("telegram", t3TestTopic.ChatID, topicPointer(t3TestTopic))
		before := len(x.ch.sendRepliesSnapshot())
		raw, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route, RunID: runID, Preview: "waiting item", Count: 1})
		x.handleT3Queued(holder, raw)
		waitUntil(t, "waiting card sent", func() bool { return len(x.ch.sendRepliesSnapshot()) > before })
		cardReply := x.ch.sendRepliesSnapshot()[len(x.ch.sendRepliesSnapshot())-1]
		id, _, _ := strings.Cut(strings.TrimPrefix(cardReply.Buttons[0][0].Data, t3CardPrefix), ":")
		waitUntil(t, "waiting card registered", func() bool {
			x.t3.cardsMu.Lock()
			defer x.t3.cardsMu.Unlock()
			return x.t3.queuedCards[t3TestTopic] != nil
		})
		return cardReply, id
	}

	t.Run("ordered broker shutdown", func(t *testing.T) {
		x := withSteps(t, nil)
		cardReply, id := openCard(t, x, "run:2")
		editsBefore := len(x.ch.editCallsSnapshot())
		x.stopQueuedCards()
		waitUntil(t, "shutdown edit", func() bool { return len(x.ch.editCallsSnapshot()) > editsBefore })
		if got := lastEdit(x.ch); got != queuedStillWaitingText {
			t.Errorf("shutdown card text = %q, want %q", got, queuedStillWaitingText)
		}
		if x.t3CardOf(id) != nil {
			t.Error("waiting card survived broker shutdown")
		}
		if alert := x.tap(cardReply, t3PickNow); alert != t3AnswerGone {
			t.Errorf("tap after shutdown = %q, want %q", alert, t3AnswerGone)
		}
	})

	t.Run("route release / detach", func(t *testing.T) {
		x := withSteps(t, nil)
		_, id := openCard(t, x, "run:2")
		editsBefore := len(x.ch.editCallsSnapshot())
		x.Routes.Release(t3TestTopic, 71)
		waitUntil(t, "release edit", func() bool { return len(x.ch.editCallsSnapshot()) > editsBefore })
		if got := lastEdit(x.ch); got != queuedStillWaitingText {
			t.Errorf("release card text = %q, want %q", got, queuedStillWaitingText)
		}
		if x.t3CardOf(id) != nil {
			t.Error("waiting card survived route release")
		}
	})

	t.Run("route moves to another holder", func(t *testing.T) {
		x := withSteps(t, nil)
		_, id := openCard(t, x, "run:2")
		editsBefore := len(x.ch.editCallsSnapshot())
		x.isTakenBy("thread:2")
		waitUntil(t, "move edit", func() bool { return len(x.ch.editCallsSnapshot()) > editsBefore })
		if got := lastEdit(x.ch); got != queuedStillWaitingText {
			t.Errorf("move card text = %q, want %q", got, queuedStillWaitingText)
		}
		if x.t3CardOf(id) != nil {
			t.Error("waiting card survived route move")
		}
	})

	t.Run("thread stub disconnect", func(t *testing.T) {
		x := withSteps(t, nil)
		holder, _ := x.Routes.Holder(t3TestTopic)
		_, id := openCard(t, x, "run:2")
		editsBefore := len(x.ch.editCallsSnapshot())
		holder.MarkDisconnected()
		x.clearQueuedCardsForStub(holder)
		waitUntil(t, "disconnect edit", func() bool { return len(x.ch.editCallsSnapshot()) > editsBefore })
		if got := lastEdit(x.ch); got != queuedStillWaitingText {
			t.Errorf("disconnect card text = %q, want %q", got, queuedStillWaitingText)
		}
		if x.t3CardOf(id) != nil {
			t.Error("waiting card survived thread disconnect")
		}
	})

	t.Run("ShutdownWithin cleans open waiting cards", func(t *testing.T) {
		x := withSteps(t, nil)
		cardReply, id := openCard(t, x, "run:2")
		editsBefore := len(x.ch.editCallsSnapshot())
		x.ShutdownWithin(2 * time.Second)
		if len(x.ch.editCallsSnapshot()) <= editsBefore {
			t.Fatal("ShutdownWithin did not dismiss open waiting card")
		}
		if got := lastEdit(x.ch); got != queuedStillWaitingText {
			t.Errorf("ShutdownWithin card text = %q, want %q", got, queuedStillWaitingText)
		}
		if x.t3CardOf(id) != nil {
			t.Error("waiting card survived ShutdownWithin")
		}
		if alert := x.tap(cardReply, t3PickNow); alert != t3AnswerGone {
			t.Errorf("tap after ShutdownWithin = %q, want %q", alert, t3AnswerGone)
		}
	})
}

type queuedGateChannel struct {
	*permFakeChannel
	mu        sync.Mutex
	onSend    func(args c3types.ReplyArgs)
	onEdit    func(chatID, msgID int64, text string)
	nextMsgID *atomic.Int64
}

func (c *queuedGateChannel) SendReply(args c3types.ReplyArgs) (int64, error) {
	c.mu.Lock()
	fn := c.onSend
	c.mu.Unlock()
	if fn != nil {
		fn(args)
	}
	id, err := c.permFakeChannel.SendReply(args)
	if err == nil && c.nextMsgID != nil {
		id = c.nextMsgID.Add(1)
	}
	return id, err
}

func (c *queuedGateChannel) EditMessage(args c3types.EditArgs) (*c3types.EditResult, error) {
	c.mu.Lock()
	fn := c.onEdit
	c.mu.Unlock()
	if fn != nil {
		fn(args.ChatID, args.MessageID, args.Text)
	}
	return c.permFakeChannel.EditMessage(args)
}

func withGatedSteps(t *testing.T) (*commandsTest, *queuedGateChannel) {
	t.Helper()
	x := withSteps(t, nil)
	gate := &queuedGateChannel{permFakeChannel: x.taps}
	x.chMu.Lock()
	x.channels["telegram"] = &channelRegistration{Channel: gate}
	x.chMu.Unlock()
	return x, gate
}

func TestWaitingCardConcurrencyAndCleanupRaces(t *testing.T) {
	route := ipc.RouteID("telegram", t3TestTopic.ChatID, topicPointer(t3TestTopic))

	t.Run("disconnect during in-flight send discards card with no leak", func(t *testing.T) {
		x, gate := withGatedSteps(t)
		holder, _ := x.Routes.Holder(t3TestTopic)

		sendStarted := make(chan struct{})
		releaseSend := make(chan struct{})
		var once sync.Once
		gate.onSend = func(c3types.ReplyArgs) {
			once.Do(func() {
				close(sendStarted)
				<-releaseSend
			})
		}

		raw, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route, RunID: "run:2", Preview: "in flight", Count: 1})
		x.handleT3Queued(holder, raw)
		<-sendStarted

		holder.MarkDisconnected()
		x.clearQueuedCardsForStub(holder)
		close(releaseSend)

		waitUntil(t, "in-flight card discarded", func() bool { return lastEdit(x.ch) == queuedStillWaitingText })
		x.t3.cardsMu.Lock()
		leaked := x.t3.queuedCards[t3TestTopic]
		cardsLeft := len(x.t3.cards)
		x.t3.cardsMu.Unlock()
		if leaked != nil || cardsLeft != 0 {
			t.Fatalf("leaked card after disconnect during send: queuedCards=%v cards=%d", leaked, cardsLeft)
		}
	})

	t.Run("disconnect during in-flight send does not leak after same-thread reconnect", func(t *testing.T) {
		x, gate := withGatedSteps(t)
		holder1, _ := x.Routes.Holder(t3TestTopic)

		sendStarted := make(chan struct{})
		releaseSend := make(chan struct{})
		var once sync.Once
		gate.onSend = func(c3types.ReplyArgs) {
			once.Do(func() {
				close(sendStarted)
				<-releaseSend
			})
		}

		raw, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route, RunID: "run:2", Preview: "stale conn", Count: 1})
		x.handleT3Queued(holder1, raw)
		<-sendStarted

		// Old connection drops and same thread reconnects on a new connection before send returns.
		holder1.MarkDisconnected()
		holder2 := connectedT3Stub(t, 72, "thread:1")
		x.Routes.Claim(t3TestTopic, holder2)
		x.clearQueuedCardsForStub(holder1)
		close(releaseSend)

		waitUntil(t, "stale in-flight card discarded after reconnect", func() bool { return lastEdit(x.ch) == queuedStillWaitingText })
		x.t3.cardsMu.Lock()
		leaked := x.t3.queuedCards[t3TestTopic]
		cardsLeft := len(x.t3.cards)
		x.t3.cardsMu.Unlock()
		if leaked != nil || cardsLeft != 0 {
			t.Fatalf("stale card leaked across reconnect: queuedCards=%v cards=%d", leaked, cardsLeft)
		}
	})

	t.Run("takeover before presence drains dismisses old card and late release does not clobber new card", func(t *testing.T) {
		x := withSteps(t, nil)
		holder1, _ := x.Routes.Holder(t3TestTopic)
		var asked ipc.T3Request
		x.answer = func(req ipc.T3Request) ipc.T3Answer {
			asked = req
			return ipc.T3Answer{Text: "✅ It goes into the turn at work."}
		}

		// Thread 1 posts its waiting card.
		before := len(x.ch.sendRepliesSnapshot())
		raw1, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route, RunID: "run:1", Preview: "from thread 1", Count: 1})
		x.handleT3Queued(holder1, raw1)
		waitUntil(t, "thread 1 card sent", func() bool { return len(x.ch.sendRepliesSnapshot()) > before })
		card1 := x.ch.sendRepliesSnapshot()[len(x.ch.sendRepliesSnapshot())-1]
		waitUntil(t, "thread 1 card registered", func() bool {
			x.t3.cardsMu.Lock()
			defer x.t3.cardsMu.Unlock()
			return x.t3.queuedCards[t3TestTopic] != nil
		})

		// Thread 2 takes over the chat and immediately posts its own waiting card.
		holder2 := connectedT3Stub(t, 72, "thread:2")
		x.Routes.Release(t3TestTopic, 71)
		x.Routes.Claim(t3TestTopic, holder2)
		before = len(x.ch.sendRepliesSnapshot())
		raw2, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route, RunID: "run:9", Preview: "from thread 2", Count: 1})
		x.handleT3Queued(holder2, raw2)
		waitUntil(t, "thread 2 card sent", func() bool { return len(x.ch.sendRepliesSnapshot()) > before })
		card2 := x.ch.sendRepliesSnapshot()[len(x.ch.sendRepliesSnapshot())-1]
		waitUntil(t, "thread 2 card registered", func() bool {
			x.t3.cardsMu.Lock()
			defer x.t3.cardsMu.Unlock()
			c := x.t3.queuedCards[t3TestTopic]
			return c != nil && c.thread == "thread:2"
		})

		// Simulate a late-draining release event for the same key while thread 2 now holds it.
		x.enqueuePresenceChange(routePresenceChange{key: t3TestTopic, stub: nil})
		time.Sleep(40 * time.Millisecond)

		// Old card is invalid; new thread 2 card is still alive and promotes cleanly.
		if alert := x.tap(card1, t3PickNow); alert != t3AnswerGone {
			t.Errorf("old thread 1 card tap = %q, want %q", alert, t3AnswerGone)
		}
		x.tap(card2, t3PickNow)
		x.waitForCard(t, "✅ It goes into the turn at work.")
		if asked.ThreadID != "thread:2" || asked.Item != "run:9" {
			t.Errorf("promote asked %+v, want thread:2 run:9", asked)
		}
	})

	t.Run("same-thread output-role change during in-flight send does not discard valid card", func(t *testing.T) {
		x, gate := withGatedSteps(t)
		holder, _ := x.Routes.Holder(t3TestTopic)
		holder.AddRoute(t3TestTopic)
		x.answer = func(req ipc.T3Request) ipc.T3Answer {
			return ipc.T3Answer{Text: "✅ It goes into the turn at work."}
		}

		sendStarted := make(chan struct{})
		releaseSend := make(chan struct{})
		var once sync.Once
		gate.onSend = func(c3types.ReplyArgs) {
			once.Do(func() {
				close(sendStarted)
				<-releaseSend
			})
		}

		before := len(x.ch.sendRepliesSnapshot())
		raw, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route, RunID: "run:2", Preview: "keep valid", Count: 1})
		x.handleT3Queued(holder, raw)
		<-sendStarted

		// Trigger same-thread output-role change while send is in flight.
		x.enqueueOutputRoleChange(holder, nil, &t3TestTopic)
		x.clearQueuedCard(t3TestTopic, "thread:1")
		close(releaseSend)

		waitUntil(t, "valid card registered", func() bool {
			x.t3.cardsMu.Lock()
			defer x.t3.cardsMu.Unlock()
			return x.t3.queuedCards[t3TestTopic] != nil
		})
		cardReply := x.ch.sendRepliesSnapshot()[before]
		if len(x.ch.editCallsSnapshot()) != 0 {
			t.Fatalf("same-thread role change unexpectedly edited card: %+v", x.ch.editCallsSnapshot())
		}
		x.tap(cardReply, t3PickNow)
		x.waitForCard(t, "✅ It goes into the turn at work.")
	})

	t.Run("slow cleanup on one chat does not stall route-change dispatcher for other chats", func(t *testing.T) {
		x, gate := withGatedSteps(t)
		var seq atomic.Int64
		seq.Store(900)
		gate.nextMsgID = &seq
		holder1, _ := x.Routes.Holder(t3TestTopic)
		topic2 := RouteKey{Channel: "telegram", ChatID: guestTestGroup, HasTopic: true, TopicID: 282}
		holder2 := connectedT3Stub(t, 72, "thread:2")
		x.Routes.Claim(topic2, holder2)
		route2 := ipc.RouteID("telegram", topic2.ChatID, topicPointer(topic2))

		// Open waiting cards on both chats.
		raw1, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route, RunID: "run:1", Preview: "slow chat", Count: 1})
		raw2, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route2, RunID: "run:2", Preview: "fast chat", Count: 1})
		x.handleT3Queued(holder1, raw1)
		x.handleT3Queued(holder2, raw2)
		waitUntil(t, "both cards registered", func() bool {
			x.t3.cardsMu.Lock()
			defer x.t3.cardsMu.Unlock()
			return x.t3.queuedCards[t3TestTopic] != nil && x.t3.queuedCards[topic2] != nil
		})
		x.t3.cardsMu.Lock()
		msg1 := x.t3.queuedCards[t3TestTopic].messageID
		x.t3.cardsMu.Unlock()

		// Block Telegram EditMessage ONLY for topic 1's card.
		edit1Started := make(chan struct{})
		releaseEdit1 := make(chan struct{})
		var once sync.Once
		gate.onEdit = func(_ int64, msgID int64, _ string) {
			if msgID == msg1 {
				once.Do(func() {
					close(edit1Started)
					<-releaseEdit1
				})
			}
		}

		// Release topic 1 -> its cleanup goroutine blocks in Telegram EditMessage.
		x.Routes.Release(t3TestTopic, 71)
		<-edit1Started

		// Release topic 2 while topic 1's Telegram call is STILL blocked:
		// topic 2's card must be removed and dismissed promptly without waiting for topic 1.
		x.Routes.Release(topic2, 72)
		waitUntil(t, "topic2 cleared while topic1 edit blocked", func() bool {
			x.t3.cardsMu.Lock()
			defer x.t3.cardsMu.Unlock()
			return x.t3.queuedCards[topic2] == nil
		})
		waitUntil(t, "topic2 edit completed while topic1 still blocked", func() bool {
			for _, e := range x.ch.editCallsSnapshot() {
				if e.MessageID != msg1 && e.Text == queuedStillWaitingText {
					return true
				}
			}
			return false
		})

		close(releaseEdit1)
		waitUntil(t, "topic1 edit finished after unblock", func() bool {
			for _, e := range x.ch.editCallsSnapshot() {
				if e.MessageID == msg1 && e.Text == queuedStillWaitingText {
					return true
				}
			}
			return false
		})
	})
}

func TestWaitingCardDoubleTapInFlightAndSecretRedactionAndWireDispatch(t *testing.T) {
	t.Run("inFlight double-tap guard calls adapter only once", func(t *testing.T) {
		x := withSteps(t, nil)
		holder, _ := x.Routes.Holder(t3TestTopic)
		route := ipc.RouteID("telegram", t3TestTopic.ChatID, topicPointer(t3TestTopic))

		var calls atomic.Int32
		started := make(chan struct{})
		release := make(chan struct{})
		x.answer = func(req ipc.T3Request) ipc.T3Answer {
			calls.Add(1)
			close(started)
			<-release
			return ipc.T3Answer{Text: "✅ It goes into the turn at work."}
		}

		before := len(x.ch.sendRepliesSnapshot())
		raw, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route, RunID: "run:2", Preview: "double tap me", Count: 1})
		x.handleT3Queued(holder, raw)
		waitUntil(t, "card sent", func() bool { return len(x.ch.sendRepliesSnapshot()) > before })
		cardReply := x.ch.sendRepliesSnapshot()[len(x.ch.sendRepliesSnapshot())-1]

		x.tap(cardReply, t3PickNow)
		<-started

		// Second tap while first is in flight gets a toast and does NOT trigger a second T3SendNow.
		ansBefore := len(x.taps.answersSnapshot())
		tapT3(x.Broker, cardReply, t3PickNow, guestTestOwner, 900)
		waitUntil(t, "in-flight toast", func() bool { return len(x.taps.answersSnapshot()) > ansBefore })
		toast := x.taps.answersSnapshot()[len(x.taps.answersSnapshot())-1]
		if toast.ShowAlert || !strings.Contains(toast.Text, "Already working") {
			t.Errorf("second tap response = %+v, want non-alert 'Already working…'", toast)
		}
		if got := calls.Load(); got != 1 {
			t.Errorf("adapter called %d times, want 1", got)
		}

		close(release)
		x.waitForCard(t, "✅ It goes into the turn at work.")
	})

	t.Run("secret token in preview is redacted", func(t *testing.T) {
		const token = "1234567890:AAmadeUpTokenForQueuedPreview012345"
		x := withSteps(t, nil)
		holder, _ := x.Routes.Holder(t3TestTopic)
		route := ipc.RouteID("telegram", t3TestTopic.ChatID, topicPointer(t3TestTopic))
		config := newSecretHome(t).write("config/c3/mappings.json")
		if err := os.WriteFile(config, []byte(`{"schema_version":1,"channels":{"telegram":{"bot_token":"`+token+`"}},"mappings":{}}`), 0o600); err != nil {
			t.Fatal(err)
		}
		before := len(x.ch.sendRepliesSnapshot())
		raw, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route, RunID: "run:2", Preview: "curl bot" + token, Count: 1})
		x.handleT3Queued(holder, raw)
		waitUntil(t, "redacted card sent", func() bool { return len(x.ch.sendRepliesSnapshot()) > before })
		sent := x.ch.sendRepliesSnapshot()[len(x.ch.sendRepliesSnapshot())-1]
		if strings.Contains(sent.Text, "AAmadeUp") || !strings.Contains(sent.Text, "Not shown, as it holds one of C3's keys") {
			t.Fatalf("preview leaked or was not redacted: %q", sent.Text)
		}
	})

	t.Run("end-to-end IPC hello capability and OpT3Queued dispatch", func(t *testing.T) {
		x := withSteps(t, nil)
		x.Routes.Release(t3TestTopic, 71)
		brokerEnd, adapterEnd := net.Pipe()
		t.Cleanup(func() { _ = brokerEnd.Close(); _ = adapterEnd.Close() })
		go x.HandleConn(brokerEnd)

		adapterConn := ipc.NewConn(adapterEnd)
		hello := struct {
			ipc.HelloMsg
			Thread string `json:"thread"`
		}{
			HelloMsg: ipc.HelloMsg{
				Op: ipc.OpHello, CLI: "t3", PID: os.Getpid(), CWD: "/work",
				Capabilities:    []string{ipc.CapabilityThreads, ipc.CapabilityRoutes, ipc.CapabilityT3Queued},
				ProtocolVersion: ipc.ProtocolVersion,
			},
			Thread: "thread:wire",
		}
		if err := adapterConn.WriteJSON(hello); err != nil {
			t.Fatal(err)
		}
		rawAck, err := adapterConn.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		var ack ipc.HelloAckMsg
		if err := json.Unmarshal(rawAck, &ack); err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(ack.AcceptedCapabilities, ipc.CapabilityT3Queued) {
			t.Fatalf("HelloAck did not accept %s: %v", ipc.CapabilityT3Queued, ack.AcceptedCapabilities)
		}

		// Attach topic via the real IPC connection and send OpT3Queued over the wire.
		tid := t3TestTopic.TopicID
		if err := adapterConn.WriteJSON(ipc.AttachReq{Op: ipc.OpAttach, Channel: "telegram", ChatID: t3TestTopic.ChatID, TopicID: &tid, Steal: true}); err != nil {
			t.Fatal(err)
		}
		if _, err := adapterConn.ReadFrame(); err != nil {
			t.Fatal(err)
		}
		before := len(x.ch.sendRepliesSnapshot())
		route := ipc.RouteID("telegram", t3TestTopic.ChatID, topicPointer(t3TestTopic))
		if err := adapterConn.WriteJSON(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route, RunID: "run:42", Preview: "over wire", Count: 1}); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, "wire OpT3Queued card sent", func() bool { return len(x.ch.sendRepliesSnapshot()) > before })
		sent := x.ch.sendRepliesSnapshot()[len(x.ch.sendRepliesSnapshot())-1]
		if sent.Text != "⏳ Queued: “over wire”" {
			t.Fatalf("wire card text = %q", sent.Text)
		}
	})
}

func TestWaitingCardNeverShownInGuestChatOrNonTelegram(t *testing.T) {
	x := withSteps(t, nil)
	holder, _ := x.Routes.Holder(t3TestTopic)
	route := ipc.RouteID("telegram", t3TestTopic.ChatID, topicPointer(t3TestTopic))

	// Guest group: never post a waiting card.
	x.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
	before := len(x.ch.sendRepliesSnapshot())
	raw, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route, RunID: "run:2", Count: 1})
	x.handleT3Queued(holder, raw)
	time.Sleep(50 * time.Millisecond)
	if len(x.ch.sendRepliesSnapshot()) != before {
		t.Fatalf("guest chat received waiting card: %+v", x.ch.sendRepliesSnapshot()[before:])
	}

	// Non-telegram (web) route: never post a waiting card.
	webRoute := RouteKey{Channel: "web", ChatID: 1}
	x.Routes.Claim(webRoute, holder)
	rawWeb, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: ipc.RouteID("web", 1, nil), RunID: "run:2", Count: 1})
	x.handleT3Queued(holder, rawWeb)
	time.Sleep(50 * time.Millisecond)
	if len(x.ch.sendRepliesSnapshot()) != before {
		t.Fatalf("web chat received waiting card: %+v", x.ch.sendRepliesSnapshot()[before:])
	}
}

func TestWaitingCardRespectsSleepAndNowWaitsWhileAsleep(t *testing.T) {
	x := withSteps(t, nil)
	holder, _ := x.Routes.Holder(t3TestTopic)
	route := ipc.RouteID("telegram", t3TestTopic.ChatID, topicPointer(t3TestTopic))

	var asked ipc.T3Request
	x.answer = func(req ipc.T3Request) ipc.T3Answer {
		asked = req
		return ipc.T3Answer{Text: "🗑 Taken out. The agent won't get it."}
	}

	before := len(x.ch.sendRepliesSnapshot())
	raw, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route, RunID: "run:2", Count: 1})
	x.handleT3Queued(holder, raw)
	waitUntil(t, "waiting card", func() bool { return len(x.ch.sendRepliesSnapshot()) > before })
	card := x.ch.sendRepliesSnapshot()[len(x.ch.sendRepliesSnapshot())-1]

	if _, err := x.putToSleep(holder); err != nil {
		t.Fatal(err)
	}

	// /now must NOT bypass /sleep.
	nowIn := messageFrom(guestTestGroup, guestTestOwner, 50, "/now urgent")
	nowIn.TopicID = topicPointer(t3TestTopic)
	if done, _ := x.passesAsleep(t3TestTopic, nowIn); done {
		t.Fatal("/now bypassed /sleep")
	}

	// Tapping Steer now while asleep refuses without calling T3SendNow.
	if alert := x.tap(card, t3PickNow); !strings.Contains(alert, "sleeps") || asked.Action != "" {
		t.Errorf("tap now while asleep: alert=%q asked=%+v", alert, asked)
	}

	// Tapping Cancel while asleep still cancels cleanly.
	x.tap(card, t3PickOut)
	x.waitForCard(t, "🗑 Taken out. The agent won't get it.")
	if asked.Action != ipc.T3TakeOut || asked.Item != "run:2" {
		t.Errorf("cancel while asleep asked %+v", asked)
	}
}

func TestWaitingCardOrderedStopAfterAdapterEnds(t *testing.T) {
	for _, endFirst := range []bool{false, true} {
		name := "adapter still connected"
		if endFirst {
			name = "adapter ended first (production teardown order)"
		}
		t.Run(name, func(t *testing.T) {
			x, gate := withGatedSteps(t)
			x.Routes.Release(t3TestTopic, 71)
			be, ae := net.Pipe()
			handled := make(chan struct{})
			go func() {
				x.HandleConn(be)
				close(handled)
			}()
			c := ipc.NewConn(ae)
			hello := struct {
				ipc.HelloMsg
				Thread string `json:"thread"`
			}{
				HelloMsg: ipc.HelloMsg{
					Op:              ipc.OpHello,
					CLI:             "t3",
					PID:             os.Getpid(),
					CWD:             "/work",
					Capabilities:    []string{ipc.CapabilityThreads, ipc.CapabilityRoutes, ipc.CapabilityT3Queued},
					ProtocolVersion: ipc.ProtocolVersion,
				},
				Thread: "thread:stop-order",
			}
			if err := c.WriteJSON(hello); err != nil {
				t.Fatal(err)
			}
			if _, err := c.ReadFrame(); err != nil {
				t.Fatal(err)
			}
			tid := t3TestTopic.TopicID
			if err := c.WriteJSON(ipc.AttachReq{Op: ipc.OpAttach, Channel: "telegram", ChatID: t3TestTopic.ChatID, TopicID: &tid, Steal: true}); err != nil {
				t.Fatal(err)
			}
			if _, err := c.ReadFrame(); err != nil {
				t.Fatal(err)
			}
			go func() {
				for {
					if _, err := c.ReadFrame(); err != nil {
						return
					}
				}
			}()
			qMsg := ipc.T3QueuedMsg{
				Op:      ipc.OpT3Queued,
				Chat:    ipc.RouteID("telegram", t3TestTopic.ChatID, topicPointer(t3TestTopic)),
				RunID:   "run:1",
				Preview: "queued before stop",
				Count:   1,
			}
			if err := c.WriteJSON(qMsg); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, "card registered", func() bool {
				x.t3.cardsMu.Lock()
				defer x.t3.cardsMu.Unlock()
				return x.t3.queuedCards[t3TestTopic] != nil
			})

			var dismissed atomic.Bool
			gate.mu.Lock()
			gate.onEdit = func(int64, int64, string) {
				time.Sleep(250 * time.Millisecond)
				dismissed.Store(true)
			}
			gate.mu.Unlock()

			if endFirst {
				_ = ae.Close()
				<-handled
			} else {
				defer func() {
					_ = ae.Close()
					<-handled
				}()
			}

			x.ShutdownWithin(2 * time.Second)
			if !dismissed.Load() {
				t.Fatal("ShutdownWithin returned before waiting card cleanup finished")
			}
		})
	}
}

func TestWaitingCardDisconnectDoesNotCancelNewThread(t *testing.T) {
	x, _ := withGatedSteps(t)
	route := ipc.RouteID("telegram", t3TestTopic.ChatID, topicPointer(t3TestTopic))
	stubA, _ := x.Routes.Holder(t3TestTopic)
	stubB := connectedT3Stub(t, 72, "thread:2")

	// Thread A registers a waiting card.
	rawA, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route, RunID: "run:1", Preview: "from A", Count: 1})
	x.handleT3Queued(stubA, rawA)
	waitUntil(t, "thread A card registered", func() bool {
		x.t3.cardsMu.Lock()
		defer x.t3.cardsMu.Unlock()
		return x.t3.queuedCards[t3TestTopic] != nil
	})

	// Disable presence handler and hold the per-chat lock so B's update is accepted
	// (bumping gen & queuedBy to thread:2) while A's card is still in queuedCards.
	x.Routes.SetPresenceChangeHandler(nil)
	x.Routes.Release(t3TestTopic, stubA.ConnID)
	x.Routes.Claim(t3TestTopic, stubB)

	mu := x.queuedLock(t3TestTopic)
	mu.Lock()
	rawB, _ := json.Marshal(ipc.T3QueuedMsg{Op: ipc.OpT3Queued, Chat: route, RunID: "run:2", Preview: "from B", Count: 1})
	x.handleT3Queued(stubB, rawB)

	// Thread A disconnects while B's goroutine is still waiting for mu (so A's card
	// is still in queuedCards): A's cleanup must NOT bump gen or cancel B's pending update.
	stubA.MarkDisconnected()
	x.clearQueuedCardsForStub(stubA)
	mu.Unlock()

	waitUntil(t, "thread B card registered", func() bool {
		x.t3.cardsMu.Lock()
		defer x.t3.cardsMu.Unlock()
		c := x.t3.queuedCards[t3TestTopic]
		return c != nil && c.thread == "thread:2"
	})
}
