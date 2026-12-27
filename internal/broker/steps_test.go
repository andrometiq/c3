package broker

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// withSteps is a topic whose thread's agent did these things. The one that is asked for alone comes as whole.
func withSteps(t *testing.T, whole func() ipc.T3Step, steps ...ipc.T3Step) *commandsTest {
	t.Helper()
	x := &commandsTest{newSessionTest(t), ipc.AgentStatus{}}
	x.Routes.Claim(t3TestTopic, &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 71, Thread: "thread:1"})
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
