package main

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// queued tells whether a message waits in the queue of a topic's thread, and whether T3 holds it back.
func (l *lab) queued(topic int64) (isWaiting, isHeld bool) {
	for _, run := range l.view(topic).runs {
		if run.Status == "queued" {
			isWaiting, isHeld = true, isHeld || run.QueueHeld
		}
	}
	return isWaiting, isHeld
}

func (l *lab) waitForQueued(topic int64) error {
	return l.waitFor("a message waits in T3's queue", func() bool { isWaiting, _ := l.queued(topic); return isWaiting })
}

// expectInTurn waits until a topic got words, one after the other. How many messages the agent makes of them is its
// own choice, as one can go into the turn of the one before.
func (l *lab) expectInTurn(topic int64, words ...string) error {
	before := len(l.expected[topic])
	var got []string
	err := l.waitFor(fmt.Sprintf("topic %d gets %q", topic, words), func() bool {
		got = l.bot.Texts(topic)[before:]
		rest := strings.Join(got, "\n")
		for _, word := range words {
			_, after, isIn := strings.Cut(rest, word)
			if !isIn {
				return false
			}
			rest = after
		}
		return l.atWork(topic) == ""
	})
	l.expected[topic] = append(l.expected[topic], got...)
	if err != nil {
		return fmt.Errorf("%w; it got %q", err, got)
	}
	return nil
}

const heldLine = "What was still waiting is held back, because "

// checkStillHeld gives T3 a moment in which nothing may start.
func (l *lab) checkStillHeld(topic int64) error {
	time.Sleep(3 * time.Second)
	if _, isHeld := l.queued(topic); !isHeld {
		return errors.New("the message went on by itself")
	}
	return nil
}

func (l *lab) checkHeld() error {
	if err := l.startSleep(1, 100, "NEVER"); err != nil {
		return err
	}
	l.bot.Says(1, "/new Reply with exactly: SECOND")
	if err := l.waitForQueued(1); err != nil {
		return err
	}
	l.bot.Says(1, "/stop")
	if err := errors.Join(l.expect(1, "Stopped."), l.expect(1, heldLine+"the turn was stopped"), l.checkStillHeld(1)); err != nil {
		return err
	}
	l.bot.Says(1, "Reply with exactly: THIRD")
	return l.expectInTurn(1, "SECOND", "THIRD")
}

// inQueue are the runs that wait in T3 for topic 1.
func (l *lab) inQueue() (runs []string) {
	for id, run := range l.view(1).runs {
		if run.Status == "queued" {
			runs = append(runs, id)
		}
	}
	return runs
}

// checkSendAll has one tap on the waiting card send three messages into the turn at work, the first with a file. The agent
// can only answer right if it has them all, in order.
func (l *lab) checkSendAll() error {
	err := l.startSleep(1, 40, "RESTED")
	for i, say := range []func(){
		func() { l.bot.Sends(1, "The first word is in this file.", "first.txt", "KESTREL") },
		func() { l.bot.Says(1, "The second word is PLOVER.") },
		func() {
			l.bot.Says(1, "Once the command has ended, reply with the first word and then the second one, and nothing else.")
		},
	} {
		say()
		err = errors.Join(err, l.waitFor("the message waits", func() bool { return len(l.inQueue()) > i }))
	}
	waiting := l.inQueue()
	if err = errors.Join(err, l.taps("Steer all now (3)"), l.sees("✅ Sending all 3 queued messages into the turn at work."),
		l.waitFor("the queue is empty", func() bool { return len(l.inQueue()) == 0 }), l.expectInTurn(1, "KESTREL", "PLOVER"), l.catchUp()); err != nil {
		return err
	}
	for _, id := range waiting {
		if status := l.view(1).runs[id].Status; status != "cancelled" {
			return fmt.Errorf("a message got a turn of its own: %s is %s", id, status)
		}
	}
	if l.bot.Shows(1, "Steer") {
		return errors.New("a waiting card is left")
	}
	return nil
}

// checkWaiting has messages wait in T3's queue behind one that starts a fresh session. One goes into the turn at work, two go
// away, and one begins a turn.
func (l *lab) checkWaiting() error {
	inQueue := func() int { return len(l.inQueue()) }
	err := l.startSleep(1, 100, "NEVER")
	for i, text := range []string{"/new Say WALRUS.", "Say PELICAN too.", "Say OTTER.", "Say LYNX."} {
		l.bot.Says(1, text)
		err = errors.Join(err, l.waitFor("the message waits", func() bool { return inQueue() > i }))
	}
	for i, step := range [][3]string{{"WALRUS", "Take it out", "🗑 Taken out."}, {"PELICAN", "Send it now", "✅ It goes into the turn at work."}, {"OTTER", "Take it out", "🗑 Taken out."}, {"LYNX", "Send it now", "✅ Its turn begins."}} {
		if step[0] == "LYNX" {
			l.bot.Says(1, "/stop")
			err = errors.Join(err, l.waitFor("the turn ends", func() bool {
				return !slices.ContainsFunc(slices.Collect(maps.Values(l.view(1).runs)), isAtWork)
			}), l.checkStillHeld(1))
		}
		if err = errors.Join(err, l.waitFor("the messages wait", func() bool { return inQueue() >= 4-i })); err != nil {
			return err
		}
		l.bot.Says(1, "/t3 waiting")
		err = errors.Join(l.taps("Say "+step[0]), l.sees("<b>Message</b>", "<code>Say "+step[0]), l.taps(step[1]), l.sees(step[2]))
	}
	return errors.Join(err, l.waitFor("the queue is empty", func() bool { return inQueue() == 0 }), l.catchUp())
}

func (l *lab) checkAfterNew() error {
	if err := l.startSleep(1, 10, "OLD"); err != nil {
		return err
	}
	l.bot.Says(1, "/new The word is PLUM. Reply with exactly: FRESH")
	l.bot.Says(1, "Reply with exactly the word that I told you just now.")
	return l.expectInTurn(1, "OLD", "FRESH", "PLUM")
}

func (l *lab) checkFullAccess() error {
	if err := l.makeThread(5, map[string]string{"instanceId": "claudeAgent", "model": checkModel}, "full-access"); err != nil {
		return err
	}
	if err := errors.Join(l.write(5, "Run `sleep 40; echo over` with the Bash tool, in the foreground, and when it ended reply with exactly: DESK"), l.waitForCommand(5)); err != nil {
		return err
	}
	if err := l.pick(5, "Continue a thread", "check 5"); err != nil {
		return err
	}
	l.bot.Says(5, "Reply with exactly: GUARDED")
	if err := l.expect(5, "This thread has full access, and T3 doesn't change that while it works."); err != nil {
		return err
	}
	if l.atWork(5) == "" {
		return errors.New("the turn was over too early to show anything")
	}
	if err := errors.Join(l.expect(5, nowAutoText), l.expect(5, "GUARDED")); err != nil {
		return err
	}
	if mode := l.view(5).thread.RuntimeMode; mode != "auto" {
		return fmt.Errorf("the thread is in mode %q", mode)
	}
	return nil
}

func (l *lab) hasMode(topic int64, want string) error {
	return l.waitFor(fmt.Sprintf("topic %d has the mode %s", topic, want), func() bool { return l.view(topic).thread.RuntimeMode == want })
}

// withoutClaudesAuto has Claude Code ask for every command on T3's Auto, but not for C3's tools.
func (l *lab) withoutClaudesAuto() (putBack func(), err error) {
	settings := l.path("work", ".claude", "settings.local.json")
	return func() { _ = os.Remove(settings) }, errors.Join(os.MkdirAll(filepath.Dir(settings), 0o700),
		writeJSON(settings, map[string]any{"permissions": map[string]any{"disableAutoMode": "disable", "allow": []string{"mcp__c3_t3"}}}))
}

// checkKeep has the owner tap keepButton during a turn, and the next message brings it back. Claude's own Auto
// allows what looks harmless, so it is off here: T3 then asks for every command, and with full access for none. C3's own
// tools may run. Codex's stand-in model runs no commands.
func (l *lab) checkKeep() error {
	mode, isIdle := l.hasMode, l.isIdle
	setInT3 := func(topic int64, want string) error {
		return errors.Join(isIdle(topic), l.dispatch(topic, "thread.runtime-mode.set", map[string]any{"runtimeMode": want}), mode(topic, want))
	}
	putBack, err := l.withoutClaudesAuto()
	if err != nil {
		return err
	}
	defer putBack()
	if err := setInT3(5, "full-access"); err != nil {
		return err
	}
	run := func(name string) (command string) {
		command = "touch " + l.path(name)
		l.bot.Says(5, "Run exactly `"+command+"` with the Bash tool, once. Then reply with exactly: RAN-"+name)
		return command
	}
	command := run("asked")
	if err := errors.Join(l.expect(5, nowAutoText), l.expect(5, l.commandCard(command)[0]), l.bot.Taps(5, keepButton), l.expect(5, keptText), mode(5, "auto")); err != nil {
		return err
	}
	if _, err := os.Stat(l.path("asked")); err == nil {
		return errors.New("the command ran before the owner allowed it")
	}
	if err := errors.Join(l.bot.Taps(5, "Allow"), l.expect(5, "RAN-asked"), isIdle(5), mode(5, "auto")); err != nil {
		return err
	}
	run("kept")
	if err := errors.Join(l.expect(5, "RAN-kept"), mode(5, "full-access")); err != nil { // a card would come before that
		return err
	}
	for _, name := range []string{"asked", "kept"} {
		if _, err := os.Stat(l.path(name)); err != nil {
			return err
		}
	}
	if l.codex == "" {
		return nil
	}
	if err := setInT3(3, "full-access"); err != nil {
		return err
	}
	l.bot.Says(3, "CALL LOWERED")
	if err := errors.Join(l.expect(3, nowAutoText), l.expect(3, "LOWERED"), l.bot.Taps(3, keepButton), l.expect(3, keptText), isIdle(3), mode(3, "auto")); err != nil {
		return err
	}
	l.bot.Says(3, "CALL KEPT")
	return errors.Join(l.expect(3, "KEPT"), mode(3, "full-access"), setInT3(3, "auto"))
}

func (l *lab) checkQueueAfterRestart() error {
	if err := l.startSleep(1, 10, "RESUMED"); err != nil {
		return err
	}
	l.bot.Says(1, "/new Reply with exactly: QUEUED")
	if err := l.waitForQueued(1); err != nil {
		return err
	}
	if err := errors.Join(l.t3.stop(), l.startT3()); err != nil {
		return err
	}
	l.expected[1] = append(l.expected[1], "", "") // the line and the answer, whichever is first
	count := len(l.expected[1])
	if err := l.waitFor("the turn goes on and the chat is told", func() bool { return len(l.bot.Texts(1)) >= count }); err != nil {
		return err
	}
	got := strings.Join(l.bot.Texts(1)[count-2:], "\n")
	if !strings.Contains(got, heldLine+"T3 restarted") || !strings.Contains(got, "RESUMED") {
		return fmt.Errorf("topic 1 got %q", got)
	}
	if err := l.checkStillHeld(1); err != nil {
		return err
	}
	l.bot.Says(1, "Reply with exactly: NEXT")
	return l.expectInTurn(1, "QUEUED", "NEXT")
}

// checkDeletedMeanwhile ends with topic 5's thread.
func (l *lab) checkDeletedMeanwhile() error {
	if l.threads[4] == "" {
		return errors.New("this step needs the one with full access")
	}
	if err := errors.Join(l.broker.stop(), l.dispatch(5, "thread.delete", nil), l.startBroker(), l.expect(5, "This T3 thread was deleted.")); err != nil {
		return err
	}
	return l.waitFor("C3 forgot the thread", func() bool { return l.states().threads[l.threads[4]] == nil })
}
