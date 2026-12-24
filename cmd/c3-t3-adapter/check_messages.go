package main

import (
	"errors"
	"fmt"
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
