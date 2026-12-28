package main

import (
	"errors"
	"time"
)

// checkSleep puts a thread to sleep during a turn: that goes on, and what is written meanwhile waits for the button.
func (l *lab) checkSleep() error {
	if err := l.startSleep(1, 10, "BEFORE"); err != nil {
		return err
	}
	l.bot.Says(1, "/sleep")
	if err := l.expect(1, "😴 Asleep."); err != nil {
		return err
	}
	runs := l.runs(1)
	l.bot.Says(1, "Reply with exactly: FIRST")
	if err := errors.Join(l.expect(1, "😴 Asleep."), l.expect(1, "BEFORE")); err != nil {
		return err
	}
	l.bot.Says(1, "Reply with exactly: SECOND")
	time.Sleep(3 * time.Second)
	if l.runs(1) != runs {
		return errors.New("a turn began while the thread slept")
	}
	return errors.Join(l.bot.Taps(1, "☀️ Wake"), l.expectInTurn(1, "FIRST", "SECOND"))
}

// checkModelAsleep changes the model while the thread sleeps and a message waits, without waking it, then wakes it.
func (l *lab) checkModelAsleep() error {
	l.bot.Says(1, "/sleep")
	if err := l.expect(1, "😴 Asleep."); err != nil {
		return err
	}
	runs := l.runs(1)
	l.bot.Says(1, "Reply with exactly: MODELASLEEP")
	if err := l.expect(1, "😴 Asleep. 1 message waits here"); err != nil {
		return err
	}
	l.bot.Says(1, "/model")
	if err := l.expect(1, "Which model for this thread?"); err != nil {
		return err
	}
	if err := errors.Join(l.bot.Taps(1, "Haiku"), l.expect(1, "This thread now uses")); err != nil {
		return err
	}
	time.Sleep(2 * time.Second)
	if l.runs(1) != runs {
		return errors.New("a turn began while the thread slept")
	}
	return errors.Join(l.bot.Taps(1, "☀️ Wake"), l.expect(1, "MODELASLEEP"))
}
