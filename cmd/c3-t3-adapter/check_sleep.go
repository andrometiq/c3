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
