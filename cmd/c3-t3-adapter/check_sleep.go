package main

import (
	"errors"
	"slices"
	"strings"
	"time"
)

// waitForAsleep waits until the sleep line replaces the previous one in place and deletes it.
func (l *lab) waitForAsleep(topic int64, from int, want string) error {
	return l.waitFor("the sleep line says "+want, func() bool {
		texts := l.bot.Texts(topic)
		if len(texts) < from {
			return false
		}
		asleep, matched := 0, false
		for _, text := range texts[from:] {
			if strings.HasPrefix(text, "😴 Asleep.") {
				asleep++
				matched = matched || strings.HasPrefix(text, want)
			}
		}
		return asleep == 1 && matched
	})
}

// checkSleep puts a thread to sleep during a turn: that goes on, and what is written meanwhile waits for the button.
func (l *lab) checkSleep() error {
	if err := l.startSleep(1, 10, "BEFORE"); err != nil {
		return err
	}
	l.bot.Says(1, "/sleep")
	if err := l.expect(1, "😴 Asleep."); err != nil {
		return err
	}
	asleepFrom := len(l.expected[1]) - 1
	runs := l.runs(1)
	l.bot.Says(1, "Reply with exactly: FIRST")
	if err := l.waitForAsleep(1, asleepFrom, "😴 Asleep. 1 message waits here"); err != nil {
		return err
	}
	l.expected[1] = append(l.expected[1], "BEFORE")
	if err := l.waitFor("the topic gets BEFORE", func() bool {
		texts := l.bot.Texts(1)
		if len(texts) < len(l.expected[1]) {
			return false
		}
		return slices.ContainsFunc(texts[asleepFrom:], func(text string) bool { return strings.HasPrefix(text, "BEFORE") })
	}); err != nil {
		return err
	}
	l.bot.Says(1, "Reply with exactly: SECOND")
	if err := l.waitForAsleep(1, asleepFrom, "😴 Asleep. 2 messages wait here"); err != nil {
		return err
	}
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
	asleepFrom := len(l.expected[1]) - 1
	runs := l.runs(1)
	l.bot.Says(1, "Reply with exactly: MODELASLEEP")
	if err := l.waitForAsleep(1, asleepFrom, "😴 Asleep. 1 message waits here"); err != nil {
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
