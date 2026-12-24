package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
)

const cardStart = "🔐 Permission: run this command\n\n"

// checkCards has T3 ask before every command, and answers in the chat, in T3, and with a message.
func (l *lab) checkCards() error {
	if err := l.setMode("approval-required"); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(l.ctx)
	defer cancel()
	go func() { // T3 asks before C3's own tools too; only its window can allow those
		for ctx.Err() == nil {
			_ = l.acceptInT3("mcp__")
			time.Sleep(500 * time.Millisecond)
		}
	}()
	for _, step := range []struct {
		file   string
		answer func() error
		ending string
		reply  string
	}{
		{"allowed", func() error { return l.bot.Taps(1, "Allow") }, "✅ Allowed ·", "RAN-allowed"},
		{"denied", func() error { return l.bot.Taps(1, "Deny") }, "❌ Denied ·", "REFUSED-denied"},
		{"desk", func() error { return l.acceptInT3("touch desk") }, "✅ Allowed in T3 Code ·", "RAN-desk"},
		{"message", func() error { l.bot.Says(1, "Never mind that. Reply with exactly: INSTEAD."); return nil }, "⏹ A message came instead, not run ·", "INSTEAD"},
	} {
		command := "touch " + step.file
		l.bot.Says(1, "Run exactly `"+command+"` with the Bash tool, once. Then reply with exactly RAN-"+step.file+" if it ran, or exactly REFUSED-"+step.file+" if it was refused. Try nothing else.")
		err := errors.Join(l.sees(cardStart+command), step.answer(), l.sees(cardStart+command+"\n\n"+step.ending), l.sees(step.reply))
		if err != nil {
			return fmt.Errorf("%s: %w", step.file, err)
		}
		if _, err := os.Stat(l.path("work", step.file)); (err == nil) != strings.HasPrefix(step.reply, "RAN") {
			return fmt.Errorf("%s: the command ran, or didn't: %v", step.file, err)
		}
	}
	l.bot.Says(1, "Ask me with your own AskUserQuestion tool, not with C3's, whether I want tea or coffee. Then reply with exactly the one word that I answered.")
	if err := l.sees("Or write your own answer here."); err != nil {
		return err
	}
	time.Sleep(2 * time.Second) // as a person would: what comes in the second of the question is no answer
	l.bot.Says(1, "Cocoa")
	return errors.Join(l.sees("💬 Answered by a message here"), l.sees("Cocoa"), l.setMode("auto"), l.catchUp())
}

// catchUp lets the steps after these count on from here.
func (l *lab) catchUp() error {
	err := l.waitFor("the turn ends", func() bool { return l.atWork(1) == "" })
	time.Sleep(2 * time.Second)
	l.expected[1] = l.bot.Texts(1)
	return err
}

// setMode changes how freely thread 1 may work. T3 refuses that until the turn is over.
func (l *lab) setMode(mode string) error {
	return l.waitFor("T3 takes the mode "+mode, func() bool {
		return l.dispatch(1, "thread.runtime-mode.set", map[string]any{"runtimeMode": mode}) == nil
	})
}

// acceptInT3 allows, as T3's window does, what is asked with words that begin so.
func (l *lab) acceptInT3(prompt string) error {
	for _, item := range l.view(1).items {
		if item.Type == "approval_request" && item.Status == "waiting" && strings.HasPrefix(item.Prompt, prompt) {
			return l.dispatch(1, "runtime-request.respond", map[string]any{"requestId": item.RequestID, "decision": "accept"})
		}
	}
	return errors.New("T3 shows no open approval")
}

// sees waits until the chat has a message with a text, or one that was changed into it. An agent asked to say
// something may say more, so these steps don't count messages.
func (l *lab) sees(text string) error {
	return l.waitFor("the chat shows "+text, func() bool {
		data, _ := os.ReadFile(l.path("bot.log"))
		for line := range bytes.Lines(data) {
			var call struct {
				Method string
				Fields map[string]string
			}
			if json.Unmarshal(line, &call) == nil && strings.Contains(call.Fields["text"], text) {
				return true
			}
		}
		return false
	})
}
