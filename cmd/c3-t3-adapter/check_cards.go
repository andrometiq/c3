package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/t3"
)

// checkCards has T3 ask before every command, and answers in the chat, in T3, and with a message.
func (l *lab) checkCards() error {
	if err := l.setMode("approval-required"); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(l.ctx)
	defer cancel()
	if l.plugin == "" {
		go func() { // without C3's hooks T3 asks before C3's own tools too; only its window can allow those
			for ctx.Err() == nil {
				_ = l.acceptInT3("mcp__")
				time.Sleep(500 * time.Millisecond)
			}
		}()
	}
	for _, step := range []struct {
		file   string
		answer func() error
		ending string
		reply  string
	}{
		{"allowed", func() error { return l.bot.Taps(1, "Allow") }, "✅ Allowed ·", "RAN-allowed"},
		{"denied", func() error { return l.bot.Taps(1, "Deny") }, "❌ Denied ·", "REFUSED-denied"},
		{"desk", func() error { return l.acceptInT3("touch desk") }, "✅ Allowed in T3 Code ·", "RAN-desk"},
		{"message", func() error { l.bot.Says(1, "/now Never mind that. Reply with exactly: INSTEAD."); return nil }, "⏹ A message came instead, not run ·", "INSTEAD"},
	} {
		command := "touch " + step.file
		card := l.commandCard(command)
		l.bot.Says(1, "Run exactly `"+command+"` with the Bash tool, once. Then reply with exactly RAN-"+step.file+" if it ran, or exactly REFUSED-"+step.file+" if it was refused. Try nothing else.")
		err := errors.Join(l.sees(card...), step.answer(), l.sees(append(card, step.ending)...), l.sees(step.reply))
		if err != nil {
			return fmt.Errorf("%s: %w", step.file, err)
		}
		if _, err := os.Stat(l.path("work", step.file)); (err == nil) != strings.HasPrefix(step.reply, "RAN") {
			return fmt.Errorf("%s: the command ran, or didn't: %v", step.file, err)
		}
	}
	if l.plugin != "" {
		if err := l.checkOtherTools(); err != nil {
			return err
		}
		if err := l.checkOwnTools(); err != nil {
			return err
		}
	}
	l.bot.Says(1, "Ask me with your own AskUserQuestion tool, not with C3's, whether I want tea or coffee. Then reply with exactly the one word that I answered.")
	if err := l.sees("Or write your own answer here."); err != nil {
		return err
	}
	time.Sleep(2 * time.Second) // as a person would: what comes in the second of the question is no answer
	l.bot.Says(1, "Cocoa")
	if err := errors.Join(l.sees("💬 Answered by a message here"), l.sees("Cocoa")); err != nil {
		return err
	}
	l.bot.Says(1, "Ask me with your own AskUserQuestion tool again, whether I want rice or bread. Then reply with exactly PASSED if I skipped the question, or exactly PICKED if I didn't.")
	return errors.Join(l.taps("Skip"), l.sees("⏭ Skipped"), l.sees("PASSED"), l.setMode("auto"), l.catchUp())
}

// taps waits for a button in topic 1 and taps it.
func (l *lab) taps(label string) error {
	return l.waitFor("the button "+label, func() bool { return l.bot.Taps(1, label) == nil })
}

// commandCard is what the card of a shell command says; C3's hooks for Claude tell all that the shell is given.
func (l *lab) commandCard(command string) []string {
	if l.plugin == "" {
		return []string{"🔐 Permission: run this command\n\ncommand:\n│ " + command + "\n", leastText + sandboxText}
	}
	return []string{"🔐 Permission: Bash\n\nIn: " + l.path("work") + "\n", "command:\n│ " + command + "\n"}
}

// checkOtherTools allows and denies file changes in the chat, and allows a command that is too long for a card.
func (l *lab) checkOtherTools() error {
	numbers := []string{}
	for i := range 800 {
		numbers = append(numbers, fmt.Sprint(i+1))
	}
	for _, step := range []struct {
		ask    string
		card   []string
		tap    string
		ending string
		reply  string
		file   string
		want   string
	}{
		{"Create the file bird.txt with your Write tool, not with Bash. Its whole text is HERON, without a line break. Then reply with exactly WROTE if it worked, or exactly NOT-WROTE if it was refused.",
			[]string{"🔐 Permission: Write\n\nIn: " + l.path("work") + "\n", "content:\n│ HERON"}, "Allow", "✅ Allowed ·", "WROTE", "bird.txt", "HERON"},
		{"Change HERON to STORK in bird.txt with your Edit tool, not with Bash. Then reply with exactly EDITED if it worked, or exactly NOT-EDITED if it was refused. Try nothing else.",
			[]string{"🔐 Permission: Edit\n\nIn: " + l.path("work") + "\n", "old_string:\n│ HERON\n", "new_string:\n│ STORK"}, "Deny", "❌ Denied ·", "NOT-EDITED", "bird.txt", "HERON"},
		{"Run one command with the Bash tool: a `cat > long.txt` with a here-document that holds the numbers from 1 to 800, each on a line of its own. Write out every number in the command itself; no seq and no loop. Then reply with exactly LONG if it ran, or exactly NOT-LONG if it was refused.",
			[]string{"🔐 Permission: Bash\n\nIn: " + l.path("work") + "\n", "All of it is in the file above, c3-permission-", "Read it before you allow."}, "Allow", "✅ Allowed ·", "LONG", "long.txt", strings.Join(numbers, "\n")},
	} {
		l.bot.Says(1, step.ask)
		err := errors.Join(l.sees(step.card...), l.bot.Taps(1, step.tap), l.sees(append(step.card, step.ending)...), l.sees(step.reply))
		if err != nil {
			return fmt.Errorf("%s: %w", step.reply, err)
		}
		if data, err := os.ReadFile(l.path("work", step.file)); err != nil || strings.TrimSpace(string(data)) != step.want {
			return fmt.Errorf("%s: the file holds %q: %v", step.reply, data, err)
		}
	}
	for _, item := range l.view(1).items {
		if item.Type != "file_change" {
			continue
		}
		var got struct{ Item t3.TurnItem } // C3 asks for what the stream leaves out of a change
		if err := l.client.Call(l.ctx, "orchestration.getTurnItem", map[string]any{"threadId": l.threads[0], "itemId": item.ID}, &got); err != nil || got.Item.ID != item.ID {
			return fmt.Errorf("T3 tells of the change %s: %+v, %v", item.ID, got.Item, err)
		}
		return nil
	}
	return errors.New("T3 shows no file change")
}

// checkOwnTools has C3's own tools run without a question, one that sends a file too, and a file that C3 fetched open.
func (l *lab) checkOwnTools() error {
	const reply = "mcp__" + t3.ToolServer + "__reply"
	if err := os.WriteFile(l.path("work", "heron.txt"), []byte("HERON"), 0o600); err != nil {
		return err
	}
	l.bot.Says(1, "Call C3's reply tool once, with the text FILE and in media the document "+l.path("work", "heron.txt")+". Do nothing else.")
	if err := l.waitFor("the chat gets the file", func() bool { return slices.Contains(l.bot.Texts(1), "FILE") }); err != nil {
		return err
	}
	l.bot.Sends(1, "Leave this file unopened, and reply with exactly: GOT", "egret.txt", "EGRET")
	if err := l.sees("GOT"); err != nil {
		return err
	}
	l.bot.Says(1, "Now call C3's download_attachment tool with the file_id egret.txt, open exactly the path that it returns with the Read tool, and reply with exactly the word that the file holds.")
	if err := l.sees("EGRET"); err != nil {
		return err
	}
	items := l.view(1).items
	shown := map[string]bool{}
	for _, call := range items {
		if call.Type != "dynamic_tool" || !strings.Contains(call.ToolName, t3.ToolServer) && call.ToolName != "Read" {
			continue
		}
		isFetched := strings.Contains(string(call.Input), l.path("cache", "c3"))
		isAsked := false
		for _, item := range items {
			isAsked = isAsked || item.Type == "approval_request" && item.NativeItemRef == call.NativeItemRef
		}
		if isAsked && (call.ToolName != "Read" || isFetched) {
			return fmt.Errorf("T3 asked before %s: %v, %s", call.ToolName, isAsked, call.Input)
		}
		shown[call.ToolName] = shown[call.ToolName] || call.ToolName != "Read" || isFetched
	}
	if !shown[reply] || !shown["Read"] {
		return fmt.Errorf("the agent didn't do as told: %v", shown)
	}
	return nil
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

// sees waits until the chat has one message with all the texts, or one that was changed into it. An agent asked to say
// something may say more, so these steps don't count messages.
func (l *lab) sees(texts ...string) error {
	return l.waitFor(fmt.Sprintf("the chat shows %q", texts), func() bool {
		data, _ := os.ReadFile(l.path("bot.log"))
		for line := range bytes.Lines(data) {
			var call struct {
				Method string
				Fields map[string]string
			}
			isIn := func(text string) bool { return strings.Contains(call.Fields["text"], text) }
			if json.Unmarshal(line, &call) == nil && allOf(texts, isIn) {
				return true
			}
		}
		return false
	})
}
