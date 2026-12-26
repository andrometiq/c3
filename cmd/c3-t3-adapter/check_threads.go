package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
)

// opensPage opens the page "This thread" of a new /t3 card in a topic.
func (l *lab) opensPage(topic int64) error {
	l.bot.Says(topic, "/t3")
	shows := func(label string) error {
		return l.waitFor("/t3 shows "+label, func() bool { return l.bot.Shows(topic, label) })
	}
	return errors.Join(shows("This thread"), l.tap(topic, "This thread"), shows("Let go of this chat"))
}

// checkThisThread restarts the agent of topic 1's thread, at rest and at work, then has the thread let go of the topic
// and gives it back.
func (l *lab) checkThisThread() error {
	hasNoAgent := func() error {
		return l.waitFor("the agent's process is gone", func() bool {
			agents, err := l.agents(1)
			return err == nil && len(agents) == 0
		})
	}
	l.bot.Says(1, "Remember the word HERONRY, and reply with exactly: NOTED")
	if err := errors.Join(l.expect(1, "NOTED"), l.isIdle(1), l.opensPage(1), l.sees("“check 1” · work"), l.tap(1, "Restart the agent"),
		l.sees(restartedText), hasNoAgent()); err != nil {
		return err
	}
	l.bot.Says(1, "Without any tool: reply with exactly the word that I asked you to remember, in small letters.")
	if err := errors.Join(l.catchUpAfter("heronry"), l.startSleep(1, 120, "RESTFUL"), l.opensPage(1), l.tap(1, "Restart the agent"),
		l.sees("It works right now", " A restart cuts that off."), l.tap(1, "Restart anyway"), hasNoAgent(), l.catchUp()); err != nil {
		return err
	}

	l.bot.Says(1, "Reply with exactly: LIVELY")
	if err := errors.Join(l.catchUpAfter("LIVELY"), l.opensPage(1), l.tap(1, "Let go of this chat"), l.sees(letGoText, "claude --resume "), hasNoAgent(),
		l.waitFor("the thread has no chat", func() bool { return !slices.Contains(l.states().connected(), l.threads[0]) })); err != nil {
		return err
	}
	if err := l.catchUp(); err != nil {
		return err
	}
	return errors.Join(l.pick(1, "Continue a thread", "check 1"), l.checkLetGoOfCodex())
}

// checkMode sets topic 5's thread to Auto on its page, then gives it full access there: the next message has it, and a
// command runs without a question. Then it goes back to Auto.
func (l *lab) checkMode() error {
	putBack, err := l.withoutClaudesAuto()
	if err != nil {
		return err
	}
	defer putBack()
	choose := func(mode, said string) error {
		err := errors.Join(l.isIdle(5), l.opensPage(5), l.tap(5, "Permission mode"), l.tap(5, mode), l.sees(said))
		l.expected[5] = l.bot.Texts(5)
		return err
	}
	if err := errors.Join(choose("Auto", "Now: Auto."), l.hasMode(5, "auto"), choose("Full access", nextFullText), l.hasMode(5, "auto")); err != nil {
		return err
	}
	l.bot.Says(5, "Run exactly `touch "+l.path("given")+"` with the Bash tool, once. Then reply with exactly: RAN-given")
	if err := errors.Join(l.expect(5, "RAN-given"), l.hasMode(5, "full-access")); err != nil { // a card would come before that
		return err
	}
	if _, err := os.Stat(l.path("given")); err != nil {
		return err
	}
	return errors.Join(choose("Auto", "Now: Auto."), l.hasMode(5, "auto"))
}

// checkLetGoOfCodex has topic 3's thread let go: Codex lets no terminal into the conversation while T3's agent is in it.
func (l *lab) checkLetGoOfCodex() error {
	if l.codex == "" {
		return nil
	}
	thread := l.threads[2]
	if err := errors.Join(l.isIdle(3), l.opensPage(3)); err != nil {
		return err
	}
	if l.bot.Shows(3, "Restart the agent") {
		return errors.New("the page offers a restart of the process that all Codex threads share")
	}
	if err := errors.Join(l.tap(3, "Let go of this chat"), l.sees(letGoText, "codex resume "),
		l.waitFor("the thread has no chat", func() bool { return !slices.Contains(l.states().connected(), thread) })); err != nil {
		return err
	}
	id := ""
	for _, agent := range l.view(3).agents {
		if agent.Driver == "codex" {
			id = agent.NativeThreadRef.NativeID
		}
	}
	if err := l.sees("codex resume " + id); id == "" || err != nil {
		return fmt.Errorf("the card doesn't name the conversation %q: %v", id, err)
	}
	resume := l.command(l.path("home"), "", "exec", "resume", "--skip-git-repo-check", "-c", "mcp_servers.c3_codex.enabled=false", id, "Which word?")
	resume.Path, resume.Err = exec.LookPath(l.codex)
	resume.Args[0] = "codex"
	resume.Env = append(resume.Env, "CODEX_HOME="+l.path("codex"))
	if said, err := resume.CombinedOutput(); err != nil {
		return fmt.Errorf("a terminal can't go on with the conversation: %w: %s", err, said)
	}
	l.expected[3] = l.bot.Texts(3)
	return l.pick(3, "Continue a thread", "check 3")
}

// catchUpAfter waits for an answer in topic 1 and lets the steps after it count on from there.
func (l *lab) catchUpAfter(word string) error {
	return errors.Join(l.waitFor("topic 1 gets "+word, func() bool {
		return slices.ContainsFunc(l.bot.Texts(1), func(text string) bool { return strings.HasPrefix(text, word) })
	}), l.catchUp())
}

// checkFind archives topic 2's thread on its page, finds it in the archive and by its title, brings it back, and then
// finds it by a message, whose words a group doesn't get to read.
func (l *lab) checkFind() error {
	if err := errors.Join(l.isIdle(2), l.opensPage(2), l.tap(2, "Archive"), l.sees(archiveQuestion), l.tap(2, "Archive it"), l.sees(archivedNowText),
		l.waitFor("the thread is archived", func() bool { return l.view(2).thread.ArchivedAt != "" })); err != nil {
		return err
	}
	l.expected[2] = l.bot.Texts(2)
	l.bot.Says(2, "Reply with exactly: RETURNED")
	if err := l.expect(2, "This T3 thread is archived."); err != nil {
		return err
	}
	l.bot.Says(2, "/t3")
	if err := errors.Join(l.expect(2, "Connect this chat to T3 Code."), l.tap(2, "Continue a thread"), l.tap(2, "Archived"),
		l.sees("🗄 Archived. Which thread should go on here?", "1. 🗄 check 2")); err != nil {
		return err
	}
	l.bot.Says(2, "/t3 find CHECK 2")
	if err := errors.Join(l.expect(2, "🔎 “CHECK 2”."), l.sees("🔎 “CHECK 2”.", "1. 🗄 check 2 · archived")); err != nil {
		return err
	}
	l.expected[2] = append(l.expected[2], "Connect this chat to T3 Code.")
	if err := errors.Join(l.opensPage(2), l.tap(2, "Bring it back"), l.sees(backText), l.expect(2, "RETURNED"), l.isIdle(2)); err != nil {
		return err
	}
	l.bot.Says(2, "/t3 find exactly RETURNED")
	if err := errors.Join(l.expect(2, "🔎 “exactly RETURNED”."), l.sees("🔎 “exactly RETURNED”.", "check 2")); err != nil {
		return err
	}
	if texts := l.bot.Texts(2); strings.Contains(texts[len(texts)-1], "Reply with") {
		return fmt.Errorf("the group reads a line of the message: %q", texts[len(texts)-1])
	}
	return nil
}
