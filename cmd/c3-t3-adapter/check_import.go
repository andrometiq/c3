package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/sessionrecord"
	"github.com/Andrometiq/c3/internal/t3"
)

// checkImport has a session of Claude Code, and one of Codex, begin without T3, go on there, come back, and go on in T3
// again with what it learned meanwhile. The record of Claude's stays behind in the user's own ~/.claude/projects, as those of the lab's threads do.
func (l *lab) checkImport() error {
	id := make([]byte, 16)
	_, _ = rand.Read(id)
	id[6], id[8] = id[6]&0x0f|0x40, id[8]&0x3f|0x80 // Claude takes only a real UUID
	session := fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
	const remember = "Remember the word ZEBRA-7. Answer OK."
	claude := l.command(os.Getenv("HOME"), "", "-p", "--session-id", session, "--setting-sources", "project,local", "--model", checkModel, remember)
	const learn = "One more. Remember the word OTTER-4. Answer OK."
	again := func(id string) *exec.Cmd {
		return l.command(os.Getenv("HOME"), "", "-p", "--resume", id, "--setting-sources", "project,local", "--model", checkModel, learn)
	}
	if err := l.checkTakesOver(6, "claude", filepath.Join(os.Getenv("HOME"), ".claude"), claude, again, func() string { return session }); err != nil || l.codex == "" {
		return err
	}
	codex := l.command(l.path("home"), "", "exec", "--skip-git-repo-check", "-c", "mcp_servers.c3_codex.enabled=false", remember)
	codex.Env = append(codex.Env, "CODEX_HOME="+l.path("codex"))
	again = func(id string) *exec.Cmd {
		command := l.command(l.path("home"), "", "exec", "resume", "--skip-git-repo-check", "-c", "mcp_servers.c3_codex.enabled=false", id, learn)
		command.Env = append(command.Env, "CODEX_HOME="+l.path("codex"))
		return command
	}
	return l.checkTakesOver(7, "codex", l.path("codex"), codex, again, func() string { // it names its session itself
		files, _ := filepath.Glob(l.path("codex", "sessions", "*", "*", "*", "rollout-*.jsonl"))
		for _, file := range files {
			if text, _ := os.ReadFile(file); strings.Contains(string(text), remember) {
				return strings.TrimSuffix(filepath.Base(file)[len("rollout-2026-01-02T03-04-05-"):], ".jsonl")
			}
		}
		return ""
	})
}

func (l *lab) checkTakesOver(topic int64, agent, home string, command *exec.Cmd, resume func(id string) *exec.Cmd, sessionID func() string) (err error) {
	run := func(command *exec.Cmd) (err error) {
		if command.Path, err = exec.LookPath(map[string]string{"claude": "claude", "codex": l.codex}[agent]); err != nil {
			return err
		}
		command.Err, command.Args[0] = nil, agent
		if output, err := command.CombinedOutput(); err != nil {
			return fmt.Errorf("%s: %w: %s", agent, err, output)
		}
		return nil
	}
	if err := run(command); err != nil {
		return err
	}
	id := sessionID()
	path, _, _ := sessionrecord.Find(agent, home, id)
	before, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("the record of %s's session %q: %w", agent, id, err)
	}
	fmt.Println("    the record is", path)

	log, _ := os.ReadFile(l.path("bot.log"))
	said := func(text string) func() bool { // on a card or as the answer to a tap, which no topic lists
		return func() bool {
			now, _ := os.ReadFile(l.path("bot.log"))
			return strings.Contains(string(now[len(log):]), text)
		}
	}
	open, _, err := l.inTerminal(agent, id, command.Process.Pid)
	if err != nil {
		return err
	}
	defer open.Close()
	number := topic
	if err := open.WriteJSON(ipc.AttachReq{Op: ipc.OpAttach, Channel: "telegram", ChatID: checkChat, TopicID: &number, Group: "lab"}); err != nil {
		return err
	}
	if err := l.expect(topic, "👋 Hi! Attached"); err != nil {
		return err
	}
	l.bot.Says(topic, "/t3")
	if err := errors.Join(l.expect(topic, "Connect this chat to T3 Code."), l.tap(topic, "Go on in T3"), l.tap(topic, "It is closed"), l.waitFor("the refusal", said("It is still open in a terminal."))); err != nil {
		return err
	}
	_ = open.Close()
	thread := ipc.T3SessionThread + agent + ":" + id
	goesOn := func() error { // from the card on
		if err := l.waitFor("the terminal's end", func() bool {
			isAsked := said("It was used a minute ago.")()
			if !isAsked {
				time.Sleep(time.Second)
				_ = l.bot.Taps(topic, "It is closed") // not tap, which would wait for a button that is gone by now
			}
			return isAsked
		}); err != nil {
			return err
		}
		return errors.Join(l.tap(topic, "Yes, it is closed"), l.expect(topic, "👋 Hi! Attached"), l.waitFor("the result", said(t3.SessionAgents[agent].Resume+" "+id+" in work.")))
	}
	if err := goesOn(); err != nil {
		return err
	}
	v := newView()
	l.mu.Lock()
	l.threads[topic-1], l.views[thread] = thread, &v
	l.mu.Unlock()
	go l.follow(thread)
	l.bot.Says(topic, "Which word? Only the word.")
	if err := l.expect(topic, "ZEBRA-7"); err != nil {
		return err
	}
	if mode := l.view(topic).thread.RuntimeMode; mode != "auto" {
		return fmt.Errorf("the thread is in the mode %q", mode)
	}
	files, _ := filepath.Glob(filepath.Join(filepath.Dir(path), "*"+id+".jsonl"))
	if after, err := os.Stat(path); err != nil || after.Size() <= before.Size() || len(files) != 1 {
		return fmt.Errorf("the conversation didn't go on in its own record: %v, %d files", err, len(files))
	}
	l.bot.Says(topic, "/t3")
	if err := l.expect(topic, "Connect this chat to T3 Code."); err != nil {
		return err
	}
	if l.tap(topic, "Go on in T3") == nil {
		return errors.New("the card still offers to take the session in")
	}

	if err := l.waitFor("the thread is idle", func() bool { return l.atWork(topic) == "" }); err != nil {
		return err
	}
	again, answer, err := l.inTerminal(agent, id, command.Process.Pid)
	if err != nil {
		return err
	}
	defer again.Close()
	if !answer.Recovered || answer.TopicID == nil || *answer.TopicID != topic {
		return fmt.Errorf("the terminal got %+v back", answer)
	}
	if err := l.expect(topic, "This conversation goes on in a terminal, and this chat went with it."); err != nil {
		return err
	}
	start := time.Now()
	if err := l.waitFor("T3 ends its agent there", func() bool { agents, err := l.agents(topic); return err == nil && len(agents) == 0 }); err != nil {
		return err
	}
	fmt.Printf("    T3 ended its agent %.1f s later\n", time.Since(start).Seconds())
	living := func() (ids []string, err error) { // T3's agents there, by its own word: a process of Codex's doesn't show its thread
		var known struct{ ProviderSessions []struct{ ID, Status string } }
		err = l.client.Call(l.ctx, "orchestration.getThreadProjection", map[string]any{"threadId": thread, "fields": []string{"providerSessions"}}, &known)
		for _, session := range known.ProviderSessions {
			if session.Status != "stopped" {
				ids = append(ids, session.ID)
			}
		}
		return ids, err
	}
	if ids, err := living(); err != nil || len(ids) > 0 {
		return fmt.Errorf("T3 still has an agent in the conversation: %v", err)
	}

	// T3's window starts an agent there, which doesn't hear what the terminal does then. It mustn't be the one that answers.
	if err := l.typeIn(topic, "Answer OK."); err != nil {
		return err
	}
	ids, err := living()
	if err != nil || len(ids) != 1 {
		return fmt.Errorf("T3 has no agent that could be the wrong one, or more: %v, %v", ids, err)
	}
	err = run(resume(id))
	if agent == "codex" { // lets no second program in, so that one can't be wrong
		if err == nil || !strings.Contains(err.Error(), "already has an active writer") {
			return fmt.Errorf("Codex didn't refuse a second program, as USAGE says: %v", err)
		}
		if err := l.dispatch(topic, "provider-session.detach", map[string]any{"providerSessionId": ids[0], "reason": "check"}); err != nil {
			return err
		}
		if err := l.waitFor("T3 ends its agent", func() bool { ids, err := living(); return err == nil && len(ids) == 0 }); err != nil {
			return err
		}
		err = run(resume(id))
	}
	if err != nil {
		return err
	}
	_ = again.Close()
	log, _ = os.ReadFile(l.path("bot.log"))
	l.bot.Says(topic, "/t3")
	if err := errors.Join(l.expect(topic, "Connect this chat to T3 Code."), l.tap(topic, "Go on in T3"), goesOn()); err != nil {
		return err
	}
	l.bot.Says(topic, "Which word? Only the one that I gave you last.")
	if err := l.expect(topic, "OTTER-4"); err != nil {
		return err
	}
	if files, _ := filepath.Glob(filepath.Join(filepath.Dir(path), "*"+id+".jsonl")); len(files) != 1 {
		return fmt.Errorf("the conversation has %d records", len(files))
	}
	return l.waitFor("the thread is idle", func() bool { return l.atWork(topic) == "" })
}

// tap waits for a button that the last card of a topic has, and taps it.
func (l *lab) tap(topic int64, button string) error {
	time.Sleep(time.Second) // the card may be changing
	var err error
	if l.waitFor("the button "+button, func() bool { err = l.bot.Taps(topic, button); return err == nil }) != nil {
		return err // C3 changes cards slowly in a group that gets many messages
	}
	return nil
}

// inTerminal is a session in a terminal as the broker sees it: a connection that says who it is. The process has ended,
// so the terminal is closed as soon as the connection is.
func (l *lab) inTerminal(agent, id string, pid int) (*ipc.Conn, ipc.RecoverSessionResp, error) {
	var answer ipc.RecoverSessionResp
	connection, err := (&net.Dialer{}).DialContext(context.WithoutCancel(l.ctx), "unix", l.path("run", "c3.sock"))
	if err != nil {
		return nil, answer, err
	}
	conn := ipc.NewConn(connection)
	err = errors.Join(conn.WriteJSON(ipc.HelloMsg{Op: ipc.OpHello, CLI: agent, PID: pid, CWD: l.path("work"), ProtocolVersion: ipc.ProtocolVersion}),
		conn.WriteJSON(ipc.RecoverSessionReq{Op: ipc.OpRecoverSession, StableSessionID: id, CWD: l.path("work")}))
	for err == nil {
		var raw []byte
		if raw, err = conn.ReadFrame(); err != nil {
			break
		}
		if op, _ := ipc.PeekOp(raw); op == ipc.OpRecoverSessionResult {
			err = json.Unmarshal(raw, &answer)
			go func() { // the broker waits until somebody reads
				for _, err := conn.ReadFrame(); err == nil; _, err = conn.ReadFrame() {
				}
			}()
			return conn, answer, err
		}
	}
	_ = conn.Close()
	return nil, answer, err
}
