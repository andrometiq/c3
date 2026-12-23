package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Andrometiq/c3/internal/channel/telegram/standin"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	checkModel = "claude-haiku-5-5"
	checkChat  = -1001
	checkOwner = 42
	stepLimit  = 3 * time.Minute
)

// lab is a T3, a broker and an adapter of their own, with a stand-in for Telegram. Two threads work in one
// folder, each with its topic, and the owner's T3 and broker are never touched.
type lab struct {
	ctx                      context.Context
	folder, address          string // the address is T3's
	t3Command, brokerCommand string
	bot                      *standin.Bot
	client                   *t3.Client
	threads                  [2]string
	expected                 map[int64][]string // what each topic must have got by now
	t3, broker, adapter      *program

	mu    sync.Mutex
	views map[string]*view
}

// check plays the flows of C3's T3 support as chat traffic, with the agent that the installed T3 runs for
// Claude and this machine's login to it. What it did stays on disk if a step fails.
func check(ctx context.Context, t3Command, brokerCommand string) (err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	folder, err := os.MkdirTemp("", "c3-t3-")
	if err != nil {
		return err
	}
	l := &lab{ctx: ctx, folder: folder, t3Command: t3Command, brokerCommand: brokerCommand, expected: map[int64][]string{}, views: map[string]*view{}}
	defer func() {
		for _, p := range []*program{l.adapter, l.broker, l.t3} {
			err = errors.Join(err, p.stop())
		}
		if err == nil {
			err = os.RemoveAll(folder)
		} else {
			err = fmt.Errorf("%w\nThe logs are in %s", err, folder)
		}
	}()
	if err := l.setUp(); err != nil {
		return err
	}
	for _, step := range []struct {
		name string
		play func() error
	}{
		{"two threads in one folder answer their own topics", l.checkAnswers},
		{"what is typed in T3 stays in T3", l.checkDesk},
		{"a file goes along", l.checkFile},
		{"/new starts with an empty context", l.checkNew},
		{"/stop ends a turn", l.checkStop},
		{"/compact", l.checkCompact},
		{"/model", l.checkModels},
		{"background work answers when it ends", l.checkBackground},
		{"an archived thread keeps its messages", l.checkArchived},
		{"the adapter restarts during a turn", l.checkAdapterRestart},
		{"the broker restarts", l.checkBrokerRestart},
		{"T3 restarts during a turn", l.checkT3Restart},
		{"a deleted thread says so", l.checkDeleted},
	} {
		start := time.Now()
		if err := errors.Join(step.play(), l.checkTopics()); err != nil {
			return fmt.Errorf("%s: %w", step.name, err)
		}
		fmt.Printf("ok  %s (%.0f s)\n", step.name, time.Since(start).Seconds())
	}
	return nil
}

func (l *lab) checkAnswers() error {
	l.bot.Says(1, "Reply with exactly: ONE")
	l.bot.Says(2, "Reply with exactly: TWO")
	return errors.Join(l.expect(1, "ONE"), l.expect(2, "TWO"))
}

func (l *lab) checkDesk() error {
	before := l.runs(1)
	if err := l.dispatch(1, "message.dispatch", map[string]any{"messageId": "check:desk", "text": "Reply with exactly: DESK", "attachments": []string{}, "dispatchMode": map[string]string{"type": "queue_after_active"}}); err != nil {
		return err
	}
	return l.waitFor("the turn ends", func() bool { return l.runs(1) > before && l.atWork(1) == "" })
}

func (l *lab) checkFile() error {
	l.bot.Sends(1, "Reply with exactly the word that the attached file holds.", "note.txt", "HERON")
	return l.expect(1, "HERON")
}

func (l *lab) checkNew() error {
	l.bot.Says(1, "/new Without any tool: which word did I ask you for before this message? If you see no earlier message of mine, reply with exactly: UNKNOWN")
	return l.expect(1, "UNKNOWN")
}

func (l *lab) checkStop() error {
	if err := l.startSleep(1, 100, "SLEPT"); err != nil {
		return err
	}
	l.bot.Says(1, "/stop")
	return errors.Join(l.expect(1, "Stopped."), l.waitFor("the turn ends", func() bool { return l.atWork(1) == "" }))
}

func (l *lab) checkCompact() error {
	l.bot.Says(1, "/compact")
	return l.expect(1, "Compacted.")
}

func (l *lab) checkModels() error {
	l.bot.Says(1, "/model")
	if err := l.expect(1, "Which model for this thread?"); err != nil {
		return err
	}
	if err := l.bot.Taps(1, "Haiku"); err != nil {
		return err
	}
	return l.expect(1, "This thread now uses")
}

func (l *lab) checkBackground() error {
	l.bot.Says(1, "Run `sleep 15; echo over` with the Bash tool as a background command (run_in_background), don't wait for it, and reply with exactly: STARTED. Once you hear that it ended, reply with exactly: ENDED")
	return errors.Join(l.expect(1, "STARTED"), l.expect(1, "ENDED"))
}

func (l *lab) checkArchived() error {
	if err := l.dispatch(2, "thread.archive", nil); err != nil {
		return err
	}
	if err := l.waitFor("the thread is archived", func() bool { return l.view(2).thread.ArchivedAt != "" }); err != nil {
		return err
	}
	l.bot.Says(2, "Reply with exactly: BACK")
	if err := l.expect(2, "This T3 thread is archived."); err != nil {
		return err
	}
	return errors.Join(l.dispatch(2, "thread.unarchive", nil), l.expect(2, "BACK"))
}

func (l *lab) checkAdapterRestart() error {
	if err := l.startSleep(1, 10, "AWAKE"); err != nil {
		return err
	}
	if err := l.adapter.stop(); err != nil {
		return err
	}
	l.bot.Says(2, "Reply with exactly: WAITED")
	if err := l.waitFor("the turn ends", func() bool { return l.atWork(1) == "" }); err != nil {
		return err
	}
	return errors.Join(l.startAdapter(), l.expect(1, "AWAKE"), l.expect(2, "WAITED"))
}

func (l *lab) checkBrokerRestart() error {
	if err := l.broker.stop(); err != nil {
		return err
	}
	select {
	case <-l.adapter.ended: // systemd starts it again
	case <-time.After(stepLimit):
		return errors.New("the adapter goes on without a broker")
	}
	l.bot.Says(2, "Reply with exactly: KEPT")
	return errors.Join(l.startBroker(), l.startAdapter(), l.expect(2, "KEPT"))
}

func (l *lab) checkT3Restart() error {
	if err := l.startSleep(1, 10, "RESUMED"); err != nil {
		return err
	}
	if err := l.t3.stop(); err != nil {
		return err
	}
	l.bot.Says(2, "Reply with exactly: LATER")
	time.Sleep(2 * time.Second) // so that the adapter tries without a T3
	return errors.Join(l.startT3(), l.expect(1, "RESUMED"), l.expect(2, "LATER"))
}

func (l *lab) checkDeleted() error {
	return errors.Join(l.dispatch(2, "thread.delete", nil), l.expect(2, "This T3 thread was deleted."))
}

// startSleep has the agent of a topic run a command that takes a while, and waits until it does.
func (l *lab) startSleep(topic int64, seconds int, word string) error {
	command := fmt.Sprintf("sleep %d; echo %s", seconds, word)
	l.bot.Says(topic, "Run `"+command+"` with the Bash tool, in the foreground, and when it ended reply with exactly: "+word)
	return l.waitFor("the command runs", func() bool {
		run := l.atWork(topic)
		for _, item := range l.view(topic).items {
			if item.RunID == run && item.Type == "command_execution" && item.Status == "running" {
				return true
			}
		}
		return false
	})
}

// expect waits for the next message in a topic and compares how it begins.
func (l *lab) expect(topic int64, text string) error {
	l.expected[topic] = append(l.expected[topic], text)
	count := len(l.expected[topic])
	if err := l.waitFor("the topic gets "+text, func() bool { return len(l.bot.Texts(topic)) >= count }); err != nil {
		return err
	}
	if got := l.bot.Texts(topic)[count-1]; !strings.HasPrefix(got, text) {
		return fmt.Errorf("topic %d got %q, not %q", topic, got, text)
	}
	return nil
}

// checkTopics fails if a topic got more than what was expected.
func (l *lab) checkTopics() error {
	time.Sleep(2 * time.Second)
	for _, topic := range []int64{1, 2} {
		if texts := l.bot.Texts(topic); len(texts) != len(l.expected[topic]) {
			return fmt.Errorf("topic %d got %q", topic, texts)
		}
	}
	return nil
}

func (l *lab) waitFor(what string, holds func() bool) error {
	for end := time.Now().Add(stepLimit); !holds(); time.Sleep(100 * time.Millisecond) {
		if l.ctx.Err() != nil {
			return l.ctx.Err()
		}
		if time.Now().After(end) {
			return fmt.Errorf("never happened: %s", what)
		}
	}
	return nil
}

// view returns a copy of what T3 tells about a topic's thread.
func (l *lab) view(topic int64) view {
	l.mu.Lock()
	defer l.mu.Unlock()
	copied := newView()
	v := l.views[l.threads[topic-1]]
	copied.thread = v.thread
	for _, run := range v.runs {
		copied.put(&run)
	}
	for _, item := range v.items {
		copied.put(&item)
	}
	return copied
}

func (l *lab) runs(topic int64) int { return len(l.view(topic).runs) }

func (l *lab) atWork(topic int64) string {
	for id, run := range l.view(topic).runs {
		if !slices.Contains([]string{"completed", "interrupted", "failed", "cancelled", "rolled_back"}, run.Status) {
			return id
		}
	}
	return ""
}

func (l *lab) dispatch(topic int64, kind string, fields map[string]any) error {
	command := map[string]any{"type": kind, "commandId": fmt.Sprint("check:", time.Now().UnixNano()), "threadId": l.threads[topic-1]}
	if kind == "message.dispatch" {
		command["createdBy"], command["creationSource"] = "user", "web"
	}
	for name, value := range fields {
		command[name] = value
	}
	return l.client.Call(l.ctx, "orchestration.dispatchCommand", command, nil)
}

func (l *lab) setUp() error {
	work, t3Folder, state := l.path("work"), l.path("t3"), l.path("state", "c3", "t3")
	for _, folder := range []string{work, filepath.Join(t3Folder, "userdata"), state, l.path("home"), l.path("config", "c3"), l.path("run")} {
		if err := os.MkdirAll(folder, 0o700); err != nil {
			return err
		}
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0") // for a port that is free
	if err != nil {
		return err
	}
	_, port, _ := net.SplitHostPort(listener.Addr().String())
	_ = listener.Close()
	l.address = "http://127.0.0.1:" + port

	// Only Claude, without the user's plugins and hooks: C3's own would go to the owner's broker.
	providers := map[string]any{"claudeAgent": map[string]any{"driver": "claudeAgent", "enabled": true, "config": map[string]string{"launchArgs": "--setting-sources project,local"}}}
	for _, other := range []string{"codex", "cursor", "grok", "antigravity", "opencode", "kiro", "pi"} {
		providers[other] = map[string]any{"driver": other, "enabled": false}
	}
	if err := writeJSON(filepath.Join(t3Folder, "userdata", "settings.json"), map[string]any{"providerInstances": providers}); err != nil {
		return err
	}
	if err := l.startT3(); err != nil {
		return err
	}
	if err := os.Setenv("T3CODE_HOME", t3Folder); err != nil { // T3's command for keys looks there
		return err
	}
	keys := &t3.Keys{Path: filepath.Join(state, "token.json"), Server: t3.Server(l.address), Command: l.t3Command}
	if err := keys.Issue(l.ctx); err != nil {
		return err
	}
	l.client = t3.NewClient(keys, func(error) {})
	go func() { _ = l.client.Run(l.ctx) }()
	if err := l.makeThreads(work); err != nil {
		return err
	}

	if l.bot, err = standin.Start(l.ctx, l.path("bot.log"), checkChat, checkOwner); err != nil {
		return err
	}
	topics, sessions, states := []any{}, map[string]any{}, map[string]*threadState{}
	for i, thread := range l.threads {
		route := map[string]any{"channel": "telegram", "chat_id": checkChat, "topic_id": i + 1, "name": fmt.Sprint("topic", i+1), "group": "lab"}
		topics = append(topics, map[string]any{"chat_id": checkChat, "topic_id": i + 1, "name": route["name"], "group": "lab"})
		session := map[string]any{"cwd": work, "last_attached_at": time.Now(), "routes": []any{route}, "output": route}
		for name, value := range route {
			session[name] = value
		}
		sessions[thread], states[thread] = session, &threadState{Folder: work, NeedsSheet: true}
	}
	config := map[string]any{
		"schema_version": 1,
		"channels": map[string]any{"telegram": map[string]any{"bot_token": "1000:check", "api_base_url": l.bot.Address, "default_group": "lab",
			"groups": map[string]any{"lab": map[string]any{"chat_id": checkChat, "title": "lab"}}, "dm_chat_id": checkOwner, "master_user_id": checkOwner, "topics": topics}},
		"mappings":                   map[string]any{},
		"plugins":                    map[string]any{"stt": map[string]bool{"enabled": false}},
		"allowlist":                  map[string]any{"users": []int{checkOwner}, "groups": []int{checkChat}},
		"session_attachments_by_cli": map[string]any{"t3#thread": sessions},
	}
	return errors.Join(writeJSON(l.path("config", "c3", "mappings.json"), config), writeJSON(filepath.Join(state, "threads.json"), states), l.startBroker(), l.startAdapter())
}

// makeThreads starts two threads in one folder and follows them.
func (l *lab) makeThreads(work string) error {
	project := map[string]any{"type": "project.create", "commandId": "check:project", "projectId": "check-project", "title": "check", "workspaceRoot": work}
	var err error
	if waited := l.waitFor("a connection to T3", func() bool {
		err = l.client.Call(l.ctx, "projects.mutate", project, nil)
		return !errors.Is(err, t3.ErrDown)
	}); waited != nil || err != nil {
		return cmp.Or(err, waited)
	}
	for i := range l.threads {
		var made struct{ ThreadID string }
		if err := l.client.Call(l.ctx, "orchestration.launchThread", map[string]any{"commandId": fmt.Sprint("check:thread:", i), "creationSource": "web", "projectId": "check-project",
			"title": fmt.Sprint("check ", i+1), "modelSelection": map[string]string{"instanceId": "claudeAgent", "model": checkModel}, "runtimeMode": "auto", "interactionMode": "default",
			"workspaceStrategy": map[string]string{"type": "root"}}, &made); err != nil {
			return err
		}
		v := newView()
		l.threads[i], l.views[made.ThreadID] = made.ThreadID, &v
		go l.follow(made.ThreadID)
	}
	return nil
}

func (l *lab) follow(thread string) {
	after := int64(0)
	for l.ctx.Err() == nil {
		_ = l.client.Follow(l.ctx, thread, after, func(update t3.Update) error {
			l.mu.Lock()
			defer l.mu.Unlock()
			after = max(after, update.Sequence)
			for _, event := range update.Events {
				l.views[thread].put(event.Record)
			}
			return nil
		})
		time.Sleep(200 * time.Millisecond)
	}
}

func (l *lab) path(parts ...string) string {
	return filepath.Join(append([]string{l.folder}, parts...)...)
}

func writeJSON(path string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o600)
}

func (l *lab) startT3() (err error) {
	// T3 gets the real home, where Claude's login is, but nothing else of this environment.
	port := l.address[strings.LastIndex(l.address, ":")+1:]
	l.t3, err = l.start("t3", os.Getenv("HOME"), l.t3Command, "serve", "--host", "127.0.0.1", "--port", port, "--no-browser", "--base-dir", l.path("t3"))
	if err != nil {
		return err
	}
	return l.waitFor("T3 answers", func() bool {
		answer, err := http.Get(l.address + "/.well-known/t3/environment")
		if err != nil {
			return false
		}
		_ = answer.Body.Close()
		return answer.StatusCode == http.StatusOK
	})
}

func (l *lab) startBroker() (err error) {
	l.broker, err = l.start("broker", l.path("home"), l.brokerCommand)
	if err != nil {
		return err
	}
	return l.waitFor("the broker listens", func() bool {
		conn, err := net.Dial("unix", l.path("run", "c3.sock"))
		if err != nil {
			return false
		}
		return conn.Close() == nil
	})
}

func (l *lab) startAdapter() error {
	self, err := os.Executable()
	if err == nil {
		l.adapter, err = l.start("adapter", l.path("home"), self, "run", "-server", l.address, "-t3", l.t3Command)
	}
	return err
}

// program is one that check started.
type program struct {
	command *exec.Cmd
	ended   chan struct{}
}

func (l *lab) start(name, home, path string, arguments ...string) (*program, error) {
	log, err := os.OpenFile(l.path(name+".log"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	defer log.Close()
	command := exec.Command(path, arguments...)
	command.Stdout, command.Stderr, command.Dir = log, log, l.path("work")
	command.Env = []string{"HOME=" + home, "USER=" + os.Getenv("USER"), "PATH=" + os.Getenv("PATH"), "SHELL=/bin/sh", "LANG=C.UTF-8", "TERM=dumb", "T3CODE_HOME=" + l.path("t3"),
		"XDG_CONFIG_HOME=" + l.path("config"), "XDG_STATE_HOME=" + l.path("state"), "XDG_DATA_HOME=" + l.path("data"), "XDG_CACHE_HOME=" + l.path("cache"), "XDG_RUNTIME_DIR=" + l.path("run")}
	if err := command.Start(); err != nil {
		return nil, err
	}
	p := &program{command, make(chan struct{})}
	go func() { _ = command.Wait(); close(p.ended) }()
	return p, nil
}

func (p *program) stop() error {
	if p == nil {
		return nil
	}
	_ = p.command.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.ended:
		return nil
	case <-time.After(30 * time.Second):
		_ = p.command.Process.Kill()
		return fmt.Errorf("%s had to be killed", p.command.Path)
	}
}
