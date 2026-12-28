package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/queue"
	"github.com/Andrometiq/c3/internal/testutil"
)

func runAgyResumeIO(args []string, stdout, stderr io.Writer, runner agyExecFn) error {
	return runAgyResumeFull(args, nil, false, stdout, stderr, runner)
}

func runAgyResumeFull(args []string, stdin io.Reader, interactive bool, stdout, stderr io.Writer, runner agyExecFn) error {
	return runAgyResumeWithOps(args, stdin, interactive, stdout, stderr, agyResumeOps{execCmd: runner})
}

// TestAgyResumeTmuxTypesTheStartupPrompt runs the real tmux, on a private
// socket, with a stand-in agy that echoes what is typed: the startup prompt
// must reach the pane. A session with the same prefix must not get it.
func TestAgyResumeTmuxTypesTheStartupPrompt(t *testing.T) {
	tmux, err := exec.LookPath("tmux")
	if err != nil {
		t.Skip("tmux not available")
	}
	bin := t.TempDir()
	socketDir, err := os.MkdirTemp("", "c3tmux") // short: a socket path has about 100 bytes
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })
	t.Setenv("TMUX_TMPDIR", socketDir)
	for name, script := range map[string]string{
		"tmux": fmt.Sprintf("#!/bin/sh\nexec '%s' -L c3-test -f /dev/null \"$@\"\n", tmux),
		"agy":  "#!/bin/sh\nexec cat\n",
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("TMUX", "")
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	privateTmux := func(args ...string) (string, error) {
		out, err := exec.Command(filepath.Join(bin, "tmux"), args...).CombinedOutput()
		return string(out), err
	}
	t.Cleanup(func() { _, _ = privateTmux("kill-server") })
	if out, err := privateTmux("new-session", "-d", "-s", "c3-agy-gamma-test-2", "cat"); err != nil {
		t.Fatalf("private tmux: %v %s", err, out)
	}
	topic := int64(88)
	mpath := writeResumeTestMappings(t, &mappings.MappingsFile{SessionAttachmentsByCLI: map[string]map[string]mappings.SessionAttachment{
		"agy": {"88888888-gamma": {Channel: "telegram", ChatID: -100, TopicID: &topic, Name: "gamma-test", CWD: t.TempDir(), LastAttachedAt: time.Now()}},
	}})
	ops := defaultAgyResumeOps()
	ops.waitMCP = func(context.Context, int) (bool, bool) { return true, false }
	var out, errOut bytes.Buffer
	if err := runAgyResumeWithOps([]string{"--mappings", mpath, "--tmux", "gamma-test"}, nil, false, &out, &errOut, ops); err != nil {
		t.Fatal(err)
	}
	if errOut.Len() != 0 {
		t.Errorf("stderr: %s", errOut.String())
	}
	pane := ""
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if pane, _ = privateTmux("capture-pane", "-p", "-J", "-t", "=c3-agy-gamma-test:"); strings.Contains(pane, "C3 startup") {
			break
		}
	}
	if !strings.Contains(pane, "C3 startup") {
		t.Fatalf("the startup prompt never reached the pane:\n%s", pane)
	}
	if other, _ := privateTmux("capture-pane", "-p", "-t", "=c3-agy-gamma-test-2:"); strings.Contains(other, "C3 startup") {
		t.Fatalf("the prompt went to another session:\n%s", other)
	}
	if pid, err := queryTmuxPanePID("c3-agy-gone"); err == nil || !strings.Contains(err.Error(), "no pane") {
		t.Errorf("pane pid of a missing session = %d, %v; want an error saying there is no pane", pid, err)
	}
}

func writeResumeTestMappings(t *testing.T, mf *mappings.MappingsFile) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "mappings.json")
	raw, err := json.MarshalIndent(mf, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestCollectResumableAgySessions_DedupesAndFilters(t *testing.T) {
	now := time.Now().UTC()
	tidA := int64(101)
	tidB := int64(202)
	tidTomb := int64(303)
	tidExp := int64(404)

	mf := &mappings.MappingsFile{
		SchemaVersion: 1,
		Channels: map[string]mappings.ChannelConfig{
			"telegram": {
				DefaultGroup: "main",
				Topics: []mappings.Topic{
					{ChatID: -100, TopicID: tidA, Name: "alpha", Group: "main"},
					{ChatID: -100, TopicID: tidB, Name: "beta", Group: "main"},
					{ChatID: -100, TopicID: tidTomb, Name: "detached-topic", Group: "main"},
					{ChatID: -100, TopicID: tidExp, Name: "expired-topic", Group: "main"},
				},
			},
		},
		SessionAttachmentsByCLI: map[string]map[string]mappings.SessionAttachment{
			"agy": {
				"aaaa1111-older": {
					Channel: "telegram", ChatID: -100, TopicID: &tidA, Name: "alpha",
					CWD: "/work/a", LastAttachedAt: now.Add(-2 * time.Hour),
				},
				"aaaa2222-newer": {
					Channel: "telegram", ChatID: -100, TopicID: &tidA, Name: "alpha",
					CWD: "/work/a", LastAttachedAt: now.Add(-5 * time.Minute),
				},
				"bbbb1111-live": {
					Channel: "telegram", ChatID: -100, TopicID: &tidB, Name: "beta",
					CWD: "/work/b", LastAttachedAt: now.Add(-10 * time.Minute),
				},
				"cccc1111-tomb": {
					Channel: "telegram", ChatID: -100, TopicID: &tidTomb, Name: "detached-topic",
					Detached: true, LastAttachedAt: now.Add(-1 * time.Minute),
				},
				"dddd1111-exp": {
					Channel: "telegram", ChatID: -100, TopicID: &tidExp, Name: "expired-topic",
					LastAttachedAt: now.Add(-40 * 24 * time.Hour),
				},
				"eeee1111-board": {
					Channel: "board", ChatID: 9, Name: "board:plan",
					LastAttachedAt: now.Add(-1 * time.Minute),
				},
			},
		},
	}

	claims := []ipc.ClaimEntry{
		{Channel: "telegram", ChatID: -100, HasTopic: true, TopicID: tidB, HolderCLI: "agy", HolderPID: 4242, RenderState: "pull_only"},
	}
	entries := collectResumableAgySessions(mf, claims, now)
	if len(entries) != 2 {
		t.Fatalf("got %d entries, want 2: %+v", len(entries), entries)
	}
	if entries[0].SessionID != "aaaa2222-newer" || entries[0].TopicName != "alpha" || entries[0].LiveClaim != nil {
		t.Fatalf("entries[0] = %+v, want newest alpha idle", entries[0])
	}
	if entries[1].SessionID != "bbbb1111-live" || entries[1].TopicName != "beta" || entries[1].LiveClaim == nil || entries[1].LiveClaim.HolderPID != 4242 {
		t.Fatalf("entries[1] = %+v, want live beta", entries[1])
	}
}

func TestRunAgyResumeIO_SingleAndTmuxAll(t *testing.T) {
	// Isolate from any real running broker or host queue dir.
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "localhost:9999")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "secret-token")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "foreign-conv")

	workDir := t.TempDir()
	now := time.Now().UTC()
	tidA := int64(11)
	tidB := int64(22)
	mf := &mappings.MappingsFile{
		SchemaVersion: 1,
		Channels: map[string]mappings.ChannelConfig{
			"telegram": {
				DefaultGroup: "main",
				Topics: []mappings.Topic{
					{ChatID: -100, TopicID: tidA, Name: "alpha-ops", Group: "main"},
					{ChatID: -100, TopicID: tidB, Name: "Beta Room", Group: "main"},
				},
			},
		},
		SessionAttachmentsByCLI: map[string]map[string]mappings.SessionAttachment{
			"agy": {
				"11111111-aaaa": {
					Channel: "telegram", ChatID: -100, TopicID: &tidA, Name: "alpha-ops",
					CWD: workDir, LastAttachedAt: now.Add(-2 * time.Minute),
				},
				"22222222-bbbb": {
					Channel: "telegram", ChatID: -100, TopicID: &tidB, Name: "Beta Room",
					CWD: workDir, LastAttachedAt: now.Add(-5 * time.Minute),
				},
			},
		},
	}
	mpath := writeResumeTestMappings(t, mf)

	type call struct {
		dir  string
		env  []string
		name string
		args []string
	}
	var calls []call
	runner := func(dir string, env []string, name string, args ...string) error {
		calls = append(calls, call{dir: dir, env: env, name: name, args: args})
		return nil
	}

	// 1. --list prints both sessions.
	var out, errBuf bytes.Buffer
	if err := runAgyResumeIO([]string{"--mappings", mpath, "--list"}, &out, &errBuf, runner); err != nil {
		t.Fatalf("--list err = %v", err)
	}
	if !strings.Contains(out.String(), "alpha-ops") || !strings.Contains(out.String(), "Beta Room") {
		t.Fatalf("--list output missing topics:\n%s", out.String())
	}

	// 2. Resume single topic by case-insensitive name strips ANTIGRAVITY_* env and passes --mode auto -i.
	out.Reset()
	calls = nil
	if err := runAgyResumeIO([]string{"--mappings", mpath, "ALPHA-OPS"}, &out, &errBuf, runner); err != nil {
		t.Fatalf("single resume err = %v", err)
	}
	if len(calls) != 1 || calls[0].name != "agy" || calls[0].dir != workDir {
		t.Fatalf("unexpected runner call: %+v", calls)
	}
	gotArgs := strings.Join(calls[0].args, " ")
	if !strings.Contains(gotArgs, "--resume 11111111-aaaa") || !strings.Contains(gotArgs, "--mode auto") || !strings.Contains(gotArgs, "-i ") {
		t.Fatalf("unexpected agy args: %v", calls[0].args)
	}
	for _, kv := range calls[0].env {
		if strings.HasPrefix(kv, "ANTIGRAVITY_") {
			t.Fatalf("leaked inherited env var into agy launch: %s", kv)
		}
	}

	// 3. --all without --tmux fails cleanly.
	if err := runAgyResumeIO([]string{"--mappings", mpath, "--all"}, &out, &errBuf, runner); err == nil {
		t.Fatal("expected --all without --tmux to error")
	}

	// 4. --all --tmux launches both topics in sanitized tmux sessions with env -u.
	out.Reset()
	calls = nil
	if err := runAgyResumeIO([]string{"--mappings", mpath, "--all", "--tmux"}, &out, &errBuf, runner); err != nil {
		t.Fatalf("--all --tmux err = %v", err)
	}
	if len(calls) != 2 {
		t.Fatalf("got %d tmux calls, want 2", len(calls))
	}
	for i, wantSess := range []string{"c3-agy-alpha-ops", "c3-agy-beta-room"} {
		if calls[i].name != "tmux" {
			t.Fatalf("call[%d].name = %q, want tmux", i, calls[i].name)
		}
		joined := strings.Join(calls[i].args, " ")
		if !strings.Contains(joined, "-s "+wantSess) || !strings.Contains(joined, "env -u ANTIGRAVITY_LS_ADDRESS") {
			t.Fatalf("call[%d] args = %v, want session %q and env -u", i, calls[i].args, wantSess)
		}
	}

	// 5. --no-prompt and --mode "" omit both flags; --dry-run does not invoke runner.
	out.Reset()
	calls = nil
	if err := runAgyResumeIO([]string{"--mappings", mpath, "--no-prompt", "--mode", "", "--dry-run", "11111111"}, &out, &errBuf, runner); err != nil {
		t.Fatalf("--dry-run err = %v", err)
	}
	if len(calls) != 0 {
		t.Fatalf("--dry-run invoked runner %d time(s)", len(calls))
	}
	if strings.Contains(out.String(), "--mode") || strings.Contains(out.String(), " -i ") || !strings.Contains(out.String(), "--resume 11111111-aaaa") {
		t.Fatalf("unexpected --dry-run output: %q", out.String())
	}

	// 6. Trailing flags after <topic> and --all with a positional arg must fail cleanly with 0 launches.
	for _, badArgs := range [][]string{
		{"--mappings", mpath, "alpha-ops", "--dry-run"},
		{"--mappings", mpath, "alpha-ops", "--tmux"},
		{"--mappings", mpath, "--all", "--tmux", "alpha-ops"},
		{"--mappings", mpath, "alpha-ops", "extra-arg"},
	} {
		calls = nil
		if err := runAgyResumeIO(badArgs, &out, &errBuf, runner); err == nil {
			t.Fatalf("expected error for args %v, got nil", badArgs)
		}
		if len(calls) != 0 {
			t.Fatalf("args %v invoked runner %d time(s) despite error", badArgs, len(calls))
		}
	}
}

func TestAgyResume_MultiRouteWebPrefersTelegramAndDisambiguatesTmux(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	workDir := t.TempDir()
	now := time.Now().UTC()
	tidA := int64(51)
	tidB := int64(52)

	mf := &mappings.MappingsFile{
		SchemaVersion: 1,
		Channels: map[string]mappings.ChannelConfig{
			"telegram": {
				DefaultGroup: "main",
				Topics: []mappings.Topic{
					{ChatID: -100, TopicID: tidA, Name: "ops-one", Group: "main"},
					{ChatID: -100, TopicID: tidB, Name: "ops/one", Group: "main"},
				},
			},
		},
		SessionAttachmentsByCLI: map[string]map[string]mappings.SessionAttachment{
			"agy": {
				"aaaa1111-webtg": {
					Channel: "web", ChatID: 1, Name: "web",
					Output: &mappings.RouteRef{Channel: "web", ChatID: 1, Name: "web"},
					Routes: []mappings.RouteRef{
						{Channel: "telegram", ChatID: -100, TopicID: &tidA, Name: "ops-one", Group: "main"},
						{Channel: "web", ChatID: 1, Name: "web"},
					},
					CWD: workDir, LastAttachedAt: now.Add(-1 * time.Minute),
				},
				"bbbb2222-slash": {
					Channel: "telegram", ChatID: -100, TopicID: &tidB, Name: "ops/one",
					CWD: workDir, LastAttachedAt: now.Add(-2 * time.Minute),
				},
			},
		},
	}
	mpath := writeResumeTestMappings(t, mf)

	var tmuxSessions []string
	runner := func(dir string, env []string, name string, args ...string) error {
		for i := 0; i+1 < len(args); i++ {
			if args[i] == "-s" {
				tmuxSessions = append(tmuxSessions, args[i+1])
			}
		}
		return nil
	}
	var out, errBuf bytes.Buffer
	if err := runAgyResumeIO([]string{"--mappings", mpath, "--all", "--tmux"}, &out, &errBuf, runner); err != nil {
		t.Fatalf("--all --tmux err = %v", err)
	}
	if len(tmuxSessions) != 2 {
		t.Fatalf("got tmux sessions %v, want 2", tmuxSessions)
	}
	if tmuxSessions[0] == tmuxSessions[1] {
		t.Fatalf("colliding tmux session names were not disambiguated: %v", tmuxSessions)
	}
	if tmuxSessions[0] != "c3-agy-ops-one" || tmuxSessions[1] != "c3-agy-ops-one-bbbb2222" {
		t.Fatalf("tmuxSessions = %v, want [c3-agy-ops-one c3-agy-ops-one-bbbb2222]", tmuxSessions)
	}
}

func TestAgyResume_InteractiveNumberPicker(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	workDir := t.TempDir()
	now := time.Now().UTC()
	tidA := int64(61)
	tidB := int64(62)

	mf := &mappings.MappingsFile{
		SchemaVersion: 1,
		Channels: map[string]mappings.ChannelConfig{
			"telegram": {
				DefaultGroup: "main",
				Topics: []mappings.Topic{
					{ChatID: -100, TopicID: tidA, Name: "first-topic", Group: "main"},
					{ChatID: -100, TopicID: tidB, Name: "second-topic", Group: "main"},
				},
			},
		},
		SessionAttachmentsByCLI: map[string]map[string]mappings.SessionAttachment{
			"agy": {
				"11111111-first": {
					Channel: "telegram", ChatID: -100, TopicID: &tidA, Name: "first-topic",
					CWD: workDir, LastAttachedAt: now.Add(-1 * time.Minute),
				},
				"22222222-second": {
					Channel: "telegram", ChatID: -100, TopicID: &tidB, Name: "second-topic",
					CWD: workDir, LastAttachedAt: now.Add(-5 * time.Minute),
				},
			},
		},
	}
	mpath := writeResumeTestMappings(t, mf)

	var launched [][]string
	runner := func(dir string, env []string, name string, args ...string) error {
		launched = append(launched, append([]string{name}, args...))
		return nil
	}

	// 1. Selecting "2" launches the second session.
	var out, errBuf bytes.Buffer
	if err := runAgyResumeFull([]string{"--mappings", mpath}, strings.NewReader("2\n"), true, &out, &errBuf, runner); err != nil {
		t.Fatalf("interactive pick 2 err = %v", err)
	}
	if len(launched) != 1 || launched[0][0] != "agy" || !strings.Contains(strings.Join(launched[0], " "), "--resume 22222222-second") {
		t.Fatalf("launched = %v, want agy --resume 22222222-second", launched)
	}

	// 2. Selecting "1" with --tmux launches in tmux.
	launched = nil
	out.Reset()
	if err := runAgyResumeFull([]string{"--mappings", mpath, "--tmux"}, strings.NewReader("1\n"), true, &out, &errBuf, runner); err != nil {
		t.Fatalf("interactive --tmux pick 1 err = %v", err)
	}
	if len(launched) != 1 || launched[0][0] != "tmux" || !strings.Contains(strings.Join(launched[0], " "), "-s c3-agy-first-topic") {
		t.Fatalf("launched = %v, want tmux c3-agy-first-topic", launched)
	}

	// 3. Typing "q" cancels cleanly with 0 launches.
	launched = nil
	out.Reset()
	if err := runAgyResumeFull([]string{"--mappings", mpath}, strings.NewReader("q\n"), true, &out, &errBuf, runner); err != nil {
		t.Fatalf("cancel err = %v", err)
	}
	if len(launched) != 0 {
		t.Fatalf("cancel launched %v", launched)
	}

	// 4. Out-of-range number errors cleanly with 0 launches.
	launched = nil
	if err := runAgyResumeFull([]string{"--mappings", mpath}, strings.NewReader("9\n"), true, &out, &errBuf, runner); err == nil {
		t.Fatal("expected out-of-range error, got nil")
	}
	if len(launched) != 0 {
		t.Fatalf("out-of-range launched %v", launched)
	}

	// 5. --list stays strictly non-interactive even on a TTY with queued input.
	launched = nil
	out.Reset()
	if err := runAgyResumeFull([]string{"--mappings", mpath, "--list"}, strings.NewReader("1\n"), true, &out, &errBuf, runner); err != nil {
		t.Fatalf("--list on TTY err = %v", err)
	}
	if len(launched) != 0 || strings.Contains(out.String(), "Select session") {
		t.Fatalf("--list prompted or launched on TTY: launched=%v out=%q", launched, out.String())
	}

	// 6. Non-TTY bare call prints table only and never prompts.
	launched = nil
	out.Reset()
	if err := runAgyResumeFull([]string{"--mappings", mpath}, strings.NewReader("1\n"), false, &out, &errBuf, runner); err != nil {
		t.Fatalf("non-TTY bare err = %v", err)
	}
	if len(launched) != 0 || strings.Contains(out.String(), "Select session") {
		t.Fatalf("non-TTY bare prompted or launched: launched=%v out=%q", launched, out.String())
	}

	// 7. Pure EOF and blank Enter cancel cleanly with 0 launches.
	for _, input := range []string{"", "\n"} {
		launched = nil
		out.Reset()
		if err := runAgyResumeFull([]string{"--mappings", mpath}, strings.NewReader(input), true, &out, &errBuf, runner); err != nil {
			t.Fatalf("input %q err = %v", input, err)
		}
		if len(launched) != 0 {
			t.Fatalf("input %q launched %v", input, launched)
		}
	}

	// 8. --dry-run on interactive pick prints command without launching.
	launched = nil
	out.Reset()
	if err := runAgyResumeFull([]string{"--mappings", mpath, "--dry-run"}, strings.NewReader("1\n"), true, &out, &errBuf, runner); err != nil {
		t.Fatalf("interactive --dry-run err = %v", err)
	}
	if len(launched) != 0 || !strings.Contains(out.String(), "--resume 11111111-first") {
		t.Fatalf("interactive --dry-run launched=%v out=%q", launched, out.String())
	}
}

func TestAgyResume_StartupPromptAdaptsToQueueDepth(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	qdir := t.TempDir()
	t.Setenv("C3_QUEUE_DIR", qdir)
	workDir := t.TempDir()
	now := time.Now().UTC()
	tid := int64(77)

	mf := &mappings.MappingsFile{
		SchemaVersion: 1,
		Channels: map[string]mappings.ChannelConfig{
			"telegram": {
				DefaultGroup: "main",
				Topics:       []mappings.Topic{{ChatID: -100, TopicID: tid, Name: "alpha", Group: "main"}},
			},
		},
		SessionAttachmentsByCLI: map[string]map[string]mappings.SessionAttachment{
			"agy": {
				"11111111-alpha": {
					Channel: "telegram", ChatID: -100, TopicID: &tid, Name: "alpha",
					Routes: []mappings.RouteRef{
						{Channel: "telegram", ChatID: -100, TopicID: &tid, Name: "alpha", Group: "main"},
						{Channel: "web", ChatID: 1, Name: "web"},
					},
					CWD: workDir, LastAttachedAt: now.Add(-1 * time.Minute),
				},
			},
		},
	}
	mpath := writeResumeTestMappings(t, mf)

	var lastArgs []string
	runner := func(dir string, env []string, name string, args ...string) error {
		lastArgs = append([]string(nil), args...)
		return nil
	}
	var out, errBuf bytes.Buffer
	// Empty queue: startup prompt skips fetch_queue (1-tool-call arming).
	if err := runAgyResumeIO([]string{"--mappings", mpath, "alpha"}, &out, &errBuf, runner); err != nil {
		t.Fatalf("idle resume err = %v", err)
	}
	joined := strings.Join(lastArgs, " ")
	if !strings.Contains(joined, "do not call fetch_queue") {
		t.Fatalf("idle startup prompt should skip fetch_queue, got: %s", joined)
	}

	// Non-empty queue: startup prompt instructs calling fetch_queue(limit="all").
	store, err := queue.NewStore(qdir)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Append(queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &tid}, &c3types.Inbound{
		Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 1, Text: "hi", Timestamp: now,
	}); err != nil {
		t.Fatal(err)
	}
	lastArgs = nil
	if err := runAgyResumeIO([]string{"--mappings", mpath, "alpha"}, &out, &errBuf, runner); err != nil {
		t.Fatalf("queued resume err = %v", err)
	}
	joined = strings.Join(lastArgs, " ")
	if !strings.Contains(joined, `call fetch_queue(limit="all")`) {
		t.Fatalf("queued startup prompt should call fetch_queue, got: %s", joined)
	}

	// Drain Telegram and enqueue only on the sibling +web route: must still detect queued work.
	if _, err := store.Consume(queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &tid}, -1); err != nil {
		t.Fatal(err)
	}
	if err := store.Append(queue.RouteKey{Channel: "web", ChatID: 1}, &c3types.Inbound{
		Channel: "web", ChatID: 1, MessageID: 2, Text: "web msg", Timestamp: now,
	}); err != nil {
		t.Fatal(err)
	}
	lastArgs = nil
	if err := runAgyResumeIO([]string{"--mappings", mpath, "alpha"}, &out, &errBuf, runner); err != nil {
		t.Fatalf("web-queued resume err = %v", err)
	}
	joined = strings.Join(lastArgs, " ")
	if !strings.Contains(joined, `call fetch_queue(limit="all")`) {
		t.Fatalf("sibling web-queued startup prompt should call fetch_queue, got: %s", joined)
	}
}

func TestWaitForAgyMCPReady_StatusTransitions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix push control socket test")
	}
	prevTimeout := agyResumeMCPWaitTimeout
	prevPoll := agyResumeMCPPollInterval
	prevSettle := agyResumeMCPSettleDelay
	prevLegacy := agyResumeLegacySettleDelay
	agyResumeMCPWaitTimeout = 2 * time.Second
	agyResumeMCPPollInterval = 15 * time.Millisecond
	agyResumeMCPSettleDelay = 20 * time.Millisecond
	agyResumeLegacySettleDelay = 20 * time.Millisecond
	t.Cleanup(func() {
		agyResumeMCPWaitTimeout = prevTimeout
		agyResumeMCPPollInterval = prevPoll
		agyResumeMCPSettleDelay = prevSettle
		agyResumeLegacySettleDelay = prevLegacy
	})

	startFakePushSock := func(t *testing.T, replyFn func(call int) string) string {
		t.Helper()
		dir := testutil.ShortTempDir(t)
		if err := os.Chmod(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		sock := filepath.Join(dir, "agy-push-test.sock")
		ln, err := net.Listen("unix", sock)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		var calls atomic.Int32
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				n := int(calls.Add(1))
				go func(conn net.Conn, call int) {
					defer conn.Close()
					_, _ = bufio.NewReader(conn).ReadBytes('\n')
					_, _ = conn.Write([]byte(replyFn(call) + "\n"))
				}(c, n)
			}
		}()
		return sock
	}

	// 1. Polls through mcp_ready=false until mcp_ready=true, then returns ready.
	sock1 := startFakePushSock(t, func(call int) string {
		if call < 3 {
			return `{"ok":true,"mcp_ready":false,"push_armed":false}`
		}
		return `{"ok":true,"mcp_ready":true,"push_armed":false}`
	})
	t.Setenv("C3_AGY_PUSH_SOCK", sock1)
	ready, armed := waitForAgyMCPReady(context.Background(), os.Getpid())
	if !ready || armed {
		t.Fatalf("mcp_ready transition = (%v, %v), want (true, false)", ready, armed)
	}

	// 2. Already push_armed=true returns (true, true) immediately.
	sock2 := startFakePushSock(t, func(int) string {
		return `{"ok":true,"mcp_ready":true,"push_armed":true}`
	})
	t.Setenv("C3_AGY_PUSH_SOCK", sock2)
	ready, armed = waitForAgyMCPReady(context.Background(), os.Getpid())
	if !ready || !armed {
		t.Fatalf("already armed = (%v, %v), want (true, true)", ready, armed)
	}

	// 3. Legacy adapter returning unsupported op "status" still treats socket as ready.
	sock3 := startFakePushSock(t, func(int) string {
		return `{"ok":false,"error":"unsupported op \"status\""}`
	})
	t.Setenv("C3_AGY_PUSH_SOCK", sock3)
	ready, armed = waitForAgyMCPReady(context.Background(), os.Getpid())
	if !ready || armed {
		t.Fatalf("legacy adapter = (%v, %v), want (true, false)", ready, armed)
	}

	// 3b. Legacy Linux adapter that immediately writes "unauthorized peer" and
	// closes before reading (triggering EPIPE on client Write) still yields LegacyReady.
	if runtime.GOOS == "linux" {
		legacyDir := testutil.ShortTempDir(t)
		if err := os.Chmod(legacyDir, 0o700); err != nil {
			t.Fatal(err)
		}
		legacySock := filepath.Join(legacyDir, "legacy.sock")
		lln, err := net.Listen("unix", legacySock)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = lln.Close() })
		go func() {
			for {
				c, err := lln.Accept()
				if err != nil {
					return
				}
				_, _ = c.Write([]byte(`{"ok":false,"error":"unauthorized peer"}` + "\n"))
				_ = c.Close()
			}
		}()
		st, ok := probeAgyMCPStatus(context.Background(), legacySock, os.Getppid())
		if !ok || !st.LegacyReady {
			t.Fatalf("legacy immediate-close peer = (%+v, %v), want LegacyReady=true", st, ok)
		}
	}

	// 4. Symlinked or group-writable socket directory is rejected by probeAgyMCPStatus.
	sharedDir := testutil.ShortTempDir(t)
	if err := os.Chmod(sharedDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sharedSock := filepath.Join(sharedDir, "agy-push-bad.sock")
	ln, err := net.Listen("unix", sharedSock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	if err := os.Chmod(sharedDir, 0o770); err != nil {
		t.Fatal(err)
	}
	if _, ok := probeAgyMCPStatus(context.Background(), sharedSock, os.Getpid()); ok {
		t.Fatal("probeAgyMCPStatus accepted a socket in a group-writable directory")
	}
	linkDir := filepath.Join(t.TempDir(), "linked")
	if err := os.Symlink(filepath.Dir(sock1), linkDir); err != nil {
		t.Fatal(err)
	}
	if _, ok := probeAgyMCPStatus(context.Background(), filepath.Join(linkDir, filepath.Base(sock1)), os.Getpid()); ok {
		t.Fatal("probeAgyMCPStatus accepted a socket under a symlinked directory")
	}
}

func TestAgyResume_DeferredPromptAvoidsInlineRace(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	prevEnter := agyResumeEnterDelay
	agyResumeEnterDelay = 5 * time.Millisecond
	t.Cleanup(func() { agyResumeEnterDelay = prevEnter })

	workDir := t.TempDir()
	now := time.Now().UTC()
	tid := int64(88)
	mf := &mappings.MappingsFile{
		SchemaVersion: 1,
		Channels: map[string]mappings.ChannelConfig{
			"telegram": {
				DefaultGroup: "main",
				Topics:       []mappings.Topic{{ChatID: -100, TopicID: tid, Name: "gamma-test", Group: "main"}},
			},
		},
		SessionAttachmentsByCLI: map[string]map[string]mappings.SessionAttachment{
			"agy": {
				"88888888-gamma": {
					Channel: "telegram", ChatID: -100, TopicID: &tid, Name: "gamma-test",
					CWD: workDir, LastAttachedAt: now.Add(-1 * time.Minute),
				},
			},
		},
	}
	mpath := writeResumeTestMappings(t, mf)

	// 1. --tmux omits -i, waits for MCP ready, then sends literal prompt + Enter.
	var mu sync.Mutex
	var cmds [][]string
	var waitedPID int
	ops := agyResumeOps{
		execCmd: func(dir string, env []string, name string, args ...string) error {
			mu.Lock()
			cmds = append(cmds, append([]string{name}, args...))
			mu.Unlock()
			return nil
		},
		tmuxPanePID: func(sessName string) (int, error) {
			if sessName != "c3-agy-gamma-test" {
				t.Errorf("unexpected tmux session %q", sessName)
			}
			return 424242, nil
		},
		waitMCP: func(ctx context.Context, pid int) (bool, bool) {
			mu.Lock()
			waitedPID = pid
			mu.Unlock()
			return true, false
		},
	}
	var out, errBuf bytes.Buffer
	if err := runAgyResumeWithOps([]string{"--mappings", mpath, "--tmux", "gamma-test"}, nil, false, &out, &errBuf, ops); err != nil {
		t.Fatalf("--tmux deferred err = %v", err)
	}
	if waitedPID != 424242 {
		t.Fatalf("waitMCP pid = %d, want 424242", waitedPID)
	}
	if len(cmds) != 3 {
		t.Fatalf("got %d tmux commands (%v), want 3 (new-session, send-keys -l, send-keys Enter)", len(cmds), cmds)
	}
	if strings.Contains(strings.Join(cmds[0], " "), " -i ") {
		t.Fatalf("tmux new-session must not pass -i: %v", cmds[0])
	}
	if !strings.Contains(strings.Join(cmds[1], " "), "send-keys -t =c3-agy-gamma-test: -l --") || !strings.Contains(strings.Join(cmds[1], " "), "c3-agy-adapter register") {
		t.Fatalf("expected literal send-keys prompt with exact = target, got: %v", cmds[1])
	}
	if strings.Join(cmds[2], " ") != "tmux send-keys -t =c3-agy-gamma-test: Enter" {
		t.Fatalf("expected Enter send-keys with exact = target, got: %v", cmds[2])
	}

	// 2. When alreadyArmed=true, --tmux skips send-keys entirely.
	cmds = nil
	ops.waitMCP = func(ctx context.Context, pid int) (bool, bool) { return true, true }
	out.Reset()
	if err := runAgyResumeWithOps([]string{"--mappings", mpath, "--tmux", "gamma-test"}, nil, false, &out, &errBuf, ops); err != nil {
		t.Fatalf("--tmux alreadyArmed err = %v", err)
	}
	if len(cmds) != 1 {
		t.Fatalf("alreadyArmed should not call send-keys, got %v", cmds)
	}

	// 3. Foreground interactive TTY invokes execDeferred with no -i flag in args.
	if supportsPTYDeferredPrompt() {
		var gotArgs []string
		var gotPrompt string
		fgOps := agyResumeOps{
			execCmd: func(dir string, env []string, name string, args ...string) error {
				t.Fatalf("unexpected direct execCmd in interactive deferred mode: %s %v", name, args)
				return nil
			},
			execDeferred: func(dir string, env []string, name string, args []string, prompt string) error {
				gotArgs = append([]string{name}, args...)
				gotPrompt = prompt
				return nil
			},
		}
		out.Reset()
		if err := runAgyResumeWithOps([]string{"--mappings", mpath, "gamma-test"}, strings.NewReader(""), true, &out, &errBuf, fgOps); err != nil {
			t.Fatalf("interactive deferred err = %v", err)
		}
		if strings.Contains(strings.Join(gotArgs, " "), " -i ") {
			t.Fatalf("interactive deferred args must not contain -i: %v", gotArgs)
		}
		if !strings.Contains(gotPrompt, "c3-agy-adapter register") {
			t.Fatalf("interactive deferred prompt missing register: %q", gotPrompt)
		}
	}
}
