package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/queue"
)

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
