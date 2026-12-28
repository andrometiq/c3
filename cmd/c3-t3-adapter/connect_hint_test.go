package main

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

func TestConnectSummaryFormatting(t *testing.T) {
	for name, test := range map[string]struct {
		model, mode, want string
	}{
		"both known":   {"Claude Sonnet 4", "Auto", "Claude Sonnet 4 · Auto. Use /model or /t3 here to switch — picks in T3's app apply only when you send from T3."},
		"only mode":    {"", "Auto", "Auto mode. Use /model or /t3 here to switch — picks in T3's app apply only when you send from T3."},
		"only model":   {"Claude Sonnet 4", "", "Claude Sonnet 4. Use /model or /t3 here to switch — picks in T3's app apply only when you send from T3."},
		"neither":      {"", "", "Use /model or /t3 here to switch — picks in T3's app apply only when you send from T3."},
		"full access":  {"Claude Opus 4", "Full access", "Claude Opus 4 · Full access. Use /model or /t3 here to switch — picks in T3's app apply only when you send from T3."},
		"supervised":   {"GPT-5", "Supervised", "GPT-5 · Supervised. Use /model or /t3 here to switch — picks in T3's app apply only when you send from T3."},
		"accept edits": {"", "Auto-accept edits", "Auto-accept edits mode. Use /model or /t3 here to switch — picks in T3's app apply only when you send from T3."},
	} {
		t.Run(name, func(t *testing.T) {
			if got := connectSummary(test.model, test.mode); got != test.want {
				t.Errorf("connectSummary(%q, %q) =\n  %q\nwant:\n  %q", test.model, test.mode, got, test.want)
			}
		})
	}
}

func TestConnectHintModesAndNotices(t *testing.T) {
	const claudeProvider = `{"instanceId":"claude","driver":"claudeAgent","enabled":true,"status":"ready","models":[{"slug":"small","name":"Claude Sonnet 4"}]}`
	const acpProvider = `{"instanceId":"claude","driver":"acpRegistry","enabled":true,"status":"ready","models":[{"slug":"small","name":"Claude Sonnet 4"}]}`

	topic := ipc.AttachReq{Op: ipc.OpAttach, Channel: "telegram", ChatID: -100, TopicID: alpha().TopicID}

	t.Run("auto with known model", func(t *testing.T) {
		a := withMode(t, "claudeAgent", "auto")
		a.server.set(func() { a.server.providers = claudeProvider })
		got, err := a.adapter.attach(t.Context(), threadID, &topic)
		want := "Claude Sonnet 4 · Auto. " + connectHintText
		if err != nil || got != want {
			t.Fatalf("attach = %q, %v; want %q", got, err, want)
		}
	})

	t.Run("full-access lowered to auto", func(t *testing.T) {
		a := withMode(t, "claudeAgent", "full-access")
		a.server.set(func() { a.server.providers = claudeProvider })
		got, err := a.adapter.attach(t.Context(), threadID, &topic)
		want := "Claude Sonnet 4 · Auto. " + connectHintText + "\n" + nowAutoText
		if err != nil || got != want {
			t.Fatalf("attach = %q, %v; want %q", got, err, want)
		}
		if strings.Contains(got, "\n\n") {
			t.Errorf("unexpected blank line in %q", got)
		}
	})

	t.Run("full-access lowered to supervised", func(t *testing.T) {
		a := withMode(t, "acpRegistry", "full-access")
		a.server.set(func() { a.server.providers = acpProvider })
		got, err := a.adapter.attach(t.Context(), threadID, &topic)
		want := "Claude Sonnet 4 · Supervised. " + connectHintText + "\n" + fmt.Sprintf(nowStricterText, "Supervised")
		if err != nil || got != want {
			t.Fatalf("attach = %q, %v; want %q", got, err, want)
		}
	})

	t.Run("trusted chat keeps full access", func(t *testing.T) {
		a := withMode(t, "claudeAgent", "full-access")
		a.server.set(func() { a.server.providers = claudeProvider })
		a.chat.set(func() { a.chat.access = ipc.FullAccessKeep })
		got, err := a.adapter.attach(t.Context(), threadID, &topic)
		want := "Claude Sonnet 4 · Full access. " + connectHintText + "\nThis thread has full access and keeps it here."
		if err != nil || got != want {
			t.Fatalf("attach = %q, %v; want %q", got, err, want)
		}
	})

	t.Run("errFull falls back to thread runtime mode", func(t *testing.T) {
		a := withMode(t, "claudeAgent", "full-access")
		a.server.set(func() {
			a.server.providers = claudeProvider
			a.server.turns = []*fakeTurn{{number: 1, status: "running", mode: "full-access"}}
		})
		a.server.tell(runIs("run:1", 1, "running", "typed:1"))
		eventually(t, "run is active", func() (isBusy bool) {
			a.member().locked(func() { isBusy = a.member().latest(isAtWork) != "" })
			return isBusy
		})
		got, err := a.adapter.attach(t.Context(), threadID, &topic)
		want := "Claude Sonnet 4 · Full access. " + connectHintText + "\nThis thread has full access, and T3 doesn't change that while it works. C3 lowers it before the first message from the chat goes in."
		if err != nil || got != want {
			t.Fatalf("attach = %q, %v; want %q", got, err, want)
		}
	})

	t.Run("stale provider cache refreshes newly-ready model", func(t *testing.T) {
		a := withMode(t, "claudeAgent", "auto")
		a.adapter.mu.Lock()
		a.adapter.knownProviders = []provider{{InstanceID: "claude", Driver: "claudeAgent", Enabled: false}}
		a.adapter.mu.Unlock()
		a.server.set(func() { a.server.providers = claudeProvider })
		got, err := a.adapter.attach(t.Context(), threadID, &topic)
		want := "Claude Sonnet 4 · Auto. " + connectHintText
		if err != nil || got != want {
			t.Fatalf("attach = %q, %v; want %q", got, err, want)
		}
	})

	t.Run("guest notice and access notice stay cleanly separated", func(t *testing.T) {
		a := withMode(t, "claudeAgent", "full-access")
		a.server.set(func() { a.server.providers = claudeProvider })
		const notice = "This is a guest chat."
		a.chat.set(func() { a.chat.notice = notice })
		got, err := a.adapter.attach(t.Context(), threadID, &topic)
		want := "Claude Sonnet 4 · Auto. " + connectHintText + "\n" + notice + "\n" + nowAutoText
		if err != nil || got != want {
			t.Fatalf("attach = %q, %v; want %q", got, err, want)
		}
	})
}

type failingConfigT3 struct {
	*fakeT3
	onGetConfig func(context.Context) error
}

func (s *failingConfigT3) Call(ctx context.Context, method string, payload, result any) error {
	if method == "server.getConfig" && s.onGetConfig != nil {
		return s.onGetConfig(ctx)
	}
	return s.fakeT3.Call(ctx, method, payload, result)
}

func TestConnectHintFallbackWhenProvidersUnavailable(t *testing.T) {
	topic := ipc.AttachReq{Op: ipc.OpAttach, Channel: "telegram", ChatID: -100, TopicID: alpha().TopicID}

	t.Run("model has no name in providers", func(t *testing.T) {
		a := withMode(t, "claudeAgent", "auto")
		got, err := a.adapter.attach(t.Context(), threadID, &topic)
		want := "Auto mode. " + connectHintText
		if err != nil || got != want {
			t.Fatalf("attach = %q, %v; want %q", got, err, want)
		}
	})

	t.Run("getConfig fails best-effort", func(t *testing.T) {
		inner := newFakeT3()
		var sawDeadline atomic.Bool
		srv := &failingConfigT3{
			fakeT3: inner,
			onGetConfig: func(ctx context.Context) error {
				if _, ok := ctx.Deadline(); ok {
					sawDeadline.Store(true)
				}
				return t3.ErrDown
			},
		}
		_ = newFakeBroker(t)
		adapter := startAdapter(t, srv, t.TempDir())
		eventually(t, "the thread is known", func() (isKnown bool) {
			m := adapter.members[threadID]
			m.locked(func() { isKnown = m.isKnown && m.isCurrent })
			return isKnown
		})
		got, err := adapter.attach(t.Context(), threadID, &topic)
		want := "Auto mode. " + connectHintText
		if err != nil || got != want {
			t.Fatalf("attach = %q, %v; want %q", got, err, want)
		}
		if !sawDeadline.Load() {
			t.Error("expected connectHint to bound server.getConfig with a context deadline")
		}
	})
}

func TestConnectHintExcludedFromMCPAttachTool(t *testing.T) {
	const claudeProvider = `{"instanceId":"claude","driver":"claudeAgent","enabled":true,"status":"ready","models":[{"slug":"small","name":"Claude Sonnet 4"}]}`

	t.Run("auto mode", func(t *testing.T) {
		a := withMode(t, "claudeAgent", "auto")
		a.server.set(func() { a.server.providers = claudeProvider })
		res := run(t.Context(), operators{toolsOf(t, a.adapter)}, "attach", map[string]any{"name": "alpha"})
		if res.IsError {
			t.Fatalf("attach failed: %s", resultText(res))
		}
		told := resultText(res)
		for _, forbidden := range []string{connectHintText, "/model", "picks in T3's app"} {
			if strings.Contains(told, forbidden) {
				t.Errorf("MCP attach output should not include Telegram hint %q; got:\n%s", forbidden, told)
			}
		}
	})

	t.Run("trusted full-access chat", func(t *testing.T) {
		a := withMode(t, "claudeAgent", "full-access")
		a.server.set(func() { a.server.providers = claudeProvider })
		a.chat.set(func() { a.chat.access = ipc.FullAccessKeep })
		res := run(t.Context(), operators{toolsOf(t, a.adapter)}, "attach", map[string]any{"name": "alpha"})
		if res.IsError {
			t.Fatalf("attach failed: %s", resultText(res))
		}
		told := resultText(res)
		if !strings.Contains(told, "This thread has full access and keeps it here.") {
			t.Errorf("expected full-access note in MCP attach output; got:\n%s", told)
		}
		for _, forbidden := range []string{connectHintText, "/model", "picks in T3's app"} {
			if strings.Contains(told, forbidden) {
				t.Errorf("MCP attach output should not include Telegram hint %q; got:\n%s", forbidden, told)
			}
		}
	})
}
