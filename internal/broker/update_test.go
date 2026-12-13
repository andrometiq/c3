package broker

import (
	"bytes"
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/updater"
	"github.com/Andrometiq/c3/internal/version"
)

func TestUpdateAvailability_DefaultAndSet(t *testing.T) {
	b := newHealthTestBroker(t)
	if avail, latest := b.UpdateAvailability(); avail || latest != "" {
		t.Errorf("default: got (%v, %q), want (false, \"\")", avail, latest)
	}
	b.setUpdateAvailable("v2.3.4")
	if avail, latest := b.UpdateAvailability(); !avail || latest != "v2.3.4" {
		t.Errorf("after set: got (%v, %q), want (true, v2.3.4)", avail, latest)
	}

	// Nil receiver is safe (WriteHealthFile can be called on any broker).
	var nilb *Broker
	if avail, _ := nilb.UpdateAvailability(); avail {
		t.Error("nil broker should report no update")
	}
}

func TestWriteHealthFile_UpdateFields(t *testing.T) {
	hf := filepath.Join(t.TempDir(), "health.json")
	t.Setenv("C3_HEALTH_FILE", hf)
	b := newHealthTestBroker(t)

	// Before any update is detected: version present, update fields absent (omitempty).
	b.WriteHealthFile()
	got := readHealthFile(t, hf)
	if got.Version != version.Current() {
		t.Errorf("version = %q, want %q", got.Version, version.Current())
	}
	if got.UpdateAvailable || got.LatestVersion != "" {
		t.Errorf("pre-detect: update fields set unexpectedly: %+v", got)
	}
	// Raw JSON must omit the update keys when no update exists (byte-compat).
	raw, _ := os.ReadFile(hf)
	if s := string(raw); containsAny(s, "update_available", "latest_version") {
		t.Errorf("update keys must be omitted when no update: %s", s)
	}

	// After detection: fields surface for the status line.
	b.setUpdateAvailable("v9.9.9")
	b.WriteHealthFile()
	got = readHealthFile(t, hf)
	if !got.UpdateAvailable || got.LatestVersion != "v9.9.9" {
		t.Errorf("post-detect: got update=%v latest=%q, want true/v9.9.9", got.UpdateAvailable, got.LatestVersion)
	}
}

func TestNotifyAttachedTopics_DedupsAndSends(t *testing.T) {
	mf := mfWithTelegram()
	fc := &fakeChannel{}
	b := brokerWithChannel(t, mf, fc)

	tid1 := int64(281)
	tid2 := int64(412)
	k1 := MakeRouteKey("telegram", -100, &tid1)
	k2 := MakeRouteKey("telegram", -200, &tid2)

	// Two distinct routes, each claimed by a live stub.
	if _, ok := b.Routes.Claim(k1, &Stub{CLI: "claude", PID: os.Getpid(), CWD: "/a", ConnID: 1, Conn: struct{}{}}); !ok {
		t.Fatal("claim k1")
	}
	if _, ok := b.Routes.Claim(k2, &Stub{CLI: "codex", PID: os.Getpid(), CWD: "/b", ConnID: 2, Conn: struct{}{}}); !ok {
		t.Fatal("claim k2")
	}

	b.notifyAttachedTopics("c3 updated to v9.9.9 — broker restarting")

	sent := fc.sendRepliesSnapshot()
	if len(sent) != 2 {
		t.Fatalf("expected 2 sends (one per distinct route), got %d", len(sent))
	}
	// Each send carries the message and targets a claimed route's chat+topic.
	chats := map[int64]bool{}
	for _, s := range sent {
		if s.Text == "" {
			t.Error("empty notify text")
		}
		if s.TopicID == nil {
			t.Error("expected a topic id on the notify")
		}
		chats[s.ChatID] = true
	}
	if !chats[-100] || !chats[-200] {
		t.Errorf("notify did not reach both routes: %v", chats)
	}
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
	}
	return false
}

func TestPerformAutoUpdate_RefreshesAgyPlugin(t *testing.T) {
	setupBrokerWithRoute := func(t *testing.T) (*Broker, *fakeChannel) {
		t.Helper()
		mf := mfWithTelegram()
		fc := &fakeChannel{}
		b := brokerWithChannel(t, mf, fc)
		tid := int64(101)
		key := MakeRouteKey("telegram", -100, &tid)
		if _, ok := b.Routes.Claim(key, &Stub{CLI: "agy", PID: os.Getpid(), CWD: "/workspace", ConnID: 1, Conn: struct{}{}}); !ok {
			t.Fatal("claim route")
		}
		return b, fc
	}

	writePluginManifest := func(t *testing.T, home string) {
		t.Helper()
		p := filepath.Join(home, ".gemini", "config", "plugins", "c3", "plugin.json")
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(`{"name":"c3"}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("plugin present invokes refresh with pre-update path before notify and restart", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("HOME", home)
		t.Setenv("USERPROFILE", home)
		writePluginManifest(t, home)

		b, fc := setupBrokerWithRoute(t)
		var events []string
		exePath := "/opt/bin/c3-broker (deleted)"
		b.autoUpdateSelfExeFn = func() string { return exePath }
		b.autoUpdateFn = func(ctx context.Context, opts updater.Options) (*updater.Result, error) {
			events = append(events, "update")
			// Simulate Linux /proc/self/exe mutating after atomic rename.
			exePath = "/opt/bin/stale-after-update (deleted)"
			return &updater.Result{CurrentVersion: "v1.0.0", LatestVersion: "v1.1.0", Installed: true}, nil
		}
		var gotPath string
		var hadDeadline bool
		b.autoUpdateInstallAgyFn = func(ctx context.Context, brokerPath string) error {
			events = append(events, "install-agy")
			gotPath = brokerPath
			_, hadDeadline = ctx.Deadline()
			if len(fc.sendRepliesSnapshot()) != 0 {
				t.Error("notifyUpdateRestart ran before install-agy")
			}
			return nil
		}

		b.performAutoUpdate(func() {
			if len(fc.sendRepliesSnapshot()) != 1 {
				t.Errorf("expected notifyUpdateRestart before shutdown, got %d sends", len(fc.sendRepliesSnapshot()))
			}
			events = append(events, "shutdown")
		})

		if gotPath != "/opt/bin/c3-broker" {
			t.Fatalf("install-agy path = %q, want %q", gotPath, "/opt/bin/c3-broker")
		}
		if !hadDeadline {
			t.Fatal("install-agy context missing timeout deadline")
		}
		wantEvents := []string{"update", "install-agy", "shutdown"}
		if !reflect.DeepEqual(events, wantEvents) {
			t.Fatalf("event order = %v, want %v", events, wantEvents)
		}
	})

	t.Run("plugin absent skips refresh and still restarts", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("HOME", home)
		t.Setenv("USERPROFILE", home)

		b, fc := setupBrokerWithRoute(t)
		b.autoUpdateSelfExeFn = func() string { return "/opt/bin/c3-broker" }
		b.autoUpdateFn = func(ctx context.Context, opts updater.Options) (*updater.Result, error) {
			return &updater.Result{CurrentVersion: "v1.0.0", LatestVersion: "v1.1.0", Installed: true}, nil
		}
		installCalls := 0
		b.autoUpdateInstallAgyFn = func(ctx context.Context, brokerPath string) error {
			installCalls++
			return nil
		}
		shutdownCalls := 0
		b.performAutoUpdate(func() { shutdownCalls++ })

		if installCalls != 0 {
			t.Fatalf("expected 0 install-agy calls when plugin absent, got %d", installCalls)
		}
		if shutdownCalls != 1 || len(fc.sendRepliesSnapshot()) != 1 {
			t.Fatalf("shutdown=%d replies=%d, want 1/1", shutdownCalls, len(fc.sendRepliesSnapshot()))
		}
	})

	t.Run("refresh error is logged and non-fatal", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("HOME", home)
		t.Setenv("USERPROFILE", home)
		writePluginManifest(t, home)

		b, fc := setupBrokerWithRoute(t)
		b.autoUpdateSelfExeFn = func() string { return "/opt/bin/c3-broker" }
		b.autoUpdateFn = func(ctx context.Context, opts updater.Options) (*updater.Result, error) {
			return &updater.Result{CurrentVersion: "v1.0.0", LatestVersion: "v1.1.0", Installed: true}, nil
		}
		b.autoUpdateInstallAgyFn = func(ctx context.Context, brokerPath string) error {
			return errors.New("boom install-agy")
		}

		var logBuf bytes.Buffer
		origOut := log.Writer()
		log.SetOutput(&logBuf)
		t.Cleanup(func() { log.SetOutput(origOut) })

		shutdownCalls := 0
		b.performAutoUpdate(func() { shutdownCalls++ })

		if shutdownCalls != 1 || len(fc.sendRepliesSnapshot()) != 1 {
			t.Fatalf("refresh error blocked restart: shutdown=%d replies=%d", shutdownCalls, len(fc.sendRepliesSnapshot()))
		}
		if !strings.Contains(logBuf.String(), "boom install-agy") {
			t.Fatalf("expected refresh error in log, got %q", logBuf.String())
		}
	})

	t.Run("no-op update skips refresh and restart", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("HOME", home)
		t.Setenv("USERPROFILE", home)
		writePluginManifest(t, home)

		b, _ := setupBrokerWithRoute(t)
		b.autoUpdateSelfExeFn = func() string { return "/opt/bin/c3-broker" }
		b.autoUpdateFn = func(ctx context.Context, opts updater.Options) (*updater.Result, error) {
			return &updater.Result{CurrentVersion: "v1.1.0", LatestVersion: "v1.1.0", Installed: false}, nil
		}
		installCalls := 0
		b.autoUpdateInstallAgyFn = func(ctx context.Context, brokerPath string) error {
			installCalls++
			return nil
		}
		shutdownCalls := 0
		b.performAutoUpdate(func() { shutdownCalls++ })

		if installCalls != 0 || shutdownCalls != 0 {
			t.Fatalf("no-op update ran install=%d shutdown=%d, want 0/0", installCalls, shutdownCalls)
		}
	})
}
