//go:build linux

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestT3AgyHooksLifecycleAndGuards(t *testing.T) {
	t.Run("installs with --t3 flag, checks status, and removes across multiple Antigravity profiles", func(t *testing.T) {
		stand := newStandInT3(t)
		stand.writeSettings(t, `{"defaultRuntimeMode":"auto"}`)

		p1 := filepath.Join(stand.home, "userdata", "providers", "antigravity", "hash1")
		p2 := filepath.Join(stand.home, "userdata", "providers", "antigravity", "hash2")
		sibling := filepath.Join(p1, "config", "plugins", "other-plugin")
		for _, d := range []string{p1, p2, sibling} {
			if err := os.MkdirAll(d, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		siblingFile := filepath.Join(sibling, "plugin.json")
		if err := os.WriteFile(siblingFile, []byte(`{"name":"other-plugin"}`), 0o600); err != nil {
			t.Fatal(err)
		}

		var out bytes.Buffer
		if err := t3On(t.Context(), &out); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(out.String(), "Antigravity T3 PreToolUse hooks are installed in 2 profile(s)") {
			t.Fatalf("t3 on output missing Antigravity hooks line:\n%s", &out)
		}

		for _, prof := range []string{p1, p2} {
			pluginDir := filepath.Join(prof, "config", "plugins", "c3-t3")
			if _, err := os.Stat(filepath.Join(pluginDir, "mcp_config.json")); !os.IsNotExist(err) {
				t.Fatalf("c3-t3 must be hooks-only (no mcp_config.json): err=%v", err)
			}
			rawPlugin, err := os.ReadFile(filepath.Join(pluginDir, "plugin.json"))
			if err != nil {
				t.Fatal(err)
			}
			var pj map[string]any
			if err := json.Unmarshal(rawPlugin, &pj); err != nil || pj["name"] != "c3-t3" {
				t.Fatalf("unexpected plugin.json: %s (%v)", rawPlugin, err)
			}
			rawHooks, err := os.ReadFile(filepath.Join(pluginDir, "hooks.json"))
			if err != nil {
				t.Fatal(err)
			}
			var hk map[string]struct {
				PreToolUse []struct {
					Matcher string `json:"matcher"`
					Hooks   []struct {
						Type    string `json:"type"`
						Command string `json:"command"`
						Timeout int    `json:"timeout"`
					} `json:"hooks"`
				} `json:"PreToolUse"`
			}
			if err := json.Unmarshal(rawHooks, &hk); err != nil {
				t.Fatalf("invalid hooks.json: %v\n%s", err, rawHooks)
			}
			grp := hk["c3-t3"]
			if len(grp.PreToolUse) != 1 || len(grp.PreToolUse[0].Hooks) != 1 {
				t.Fatalf("unexpected PreToolUse group: %+v", grp)
			}
			ptu := grp.PreToolUse[0]
			if ptu.Matcher != "read_file|run_command|mcp_c3_t3_.*|call_mcp_tool" {
				t.Fatalf("matcher = %q", ptu.Matcher)
			}
			if !strings.Contains(ptu.Hooks[0].Command, "agy-pretooluse-hook --t3") ||
				!strings.Contains(ptu.Hooks[0].Command, `"decision":"allow"`) ||
				ptu.Hooks[0].Timeout != 5 {
				t.Fatalf("unexpected hook entry: %+v", ptu.Hooks[0])
			}
		}

		// Status reports installed, then detects missing/outdated hook.
		out.Reset()
		if err := t3Status(t.Context(), &out); err != nil || !strings.Contains(out.String(), "Antigravity hooks: installed in 2 profile(s)") {
			t.Fatalf("t3 status: err=%v\n%s", err, &out)
		}
		if err := os.Remove(filepath.Join(p2, "config", "plugins", "c3-t3", "hooks.json")); err != nil {
			t.Fatal(err)
		}
		out.Reset()
		if err := t3Status(t.Context(), &out); err != nil || !strings.Contains(out.String(), "missing or outdated in 1 of 2 profile(s)") {
			t.Fatalf("t3 status after delete: err=%v\n%s", err, &out)
		}

		// t3 off removes c3-t3 from both profiles and leaves sibling plugin intact.
		out.Reset()
		if err := t3Off(t.Context(), &out); err != nil {
			t.Fatal(err)
		}
		for _, prof := range []string{p1, p2} {
			if _, err := os.Stat(filepath.Join(prof, "config", "plugins", "c3-t3")); !os.IsNotExist(err) {
				t.Fatalf("c3-t3 still present in %s: %v", prof, err)
			}
		}
		if data, err := os.ReadFile(siblingFile); err != nil || string(data) != `{"name":"other-plugin"}` {
			t.Fatalf("sibling plugin disturbed: %s (%v)", data, err)
		}
	})

	t.Run("skips and warns per profile on symlinks and foreign plugins without blocking healthy profiles or t3 off (I3)", func(t *testing.T) {
		home := t.TempDir()
		agyDir := filepath.Join(home, "userdata", "providers", "antigravity")
		healthy := filepath.Join(agyDir, "healthy-profile")
		foreignDir := filepath.Join(agyDir, "foreign-profile", "config", "plugins", "c3-t3")
		for _, d := range []string{healthy, foreignDir} {
			if err := os.MkdirAll(d, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		target := t.TempDir()
		if err := os.Symlink(target, filepath.Join(agyDir, "linked-profile")); err != nil {
			t.Fatal(err)
		}
		foreignManifest := filepath.Join(foreignDir, "plugin.json")
		if err := os.WriteFile(foreignManifest, []byte(`{"name":"user-custom"}`), 0o600); err != nil {
			t.Fatal(err)
		}

		installed, warnings, err := installT3AgyHooks(home, "")
		if err != nil {
			t.Fatalf("installT3AgyHooks unexpectedly failed: %v", err)
		}
		if installed != 1 || len(warnings) != 2 {
			t.Fatalf("installed=%d warnings=%q, want 1 installed and 2 warnings", installed, warnings)
		}
		if _, err := os.Stat(filepath.Join(healthy, "config", "plugins", "c3-t3", "hooks.json")); err != nil {
			t.Fatalf("healthy profile was not installed: %v", err)
		}
		if data, err := os.ReadFile(foreignManifest); err != nil || string(data) != `{"name":"user-custom"}` {
			t.Fatalf("foreign manifest disturbed on install: %q (%v)", data, err)
		}

		removed, remWarnings, err := removeT3AgyHooks(home)
		if err != nil {
			t.Fatalf("removeT3AgyHooks unexpectedly failed: %v", err)
		}
		if removed != 1 || len(remWarnings) != 2 {
			t.Fatalf("removed=%d warnings=%q, want 1 removed and 2 warnings", removed, remWarnings)
		}
		if data, err := os.ReadFile(foreignManifest); err != nil || string(data) != `{"name":"user-custom"}` {
			t.Fatalf("foreign manifest disturbed on remove: %q (%v)", data, err)
		}
	})

	t.Run("handles partial installs and extra user files idempotently across repeated removals (I3)", func(t *testing.T) {
		home := t.TempDir()
		agyDir := filepath.Join(home, "userdata", "providers", "antigravity")

		// Profile 1: partial install (c3-t3 exists with C3 hooks.json but missing plugin.json).
		pPartial := filepath.Join(agyDir, "partial", "config", "plugins", "c3-t3")
		if err := os.MkdirAll(pPartial, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(pPartial, "hooks.json"), []byte(`{"c3-t3":{"PreToolUse":[{"hooks":[{"command":"c3-broker agy-pretooluse-hook --t3"}]}]}}`), 0o600); err != nil {
			t.Fatal(err)
		}

		// Profile 2: normal install plus an extra user file inside c3-t3/.
		pExtra := filepath.Join(agyDir, "extra")
		if err := os.MkdirAll(pExtra, 0o700); err != nil {
			t.Fatal(err)
		}
		if _, _, err := installT3AgyHooks(home, ""); err != nil {
			t.Fatal(err)
		}
		extraFile := filepath.Join(pExtra, "config", "plugins", "c3-t3", "notes.txt")
		if err := os.WriteFile(extraFile, []byte("keep me"), 0o600); err != nil {
			t.Fatal(err)
		}

		// First removal cleans pPartial completely, removes C3 files from pExtra, keeps notes.txt, and does not error.
		removed1, warnings1, err := removeT3AgyHooks(home)
		if err != nil {
			t.Fatalf("first remove failed: %v", err)
		}
		if removed1 != 2 || len(warnings1) == 0 {
			t.Fatalf("first remove: removed=%d warnings=%q", removed1, warnings1)
		}
		if _, err := os.Stat(pPartial); !os.IsNotExist(err) {
			t.Fatalf("partial c3-t3 dir not removed: %v", err)
		}
		if _, err := os.Stat(filepath.Join(pExtra, "config", "plugins", "c3-t3", "hooks.json")); !os.IsNotExist(err) {
			t.Fatalf("pExtra hooks.json still present: %v", err)
		}
		if data, err := os.ReadFile(extraFile); err != nil || string(data) != "keep me" {
			t.Fatalf("extra user file disturbed: %q (%v)", data, err)
		}

		// Second removal is idempotent and does not fail or delete notes.txt.
		removed2, _, err := removeT3AgyHooks(home)
		if err != nil {
			t.Fatalf("second remove failed: %v", err)
		}
		if removed2 != 0 {
			t.Fatalf("second remove reported removed=%d, want 0", removed2)
		}
		if data, err := os.ReadFile(extraFile); err != nil || string(data) != "keep me" {
			t.Fatalf("extra user file disturbed on second remove: %q (%v)", data, err)
		}
	})

	t.Run("t3 on refuses to overwrite user hooks.json without C3 manifest and t3 status ignores unsafe profiles (Minors 3 & 4)", func(t *testing.T) {
		home := t.TempDir()
		agyDir := filepath.Join(home, "userdata", "providers", "antigravity")

		// Profile with a user's own hooks.json and NO plugin.json -> installT3AgyHooks must NOT overwrite it.
		pUser := filepath.Join(agyDir, "user-hooks", "config", "plugins", "c3-t3")
		if err := os.MkdirAll(pUser, 0o700); err != nil {
			t.Fatal(err)
		}
		userHooks := `{"custom":{"PreToolUse":[{"hooks":[{"command":"echo hi"}]}]}}`
		hooksPath := filepath.Join(pUser, "hooks.json")
		if err := os.WriteFile(hooksPath, []byte(userHooks), 0o600); err != nil {
			t.Fatal(err)
		}
		installed, warnings, err := installT3AgyHooks(home, "")
		if err != nil {
			t.Fatalf("installT3AgyHooks failed: %v", err)
		}
		if installed != 0 || len(warnings) == 0 {
			t.Fatalf("installed=%d warnings=%q, want 0 installed and a warning", installed, warnings)
		}
		if got, err := os.ReadFile(hooksPath); err != nil || string(got) != userHooks {
			t.Fatalf("user hooks.json was overwritten: %q (%v)", got, err)
		}

		// Separate home with ONLY an unsafe (symlinked hooks.json) profile -> t3AgyHooksState must NOT claim "installed in 1 profile(s)".
		homeUnsafe := t.TempDir()
		pUnsafe := filepath.Join(homeUnsafe, "userdata", "providers", "antigravity", "p1", "config", "plugins", "c3-t3")
		if err := os.MkdirAll(pUnsafe, 0o700); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(t.TempDir(), "target.json")
		if err := os.WriteFile(target, []byte(`{}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, filepath.Join(pUnsafe, "hooks.json")); err != nil {
			t.Fatal(err)
		}
		status := t3AgyHooksState(homeUnsafe, "")
		if strings.Contains(status, "installed in") {
			t.Fatalf("t3AgyHooksState falsely reported installed for unsafe profile: %q", status)
		}
		if !strings.Contains(status, "no safe Antigravity profiles found") {
			t.Fatalf("t3AgyHooksState = %q, want 'no safe Antigravity profiles found'", status)
		}
	})
}
