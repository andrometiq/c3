//go:build linux

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/mode"
	"github.com/Andrometiq/c3/internal/mode/modetest"
	"github.com/Andrometiq/c3/internal/t3"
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
				t.Fatalf("T3 gives its agents C3's tools itself, so c3-t3 must have no mcp_config.json: err=%v", err)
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

// agyProfile makes an Antigravity profile in a T3 folder and returns the place of C3's plugin in it.
func agyProfile(t *testing.T, home, name string) string {
	t.Helper()
	profile := filepath.Join(home, "userdata", "providers", "antigravity", name)
	if err := os.MkdirAll(profile, 0o700); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(profile, "config", "plugins", "c3-t3")
}

func mustInstallT3Agy(t *testing.T, home string) {
	t.Helper()
	if installed, warnings, err := installT3AgyHooks(home, ""); err != nil || installed != 1 || len(warnings) > 0 {
		t.Fatalf("installed in %d, %q, %v", installed, warnings, err)
	}
}

// filesBelow returns what is in a folder, by its paths with slashes.
func filesBelow(t *testing.T, dir string) map[string]string {
	t.Helper()
	files := map[string]string{}
	err := filepath.WalkDir(dir, func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(name)
		below, _ := filepath.Rel(dir, name)
		files[filepath.ToSlash(below)] = string(data)
		return err
	})
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return files
}

func TestT3AgyPluginHasRulesAndSkillsForT3(t *testing.T) {
	home := t.TempDir()
	dir := agyProfile(t, home, "one")
	mustInstallT3Agy(t, home)
	files := filesBelow(t, dir)

	wants := []string{"hooks.json", "plugin.json", "rules/AGENTS.md"}
	for _, name := range []string{"attach", "board", "build", "detach", "magic-link", "off-the-go", "on-the-go", "output", "pair", "ping", "reload-config", "sessions", "setup", "status", "topics", "update"} {
		wants = append(wants, "skills/c3-"+name+"/SKILL.md")
	}
	for _, sample := range []string{"options.html", "screens.html"} {
		wants = append(wants, "skills/c3-board/samples/"+sample)
		page, err := os.ReadFile(filepath.Join("..", "..", "plugins", "c3", "skills", "board", "samples", sample))
		if err != nil || files["skills/c3-board/samples/"+sample] != string(page) {
			t.Errorf("%s isn't the plugin's sample page (%v)", sample, err)
		}
	}
	slices.Sort(wants)
	if got := slices.Sorted(maps.Keys(files)); !slices.Equal(got, wants) {
		t.Fatalf("the plugin has %q\nwant %q", got, wants)
	}

	for name, text := range files {
		if !strings.HasSuffix(name, ".md") {
			continue
		}
		if !strings.Contains(text, t3AgyMark) {
			t.Errorf("%s doesn't say that it is C3's", name)
		}
		for _, wrong := range []string{"c3_c3", "c3-agy-adapter", "mcp__", "install-agy", "<no value>", "{{", "output route", "output mode", "`board` skill"} {
			if strings.Contains(text, wrong) {
				t.Errorf("%s has %q, which is wrong in T3", name, wrong)
			}
		}
		if skill, isSkill := strings.CutPrefix(name, "skills/"); isSkill {
			if want := "---\nname: " + strings.TrimSuffix(skill, "/SKILL.md") + "\ndescription: "; !strings.HasPrefix(text, want) {
				t.Errorf("%s doesn't begin with %q", name, want)
			}
		}
	}

	rules := files["rules/AGENTS.md"]
	for _, want := range []string{
		"It applies only to a thread with a chat", "`c3-chat`", "In any other thread leave this file and C3's tools aside",
		"never call `attach` or `reply` unless the task tells you to",
		"Follow the chat's own `rules`", "write your crisp answer here as your last message", "exactly `[📎 file](/abs/path)`",
		"again only when C3 changes them", "what you still have after your context was compacted", "`c3-board` skill",
	} {
		if !strings.Contains(rules, want) {
			t.Errorf("the rules lack %q", want)
		}
	}
	modetest.Check(t, modetest.T3AgyRules, rules)
	for _, wrong := range []string{"makes web the output", "answered at the laptop", "fetch_queue", "\"Spoken replies ON\" notice"} {
		if strings.Contains(rules, wrong) {
			t.Errorf("the rules have the terminal's %q", wrong)
		}
	}
	if size := len([]rune(rules)); size > mode.MaxInstructionsRunes+500 { // they are in every thread's context
		t.Errorf("the rules have %d characters", size)
	}
	board := files["skills/c3-board/SKILL.md"]
	for _, want := range []string{"`c3_t3`", "`samples/options.html`", "`samples/screens.html`", "Without it the call goes to the chat that asked", "## 6. Magic Link and the Magic Pencil", "## Limits"} {
		if !strings.Contains(board, want) {
			t.Errorf("the board skill lacks %q", want)
		}
	}
}

func TestT3AgyPluginIsCheckedAndRenewedFileByFile(t *testing.T) {
	home := t.TempDir()
	dir := agyProfile(t, home, "one")
	mustInstallT3Agy(t, home)
	fresh := filesBelow(t, dir)
	for name, text := range fresh {
		file := filepath.Join(dir, filepath.FromSlash(name))
		for change, spoil := range map[string]func() error{
			"missing":  func() error { return os.Remove(file) },
			"outdated": func() error { return os.WriteFile(file, []byte(text+" \n"), 0o600) },
		} {
			if got := t3AgyHooksState(home, ""); got != "installed in 1 profile(s)" {
				t.Fatalf("before %s is %s, the state is %q", name, change, got)
			}
			if err := spoil(); err != nil {
				t.Fatal(err)
			}
			if got := t3AgyHooksState(home, ""); !strings.HasPrefix(got, "missing or outdated in 1 of 1 profile(s)") {
				t.Errorf("with %s %s, the state is %q", name, change, got)
			}
			mustInstallT3Agy(t, home)
		}
	}
	if !maps.Equal(filesBelow(t, dir), fresh) {
		t.Error("the plugin isn't as it was")
	}

	// Each start of the broker comes here, and must write nothing then.
	before := map[string]uint64{}
	inode := func(name string) uint64 {
		info, err := os.Stat(filepath.Join(dir, filepath.FromSlash(name)))
		if err != nil {
			t.Fatal(err)
		}
		return info.Sys().(*syscall.Stat_t).Ino
	}
	for name := range fresh {
		before[name] = inode(name)
	}
	mustInstallT3Agy(t, home)
	for name := range fresh {
		if inode(name) != before[name] {
			t.Errorf("%s was written again", name)
		}
	}
}

func TestT3AgyRemovalLeavesOnlyWhatIsNotC3s(t *testing.T) {
	home := t.TempDir()
	dir := agyProfile(t, home, "one")
	mustInstallT3Agy(t, home)
	mine := map[string]string{"notes.txt": "one", "rules/mine.md": "two", "skills/mine/SKILL.md": "three", "skills/c3-board/samples/mine.html": "four"}
	for name, text := range mine {
		writeHostFile(t, text, dir, filepath.FromSlash(name))
	}
	if removed, warnings, err := removeT3AgyHooks(home); err != nil || removed != 1 || len(warnings) != 1 {
		t.Errorf("removed from %d, %q, %v", removed, warnings, err)
	}
	if got := filesBelow(t, dir); !maps.Equal(got, mine) {
		t.Errorf("left: %q", slices.Sorted(maps.Keys(got)))
	}
	if _, err := os.Stat(filepath.Join(dir, "skills", "c3-attach")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("an empty folder of C3's is left: %v", err)
	}
	// And back again, beside them.
	mustInstallT3Agy(t, home)
	if removed, _, err := removeT3AgyHooks(home); err != nil || removed != 1 || !maps.Equal(filesBelow(t, dir), mine) {
		t.Errorf("the second time: %d, %v, %q", removed, err, filesBelow(t, dir))
	}

	t.Run("without its manifest and hooks", func(t *testing.T) {
		home := t.TempDir()
		dir := agyProfile(t, home, "one")
		mustInstallT3Agy(t, home)
		if err := errors.Join(os.Remove(filepath.Join(dir, "plugin.json")), os.Remove(filepath.Join(dir, "hooks.json"))); err != nil {
			t.Fatal(err)
		}
		if removed, warnings, err := removeT3AgyHooks(home); err != nil || removed != 1 || len(warnings) > 0 {
			t.Errorf("removed from %d, %q, %v", removed, warnings, err)
		}
		if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the plugin's folder is left: %v", err)
		}
	})
}

// The hooks-only plugin of before left room for a user's own rules and skills in the same places.
func TestT3AgyPluginNeverReplacesAFileOfTheUsers(t *testing.T) {
	for _, name := range []string{"rules/AGENTS.md", "skills/c3-board/SKILL.md", "skills/c3-board/samples/options.html"} {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			dir := agyProfile(t, home, "one")
			writeHostFile(t, `{"name":"c3-t3"}`, dir, "plugin.json")
			writeHostFile(t, "my own", dir, filepath.FromSlash(name))
			before := filesBelow(t, dir)
			installed, warnings, err := installT3AgyHooks(home, "")
			if err != nil || installed != 0 || len(warnings) != 1 || !strings.Contains(warnings[0], "is not C3's") {
				t.Errorf("installed in %d, %q, %v", installed, warnings, err)
			}
			if got := filesBelow(t, dir); !maps.Equal(got, before) {
				t.Errorf("the plugin has now %q", got)
			}
			blocked := filepath.Join(dir, filepath.FromSlash(name)) + " is not C3's; move it elsewhere"
			if got := t3AgyHooksState(home, ""); got != "kept out of 1 profile(s) ("+blocked+")" {
				t.Errorf("the state is %q", got)
			}
			agyProfile(t, home, "two") // `t3 on` can help this one
			if got := t3AgyHooksState(home, ""); got != "missing or outdated in 1 of 1 profile(s); `c3-broker t3 on` puts them back ("+blocked+")" {
				t.Errorf("with another profile the state is %q", got)
			}
			if removed, warnings, err := removeT3AgyHooks(home); err != nil || removed != 1 || len(warnings) != 1 {
				t.Errorf("removed from %d, %q, %v", removed, warnings, err)
			}
			if got := filesBelow(t, dir); !maps.Equal(got, map[string]string{name: "my own"}) {
				t.Errorf("left: %q", got)
			}
		})
	}
}

func TestT3AgyPluginFollowsNoLinkBelowItsFolder(t *testing.T) {
	for _, name := range []string{"rules", "skills", "skills/c3-board", "skills/c3-board/samples", "rules/AGENTS.md"} {
		t.Run(name, func(t *testing.T) {
			home, elsewhere := t.TempDir(), t.TempDir()
			dir := agyProfile(t, home, "one")
			mustInstallT3Agy(t, home)
			link := filepath.Join(dir, filepath.FromSlash(name))
			target := filepath.Join(elsewhere, "target")
			if err := errors.Join(os.Rename(link, target), os.Symlink(target, link)); err != nil {
				t.Fatal(err)
			}
			before := filesBelow(t, elsewhere)
			if installed, warnings, err := installT3AgyHooks(home, ""); err != nil || installed != 0 || len(warnings) != 1 {
				t.Errorf("installed in %d, %q, %v", installed, warnings, err)
			}
			if got := t3AgyHooksState(home, ""); !strings.HasPrefix(got, "no safe Antigravity profiles found") {
				t.Errorf("the state is %q", got)
			}
			if removed, warnings, err := removeT3AgyHooks(home); err != nil || removed != 1 || len(warnings) != 1 { // its hooks must not go on
				t.Errorf("removed from %d, %q, %v", removed, warnings, err)
			}
			if got := filesBelow(t, elsewhere); !maps.Equal(got, before) {
				t.Errorf("behind the link there is now %q", slices.Sorted(maps.Keys(got)))
			}
			if _, err := os.Lstat(link); err != nil {
				t.Errorf("the link is gone: %v", err)
			}
			if _, err := os.Lstat(filepath.Join(dir, "hooks.json")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("the hooks are left: %v", err)
			}
		})
	}
}

// saveT3Setup has C3 remember a T3 as `c3-broker t3 on` does.
func saveT3Setup(t *testing.T, isOn bool) (home string) {
	t.Helper()
	home = t.TempDir()
	adapter := writeHostFile(t, "#!/bin/sh\nexec sleep 60\n", t.TempDir(), "c3-t3-adapter")
	if err := errors.Join(os.Chmod(adapter, 0o700), (&t3.Setup{Home: home, Command: "/bin/false", Adapter: adapter}).Save(), t3.SetOn(isOn)); err != nil {
		t.Fatal(err)
	}
	return home
}

func TestAnUpdateRenewsAntigravityInT3(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("CODEX_HOME", "")
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	home := saveT3Setup(t, true)
	old, later := agyProfile(t, home, "old"), agyProfile(t, home, "later")
	// What an earlier C3 left there, which had only hooks.
	writeHostFile(t, `{"name":"c3-t3","version":"0.6.1"}`, old, "plugin.json")
	writeHostFile(t, `{"c3-t3":{"PreToolUse":[{"hooks":[{"command":"c3-broker agy-pretooluse-hook --t3"}]}]}}`, old, "hooks.json")
	if err := refreshHosts(); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(filesBelow(t, old), filesBelow(t, later)) || filesBelow(t, old)["rules/AGENTS.md"] == "" {
		t.Errorf("the old profile has %d files, the later one %d", len(filesBelow(t, old)), len(filesBelow(t, later)))
	}

	// One that can't have it stops neither the others nor the update.
	if err := errors.Join(os.Symlink(home, filepath.Join(home, "userdata", "providers", "antigravity", "linked")), os.Remove(filepath.Join(later, "rules", "AGENTS.md"))); err != nil {
		t.Fatal(err)
	}
	if err := refreshHosts(); err != nil || filesBelow(t, later)["rules/AGENTS.md"] == "" {
		t.Errorf("beside a profile that is a link: %v", err)
	}

	// It is gone for good once T3 support is off.
	if _, _, err := removeT3AgyHooks(home); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(t3.SetOn(false), refreshHosts()); err != nil || len(filesBelow(t, later)) > 0 {
		t.Errorf("with T3 support off: %v, %q", err, filesBelow(t, later))
	}
}

func TestTheBrokersStartRenewsAntigravityInT3(t *testing.T) {
	daemonWithTelegram(t)
	dir := agyProfile(t, saveT3Setup(t, true), "new since")
	ended := make(chan error, 1)
	go func() { ended <- runDaemon() }()
	for end := time.Now().Add(20 * time.Second); len(filesBelow(t, dir)) == 0; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Error("the plugin isn't there")
			break
		}
	}
	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := <-ended; err != nil {
		t.Fatal(err)
	}
	files, err := t3AgyPluginFiles("")
	if got := filesBelow(t, dir); err != nil || len(got) != len(files) {
		t.Errorf("the plugin has %s (%v)", fmt.Sprint(slices.Sorted(maps.Keys(got))), err)
	}
}
