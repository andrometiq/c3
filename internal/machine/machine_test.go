package machine

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestRead(t *testing.T) {
	proc, sys := t.TempDir(), t.TempDir()
	write := func(path, text string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if empty := read(proc, sys); empty.MemoryTotal != 0 || empty.Load != nil || empty.IsCPUKnown || empty.IsOnBattery {
		t.Errorf("read from nothing: %+v", empty)
	}
	write(proc+"/meminfo", "MemTotal:       1000 kB\nMemFree:  1 kB\nMemAvailable:    400 kB\nSwapTotal:      0 kB\nSwapFree:   0 kB\n")
	write(proc+"/loadavg", "0.50 1.25 2.00 1/200 4242\n")
	write(sys+"/class/power_supply/AC/type", "Mains\n")
	write(sys+"/class/power_supply/BAT0/type", "Battery\n")
	write(sys+"/class/power_supply/BAT0/status", "Charging\n")
	write(sys+"/class/power_supply/BAT0/capacity", "80\n")
	machine := read(proc, sys)
	if machine.MemoryUsed != 600<<10 || machine.MemoryTotal != 1000<<10 || machine.SwapTotal != 0 || fmt.Sprint(machine.Load) != "[0.5 1.25 2]" || machine.IsOnBattery {
		t.Errorf("read %+v", machine)
	}
	write(sys+"/class/power_supply/BAT0/status", "Discharging\n")
	write(proc+"/meminfo", "MemTotal: 1000 kB\nSwapTotal: 50 kB\nSwapFree: 20 kB\n")
	if machine := read(proc, sys); !machine.IsOnBattery || machine.Battery != 80 || machine.SwapUsed != 30<<10 || machine.MemoryTotal != 0 {
		t.Errorf("read %+v", machine)
	}
}

func TestCPUUse(t *testing.T) {
	const before = "cpu  100 0 100 700 100 0 0 0 0 0\ncpu0 1 1 1 1\n"
	if use, isKnown := cpuUse(before, "cpu  160 0 100 735 105 0 0 0 0 0\n"); !isKnown || use != 60 {
		t.Errorf("60 of 100 ticks were in use, not %v (%v)", use, isKnown)
	}
	for _, after := range []string{"", before, "cpu  200 0 100 600 100 0 0 0\n"} {
		if use, isKnown := cpuUse(before, after); isKnown {
			t.Errorf("%v out of %q", use, after)
		}
	}
}

func output(t *testing.T, folder string, args ...string) string {
	t.Helper()
	out, err := exec.Command("git", append([]string{"-C", folder}, args...)...).Output()
	if err != nil {
		t.Fatalf("git %v: %v", args, err)
	}
	return string(out)
}

func TestReadGit(t *testing.T) {
	for _, setting := range os.Environ() { // in a commit hook they name the repository of the commit
		if name, value, _ := strings.Cut(setting, "="); strings.HasPrefix(name, "GIT_") {
			t.Setenv(name, value) // it comes back after the test
			_ = os.Unsetenv(name)
		}
	}
	folder := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", folder, "-c", "user.name=x", "-c", "user.email=x@example.com", "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false"}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v %s", args, err, out)
		}
	}
	if git := ReadGit(t.Context(), folder); git != (Git{}) {
		t.Errorf("no repository, and still %+v", git)
	}
	run("init", "-q", "-b", "main")
	run("commit", "-q", "--allow-empty", "-m", "one")
	run("branch", "base")
	run("branch", "--set-upstream-to=base")
	run("commit", "-q", "--allow-empty", "-m", "two")
	if err := os.WriteFile(filepath.Join(folder, "new file"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if git := ReadGit(t.Context(), folder); git != (Git{Branch: "main", Changed: 1, Ahead: 1}) {
		t.Errorf("read %+v", git)
	}
	copied := filepath.Join(t.TempDir(), "copy")
	run("worktree", "add", "-q", "--detach", copied, "base")
	if git := ReadGit(t.Context(), copied); !git.IsWorktree || !strings.HasPrefix(git.Branch, "detached at ") {
		t.Errorf("a worktree is %+v", git)
	}

	if runtime.GOOS == "windows" {
		return
	}
	// What the repository names must not run: its .gitattributes come from others, and its settings may.
	ran := filepath.Join(t.TempDir(), "ran")
	names := func(where, filter string) {
		run("-C", where, "config", "filter."+filter+".clean", "echo clean >> '"+ran+"'; cat")
		run("-C", where, "config", "filter."+filter+".process", "echo process >> '"+ran+"'")
		run("-C", where, "config", "filter."+filter+".required", "true")
		run("-C", where, "config", "core.fsmonitor", "echo fsmonitor >> '"+ran+"'")
		if err := os.WriteFile(filepath.Join(folder, where, ".git", "info", "attributes"), []byte("* filter="+filter+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(folder, where, "tracked"), []byte("two"), 0o600); err != nil { // as long as before, so that git has to look
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(folder, "tracked"), []byte("one"), 0o600); err != nil {
		t.Fatal(err)
	}
	run("init", "-q", "inner")
	run("-C", "inner", "commit", "-q", "--allow-empty", "-m", "one")
	if err := os.WriteFile(filepath.Join(folder, "inner", "tracked"), []byte("one"), 0o600); err != nil {
		t.Fatal(err)
	}
	run("-C", "inner", "add", "tracked")
	run("-C", "inner", "commit", "-q", "-m", "two")
	run("add", "tracked")
	run("update-index", "--add", "--cacheinfo", "160000,"+strings.TrimSpace(output(t, folder, "-C", "inner", "rev-parse", "HEAD"))+",inner")
	run("commit", "-q", "-m", "three")
	names("inner", "Evil.One")
	names(".", "Evil.One")
	git := ReadGit(t.Context(), folder)
	if text, err := os.ReadFile(ran); err == nil {
		t.Errorf("git started %q", text)
	}
	if git != (Git{Branch: "main", Changed: 2, Ahead: 2}) {
		t.Errorf("with a filter: %+v", git)
	}
	names(".", "Other")
	run("config", "--unset", "filter.Other.clean")
	if git := ReadGit(t.Context(), folder); git.Changed != 2 {
		t.Errorf("with a filter that only stays open: %+v", git)
	}
	names(".", "a=b") // git's -c can't name it
	if git := ReadGit(t.Context(), folder); git != (Git{}) {
		t.Errorf("with a filter that can't be turned off: %+v", git)
	}
	if text, err := os.ReadFile(ran); err == nil {
		t.Errorf("git started %q", text)
	}

	slow := t.TempDir()
	if err := os.WriteFile(filepath.Join(slow, "git"), []byte("#!/bin/sh\nsleep 30\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", slow+string(os.PathListSeparator)+os.Getenv("PATH"))
	short, stop := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer stop()
	began := time.Now()
	if git := ReadGit(short, folder); git != (Git{}) || time.Since(began) > 2*time.Second {
		t.Errorf("a slow git gave %+v after %v", git, time.Since(began))
	}
}
