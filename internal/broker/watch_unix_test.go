//go:build !windows

package broker

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func TestAPipeIsNotSent(t *testing.T) {
	h := newSecretHome(t)
	if err := syscall.Mkfifo(h.at("work/pipe"), 0o600); err != nil {
		t.Skip(err)
	}
	if _, err := h.openIn(h.at("work"), h.at("work/pipe")); err == nil {
		t.Error("it was opened")
	}
}

// Whoever opens a pipe that nobody writes to waits for ever.
func TestAPipeIsOnlyLookedAt(t *testing.T) {
	rig := newWatchRig(t)
	path := filepath.Join(t.TempDir(), "pipe")
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Skip(err)
	}
	rig.says("/watch file " + path)
	rig.after(watchFileEvery)
	rig.expect("a pipe", "pipe changes")
}

func TestTheReasonOfAWatchDoesNotNameThePath(t *testing.T) {
	rig := newWatchRig(t)
	path := filepath.Join(t.TempDir(), "loop")
	if err := os.Symlink(path, path); err != nil {
		t.Fatal(err)
	}
	rig.says("/watch file " + path)
	if text := rig.sent()[0]; !strings.HasPrefix(text, "No watch was made: C3 can't look at that file: ") || strings.Contains(text, "loop") {
		t.Errorf("the chat got %q", text)
	}
}
