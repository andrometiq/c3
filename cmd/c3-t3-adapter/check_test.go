package main

import (
	"cmp"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// TestLiveT3 plays C3's T3 support against the installed T3 and Claude, both started for it alone. It takes
// minutes and some model runs, so it needs C3_T3_LIVE=1. C3_T3_STEPS picks some of its steps by words in their names.
func TestLiveT3(t *testing.T) {
	if os.Getenv("C3_T3_LIVE") == "" {
		t.Skip("C3_T3_LIVE is not set")
	}
	folder := t.TempDir()
	build := exec.Command("go", "build", "-o", folder, ".", "../c3-broker")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, output)
	}
	plugin, err := filepath.Abs("../../plugins/c3")
	if err != nil {
		t.Fatal(err)
	}
	codex, _ := exec.LookPath("codex")
	command := exec.Command(filepath.Join(folder, "c3-t3-adapter"), "check", "-t3", cmp.Or(os.Getenv("C3_T3_COMMAND"), "t3"),
		"-broker", cmp.Or(os.Getenv("C3_T3_BROKER"), filepath.Join(folder, "c3-broker")), "-codex", codex, "-plugin", plugin, "-steps", os.Getenv("C3_T3_STEPS"))
	command.Stdout, command.Stderr = os.Stdout, os.Stderr
	if err := command.Run(); err != nil {
		t.Fatal(err)
	}
}
