package osutil

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"testing"
	"time"
)

func TestProcessHelpersLiveAndZombie(t *testing.T) {
	live := exec.Command("sleep", "60")
	if err := live.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Process.Kill(); _ = live.Wait() })
	if !ProcessSignalable(live.Process.Pid) {
		t.Fatalf("live child pid %d not signalable", live.Process.Pid)
	}
	if IsZombie(live.Process.Pid) {
		t.Fatalf("live child pid %d reported as zombie", live.Process.Pid)
	}

	// Start a child and leave it unreaped so the kernel holds it as a real zombie.
	cmd := exec.Command("sh", "-c", "exit 0")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	reaped := false
	t.Cleanup(func() {
		if !reaped {
			_ = cmd.Wait()
		}
	})
	_, _ = io.ReadAll(out)
	pid := cmd.Process.Pid

	statPath := "/proc/" + strconv.Itoa(pid) + "/stat"
	deadline := time.Now().Add(5 * time.Second)
	becameZombie := false
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(statPath)
		if err == nil {
			if end := bytes.LastIndexByte(raw, ')'); end >= 0 && end+2 < len(raw) && raw[end+2] == 'Z' {
				becameZombie = true
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !becameZombie {
		t.Fatalf("child pid %d did not enter zombie state in %s", pid, statPath)
	}

	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("kill(zombie %d, 0) = %v, want nil (so ProcessSignalable must rely on IsZombie)", pid, err)
	}
	if !IsZombie(pid) {
		t.Fatalf("IsZombie(%d) = false for zombie child", pid)
	}
	if ProcessSignalable(pid) {
		t.Fatalf("ProcessSignalable(%d) = true for zombie child", pid)
	}

	if err := cmd.Wait(); err != nil {
		t.Fatalf("reap zombie: %v", err)
	}
	reaped = true
	if IsZombie(pid) {
		t.Fatalf("IsZombie(%d) = true after reap", pid)
	}
	if ProcessSignalable(pid) {
		t.Fatalf("ProcessSignalable(%d) = true after reap", pid)
	}
}
