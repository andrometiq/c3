//go:build !windows

package broker

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestAcquireSingleton_LockedEmptyOrStalePidNotUnlinked(t *testing.T) {
	for _, tc := range []struct {
		name    string
		content string
	}{
		{name: "empty file while holder holds flock", content: ""},
		{name: "dead pid while holder holds flock", content: "999999\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pidFile := filepath.Join(t.TempDir(), "broker.pid")
			fd, err := syscall.Open(pidFile, syscall.O_CREAT|syscall.O_RDWR, 0o600)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer syscall.Close(fd)
			if tc.content != "" {
				if _, err := syscall.Write(fd, []byte(tc.content)); err != nil {
					t.Fatalf("write: %v", err)
				}
			}
			if err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
				t.Fatalf("flock: %v", err)
			}
			before, err := os.Stat(pidFile)
			if err != nil {
				t.Fatalf("stat before: %v", err)
			}

			lock, err := AcquireSingleton(pidFile)
			if err == nil {
				lock.Release()
				t.Fatal("AcquireSingleton succeeded while another fd held flock on pidFile")
			}

			after, err := os.Stat(pidFile)
			if err != nil {
				t.Fatalf("stat after: %v", err)
			}
			if !os.SameFile(before, after) {
				t.Fatal("AcquireSingleton unlinked and replaced the locked pid file inode")
			}
		})
	}
}

// Another process may hold the lock for an instant only.
func TestAcquireSingleton_OutlastsAShortLock(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "broker.pid")
	probe, err := lockPidFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(30*time.Millisecond, func() { _ = syscall.Close(probe) })
	lock, err := AcquireSingleton(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	lock.Release()
}

// A broker from before the lock file stayed in place deletes it when it ends. One
// that opened it just before must not take the deleted file for the lock.
func TestLockOpenPidFile_RefusesADeletedFile(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "broker.pid")
	for _, replaced := range []bool{false, true} {
		fd, err := syscall.Open(pidFile, syscall.O_CREAT|syscall.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(pidFile); err != nil {
			t.Fatal(err)
		}
		if replaced {
			if err := os.WriteFile(pidFile, nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if fd, err := lockOpenPidFile(fd, pidFile); !isLocked(err) {
			_ = syscall.Close(fd)
			t.Errorf("replaced=%t: err=%v, want the file to count as locked", replaced, err)
		}
	}
}

func TestLockPidFile_IsClosedOnExec(t *testing.T) {
	fd, err := lockPidFile(filepath.Join(t.TempDir(), "broker.pid"))
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	if flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0); err != nil || flags&unix.FD_CLOEXEC == 0 {
		t.Fatalf("fd flags %#x, %v: a child process would keep the lock", flags, err)
	}
}

func TestSingletonRelease_ClearsPidWithoutUnlinkingInode(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "broker.pid")
	lock, err := AcquireSingleton(pidFile)
	if err != nil {
		t.Fatalf("AcquireSingleton: %v", err)
	}
	before, err := os.Stat(pidFile)
	if err != nil {
		t.Fatalf("stat before Release: %v", err)
	}

	lock.Release()

	after, err := os.Stat(pidFile)
	if err != nil {
		t.Fatalf("pid file missing after Release (unlinking inode races a concurrent starter): %v", err)
	}
	if !os.SameFile(before, after) {
		t.Fatal("Release replaced pid file inode")
	}
	data, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("read pid file after Release: %v", err)
	}
	if len(data) != 0 {
		t.Fatalf("pid file after Release = %q; want empty so status/stop/restart see broker stopped", string(data))
	}
}

func TestTheLockHoldsAcrossARestart(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "broker.pid")
	for range 300 {
		first, err := AcquireSingleton(pidFile)
		if err != nil {
			t.Fatal(err)
		}
		next := make(chan *SingletonLock)
		go func() {
			for {
				if second, err := AcquireSingleton(pidFile); err == nil {
					next <- second
					return
				}
			}
		}()
		first.Release()
		second := <-next
		// One try: AcquireSingleton would wait out its retries in every round.
		if third, err := lockPidFile(pidFile); err == nil {
			_ = syscall.Close(third)
			t.Fatal("a third took the lock from the second")
		}
		second.Release()
	}
}
