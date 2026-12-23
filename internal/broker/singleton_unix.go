//go:build !windows

package broker

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
)

// SingletonLock represents a held flock. Caller must Release on shutdown.
type SingletonLock struct {
	fd      int
	pidFile string
}

// AcquireSingleton ensures only one broker runs. Spec §4.2.2:
//
//   - flock(LOCK_EX | LOCK_NB) on pidFile.
//   - On EWOULDBLOCK: read pid; if alive, return error (sibling won race).
//     If dead, unlink stale pid file and retry once.
//   - On success: write own pid, do NOT close fd (closing releases flock).
func AcquireSingleton(pidFile string) (*SingletonLock, error) {
	if err := ensureParentDir(pidFile); err != nil {
		return nil, fmt.Errorf("ensure pid-file dir: %w", err)
	}

	for attempt := 0; attempt < 2; attempt++ {
		fd, err := syscall.Open(pidFile, syscall.O_CREAT|syscall.O_RDWR, 0600)
		if err != nil {
			return nil, fmt.Errorf("open pid file %s: %w", pidFile, err)
		}

		if err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			_ = syscall.Close(fd)
			if !isLocked(err) {
				return nil, fmt.Errorf("flock %s: %w", pidFile, err)
			}
			alive, err := pidAlive(pidFile)
			if os.IsNotExist(err) {
				continue // its holder is about to unlock; by now a next one's file may be there
			}
			if alive {
				return nil, fmt.Errorf("broker already running (pid file %s held)", pidFile)
			}
			if err := os.Remove(pidFile); err != nil && !os.IsNotExist(err) {
				return nil, fmt.Errorf("remove stale pid file: %w", err)
			}
			continue
		}

		if !isFileAt(pidFile, fd) { // its last holder deleted it before we had the lock
			_ = syscall.Close(fd)
			continue
		}

		_ = syscall.Ftruncate(fd, 0)
		ourPid := os.Getpid()
		_, err = syscall.Write(fd, []byte(strconv.Itoa(ourPid)+"\n"))
		if err != nil {
			_ = syscall.Close(fd)
			return nil, fmt.Errorf("write pid: %w", err)
		}
		// Do NOT close fd — closing releases the flock.
		return &SingletonLock{fd: fd, pidFile: pidFile}, nil
	}

	return nil, fmt.Errorf("could not acquire singleton lock on %s", pidFile)
}

// Release removes the pid file and releases the flock, in that order: once it is
// released, the file at that path may be the next holder's.
func (s *SingletonLock) Release() {
	if s == nil {
		return
	}
	_ = os.Remove(s.pidFile)
	_ = syscall.Flock(s.fd, syscall.LOCK_UN)
	_ = syscall.Close(s.fd)
}

func isFileAt(path string, fd int) bool {
	var open, there syscall.Stat_t
	return syscall.Fstat(fd, &open) == nil && syscall.Stat(path, &there) == nil && open.Dev == there.Dev && open.Ino == there.Ino
}

func isLocked(err error) bool {
	return err == syscall.EWOULDBLOCK || err == syscall.EAGAIN
}

func pidAlive(pidFile string) (bool, error) {
	data, err := os.ReadFile(pidFile)
	if err != nil {
		return false, err
	}
	pidStr := strings.TrimSpace(string(data))
	pid, err := strconv.Atoi(pidStr)
	if err != nil || pid <= 0 {
		return false, fmt.Errorf("invalid pid in file: %q", pidStr)
	}
	if err := syscall.Kill(pid, 0); err != nil {
		if err == syscall.ESRCH {
			return false, nil
		}
		if err == syscall.EPERM {
			return true, nil
		}
		return false, err
	}
	return true, nil
}

// NOTE (recovery audit broker-lifecycle-5, 2026-06-22): we deliberately do NOT
// add a /proc/<pid>/comm "is it really a c3-broker?" check here. pidAlive is
// consulted ONLY when flock(LOCK_EX|LOCK_NB) already FAILED — i.e. a live
// process is holding the lock on THIS pid file, which can only be a real broker.
// A reboot that leaves a stale pid file releases the dead holder's flock, so the
// next broker's flock simply SUCCEEDS and pidAlive is never reached. Adding a
// comm/start-time downgrade in the flock-held path would only WEAKEN the
// singleton guarantee (a false "stale" would unlink + let a second broker win),
// guarding a near-unreachable pid-reuse case at real cost. flock is the
// authority; keep pidAlive a pure liveness check.
