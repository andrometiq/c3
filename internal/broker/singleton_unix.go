//go:build !windows

package broker

import (
	"fmt"
	"os"
	"strconv"
	"syscall"
	"time"
)

// SingletonLock represents a held flock. Caller must Release on shutdown.
type SingletonLock struct {
	fd      int
	pidFile string
}

// AcquireSingleton ensures only one broker runs. Spec §4.2.2:
//
//   - flock(LOCK_EX | LOCK_NB) on pidFile.
//   - On EWOULDBLOCK/EAGAIN: another live process holds the kernel flock on
//     this inode. Try again for a moment, since it may be a broker that is
//     ending or a command that lets go at once, then fail. Never unlink pidFile.
//   - On success: write own pid, do NOT close fd (closing releases flock).
func AcquireSingleton(pidFile string) (*SingletonLock, error) {
	if err := ensureParentDir(pidFile); err != nil {
		return nil, fmt.Errorf("ensure pid-file dir: %w", err)
	}

	fd, err := lockPidFile(pidFile)
	for try := 0; try < 10 && isLocked(err); try++ {
		time.Sleep(20 * time.Millisecond)
		fd, err = lockPidFile(pidFile)
	}
	if isLocked(err) {
		return nil, fmt.Errorf("broker already running (pid file %s held)", pidFile)
	}
	if err != nil {
		return nil, fmt.Errorf("lock pid file %s: %w", pidFile, err)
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

// lockPidFile opens and locks pidFile. Closed on exec: a child process that
// inherited it would keep the lock after the broker has ended.
func lockPidFile(pidFile string) (int, error) {
	fd, err := syscall.Open(pidFile, syscall.O_CREAT|syscall.O_RDWR|syscall.O_CLOEXEC, 0600)
	if err != nil {
		return -1, err
	}
	return lockOpenPidFile(fd, pidFile)
}

// lockOpenPidFile locks fd, or closes it. A file that is no longer at that path
// counts as locked: a broker from before this change deletes it when it ends.
func lockOpenPidFile(fd int, pidFile string) (int, error) {
	err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB)
	if err == nil {
		var open, there syscall.Stat_t
		if syscall.Fstat(fd, &open) == nil && syscall.Stat(pidFile, &there) == nil && open.Dev == there.Dev && open.Ino == there.Ino {
			return fd, nil
		}
		err = syscall.EWOULDBLOCK
	}
	_ = syscall.Close(fd)
	return -1, err
}

// Release clears the PID while holding the lock and releases the flock without
// unlinking pidFile, keeping a single inode so a concurrent starter cannot have
// its locked file removed out from under it.
func (s *SingletonLock) Release() {
	if s == nil || s.fd < 0 {
		return
	}
	_ = syscall.Ftruncate(s.fd, 0)
	_ = syscall.Flock(s.fd, syscall.LOCK_UN)
	_ = syscall.Close(s.fd)
	s.fd = -1
}

func isLocked(err error) bool {
	return err == syscall.EWOULDBLOCK || err == syscall.EAGAIN
}
