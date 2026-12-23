//go:build !windows

package main

import (
	"errors"
	"io"
	"os"
	"strconv"
	"strings"
	"syscall"

	"github.com/Andrometiq/c3/internal/osutil"
)

func isConnRefused(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED)
}

// singletonLockFree reports whether no broker lives, by trying the lock on its
// pid file without changing the file. A child of a killed broker can still hold
// the lock, so a held lock counts as free if the pid in the file is of a dead
// process. An empty file belongs to a broker that is starting.
func singletonLockFree(pidPath string) bool {
	f, err := os.OpenFile(pidPath, os.O_RDWR, 0)
	if err != nil {
		return os.IsNotExist(err)
	}
	defer f.Close()
	if syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) == nil {
		return true
	}
	data, _ := io.ReadAll(f)
	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	return err == nil && pid > 1 && (syscall.Kill(pid, 0) == syscall.ESRCH || osutil.IsZombie(pid))
}
