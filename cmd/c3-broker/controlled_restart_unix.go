//go:build !windows

package main

import (
	"errors"
	"os"
	"syscall"
)

func isConnRefused(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED)
}

// singletonLockFree reports whether no broker lives, by trying the lock on its
// pid file without changing the file.
func singletonLockFree(pidPath string) bool {
	f, err := os.OpenFile(pidPath, os.O_RDWR, 0)
	if err != nil {
		return os.IsNotExist(err)
	}
	defer f.Close()
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) == nil
}
