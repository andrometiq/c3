//go:build !windows

package updater

import (
	"fmt"
	"os"
	"syscall"
)

// lockUpdateDir keeps two updates out of one folder. It locks the folder
// itself, so no lock file is left behind, and fails only while another update
// holds the lock: some file systems can't lock a folder, and that must not stop
// an update.
func lockUpdateDir(dir string) (unlock func(), err error) {
	f, err := os.Open(dir)
	if err != nil {
		return func() {}, nil
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err == syscall.EWOULDBLOCK {
		_ = f.Close()
		return nil, fmt.Errorf("another update is already in progress in %s", dir)
	}
	return func() { _ = f.Close() }, nil
}
