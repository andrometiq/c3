//go:build !windows

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// checkPushSocketPath is the client's check on a push control socket path
// before it dials: the socket and the directory holding it must be this
// user's, neither a symlink, and the directory writable by no one else (or
// someone else could put their own listener in its place).
func checkPushSocketPath(path string) error {
	uid := uint32(os.Getuid())
	fi, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("%s is not a unix socket (symlinks are not followed)", path)
	}
	if owner, ok := fileOwnerUID(fi); !ok || owner != uid {
		return fmt.Errorf("socket %s is not owned by this user", path)
	}
	dir := filepath.Dir(path)
	di, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !di.IsDir() {
		return fmt.Errorf("socket directory %s is not a directory (symlinks are not followed)", dir)
	}
	if owner, ok := fileOwnerUID(di); !ok || owner != uid {
		return fmt.Errorf("socket directory %s is not owned by this user", dir)
	}
	if di.Mode().Perm()&0o022 != 0 {
		return fmt.Errorf("socket directory %s is writable by others (mode %04o)", dir, di.Mode().Perm())
	}
	return nil
}

func fileOwnerUID(fi os.FileInfo) (uint32, bool) {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}
	return st.Uid, true
}
