//go:build !windows

package main

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"

	"github.com/Andrometiq/c3/internal/peercred"
)

// checkAgyPushSocketPath validates the push control socket and its parent
// directory before dialing: neither may be a symlink, both must be owned by
// the current user, and the parent directory must not be group/world writable.
func checkAgyPushSocketPath(path string) error {
	uid := uint32(os.Getuid())
	fi, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("%s is not a unix socket", path)
	}
	if owner, ok := agyFileOwnerUID(fi); !ok || owner != uid {
		return fmt.Errorf("socket %s is not owned by this user", path)
	}
	dir := filepath.Dir(path)
	di, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !di.IsDir() {
		return fmt.Errorf("socket directory %s is not a directory", dir)
	}
	if owner, ok := agyFileOwnerUID(di); !ok || owner != uid {
		return fmt.Errorf("socket directory %s is not owned by this user", dir)
	}
	if di.Mode().Perm()&0o022 != 0 {
		return fmt.Errorf("socket directory %s is writable by others (mode %04o)", dir, di.Mode().Perm())
	}
	return nil
}

func agyFileOwnerUID(fi os.FileInfo) (uint32, bool) {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}
	return st.Uid, true
}

func agyRuntimeDirReadOnly() string {
	if x := strings.TrimSpace(os.Getenv("XDG_RUNTIME_DIR")); x != "" {
		if st, err := os.Stat(x); err == nil && st.IsDir() {
			return x
		}
	}
	if runtime.GOOS == "linux" {
		canonical := fmt.Sprintf("/run/user/%d", os.Getuid())
		if st, err := os.Stat(canonical); err == nil && st.IsDir() {
			return canonical
		}
	}
	fallback := fmt.Sprintf("%s/c3-%d", os.TempDir(), os.Getuid())
	if fi, err := os.Lstat(fallback); err == nil && fi.IsDir() && fi.Mode().Perm()&0o022 == 0 {
		if owner, ok := agyFileOwnerUID(fi); ok && owner == uint32(os.Getuid()) {
			return fallback
		}
	}
	return ""
}

// verifyAgyPushServerPeer verifies the connected listener runs as this user
// (where peer credentials exist) and, on Linux, reports whether the listener's
// direct parent PID matches expectedAgyPID (so a legacy adapter replying
// "unauthorized peer" to a non-descendant status probe can still be recognized).
func verifyAgyPushServerPeer(conn net.Conn, expectedAgyPID int) (sameUser bool, listenerBelongsToAgy bool) {
	switch runtime.GOOS {
	case "linux":
		uc, ok := conn.(*net.UnixConn)
		if !ok {
			return false, false
		}
		raw, err := uc.SyscallConn()
		if err != nil {
			return false, false
		}
		var pid int
		var uid uint32
		var credErr error
		if err := raw.Control(func(fd uintptr) {
			pid, uid, credErr = peercred.Identity(int(fd))
		}); err != nil || credErr != nil {
			return false, false
		}
		if uid != uint32(os.Getuid()) {
			return false, false
		}
		if expectedAgyPID > 0 && pid > 1 {
			if ppid, err := linuxParentPID(pid); err == nil && ppid == expectedAgyPID {
				return true, true
			}
		}
		return true, false
	case "darwin":
		return peercred.VerifySameUser(conn) == nil, false
	default:
		return true, false
	}
}

func linuxParentPID(pid int) (int, error) {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, err
	}
	s := string(raw)
	closeIdx := strings.LastIndexByte(s, ')')
	if closeIdx < 0 || closeIdx+2 >= len(s) {
		return 0, fmt.Errorf("malformed /proc/%d/stat", pid)
	}
	fields := strings.Fields(s[closeIdx+2:])
	if len(fields) < 2 {
		return 0, fmt.Errorf("short /proc/%d/stat", pid)
	}
	return strconv.Atoi(fields[1])
}
