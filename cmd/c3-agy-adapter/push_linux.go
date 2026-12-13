//go:build linux

package main

import (
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/peercred"
)

// verifyPeerSameUser checks that the Unix peer runs as this user and that this
// adapter has not been reparented away from its agy process. Used for read-only
// status probes (e.g. `c3-broker agy-resume` waiting for MCP readiness, which
// sits outside agy's descendant tree).
func verifyPeerSameUser(conn net.Conn) error {
	_, uid, err := unixPeerIdentity(conn)
	if err != nil {
		return err
	}
	if uid != uint32(os.Getuid()) {
		return fmt.Errorf("peer uid %d != current uid %d", uid, os.Getuid())
	}
	owner := startupParentPID
	if owner <= 1 || currentParentPID() != owner {
		return fmt.Errorf("adapter no longer runs under its agy process (started under pid %d)", owner)
	}
	return nil
}

// verifyPeerCred admits a push-control peer only when the kernel says it runs
// as this user AND it is a process inside this adapter's own agy: a
// descendant of startupParentPID (the hook runs as agy → sh → c3-agy-adapter,
// `register` as agy → the agent's shell → c3-agy-adapter). A same-user process
// from another agy session, or one whose ancestry can't be read, is refused:
// `register` replaces the language-server address and token and `pop_ui`
// moves the conversation, so a foreign peer would hijack this session.
func verifyPeerCred(conn net.Conn) error {
	pid, uid, err := unixPeerIdentity(conn)
	if err != nil {
		return err
	}
	if uid != uint32(os.Getuid()) {
		return fmt.Errorf("peer uid %d != current uid %d", uid, os.Getuid())
	}
	return peerInOwnAgy(pid)
}

// verifyPushServer is the client's check, run on a freshly dialed push
// control socket before anything is sent (`register` sends agy's CSRF token):
// the listener must run as this user and be the c3 adapter of this process's
// agy. owner is the agy pid the socket is named after; the listener must be its
// child. With owner 0 (an explicit C3_AGY_PUSH_SOCK) the listener's parent must
// be one of this process's ancestors.
func verifyPushServer(conn net.Conn, owner int) error {
	pid, uid, err := unixPeerIdentity(conn)
	if err != nil {
		return err
	}
	if uid != uint32(os.Getuid()) {
		return fmt.Errorf("listener runs as uid %d, not this user (uid %d)", uid, os.Getuid())
	}
	if pid <= 1 {
		return fmt.Errorf("listener pid %d unknown", pid)
	}
	ppid, err := parentPID(pid)
	if err != nil {
		return fmt.Errorf("listener pid %d: %w", pid, err)
	}
	if owner > 0 {
		if ppid != owner {
			return fmt.Errorf("listener pid %d is not the c3 adapter of agy pid %d (its parent is %d)", pid, owner, ppid)
		}
		return nil
	}
	for _, ancestor := range ancestorPIDs(os.Getpid()) {
		if ancestor == ppid {
			return nil
		}
	}
	return fmt.Errorf("listener pid %d was not started by an ancestor of this process (its parent is %d)", pid, ppid)
}

// unixPeerIdentity returns the kernel's record (SO_PEERCRED) of the pid and
// uid at the other end of conn.
func unixPeerIdentity(conn net.Conn) (int, uint32, error) {
	uc, ok := conn.(*net.UnixConn)
	if !ok {
		return 0, 0, errors.New("not a unix socket")
	}
	raw, err := uc.SyscallConn()
	if err != nil {
		return 0, 0, fmt.Errorf("peer cred syscall conn: %w", err)
	}
	var pid int
	var uid uint32
	var credErr error
	if err := raw.Control(func(fd uintptr) {
		pid, uid, credErr = peercred.Identity(int(fd))
	}); err != nil {
		return 0, 0, fmt.Errorf("peer cred control: %w", err)
	}
	if credErr != nil {
		return 0, 0, fmt.Errorf("getsockopt SO_PEERCRED: %w", credErr)
	}
	return pid, uid, nil
}

// peerInOwnAgy reports whether pid descends from this adapter's agy process.
// Once the adapter has been reparented (its agy is gone) no peer is admitted:
// the pid may already name another process.
func peerInOwnAgy(pid int) error {
	owner := startupParentPID
	if owner <= 1 || currentParentPID() != owner {
		return fmt.Errorf("adapter no longer runs under its agy process (started under pid %d)", owner)
	}
	if pid <= 1 {
		return fmt.Errorf("peer pid %d unknown", pid)
	}
	if !processDescendsFrom(pid, owner) {
		return fmt.Errorf("peer pid %d is not inside this adapter's agy process (pid %d)", pid, owner)
	}
	return nil
}

// processDescendsFrom walks pid's parents (procfs) looking for ancestor. An
// unreadable link ends the walk with false: unknown ancestry is never trusted.
func processDescendsFrom(pid, ancestor int) bool {
	for i := 0; i < 64 && pid > 1; i++ {
		ppid, err := parentPID(pid)
		if err != nil || ppid <= 0 || ppid == pid {
			return false
		}
		if ppid == ancestor {
			return true
		}
		pid = ppid
	}
	return false
}

func agyRuntimeDir() (string, error) {
	if x := os.Getenv("XDG_RUNTIME_DIR"); x != "" {
		if st, err := os.Stat(x); err == nil && st.IsDir() {
			return x, nil
		}
	}
	canonical := fmt.Sprintf("/run/user/%d", os.Getuid())
	if st, err := os.Stat(canonical); err == nil && st.IsDir() {
		return canonical, nil
	}
	// The temp-dir fallback is shared and writable by everyone: accept it only
	// as this user's own private directory, as the broker does for its socket.
	return broker.ValidateOrCreatePrivateDir(fmt.Sprintf("%s/c3-%d", os.TempDir(), os.Getuid()))
}

// privateSocketDir creates or validates the directory holding the push
// sockets: this user's, mode 0700, not a symlink.
func privateSocketDir(dir string) (string, error) {
	return broker.ValidateOrCreatePrivateDir(dir)
}

func ancestorPIDs(start int) []int {
	out := make([]int, 0, 8)
	pid := start
	for i := 0; i < 32 && pid > 1; i++ {
		out = append(out, pid)
		ppid, err := parentPID(pid)
		if err != nil || ppid <= 0 || ppid == pid {
			break
		}
		pid = ppid
	}
	return out
}

func parentPID(pid int) (int, error) {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, err
	}
	s := string(b)
	rparen := strings.LastIndex(s, ")")
	if rparen < 0 || rparen+2 >= len(s) {
		return 0, fmt.Errorf("parse /proc/%d/stat", pid)
	}
	fields := strings.Fields(s[rparen+2:])
	if len(fields) < 2 {
		return 0, fmt.Errorf("short /proc/%d/stat", pid)
	}
	return strconv.Atoi(fields[1])
}
