//go:build !linux && !windows

package main

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"

	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/peercred"
)

func verifyPeerSameUser(conn net.Conn) error {
	if runtime.GOOS == "darwin" {
		return peercred.VerifySameUser(conn)
	}
	return nil
}

func verifyPeerCred(conn net.Conn) error {
	// The socket directory is a validated 0700 directory of this user and the
	// socket file is 0600, restricting access to the current user. On macOS,
	// also enforce LOCAL_PEERCRED same-user verification; process ancestry is
	// checked on Linux only.
	return verifyPeerSameUser(conn)
}

// verifyPushServer is the client's check on a dialed push control socket
// before anything is sent: on macOS the listener must run as this user
// (LOCAL_PEERCRED); its ancestry is checked on Linux only. Other systems have
// no peer credentials here and rely on checkPushSocketPath.
func verifyPushServer(conn net.Conn, _ int) error {
	if runtime.GOOS == "darwin" {
		return peercred.VerifySameUser(conn)
	}
	return nil
}

func agyRuntimeDir() (string, error) {
	if x := os.Getenv("XDG_RUNTIME_DIR"); x != "" {
		if st, err := os.Stat(x); err == nil && st.IsDir() {
			return x, nil
		}
	}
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
	out, err := exec.Command("ps", "-o", "ppid=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(strings.TrimSpace(string(out)))
}
