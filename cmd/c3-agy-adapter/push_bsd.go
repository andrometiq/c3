//go:build !linux && !windows

package main

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"

	"github.com/Andrometiq/c3/internal/osutil"
)

func verifyPeerCred(_ net.Conn) error {
	// Socket directory is 0700 and socket file is 0600, restricting access to the
	// current user on BSD/macOS.
	return nil
}

func agyRuntimeDir() (string, error) {
	if x := os.Getenv("XDG_RUNTIME_DIR"); x != "" {
		if st, err := os.Stat(x); err == nil && st.IsDir() {
			return x, nil
		}
	}
	return fmt.Sprintf("%s/c3-%d", os.TempDir(), os.Getuid()), nil
}

func processAlive(pid int) bool {
	return osutil.ProcessSignalable(pid)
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
