//go:build windows

package main

import (
	"net"
	"os"
	"path/filepath"

	"github.com/Andrometiq/c3/internal/osutil"
)

func verifyPeerCred(_ net.Conn) error {
	return nil
}

func agyRuntimeDir() (string, error) {
	if local := os.Getenv("LOCALAPPDATA"); local != "" {
		return local, nil
	}
	return filepath.Join(os.TempDir(), "c3"), nil
}

func processAlive(pid int) bool {
	return osutil.ProcessSignalable(pid)
}

func ancestorPIDs(start int) []int {
	out := []int{start}
	if ppid := os.Getppid(); ppid > 1 && ppid != start {
		out = append(out, ppid)
	}
	return out
}
