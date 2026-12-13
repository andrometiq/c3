//go:build windows

package main

import (
	"net"
	"os"
	"path/filepath"
	"strings"
)

func checkAgyPushSocketPath(path string) error {
	_, err := os.Lstat(path)
	return err
}

func agyRuntimeDirReadOnly() string {
	if local := strings.TrimSpace(os.Getenv("LOCALAPPDATA")); local != "" {
		if st, err := os.Stat(local); err == nil && st.IsDir() {
			return local
		}
	}
	fallback := filepath.Join(os.TempDir(), "c3")
	if st, err := os.Stat(fallback); err == nil && st.IsDir() {
		return fallback
	}
	return ""
}

func verifyAgyPushServerPeer(_ net.Conn, _ int) (bool, bool) {
	return true, false
}
