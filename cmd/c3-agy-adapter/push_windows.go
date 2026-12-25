//go:build windows

package main

import (
	"net"
	"os"
	"path/filepath"
)

func verifyPeerSameUser(_ net.Conn) error {
	return nil
}

func verifyPeerCred(_ net.Conn) error {
	return nil
}

// verifyPushServer: Windows has no peer credentials for AF_UNIX here; the
// socket lives under the user's own profile.
func verifyPushServer(net.Conn, int) error {
	return nil
}

// checkPushSocketPath: Windows has no Unix owner/mode bits to check.
func checkPushSocketPath(string) error {
	return nil
}

func agyRuntimeDir() (string, error) {
	if local := os.Getenv("LOCALAPPDATA"); local != "" {
		return local, nil
	}
	return filepath.Join(os.TempDir(), "c3"), nil
}

// privateSocketDir creates the push socket directory under the user's own
// profile; Windows has no Unix owner/mode bits to validate.
func privateSocketDir(dir string) (string, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	return dir, nil
}
