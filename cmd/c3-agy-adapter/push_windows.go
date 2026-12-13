//go:build windows

package main

import (
	"net"
	"os"
	"path/filepath"
	"unsafe"

	"golang.org/x/sys/windows"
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

// ancestorPIDs lists start and its parents from one process snapshot, so the
// hook (agy → shell → c3-agy-adapter) finds its own agy's socket.
func ancestorPIDs(start int) []int {
	parents := map[uint32]uint32{}
	if snap, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPPROCESS, 0); err == nil {
		var entry windows.ProcessEntry32
		entry.Size = uint32(unsafe.Sizeof(entry))
		for err = windows.Process32First(snap, &entry); err == nil; err = windows.Process32Next(snap, &entry) {
			parents[entry.ProcessID] = entry.ParentProcessID
		}
		_ = windows.CloseHandle(snap)
	}
	out := []int{start}
	pid := uint32(start)
	for i := 0; i < 32; i++ {
		ppid, ok := parents[pid]
		if !ok || ppid == 0 || ppid == pid {
			break
		}
		out = append(out, int(ppid))
		pid = ppid
	}
	if len(out) == 1 {
		if ppid := os.Getppid(); ppid > 1 && ppid != start {
			out = append(out, ppid)
		}
	}
	return out
}
