//go:build darwin

package proctree

import (
	"bytes"
	"os"

	"github.com/Andrometiq/c3/internal/hostid"
	"golang.org/x/sys/unix"
)

func darwinProcComm(pid int) string {
	info, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil || info == nil {
		return ""
	}
	raw := info.Proc.P_comm[:]
	if i := bytes.IndexByte(raw, 0); i >= 0 {
		raw = raw[:i]
	}
	return string(raw)
}

func platformCLISessionPID(startPID int) int {
	return cliSessionPIDFromReaders(startPID, hostid.PlatformProcReaders(), darwinProcComm)
}

func platformBestEffortCallerPID() int {
	return cliSessionPIDFromReaders(os.Getppid(), hostid.PlatformProcReaders(), darwinProcComm)
}
