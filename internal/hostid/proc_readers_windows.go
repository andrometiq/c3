package hostid

import (
	"os"
	"unsafe"

	"golang.org/x/sys/windows"
)

// PlatformProcReaders reads parents from a process snapshot; the arguments of
// another process are not to be had on Windows.
func PlatformProcReaders() ProcReaders {
	return ProcReaders{Cmdline: readProcCmdline, PPID: snapshotPPID}
}

func snapshotPPID(pid int) (int, bool) {
	if snap, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPPROCESS, 0); err == nil {
		defer func() { _ = windows.CloseHandle(snap) }()
		var entry windows.ProcessEntry32
		entry.Size = uint32(unsafe.Sizeof(entry))
		for err = windows.Process32First(snap, &entry); err == nil; err = windows.Process32Next(snap, &entry) {
			if int(entry.ProcessID) == pid {
				return int(entry.ParentProcessID), true
			}
		}
	}
	return os.Getppid(), pid == os.Getpid()
}
