//go:build windows

package proctree

import (
	"os"
	"unsafe"

	"golang.org/x/sys/windows"
)

type winProcEntry struct {
	comm string
	ppid int
}

func windowsProcessTable() map[int]winProcEntry {
	table := map[int]winProcEntry{}
	snap, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPPROCESS, 0)
	if err != nil {
		return table
	}
	defer windows.CloseHandle(snap)
	var entry windows.ProcessEntry32
	entry.Size = uint32(unsafe.Sizeof(entry))
	for err = windows.Process32First(snap, &entry); err == nil; err = windows.Process32Next(snap, &entry) {
		table[int(entry.ProcessID)] = winProcEntry{
			comm: windows.UTF16ToString(entry.ExeFile[:]),
			ppid: int(entry.ParentProcessID),
		}
	}
	return table
}

func windowsWalk(startPID int) int {
	table := windowsProcessTable()
	commOf := func(pid int) string {
		if p, ok := table[pid]; ok {
			return p.comm
		}
		return ""
	}
	ppidOf := func(pid int) (int, bool) {
		if p, ok := table[pid]; ok {
			return p.ppid, true
		}
		return 0, false
	}
	return cliSessionPID(startPID, commOf, ppidOf)
}

func platformCLISessionPID(startPID int) int {
	return windowsWalk(startPID)
}

func platformBestEffortCallerPID() int {
	return windowsWalk(os.Getppid())
}
