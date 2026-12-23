//go:build windows

package broker

import "syscall"

// _PROCESS_QUERY_LIMITED_INFORMATION is the minimal access right that lets us
// probe a process's existence (Vista+). Not exported by the std syscall package.
const _PROCESS_QUERY_LIMITED_INFORMATION = 0x1000

// _STILL_ACTIVE is the GetExitCodeProcess result for a running process.
const _STILL_ACTIVE = 259

// isPIDAlive checks whether pid refers to a running process. OpenProcess alone
// succeeds for an exited process while another handle to it remains open, so we
// also check GetExitCodeProcess == STILL_ACTIVE.
func isPIDAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	h, err := syscall.OpenProcess(_PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return false
	}
	defer syscall.CloseHandle(h)
	var code uint32
	if err := syscall.GetExitCodeProcess(h, &code); err != nil {
		return false
	}
	return code == _STILL_ACTIVE
}
