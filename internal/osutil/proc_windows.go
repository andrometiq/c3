//go:build windows

package osutil

import (
	"fmt"
	"os"
	"syscall"
)

// _PROCESS_QUERY_LIMITED_INFORMATION is the access right needed to probe a
// process's existence (Vista+). Not exported by the std syscall package.
const _PROCESS_QUERY_LIMITED_INFORMATION = 0x1000

// _STILL_ACTIVE is the GetExitCodeProcess result for a running process.
const _STILL_ACTIVE = 259

// ReloadSignals returns the signals that mean "reload config". Windows has no
// SIGHUP, so there are none.
func ReloadSignals() []os.Signal { return nil }

// IsReloadSignal reports whether s is a config-reload signal. Never on Windows.
func IsReloadSignal(os.Signal) bool { return false }

// SignalReload asks a process to reload its config. Windows has no SIGHUP-style
// reload; callers should restart the broker (or use the IPC reload path).
func SignalReload(int) error {
	return fmt.Errorf("config reload via signal is not supported on Windows; restart the broker")
}

// TerminateProcess terminates the target process (no graceful SIGTERM on Windows).
func TerminateProcess(pid int) error {
	h, err := syscall.OpenProcess(syscall.PROCESS_TERMINATE, false, uint32(pid))
	if err != nil {
		return err
	}
	defer syscall.CloseHandle(h)
	return syscall.TerminateProcess(h, 1)
}

// ProcessSignalable reports whether pid names a running process we can open —
// the Windows analogue of unix kill(pid,0) + !IsZombie. OpenProcess alone
// succeeds for an exited process while another handle remains open, so we also
// check GetExitCodeProcess == STILL_ACTIVE.
func ProcessSignalable(pid int) bool {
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

// tryLock is only for OpenLog, which needs no lock on Windows: the process that
// renamed the log has the new one open, and an open file can't be renamed here.
func tryLock(*os.File) bool { return true }
