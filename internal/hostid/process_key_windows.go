//go:build windows

package hostid

import "golang.org/x/sys/windows"

// ProcessKey returns win_<pid>_<creationTime100ns> from GetProcessTimes so a
// later process reusing pid, before or after a reboot, does not share the key.
func ProcessKey(pid int) (string, bool) {
	if pid <= 1 {
		return "", false
	}
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return "", false
	}
	defer windows.CloseHandle(h)
	var creation, exit, kernel, user windows.Filetime
	if err := windows.GetProcessTimes(h, &creation, &exit, &kernel, &user); err != nil {
		return "", false
	}
	return formatWindowsProcessKey(pid, creation.LowDateTime, creation.HighDateTime)
}
