//go:build darwin

package hostid

import "golang.org/x/sys/unix"

// ProcessKey returns darwin_<boot8>_<pid>_<startSec>_<startUsec> from the
// immutable kern.bootsessionuuid and kern.proc.pid (falling back to
// kern.boottime only if kern.bootsessionuuid is unavailable) so a later
// process reusing pid, before or after a reboot, does not share the key and
// NTP/sleep adjustments to kern.boottime do not break handoff lookups.
func ProcessKey(pid int) (string, bool) {
	if pid <= 1 {
		return "", false
	}
	info, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil || info == nil {
		return "", false
	}
	startSec := int64(info.Proc.P_starttime.Sec)
	startUsec := int64(info.Proc.P_starttime.Usec)
	if uuid, err := unix.Sysctl("kern.bootsessionuuid"); err == nil {
		if key, ok := formatDarwinUUIDProcessKey(pid, uuid, startSec, startUsec); ok {
			return key, true
		}
	}
	boot, err := unix.SysctlTimeval("kern.boottime")
	if err != nil || boot == nil {
		return "", false
	}
	return formatDarwinProcessKey(pid, int64(boot.Sec), int64(boot.Usec), startSec, startUsec)
}
