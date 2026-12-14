//go:build linux

package hostid

import "os"

// ProcessKey returns <boot8>_<pid>_<starttime> for pid on Linux: a name for
// one process that a later process reusing the pid, before or after a reboot,
// does not share.
func ProcessKey(pid int) (string, bool) {
	return processKey(pid, os.ReadFile)
}
