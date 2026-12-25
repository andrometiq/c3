//go:build !windows

package c3dir

import (
	"os"
	"syscall"
)

func runtimeDirOwnerUID(info os.FileInfo) (uint32, bool) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}
	return stat.Uid, true
}
