//go:build !windows

package broker

import (
	"os"
	"syscall"
)

// inodeOf tells a file from another one that took its name.
func inodeOf(info os.FileInfo) uint64 {
	if stat, ok := info.Sys().(*syscall.Stat_t); ok {
		return stat.Ino
	}
	return 0
}
