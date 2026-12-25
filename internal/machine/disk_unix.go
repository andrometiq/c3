//go:build linux || darwin

package machine

import "syscall"

func readDisk(path string) (Disk, bool) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil || stat.Blocks == 0 {
		return Disk{}, false
	}
	size, used := uint64(stat.Bsize), stat.Blocks-stat.Bfree
	// As df counts it: what only root can use is neither used nor free.
	return Disk{Path: path, Free: stat.Bavail * size, Total: stat.Blocks * size, UsedPercent: 100 * float64(used) / float64(max(used+stat.Bavail, 1))}, true
}
