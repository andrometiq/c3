//go:build !windows

package web

import "golang.org/x/sys/unix"

// diskFree is how many bytes C3 may still write on directory's file system.
func diskFree(directory string) (int64, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(directory, &stat); err != nil {
		return 0, err
	}
	return int64(uint64(stat.Bavail) * uint64(stat.Bsize)), nil
}
