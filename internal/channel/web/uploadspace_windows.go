//go:build windows

package web

import "golang.org/x/sys/windows"

// diskFree is how many bytes C3 may still write on directory's volume.
func diskFree(directory string) (int64, error) {
	path, err := windows.UTF16PtrFromString(directory)
	if err != nil {
		return 0, err
	}
	var free uint64
	if err := windows.GetDiskFreeSpaceEx(path, &free, nil, nil); err != nil {
		return 0, err
	}
	return int64(free), nil
}
