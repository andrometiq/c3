//go:build windows

package main

import (
	"errors"
	"syscall"

	"golang.org/x/sys/windows"
)

func isConnRefused(err error) bool {
	return errors.Is(err, windows.WSAECONNREFUSED)
}

// singletonLockFree probes the broker's exclusive-write pidfile handle without
// creating, modifying, or removing the file.
func singletonLockFree(pidPath string) bool {
	p, err := syscall.UTF16PtrFromString(pidPath)
	if err != nil {
		return false
	}
	h, err := syscall.CreateFile(p,
		syscall.GENERIC_READ|syscall.GENERIC_WRITE, syscall.FILE_SHARE_READ,
		nil, syscall.OPEN_EXISTING, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if errors.Is(err, syscall.ERROR_FILE_NOT_FOUND) || errors.Is(err, syscall.ERROR_PATH_NOT_FOUND) {
		return true
	}
	if err != nil {
		return false
	}
	_ = syscall.CloseHandle(h)
	return true
}
