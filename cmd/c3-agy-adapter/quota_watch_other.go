//go:build !linux

package main

func discoverAgyLogFile(ownerPID int) string {
	if ownerPID <= 1 || currentParentPID() != startupParentPID {
		return ""
	}
	return discoverAgyLogFileByHeader(ownerPID, defaultAgyLogDir())
}
