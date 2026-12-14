//go:build linux

package main

func discoverAgyLogFile(ownerPID int) string {
	if ownerPID <= 1 || currentParentPID() != startupParentPID {
		return ""
	}
	if path := discoverAgyLogFileFromProc(procRoot, ownerPID); path != "" {
		return path
	}
	if !isAgyProcess(procRoot, ownerPID) {
		return ""
	}
	return discoverAgyLogFileByHeader(ownerPID, defaultAgyLogDir())
}
