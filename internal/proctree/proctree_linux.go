//go:build linux

package proctree

import "os"

func platformCLISessionPID(startPID int) int {
	return cliSessionPID(startPID, ProcComm, procPPID)
}

func platformBestEffortCallerPID() int {
	return bestEffortCallerPID(os.Getppid(), ProcComm, procPPID)
}
