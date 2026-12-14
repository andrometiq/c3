//go:build !linux && !darwin && !windows

package proctree

import "os"

func platformCLISessionPID(int) int {
	return 0
}

func platformBestEffortCallerPID() int {
	return os.Getppid()
}
