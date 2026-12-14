//go:build linux

package main

func platformProcessCWD(ownerPID int) string {
	return processCWD(procRoot, ownerPID)
}
