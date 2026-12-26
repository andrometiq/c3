//go:build windows

package broker

import (
	"os"
	"os/exec"
)

// inodeOf: Windows doesn't say it here, so size and time have to do.
func inodeOf(os.FileInfo) uint64 { return 0 }

const canRunTasks = false // it has no process groups

func ownGroup(*exec.Cmd)      {}
func killGroup(int) error     { return nil }
func isWritable(string) bool  { return true }
func stampOf(string) [4]int64 { return [4]int64{} }

func leftBehind(string, int) int { return 0 }
func waitForEnd(int)             {}
