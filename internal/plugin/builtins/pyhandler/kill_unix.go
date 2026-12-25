//go:build !windows

package pyhandler

import (
	"os/exec"
	"syscall"
)

// sysProcAttr puts the handler in its own process group so killTree reaps any
// grandchildren (provider subprocesses, ffprobe) together with the handler.
func sysProcAttr() *syscall.SysProcAttr { return &syscall.SysProcAttr{Setpgid: true} }

// killTree SIGKILLs the handler's entire process group (negative PID).
func killTree(cmd *exec.Cmd) error {
	if cmd.Process == nil {
		return nil
	}
	return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
}
