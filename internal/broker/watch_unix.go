//go:build !windows

package broker

import (
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

// inodeOf tells a file from another one that took its name.
func inodeOf(info os.FileInfo) uint64 {
	if stat, ok := info.Sys().(*syscall.Stat_t); ok {
		return stat.Ino
	}
	return 0
}

const canRunTasks = true

// ownGroup gives a command a process group of its own, so that what it starts ends with it, and no terminal.
func ownGroup(cmd *exec.Cmd) { cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true} }

// killGroup: for kill, 1 would be every process of the user.
func killGroup(pid int) error {
	if pid <= 1 {
		return errors.New("no process")
	}
	return syscall.Kill(-pid, syscall.SIGKILL)
}

// waitForEnd leaves the ended process as it is, so that its number stays its own until Wait. On a Mac a halted process counts
// as ended.
func waitForEnd(pid int) {
	var info [32]uint64 // more than a siginfo_t
	for err := syscall.EINTR; err == syscall.EINTR; {
		_, _, err = syscall.Syscall6(syscall.SYS_WAITID, 1, uintptr(pid), uintptr(unsafe.Pointer(&info)), syscall.WEXITED|syscall.WNOWAIT, 0, 0) // 1 is P_PID
	}
}

// isWritable counts the user's own files too, as their mode is the user's to change.
func isWritable(path string) bool {
	var stat unix.Stat_t
	return unix.Access(path, unix.W_OK) == nil || unix.Stat(path, &stat) == nil && int(stat.Uid) == os.Geteuid()
}

// stampOf changes with each write to a file, and when a name is given to another one: the number and the last change of what
// has the name, and of the file that it leads to. Nobody can set that time.
func stampOf(path string) (stamp [4]int64) {
	for i, look := range []func(string, *unix.Stat_t) error{unix.Lstat, unix.Stat} {
		var stat unix.Stat_t
		if look(path, &stat) == nil {
			stamp[2*i], stamp[2*i+1] = int64(stat.Ino), unix.TimespecToNsec(stat.Ctim)
		}
	}
	return stamp
}

// leftBehind finds a process that has a run's mark in its environment and isn't in its group, which was ended, or 0. Linux only.
func leftBehind(mark string, group int) int {
	entries, _ := os.ReadDir("/proc")
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if its, _ := syscall.Getpgid(pid); err == nil && its != group {
			environ, _ := os.ReadFile("/proc/" + entry.Name() + "/environ")
			if strings.Contains(string(environ), mark) {
				return pid
			}
		}
	}
	return 0
}
