//go:build darwin

package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"strconv"
	"time"

	"github.com/Andrometiq/c3/internal/hostid"
	"golang.org/x/sys/unix"
)

func darwinProcComm(pid int) string {
	info, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil || info == nil {
		return ""
	}
	raw := info.Proc.P_comm[:]
	if i := bytes.IndexByte(raw, 0); i >= 0 {
		raw = raw[:i]
	}
	return string(raw)
}

func isDarwinAgyProcess(ownerPID int) bool {
	if args, ok := hostid.PlatformProcReaders().Cmdline(ownerPID); ok && len(args) > 0 {
		if isAgyProcessName(args[0]) {
			return true
		}
	}
	if comm := darwinProcComm(ownerPID); comm != "" && isAgyProcessName(comm) {
		return true
	}
	return false
}

func findDarwinLsof() string {
	if path, err := exec.LookPath("lsof"); err == nil && path != "" {
		return path
	}
	if _, err := os.Stat("/usr/sbin/lsof"); err == nil {
		return "/usr/sbin/lsof"
	}
	return ""
}

func platformProcessCWD(ownerPID int) string {
	if ownerPID <= 1 || !isDarwinAgyProcess(ownerPID) {
		return ""
	}
	lsofPath := findDarwinLsof()
	if lsofPath == "" {
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, lsofPath, "-a", "-p", strconv.Itoa(ownerPID), "-d", "cwd", "-Fn").Output()
	if err != nil {
		return ""
	}
	target := parseLsofCWD(out, ownerPID)
	if target == "" {
		return ""
	}
	fi, err := os.Stat(target)
	if err != nil || !fi.IsDir() {
		return ""
	}
	return target
}
