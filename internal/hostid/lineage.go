package hostid

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// Proc is the folder where Linux shows its processes: "/proc", or a tree that a
// test made up. On other systems nothing is there, so every question fails.
type Proc string

// Process is one process as the kernel shows it.
type Process struct {
	PID, Parent int
	// Started, in clock ticks since boot, tells the process from a later one that
	// got its pid.
	Started  int64
	Terminal int // the controlling terminal, 0 for none
	Name     string
}

func (p Proc) read(pid int, file string) (string, error) {
	data, err := os.ReadFile(filepath.Join(string(p), strconv.Itoa(pid), file))
	return string(data), err
}

func (p Proc) process(pid int) (Process, error) {
	stat, err := p.read(pid, "stat")
	if err != nil {
		return Process{}, err
	}
	// "pid (name) state ppid pgrp session tty_nr ... starttime(22)"; the name may hold anything.
	open, end := strings.IndexByte(stat, '('), strings.LastIndexByte(stat, ')')
	if open < 0 || end < open {
		return Process{}, fmt.Errorf("process %d can't be read", pid)
	}
	fields := strings.Fields(stat[end+1:])
	if len(fields) < 20 {
		return Process{}, fmt.Errorf("process %d can't be read", pid)
	}
	parent, err1 := strconv.Atoi(fields[1])
	terminal, err2 := strconv.Atoi(fields[4])
	started, err3 := strconv.ParseInt(fields[19], 10, 64)
	return Process{pid, parent, started, terminal, stat[open+1 : end]}, errors.Join(err1, err2, err3)
}

// Lineage returns process pid and its parents, itself first, without pid 1.
func (p Proc) Lineage(pid int) ([]Process, error) {
	var lineage []Process
	for pid > 1 {
		process, err := p.process(pid)
		if err != nil {
			return nil, err
		}
		if lineage = append(lineage, process); len(lineage) > 100 {
			return nil, errors.New("the processes' parents don't end")
		}
		pid = process.Parent
	}
	return lineage, nil
}

// IsUnchanged reports whether these are still the same processes, each the child
// of the next. What was read from them in between then belongs to them, and not
// to a later process with the pid of one that ended.
func (p Proc) IsUnchanged(lineage []Process) bool {
	return !slices.ContainsFunc(lineage, func(process Process) bool {
		now, err := p.process(process.PID)
		return err != nil || now.Started != process.Started || now.Parent != process.Parent
	})
}

// Uptime is the time now, as Process.Started counts it.
func (p Proc) Uptime() (int64, error) {
	data, err := os.ReadFile(filepath.Join(string(p), "uptime"))
	if err != nil {
		return 0, err
	}
	seconds, _, _ := strings.Cut(string(data), " ")
	uptime, err := strconv.ParseFloat(seconds, 64)
	return int64(uptime * 100), err // Linux shows 100 ticks a second, whatever the kernel counts in
}

// Variable reads one variable that a process was started with, empty when it had
// none. known is false when the system doesn't show them.
func (p Proc) Variable(pid int, name string) (value string, known bool) {
	environment, err := p.read(pid, "environ")
	if err != nil {
		return "", false
	}
	for variable := range strings.SplitSeq(environment, "\x00") {
		if value, found := strings.CutPrefix(variable, name+"="); found {
			return value, true
		}
	}
	return "", true
}

func (p Proc) arguments(pid int) []string {
	line, _ := p.read(pid, "cmdline")
	return strings.Split(line, "\x00")
}

var shells = map[string]bool{"sh": true, "ash": true, "bash": true, "busybox": true, "csh": true, "dash": true, "elvish": true, "fish": true,
	"ksh": true, "mksh": true, "nu": true, "pwsh": true, "tcsh": true, "xonsh": true, "yash": true, "zsh": true}

// isShell looks at the program, at the process's name and at its first argument:
// a script has its own name there, and its shell in the other two.
func (p Proc) isShell(process Process) bool {
	program, _ := os.Readlink(filepath.Join(string(p), strconv.Itoa(process.PID), "exe"))
	first := strings.TrimPrefix(filepath.Base(p.arguments(process.PID)[0]), "-") // "-bash" is a login shell
	return shells[filepath.Base(strings.TrimSuffix(program, " (deleted)"))] || shells[process.Name] || shells[first]
}
