// Package machine reads how full and how busy the computer is, and what git says of a folder. Whatever can't be read
// stays empty.
package machine

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
)

// State is the computer that this program runs on. Memory, load and battery come from Linux's /proc and /sys; elsewhere
// those files are missing, and so are their numbers.
type State struct {
	Host                    string
	Disks                   []Disk // the folder's, then / if that is another one
	MemoryUsed, MemoryTotal uint64
	SwapUsed, SwapTotal     uint64
	IsCPUKnown              bool
	CPU                     float64   // percent of all cores that is in use now
	Load                    []float64 // over 1, 5 and 15 minutes
	Cores                   int
	IsOnBattery             bool
	Battery                 int // percent
}

// Disk is the file system that a folder is on.
type Disk struct {
	Path        string
	Free, Total uint64
	UsedPercent float64
}

// cpuMeasured is how long the use of the processor is measured. The caller can do the rest meanwhile.
const cpuMeasured = 250 * time.Millisecond

// Read takes a moment, for the use of the processor.
func Read() State { return read("/proc", "/sys") }

func read(proc, sys string) State {
	machine := State{Cores: runtime.NumCPU()}
	stat := func() string { text, _ := os.ReadFile(filepath.Join(proc, "stat")); return string(text) }
	before := stat()
	machine.Host, _ = os.Hostname()
	kilobytes := map[string]uint64{}
	memory, _ := os.ReadFile(filepath.Join(proc, "meminfo"))
	for line := range strings.Lines(string(memory)) {
		if name, rest, isPair := strings.Cut(line, ":"); isPair {
			if n, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimSpace(rest), " kB"), 10, 64); err == nil {
				kilobytes[name] = n
			}
		}
	}
	if available, isKnown := kilobytes["MemAvailable"]; isKnown && available <= kilobytes["MemTotal"] {
		machine.MemoryTotal, machine.MemoryUsed = kilobytes["MemTotal"]<<10, (kilobytes["MemTotal"]-available)<<10
	}
	if free, isKnown := kilobytes["SwapFree"]; isKnown && free <= kilobytes["SwapTotal"] {
		machine.SwapTotal, machine.SwapUsed = kilobytes["SwapTotal"]<<10, (kilobytes["SwapTotal"]-free)<<10
	}
	load, _ := os.ReadFile(filepath.Join(proc, "loadavg"))
	var one, five, fifteen float64
	if n, _ := fmt.Sscan(string(load), &one, &five, &fifteen); n == 3 {
		machine.Load = []float64{one, five, fifteen}
	}
	supplies, _ := filepath.Glob(filepath.Join(sys, "class/power_supply/*"))
	for _, supply := range supplies {
		says := func(name string) string {
			text, _ := os.ReadFile(filepath.Join(supply, name))
			return strings.TrimSpace(string(text))
		}
		if says("type") != "Battery" || says("scope") == "Device" || says("status") != "Discharging" { // a Device is a mouse, say
			continue
		}
		if percent, err := strconv.Atoi(says("capacity")); err == nil {
			machine.IsOnBattery, machine.Battery = true, percent
			break
		}
	}
	if before != "" {
		time.Sleep(cpuMeasured)
		machine.CPU, machine.IsCPUKnown = cpuUse(before, stat())
	}
	return machine
}

// cpuUse is the percentage of all cores that was in use between two readings of /proc/stat.
func cpuUse(before, after string) (percent float64, isKnown bool) {
	ticks := func(stat string) (idle, total uint64) {
		words := strings.Fields(strings.SplitN(stat, "\n", 2)[0])
		for i := 1; i < min(len(words), 9); i++ { // user nice system idle iowait irq softirq steal; the guests' are in the first two
			n, _ := strconv.ParseUint(words[i], 10, 64)
			if total += n; i == 4 || i == 5 {
				idle += n
			}
		}
		return idle, total
	}
	idle, total := ticks(before)
	idleNow, totalNow := ticks(after)
	if idleNow < idle || totalNow <= total || totalNow-total < idleNow-idle {
		return 0, false
	}
	return 100 - 100*float64(idleNow-idle)/float64(totalNow-total), true
}

// ReadDisks returns the disk of a folder, and the one of / if that is another. The folder may be empty.
func ReadDisks(folder string) (disks []Disk) {
	if folder != "" {
		if disk, isKnown := readDisk(folder); isKnown {
			disks = append(disks, disk)
		}
	}
	root, isKnown := readDisk("/")
	// Two folders of one disk can have different file system ids (btrfs), so its size tells; what is free moves a little.
	if isKnown && (len(disks) == 0 || disks[0].Total != root.Total || max(disks[0].Free, root.Free)-min(disks[0].Free, root.Free) > root.Total/100) {
		disks = append(disks, root)
	}
	return disks
}

// Git is the state of a working copy.
type Git struct {
	Branch                 string
	Changed, Ahead, Behind int
	IsWorktree             bool // a second one of its repository
}

// runGit starts git without a lock, so that it can't get in the way of the agent's own.
func runGit(ctx context.Context, folder string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "git", append([]string{"--no-optional-locks", "-C", folder}, args...)...)
	cmd.Env = slices.DeleteFunc(os.Environ(), func(setting string) bool { return strings.HasPrefix(setting, "GIT_") }) // GIT_DIR would name another
	cmd.Env = append(cmd.Env, "GIT_NO_LAZY_FETCH=1", "GIT_ALLOW_PROTOCOL=")                                            // the second for a git older than 2.45
	cmd.WaitDelay = 100 * time.Millisecond
	return cmd.Output()
}

// withoutPrograms are the settings that keep git status from starting what a repository names: its file watcher and its
// filters. (Hooks run only when the index is written, and other programs only for a fetch or to show a difference.)
func withoutPrograms(ctx context.Context, folder string) (settings []string, isSafe bool) {
	names, err := runGit(ctx, folder, "config", "-z", "--name-only", "--list")
	settings = []string{"-c", "core.fsmonitor=false"}
	for _, name := range strings.Split(string(names), "\x00") {
		filter, isClean := strings.CutSuffix(name, ".clean")
		if !isClean {
			filter, isClean = strings.CutSuffix(name, ".process")
		}
		if !isClean || !strings.HasPrefix(name, "filter.") {
			continue
		}
		if strings.Contains(name, "=") { // -c would take it for the value
			return nil, false
		}
		settings = append(settings, "-c", filter+".clean=", "-c", filter+".process=", "-c", filter+".required=false")
	}
	return settings, err == nil
}

// ReadGit returns nothing where there is no repository, and also when git takes too long.
func ReadGit(ctx context.Context, folder string) Git {
	settings, isSafe := withoutPrograms(ctx, folder)
	if !isSafe {
		return Git{}
	}
	// In a submodule another git would look, with that one's own programs.
	out, err := runGit(ctx, folder, append(settings, "status", "--porcelain=v2", "--branch", "--ignore-submodules=all")...)
	if err != nil {
		return Git{}
	}
	git, commit := Git{}, ""
	for line := range bytes.Lines(out) {
		words := strings.Fields(string(line))
		switch {
		case len(words) < 2:
		case words[0] != "#":
			git.Changed++
		case len(words) < 3:
		case words[1] == "branch.oid":
			commit = words[2]
		case words[1] == "branch.head":
			git.Branch = words[2]
		case words[1] == "branch.ab" && len(words) == 4:
			git.Ahead, _ = strconv.Atoi(words[2])
			git.Behind, _ = strconv.Atoi(strings.TrimPrefix(words[3], "-"))
		}
	}
	if git.Branch == "(detached)" {
		git.Branch = "detached at " + commit[:min(len(commit), 8)]
	}
	link, _ := os.ReadFile(filepath.Join(folder, ".git")) // a folder in an ordinary repository, so then this is empty
	git.IsWorktree = bytes.Contains(link, []byte("/worktrees/"))
	return git
}
