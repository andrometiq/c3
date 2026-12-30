package hostid

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"

	"github.com/Andrometiq/c3/internal/c3dir"
)

// T3's own programs are named "t3" on Linux: its server, and the launcher that
// it starts agents through.
const (
	t3Name     = "t3"
	t3Launcher = "__process-launcher"
)

// AgentOfT3 returns the processes from the one that lineage[0] was started by up
// to the agent, which comes last, when lineage[server] is T3's server. It fails
// unless T3 started the agent, and the agent lineage[0], with no terminal and no
// shell between: a command that a person or an agent runs can carry any
// environment.
func (p Proc) AgentOfT3(lineage []Process, server int) ([]Process, error) {
	between := lineage[1:server]
	if last := len(between) - 1; last >= 0 && p.isLauncher(between[last]) {
		between = between[:last]
	}
	if len(between) == 0 {
		return nil, fmt.Errorf("no agent started it")
	}
	if hasOwnTerminal(lineage[:server], lineage[server]) {
		return nil, fmt.Errorf("it was started in a terminal")
	}
	if slices.ContainsFunc(between, p.isShell) {
		return nil, fmt.Errorf("a shell started it, not the agent itself")
	}
	return between, nil
}

func (p Proc) isLauncher(process Process) bool {
	return slices.Contains(p.arguments(process.PID)[1:], t3Launcher)
}

// StartedByT3 returns the processes that T3's server started, itself or through
// its launcher: agents, and the commands that it runs for some of them, with
// whatever arguments and environment the agent chose. The terminals that the user
// opens in T3 aren't among them.
func (p Proc) StartedByT3(server Process) ([]Process, error) {
	entries, err := os.ReadDir(string(p))
	if err != nil {
		return nil, err
	}
	var all []Process
	for _, entry := range entries {
		if pid, err := strconv.Atoi(entry.Name()); err == nil {
			process, err := p.process(pid)
			if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
				continue // it has ended
			}
			if err != nil {
				return nil, err
			}
			all = append(all, process)
		}
	}
	isBelow := map[int]bool{server.PID: true}
	for _, process := range all {
		if process.Parent == server.PID && p.isLauncher(process) {
			isBelow[process.PID] = true
		}
	}
	return slices.DeleteFunc(all, func(process Process) bool {
		return isBelow[process.PID] || !isBelow[process.Parent] || hasOwnTerminal([]Process{process}, server)
	}), nil
}

// hasOwnTerminal reports whether one of processes has another terminal than T3.
// T3's own is no sign: agents inherit it when T3 was started by hand.
func hasOwnTerminal(processes []Process, t3 Process) bool {
	return slices.ContainsFunc(processes, func(process Process) bool {
		return process.Terminal != 0 && process.Terminal != t3.Terminal
	})
}

// IsInsideT3 reports whether process pid runs for an agent that T3 started: T3 is
// among its parents, with no terminal between. A CLI that a person starts in T3's
// terminal isn't.
func (p Proc) IsInsideT3(pid int) bool {
	below, t3 := p.belowT3(pid)
	return len(below) > 0 && !hasOwnTerminal(below, t3)
}

// IsStartedByT3 reports whether T3 itself started what process pid is or runs for:
// T3 is among its parents, and the one right below T3, or below its launcher, has
// no terminal of its own. Further down there may be one, as some agents run their
// commands in one. What a person starts in T3's terminal isn't T3's, whatever
// environment it has, and what left T3's processes, as a tmux server does, isn't
// either.
func (p Proc) IsStartedByT3(pid int) bool {
	below, t3 := p.belowT3(pid)
	if last := len(below) - 1; last >= 0 && p.isLauncher(below[last]) {
		below = below[:last]
	}
	return len(below) > 0 && !hasOwnTerminal(below[len(below)-1:], t3)
}

// belowT3 returns process pid and its parents up to the one right below T3, and T3.
// There are none if T3 isn't among them, or if that can't be told.
func (p Proc) belowT3(pid int) (below []Process, t3 Process) {
	lineage, err := p.Lineage(pid)
	if err != nil {
		return nil, Process{}
	}
	at := slices.IndexFunc(lineage, func(process Process) bool { return process.Name == t3Name })
	if at < 0 {
		return nil, Process{}
	}
	return lineage[:at], lineage[at]
}

// StandsDownForT3 says that this process, one of C3's direct adapters, offers no
// tools and says no hello: C3's T3 support is on, and T3 gives this agent C3's
// tools under another name. With both, agents use the wrong ones. An adapter that
// goes on after an upgrade didn't stand down before, so it doesn't now.
func StandsDownForT3() bool {
	if slices.Contains(os.Args, "--mcp-resume") {
		return false
	}
	folder, err := c3dir.T3State()
	if err != nil {
		return false
	}
	_, err = os.Stat(filepath.Join(folder, "on"))
	return err == nil && Proc("/proc").IsInsideT3(os.Getpid())
}
