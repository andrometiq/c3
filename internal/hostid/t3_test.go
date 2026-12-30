package hostid_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/hostid/proctest"
)

const (
	serverPID   = 100
	launcherPID = 110
	agentPID    = 120
	middlePID   = 130
	callerPID   = 140
)

var (
	server   = proctest.Process{PID: serverPID, Parent: 1, Name: "t3", Arguments: []string{"/opt/t3", "serve"}}
	launcher = proctest.Process{PID: launcherPID, Parent: serverPID, Name: "t3", Arguments: []string{"/opt/t3", "__process-launcher"}}
	agent    = proctest.Process{PID: agentPID, Parent: launcherPID, Name: "claude"}
	caller   = proctest.Process{PID: callerPID, Parent: agentPID, Name: "c3-t3-adapter"}
)

func with(process proctest.Process, change func(*proctest.Process)) proctest.Process {
	change(&process)
	return process
}

func TestAgentOfT3(t *testing.T) {
	below := with(caller, func(p *proctest.Process) { p.Parent = middlePID })
	between := func(name string, change func(*proctest.Process)) []proctest.Process {
		middle := proctest.Process{PID: middlePID, Parent: agentPID, Name: name}
		if change != nil {
			change(&middle)
		}
		return []proctest.Process{server, launcher, agent, middle, below}
	}
	for name, test := range map[string]struct {
		tree    []proctest.Process
		refusal string
	}{
		"the agent's own child":       {[]proctest.Process{server, launcher, agent, caller}, ""},
		"T3 without its launcher":     {[]proctest.Process{server, with(agent, func(p *proctest.Process) { p.Parent = serverPID }), caller}, ""},
		"through a wrapper":           {between("node", nil), ""},
		"through a shell":             {between("zsh", nil), "shell"},
		"through a renamed shell":     {between("notsh", func(p *proctest.Process) { p.Program = "/usr/bin/bash (deleted)" }), "shell"},
		"through a shell script":      {between("start.sh", func(p *proctest.Process) { p.Arguments = []string{"/bin/sh", "/opt/start.sh"} }), "shell"},
		"through a hidden login one":  {between("x", func(p *proctest.Process) { p.Arguments, p.IsHidden = []string{"-bash"}, true }), "shell"},
		"an agent that is a script":   {[]proctest.Process{server, launcher, with(agent, func(p *proctest.Process) { p.Program = "/usr/bin/dash" }), caller}, "shell"},
		"in T3's terminal":            {[]proctest.Process{server, launcher, with(agent, func(p *proctest.Process) { p.Terminal = 34817 }), caller}, "terminal"},
		"itself in a terminal":        {[]proctest.Process{server, launcher, agent, with(caller, func(p *proctest.Process) { p.Terminal = 34817 })}, "terminal"},
		"no agent, the launcher only": {[]proctest.Process{server, launcher, with(caller, func(p *proctest.Process) { p.Parent = launcherPID })}, "no agent"},
		"no agent, T3 itself":         {[]proctest.Process{server, with(caller, func(p *proctest.Process) { p.Parent = serverPID })}, "no agent"},
		"T3 started by hand": {[]proctest.Process{
			with(server, func(p *proctest.Process) { p.Terminal = 34816 }), with(launcher, func(p *proctest.Process) { p.Terminal = 34816 }),
			with(agent, func(p *proctest.Process) { p.Terminal = 34816 }), with(caller, func(p *proctest.Process) { p.Terminal = 34816 })}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			proc := proctest.Tree(t, test.tree...)
			lineage, err := proc.Lineage(callerPID)
			if err != nil {
				t.Fatal(err)
			}
			processes, err := proc.AgentOfT3(lineage, len(lineage)-1)
			if test.refusal != "" {
				if err == nil || !strings.Contains(err.Error(), test.refusal) {
					t.Fatalf("err = %v, want a refusal for the %s", err, test.refusal)
				}
				return
			}
			if err != nil || processes[len(processes)-1].PID != agentPID {
				t.Fatalf("processes = %+v (%v), want the agent last", processes, err)
			}
		})
	}
}

func TestWhatT3Started(t *testing.T) {
	terminal := proctest.Process{PID: 200, Parent: serverPID, Name: "zsh", Terminal: 34817}
	byHand := func(p *proctest.Process) { p.Terminal = 34817 }
	for name, test := range map[string]struct {
		tree []proctest.Process
		want []int
	}{
		"with and without the launcher":        {[]proctest.Process{server, launcher, agent, caller, {PID: 200, Parent: serverPID, Name: "claude"}}, []int{agentPID, 200}},
		"not a terminal that the user opened":  {[]proctest.Process{server, launcher, agent, terminal}, []int{agentPID}},
		"all of a T3 that was started by hand": {[]proctest.Process{with(server, byHand), with(launcher, byHand), with(agent, byHand)}, []int{agentPID}},
	} {
		t.Run(name, func(t *testing.T) {
			proc := proctest.Tree(t, test.tree...)
			lineage, err := proc.Lineage(serverPID)
			if err != nil {
				t.Fatal(err)
			}
			started, err := proc.StartedByT3(lineage[0])
			var got []int
			for _, process := range started {
				got = append(got, process.PID)
			}
			if err != nil || !slices.Equal(got, test.want) {
				t.Fatalf("got %v (%v), want %v", got, err, test.want)
			}
		})
	}
}

func TestOnlyAnEndedProcessIsLeftOut(t *testing.T) {
	proc := proctest.Tree(t, server, launcher, agent)
	lineage, err := proc.Lineage(serverPID)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(string(proc), "200"), 0o700); err != nil { // it ended after the folder was listed
		t.Fatal(err)
	}
	if started, err := proc.StartedByT3(lineage[0]); err != nil || len(started) != 1 {
		t.Fatalf("got %+v (%v), want the agent", started, err)
	}
	if err := os.Mkdir(filepath.Join(string(proc), "200", "stat"), 0o700); err != nil { // can't be read, as with too many open files
		t.Fatal(err)
	}
	if started, err := proc.StartedByT3(lineage[0]); err == nil {
		t.Fatalf("got %+v, and no word of the process that can't be read", started)
	}
}

func TestIsInsideT3(t *testing.T) {
	inTerminal := func(p *proctest.Process) { p.Terminal = 34817 }
	byHand := func(p *proctest.Process) { p.Terminal = 34816 }
	shell := proctest.Process{PID: middlePID, Parent: serverPID, Name: "bash", Terminal: 34817}
	for name, test := range map[string]struct {
		tree        []proctest.Process
		want        bool // whether it is inside T3
		wantStarted bool // whether T3 started it, or what it runs for
	}{
		"agent of T3":              {[]proctest.Process{server, launcher, agent, caller}, true, true},
		"T3 without its launcher":  {[]proctest.Process{server, with(agent, func(p *proctest.Process) { p.Parent = serverPID }), caller}, true, true},
		"agent started by a shell": {[]proctest.Process{server, launcher, proctest.Process{PID: middlePID, Parent: launcherPID, Name: "sh"}, with(agent, func(p *proctest.Process) { p.Parent = middlePID }), caller}, true, true},
		"in an agent's terminal":   {[]proctest.Process{server, launcher, agent, with(caller, inTerminal)}, false, true},
		"T3 started by hand":       {[]proctest.Process{with(server, byHand), with(launcher, byHand), with(agent, byHand), with(caller, byHand)}, true, true},
		"typed in the terminal of that one": {[]proctest.Process{with(server, byHand), shell, with(with(agent, inTerminal), func(p *proctest.Process) { p.Parent = middlePID }),
			with(caller, inTerminal)}, false, false},
		"typed below the launcher": {[]proctest.Process{server, launcher, with(shell, func(p *proctest.Process) { p.Parent = launcherPID }),
			with(with(agent, inTerminal), func(p *proctest.Process) { p.Parent = middlePID }), caller}, false, false},
		"typed below a launcher of another name": {[]proctest.Process{server, with(launcher, func(p *proctest.Process) { p.Name = "node" }),
			with(shell, func(p *proctest.Process) { p.Parent = launcherPID }), with(with(agent, inTerminal), func(p *proctest.Process) { p.Parent = middlePID }), caller}, false, false},
		"in tmux, started there": {[]proctest.Process{server, {PID: middlePID, Parent: 1, Name: "tmux: server"},
			with(with(agent, inTerminal), func(p *proctest.Process) { p.Parent = middlePID }), caller}, false, false},
		"typed in T3's terminal": {[]proctest.Process{server, shell, with(with(agent, inTerminal), func(p *proctest.Process) { p.Parent = middlePID }),
			with(caller, inTerminal)}, false, false},
		"typed there, own session": {[]proctest.Process{server, shell, with(with(agent, inTerminal), func(p *proctest.Process) { p.Parent = middlePID }), caller}, false, false},
		"no T3":                    {[]proctest.Process{with(agent, func(p *proctest.Process) { p.Parent = 1 }), caller}, false, false},
		"a parent that is gone":    {[]proctest.Process{agent, caller}, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			proc := proctest.Tree(t, test.tree...)
			if got := proc.IsInsideT3(callerPID); got != test.want {
				t.Fatalf("IsInsideT3 = %v, want %v", got, test.want)
			}
			if got := proc.IsStartedByT3(callerPID); got != test.wantStarted {
				t.Fatalf("IsStartedByT3 = %v, want %v", got, test.wantStarted)
			}
		})
	}
}

func TestALaterProcessWithTheSamePidIsAnother(t *testing.T) {
	proc := proctest.Tree(t, server, launcher, agent, caller)
	lineage, err := proc.Lineage(callerPID)
	if err != nil || !proc.IsUnchanged(lineage) {
		t.Fatalf("lineage = %+v (%v), want it unchanged", lineage, err)
	}
	for name, now := range map[string]proctest.Process{
		"the pid is another process's": with(agent, func(p *proctest.Process) { p.Started = 9 }),
		"the parent ended":             with(agent, func(p *proctest.Process) { p.Parent = 1 }),
	} {
		t.Run(name, func(t *testing.T) {
			proctest.Set(t, proc, now)
			if proc.IsUnchanged(lineage) {
				t.Fatal("not noticed")
			}
			proctest.Set(t, proc, agent)
		})
	}
}

func TestVariable(t *testing.T) {
	proc := proctest.Tree(t, with(agent, func(p *proctest.Process) { p.Environment = []string{"XT3CODE_THREAD_ID=no", "T3CODE_THREAD_ID=a=b"} }),
		with(caller, func(p *proctest.Process) { p.IsHidden = true }))
	if value, known := proc.Variable(agentPID, "T3CODE_THREAD_ID"); !known || value != "a=b" {
		t.Errorf("variable = %q, %v", value, known)
	}
	if value, known := proc.Variable(agentPID, "T3CODE"); !known || value != "" {
		t.Errorf("missing variable = %q, %v", value, known)
	}
	if value, known := proc.Variable(callerPID, "T3CODE_THREAD_ID"); known || value != "" {
		t.Errorf("hidden variable = %q, %v", value, known)
	}
}
