package main

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/hostid/proctest"
)

const (
	serverPID   = 100
	launcherPID = 110
	agentPID    = 120
	middlePID   = 130
	callerPID   = 140

	accepted = int64(1000) // when run took the connection
)

func threadIs(id string) []string { return []string{"HOME=/home/x", threadVariable + "=" + id} }

// t3Tree is T3 with one agent in thread-1 and the agent's C3 tools, which change may alter.
func t3Tree(change func(tree map[int]*proctest.Process)) []proctest.Process {
	tree := map[int]*proctest.Process{
		serverPID:   {PID: serverPID, Parent: 1, Name: "t3", Arguments: []string{"/opt/t3", "serve"}},
		launcherPID: {PID: launcherPID, Parent: serverPID, Name: "t3", Arguments: []string{"/opt/t3", "__process-launcher"}},
		agentPID:    {PID: agentPID, Parent: launcherPID, Name: "claude", Environment: threadIs("thread-1")},
		callerPID:   {PID: callerPID, Parent: agentPID, Name: "c3-t3-adapter", Started: 900, Environment: threadIs("thread-1")},
	}
	if change != nil {
		change(tree)
	}
	var processes []proctest.Process
	for _, process := range tree {
		processes = append(processes, *process)
	}
	return processes
}

func identifyIn(t *testing.T, proc hostid.Proc) (caller, error) {
	t.Helper()
	return (&tools{&testHost{server: serverPID}, proc}).identifyProcess(context.Background(), callerPID, accepted)
}

func TestIdentify(t *testing.T) {
	through := func(middle proctest.Process) func(map[int]*proctest.Process) {
		return func(tree map[int]*proctest.Process) {
			middle.PID, middle.Parent = middlePID, agentPID
			tree[middlePID], tree[callerPID].Parent = &middle, middlePID
		}
	}
	first, unsure := caller{"thread-1", true}, caller{"thread-1", false}
	for name, test := range map[string]struct {
		change  func(tree map[int]*proctest.Process)
		want    caller
		refusal string
	}{
		"the agent names the thread too": {nil, first, ""},
		"through a wrapper":              {through(proctest.Process{Name: "node", Environment: threadIs("thread-1")}), first, ""},
		"through one that names nothing": {through(proctest.Process{Name: "node"}), first, ""},
		"Codex, which names nothing": {func(tree map[int]*proctest.Process) {
			tree[agentPID].Name, tree[agentPID].Environment = "codex", nil
		}, unsure, ""},
		"an agent with a hidden environment": {func(tree map[int]*proctest.Process) { tree[agentPID].IsHidden = true }, unsure, ""},
		"T3 has an old thread, the agent its own": {func(tree map[int]*proctest.Process) {
			tree[serverPID].Environment = threadIs("old")
		}, first, ""},
		"T3 has an old thread and passed it to the agent": {func(tree map[int]*proctest.Process) {
			tree[serverPID].Environment, tree[agentPID].Environment = threadIs("old"), threadIs("old")
		}, unsure, ""},
		"T3's old thread reached the tools": {func(tree map[int]*proctest.Process) {
			for _, process := range tree {
				process.Environment = threadIs("old")
			}
		}, caller{}, "doesn't tell"},
		"T3's environment is hidden": {func(tree map[int]*proctest.Process) { tree[serverPID].IsHidden = true }, caller{}, "doesn't tell"},
		"no thread":                  {func(tree map[int]*proctest.Process) { tree[callerPID].Environment = nil }, caller{}, "doesn't tell"},
		"no thread, and T3 has an old one": {func(tree map[int]*proctest.Process) {
			tree[serverPID].Environment, tree[callerPID].Environment = threadIs("old"), nil
		}, caller{}, "doesn't tell"},
		"another thread than the agent's": {func(tree map[int]*proctest.Process) {
			tree[callerPID].Environment = threadIs("thread-2")
		}, caller{}, "another thread"},
		"another thread than a wrapper's": {through(proctest.Process{Name: "node", Environment: threadIs("thread-2")}), caller{}, "another thread"},
		"the agent's shell":               {through(proctest.Process{Name: "zsh", Environment: threadIs("thread-1")}), caller{}, "shell"},
		"the shell of T3's later gateway": {through(proctest.Process{Name: "sh", Program: "/usr/bin/dash", Environment: threadIs("thread-1")}), caller{}, "shell"},
		"T3's terminal":                   {func(tree map[int]*proctest.Process) { tree[agentPID].Terminal = 34817 }, caller{}, "terminal"},
		"no T3 above it":                  {func(tree map[int]*proctest.Process) { tree[agentPID].Parent = 1 }, caller{}, "doesn't come from"},
		"a pid that is somebody else's by now": {func(tree map[int]*proctest.Process) {
			tree[callerPID].Started = accepted + 1
		}, caller{}, "ended"},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := identifyIn(t, proctest.Tree(t, t3Tree(test.change)...))
			if test.refusal != "" {
				if err == nil || !strings.Contains(err.Error(), test.refusal) {
					t.Fatalf("got %+v (%v), want a refusal with %q", got, err, test.refusal)
				}
				return
			}
			if err != nil || got != test.want {
				t.Fatalf("got %+v (%v), want %+v", got, err, test.want)
			}
		})
	}
}

// swappingHost is asked for T3's process after the lineage was read, and lets change happen at that moment.
type swappingHost struct {
	testHost
	change func()
}

func (h *swappingHost) T3Process(context.Context, []int) (int, error) {
	h.change()
	return serverPID, nil
}

func TestIdentifyRefusesAPidThatChangesHandsMeanwhile(t *testing.T) {
	processes := t3Tree(nil)
	proc := proctest.Tree(t, processes...)
	agent := processes[slices.IndexFunc(processes, func(p proctest.Process) bool { return p.PID == agentPID })]
	agent.Started = 950
	host := &swappingHost{change: func() { proctest.Set(t, proc, agent) }}
	if got, err := (&tools{host, proc}).identifyProcess(context.Background(), callerPID, accepted); err == nil {
		t.Fatalf("got %+v from a tree that changed", got)
	}
}

func TestIdentifyRefusesWhenT3CantBeFound(t *testing.T) {
	host := &testHost{server: serverPID, err: errors.New("T3 is down")}
	if got, err := (&tools{host, proctest.Tree(t, t3Tree(nil)...)}).identifyProcess(context.Background(), callerPID, accepted); err == nil {
		t.Fatalf("got %+v without T3", got)
	}
}

func TestACallWithoutTheAgentsWordNeedsT3s(t *testing.T) {
	thread := newTestThread(t, "thread-1")
	thread.calls = []string{"call_1"}
	for id, isProven := range map[string]bool{"call_1": true, "call_2": false, "": false} {
		if err := proveCall(context.Background(), thread, id, "reply"); (err == nil) != isProven {
			t.Errorf("call %q: %v", id, err)
		}
	}
}
