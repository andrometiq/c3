package main

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
	return newTools(&testHost{server: serverPID}, proc).identifyProcess(context.Background(), callerPID, accepted)
}

func TestIdentify(t *testing.T) {
	through := func(middle proctest.Process) func(map[int]*proctest.Process) {
		return func(tree map[int]*proctest.Process) {
			middle.PID, middle.Parent = middlePID, agentPID
			tree[middlePID], tree[callerPID].Parent = &middle, middlePID
		}
	}
	first, silent := caller{"thread-1", true, true}, caller{"thread-1", false, true}
	crowded := caller{"thread-1", true, false}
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
		}, silent, ""},
		"an agent with a hidden environment": {func(tree map[int]*proctest.Process) { tree[agentPID].IsHidden = true }, silent, ""},
		"another agent names another thread": {func(tree map[int]*proctest.Process) {
			tree[200] = &proctest.Process{PID: 200, Parent: launcherPID, Name: "claude", Environment: threadIs("thread-2")}
		}, first, ""},
		"another of T3's processes names it": {func(tree map[int]*proctest.Process) {
			tree[200] = &proctest.Process{PID: 200, Parent: launcherPID, Name: "python3", Environment: threadIs("thread-1")}
		}, crowded, ""},
		"another without the launcher names it": {func(tree map[int]*proctest.Process) {
			tree[200] = &proctest.Process{PID: 200, Parent: serverPID, Name: "claude", Environment: threadIs("thread-1")}
		}, crowded, ""},
		"another of T3's processes is hidden": {func(tree map[int]*proctest.Process) {
			tree[200] = &proctest.Process{PID: 200, Parent: launcherPID, Name: "claude", IsHidden: true}
		}, crowded, ""},
		"a terminal that the user opened in the thread": {func(tree map[int]*proctest.Process) {
			tree[200] = &proctest.Process{PID: 200, Parent: serverPID, Name: "zsh", Terminal: 34817, Environment: threadIs("thread-1")}
		}, first, ""},
		"the agent's own child names it too": {func(tree map[int]*proctest.Process) {
			tree[200] = &proctest.Process{PID: 200, Parent: agentPID, Name: "zsh", Environment: threadIs("thread-1")}
		}, first, ""},
		"T3 has an old thread, the agent its own": {func(tree map[int]*proctest.Process) {
			tree[serverPID].Environment = threadIs("old")
		}, first, ""},
		"T3 has an old thread and passed it to the agent": {func(tree map[int]*proctest.Process) {
			tree[serverPID].Environment, tree[agentPID].Environment = threadIs("old"), threadIs("old")
		}, silent, ""},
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
	if got, err := newTools(host, proc).identifyProcess(context.Background(), callerPID, accepted); err == nil {
		t.Fatalf("got %+v from a tree that changed", got)
	}
}

func TestIdentifyRefusesWhenT3CantBeFound(t *testing.T) {
	host := &testHost{server: serverPID, err: errors.New("T3 is down")}
	if got, err := newTools(host, proctest.Tree(t, t3Tree(nil)...)).identifyProcess(context.Background(), callerPID, accepted); err == nil {
		t.Fatalf("got %+v without T3", got)
	}
}

func unchanged(who caller) func() (caller, error) {
	return func() (caller, error) { return who, nil }
}

// An agent's word is worth nothing by itself: T3 also runs commands that an agent chose, with any thread's id.
func TestWhoseCallItIs(t *testing.T) {
	alone, crowded, silent := caller{"one", true, true}, caller{"one", true, false}, caller{"one", false, false}
	type call struct {
		caller   caller
		id       string
		isProven bool
	}
	for name, test := range map[string]struct {
		isIdle, isSilent bool
		calls            []call
	}{
		"the only agent that names it":                            {false, false, []call{{alone, "", true}, {alone, "", true}, {alone, "unknown", true}}},
		"the same while nothing runs":                             {true, false, []call{{alone, "", false}, {alone, "unknown", false}, {alone, "reply-1", true}}},
		"one of two that name it":                                 {false, false, []call{{crowded, "", false}, {crowded, "unknown", false}, {crowded, "reply-1", true}, {alone, "", true}}},
		"an agent that names nothing":                             {false, false, []call{{silent, "", false}, {silent, "unknown", false}, {silent, "reply-1", true}}},
		"an agent that names nothing, beside a command that does": {false, false, []call{{caller{"one", false, true}, "", false}, {caller{"one", false, true}, "reply-1", true}}},
		"an id for the second time":                               {false, false, []call{{silent, "reply-1", true}, {silent, "reply-1", false}, {silent, "reply-2", true}}},
		"an id that came with an own word":                        {false, false, []call{{alone, "reply-1", true}, {silent, "reply-1", false}}},
		"the call of another tool":                                {false, false, []call{{silent, "ask-1", false}}},
		"a command that names a thread whose agent gets no id":    {false, true, []call{{alone, "", false}, {alone, "unknown", false}, {silent, "reply-1", true}, {alone, "", false}, {alone, "reply-1", false}}},
	} {
		t.Run(name, func(t *testing.T) {
			thread := newTestThread(t, "one")
			thread.isIdle, thread.isSilent = test.isIdle, test.isSilent
			thread.running = map[string]string{"reply-1": "reply", "reply-2": "reply", "ask-1": "ask", "": "reply"} // T3 also shows calls without an id
			tools := newTools(nil, "")
			for i, call := range test.calls {
				if err := tools.prove(context.Background(), call.caller, thread, "reply", call.id, unchanged(call.caller)); (err == nil) != call.isProven {
					t.Errorf("call %d: %v, want proven: %v", i+1, err, call.isProven)
				}
			}
		})
	}
}

func TestAnIDProvesOneOfTwoCallsAtOnce(t *testing.T) {
	thread := newTestThread(t, "one")
	thread.running = map[string]string{"reply-1": "reply"}
	tools := newTools(nil, "")
	var calls sync.WaitGroup
	var proven atomic.Int32
	for range 20 {
		calls.Go(func() {
			if tools.prove(context.Background(), caller{thread: "one"}, thread, "reply", "reply-1", nil) == nil {
				proven.Add(1)
			}
		})
	}
	calls.Wait()
	if proven.Load() != 1 {
		t.Fatalf("one id proved %d calls", proven.Load())
	}
}
