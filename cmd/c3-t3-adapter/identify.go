package main

import (
	"context"
	"errors"
	"net"
	"os"
	"slices"
	"time"

	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/peercred"
)

// threadVariable names the thread. T3 sets it for the MCP servers and for most agents, one process per thread.
const threadVariable = "T3CODE_THREAD_ID"

const callProofLimit = 3 * time.Second

var errNoThread = errors.New("T3 doesn't tell this agent's tools which thread they are for")

// caller is who made a call, as far as its processes show it. An agent that can start a command can give it any
// thread's id, so the id alone proves nothing.
type caller struct {
	thread string
	// isNamed: the agent's process names the thread too.
	isNamed bool
	// isOnlyOne: and none of T3's other processes does.
	isOnlyOne bool
}

// identify finds the thread of the process at the other end of connection, which was accepted at the given
// time (hostid.Proc.Uptime). It asks the kernel and never the process; what it can't tell it refuses.
func (t *tools) identify(ctx context.Context, connection net.Conn, accepted int64) (caller, error) {
	pid, uid, err := peercred.Peer(connection)
	if err != nil {
		return caller{}, err
	}
	if uid != uint32(os.Getuid()) {
		return caller{}, errors.New("another user's program made it")
	}
	return t.identifyProcess(ctx, pid, accepted)
}

func (t *tools) identifyProcess(ctx context.Context, pid int, accepted int64) (caller, error) {
	lineage, err := t.proc.Lineage(pid)
	if err != nil {
		return caller{}, errors.New("the system doesn't show which program made it")
	}
	if len(lineage) < 2 || lineage[0].Started > accepted {
		return caller{}, errors.New("the program that made it has ended")
	}
	parents := make([]int, 0, len(lineage)-1)
	for _, process := range lineage[1:] {
		parents = append(parents, process.PID)
	}
	serverPID, err := t.host.T3Process(ctx, parents)
	server := slices.IndexFunc(lineage, func(process hostid.Process) bool { return process.PID == serverPID })
	if err != nil || server < 1 {
		return caller{}, errors.New("it doesn't come from an agent of the T3 that C3 is connected to")
	}
	between, err := t.proc.AgentOfT3(lineage, server)
	if err != nil {
		return caller{}, err
	}

	thread, _ := t.proc.Variable(pid, threadVariable)
	// A T3 that was started from an agent's shell has that agent's thread, and passes it on to agents that it
	// tells nothing. It says nothing about them.
	inherited, isKnown := t.proc.Variable(serverPID, threadVariable)
	if !isKnown || thread == "" || thread == inherited {
		return caller{}, errNoThread
	}
	var named string // by the agent, which comes last
	for _, process := range between {
		if named, _ = t.proc.Variable(process.PID, threadVariable); named == inherited {
			named = ""
		}
		if named != "" && named != thread {
			return caller{}, errors.New("it names another thread than the agent that made it")
		}
	}
	started, err := t.proc.StartedByT3(lineage[server])
	agent := between[len(between)-1].PID
	hasNamesake := slices.ContainsFunc(started, func(process hostid.Process) bool {
		if process.PID == agent { // by its pid: a process can change what its environment shows
			return false
		}
		other, isKnown := t.proc.Variable(process.PID, threadVariable)
		return other == thread || !isKnown // hidden: it may be the thread's agent
	})
	if !t.proc.IsUnchanged(lineage) {
		return caller{}, errors.New("the program that made it has ended")
	}
	return caller{thread, named == thread, err == nil && !hasNamesake}, nil
}

// prove fails unless the call comes from the thread that caller names. The word of the only agent that names it
// counts while a run is going on there, if T3 gives that thread's agent the id: else the one that has it is
// another. again identifies the caller once more after that: T3 may have started the thread's agent only while C3
// waited for the run. Any other call needs T3 to show it in the thread, and is good once.
//
// This keeps an agent from speaking in another thread by mistake or by an easy trick. It is no wall against a
// hostile program of the same user: that one can reach the broker's socket itself.
func (t *tools) prove(ctx context.Context, caller caller, thread agentThread, tool, callID string, again func() (caller, error)) error {
	waiting, cancel := context.WithTimeout(ctx, callProofLimit)
	defer cancel()
	isItsWord := caller.isNamed && caller.isOnlyOne && thread.IsAgentGivenID() && thread.IsRunning(waiting)
	if isItsWord {
		now, err := again()
		isItsWord = err == nil && now == caller
	}
	isShown := !isItsWord && callID != "" && thread.HasToolCall(waiting, callID, tool)
	t.mu.Lock()
	defer t.mu.Unlock()
	used := t.used[caller.thread]
	if used == nil {
		used = map[string]bool{}
		t.used[caller.thread] = used
	}
	if !isItsWord {
		if callID == "" {
			return errors.New("the agent doesn't say which of its calls this is")
		}
		if !isShown {
			return errors.New("T3 doesn't show this call in the thread that it names")
		}
		if used[callID] {
			return errors.New("an earlier call had the same id")
		}
	}
	if callID != "" {
		used[callID] = true
	}
	return nil
}
