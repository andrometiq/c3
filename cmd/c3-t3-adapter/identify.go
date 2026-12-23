package main

import (
	"context"
	"errors"
	"net"
	"os"
	"slices"

	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/peercred"
)

// threadVariable names the thread. T3 sets it for the MCP servers and for most agents, one process per thread.
const threadVariable = "T3CODE_THREAD_ID"

var errNoThread = errors.New("T3 doesn't tell this agent's tools which thread they are for")

// caller is who made a call, as far as its processes prove it.
type caller struct {
	thread string
	// isAgentsOwn: the agent's process names the thread too. Without that, a project's settings may have started
	// the caller with another thread's id, and the call itself has to be proven.
	isAgentsOwn bool
}

// identify finds the thread of the process at the other end of connection, which was accepted at the given
// time (hostid.Proc.Uptime). It asks the kernel and never the process; what it can't prove it refuses.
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
	if !t.proc.IsUnchanged(lineage) {
		return caller{}, errors.New("the program that made it has ended")
	}
	return caller{thread, named == thread}, nil
}
