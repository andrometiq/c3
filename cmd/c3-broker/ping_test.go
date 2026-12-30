//go:build linux

package main

import (
	"cmp"
	"encoding/json"
	"net"
	"os"
	"testing"

	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/hostid/proctest"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/proctree"
)

func TestPingAndSessionsNameTheT3Thread(t *testing.T) {
	isolateBroker(t)
	path, err := c3dir.SocketPath()
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	asked := make(chan json.RawMessage, 1)
	go func() {
		for {
			accepted, err := listener.Accept()
			if err != nil {
				return
			}
			conn := ipc.NewConn(accepted)
			_, _ = conn.ReadFrame()
			_ = conn.WriteJSON(ipc.HelloAckMsg{Op: ipc.OpHelloAck})
			raw, _ := conn.ReadFrame()
			asked <- raw
			if op, _ := ipc.PeekOp(raw); op == ipc.OpListSessions {
				_ = conn.WriteJSON(ipc.ListSessionsReplyMsg{Op: ipc.OpListSessionsReply})
			} else {
				_ = conn.WriteJSON(ipc.PingThisSessionReplyMsg{Op: ipc.OpPingThisSessionReply, OK: true})
			}
			_ = accepted.Close()
		}
	}()

	pid := proctree.BestEffortCallerPID() // 0, or the agent that runs this test
	agent := proctest.Process{PID: cmp.Or(pid, os.Getpid()), Parent: launcherPID, Name: "claude"}
	processesAre(t, theServer, theLauncher, agent)
	for name, run := range map[string]func([]string) error{"ping": runPing, "sessions": runSessions} {
		for thread, want := range map[string]string{"": "", " thread-1\n": "thread-1"} {
			t.Setenv("T3CODE_THREAD_ID", thread)
			if err := run(nil); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			raw := <-asked
			var request struct{ Thread *string }
			if err := json.Unmarshal(raw, &request); err != nil || (request.Thread != nil) != (want != "") || want != "" && *request.Thread != want {
				t.Errorf("%s with the thread %q sends %s", name, thread, raw)
			}
		}
	}
}

const (
	serverPID = 1<<30 + iota // no process has these
	launcherPID
	shellPID
	cliPID
	nestedPID

	itsTerminal, anotherTerminal = 34817, 34818
)

var (
	theServer   = proctest.Process{PID: serverPID, Parent: 1, Name: "t3", Arguments: []string{"t3", "serve"}}
	theLauncher = proctest.Process{PID: launcherPID, Parent: serverPID, Name: "t3", Arguments: []string{"t3", "__process-launcher"}}
)

func processesAre(t *testing.T, all ...proctest.Process) {
	t.Helper()
	before := processes
	processes = proctest.Tree(t, all...)
	t.Cleanup(func() { processes = before })
}

// The thread's id is in the environment of all these. Only what T3 itself started runs for the thread; the others have a session
// of their own, which the broker finds by its pid or its folder, but only if no thread is named.
func TestTheThreadIsNamedOnlyForWhatT3Started(t *testing.T) {
	t.Setenv("T3CODE_THREAD_ID", "thread-1")
	process := func(pid, parent int, name string, terminal int) proctest.Process {
		return proctest.Process{PID: pid, Parent: parent, Name: name, Terminal: terminal}
	}
	us := func(parent, terminal int) proctest.Process {
		return process(os.Getpid(), parent, "c3-broker", terminal)
	}
	const known, unknown = cliPID, 0 // whether proctree knows the CLI above us
	for name, test := range map[string]struct {
		pid  int
		tree []proctest.Process
		want string
	}{
		"an agent of T3's": {known, []proctest.Process{theServer, theLauncher, process(cliPID, launcherPID, "claude", 0), us(cliPID, 0)}, "thread-1"},
		"one that runs us in a terminal": {known, []proctest.Process{theServer, theLauncher, process(cliPID, launcherPID, "codex", 0),
			us(cliPID, itsTerminal)}, "thread-1"},
		"one that C3 doesn't know": {unknown, []proctest.Process{theServer, theLauncher, process(cliPID, launcherPID, "kiro-cli", 0), us(cliPID, 0)}, "thread-1"},
		"one that C3 doesn't know, in a terminal": {unknown, []proctest.Process{theServer, theLauncher, process(cliPID, launcherPID, "kiro-cli", 0),
			us(cliPID, itsTerminal)}, "thread-1"},
		"claude in T3's terminal": {known, []proctest.Process{theServer, process(shellPID, serverPID, "zsh", itsTerminal),
			process(cliPID, shellPID, "claude", itsTerminal), us(cliPID, 0)}, ""},
		"grok in T3's terminal": {unknown, []proctest.Process{theServer, process(shellPID, serverPID, "zsh", itsTerminal),
			process(cliPID, shellPID, "grok", itsTerminal), us(cliPID, 0)}, ""},
		"grok there, below the launcher": {unknown, []proctest.Process{theServer, theLauncher, process(shellPID, launcherPID, "zsh", itsTerminal),
			process(cliPID, shellPID, "grok", itsTerminal), us(cliPID, 0)}, ""},
		"typed into T3's terminal": {unknown, []proctest.Process{theServer, process(shellPID, serverPID, "zsh", itsTerminal), us(shellPID, itsTerminal)}, ""},
		"claude in a tmux that was started there": {known, []proctest.Process{theServer, process(shellPID, 1, "tmux: server", 0),
			process(cliPID, shellPID, "claude", anotherTerminal), us(cliPID, 0)}, ""},
		"grok in such a tmux": {unknown, []proctest.Process{theServer, process(shellPID, 1, "tmux: server", 0),
			process(cliPID, shellPID, "grok", anotherTerminal), us(cliPID, 0)}, ""},
		"claude that an agent runs in a terminal": {nestedPID, []proctest.Process{theServer, theLauncher, process(cliPID, launcherPID, "codex", 0),
			process(nestedPID, cliPID, "claude", itsTerminal), us(nestedPID, 0)}, ""},
		"no T3":                        {known, []proctest.Process{process(cliPID, 1, "claude", 0), us(cliPID, 0)}, ""},
		"processes that can't be read": {known, nil, ""},
	} {
		t.Run(name, func(t *testing.T) {
			processesAre(t, test.tree...)
			if got := callerThread(test.pid); got != test.want {
				t.Errorf("the thread is %q, want %q", got, test.want)
			}
		})
	}
}
