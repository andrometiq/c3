package main

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/hostid/proctest"
	"github.com/Andrometiq/c3/internal/t3"
)

// The tests start their own binary as `c3-t3-adapter mcp`, for its real pid.
func TestMain(m *testing.M) {
	if os.Getenv("C3_TEST_ENTRY") != "" {
		if err := runEntry(context.Background(), &mcp.StdioTransport{}); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// newRuntimeFolder gives run and mcp a folder for their socket. t.TempDir's path can be too long for one.
func newRuntimeFolder(t *testing.T) {
	t.Helper()
	folder, err := os.MkdirTemp("", "c3")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(folder) })
	t.Setenv("XDG_RUNTIME_DIR", folder)
}

func listenOrFail(t *testing.T) net.Listener {
	t.Helper()
	listener, err := listenForTools()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

// startRun serves the threads until the test ends or stop is called.
func startRun(t *testing.T, proc hostid.Proc, threads ...*testThread) (stop func()) {
	t.Helper()
	listener := listenOrFail(t)
	host := &testHost{server: serverPID, threads: map[string]*testThread{}}
	for _, thread := range threads {
		host.threads[thread.id] = thread
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = (&tools{host, proc}).listen(ctx, listener) }()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

// startAgent starts an agent's mcp process and returns its MCP client and its pid.
func startAgent(t *testing.T) (*mcp.ClientSession, int) {
	t.Helper()
	command := exec.Command(os.Args[0])
	command.Env = append(os.Environ(), "C3_TEST_ENTRY=1")
	client, err := mcp.NewClient(&mcp.Implementation{Name: "agent", Version: "0"}, nil).Connect(context.Background(), &mcp.CommandTransport{Command: command}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client, command.Process.Pid
}

// placeAgent puts pid below an agent of its own in thread, in the made-up T3.
func placeAgent(t *testing.T, proc hostid.Proc, pid, agent int, thread string) {
	t.Helper()
	proctest.Set(t, proc, proctest.Process{PID: agent, Parent: launcherPID, Name: "claude", Environment: threadIs(thread)})
	proctest.Set(t, proc, proctest.Process{PID: pid, Parent: agent, Name: "c3-t3-adapter", Environment: threadIs(thread)})
}

func reply(t *testing.T, client *mcp.ClientSession, meta mcp.Meta) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	result, err := client.CallTool(ctx, &mcp.CallToolParams{Meta: meta, Name: "reply", Arguments: map[string]any{"text": "the same words"}})
	if err != nil {
		t.Error(err)
		return ""
	}
	return result.Content[0].(*mcp.TextContent).Text
}

func TestTheSameWordsInTwoThreadsAtOnce(t *testing.T) {
	newRuntimeFolder(t)
	proc := proctest.Tree(t, t3Tree(nil)...)
	one, two := newTestThread(t, "one"), newTestThread(t, "two")
	startRun(t, proc, one, two)
	first, firstPID := startAgent(t)
	second, secondPID := startAgent(t)
	placeAgent(t, proc, firstPID, 201, "one")
	placeAgent(t, proc, secondPID, 202, "two")

	var calls sync.WaitGroup
	for client, want := range map[*mcp.ClientSession]string{first: "done in one", second: "done in two"} {
		for range 10 {
			calls.Go(func() {
				if text := reply(t, client, nil); text != want {
					t.Errorf("reply = %q, want %q", text, want)
				}
			})
		}
	}
	calls.Wait()
	for _, thread := range []*testThread{one, two} {
		if got, replies := thread.seen(); len(got) != 10 || replies != 10 {
			t.Errorf("thread %s got %d messages and recorded %d, want 10", thread.id, len(got), replies)
		}
	}
}

func TestCodexIsProvenByItsCall(t *testing.T) {
	newRuntimeFolder(t)
	proc := proctest.Tree(t, t3Tree(nil)...)
	thread := newTestThread(t, "one")
	thread.calls = []string{"call_7"}
	startRun(t, proc, thread)
	client, pid := startAgent(t)
	proctest.Set(t, proc, proctest.Process{PID: 201, Parent: launcherPID, Name: "codex"})
	proctest.Set(t, proc, proctest.Process{PID: pid, Parent: 201, Name: "c3-t3-adapter", Environment: threadIs("one")})

	if text := reply(t, client, mcp.Meta{"callId": "call_8"}); text == "done in one" {
		t.Error("a call that T3 doesn't show in the thread was let through")
	}
	if text := reply(t, client, mcp.Meta{"callId": "call_7"}); text != "done in one" {
		t.Errorf("reply = %q", text)
	}
}

func TestMcpDialsAgainAfterARestartOfRun(t *testing.T) {
	newRuntimeFolder(t)
	proc := proctest.Tree(t, t3Tree(nil)...)
	thread := newTestThread(t, "one")
	client, pid := startAgent(t) // before run
	placeAgent(t, proc, pid, 201, "one")
	for range 2 {
		if text := reply(t, client, nil); text != notRunningText {
			t.Fatalf("reply without run = %q", text)
		}
		stop := startRun(t, proc, thread)
		if text := reply(t, client, nil); text != "done in one" {
			t.Fatalf("reply = %q", text)
		}
		stop()
	}
}

func TestACutOffCallIsNotSentAgain(t *testing.T) {
	newRuntimeFolder(t)
	listener := listenOrFail(t)
	var calls atomic.Int32
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			var request toolCall
			line, _ := bufio.NewReader(connection).ReadBytes('\n')
			if json.Unmarshal(line, &request) == nil && request.Tool != "" {
				calls.Add(1)
			}
			_ = connection.Close()
		}
	}()
	client, _ := startAgent(t)
	if text := reply(t, client, nil); text != cutOffText {
		t.Errorf("reply = %q", text)
	}
	if sent := calls.Load(); sent != 1 {
		t.Errorf("the call was sent %d times", sent)
	}
}

func TestOnlyOneRunHasTheSocket(t *testing.T) {
	newRuntimeFolder(t)
	first := listenOrFail(t)
	if second, err := listenForTools(); err == nil {
		_ = second.Close()
		t.Fatal("a second run took the socket")
	}
	path := first.Addr().String()
	if info, err := os.Stat(filepath.Dir(path)); err != nil || info.Mode().Perm() != 0o700 {
		t.Errorf("the socket's folder: %v (%v), want it private", info, err)
	}
	first.(*net.UnixListener).SetUnlinkOnClose(false) // as after a crash
	_ = first.Close()
	listenOrFail(t)
}

func TestAnAgentsStartBringsTheBrokerBack(t *testing.T) {
	for name, test := range map[string]struct{ isOn, isRunning, want bool }{
		"T3 support is on": {true, false, true}, "it is off": {false, false, false}, "the broker runs": {true, true, false}} {
		t.Run(name, func(t *testing.T) {
			newRuntimeFolder(t)
			t.Setenv("XDG_STATE_HOME", t.TempDir())
			if test.isRunning {
				newFakeBroker(t)
			}
			commands := t.TempDir()
			if err := os.WriteFile(filepath.Join(commands, "c3-broker"), []byte("#!/bin/sh\necho > "+commands+"/started\n"), 0o700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", commands+":/usr/bin:/bin")
			if err := t3.SetOn(test.isOn); err != nil {
				t.Fatal(err)
			}
			startBroker()
			isStarted := func() bool { _, err := os.Stat(filepath.Join(commands, "started")); return err == nil }
			if test.want {
				eventually(t, "the broker's start", isStarted)
			} else if settle(); isStarted() {
				t.Error("it was started")
			}
		})
	}
}
