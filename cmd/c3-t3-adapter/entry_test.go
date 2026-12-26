package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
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
	if command := os.Getenv("C3_TEST_AGENT"); command != "" { // an agent that runs one command in a shell
		_ = os.Unsetenv("C3_TEST_AGENT")
		shell := exec.Command("bash", "-c", command)
		shell.Stdin, shell.Stdout = os.Stdin, os.Stdout
		_ = shell.Run()
		os.Exit(0)
	}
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
	if runtime.GOOS == "windows" {
		t.Skip("T3 adapter socket directory uses Unix ownership checks")
	}
	folder, err := os.MkdirTemp("", "c3")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(folder) })
	t.Setenv("XDG_RUNTIME_DIR", folder)
}

func listenOrFail(t *testing.T) net.Listener {
	t.Helper()
	listener, release, err := listenForTools()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(release)
	return listener
}

// startRun serves the threads until the test ends or stop is called.
func startRun(t *testing.T, proc hostid.Proc, threads ...*testThread) (stop func()) {
	t.Helper()
	return startRunBelow(t, serverPID, proc, threads...)
}

func startRunBelow(t *testing.T, server int, proc hostid.Proc, threads ...*testThread) (stop func()) {
	t.Helper()
	listener, release, err := listenForTools()
	if err != nil {
		t.Fatal(err)
	}
	host := &testHost{server: server, threads: map[string]*testThread{}}
	for _, thread := range threads {
		host.threads[thread.id] = thread
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = newTools(host, proc).listen(ctx, listener) }()
	stop = func() { cancel(); <-done; release() }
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
	return callTool(t, client, meta, "reply", map[string]any{"text": "the same words"})
}

func callTool(t *testing.T, client *mcp.ClientSession, meta mcp.Meta, tool string, args map[string]any) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	result, err := client.CallTool(ctx, &mcp.CallToolParams{Meta: meta, Name: tool, Arguments: args})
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

// So run can tell an agent that began before an update.
func TestAnAgentsCallSaysWhichToolsItHas(t *testing.T) {
	newRuntimeFolder(t)
	thread, proc := newTestThread(t, "one"), proctest.Tree(t, t3Tree(nil)...)
	startRun(t, proc, thread)
	client, pid := startAgent(t)
	placeAgent(t, proc, pid, 201, "one")
	reply(t, client, nil)
	thread.mu.Lock()
	defer thread.mu.Unlock()
	if want := fmt.Sprint(toolsHash(), " ", pid); !slices.Equal(thread.tools, []string{want}) {
		t.Errorf("it says %q, want %q", thread.tools, want)
	}
}

func TestCodexIsProvenByItsCall(t *testing.T) {
	newRuntimeFolder(t)
	proc := proctest.Tree(t, t3Tree(nil)...)
	thread := newTestThread(t, "one")
	thread.running = map[string]string{"call_7": "reply"}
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
	if text := reply(t, client, mcp.Meta{"callId": "call_7"}); text == "done in one" {
		t.Error("one call id was good for two replies")
	}
}

func TestClaudeIsProvenByItsCallWhileAnotherProcessNamesItsThread(t *testing.T) {
	newRuntimeFolder(t)
	proc := proctest.Tree(t, t3Tree(nil)...)
	thread := newTestThread(t, "one")
	thread.running = map[string]string{"toolu_1": "reply"}
	startRun(t, proc, thread)
	client, pid := startAgent(t)
	placeAgent(t, proc, pid, 201, "one")
	proctest.Set(t, proc, proctest.Process{PID: 202, Parent: launcherPID, Name: "python3", Environment: threadIs("one")})

	if text := reply(t, client, mcp.Meta{"claudecode/toolUseId": "toolu_2"}); text == "done in one" {
		t.Error("the word of one of two processes was enough")
	}
	if text := reply(t, client, mcp.Meta{"claudecode/toolUseId": "toolu_1"}); text != "done in one" {
		t.Errorf("reply = %q", text)
	}
}

// The broker took the call and went before it answered, as when C3 restarts.
func TestACallCutOffAtTheBrokerMayHaveBeenDone(t *testing.T) {
	newRuntimeFolder(t)
	proc := proctest.Tree(t, t3Tree(nil)...)
	thread := newTestThread(t, "one")
	thread.onTool = func() {
		thread.session.WakePendingWithErr("the broker is gone")
		thread.session.WakeAsks("the broker is gone")
	}
	startRun(t, proc, thread)
	client, pid := startAgent(t)
	placeAgent(t, proc, pid, 201, "one")
	question := map[string]any{"question": "Which?", "options": []any{"A"}}
	message := map[string]any{"message_id": 1, "text": "x", "emoji": "👍"}
	for tool, args := range map[string]map[string]any{
		"reply": message, "edit_message": message, "react": message, "stop_poll": message, "ask": question, "poll": question, "attach": {"expr": "c3"},
	} {
		if text := callTool(t, client, nil, tool, args); text != cutOffText {
			t.Errorf("%s = %q", tool, text)
		}
	}
	if text := callTool(t, client, nil, "download_attachment", map[string]any{"file_id": "x"}); text == cutOffText {
		t.Error("a download can be made again, and the agent was told not to")
	}
	thread.mu.Lock()
	thread.onTool, thread.refusal = nil, "too long"
	thread.mu.Unlock()
	if text := reply(t, client, nil); text != "too long" {
		t.Errorf("a reply that the broker refused = %q", text)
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
	first, release, err := listenForTools()
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, release, err := listenForTools(); err == nil {
		release()
		t.Fatal("a second run took the socket")
	}
	path := first.Addr().String()
	if info, err := os.Stat(filepath.Dir(path)); err != nil || info.Mode().Perm() != 0o700 {
		t.Errorf("the socket's folder: %v (%v), want it private", info, err)
	}
	first.(*net.UnixListener).SetUnlinkOnClose(false) // as after a crash
	release()
	listenOrFail(t)
}

// A run that is told to end still writes what its last calls did, so the next one has to wait.
func TestTheNextRunWaitsForTheLastCall(t *testing.T) {
	newRuntimeFolder(t)
	thread := newTestThread(t, "thread-1")
	isCalled, mayEnd := make(chan struct{}), make(chan struct{})
	thread.onTool = func() { close(isCalled); <-mayEnd }
	proc := proctest.Tree(t, t3Tree(nil)...)
	listener, release, err := listenForTools()
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		_ = newTools(&testHost{server: serverPID, threads: map[string]*testThread{thread.id: thread}}, proc).listen(ctx, listener)
	}()
	client, pid := startAgent(t)
	placeAgent(t, proc, pid, 200, thread.id)
	proctest.Set(t, proc, proctest.Process{PID: agentPID, Parent: 1, Name: "claude"}) // leaves one agent in the thread
	called := make(chan struct{})
	go func() { defer close(called); reply(t, client, nil) }()
	<-isCalled
	cancel()
	select {
	case <-ended:
		t.Error("run ended in the middle of a call")
	case <-time.After(100 * time.Millisecond):
	}
	if _, release, err := listenForTools(); err == nil {
		release()
		t.Error("the next run started in the middle of a call")
	}
	close(mayEnd)
	<-ended
	<-called
	if _, replies := thread.seen(); replies != 1 {
		t.Errorf("%d replies recorded", replies)
	}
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

// A run whose queue of callers is full refuses the next, and lives all the same.
func TestABusyRunKeepsItsSocket(t *testing.T) {
	newRuntimeFolder(t)
	path := listenOrFail(t).Addr().String()
	if err := os.Remove(path); err != nil { // nobody can connect
		t.Fatal(err)
	}
	if _, release, err := listenForTools(); err == nil {
		release()
		t.Fatal("a second run took the place of one that didn't answer")
	}
}

func TestRunReadsNoEndlessLine(t *testing.T) {
	newRuntimeFolder(t)
	startRun(t, proctest.Tree(t, t3Tree(nil)...))
	folder, err := socketFolder()
	if err != nil {
		t.Fatal(err)
	}
	connection, err := net.Dial("unix", filepath.Join(folder, "t3.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	_ = connection.SetWriteDeadline(time.Now().Add(20 * time.Second))
	written, block := 0, make([]byte, 1<<20)
	for err == nil && written < 4*callLimit {
		var n int
		n, err = connection.Write(block)
		written += n
	}
	if err == nil {
		t.Fatalf("run read %d bytes of one line", written)
	}
}

type silentConnection struct {
	net.Conn
	readUntil time.Time
}

func (c *silentConnection) SetReadDeadline(end time.Time) error { c.readUntil = end; return nil }
func (c *silentConnection) Read([]byte) (int, error)            { return 0, os.ErrDeadlineExceeded }
func (c *silentConnection) Close() error                        { return nil }

func TestRunWaitsForACallsLineOnlySoLong(t *testing.T) {
	connection := &silentConnection{}
	newTools(&testHost{}, proctest.Tree(t)).serve(context.Background(), connection)
	if left := time.Until(connection.readUntil); left <= 0 || left > callTimeLimit {
		t.Fatalf("run waits until %v", connection.readUntil)
	}
}
