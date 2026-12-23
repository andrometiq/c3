package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// These use real processes. The test is T3's server, and an agent runs C3's tools from a shell, with whatever thread it likes.
// Bash is gone by then: it replaces itself with its last command, with or without "exec".
func TestACommandCanNotSpeakForAnotherThread(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("no bash here")
	}
	const tools, asTwo = `C3_TEST_ENTRY=1 "$BIN"`, "exec env " + threadVariable + "=two "
	for name, test := range map[string]struct {
		agent, command, callID string
		isTwoRunning           bool
		isTwoSilent            bool   // T3 doesn't give its agent the id
		isDirect               bool   // T3 runs the command itself, as it does for agents that leave their shell to it
		want                   string // "" for a refusal
	}{
		"Claude, for itself":                        {agent: "one", command: "exec env " + tools, want: "done in one"},
		"Claude, for another":                       {agent: "one", command: asTwo + tools, isTwoRunning: true},
		"Claude, for another, with its call":        {agent: "one", command: asTwo + tools, callID: "call_of_two", isTwoRunning: true},
		"Claude, with a shell that stays":           {agent: "one", command: tools + "; true"},
		"Codex, for another":                        {command: asTwo + tools, isTwoRunning: true},
		"Codex, for another, with its ended call":   {command: asTwo + tools, callID: "ended_call_of_two", isTwoRunning: true},
		"T3 itself, for another":                    {command: asTwo + tools, isDirect: true},
		"T3 itself, for another, with a made-up id": {command: asTwo + tools, callID: "call_1", isDirect: true},
		"T3 itself, an agent for another":           {command: asTwo + `C3_TEST_AGENT='exec env ` + tools + `' "$BIN"`, isDirect: true},
		"T3 itself, an agent for a silent one":      {command: asTwo + `C3_TEST_AGENT='exec env ` + tools + `' "$BIN"`, isDirect: true, isTwoRunning: true, isTwoSilent: true},
	} {
		t.Run(name, func(t *testing.T) {
			newRuntimeFolder(t)
			one, two := newTestThread(t, "one"), newTestThread(t, "two")
			two.isIdle, two.isSilent = !test.isTwoRunning, test.isTwoSilent
			two.running = map[string]string{"call_of_two": "ask"}
			startRunBelow(t, os.Getpid(), "/proc", one, two)

			command := exec.Command(os.Args[0])
			command.Env = append(os.Environ(), "BIN="+os.Args[0], threadVariable+"="+test.agent, "C3_TEST_AGENT="+test.command)
			if test.isDirect {
				command = exec.Command("bash", "-c", test.command)
				command.Env = append(os.Environ(), "BIN="+os.Args[0], threadVariable+"=")
			}
			command.SysProcAttr = &syscall.SysProcAttr{Setsid: true} // T3's agents have no terminal
			client, err := mcp.NewClient(&mcp.Implementation{Name: "agent", Version: "0"}, nil).Connect(context.Background(), &mcp.CommandTransport{Command: command}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			text := reply(t, client, mcp.Meta{"callId": test.callID})
			if isRefused := strings.HasPrefix(text, "Nothing was done"); isRefused != (test.want == "") || !isRefused && text != test.want {
				t.Fatalf("reply = %q, want %q", text, test.want)
			}
			if got, _ := two.seen(); len(got) != 0 {
				t.Fatalf("thread two sent %s", got)
			}
		})
	}
}

// Linux shows a process's environment as it is now, so a command can pose as thread two and, a moment later, as one.
func TestACommandThatChangesItsEnvironmentIsNotSomebodyElse(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("no python3 here")
	}
	const command = `
import ctypes, os, socket, sys, time
libc = ctypes.CDLL(None)
libc.getenv.restype = ctypes.c_void_p
thread = libc.getenv(b"` + threadVariable + `")
for i in range(30):
    ctypes.memmove(thread, b"two", 3)
    calling, called = os.pipe()
    tool = os.fork()
    if tool == 0:
        s = socket.socket(socket.AF_UNIX)
        s.connect(sys.argv[1])
        os.write(called, b"x")
        s.sendall(b'{"tool":"reply","args":{"text":"from one"}}\n')
        s.makefile().readline()
        os._exit(0)
    os.read(calling, 1)
    time.sleep(i / 10000)
    ctypes.memmove(thread, b"one", 3)
    os.waitpid(tool, 0)
    os.close(calling)
    os.close(called)
`
	newRuntimeFolder(t)
	two := newTestThread(t, "two")
	startRunBelow(t, os.Getpid(), "/proc", newTestThread(t, "one"), two)
	folder, err := socketFolder()
	if err != nil {
		t.Fatal(err)
	}
	asTwo := func(name string, arguments ...string) *exec.Cmd {
		process := exec.Command(name, arguments...)
		process.Env = append(os.Environ(), threadVariable+"=two")
		process.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		return process
	}
	agent := asTwo("sleep", "60")
	if err := agent.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = agent.Process.Kill(); _ = agent.Wait() }()
	if out, err := asTwo("python3", "-c", command, filepath.Join(folder, "t3.sock")).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	if got, _ := two.seen(); len(got) != 0 {
		t.Fatalf("thread two sent %d messages of thread one's", len(got))
	}
}

// belowTest is the real run, with this test as the T3 that it is connected to.
type belowTest struct{ *adapter }

func (belowTest) T3Process(context.Context, []int) (int, error) { return os.Getpid(), nil }

// A command that T3 runs names the thread and calls while T3 is only starting the thread's own agent. That agent's
// first sign mustn't prove the command's call.
func TestACommandCanNotSpeakWhileTheAgentStarts(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("no bash here")
	}
	path := os.Getenv("PATH")
	server, chat, adapter := connectedChat(t)
	t.Setenv("PATH", path) // which the stand-in broker empties
	chat.push(message(1, "hello"))
	waitForTexts(t, server, 1)
	server.tell(`provider-thread.updated {"id":"provider-thread:1","driver":"claudeAgent"}`,
		`run.updated {"id":"run:1","ordinal":1,"status":"running","userMessageId":"`+server.last()["messageId"].(string)+`","providerThreadId":"provider-thread:1"}`)
	thread := toolsOf(t, adapter)
	eventually(t, "the agent's kind is known", thread.IsAgentGivenID)
	tools := newTools(belowTest{adapter}, "/proc")
	listener := listenOrFail(t)
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan struct{})
	go func() { defer close(ended); _ = tools.listen(ctx, listener) }()
	defer func() { cancel(); <-ended }()

	command := exec.Command("bash", "-c", "exec env "+threadVariable+"="+threadID+` C3_TEST_AGENT='exec env C3_TEST_ENTRY=1 "$BIN"' "$BIN"`)
	command.Env = append(os.Environ(), "BIN="+os.Args[0], threadVariable+"=")
	command.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	client, err := mcp.NewClient(&mcp.Implementation{Name: "agent", Version: "0"}, nil).Connect(t.Context(), &mcp.CommandTransport{Command: command}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	agent := exec.Command("sleep", "60")
	agent.Env = append(os.Environ(), threadVariable+"="+threadID)
	agent.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	started := make(chan struct{})
	defer func() {
		if <-started; agent.Process != nil {
			_ = agent.Process.Kill()
			_ = agent.Wait()
		}
	}()
	go func() {
		defer close(started)
		time.Sleep(700 * time.Millisecond) // the call waits for the run's first sign by now
		if err := agent.Start(); err != nil {
			t.Error(err)
		}
		time.Sleep(700 * time.Millisecond)
		server.tell(`turn-item.updated {"id":"r","type":"reasoning","runId":"run:1","status":"running"}`)
	}()
	if text := reply(t, client, nil); !strings.HasPrefix(text, "Nothing was done") {
		t.Errorf("reply = %q, and the chat has %q", text, chat.received())
	}
}
