package main

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"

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
