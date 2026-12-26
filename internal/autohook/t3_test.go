package autohook

import (
	"bytes"
	"encoding/json"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

// inT3 gives the hook the environment that T3 gives its Claude Code.
func inT3(t *testing.T) {
	t.Helper()
	t.Setenv("CLAUDE_CODE_ENTRYPOINT", "t3-code")
	t.Setenv("T3CODE_THREAD_ID", "thread-1")
}

// ownCall is a call of C3's reply tool as Claude Code in T3 reports it; each change replaces one text in it.
func ownCall(changes ...string) string {
	return strings.NewReplacer(changes...).Replace(`{"session_id":"s","cwd":"/w","tool_name":"mcp__c3_t3__reply","tool_use_id":"toolu_1",` +
		`"permission_mode":"default","mcp_server":{"name":"c3_t3","source":"dynamic"},"tool_input":{"text":"done"}}`)
}

// refusingBroker grants nothing.
func refusingBroker(t *testing.T) *fakeBroker {
	t.Helper()
	var fake *fakeBroker
	fake = newFakeBroker(t, func(conn *ipc.Conn, _ net.Conn) {
		if fake.helloAndOp(conn) {
			writeRaw(conn, `{"op":"grant_check_result","allow":false}`)
		}
	})
	return fake
}

// In T3, C3's own tools run without a question where Claude would ask, also while the broker is away. Everything
// else goes the way it always went: the broker hears of it, and grants nothing here.
func TestPreToolUseAllowsC3sOwnToolsInT3(t *testing.T) {
	if t3ToolServer != t3.ToolServer {
		t.Fatalf("T3 knows C3's tools as %q", t3.ToolServer)
	}
	inT3(t)
	const server, mode, input = `{"name":"c3_t3","source":"dynamic"}`, `"permission_mode":"default",`, `{"text":"done"}`
	for name, stdin := range map[string]string{
		"on Supervised":             ownCall(),
		"on Auto-accept edits":      ownCall(`"default"`, `"acceptEdits"`),
		"without arguments":         ownCall(input, `{}`),
		"a file":                    ownCall(input, `{"text":"","media":[{"kind":"file","path":"/tmp/x"}]}`),
		"a text that names the key": ownCall(input, `{"text":"asked_to_send","buttons":[{"asked_to_send":true}]}`),
	} {
		if output, _ := runPre(t, stdin, "/nowhere/c3.sock", time.Second); output != ownToolOutput {
			t.Errorf("%s: printed %q", name, output)
		}
	}
	for name, stdin := range map[string]string{
		"a project's server":    ownCall(`"dynamic"`, `"project"`),
		"an agent file's":       ownCall(`"dynamic"`, `"agent"`),
		"an unknown source":     ownCall(`"dynamic"`, `"user"`),
		"another server":        ownCall(`"c3_t3"`, `"c3_t3x"`),
		"a tool of Claude's":    ownCall(`mcp__c3_t3__reply`, `Bash`),
		"another chat":          ownCall(`mcp__c3_t3__reply`, `mcp__c3_t3__attach`),
		"no chat":               ownCall(`mcp__c3_t3__reply`, `mcp__c3_t3__detach`),
		"the user's word":       ownCall(input, `{"text":"done","asked_to_send":true}`),
		"no server":             ownCall(`"mcp_server":`+server+`,`, ``),
		"a server without form": ownCall(server, `"c3_t3"`),
		"Auto":                  ownCall(`"default"`, `"auto"`),
		"Plan":                  ownCall(`"default"`, `"plan"`),
		"dontAsk":               ownCall(`"default"`, `"dontAsk"`),
		"an unknown mode":       ownCall(`"default"`, `"Default"`),
		"no mode":               ownCall(mode, ``),
		"their word, a file":    ownCall(input, `{"text":"","media":[{"path":"/tmp/x"}],"asked_to_send":true}`),
		"their word, capitals":  ownCall(input, `{"text":"done","Asked_To_Send":true}`),
		"their word, escaped":   ownCall(input, `{"text":"done","ask\u0065d_to_send":true}`),
		"their word, null":      ownCall(input, `{"text":"done","asked_to_send":null}`),
		"no object":             ownCall(input, `["text"]`),
		"an input of null":      ownCall(input, `null`),
	} {
		t.Run(name, func(t *testing.T) {
			fake := refusingBroker(t)
			if output, _ := runPre(t, stdin, fake.path, time.Second); output != "" {
				t.Errorf("printed %q", output)
			}
			var request ipc.GrantCheckReq
			if err := json.Unmarshal(receive(t, fake.ops, "grant check"), &request); err != nil || request.ToolUseID != "toolu_1" || request.T3Thread != "thread-1" {
				t.Errorf("the broker got %+v, %v", request, err)
			}
		})
	}
}

// A terminal in T3 has the thread's id too, and an agent there has the plugin's C3, not T3's.
func TestPreToolUseOutsideT3KnowsNoThread(t *testing.T) {
	for name, set := range map[string][2]string{"a terminal in T3": {"cli", "thread-1"}, "no entrypoint": {"", "thread-1"}, "no thread": {"t3-code", ""}} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("CLAUDE_CODE_ENTRYPOINT", set[0])
			t.Setenv("T3CODE_THREAD_ID", set[1])
			fake := refusingBroker(t)
			if output, _ := runPre(t, ownCall(), fake.path, time.Second); output != "" {
				t.Errorf("printed %q", output)
			}
			if frame := string(receive(t, fake.ops, "grant check")); strings.Contains(frame, "t3_thread") {
				t.Errorf("the broker got %s", frame)
			}
		})
	}
}

func runRequest(t *testing.T, stdin, socketPath string) {
	t.Helper()
	runPermissionRequest(strings.NewReader(stdin), socketPath, testEnv(20*time.Second)) // a megabyte is slow with -race
}

// askPayload is a question as Claude Code gives it to the PermissionRequest hook: without the call's id.
func askPayload(tool, input string) string {
	return `{"session_id":"s","agent_id":"a","cwd":"/w","hook_event_name":"PermissionRequest","permission_mode":"default","tool_name":"` + tool +
		`","mcp_server":{"name":"other","source":"project"},"tool_input":` + input + `}`
}

func TestPermissionRequestReportsTheCallAsItIs(t *testing.T) {
	inT3(t)
	for name, limits := range map[string]struct {
		input  string
		isSent bool
	}{
		"small":             {`{"content":"<b>"}`, true},
		"just short enough": {`{"content":"` + strings.Repeat("x", ipc.MaxAskReport-1000) + `"}`, true},
		"too long":          {`{"content":"` + strings.Repeat("x", ipc.MaxAskReport) + `"}`, false},
		"too long once every < is six characters": {`{"content":"` + strings.Repeat("<", 300<<10) + `"}`, false},
	} {
		t.Run(name, func(t *testing.T) {
			fake := refusingBroker(t)
			runRequest(t, askPayload("mcp__other__write", limits.input), fake.path)
			if !limits.isSent {
				expectNoHello(t, fake)
				return
			}
			var report ipc.AskReportReq
			if err := ipc.DecodeStrict(receive(t, fake.ops, "report"), &report); err != nil {
				t.Fatal(err)
			}
			want, _ := ipc.ToolInputHash(json.RawMessage(limits.input))
			got, _ := ipc.ToolInputHash(report.ToolInput)
			call := ipc.AutoCallContext{CLI: "claude", SessionID: "s", AgentID: "a", CWD: "/w", ToolName: "mcp__other__write"}
			if report.Op != ipc.OpAskReport || report.AutoCallContext != call || report.T3Thread != "thread-1" || got != want ||
				report.MCPServer == nil || *report.MCPServer != (ipc.MCPServer{Name: "other", Source: "project"}) {
				t.Errorf("reported %+v", report)
			}
		})
	}
	t.Run("no server", func(t *testing.T) {
		fake := refusingBroker(t)
		runRequest(t, `{"session_id":"s","cwd":"/w","tool_name":"Write","tool_input":{}}`, fake.path)
		if frame := string(receive(t, fake.ops, "report")); strings.Contains(frame, "mcp_server") {
			t.Errorf("reported %s", frame)
		}
	})
}

func expectNoHello(t *testing.T, fake *fakeBroker) {
	t.Helper()
	select {
	case hello := <-fake.hellos:
		t.Errorf("it called the broker: %+v", hello)
	case <-time.After(100 * time.Millisecond):
	}
}

// Outside T3, and for what T3 has whole itself, nobody is called.
func TestPermissionRequestIsForT3sCardsOnly(t *testing.T) {
	fake := refusingBroker(t)
	t.Setenv("CLAUDE_CODE_ENTRYPOINT", "cli")
	t.Setenv("T3CODE_THREAD_ID", "thread-1")
	runRequest(t, askPayload("Write", `{}`), fake.path)
	expectNoHello(t, fake)
	inT3(t)
	for _, stdin := range []string{askPayload("AskUserQuestion", `{}`), askPayload("ExitPlanMode", `{}`), `{}`, ``, `not json`} {
		runRequest(t, stdin, fake.path)
		expectNoHello(t, fake)
	}
	runRequest(t, askPayload("Write", `{}`), "/nowhere/c3.sock") // ends without a broker
}

// Whatever happens, the hook prints nothing: a decision of its own would take the question from T3.
func TestPermissionRequestPrintsNothing(t *testing.T) {
	inT3(t)
	var fake *fakeBroker
	fake = newFakeBroker(t, func(conn *ipc.Conn, _ net.Conn) {
		if fake.helloAndOp(conn) {
			writeRaw(conn, `{"op":"grant_check_result","allow":true}`)
		}
	})
	for _, stdin := range []string{askPayload("Write", `{"content":"x"}`), askPayload("Write", `null`), `{}`} {
		var out bytes.Buffer
		RunPermissionRequest(strings.NewReader(stdin), &out, fake.path)
		if out.Len() != 0 {
			t.Errorf("printed %q", out.String())
		}
	}
}
