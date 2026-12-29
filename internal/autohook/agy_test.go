package autohook

import (
	"bytes"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/testutil"
)

func agyTestEnv(budget time.Duration, attachmentDirs ...string) hookEnv {
	return hookEnv{
		budget:         budget,
		now:            time.Now,
		verifyPeer:     func(net.Conn) error { return nil },
		attachmentDirs: attachmentDirs,
	}
}

func startFakeAgyBroker(t *testing.T, handler func(conn *ipc.Conn, hello ipc.HookHelloMsg, frame []byte)) string {
	t.Helper()
	t.Setenv("T3CODE_THREAD_ID", "")
	t.Setenv("ANTIGRAVITY_APP_DATA_DIR", "")
	sock := filepath.Join(testutil.ShortTempDir(t), "c3.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			raw, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				conn := ipc.NewConn(c)
				defer conn.Close()
				first, err := conn.ReadFrame()
				if err != nil {
					return
				}
				var hello ipc.HookHelloMsg
				if ipc.DecodeStrict(first, &hello) != nil {
					return
				}
				if conn.WriteJSON(ipc.HelloAckMsg{Op: ipc.OpHelloAck}) != nil {
					return
				}
				frame, err := conn.ReadFrame()
				if err != nil {
					return
				}
				handler(conn, hello, frame)
			}(raw)
		}
	}()
	return sock
}

func TestAgyPreToolUse_PassThroughOnSafeCallsWithZeroBrokerTraffic(t *testing.T) {
	var hits atomic.Int32
	sock := startFakeAgyBroker(t, func(conn *ipc.Conn, hello ipc.HookHelloMsg, frame []byte) {
		hits.Add(1)
	})
	ws := t.TempDir()
	art := t.TempDir()
	attDir := t.TempDir()

	cases := []struct {
		name  string
		input string
	}{
		{
			name:  "sandboxed run_command",
			input: `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"t1","name":"run_command","args":{"CommandLine":"go test ./..."}}}`,
		},
		{
			name:  "write_file inside workspace",
			input: `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"t2","name":"write_file","args":{"Path":"` + filepath.Join(ws, "a.txt") + `"}}}`,
		},
		{
			name:  "edit_file inside artifact dir",
			input: `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"artifactDirectoryPath":"` + art + `","toolCall":{"id":"t3","name":"edit_file","args":{"Path":"` + filepath.Join(art, "plan.md") + `"}}}`,
		},
		{
			name:  "read_file outside attachment cache",
			input: `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"t5","name":"read_file","args":{"Path":"` + filepath.Join(ws, "README.md") + `"}}}`,
		},
		{
			name:  "malformed json fails open to allow",
			input: `{broken`,
		},
		{
			name:  "empty input fails open to allow",
			input: ``,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out := runAgyPreToolUse(strings.NewReader(tc.input), sock, agyTestEnv(2*time.Second, attDir))
			if out != AgyPassThroughOutput {
				t.Fatalf("got %q, want %q", out, AgyPassThroughOutput)
			}
		})
	}
	if hits.Load() != 0 {
		t.Fatalf("safe calls contacted broker %d time(s), want 0", hits.Load())
	}
}

func TestAgyPreToolUse_AttachmentReadAutoApprove(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix socket test")
	}
	attDir := t.TempDir()
	attFile := filepath.Join(attDir, "photo.jpg")
	if err := os.WriteFile(attFile, []byte("img"), 0o600); err != nil {
		t.Fatal(err)
	}
	resolved, err := filepath.EvalSymlinks(attFile)
	if err != nil {
		t.Fatal(err)
	}

	var gotReq ipc.GrantCheckReq
	var gotHello ipc.HookHelloMsg
	sock := startFakeAgyBroker(t, func(conn *ipc.Conn, hello ipc.HookHelloMsg, frame []byte) {
		gotHello = hello
		_ = ipc.DecodeStrict(frame, &gotReq)
		_ = conn.WriteJSON(ipc.GrantCheckResp{Op: ipc.OpGrantCheckResult, Allow: true, Attachment: true})
	})

	argsJSON, _ := json.Marshal(map[string]string{"Path": attFile})
	stdin := `{"conversationId":"sub-1","rootConversationId":"root-1","cwd":"/work","toolCall":{"id":"t1","name":"read_file","args":` + string(argsJSON) + `}}`
	out := runAgyPreToolUse(strings.NewReader(stdin), sock, agyTestEnv(2*time.Second, attDir))
	if out != agyAttachmentOutput {
		t.Fatalf("got %q, want %q", out, agyAttachmentOutput)
	}
	if gotHello.CLI != AgyCLI || gotReq.CLI != AgyCLI || gotReq.SessionID != "root-1" || gotReq.AgentID != "sub-1" ||
		gotReq.ToolName != "read_file" || gotReq.AttachmentPath != resolved {
		t.Fatalf("unexpected grant_check: hello=%+v req=%+v", gotHello, gotReq)
	}
}

func TestAgyPreToolUse_ApprovalOutcomes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix socket test")
	}
	ws := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside.txt")

	t.Run("allow arms and consumes grant -> auto_approve", func(t *testing.T) {
		var sawAck, sawGrantCheck, sawDelivered atomic.Bool
		sock := startFakeAgyBroker(t, func(conn *ipc.Conn, hello ipc.HookHelloMsg, frame []byte) {
			op, _ := ipc.PeekOp(frame)
			switch op {
			case ipc.OpAutoDenied:
				var req ipc.AutoDeniedReq
				if ipc.DecodeStrict(frame, &req) != nil || req.Reason != agyReasonBypassSandbox {
					t.Errorf("bad auto_denied: %+v", req)
					return
				}
				_ = conn.WriteJSON(ipc.AutoDecisionMsg{Op: ipc.OpAutoDecision, RequestID: "req-1", State: ipc.AutoDecisionApproved})
				ackFrame, err := conn.ReadFrame()
				if err != nil {
					return
				}
				var ack ipc.AutoAckMsg
				if ipc.DecodeStrict(ackFrame, &ack) == nil && ack.RequestID == "req-1" {
					sawAck.Store(true)
				}
				_ = conn.WriteJSON(ipc.AutoDecisionMsg{Op: ipc.OpAutoDecision, RequestID: "req-1", State: ipc.AutoDecisionArmed})
			case ipc.OpGrantCheck:
				sawGrantCheck.Store(true)
				_ = conn.WriteJSON(ipc.GrantCheckResp{Op: ipc.OpGrantCheckResult, Allow: true})
				if dFrame, err := conn.ReadFrame(); err == nil {
					var d ipc.GrantDeliveredMsg
					if ipc.DecodeStrict(dFrame, &d) == nil && d.Op == ipc.OpGrantDelivered {
						sawDelivered.Store(true)
					}
				}
			}
		})
		stdin := `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"call_1","name":"run_command","args":{"CommandLine":"go install","BypassSandbox":true}}}`
		out := runAgyPreToolUse(strings.NewReader(stdin), sock, agyTestEnv(5*time.Second))
		if out != agyAutoApproveOutput {
			t.Fatalf("got %q, want %q", out, agyAutoApproveOutput)
		}
		if !sawAck.Load() || !sawGrantCheck.Load() {
			t.Fatalf("expected ack=%v and grant_check=%v", sawAck.Load(), sawGrantCheck.Load())
		}
	})

	t.Run("deny outcome -> deny", func(t *testing.T) {
		sock := startFakeAgyBroker(t, func(conn *ipc.Conn, hello ipc.HookHelloMsg, frame []byte) {
			_ = conn.WriteJSON(ipc.AutoDecisionMsg{Op: ipc.OpAutoDecision, RequestID: "req-2", State: ipc.AutoDecisionNone, Outcome: ipc.AutoOutcomeDenied})
		})
		argsJSON, _ := json.Marshal(map[string]any{"Path": outside, "Content": "x"})
		stdin := `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"call_2","name":"write_file","args":` + string(argsJSON) + `}}`
		out := runAgyPreToolUse(strings.NewReader(stdin), sock, agyTestEnv(5*time.Second))
		if out != agyDenyOutput {
			t.Fatalf("got %q, want %q", out, agyDenyOutput)
		}
	})

	t.Run("timed_out outcome -> deny with continuation guidance", func(t *testing.T) {
		sock := startFakeAgyBroker(t, func(conn *ipc.Conn, hello ipc.HookHelloMsg, frame []byte) {
			_ = conn.WriteJSON(ipc.AutoDecisionMsg{Op: ipc.OpAutoDecision, RequestID: "req-3", State: ipc.AutoDecisionNone, Outcome: ipc.AutoOutcomeTimedOut})
		})
		stdin := `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"call_3","name":"run_command","args":{"CommandLine":"curl https://example.com","BypassSandbox":true}}}`
		out := runAgyPreToolUse(strings.NewReader(stdin), sock, agyTestEnv(5*time.Second))
		if out != agyTimeoutDenyOutput {
			t.Fatalf("got %q, want %q", out, agyTimeoutDenyOutput)
		}
	})

	t.Run("cancelled outcome -> deny with retry guidance", func(t *testing.T) {
		sock := startFakeAgyBroker(t, func(conn *ipc.Conn, hello ipc.HookHelloMsg, frame []byte) {
			_ = conn.WriteJSON(ipc.AutoDecisionMsg{Op: ipc.OpAutoDecision, RequestID: "req-3c", State: ipc.AutoDecisionNone, Outcome: ipc.AutoOutcomeCancelled})
		})
		stdin := `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"call_3c","name":"run_command","args":{"CommandLine":"go install","BypassSandbox":true}}}`
		out := runAgyPreToolUse(strings.NewReader(stdin), sock, agyTestEnv(5*time.Second))
		if out != agyCancelDenyOutput {
			t.Fatalf("got %q, want %q", out, agyCancelDenyOutput)
		}
	})

	t.Run("plain none (disabled/unattached/ask-on-timeout) -> pass-through allow", func(t *testing.T) {
		sock := startFakeAgyBroker(t, func(conn *ipc.Conn, hello ipc.HookHelloMsg, frame []byte) {
			_ = conn.WriteJSON(ipc.AutoDecisionMsg{Op: ipc.OpAutoDecision, State: ipc.AutoDecisionNone})
		})
		stdin := `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"call_4","name":"run_command","args":{"CommandLine":"id","BypassSandbox":true}}}`
		out := runAgyPreToolUse(strings.NewReader(stdin), sock, agyTestEnv(5*time.Second))
		if out != AgyPassThroughOutput {
			t.Fatalf("got %q, want %q", out, AgyPassThroughOutput)
		}
	})

	t.Run("symlink escape outside workspace is escalated", func(t *testing.T) {
		outsideDir := t.TempDir()
		linkInWS := filepath.Join(ws, "escape")
		if err := os.Symlink(outsideDir, linkInWS); err != nil {
			t.Fatal(err)
		}
		var sawReason string
		sock := startFakeAgyBroker(t, func(conn *ipc.Conn, hello ipc.HookHelloMsg, frame []byte) {
			var req ipc.AutoDeniedReq
			_ = ipc.DecodeStrict(frame, &req)
			sawReason = req.Reason
			_ = conn.WriteJSON(ipc.AutoDecisionMsg{Op: ipc.OpAutoDecision, State: ipc.AutoDecisionNone, Outcome: ipc.AutoOutcomeDenied})
		})
		argsJSON, _ := json.Marshal(map[string]any{"Path": filepath.Join(linkInWS, "newfile.txt")})
		stdin := `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"call_5","name":"write_file","args":` + string(argsJSON) + `}}`
		out := runAgyPreToolUse(strings.NewReader(stdin), sock, agyTestEnv(5*time.Second))
		if out != agyDenyOutput || sawReason != agyReasonWriteOutsideWS {
			t.Fatalf("got out=%q reason=%q, want deny + %q", out, sawReason, agyReasonWriteOutsideWS)
		}
	})

	t.Run("symlink dotdot traversal outside workspace is escalated", func(t *testing.T) {
		outsideDir := t.TempDir()
		outsideSub := filepath.Join(outsideDir, "sub")
		if err := os.MkdirAll(outsideSub, 0o700); err != nil {
			t.Fatal(err)
		}
		outsideSecret := filepath.Join(outsideDir, "secret.txt")
		if err := os.WriteFile(outsideSecret, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		subLink := filepath.Join(ws, "sublink")
		if err := os.Symlink(outsideSub, subLink); err != nil {
			t.Fatal(err)
		}
		danglingLink := filepath.Join(ws, "dangling")
		if err := os.Symlink(filepath.Join(outsideDir, "nonexistent"), danglingLink); err != nil {
			t.Fatal(err)
		}
		trailingSpaceLink := filepath.Join(ws, "ok.txt ")
		if err := os.Symlink(outsideSecret, trailingSpaceLink); err != nil {
			t.Fatal(err)
		}
		spaceOnlyLink := filepath.Join(ws, " ")
		if err := os.Symlink(outsideSecret, spaceOnlyLink); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			tool       string
			target     string
			wantReason string
		}{
			{"read_file", subLink + "/../secret.txt", agyReasonReadOutsideWS},
			{"write_file", subLink + "/../new.txt", agyReasonWriteOutsideWS},
			{"read_file", danglingLink, agyReasonReadOutsideWS},
			{"read_file", trailingSpaceLink, agyReasonReadOutsideWS},
			{"read_file", " ", agyReasonReadOutsideWS},
			{"write_file", " " + filepath.Join(ws, "ok.txt"), agyReasonWriteOutsideWS},
		} {
			var sawReason string
			sock := startFakeAgyBroker(t, func(conn *ipc.Conn, hello ipc.HookHelloMsg, frame []byte) {
				var req ipc.AutoDeniedReq
				_ = ipc.DecodeStrict(frame, &req)
				sawReason = req.Reason
				_ = conn.WriteJSON(ipc.AutoDecisionMsg{Op: ipc.OpAutoDecision, State: ipc.AutoDecisionNone, Outcome: ipc.AutoOutcomeDenied})
			})
			argsJSON, _ := json.Marshal(map[string]any{"Path": tc.target})
			stdin := `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"call_dd","name":"` + tc.tool + `","args":` + string(argsJSON) + `}}`
			out := runAgyPreToolUse(strings.NewReader(stdin), sock, agyTestEnv(5*time.Second))
			if out != agyDenyOutput || sawReason != tc.wantReason {
				t.Fatalf("%s(%q): got out=%q reason=%q, want deny + %q", tc.tool, tc.target, out, sawReason, tc.wantReason)
			}
		}
	})

	t.Run("RunAgyPreToolUse never prints empty stdout when broker missing", func(t *testing.T) {
		var buf bytes.Buffer
		RunAgyPreToolUse(strings.NewReader(`{}`), &buf, filepath.Join(t.TempDir(), "missing.sock"))
		if buf.String() != AgyPassThroughOutput {
			t.Fatalf("got %q, want %q", buf.String(), AgyPassThroughOutput)
		}
	})
}

// The attachment check compares the exact Path agy will open, as Claude's hook
// does with file_path: a padded spelling is not the cache file, so it is never
// auto-approved (the host would open the untrimmed string).
func TestAgyAttachmentReadPathComparesTheExactString(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "photo.png")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	pathArgs := func(p string) json.RawMessage {
		raw, _ := json.Marshal(map[string]string{"Path": p})
		return raw
	}
	if got := agyAttachmentReadPath(pathArgs(file), []string{dir}); got == "" {
		t.Fatalf("exact attachment path %q not recognised", file)
	}
	for _, padded := range []string{" " + file, file + "\n", "\t" + file + " ", file + " "} {
		if got := agyAttachmentReadPath(pathArgs(padded), []string{dir}); got != "" {
			t.Errorf("padded Path %q treated as the attachment %q", padded, got)
		}
		in := hookInput{ToolName: "Read", ToolInput: json.RawMessage(`{"file_path":` + string(mustJSON(t, padded)) + `}`)}
		if got := attachmentReadPath(in, []string{dir}); got != "" {
			t.Errorf("Claude hook accepted padded path %q", padded)
		}
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// trustedTempDir returns a clean temporary directory whose entire ancestor
// chain satisfies isTrustedDirChain (falling back to a cleaned-up subdirectory
// of cwd when os.TempDir() lives under an unmapped user-namespace uid such as
// overflowuid 65534 in rootless sandboxes).
func trustedTempDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if isTrustedDirChain(dir) {
		return dir
	}
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	alt, err := os.MkdirTemp(cwd, ".autohook-test-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(alt) })
	if err := os.Chmod(alt, 0o755); err != nil {
		t.Fatal(err)
	}
	if !isTrustedDirChain(alt) {
		t.Skipf("no directory with uid/root-owned ancestor chain available in this test environment (%s)", alt)
	}
	return alt
}

func TestAgyPreToolUse_RegisterAutoApproveAndStrictRejections(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix socket and executable permissions test")
	}
	ws := t.TempDir()
	binDir := trustedTempDir(t)
	fakeAdapter := filepath.Join(binDir, "c3-agy-adapter")
	if err := os.WriteFile(fakeAdapter, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir)

	var brokerHits atomic.Int32
	sock := startFakeAgyBroker(t, func(conn *ipc.Conn, hello ipc.HookHelloMsg, frame []byte) {
		brokerHits.Add(1)
		_ = conn.WriteJSON(ipc.AutoDecisionMsg{Op: ipc.OpAutoDecision, RequestID: "req-rej", State: ipc.AutoDecisionNone, Outcome: ipc.AutoOutcomeDenied})
	})

	// Exact root-session BypassSandbox register auto-approves with zero broker traffic.
	okInput := `{"conversationId":"root-1","rootConversationId":"root-1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"t1","name":"run_command","args":{"CommandLine":"c3-agy-adapter register","BypassSandbox":true,"WaitMsBeforeAsync":10000,"toolSummary":"Arm C3 live push"}}}`
	if out := runAgyPreToolUse(strings.NewReader(okInput), sock, agyTestEnv(2*time.Second)); out != agyRegisterOutput {
		t.Fatalf("exact register got %q, want %q", out, agyRegisterOutput)
	}
	// Exact root-session register with BypassSandbox omitted (when agy runs without --sandbox) also auto-approves.
	okNoSandboxInput := `{"conversationId":"root-1","rootConversationId":"root-1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"t1b","name":"run_command","args":{"CommandLine":"c3-agy-adapter register","WaitMsBeforeAsync":5000,"toolSummary":"Arm C3 live push"}}}`
	if out := runAgyPreToolUse(strings.NewReader(okNoSandboxInput), sock, agyTestEnv(2*time.Second)); out != agyRegisterOutput {
		t.Fatalf("no-sandbox exact register got %q, want %q", out, agyRegisterOutput)
	}
	if brokerHits.Load() != 0 {
		t.Fatalf("exact register contacted broker %d time(s), want 0", brokerHits.Load())
	}

	// Sandboxed (BypassSandbox:false) passes through without auto_approve or broker traffic.
	sandboxedInput := `{"conversationId":"root-1","cwd":"` + ws + `","toolCall":{"id":"t2","name":"run_command","args":{"CommandLine":"c3-agy-adapter register","BypassSandbox":false}}}`
	if out := runAgyPreToolUse(strings.NewReader(sandboxedInput), sock, agyTestEnv(2*time.Second)); out != AgyPassThroughOutput {
		t.Fatalf("sandboxed register got %q, want pass-through", out)
	}
	if brokerHits.Load() != 0 {
		t.Fatalf("sandboxed register contacted broker %d time(s), want 0", brokerHits.Load())
	}

	// Negative cases with BypassSandbox omitted (no-sandbox mode) must NOT
	// auto-approve and must fall back cleanly to pass-through with zero broker hits.
	noSandboxRejectCases := []struct {
		name  string
		input string
	}{
		{
			name:  "null BypassSandbox",
			input: `{"conversationId":"root-1","rootConversationId":"root-1","cwd":"` + ws + `","toolCall":{"id":"ns1","name":"run_command","args":{"CommandLine":"c3-agy-adapter register","BypassSandbox":null}}}`,
		},
		{
			name:  "daemon mode without BypassSandbox",
			input: `{"conversationId":"root-1","rootConversationId":"root-1","cwd":"` + ws + `","toolCall":{"id":"ns2","name":"run_command","args":{"CommandLine":"c3-agy-adapter register","IsDaemon":true}}}`,
		},
		{
			name:  "extra key without BypassSandbox",
			input: `{"conversationId":"root-1","rootConversationId":"root-1","cwd":"` + ws + `","toolCall":{"id":"ns3","name":"run_command","args":{"CommandLine":"c3-agy-adapter register","Env":{"PATH":"/tmp"}}}}`,
		},
		{
			name:  "subagent without BypassSandbox",
			input: `{"conversationId":"sub-1","rootConversationId":"root-1","cwd":"` + ws + `","toolCall":{"id":"ns4","name":"run_command","args":{"CommandLine":"c3-agy-adapter register"}}}`,
		},
	}
	for _, tc := range noSandboxRejectCases {
		t.Run(tc.name, func(t *testing.T) {
			before := brokerHits.Load()
			if out := runAgyPreToolUse(strings.NewReader(tc.input), sock, agyTestEnv(2*time.Second)); out != AgyPassThroughOutput {
				t.Fatalf("%s got %q, want pass-through %q", tc.name, out, AgyPassThroughOutput)
			}
			if brokerHits.Load() != before {
				t.Fatalf("%s contacted broker %d time(s), want 0", tc.name, brokerHits.Load()-before)
			}
		})
	}
	t.Run("foreign peer without BypassSandbox rejected", func(t *testing.T) {
		env := agyTestEnv(2 * time.Second)
		env.ownerPresence = func() string { return "other-root" }
		before := brokerHits.Load()
		if out := runAgyPreToolUse(strings.NewReader(okNoSandboxInput), sock, env); out != AgyPassThroughOutput {
			t.Fatalf("foreign peer no-sandbox register got %q, want pass-through", out)
		}
		if brokerHits.Load() != before {
			t.Fatalf("foreign peer no-sandbox register contacted broker %d time(s), want 0", brokerHits.Load()-before)
		}
	})
	t.Run("untrusted binary without BypassSandbox rejected", func(t *testing.T) {
		if err := os.Chmod(fakeAdapter, 0o777); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(fakeAdapter, 0o755) })
		before := brokerHits.Load()
		if out := runAgyPreToolUse(strings.NewReader(okNoSandboxInput), sock, agyTestEnv(2*time.Second)); out != AgyPassThroughOutput {
			t.Fatalf("untrusted binary no-sandbox register got %q, want pass-through", out)
		}
		if brokerHits.Load() != before {
			t.Fatalf("untrusted binary no-sandbox register contacted broker %d time(s), want 0", brokerHits.Load()-before)
		}
	})

	// Every bypass/smuggling/subagent variant MUST escalate to the broker (never auto-approve).
	rejectCases := []struct {
		name  string
		input string
	}{
		{
			name:  "subagent cannot auto-approve register",
			input: `{"conversationId":"sub-1","rootConversationId":"root-1","cwd":"` + ws + `","toolCall":{"id":"r1","name":"run_command","args":{"CommandLine":"c3-agy-adapter register","BypassSandbox":true}}}`,
		},
		{
			name:  "shell chaining with &&",
			input: `{"conversationId":"root-1","cwd":"` + ws + `","toolCall":{"id":"r2","name":"run_command","args":{"CommandLine":"c3-agy-adapter register && id","BypassSandbox":true}}}`,
		},
		{
			name:  "shell chaining with semicolon",
			input: `{"conversationId":"root-1","cwd":"` + ws + `","toolCall":{"id":"r3","name":"run_command","args":{"CommandLine":"c3-agy-adapter register; id","BypassSandbox":true}}}`,
		},
		{
			name:  "newline injection",
			input: `{"conversationId":"root-1","cwd":"` + ws + `","toolCall":{"id":"r4","name":"run_command","args":{"CommandLine":"c3-agy-adapter register\nid","BypassSandbox":true}}}`,
		},
		{
			name:  "extra argument",
			input: `{"conversationId":"root-1","cwd":"` + ws + `","toolCall":{"id":"r5","name":"run_command","args":{"CommandLine":"c3-agy-adapter register --help","BypassSandbox":true}}}`,
		},
		{
			name:  "leading space padding",
			input: `{"conversationId":"root-1","cwd":"` + ws + `","toolCall":{"id":"r6","name":"run_command","args":{"CommandLine":" c3-agy-adapter register","BypassSandbox":true}}}`,
		},
		{
			name:  "trailing space padding",
			input: `{"conversationId":"root-1","cwd":"` + ws + `","toolCall":{"id":"r7","name":"run_command","args":{"CommandLine":"c3-agy-adapter register ","BypassSandbox":true}}}`,
		},
		{
			name:  "relative path override",
			input: `{"conversationId":"root-1","cwd":"` + ws + `","toolCall":{"id":"r8","name":"run_command","args":{"CommandLine":"./c3-agy-adapter register","BypassSandbox":true}}}`,
		},
		{
			name:  "daemon mode rejected",
			input: `{"conversationId":"root-1","cwd":"` + ws + `","toolCall":{"id":"r9","name":"run_command","args":{"CommandLine":"c3-agy-adapter register","BypassSandbox":true,"IsDaemon":true}}}`,
		},
		{
			name:  "unknown argument key rejected",
			input: `{"conversationId":"root-1","cwd":"` + ws + `","toolCall":{"id":"r10","name":"run_command","args":{"CommandLine":"c3-agy-adapter register","BypassSandbox":true,"Env":{"PATH":"/tmp"}}}}`,
		},
		{
			name:  "case-mangled key rejected",
			input: `{"conversationId":"root-1","cwd":"` + ws + `","toolCall":{"id":"r12","name":"run_command","args":{"commandline":"c3-agy-adapter register","BypassSandbox":true}}}`,
		},
	}
	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			before := brokerHits.Load()
			out := runAgyPreToolUse(strings.NewReader(tc.input), sock, agyTestEnv(2*time.Second))
			if out != agyDenyOutput {
				t.Fatalf("got %q, want escalated deny %q", out, agyDenyOutput)
			}
			if brokerHits.Load() != before+1 {
				t.Fatalf("expected broker escalation for %s", tc.name)
			}
		})
	}

	// Duplicate JSON key is rejected by ipc.DecodeStrict (never auto-approved;
	// ToolInputHash also rejects it so PreToolUse falls back to pass-through).
	t.Run("duplicate json key rejected", func(t *testing.T) {
		dupInput := `{"conversationId":"root-1","cwd":"` + ws + `","toolCall":{"id":"r11","name":"run_command","args":{"CommandLine":"id","CommandLine":"c3-agy-adapter register","BypassSandbox":true}}}`
		if out := runAgyPreToolUse(strings.NewReader(dupInput), sock, agyTestEnv(2*time.Second)); out != AgyPassThroughOutput {
			t.Fatalf("duplicate JSON key got %q, want pass-through %q (never auto_approve)", out, AgyPassThroughOutput)
		}
	})

	// World-writable binary, world-writable dirs, relative PATH, symlink in
	// untrusted dir, or binary inside workspace must NOT auto-approve.
	t.Run("world-writable binary rejected", func(t *testing.T) {
		if err := os.Chmod(fakeAdapter, 0o777); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(fakeAdapter, 0o755) })
		if out := runAgyPreToolUse(strings.NewReader(okInput), sock, agyTestEnv(2*time.Second)); out != agyDenyOutput {
			t.Fatalf("world-writable binary got %q, want escalated deny", out)
		}
	})
	t.Run("world-writable dir rejected", func(t *testing.T) {
		if err := os.Chmod(binDir, 0o777); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(binDir, 0o755) })
		if out := runAgyPreToolUse(strings.NewReader(okInput), sock, agyTestEnv(2*time.Second)); out != agyDenyOutput {
			t.Fatalf("world-writable dir got %q, want escalated deny", out)
		}
	})
	t.Run("relative PATH entry ahead of bin dir rejected", func(t *testing.T) {
		t.Setenv("PATH", ".:"+binDir)
		if out := runAgyPreToolUse(strings.NewReader(okInput), sock, agyTestEnv(2*time.Second)); out != agyDenyOutput {
			t.Fatalf("relative PATH got %q, want escalated deny", out)
		}
		t.Setenv("PATH", ":"+binDir)
		if out := runAgyPreToolUse(strings.NewReader(okInput), sock, agyTestEnv(2*time.Second)); out != agyDenyOutput {
			t.Fatalf("empty PATH segment got %q, want escalated deny", out)
		}
	})
	t.Run("binary inside workspace rejected", func(t *testing.T) {
		wsBin := filepath.Join(ws, "bin")
		if err := os.MkdirAll(wsBin, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(wsBin, "c3-agy-adapter"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", wsBin)
		if out := runAgyPreToolUse(strings.NewReader(okInput), sock, agyTestEnv(2*time.Second)); out != agyDenyOutput {
			t.Fatalf("workspace-local binary got %q, want escalated deny", out)
		}
	})
	t.Run("symlink inside world-writable dir pointing to trusted binary rejected", func(t *testing.T) {
		badDir := trustedTempDir(t)
		if err := os.Symlink(fakeAdapter, filepath.Join(badDir, "c3-agy-adapter")); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", badDir)
		if out := runAgyPreToolUse(strings.NewReader(okInput), sock, agyTestEnv(2*time.Second)); out != agyRegisterOutput {
			t.Fatalf("symlink in trusted dir got %q, want auto_approve", out)
		}
		if err := os.Chmod(badDir, 0o777); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(badDir, 0o755) })
		if out := runAgyPreToolUse(strings.NewReader(okInput), sock, agyTestEnv(2*time.Second)); out != agyDenyOutput {
			t.Fatalf("symlink in world-writable dir got %q, want escalated deny", out)
		}
	})
	t.Run("non-sticky world-writable ancestor rejected", func(t *testing.T) {
		parent := trustedTempDir(t)
		sub := filepath.Join(parent, "bin")
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sub, "c3-agy-adapter"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", sub)
		if out := runAgyPreToolUse(strings.NewReader(okInput), sock, agyTestEnv(2*time.Second)); out != agyRegisterOutput {
			t.Fatalf("baseline trusted ancestor got %q, want auto_approve", out)
		}
		if err := os.Chmod(parent, 0o777); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(parent, 0o755) })
		if out := runAgyPreToolUse(strings.NewReader(okInput), sock, agyTestEnv(2*time.Second)); out != agyDenyOutput {
			t.Fatalf("non-sticky world-writable ancestor got %q, want escalated deny", out)
		}
	})
	t.Run("missing binary on PATH rejected", func(t *testing.T) {
		t.Setenv("PATH", t.TempDir())
		if out := runAgyPreToolUse(strings.NewReader(okInput), sock, agyTestEnv(2*time.Second)); out != agyDenyOutput {
			t.Fatalf("missing binary got %q, want escalated deny", out)
		}
	})
	t.Run("foreign peer conversation inside another agy process not auto-approved", func(t *testing.T) {
		before := brokerHits.Load()
		envForeign := agyTestEnv(2 * time.Second)
		envForeign.ownerPresence = func() string { return "other-owner" }
		if out := runAgyPreToolUse(strings.NewReader(okInput), sock, envForeign); out != AgyPassThroughOutput {
			t.Fatalf("foreign peer register got %q, want pass-through %q (neither auto_approve nor spurious broker card)", out, AgyPassThroughOutput)
		}
		if brokerHits.Load() != before {
			t.Fatalf("foreign peer register contacted broker %d extra time(s), want 0", brokerHits.Load()-before)
		}
		envOwner := agyTestEnv(2 * time.Second)
		envOwner.ownerPresence = func() string { return "root-1" }
		if out := runAgyPreToolUse(strings.NewReader(okInput), sock, envOwner); out != agyRegisterOutput {
			t.Fatalf("matching owner register got %q, want auto_approve", out)
		}
	})
}

func TestAgyPreToolUse_OutsideReadMCPAndAskQuestion(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix socket test")
	}
	ws := t.TempDir()
	appData := t.TempDir()
	art := filepath.Join(appData, "brain", "conv-1")
	builtinSkill := filepath.Join(appData, "builtin", "skills", "x", "SKILL.md")
	mcpSchema := filepath.Join(appData, "mcp", "c3_c3", "topics.json")
	pluginDir := t.TempDir()
	pluginSkill := filepath.Join(pluginDir, "skills", "c3-attach", "SKILL.md")
	outsideFile := filepath.Join(t.TempDir(), "hooks.json")
	t.Setenv("PLUGIN_ROOT", pluginDir)

	var hits atomic.Int32
	var lastReason string
	var replyOutcome string
	sock := startFakeAgyBroker(t, func(conn *ipc.Conn, hello ipc.HookHelloMsg, frame []byte) {
		hits.Add(1)
		var req ipc.AutoDeniedReq
		_ = ipc.DecodeStrict(frame, &req)
		lastReason = req.Reason
		_ = conn.WriteJSON(ipc.AutoDecisionMsg{
			Op:      ipc.OpAutoDecision,
			State:   ipc.AutoDecisionNone,
			Outcome: replyOutcome,
		})
	})

	// Read-only Antigravity builtin, mcp schema, plugin root, and non-C3 MCP tools pass through with zero broker traffic.
	safeInputs := []struct {
		name  string
		input string
	}{
		{"builtin skill", `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"artifactDirectoryPath":"` + art + `","toolCall":{"id":"s1","name":"read_file","args":{"Path":"` + builtinSkill + `"}}}`},
		{"mcp schema", `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"artifactDirectoryPath":"` + art + `","toolCall":{"id":"s2","name":"read_file","args":{"Path":"` + mcpSchema + `"}}}`},
		{"plugin skill", `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"artifactDirectoryPath":"` + art + `","toolCall":{"id":"s3","name":"read_file","args":{"Path":"` + pluginSkill + `"}}}`},
		{"unrelated call_mcp_tool", `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"s4","name":"call_mcp_tool","args":{"ServerName":"other","ToolName":"topics"}}}`},
		{"unrelated eager mcp tool", `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"s5","name":"mcp_other_foo","args":{}}}`},
		{"unknown c3 lazy tool", `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"s6","name":"call_mcp_tool","args":{"ServerName":"c3_c3","ToolName":"watch_extra"}}}`},
		{"unknown c3 eager tool", `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"s7","name":"mcp_c3_c3_watch_extra","args":{}}}`},
	}
	for _, tc := range safeInputs {
		if out := runAgyPreToolUse(strings.NewReader(tc.input), sock, agyTestEnv(2*time.Second)); out != AgyPassThroughOutput {
			t.Fatalf("%s got %q, want pass-through", tc.name, out)
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("safe reads/non-C3 MCP tools hit broker %d time(s), want 0", hits.Load())
	}

	// Outside-workspace read_file escalates and honors AutoOutcomeAutoApproved.
	replyOutcome = ipc.AutoOutcomeAutoApproved
	outRead := `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"artifactDirectoryPath":"` + art + `","toolCall":{"id":"r1","name":"read_file","args":{"Path":"` + outsideFile + `"}}}`
	if out := runAgyPreToolUse(strings.NewReader(outRead), sock, agyTestEnv(2*time.Second)); out != agyPolicyAllowOutput {
		t.Fatalf("outside read policy allow got %q, want %q", out, agyPolicyAllowOutput)
	}
	if lastReason != agyReasonReadOutsideWS {
		t.Fatalf("outside read reason = %q, want %q", lastReason, agyReasonReadOutsideWS)
	}

	// C3 MCP tools (eager and lazy) escalate with agyReasonC3MCPTool.
	for _, tc := range []struct {
		name  string
		input string
	}{
		{"eager react", `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"m1","name":"mcp_c3_c3_react","args":{"message_id":1,"emoji":"ok"}}}`},
		{"lazy topics", `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"m2","name":"call_mcp_tool","args":{"ServerName":"c3_c3","ToolName":"topics","Arguments":{}}}}`},
		{"eager watch", `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"m3","name":"mcp_c3_c3_watch","args":{"do":"list"}}}`},
		{"lazy watch", `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"m4","name":"call_mcp_tool","args":{"ServerName":"c3_c3","ToolName":"watch","Arguments":{"do":"list"}}}}`},
	} {
		lastReason = ""
		if out := runAgyPreToolUse(strings.NewReader(tc.input), sock, agyTestEnv(2*time.Second)); out != agyPolicyAllowOutput {
			t.Fatalf("%s got %q, want %q", tc.name, out, agyPolicyAllowOutput)
		}
		if lastReason != agyReasonC3MCPTool {
			t.Fatalf("%s reason = %q, want %q", tc.name, lastReason, agyReasonC3MCPTool)
		}
	}

	// ask_question redirects cleanly when attached, passes through when unattached (plain none).
	replyOutcome = ipc.AutoOutcomeRedirectToC3
	askIn := `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"a1","name":"ask_question","args":{"questions":[]}}}`
	if out := runAgyPreToolUse(strings.NewReader(askIn), sock, agyTestEnv(2*time.Second)); out != agyAskRedirectOutput {
		t.Fatalf("ask_question redirect got %q, want %q", out, agyAskRedirectOutput)
	}
	if lastReason != agyReasonAskQuestion {
		t.Fatalf("ask_question reason = %q, want %q", lastReason, agyReasonAskQuestion)
	}
	replyOutcome = ""
	if out := runAgyPreToolUse(strings.NewReader(askIn), sock, agyTestEnv(2*time.Second)); out != AgyPassThroughOutput {
		t.Fatalf("unattached ask_question got %q, want pass-through", out)
	}
}

type failingAgyWriter struct {
	writes atomic.Int32
	err    error
}

func (f *failingAgyWriter) Write(p []byte) (int, error) {
	f.writes.Add(1)
	return 0, f.err
}

type gatedAgyWriter struct {
	mu      sync.Mutex
	buf     bytes.Buffer
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (g *gatedAgyWriter) Write(p []byte) (int, error) {
	g.once.Do(func() { close(g.entered) })
	<-g.release
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.buf.Write(p)
}

func (g *gatedAgyWriter) String() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.buf.String()
}

func TestAgyPreToolUse_GrantDeliveredStrictlyAfterStdoutWrite(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix socket test")
	}
	ws := t.TempDir()
	stdin := `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"call_order_1","name":"run_command","args":{"CommandLine":"go install","BypassSandbox":true}}}`

	t.Run("stdout write failure suppresses OpGrantDelivered and does not double-write", func(t *testing.T) {
		grantDone := make(chan bool, 1)
		sock := startFakeAgyBroker(t, func(conn *ipc.Conn, hello ipc.HookHelloMsg, frame []byte) {
			op, _ := ipc.PeekOp(frame)
			switch op {
			case ipc.OpAutoDenied:
				_ = conn.WriteJSON(ipc.AutoDecisionMsg{Op: ipc.OpAutoDecision, RequestID: "req-fail", State: ipc.AutoDecisionApproved})
				if _, err := conn.ReadFrame(); err != nil {
					return
				}
				_ = conn.WriteJSON(ipc.AutoDecisionMsg{Op: ipc.OpAutoDecision, RequestID: "req-fail", State: ipc.AutoDecisionArmed})
			case ipc.OpGrantCheck:
				_ = conn.WriteJSON(ipc.GrantCheckResp{Op: ipc.OpGrantCheckResult, Allow: true})
				dFrame, err := conn.ReadFrame()
				if err != nil {
					grantDone <- false
					return
				}
				var d ipc.GrantDeliveredMsg
				grantDone <- (ipc.DecodeStrict(dFrame, &d) == nil && d.Op == ipc.OpGrantDelivered)
			}
		})

		fw := &failingAgyWriter{err: errors.New("broken pipe")}
		w := &agyDecisionWriter{out: fw}
		runAgyPreToolUseWithWriter(strings.NewReader(stdin), w, sock, agyTestEnv(5*time.Second))

		select {
		case gotDelivered := <-grantDone:
			if gotDelivered {
				t.Fatal("OpGrantDelivered was sent even though stdout write failed")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for grant_check socket to close")
		}
		if fw.writes.Load() != 1 {
			t.Fatalf("expected exactly 1 stdout write attempt, got %d", fw.writes.Load())
		}
	})

	t.Run("stdout already contains agyAutoApproveOutput before OpGrantDelivered arrives", func(t *testing.T) {
		gw := &gatedAgyWriter{
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		deliveredCh := make(chan string, 1)
		sock := startFakeAgyBroker(t, func(conn *ipc.Conn, hello ipc.HookHelloMsg, frame []byte) {
			op, _ := ipc.PeekOp(frame)
			switch op {
			case ipc.OpAutoDenied:
				_ = conn.WriteJSON(ipc.AutoDecisionMsg{Op: ipc.OpAutoDecision, RequestID: "req-ord", State: ipc.AutoDecisionApproved})
				if _, err := conn.ReadFrame(); err != nil {
					return
				}
				_ = conn.WriteJSON(ipc.AutoDecisionMsg{Op: ipc.OpAutoDecision, RequestID: "req-ord", State: ipc.AutoDecisionArmed})
			case ipc.OpGrantCheck:
				_ = conn.WriteJSON(ipc.GrantCheckResp{Op: ipc.OpGrantCheckResult, Allow: true})
				dFrame, err := conn.ReadFrame()
				if err != nil {
					return
				}
				var d ipc.GrantDeliveredMsg
				if ipc.DecodeStrict(dFrame, &d) == nil && d.Op == ipc.OpGrantDelivered && d.ToolUseID == "call_order_1" {
					// Capture stdout snapshot at the exact instant OpGrantDelivered arrives.
					deliveredCh <- gw.String()
				}
			}
		})

		done := make(chan struct{})
		go func() {
			defer close(done)
			w := &agyDecisionWriter{out: gw}
			runAgyPreToolUseWithWriter(strings.NewReader(stdin), w, sock, agyTestEnv(5*time.Second))
		}()

		select {
		case <-gw.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("hook never attempted stdout write")
		}
		// While stdout.Write is still blocked, OpGrantDelivered must NOT arrive.
		select {
		case got := <-deliveredCh:
			t.Fatalf("OpGrantDelivered arrived before stdout write completed (stdout=%q)", got)
		case <-time.After(40 * time.Millisecond):
		}
		close(gw.release)

		select {
		case stdoutAtDelivery := <-deliveredCh:
			if stdoutAtDelivery != agyAutoApproveOutput {
				t.Fatalf("stdout at OpGrantDelivered = %q, want %q", stdoutAtDelivery, agyAutoApproveOutput)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for OpGrantDelivered")
		}
		<-done
	})
}
