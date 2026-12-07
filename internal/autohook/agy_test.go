package autohook

import (
	"bytes"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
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
	sock := filepath.Join(t.TempDir(), "c3.sock")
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
