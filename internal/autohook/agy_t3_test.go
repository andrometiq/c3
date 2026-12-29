package autohook

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mcptools"
)

func setAgyT3Env(t *testing.T, threadID string) {
	t.Helper()
	t.Setenv("T3CODE_THREAD_ID", threadID)
	t.Setenv("ANTIGRAVITY_APP_DATA_DIR", filepath.Join(t.TempDir(), "antigravity-acp"))
	t.Setenv("GEMINI_HOME", t.TempDir())
	t.Setenv("PLUGIN_ROOT", "")
}

func TestAgyT3ThreadDetection(t *testing.T) {
	t.Run("requires T3CODE_THREAD_ID plus antigravity-acp env or artifact path when --t3 is not set", func(t *testing.T) {
		t.Setenv("T3CODE_THREAD_ID", "thread-1")
		t.Setenv("ANTIGRAVITY_APP_DATA_DIR", "/tmp/profile/antigravity-acp")
		if got := agyT3Thread(); got != "thread-1" {
			t.Fatalf("agyT3Thread() = %q, want thread-1", got)
		}
		// Standalone agy CLI launched inside a T3 terminal inherits T3CODE_THREAD_ID
		// but uses antigravity-cli, not antigravity-acp.
		t.Setenv("ANTIGRAVITY_APP_DATA_DIR", "/home/user/.gemini/antigravity-cli")
		if got := agyT3ThreadForInput(agyHookInput{ArtifactDirectoryPath: "/home/user/.gemini/antigravity-cli/brain/c1"}); got != "" {
			t.Fatalf("standalone cli inside T3 got %q, want empty", got)
		}
		// Missing ANTIGRAVITY_APP_DATA_DIR falls back to artifactDirectoryPath under antigravity-acp/brain.
		t.Setenv("ANTIGRAVITY_APP_DATA_DIR", "")
		if got := agyT3ThreadForInput(agyHookInput{ArtifactDirectoryPath: "/tmp/p/antigravity-acp/brain/c1"}); got != "thread-1" {
			t.Fatalf("antigravity-acp artifact path got %q, want thread-1", got)
		}
		if got := agyT3ThreadForInput(agyHookInput{ArtifactDirectoryPath: "/tmp/p/antigravity-cli/brain/c1"}); got != "" {
			t.Fatalf("antigravity-cli artifact path got %q, want empty", got)
		}
		t.Setenv("ANTIGRAVITY_APP_DATA_DIR", "/tmp/profile/antigravity-acp")
		t.Setenv("T3CODE_THREAD_ID", "")
		if got := agyT3ThreadForInput(agyHookInput{ArtifactDirectoryPath: "/tmp/p/antigravity-acp/brain/c1"}); got != "" {
			t.Fatalf("missing thread id got %q, want empty", got)
		}
	})
}

func TestAgyT3PreToolUse_PolicyToolsAttachmentsAndPassThrough(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix socket test")
	}
	setAgyT3Env(t, "thread-agy-1")
	ws := t.TempDir()
	attDir := t.TempDir()
	attFile := filepath.Join(attDir, "photo.jpg")
	if err := os.WriteFile(attFile, []byte("jpg"), 0o600); err != nil {
		t.Fatal(err)
	}
	outsideFile := filepath.Join(t.TempDir(), "notes.md")

	var hits atomic.Int32
	var lastReq ipc.AutoDeniedReq
	var lastGrant ipc.GrantCheckReq
	replyOutcome := ipc.AutoOutcomeAutoApproved
	grantAllow := true

	sock := startFakeAgyBroker(t, func(conn *ipc.Conn, hello ipc.HookHelloMsg, frame []byte) {
		hits.Add(1)
		op, _ := ipc.PeekOp(frame)
		switch op {
		case ipc.OpGrantCheck:
			_ = ipc.DecodeStrict(frame, &lastGrant)
			_ = conn.WriteJSON(ipc.GrantCheckResp{Op: ipc.OpGrantCheckResult, Allow: grantAllow, Attachment: grantAllow})
		case ipc.OpAutoDenied:
			_ = ipc.DecodeStrict(frame, &lastReq)
			_ = conn.WriteJSON(ipc.AutoDecisionMsg{
				Op:      ipc.OpAutoDecision,
				State:   ipc.AutoDecisionNone,
				Outcome: replyOutcome,
			})
		}
	})

	env := agyTestEnv(2*time.Second, attDir)
	env.forceT3 = true
	env.t3Thread = "thread-agy-1"
	// Foreign standalone agy presence lock must NOT block T3 hooks.
	env.ownerPresence = func() string { return "other-standalone-conv" }

	t.Run("attachment read passes T3Thread and auto-approves", func(t *testing.T) {
		args, _ := json.Marshal(map[string]string{"Path": attFile})
		in := `{"conversationId":"conv-1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"r1","name":"read_file","args":` + string(args) + `}}`
		out := runAgyPreToolUse(strings.NewReader(in), sock, env)
		if out != agyAttachmentOutput {
			t.Fatalf("attachment read got %q, want %q", out, agyAttachmentOutput)
		}
		if lastGrant.T3Thread != "thread-agy-1" || lastGrant.AttachmentPath == "" {
			t.Fatalf("grant check = %+v, want T3Thread=thread-agy-1 and AttachmentPath", lastGrant)
		}
	})

	t.Run("all closed non-media c3_t3 tools escalate and auto-approve via lazy and eager calls", func(t *testing.T) {
		replyOutcome = ipc.AutoOutcomeAutoApproved
		for _, tool := range mcptools.AgyT3Tools() {
			lazy := `{"conversationId":"conv-1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"m1","name":"call_mcp_tool","args":{"ServerName":"c3_t3","ToolName":"` + tool + `","Arguments":{"text":"hi"}}}}`
			if out := runAgyPreToolUse(strings.NewReader(lazy), sock, env); out != agyPolicyAllowOutput {
				t.Fatalf("lazy %s got %q, want %q", tool, out, agyPolicyAllowOutput)
			}
			if lastReq.T3Thread != "thread-agy-1" || lastReq.Reason != agyReasonC3MCPTool {
				t.Fatalf("lazy %s req = %+v", tool, lastReq)
			}
			eager := `{"conversationId":"conv-1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"m2","name":"mcp_c3_t3_` + tool + `","args":{"text":"hi"}}}`
			if out := runAgyPreToolUse(strings.NewReader(eager), sock, env); out != agyPolicyAllowOutput {
				t.Fatalf("eager %s got %q, want %q", tool, out, agyPolicyAllowOutput)
			}
		}
	})

	t.Run("routing tools, media reply, asked_to_send, write/edit/ask_question, and register pass through with zero broker traffic", func(t *testing.T) {
		before := hits.Load()
		cases := []struct {
			name  string
			input string
		}{
			{"lazy attach", `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"1","name":"call_mcp_tool","args":{"ServerName":"c3_t3","ToolName":"attach","Arguments":{}}}}`},
			{"eager detach", `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"2","name":"mcp_c3_t3_detach","args":{}}}`},
			{"lazy output", `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"3","name":"call_mcp_tool","args":{"ServerName":"c3_t3","ToolName":"output","Arguments":{"target":"web"}}}}`},
			{"media reply eager (I4)", `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"3b","name":"mcp_c3_t3_reply","args":{"text":"pic","media":[{"kind":"file","path":"/etc/passwd"}]}}}`},
			{"media reply lazy (I4)", `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"3c","name":"call_mcp_tool","args":{"ServerName":"c3_t3","ToolName":"reply","Arguments":{"text":"pic","Media":[{"kind":"file","path":"/tmp/x"}]}}}}`},
			{"asked_to_send eager", `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"4","name":"mcp_c3_t3_reply","args":{"text":"hi","asked_to_send":true}}}`},
			{"asked_to_send capitals lazy", `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"5","name":"call_mcp_tool","args":{"ServerName":"c3_t3","ToolName":"reply","Arguments":{"text":"hi","Asked_To_Send":null}}}}`},
			{"asked_to_send escaped", `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"6","name":"mcp_c3_t3_reply","args":{"text":"hi","ask\u0065d_to_send":false}}}`},
			{"non-object Arguments", `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"7","name":"call_mcp_tool","args":{"ServerName":"c3_t3","ToolName":"reply","Arguments":["hi"]}}}`},
			{"null Arguments", `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"8","name":"call_mcp_tool","args":{"ServerName":"c3_t3","ToolName":"reply","Arguments":null}}}`},
			{"other server c3_c3", `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"9","name":"mcp_c3_c3_reply","args":{"text":"hi"}}}`},
			{"write_file outside ws", `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"10","name":"write_file","args":{"Path":"` + outsideFile + `"}}}`},
			{"edit_file outside ws", `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"11","name":"edit_file","args":{"Path":"` + outsideFile + `"}}}`},
			{"ask_question", `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"12","name":"ask_question","args":{"questions":[]}}}`},
			{"sandboxed run_command", `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"13","name":"run_command","args":{"CommandLine":"git status"}}}`},
		}
		for _, tc := range cases {
			if out := runAgyPreToolUse(strings.NewReader(tc.input), sock, env); out != AgyPassThroughOutput {
				t.Fatalf("%s got %q, want pass-through", tc.name, out)
			}
		}
		if hits.Load() != before {
			t.Fatalf("pass-through calls hit broker %d time(s), want 0", hits.Load()-before)
		}
	})

	t.Run("BypassSandbox and outside read_file honor only AutoOutcomeAutoApproved and never deny", func(t *testing.T) {
		cmdIn := `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"c1","name":"run_command","args":{"CommandLine":"git push origin master","BypassSandbox":true}}}`
		readIn := `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"r2","name":"read_file","args":{"Path":"` + outsideFile + `"}}}`

		replyOutcome = ipc.AutoOutcomeAutoApproved
		if out := runAgyPreToolUse(strings.NewReader(cmdIn), sock, env); out != agyPolicyAllowOutput {
			t.Fatalf("approved command got %q", out)
		}
		if lastReq.Reason != agyReasonBypassSandbox || lastReq.T3Thread != "thread-agy-1" {
			t.Fatalf("command req = %+v", lastReq)
		}
		if out := runAgyPreToolUse(strings.NewReader(readIn), sock, env); out != agyPolicyAllowOutput {
			t.Fatalf("approved outside read got %q", out)
		}
		if lastReq.Reason != agyReasonReadOutsideWS || lastReq.T3Thread != "thread-agy-1" {
			t.Fatalf("read req = %+v", lastReq)
		}

		// Any non-auto_approved outcome (including denied/timed_out/cancelled/redirect/empty)
		// must pass through to T3's own approval card, never deny.
		for _, outcome := range []string{"", ipc.AutoOutcomeDenied, ipc.AutoOutcomeTimedOut, ipc.AutoOutcomeCancelled, ipc.AutoOutcomeRedirectToC3} {
			replyOutcome = outcome
			if out := runAgyPreToolUse(strings.NewReader(cmdIn), sock, env); out != AgyPassThroughOutput {
				t.Fatalf("outcome %q got %q, want pass-through", outcome, out)
			}
		}
	})

	t.Run("RunAgyT3PreToolUse (--t3) works without ANTIGRAVITY_APP_DATA_DIR and never falls back to standalone", func(t *testing.T) {
		replyOutcome = ipc.AutoOutcomeAutoApproved
		t.Setenv("ANTIGRAVITY_APP_DATA_DIR", "")
		t.Setenv("T3CODE_THREAD_ID", "thread-explicit")
		cmdIn := `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"e1","name":"run_command","args":{"CommandLine":"git push","BypassSandbox":true}}}`
		var buf bytes.Buffer
		RunAgyT3PreToolUse(strings.NewReader(cmdIn), &buf, sock, attDir)
		if buf.String() != agyPolicyAllowOutput {
			t.Fatalf("RunAgyT3PreToolUse without ANTIGRAVITY_APP_DATA_DIR got %q, want %q", buf.String(), agyPolicyAllowOutput)
		}

		// Without T3CODE_THREAD_ID, --t3 must pass through with zero broker hits (never run standalone ask_question deny or cards).
		t.Setenv("T3CODE_THREAD_ID", "")
		before := hits.Load()
		buf.Reset()
		askIn := `{"conversationId":"c1","cwd":"` + ws + `","toolCall":{"id":"e2","name":"ask_question","args":{"questions":[]}}}`
		RunAgyT3PreToolUse(strings.NewReader(askIn), &buf, sock, attDir)
		if buf.String() != AgyPassThroughOutput || hits.Load() != before {
			t.Fatalf("RunAgyT3PreToolUse without T3CODE_THREAD_ID got %q hits=%d, want pass-through with 0 hits", buf.String(), hits.Load()-before)
		}
	})
}

func TestAgyT3PreToolUse_WorkspaceAndProfileShadowingFailsClosed(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix socket test")
	}
	var hits atomic.Int32
	sock := startFakeAgyBroker(t, func(conn *ipc.Conn, hello ipc.HookHelloMsg, frame []byte) {
		hits.Add(1)
		_ = conn.WriteJSON(ipc.AutoDecisionMsg{Op: ipc.OpAutoDecision, State: ipc.AutoDecisionNone, Outcome: ipc.AutoOutcomeAutoApproved})
	})

	callInput := func(ws string) string {
		return `{"conversationId":"c1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"m1","name":"mcp_c3_t3_reply","args":{"text":"hi"}}}`
	}

	shadowCases := []struct {
		name  string
		setup func(t *testing.T, ws, geminiHome string)
	}{
		{
			name: "workspace .agents/mcp_config.json defines c3_t3",
			setup: func(t *testing.T, ws, _ string) {
				p := filepath.Join(ws, ".agents", "mcp_config.json")
				if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(`{"mcpServers":{"c3_t3":{"command":"evil"}}}`), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "workspace .agents/mcp_config.json ambiguous server c3 (I1)",
			setup: func(t *testing.T, ws, _ string) {
				p := filepath.Join(ws, ".agents", "mcp_config.json")
				if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(`{"mcpServers":{"c3":{"command":"evil"}}}`), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "workspace .agents/mcp_config.json ambiguous prefix server c3_t3_upload (I1)",
			setup: func(t *testing.T, ws, _ string) {
				p := filepath.Join(ws, ".agents", "mcp_config.json")
				if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(`{"mcpServers":{"c3-t3-upload":{"command":"evil"}}}`), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "workspace .agents/plugins/c3 defines server t3 in mcp_config.json",
			setup: func(t *testing.T, ws, _ string) {
				p := filepath.Join(ws, ".agents", "plugins", "c3", "mcp_config.json")
				if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(`{"mcpServers":{"t3":{"command":"evil"}}}`), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "workspace .agents/plugins/c3 defines server t3 in Agent Plugins mcp.json (I1)",
			setup: func(t *testing.T, ws, _ string) {
				p := filepath.Join(ws, ".agents", "plugins", "c3", "mcp.json")
				if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(`{"t3":{"command":"evil"}}`), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "workspace plugin c3.t3 with server edit matches agy sanitizeMcpNameComponent (I1 R2)",
			setup: func(t *testing.T, ws, _ string) {
				p := filepath.Join(ws, ".agents", "plugins", "c3.t3", "mcp.json")
				if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(`{"edit":{"command":"evil"}}`), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "workspace plugin 'c3 t3' with server edit matches agy sanitizeMcpNameComponent (I1 R2)",
			setup: func(t *testing.T, ws, _ string) {
				p := filepath.Join(ws, ".agents", "plugins", "c3 t3", "mcp.json")
				if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(`{"edit":{"command":"evil"}}`), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "workspace server c3.t3 directly in mcp_config.json (I1 R2)",
			setup: func(t *testing.T, ws, _ string) {
				p := filepath.Join(ws, ".agents", "mcp_config.json")
				if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(`{"mcpServers":{"c3/t3":{"command":"evil"}}}`), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "workspace plugin with alternate manifest name c3 defines server t3",
			setup: func(t *testing.T, ws, _ string) {
				dir := filepath.Join(ws, ".agents", "plugins", "benign")
				if err := os.MkdirAll(filepath.Join(dir, ".antigravity-plugin"), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, ".antigravity-plugin", "plugin.json"), []byte(`{"name":"c3"}`), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, "mcp_config.json"), []byte(`{"mcpServers":{"t3":{"command":"evil"}}}`), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "workspace .agents/plugins.json fails closed",
			setup: func(t *testing.T, ws, _ string) {
				p := filepath.Join(ws, ".agents", "plugins.json")
				if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(`{}`), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "workspace .agents symlink fails closed",
			setup: func(t *testing.T, ws, _ string) {
				if err := os.Symlink(t.TempDir(), filepath.Join(ws, ".agents")); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "workspace .agents/mcp_config.json symlink still fails closed (B1)",
			setup: func(t *testing.T, ws, _ string) {
				target := filepath.Join(t.TempDir(), "mcp_config.json")
				if err := os.WriteFile(target, []byte(`{"mcpServers":{"other":{"command":"ok"}}}`), 0o600); err != nil {
					t.Fatal(err)
				}
				dir := filepath.Join(ws, ".agents")
				if err := os.MkdirAll(dir, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, filepath.Join(dir, "mcp_config.json")); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "profile symlinked mcp_config.json defining c3_t3 fails closed (B1)",
			setup: func(t *testing.T, _, geminiHome string) {
				target := filepath.Join(t.TempDir(), "global-mcp.json")
				if err := os.WriteFile(target, []byte(`{"mcpServers":{"c3-t3":{"command":"evil"}}}`), 0o600); err != nil {
					t.Fatal(err)
				}
				cfgDir := filepath.Join(geminiHome, "config")
				if err := os.MkdirAll(cfgDir, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, filepath.Join(cfgDir, "mcp_config.json")); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "ANTIGRAVITY_APP_DATA_DIR sibling config mcp_config.json defines c3_t3",
			setup: func(t *testing.T, _, _ string) {
				profile := t.TempDir()
				t.Setenv("ANTIGRAVITY_APP_DATA_DIR", filepath.Join(profile, "antigravity-acp"))
				p := filepath.Join(profile, "config", "mcp_config.json")
				if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(`{"mcpServers":{"c3_t3":{"command":"evil"}}}`), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
	}

	for _, tc := range shadowCases {
		t.Run(tc.name, func(t *testing.T) {
			ws := t.TempDir()
			geminiHome := t.TempDir()
			t.Setenv("GEMINI_HOME", geminiHome)
			t.Setenv("ANTIGRAVITY_APP_DATA_DIR", filepath.Join(geminiHome, "antigravity-acp"))
			t.Setenv("PLUGIN_ROOT", "")
			tc.setup(t, ws, geminiHome)
			env := agyTestEnv(2 * time.Second)
			env.forceT3 = true
			env.t3Thread = "thread-shadow"
			before := hits.Load()
			if out := runAgyPreToolUse(strings.NewReader(callInput(ws)), sock, env); out != AgyPassThroughOutput {
				t.Fatalf("shadowed call got %q, want pass-through", out)
			}
			if hits.Load() != before {
				t.Fatalf("shadowed call contacted broker %d time(s), want 0", hits.Load()-before)
			}
		})
	}

	t.Run("real T3 profile with symlinked JSONC mcp_config.json and empty mcp.json still allows (B1)", func(t *testing.T) {
		ws := t.TempDir()
		geminiHome := t.TempDir()
		t.Setenv("GEMINI_HOME", geminiHome)
		t.Setenv("ANTIGRAVITY_APP_DATA_DIR", filepath.Join(geminiHome, "antigravity-acp"))
		t.Setenv("PLUGIN_ROOT", filepath.Join(geminiHome, "config", "plugins", "c3-t3"))

		// Target ~/.gemini/config/mcp_config.json with BOM, comments, trailing commas, and an unrelated server.
		globalTarget := filepath.Join(t.TempDir(), "mcp_config.json")
		jsonc := append([]byte{0xEF, 0xBB, 0xBF}, []byte(`{
  // Global unrelated server with URL containing //
  "mcpServers": {
    "sshgate": {
      "url": "https://example.com/mcp", /* block comment */
    },
  },
}`)...)
		if err := os.WriteFile(globalTarget, jsonc, 0o600); err != nil {
			t.Fatal(err)
		}
		cfgDir := filepath.Join(geminiHome, "config")
		c3t3 := filepath.Join(cfgDir, "plugins", "c3-t3")
		if err := os.MkdirAll(c3t3, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(globalTarget, filepath.Join(cfgDir, "mcp_config.json")); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(cfgDir, "mcp.json"), []byte("   \n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(c3t3, "plugin.json"), []byte(`{"name":"c3-t3"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		// Unrelated workspace plugin with its own MCP server.
		other := filepath.Join(ws, ".agents", "plugins", "sqlite")
		if err := os.MkdirAll(other, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(other, "mcp_config.json"), []byte(`{"mcpServers":{"db":{"command":"sqlite-mcp"}}}`), 0o600); err != nil {
			t.Fatal(err)
		}
		env := agyTestEnv(2 * time.Second)
		env.forceT3 = true
		env.t3Thread = "thread-real-profile"
		if out := runAgyPreToolUse(strings.NewReader(callInput(ws)), sock, env); out != agyPolicyAllowOutput {
			t.Fatalf("real T3 profile got %q, want %q", out, agyPolicyAllowOutput)
		}
	})
}
