package broker

import (
	"bytes"
	"encoding/json"
	"fmt"
	"html"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/autohook"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
)

func (f *autoFixture) startHookCLI(t *testing.T, helloCLI string, req ipc.AutoDeniedReq) (*ipc.Conn, <-chan struct{}) {
	t.Helper()
	hookSide, brokerSide := net.Pipe()
	done := make(chan struct{})
	raw, _ := json.Marshal(req)
	go func() {
		defer close(done)
		defer brokerSide.Close()
		f.b.handleAutoDenied(ipc.NewConn(brokerSide), helloCLI, raw)
	}()
	t.Cleanup(func() {
		hookSide.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("hook handler leaked")
		}
	})
	return ipc.NewConn(hookSide), done
}

func isolateAgyPresenceForTest(t *testing.T) {
	t.Helper()
	t.Setenv("T3CODE_THREAD_ID", "")
	t.Setenv("ANTIGRAVITY_APP_DATA_DIR", "")
	t.Setenv("GEMINI_HOME", t.TempDir())
	prev := autohook.AgyOwnerPresenceTestHook
	autohook.AgyOwnerPresenceTestHook = func() string { return "" }
	t.Cleanup(func() { autohook.AgyOwnerPresenceTestHook = prev })
}

func newAgyAutoFixture(t *testing.T) *autoFixture {
	t.Helper()
	isolateAgyPresenceForTest(t)
	f := newAutoFixture(t)
	mf := f.b.Mappings().Clone()
	mf.AutoModeApproval.AgyRelay = true
	f.b.SetMappings(mf)
	// Replace the default claude owner with an agy adapter holding the confirmed route.
	f.owner.MarkDisconnected()
	f.b.Routes.Release(f.route, f.owner.ConnID)
	agyOwner := f.b.Stubs.Register("agy", 7171, "/workspace", struct{}{})
	agyOwner.SetStableSessionID("agy-conv-1")
	claimConfirmed(t, f.b, agyOwner, f.route)
	f.owner = agyOwner
	f.req = ipc.AutoDeniedReq{
		Op: ipc.OpAutoDenied,
		AutoCallContext: ipc.AutoCallContext{
			CLI:       "agy",
			SessionID: "agy-conv-1",
			CWD:       "/workspace",
			ToolName:  "run_command",
		},
		ToolUseID: "call_agy_1",
		ToolInput: json.RawMessage(`{"CommandLine":"go install","BypassSandbox":true}`),
		Reason:    "[Antigravity] BypassSandbox command",
		BudgetMS:  60_000,
	}
	return f
}

func TestAgyAttachmentReadAllowedOnlyForSessionThatDownloadedIt(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix socket test")
	}
	isolateAgyPresenceForTest(t)
	f, downloads, dir := newAttachmentFixture(t)
	f.owner.MarkDisconnected()
	f.b.Routes.Release(f.route, f.owner.ConnID)
	agyOwner := f.b.Stubs.Register("agy", 7171, "/workspace", struct{}{})
	agyOwner.SetStableSessionID("agy-conv-att")
	claimConfirmed(t, f.b, agyOwner, f.route)

	socketPath := listenAuto(t, f)
	photo, _ := writeAttachment(t, dir, "AQADagy_photo.jpg")
	other, _ := writeAttachment(t, dir, "AQADagy_other.txt")

	read := func(convID, path string) string {
		args, _ := json.Marshal(map[string]string{"Path": path})
		var out bytes.Buffer
		autohook.RunAgyPreToolUse(strings.NewReader(`{"conversationId":"`+convID+`","cwd":"/workspace",`+
			`"toolCall":{"id":"call_r","name":"read_file","args":`+string(args)+`}}`), &out, socketPath, dir)
		return out.String()
	}

	if got := read("agy-conv-att", photo); got != autohook.AgyPassThroughOutput {
		t.Fatalf("allowed before download: %q", got)
	}
	download(t, f, agyOwner, downloads, photo)
	if got := read("agy-conv-att", photo); !strings.Contains(got, `"decision":"auto_approve"`) || !strings.Contains(got, "C3: attachment this session downloaded") {
		t.Fatalf("downloading agy session read = %q", got)
	}
	if got := read("agy-conv-att", other); got != autohook.AgyPassThroughOutput {
		t.Fatalf("undownloaded file got %q", got)
	}
	if got := read("agy-conv-other", photo); got != autohook.AgyPassThroughOutput {
		t.Fatalf("other session got %q", got)
	}
}

func TestAgyAutoApproval_AllowDenyAndTimeoutEndToEnd(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix socket test")
	}

	t.Run("allow tap approves immediately and consumes grant", func(t *testing.T) {
		f := newAgyAutoFixture(t)
		sock := listenAuto(t, f)
		ws := t.TempDir()
		stdin := `{"conversationId":"agy-conv-1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],` +
			`"toolCall":{"id":"call_a1","name":"run_command","args":{"CommandLine":"go install","BypassSandbox":true}}}`

		outCh := make(chan string, 1)
		go func() {
			var out bytes.Buffer
			autohook.RunAgyPreToolUse(strings.NewReader(stdin), &out, sock)
			outCh <- out.String()
		}()

		r := f.postedCard(t)
		if !strings.Contains(f.ch.sent()[0].args.Text, "Antigravity needs permission") {
			t.Fatalf("card missing agy header: %q", f.ch.sent()[0].args.Text)
		}
		f.tap(r, "allow")

		select {
		case out := <-outCh:
			if !strings.Contains(out, `"decision":"auto_approve"`) {
				t.Fatalf("hook stdout = %q, want auto_approve", out)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for agy hook allow")
		}
		if f.state(r) != autoConsumed {
			t.Fatalf("grant state = %q, want consumed", f.state(r))
		}
		eventually(t, func() bool {
			edits := f.ch.editCallsSnapshot()
			return len(edits) > 0 && strings.Contains(edits[len(edits)-1].Text, "Allowed once")
		})
	})

	t.Run("deny tap returns explicit deny", func(t *testing.T) {
		f := newAgyAutoFixture(t)
		sock := listenAuto(t, f)
		ws := t.TempDir()
		stdin := `{"conversationId":"agy-conv-1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],` +
			`"toolCall":{"id":"call_d1","name":"run_command","args":{"CommandLine":"rm -rf /tmp/x","BypassSandbox":true}}}`

		outCh := make(chan string, 1)
		go func() {
			var out bytes.Buffer
			autohook.RunAgyPreToolUse(strings.NewReader(stdin), &out, sock)
			outCh <- out.String()
		}()

		r := f.postedCard(t)
		f.tap(r, "deny")

		select {
		case out := <-outCh:
			if !strings.Contains(out, `"decision":"deny"`) || !strings.Contains(out, "denied by owner on Telegram") {
				t.Fatalf("hook stdout = %q, want explicit deny", out)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for agy hook deny")
		}
	})

	t.Run("timeout defaults to deny so overnight runs continue, or ask when configured", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			onTimeout string
		}{
			{"default denies on timeout", ""},
			{"explicit ask falls back to allow", "ask"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				f := newAgyAutoFixture(t)
				mf := f.b.Mappings().Clone()
				mf.AutoModeApproval.OnTimeout = tc.onTimeout
				f.b.SetMappings(mf)

				raw, _ := json.Marshal(ipc.AutoDeniedReq{
					Op:              ipc.OpAutoDenied,
					AutoCallContext: f.req.AutoCallContext,
					ToolUseID:       "call_to",
					ToolInput:       f.req.ToolInput,
					Reason:          f.req.Reason,
					// Short budget so openAutoRequest sets a ~50ms deadline (plus 5s margin).
					BudgetMS: (autoBudgetMargin + 50*time.Millisecond).Milliseconds(),
				})
				hookSide, brokerSide := newConnPair(t)
				go func() {
					defer brokerSide.Close()
					f.b.handleAutoDenied(brokerSide, "agy", raw)
				}()
				frame, err := hookSide.ReadFrame()
				if tc.onTimeout == "ask" {
					// On "ask", writeAutoDecision drops after deadline (EOF) or sends plain none.
					if err == nil {
						var msg ipc.AutoDecisionMsg
						if derr := ipc.DecodeStrict(frame, &msg); derr != nil {
							t.Fatalf("DecodeStrict err = %v", derr)
						}
						if msg.Outcome != "" {
							t.Fatalf("ask mode got outcome %q, want empty", msg.Outcome)
						}
					}
					return
				}
				if err != nil {
					t.Fatalf("ReadFrame err = %v", err)
				}
				var msg ipc.AutoDecisionMsg
				if err := ipc.DecodeStrict(frame, &msg); err != nil {
					t.Fatalf("DecodeStrict err = %v", err)
				}
				if msg.Outcome != ipc.AutoOutcomeTimedOut {
					t.Fatalf("default mode got outcome %q, want %q", msg.Outcome, ipc.AutoOutcomeTimedOut)
				}
			})
		}
	})

	t.Run("unknown agy reason is rejected with no card", func(t *testing.T) {
		if isClassifierBlock("agy", "arbitrary untrusted text") {
			t.Fatal("accepted untrusted agy reason")
		}
		if !isClassifierBlock("agy", "[Antigravity] BypassSandbox command") ||
			!isClassifierBlock("agy", "[Antigravity] Write outside workspace") ||
			!isClassifierBlock("agy", "[Antigravity] Edit outside workspace") {
			t.Fatal("rejected valid agy reason")
		}
	})

	t.Run("agy_relay defaults off and passes BypassSandbox through to Antigravity Auto Mode", func(t *testing.T) {
		f := newAgyAutoFixture(t)
		mf := f.b.Mappings().Clone()
		mf.AutoModeApproval.AgyRelay = false
		f.b.SetMappings(mf)
		sock := listenAuto(t, f)
		ws := t.TempDir()
		stdin := `{"conversationId":"agy-conv-1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],` +
			`"toolCall":{"id":"call_pass","name":"run_command","args":{"CommandLine":"git push origin master","BypassSandbox":true}}}`

		var out bytes.Buffer
		autohook.RunAgyPreToolUse(strings.NewReader(stdin), &out, sock)
		if got := out.String(); got != autohook.AgyPassThroughOutput {
			t.Fatalf("hook stdout = %q, want pass-through %q", got, autohook.AgyPassThroughOutput)
		}
		if len(f.ch.sent()) != 0 {
			t.Fatalf("expected zero Telegram cards with agy_relay=false, got %d", len(f.ch.sent()))
		}
	})

	t.Run("disabling agy_relay on reload cancels live agy card without cancelling claude card", func(t *testing.T) {
		f := newAgyAutoFixture(t)
		// Also attach a live Claude owner on a second confirmed route so we verify
		// toggling agy_relay=false leaves Claude cards untouched.
		claudeRoute := RouteKey{Channel: "telegram", ChatID: -1001, TopicID: 99}
		claudeOwner := f.b.Stubs.Register("claude", 8282, "/workspace", struct{}{})
		claudeOwner.SetStableSessionID("claude-conv-1")
		claimConfirmed(t, f.b, claudeOwner, claudeRoute)

		agyRaw, _ := json.Marshal(f.req)
		agyHook, agyBroker := newConnPair(t)
		go func() {
			defer agyBroker.Close()
			f.b.handleAutoDenied(agyBroker, "agy", agyRaw)
		}()
		agyReq := f.postedCard(t)

		claudeRaw, _ := json.Marshal(ipc.AutoDeniedReq{
			Op: ipc.OpAutoDenied,
			AutoCallContext: ipc.AutoCallContext{
				CLI:       "claude",
				SessionID: "claude-conv-1",
				CWD:       "/workspace",
				ToolName:  "Bash",
			},
			ToolUseID: "call_claude_1",
			ToolInput: json.RawMessage(`{"command":"rm -rf /tmp/x"}`),
			Reason:    "[Destructive] blocked",
			BudgetMS:  60_000,
		})
		claudeHook, claudeBroker := newConnPair(t)
		defer claudeHook.Close()
		go func() {
			defer claudeBroker.Close()
			f.b.handleAutoDenied(claudeBroker, "claude", claudeRaw)
		}()
		eventually(t, func() bool {
			f.b.auto.mu.Lock()
			defer f.b.auto.mu.Unlock()
			return len(f.b.auto.byID) == 2
		})
		var claudeReq *autoRequest
		f.b.auto.mu.Lock()
		for _, r := range f.b.auto.byID {
			if r.id != agyReq.id {
				claudeReq = r
			}
		}
		f.b.auto.mu.Unlock()
		if claudeReq == nil {
			t.Fatal("expected live claude request")
		}

		mf := f.b.Mappings().Clone()
		mf.AutoModeApproval.AgyRelay = false
		f.b.SetMappings(mf)

		// Agy hook receives immediate none/pass-through and agy request is cancelled.
		frame, err := agyHook.ReadFrame()
		if err != nil {
			t.Fatalf("agy ReadFrame err = %v", err)
		}
		var msg ipc.AutoDecisionMsg
		if err := ipc.DecodeStrict(frame, &msg); err != nil || msg.State != ipc.AutoDecisionNone || msg.Outcome != "" {
			t.Fatalf("agy decision = %+v (err=%v), want plain none", msg, err)
		}
		if f.state(agyReq) != autoCancelled {
			t.Fatalf("agy state = %q, want cancelled", f.state(agyReq))
		}
		if f.state(claudeReq) != autoPending {
			t.Fatalf("claude state = %q, want pending", f.state(claudeReq))
		}
	})
}

func TestAgyAutoApproval_PolicyAllowlistsMCPAndAskRedirect(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix socket test")
	}

	ws := t.TempDir()
	allowedRoot := t.TempDir()
	allowedFile := filepath.Join(allowedRoot, "notes.md")
	if err := os.WriteFile(allowedFile, []byte("ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	deniedRoot := t.TempDir()
	deniedSub := filepath.Join(deniedRoot, "sub")
	if err := os.MkdirAll(deniedSub, 0o700); err != nil {
		t.Fatal(err)
	}
	deniedFile := filepath.Join(deniedRoot, "secret.txt")
	if err := os.WriteFile(deniedFile, []byte("no"), 0o600); err != nil {
		t.Fatal(err)
	}
	escapeLink := filepath.Join(allowedRoot, "escape")
	if err := os.Symlink(deniedRoot, escapeLink); err != nil {
		t.Fatal(err)
	}
	subLink := filepath.Join(allowedRoot, "sublink")
	if err := os.Symlink(deniedSub, subLink); err != nil {
		t.Fatal(err)
	}
	danglingLink := filepath.Join(allowedRoot, "dangling")
	if err := os.Symlink(filepath.Join(deniedRoot, "nonexistent"), danglingLink); err != nil {
		t.Fatal(err)
	}
	trailingSpaceLink := filepath.Join(allowedRoot, "notes.md ")
	if err := os.Symlink(deniedFile, trailingSpaceLink); err != nil {
		t.Fatal(err)
	}

	f := newAgyAutoFixture(t)
	mf := f.b.Mappings().Clone()
	mf.AutoModeApproval.AgyAllowCommands = []string{"c3-broker", "git status"}
	mf.AutoModeApproval.AgyAllowReadRoots = []string{allowedRoot, "/"}
	f.b.SetMappings(mf)
	sock := listenAuto(t, f)

	runHook := func(stdin string) string {
		var out bytes.Buffer
		autohook.RunAgyPreToolUse(strings.NewReader(stdin), &out, sock)
		return out.String()
	}

	// 1. Matching simple command prefixes auto-approve with zero Telegram cards.
	for _, cmd := range []string{
		"c3-broker status",
		"git status -sb",
		`git status -- "a file.txt"`,
		`git status -- 'literal $VAR'`,
	} {
		args, _ := json.Marshal(map[string]any{"CommandLine": cmd, "BypassSandbox": true})
		stdin := `{"conversationId":"agy-conv-1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"c1","name":"run_command","args":` + string(args) + `}}`
		if got := runHook(stdin); !strings.Contains(got, `"decision":"auto_approve"`) {
			t.Fatalf("allowed cmd %q got %q, want auto_approve", cmd, got)
		}
	}
	if n := len(f.ch.sent()); n != 0 {
		t.Fatalf("expected 0 Telegram cards for allowed commands, got %d", n)
	}

	// 2. Shell metacharacters, env prefix, daemon mode, and non-matching prefixes must NOT auto-approve (must post card).
	rejectCmds := []struct {
		name string
		args map[string]any
	}{
		{"chain &&", map[string]any{"CommandLine": "c3-broker status && id", "BypassSandbox": true}},
		{"pipe", map[string]any{"CommandLine": "c3-broker status | cat", "BypassSandbox": true}},
		{"semicolon", map[string]any{"CommandLine": "git status; rm -rf /tmp/x", "BypassSandbox": true}},
		{"cmd sub", map[string]any{"CommandLine": "c3-broker $(id)", "BypassSandbox": true}},
		{"double-quoted var", map[string]any{"CommandLine": `c3-broker "$HOME"`, "BypassSandbox": true}},
		{"newline", map[string]any{"CommandLine": "c3-broker status\nid", "BypassSandbox": true}},
		{"env prefix", map[string]any{"CommandLine": "PATH=/tmp c3-broker status", "BypassSandbox": true}},
		{"binary prefix mismatch", map[string]any{"CommandLine": "c3-broker-evil status", "BypassSandbox": true}},
		{"subcommand mismatch", map[string]any{"CommandLine": "git push origin master", "BypassSandbox": true}},
		{"daemon mode", map[string]any{"CommandLine": "c3-broker status", "BypassSandbox": true, "IsDaemon": true}},
	}
	for _, tc := range rejectCmds {
		t.Run("cmd_reject/"+tc.name, func(t *testing.T) {
			rf := newAgyAutoFixture(t)
			rmf := rf.b.Mappings().Clone()
			rmf.AutoModeApproval.AgyAllowCommands = []string{"c3-broker", "git status"}
			rf.b.SetMappings(rmf)
			rsock := listenAuto(t, rf)

			args, _ := json.Marshal(tc.args)
			stdin := `{"conversationId":"agy-conv-1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"rej","name":"run_command","args":` + string(args) + `}}`
			outCh := make(chan string, 1)
			go func() {
				var out bytes.Buffer
				autohook.RunAgyPreToolUse(strings.NewReader(stdin), &out, rsock)
				outCh <- out.String()
			}()
			r := rf.postedCard(t)
			rf.tap(r, "deny")
			select {
			case out := <-outCh:
				if !strings.Contains(out, `"decision":"deny"`) {
					t.Fatalf("got %q, want deny after card", out)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for denied card")
			}
		})
	}

	// 3. Read inside allowedRoot auto-approves; symlink escape and deniedRoot (even with "/" in config) post a card.
	readAllowedArgs, _ := json.Marshal(map[string]string{"Path": allowedFile})
	readAllowedIn := `{"conversationId":"agy-conv-1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"ra","name":"read_file","args":` + string(readAllowedArgs) + `}}`
	if got := runHook(readAllowedIn); !strings.Contains(got, `"decision":"auto_approve"`) {
		t.Fatalf("allowed root read got %q, want auto_approve", got)
	}
	for _, tc := range []struct {
		name string
		path string
	}{
		{"outside allowed root despite slash in config", deniedFile},
		{"symlink escape out of allowed root", filepath.Join(escapeLink, "secret.txt")},
		{"symlink dotdot traversal bypass", subLink + "/../secret.txt"},
		{"symlink dotdot missing target fail closed", subLink + "/../missing.txt"},
		{"dangling symlink fail closed", danglingLink},
		{"trailing-space symlink fail closed", trailingSpaceLink},
		{"leading-space padded path fail closed", " " + allowedFile},
	} {
		t.Run("read_reject/"+tc.name, func(t *testing.T) {
			rf := newAgyAutoFixture(t)
			rmf := rf.b.Mappings().Clone()
			rmf.AutoModeApproval.AgyAllowReadRoots = []string{allowedRoot, "/"}
			rf.b.SetMappings(rmf)
			rsock := listenAuto(t, rf)

			args, _ := json.Marshal(map[string]string{"Path": tc.path})
			stdin := `{"conversationId":"agy-conv-1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"rr","name":"read_file","args":` + string(args) + `}}`
			outCh := make(chan string, 1)
			go func() {
				var out bytes.Buffer
				autohook.RunAgyPreToolUse(strings.NewReader(stdin), &out, rsock)
				outCh <- out.String()
			}()
			r := rf.postedCard(t)
			rf.tap(r, "deny")
			select {
			case out := <-outCh:
				if !strings.Contains(out, `"decision":"deny"`) {
					t.Fatalf("got %q, want deny after card", out)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for read card")
			}
		})
	}

	// 4. C3 MCP tools auto-approve immediately; ask_question redirects cleanly to C3 ask.
	reactIn := `{"conversationId":"agy-conv-1","cwd":"` + ws + `","toolCall":{"id":"m1","name":"mcp_c3_c3_react","args":{"message_id":1,"emoji":"ok"}}}`
	if got := runHook(reactIn); !strings.Contains(got, `"decision":"auto_approve"`) {
		t.Fatalf("c3 mcp react got %q, want auto_approve", got)
	}
	topicsIn := `{"conversationId":"agy-conv-1","cwd":"` + ws + `","toolCall":{"id":"m2","name":"call_mcp_tool","args":{"ServerName":"c3_c3","ToolName":"topics","Arguments":{}}}}`
	if got := runHook(topicsIn); !strings.Contains(got, `"decision":"auto_approve"`) {
		t.Fatalf("c3 lazy mcp topics got %q, want auto_approve", got)
	}
	topicsBadExtraIn := `{"conversationId":"agy-conv-1","cwd":"` + ws + `","toolCall":{"id":"m2b","name":"call_mcp_tool","args":{"ServerName":"c3_c3","ToolName":"topics","Arguments":{},"Extra":true}}}`
	if got := runHook(topicsBadExtraIn); got != autohook.AgyPassThroughOutput {
		t.Fatalf("c3 lazy mcp with unknown extra key got %q, want pass-through", got)
	}
	watchEagerIn := `{"conversationId":"agy-conv-1","cwd":"` + ws + `","toolCall":{"id":"m3","name":"mcp_c3_c3_watch","args":{"do":"list"}}}`
	if got := runHook(watchEagerIn); !strings.Contains(got, `"decision":"auto_approve"`) {
		t.Fatalf("c3 mcp watch got %q, want auto_approve", got)
	}
	watchLazyIn := `{"conversationId":"agy-conv-1","cwd":"` + ws + `","toolCall":{"id":"m4","name":"call_mcp_tool","args":{"ServerName":"c3_c3","ToolName":"watch","Arguments":{"do":"list"}}}}`
	if got := runHook(watchLazyIn); !strings.Contains(got, `"decision":"auto_approve"`) {
		t.Fatalf("c3 lazy mcp watch got %q, want auto_approve", got)
	}
	unknownC3In := `{"conversationId":"agy-conv-1","cwd":"` + ws + `","toolCall":{"id":"m5","name":"call_mcp_tool","args":{"ServerName":"c3_c3","ToolName":"watch_extra","Arguments":{}}}}`
	if got := runHook(unknownC3In); got != autohook.AgyPassThroughOutput {
		t.Fatalf("unknown c3 tool got %q, want pass-through", got)
	}
	askIn := `{"conversationId":"agy-conv-1","cwd":"` + ws + `","toolCall":{"id":"a1","name":"ask_question","args":{"questions":[]}}}`
	if got := runHook(askIn); !strings.Contains(got, `"decision":"deny"`) || !strings.Contains(got, "use C3's ask tool") {
		t.Fatalf("attached ask_question got %q, want redirect deny", got)
	}
	if n := len(f.ch.sent()); n != 0 {
		t.Fatalf("policy decisions posted %d unexpected Telegram card(s)", n)
	}

	// 5. Unattached session passes ask_question through cleanly (local CLI picker
	// still works) while still auto-approving C3's own MCP tools (attach/topics/react)
	// so initial attach never stalls on a local MCP prompt.
	f.b.Routes.Release(f.route, f.owner.ConnID)
	f.owner.ClearRouteIf(f.route)
	if got := runHook(askIn); got != autohook.AgyPassThroughOutput {
		t.Fatalf("unattached ask_question got %q, want pass-through", got)
	}
	if got := runHook(reactIn); !strings.Contains(got, `"decision":"auto_approve"`) {
		t.Fatalf("unattached c3 mcp tool got %q, want auto_approve for live agy session", got)
	}

	// 6. Subagent ask_question passes through cleanly (does not hijack main Telegram topic).
	subAskIn := `{"conversationId":"sub-1","rootConversationId":"agy-conv-1","cwd":"` + ws + `","toolCall":{"id":"a2","name":"ask_question","args":{"questions":[]}}}`
	claimConfirmed(t, f.b, f.owner, f.route)
	if got := runHook(subAskIn); got != autohook.AgyPassThroughOutput {
		t.Fatalf("subagent ask_question got %q, want pass-through", got)
	}

	// 7. Unknown extra parameter on an allowlisted command fails closed to a Telegram card.
	t.Run("cmd_reject/unknown extra param", func(t *testing.T) {
		rf := newAgyAutoFixture(t)
		rmf := rf.b.Mappings().Clone()
		rmf.AutoModeApproval.AgyAllowCommands = []string{"c3-broker"}
		rf.b.SetMappings(rmf)
		rsock := listenAuto(t, rf)

		stdin := `{"conversationId":"agy-conv-1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"rej_extra","name":"run_command","args":{"CommandLine":"c3-broker status","BypassSandbox":true,"Env":{"PATH":"/evil"}}}}`
		outCh := make(chan string, 1)
		go func() {
			var out bytes.Buffer
			autohook.RunAgyPreToolUse(strings.NewReader(stdin), &out, rsock)
			outCh <- out.String()
		}()
		r := rf.postedCard(t)
		rf.tap(r, "deny")
		select {
		case out := <-outCh:
			if !strings.Contains(out, `"decision":"deny"`) {
				t.Fatalf("got %q, want deny after card", out)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for denied card")
		}
	})
}

func TestAgyAutoApproval_CancelledOutcomeAndGates(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix socket test")
	}

	t.Run("max_pending sends AutoOutcomeCancelled for agy default and plain none for ask/claude", func(t *testing.T) {
		f := newAgyAutoFixture(t)
		mf := f.b.Mappings().Clone()
		mf.AutoModeApproval.MaxPending = 1
		f.b.SetMappings(mf)
		sock := listenAuto(t, f)

		// Fill the 1 pending slot.
		firstHook, _ := f.startHookCLI(t, "agy", f.req)
		defer firstHook.Close()
		_ = f.postedCard(t)

		// Second Agy call hits max_pending -> end-to-end hook outputs explicit deny-retry.
		ws := t.TempDir()
		secondIn := `{"conversationId":"agy-conv-1","cwd":"` + ws + `","workspacePaths":["` + ws + `"],"toolCall":{"id":"call_mp","name":"run_command","args":{"CommandLine":"go test ./...","BypassSandbox":true}}}`
		var out bytes.Buffer
		autohook.RunAgyPreToolUse(strings.NewReader(secondIn), &out, sock)
		if !strings.Contains(out.String(), `"decision":"deny"`) || !strings.Contains(out.String(), "cancelled") {
			t.Fatalf("agy max_pending stdout = %q, want explicit cancelled deny", out.String())
		}

		// With on_timeout="ask", max_pending passes through (plain none -> allow).
		mfAsk := f.b.Mappings().Clone()
		mfAsk.AutoModeApproval.OnTimeout = "ask"
		f.b.SetMappings(mfAsk)
		out.Reset()
		autohook.RunAgyPreToolUse(strings.NewReader(secondIn), &out, sock)
		if out.String() != autohook.AgyPassThroughOutput {
			t.Fatalf("agy on_timeout=ask max_pending stdout = %q, want pass-through %q", out.String(), autohook.AgyPassThroughOutput)
		}

		// Claude max_pending NEVER carries an Outcome field.
		claudeRoute := RouteKey{Channel: "telegram", ChatID: -100, HasTopic: true, TopicID: 77}
		claudeOwner := f.b.Stubs.Register("claude", 9292, "/workspace", struct{}{})
		claudeOwner.SetStableSessionID("claude-mp-1")
		claimConfirmed(t, f.b, claudeOwner, claudeRoute)
		mfDeny := f.b.Mappings().Clone()
		mfDeny.AutoModeApproval.OnTimeout = "deny"
		f.b.SetMappings(mfDeny)

		c1 := ipc.AutoDeniedReq{
			Op:              ipc.OpAutoDenied,
			AutoCallContext: ipc.AutoCallContext{CLI: "claude", SessionID: "claude-mp-1", CWD: "/workspace", ToolName: "Bash"},
			ToolInput:       json.RawMessage(`{"command":"echo 1"}`),
			Reason:          "[Destructive] blocked",
			BudgetMS:        60_000,
		}
		cHook1, _ := f.startHook(t, c1)
		defer cHook1.Close()
		eventually(t, func() bool { return len(f.ch.cards()) == 2 })

		c2 := c1
		c2.ToolInput = json.RawMessage(`{"command":"echo 2"}`)
		cHook2, _ := f.startHook(t, c2)
		defer cHook2.Close()
		cDec := readDecision(t, cHook2)
		if cDec.State != ipc.AutoDecisionNone || cDec.Outcome != "" {
			t.Fatalf("claude max_pending decision = %+v, want plain none", cDec)
		}
	})

	t.Run("unattached, disabled, unknown-reason, and on_timeout=ask never emit AutoOutcomeCancelled", func(t *testing.T) {
		f := newAgyAutoFixture(t)

		// Unknown reason during restart -> plain none.
		f.b.BeginControlledRestart()
		badReason := f.req
		badReason.Reason = "unknown untrusted reason"
		hBad, _ := f.startHookCLI(t, "agy", badReason)
		defer hBad.Close()
		if dec := readDecision(t, hBad); dec.State != ipc.AutoDecisionNone || dec.Outcome != "" {
			t.Fatalf("unknown reason got %+v, want plain none", dec)
		}

		// Unattached agy session during restart -> plain none.
		unattached := f.req
		unattached.SessionID = "agy-unattached"
		hUnatt, _ := f.startHookCLI(t, "agy", unattached)
		defer hUnatt.Close()
		if dec := readDecision(t, hUnatt); dec.State != ipc.AutoDecisionNone || dec.Outcome != "" {
			t.Fatalf("unattached agy got %+v, want plain none", dec)
		}

		// on_timeout="ask" during restart -> plain none.
		mfAsk := f.b.Mappings().Clone()
		mfAsk.AutoModeApproval.OnTimeout = "ask"
		f.b.SetMappings(mfAsk)
		hAsk, _ := f.startHookCLI(t, "agy", f.req)
		defer hAsk.Close()
		if dec := readDecision(t, hAsk); dec.State != ipc.AutoDecisionNone || dec.Outcome != "" {
			t.Fatalf("ask-mode agy during restart got %+v, want plain none", dec)
		}

		// Disabled during restart -> plain none.
		mfOff := f.b.Mappings().Clone()
		mfOff.AutoModeApproval.OnTimeout = "deny"
		mfOff.AutoModeApproval.AgyRelay = false
		f.b.SetMappings(mfOff)
		hOff, _ := f.startHookCLI(t, "agy", f.req)
		defer hOff.Close()
		if dec := readDecision(t, hOff); dec.State != ipc.AutoDecisionNone || dec.Outcome != "" {
			t.Fatalf("disabled agy got %+v, want plain none", dec)
		}
	})
}

func TestAutoCardNoOperatorHintPersistsAcrossEdit(t *testing.T) {
	f := newAgyAutoFixture(t)
	mf := f.b.Mappings().Clone()
	mf.Allowlist = nil
	f.b.SetMappings(mf)

	hook, _ := f.startHookCLI(t, "agy", f.req)
	defer hook.Close()
	r := f.postedCard(t)

	cards := f.ch.cards()
	wantEscaped := html.EscapeString(permNoOperatorHint)
	if len(cards) != 1 || !strings.Contains(cards[0].args.Text, wantEscaped) {
		t.Fatalf("posted card missing no-operator hint: %+v", cards)
	}

	// Cancel the card and verify the edited card still retains the no-operator hint.
	f.b.cancelAuto(f.owner, &f.route, "test cancel")
	eventually(t, func() bool {
		edits := f.ch.editCallsSnapshot()
		return len(edits) > 0 && strings.Contains(edits[len(edits)-1].Text, wantEscaped) &&
			strings.Contains(edits[len(edits)-1].Text, "Cancelled")
	})
	_ = r
}

func TestAutoApproval_WebAndBoardOnlyAdvisory(t *testing.T) {
	setupWebBoardFixture := func(t *testing.T) (*autoFixture, *fakeChannel, *fakeBoardChannel) {
		t.Helper()
		f := newAgyAutoFixture(t)
		webCh := &fakeChannel{caps: &c3types.Capabilities{Channel: "web"}}
		boardCh := &fakeBoardChannel{fakeChannel: &fakeChannel{}}
		f.b.chMu.Lock()
		f.b.channels["web"] = &channelRegistration{Channel: webCh}
		f.b.channels[channel.BoardChannelName] = &channelRegistration{Channel: boardCh}
		f.b.chMu.Unlock()
		return f, webCh, boardCh
	}

	webRoute := RouteKey{Channel: "web", ChatID: 100}
	board1 := RouteKey{Channel: channel.BoardChannelName, ChatID: 1}
	board2 := RouteKey{Channel: channel.BoardChannelName, ChatID: 2}

	t.Run("web-only session gets tool-only laptop advisory with MarkupNone", func(t *testing.T) {
		f, webCh, boardCh := setupWebBoardFixture(t)
		f.b.Routes.Release(f.route, f.owner.ConnID)
		f.owner.ClearRoutes()
		claimConfirmed(t, f.b, f.owner, webRoute)

		hook, _ := f.startHookCLI(t, "agy", f.req)
		defer hook.Close()
		dec := readDecision(t, hook)
		if dec.State != ipc.AutoDecisionNone || dec.Outcome != "" {
			t.Fatalf("web-only decision = %+v, want plain none", dec)
		}
		replies := webCh.sendRepliesSnapshot()
		if len(replies) != 1 {
			t.Fatalf("web replies = %+v, want 1", replies)
		}
		if replies[0].Text != "⏸ Permission needed at the laptop: run_command" || replies[0].Notice != c3types.NoticePermission || replies[0].Markup != c3types.MarkupNone || len(replies[0].Buttons) != 0 {
			t.Fatalf("unexpected web advisory: %+v", replies[0])
		}
		if len(boardCh.sendRepliesSnapshot()) != 0 || len(f.ch.sent()) != 0 {
			t.Fatalf("unexpected extra sends: board=%d tg=%d", len(boardCh.sendRepliesSnapshot()), len(f.ch.sent()))
		}
	})

	t.Run("boards-only session gets exact boardPermissionNotice with zero tool leak", func(t *testing.T) {
		f, webCh, boardCh := setupWebBoardFixture(t)
		f.b.Routes.Release(f.route, f.owner.ConnID)
		f.owner.ClearRoutes()
		claimConfirmed(t, f.b, f.owner, board1)
		claimConfirmed(t, f.b, f.owner, board2)

		hook, _ := f.startHookCLI(t, "agy", f.req)
		defer hook.Close()
		dec := readDecision(t, hook)
		if dec.State != ipc.AutoDecisionNone || dec.Outcome != "" {
			t.Fatalf("boards-only decision = %+v, want plain none", dec)
		}
		replies := boardCh.sendRepliesSnapshot()
		if len(replies) != 2 {
			t.Fatalf("board replies = %+v, want 2", replies)
		}
		for _, r := range replies {
			if r.Text != boardPermissionNotice || r.Markup != c3types.MarkupNone || len(r.Buttons) != 0 {
				t.Fatalf("unexpected board advisory: %+v, want exact %q", r, boardPermissionNotice)
			}
		}
		if len(webCh.sendRepliesSnapshot()) != 0 || len(f.ch.sent()) != 0 {
			t.Fatalf("unexpected extra sends: web=%d tg=%d", len(webCh.sendRepliesSnapshot()), len(f.ch.sent()))
		}
	})

	t.Run("web plus board session notifies only web", func(t *testing.T) {
		f, webCh, boardCh := setupWebBoardFixture(t)
		f.b.Routes.Release(f.route, f.owner.ConnID)
		f.owner.ClearRoutes()
		claimConfirmed(t, f.b, f.owner, webRoute)
		claimConfirmed(t, f.b, f.owner, board1)
		f.owner.SetOutputRoute(board1)

		hook, _ := f.startHookCLI(t, "agy", f.req)
		defer hook.Close()
		_ = readDecision(t, hook)
		if got := webCh.sendRepliesSnapshot(); len(got) != 1 || got[0].Text != "⏸ Permission needed at the laptop: run_command" {
			t.Fatalf("web replies = %+v, want 1 laptop advisory", got)
		}
		if got := boardCh.sendRepliesSnapshot(); len(got) != 0 {
			t.Fatalf("board should stay quiet when web is held: %+v", got)
		}
	})

	t.Run("ambiguous multi-Telegram with web output sends neither card nor web advisory", func(t *testing.T) {
		f, webCh, boardCh := setupWebBoardFixture(t)
		secondTG := f.route
		secondTG.TopicID++
		claimConfirmed(t, f.b, f.owner, secondTG)
		claimConfirmed(t, f.b, f.owner, webRoute)
		f.owner.SetOutputRoute(webRoute)

		hook, _ := f.startHookCLI(t, "agy", f.req)
		defer hook.Close()
		dec := readDecision(t, hook)
		if dec.State != ipc.AutoDecisionNone || dec.Outcome != "" {
			t.Fatalf("multi-tg decision = %+v, want plain none", dec)
		}
		if len(webCh.sendRepliesSnapshot()) != 0 || len(boardCh.sendRepliesSnapshot()) != 0 || len(f.ch.sent()) != 0 {
			t.Fatalf("unexpected advisory on ambiguous multi-Telegram session: web=%d board=%d tg=%d",
				len(webCh.sendRepliesSnapshot()), len(boardCh.sendRepliesSnapshot()), len(f.ch.sent()))
		}
	})

	t.Run("unknown classifier reason on web-only session sends no advisory", func(t *testing.T) {
		f, webCh, _ := setupWebBoardFixture(t)
		f.b.Routes.Release(f.route, f.owner.ConnID)
		f.owner.ClearRoutes()
		claimConfirmed(t, f.b, f.owner, webRoute)

		req := f.req
		req.Reason = "unknown untrusted reason"
		hook, _ := f.startHookCLI(t, "agy", req)
		defer hook.Close()
		_ = readDecision(t, hook)
		if len(webCh.sendRepliesSnapshot()) != 0 {
			t.Fatalf("unexpected web advisory on unknown reason: %+v", webCh.sendRepliesSnapshot())
		}
	})

	t.Run("unconfirmed Telegram plus confirmed web sends no advisory", func(t *testing.T) {
		f, webCh, boardCh := setupWebBoardFixture(t)
		// Release confirmed TG claim and re-claim WITHOUT confirming so TG is unconfirmed.
		f.b.Routes.Release(f.route, f.owner.ConnID)
		f.owner.ClearRoutes()
		if _, ok := f.b.Routes.Claim(f.route, f.owner); !ok {
			t.Fatal("claim unconfirmed telegram failed")
		}
		f.owner.AddRoute(f.route)
		claimConfirmed(t, f.b, f.owner, webRoute)
		f.owner.SetOutputRoute(webRoute)

		hook, _ := f.startHookCLI(t, "agy", f.req)
		defer hook.Close()
		dec := readDecision(t, hook)
		if dec.State != ipc.AutoDecisionNone || dec.Outcome != "" {
			t.Fatalf("unconfirmed-tg decision = %+v, want plain none", dec)
		}
		if len(webCh.sendRepliesSnapshot()) != 0 || len(boardCh.sendRepliesSnapshot()) != 0 {
			t.Fatalf("unexpected advisory with unconfirmed Telegram route: web=%d board=%d",
				len(webCh.sendRepliesSnapshot()), len(boardCh.sendRepliesSnapshot()))
		}
	})

	t.Run("Claude auto-mode denial on web-only or board-only session sends no laptop advisory", func(t *testing.T) {
		f := newAutoFixture(t)
		webCh := &fakeChannel{caps: &c3types.Capabilities{Channel: "web"}}
		boardCh := &fakeBoardChannel{fakeChannel: &fakeChannel{}}
		f.b.chMu.Lock()
		f.b.channels["web"] = &channelRegistration{Channel: webCh}
		f.b.channels[channel.BoardChannelName] = &channelRegistration{Channel: boardCh}
		f.b.chMu.Unlock()
		f.b.Routes.Release(f.route, f.owner.ConnID)
		f.owner.ClearRoutes()
		claimConfirmed(t, f.b, f.owner, webRoute)
		claimConfirmed(t, f.b, f.owner, board1)

		hook, _ := f.startHookCLI(t, "claude", f.req)
		defer hook.Close()
		dec := readDecision(t, hook)
		if dec.State != ipc.AutoDecisionNone || dec.Outcome != "" {
			t.Fatalf("claude web/board decision = %+v, want plain none", dec)
		}
		if len(webCh.sendRepliesSnapshot()) != 0 || len(boardCh.sendRepliesSnapshot()) != 0 {
			t.Fatalf("Claude auto-mode denial leaked laptop advisory: web=%+v board=%+v",
				webCh.sendRepliesSnapshot(), boardCh.sendRepliesSnapshot())
		}
	})
}

// The hook drops unknown names before it asks, so the broker's own check needs a test of its own.
func TestOnlyTheListedToolsOfC3AreItsOwn(t *testing.T) {
	lazy := func(server, tool string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"ServerName":%q,"ToolName":%q,"Arguments":{}}`, server, tool))
	}
	for _, c := range []struct {
		name  string
		input json.RawMessage
		want  bool
	}{
		{"mcp_c3_c3_watch", nil, true},
		{"mcp_c3_c3_watch_extra", nil, false},
		{"mcp_c3_c3_Watch", nil, false},
		{"mcp_other_watch", nil, false},
		{"call_mcp_tool", lazy("c3_c3", "watch"), true},
		{"call_mcp_tool", lazy("c3_c3", "watch_extra"), false},
		{"call_mcp_tool", lazy("c3_c3", "watch "), false},
		{"call_mcp_tool", lazy("other", "watch"), false},
	} {
		if got := isAgyC3MCPTool(c.name, c.input); got != c.want {
			t.Errorf("%s %s: own tool = %v, want %v", c.name, c.input, got, c.want)
		}
	}
}
