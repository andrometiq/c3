package broker

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/autohook"
	"github.com/Andrometiq/c3/internal/ipc"
)

func isolateAgyPresenceForTest(t *testing.T) {
	t.Helper()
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
