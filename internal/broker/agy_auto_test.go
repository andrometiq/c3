package broker

import (
	"bytes"
	"encoding/json"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/autohook"
	"github.com/Andrometiq/c3/internal/ipc"
)

func newAgyAutoFixture(t *testing.T) *autoFixture {
	t.Helper()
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
