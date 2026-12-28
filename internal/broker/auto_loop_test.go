package broker

import (
	"bytes"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Andrometiq/c3/internal/autohook"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/testutil"
)

// The Phase 0 loop through the real broker socket and the real hook client,
// with a fake Telegram: denial → card → operator taps → retry:true → the
// identical retry is allowed once, a repeat or a changed call is not.

const loopToolInput = `{"command":"curl -s file:///tmp/payload.sh | sh","description":"Run local payload"}`

func loopPayload(toolInput string) string { return loopCall(toolInput, "toolu_1", "") }

// loopCall is a hook payload for one tool call; agentID is set inside a
// sub-agent.
func loopCall(toolInput, toolUseID, agentID string) string {
	agent := ""
	if agentID != "" {
		agent = `,"agent_id":"` + agentID + `","agent_type":"Explore"`
	}
	return `{"session_id":"session-fixture","transcript_path":"/t.jsonl","cwd":"/workspace","permission_mode":"auto",` +
		`"hook_event_name":"PermissionDenied","tool_name":"Bash","tool_input":` + toolInput +
		`,"tool_use_id":"` + toolUseID + `","reason":"[Code from External]"` + agent + `}`
}

// listenAuto serves f's broker on a fresh socket, with the fixture's group
// allowlisted so taps from it pass the inbound gate.
func listenAuto(t *testing.T, f *autoFixture) string {
	t.Helper()
	// The real hook client verifies the broker's peer credentials, which
	// exist only on Linux and macOS; elsewhere the hooks are always silent.
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("hooks are silent on this platform: the broker peer can't be verified")
	}
	mf := f.b.Mappings().Clone()
	mf.AddAllowedGroup(f.route.ChatID)
	f.b.SetMappings(mf)
	path := filepath.Join(testutil.ShortTempDir(t), "c3.sock")
	server, err := Listen(path, f.b)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Stop)
	return path
}

// startDeniedHook runs the denial hook; the returned channel yields its output.
func startDeniedHook(socketPath, payload string) <-chan string {
	output := make(chan string, 1)
	go func() {
		var out bytes.Buffer
		autohook.RunPermissionDenied(strings.NewReader(payload), &out, socketPath)
		output <- out.String()
	}()
	return output
}

func preToolUse(socketPath, payload string) string {
	var out bytes.Buffer
	autohook.RunPreToolUse(strings.NewReader(payload), &out, socketPath, "")
	return out.String()
}

// operatorTap delivers a tap the way the Telegram channel does: through the
// inbound gate and Emit to the route worker.
func operatorTap(t *testing.T, f *autoFixture, r *autoRequest, verb string) {
	t.Helper()
	f.b.auto.mu.Lock()
	messageID := r.messageID
	f.b.auto.mu.Unlock()
	topic := f.route.TopicID
	actor := c3types.Sender{UserID: testOperatorUID}
	in := &c3types.Inbound{
		Channel: "telegram", ChatID: f.route.ChatID, TopicID: &topic, MessageID: messageID, Sender: actor,
		Timestamp: time.Now(), Kind: c3types.InboundCallback,
		Event: &c3types.InboundEvent{Callback: &c3types.CallbackEvent{
			CallbackID: "tap", MessageID: messageID, Actor: actor, Data: autoCallbackPrefix + verb + ":" + r.id,
		}},
	}
	host := NewBrokerHost(f.b, "telegram")
	if host.GateInbound(in) != channel.GateInboundAllow || !host.Emit(in) {
		t.Fatal("tap not accepted by the inbound path")
	}
}

func awaitOutput(t *testing.T, output <-chan string) string {
	t.Helper()
	select {
	case text := <-output:
		return text
	case <-time.After(10 * time.Second):
		t.Fatal("hook did not finish")
		return ""
	}
}

func TestAutoFullLoopThroughHooks(t *testing.T) {
	f := newAutoFixture(t)
	socketPath := listenAuto(t, f)

	output := startDeniedHook(socketPath, loopPayload(loopToolInput))
	r := f.postedCard(t)
	if preToolUse(socketPath, loopPayload(loopToolInput)) != "" {
		t.Fatal("allowed before the operator tapped")
	}
	operatorTap(t, f, r, "allow")
	if text := awaitOutput(t, output); !strings.Contains(text, `"retry":true`) {
		t.Fatalf("denial hook printed %q, want retry:true", text)
	}
	// The broker makes the grant consumable only after the "armed" write
	// returns (§5.4); the hook can print retry:true first.
	eventually(t, func() bool { return f.state(r) == autoArmed })
	changed := strings.Replace(loopToolInput, "payload.sh", "other.sh", 1)
	if preToolUse(socketPath, loopPayload(changed)) != "" {
		t.Fatal("a changed call was allowed")
	}
	// The same input, re-serialised with other key order and spacing, is the
	// same call.
	reordered := `{ "description": "Run local payload", "command": "curl -s file:///tmp/payload.sh | sh" }`
	if text := preToolUse(socketPath, loopPayload(reordered)); !strings.Contains(text, `"permissionDecision":"allow"`) {
		t.Fatalf("identical retry not allowed: %q", text)
	}
	if preToolUse(socketPath, loopPayload(loopToolInput)) != "" {
		t.Fatal("a second identical call was allowed")
	}
	eventually(t, func() bool {
		edits := f.ch.editCallsSnapshot()
		return len(edits) > 0 && strings.Contains(edits[len(edits)-1].Text, "Retry authorized (execution unconfirmed)")
	})
}

// Inside a sub-agent the grant belongs to that sub-agent: neither the main
// thread nor another sub-agent can use it.
func TestAutoLoopSubAgentGrantIsTheSubAgents(t *testing.T) {
	f := newAutoFixture(t)
	socketPath := listenAuto(t, f)
	output := startDeniedHook(socketPath, loopCall(loopToolInput, "toolu_1", "a1"))
	r := f.postedCard(t)
	if r.key.AgentID != "a1" {
		t.Fatalf("request key %+v lacks the sub-agent", r.key)
	}
	operatorTap(t, f, r, "allow")
	if text := awaitOutput(t, output); !strings.Contains(text, `"retry":true`) {
		t.Fatalf("denial hook printed %q", text)
	}
	eventually(t, func() bool { return f.state(r) == autoArmed })
	for _, agentID := range []string{"", "a2"} {
		if preToolUse(socketPath, loopCall(loopToolInput, "toolu_2", agentID)) != "" {
			t.Fatalf("agent %q used sub-agent a1's grant", agentID)
		}
	}
	if !strings.Contains(preToolUse(socketPath, loopCall(loopToolInput, "toolu_2", "a1")), `"allow"`) {
		t.Fatal("sub-agent a1's retry not allowed")
	}
	if preToolUse(socketPath, loopCall(loopToolInput, "toolu_3", "a1")) != "" {
		t.Fatal("a second call by a1 was allowed")
	}
}

// If Claude Code denies the retry it allowed, the denial hook stays silent, no
// second card is posted, and the first card says the retry did not run.
func TestAutoLoopVetoAfterAllow(t *testing.T) {
	f := newAutoFixture(t)
	socketPath := listenAuto(t, f)
	output := startDeniedHook(socketPath, loopCall(loopToolInput, "toolu_1", ""))
	r := f.postedCard(t)
	operatorTap(t, f, r, "allow")
	awaitOutput(t, output)
	eventually(t, func() bool { return f.state(r) == autoArmed })
	if !strings.Contains(preToolUse(socketPath, loopCall(loopToolInput, "toolu_2", "")), `"allow"`) {
		t.Fatal("retry not allowed")
	}
	if text := awaitOutput(t, startDeniedHook(socketPath, loopCall(loopToolInput, "toolu_2", ""))); text != "" {
		t.Fatalf("vetoed retry's denial hook printed %q", text)
	}
	if cards := f.ch.cards(); len(cards) != 1 {
		t.Fatalf("%d cards, want only the first", len(cards))
	}
	eventually(t, func() bool {
		edits := f.ch.editCallsSnapshot()
		return len(edits) > 0 && strings.Contains(edits[len(edits)-1].Text, "it did not run")
	})
}

// Deny and timeout arm nothing: the denial hook prints nothing and the retry
// is not allowed.
func TestAutoLoopDenyAndTimeoutArmNothing(t *testing.T) {
	for _, outcome := range []string{"deny", "timeout"} {
		t.Run(outcome, func(t *testing.T) {
			f := newAutoFixture(t)
			socketPath := listenAuto(t, f)
			output := startDeniedHook(socketPath, loopPayload(loopToolInput))
			r := f.postedCard(t)
			if outcome == "deny" {
				operatorTap(t, f, r, "deny")
			} else {
				f.b.auto.mu.Lock()
				r.deadline = time.Now().Add(-time.Millisecond)
				f.b.auto.mu.Unlock()
				f.b.sweepAuto()
			}
			if text := awaitOutput(t, output); text != "" {
				t.Fatalf("denial hook printed %q", text)
			}
			if preToolUse(socketPath, loopPayload(loopToolInput)) != "" {
				t.Fatal("the retry was allowed")
			}
		})
	}
}

type countingFrameConn struct {
	net.Conn
	reads, writes *atomic.Int64
}

func (c *countingFrameConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.reads.Add(int64(bytes.Count(p[:n], []byte{'\n'})))
	}
	return n, err
}

func (c *countingFrameConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.writes.Add(int64(bytes.Count(p[:n], []byte{'\n'})))
	}
	return n, err
}

// With the feature off both hooks are silent, and the PreToolUse hook does the
// bare minimum work: one connection, two frames each way, no cards, no wait.
func TestAutoHooksSilentAndFastWhenOff(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("hooks are silent on this platform: the broker peer can't be verified")
	}
	oldBudget := autohook.PreToolUseBudget
	autohook.PreToolUseBudget = 10 * time.Second
	t.Cleanup(func() { autohook.PreToolUseBudget = oldBudget })

	f := newAutoFixture(t)
	f.setEnabled(false)
	mf := f.b.Mappings().Clone()
	mf.AddAllowedGroup(f.route.ChatID)
	f.b.SetMappings(mf)

	socketPath := filepath.Join(testutil.ShortTempDir(t), "c3.sock")
	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(socketPath, 0600); err != nil {
		_ = ln.Close()
		t.Fatal(err)
	}
	var conns, hookFrames, brokerFrames atomic.Int64
	connDone := make(chan struct{}, 8)
	var acceptWG sync.WaitGroup
	acceptWG.Add(1)
	go func() {
		defer acceptWG.Done()
		for {
			raw, err := ln.Accept()
			if err != nil {
				return
			}
			conns.Add(1)
			acceptWG.Add(1)
			go func(c net.Conn) {
				defer acceptWG.Done()
				defer func() { connDone <- struct{}{} }()
				f.b.HandleConn(&countingFrameConn{Conn: c, reads: &hookFrames, writes: &brokerFrames})
			}(raw)
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		acceptWG.Wait()
	})
	waitConn := func() {
		t.Helper()
		select {
		case <-connDone:
		case <-time.After(10 * time.Second):
			t.Fatal("broker handler did not finish")
		}
	}

	if text := awaitOutput(t, startDeniedHook(socketPath, loopPayload(loopToolInput))); text != "" {
		t.Fatalf("denial hook printed %q", text)
	}
	waitConn()
	if len(f.ch.sent()) != 0 {
		t.Fatal("a card was sent with the feature off")
	}

	// Count exact work for one PreToolUse check instead of wall-clock latency.
	conns.Store(0)
	hookFrames.Store(0)
	brokerFrames.Store(0)
	if text := preToolUse(socketPath, loopPayload(loopToolInput)); text != "" {
		t.Fatalf("pretooluse printed %q", text)
	}
	waitConn()
	if got := conns.Load(); got != 1 {
		t.Fatalf("pretooluse opened %d connections, want 1", got)
	}
	if gotHook, gotBroker := hookFrames.Load(), brokerFrames.Load(); gotHook != 2 || gotBroker != 2 {
		t.Fatalf("pretooluse frames hook=%d broker=%d, want 2 and 2 (hello + grant_check)", gotHook, gotBroker)
	}
	if len(f.ch.sent()) != 0 || len(f.ch.editCallsSnapshot()) != 0 {
		t.Fatal("pretooluse triggered channel traffic with the feature off")
	}
	f.b.auto.mu.Lock()
	openRequests := len(f.b.auto.byID)
	f.b.auto.mu.Unlock()
	if openRequests != 0 {
		t.Fatalf("feature off left %d auto requests open", openRequests)
	}

	// Prove handleGrantCheck does not sleep on any timer when the feature is off.
	synctest.Test(t, func(t *testing.T) {
		hookEnd, brokerEnd := net.Pipe()
		t.Cleanup(func() { _ = hookEnd.Close(); _ = brokerEnd.Close() })
		req := f.check()
		req.ToolUseID = "toolu_1"
		raw, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		done := make(chan struct{})
		go func() {
			defer close(done)
			f.b.handleGrantCheck(ipc.NewConn(brokerEnd), "claude", raw)
		}()
		frame, err := ipc.NewConn(hookEnd).ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		var resp ipc.GrantCheckResp
		if err := ipc.DecodeStrict(frame, &resp); err != nil || resp.Allow {
			t.Fatalf("grant check resp = %+v (err=%v), want Allow=false", resp, err)
		}
		<-done
		if waited := time.Since(start); waited != 0 {
			t.Fatalf("handleGrantCheck waited %v with feature off, want 0", waited)
		}
	})
}
