package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mcptools"
	"github.com/Andrometiq/c3/internal/t3"
)

func TestAgyT3ToolsParityWithAgentTools(t *testing.T) {
	defined := map[string]bool{}
	for _, tool := range agentTools(nil) {
		defined[tool.Name] = true
	}
	for _, name := range mcptools.AgyT3Tools() {
		if !defined[name] {
			t.Fatalf("mcptools.AgyT3Tools() contains %q, which is not in c3-t3-adapter agentTools", name)
		}
	}
	for _, excluded := range []string{"attach", "detach", "output"} {
		if mcptools.IsAgyT3Tool(excluded) {
			t.Fatalf("routing tool %q must not be in mcptools.AgyT3Tools()", excluded)
		}
	}
}

func TestAllowAgyPolicyLocked_EveryFailClosedGuard(t *testing.T) {
	base := func() *member {
		v := newView()
		v.put(&t3.Thread{ID: threadID, RuntimeMode: "auto"})
		v.put(&t3.Run{ID: "run:1", Ordinal: 1, Status: "running", UserMessageID: messagePrefix + "owner1"})
		v.put(&t3.Message{ID: messagePrefix + "owner1", RunID: "run:1", CreatedBy: "user"})
		return &member{
			conversation: &conversation{
				view:        v,
				threadState: &threadState{Chats: []*chatState{{Route: routeID(alpha())}}},
				isCurrent:   true,
			},
		}
	}

	if !base().allowAgyPolicyLocked() {
		t.Fatal("baseline owner Auto active turn must allow Agy policy")
	}

	cases := []struct {
		name   string
		mutate func(*member)
	}{
		{"not current stream", func(m *member) { m.isCurrent = false }},
		{"nonOwnerSending active", func(m *member) { m.nonOwnerSending = 1 }},
		{"mode approval-required", func(m *member) { m.view.thread.RuntimeMode = "approval-required" }},
		{"mode auto-accept-edits", func(m *member) { m.view.thread.RuntimeMode = "auto-accept-edits" }},
		{"mode full-access", func(m *member) { m.view.thread.RuntimeMode = "full-access" }},
		{"archived thread", func(m *member) { m.view.thread.ArchivedAt = "2026-01-01T00:00:00Z" }},
		{"deleted thread", func(m *member) { m.view.thread.DeletedAt = "2026-01-01T00:00:00Z" }},
		{"no chats", func(m *member) { m.Chats = nil }},
		{"all chats leaving", func(m *member) { m.Chats[0].isLeaving = true }},
		{"chat has guest notice", func(m *member) { m.Chats[0].Notice = "guests are in this chat" }},
		{"chat HasGuests true", func(m *member) { m.Chats[0].HasGuests = true }},
		{"unseen non-owner message", func(m *member) { m.unseen = []string{messagePrefix + pageMark + "p1"} }},
		{"in-doubt Trying non-owner", func(m *member) { m.Chats[0].Trying = &handover{ID: guestMark + "g1"} }},
		{"Past Trying non-owner", func(m *member) { m.Past = []*chatState{{Route: "board:12", Trying: &handover{ID: pageMark + "p1"}}} }},
		{"queued bound run", func(m *member) {
			m.view.put(&t3.Run{ID: "run:2", Ordinal: 2, Status: "queued", UserMessageID: messagePrefix + pageMark + "p2"})
			m.view.put(&t3.Message{ID: messagePrefix + pageMark + "p2", RunID: "run:2", CreatedBy: "user"})
		}},
		{"pending bound background subagent", func(m *member) {
			m.view.put(&t3.Run{ID: "run:2", Ordinal: 2, Status: "completed", UserMessageID: messagePrefix + pageMark + "p3"})
			m.view.put(&t3.Message{ID: messagePrefix + pageMark + "p3", RunID: "run:2", CreatedBy: "user"})
			m.view.put(&t3.TurnItem{ID: "sub:1", RunID: "run:2", Type: "subagent", Status: "running"})
		}},
		{"no active working run (idle)", func(m *member) {
			r := m.runs["run:1"]
			r.Status = "completed"
			m.runs["run:1"] = r
		}},
		{"active run is scheduled", func(m *member) {
			m.view.put(&t3.Run{ID: "run:1", Ordinal: 1, Status: "running", UserMessageID: "sched:1"})
			m.view.put(&t3.Message{ID: "sched:1", RunID: "run:1", CreatedBy: "schedule"})
		}},
		{"active run is agent-started", func(m *member) {
			m.view.put(&t3.Run{ID: "run:1", Ordinal: 1, Status: "running", UserMessageID: "agent:1"})
			m.view.put(&t3.Message{ID: "agent:1", RunID: "run:1", CreatedBy: "agent"})
		}},
		{"active run has unknown first message", func(m *member) {
			m.view.put(&t3.Run{ID: "run:1", Ordinal: 1, Status: "running", UserMessageID: "missing:1"})
		}},
		{"active run is bound to page", func(m *member) {
			m.view.put(&t3.Run{ID: "run:1", Ordinal: 1, Status: "running", UserMessageID: messagePrefix + pageMark + "p1"})
			m.view.put(&t3.Message{ID: messagePrefix + pageMark + "p1", RunID: "run:1", CreatedBy: "user"})
		}},
		{"active run is bound to guest", func(m *member) {
			m.view.put(&t3.Run{ID: "run:1", Ordinal: 1, Status: "running", UserMessageID: messagePrefix + guestMark + "g1"})
			m.view.put(&t3.Message{ID: messagePrefix + guestMark + "g1", RunID: "run:1", CreatedBy: "user"})
		}},
		{"older bound run still active below owner run (Minor 6)", func(m *member) {
			m.view.put(&t3.Run{ID: "run:0", Ordinal: 0, Status: "running", UserMessageID: messagePrefix + pageMark + "p0"})
			m.view.put(&t3.Message{ID: messagePrefix + pageMark + "p0", RunID: "run:0", CreatedBy: "user"})
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := base()
			tc.mutate(m)
			if m.allowAgyPolicyLocked() {
				t.Fatalf("guard %q failed open: allowAgyPolicyLocked returned true", tc.name)
			}
		})
	}
}

func TestT3PolicySync_ModeGuestsBoundLostAndPreDispatch(t *testing.T) {
	lastPolicy := func(chat *fakeBroker) (allow bool, count int) {
		chat.set(func() {
			count = len(chat.policyFrames)
			if count > 0 {
				allow = chat.policyFrames[count-1].AllowAgyPolicy
			}
		})
		return allow, count
	}

	startOwnerRun := func(t *testing.T, server *fakeT3, chat *fakeBroker, msgNum int64) (runID, msgID string) {
		t.Helper()
		before := len(server.texts())
		chat.push(message(msgNum, fmt.Sprintf("owner prompt %d", msgNum)))
		waitForTexts(t, server, before+1)
		msgID = server.last()["messageId"].(string)
		server.set(func() { runID = fmt.Sprint("run:", server.runs) })
		return runID, msgID
	}

	t.Run("syncs idle vs active owner run, modes, bound runs, Trying, and guest pre-dispatch", func(t *testing.T) {
		server, chat, adp := connectedChat(t)
		server.set(func() { server.providers = `{"instanceId":"agy","driver":"antigravity"}` })
		server.tell(inT3("auto", "agy"))
		waitForThread(t, adp, "Antigravity on auto", func(thread t3.Thread) bool {
			return thread.ModelSelection.InstanceID == "agy" && thread.RuntimeMode == "auto"
		})
		// Idle thread (no active owner run) stays false.
		settle()
		if allow, _ := lastPolicy(chat); allow {
			t.Fatal("idle thread without active owner run must not enable Agy policy")
		}

		// Owner message starts an active owner run -> policy turns true.
		run1, msg1 := startOwnerRun(t, server, chat, 1)
		eventually(t, "active owner Auto run enables policy", func() bool {
			allow, count := lastPolicy(chat)
			return count > 0 && allow
		})

		// Stricter mode disables policy.
		server.tell(inT3("approval-required", "agy"))
		eventually(t, "supervised mode disables policy", func() bool {
			allow, _ := lastPolicy(chat)
			return !allow
		})

		// Back to auto re-enables policy while owner run is still active.
		server.tell(inT3("auto", "agy"))
		eventually(t, "auto mode re-enables policy", func() bool {
			allow, _ := lastPolicy(chat)
			return allow
		})

		// Completing the owner run turns policy off (idle).
		server.tell(runIs(run1, 1, "completed", msg1))
		eventually(t, "completed owner run disables policy", func() bool {
			allow, _ := lastPolicy(chat)
			return !allow
		})

		// Active run bound to a board page keeps policy disabled (distinct run ID from fakeT3's auto runs).
		pageMsg := messagePrefix + pageMark + "p1"
		server.tell(
			runIs("run:page", 10, "running", pageMsg),
			`message.updated {"id":"`+pageMsg+`","runId":"run:page","createdBy":"user","text":"script"}`,
		)
		settle()
		if allow, _ := lastPolicy(chat); allow {
			t.Fatal("page-bound run must keep policy disabled")
		}
		server.tell(runIs("run:page", 10, "completed", pageMsg))

		// Start a second active owner run -> policy enabled again.
		_, _ = startOwnerRun(t, server, chat, 2)
		eventually(t, "second owner run enables policy", func() bool {
			allow, _ := lastPolicy(chat)
			return allow
		})

		// Queued continuation/delegated run whose parent is page-bound disables policy even while owner run is active.
		server.tell(
			`run.updated {"id":"run:queued","ordinal":11,"status":"queued","userMessageId":"auto:11"}`,
			`message.updated {"id":"auto:11","runId":"run:queued","createdBy":"agent","delegatedCompletion":{"parentRunId":"run:page"}}`,
		)
		eventually(t, "queued bound delegated run disables policy", func() bool {
			allow, _ := lastPolicy(chat)
			return !allow
		})
		server.tell(`run.updated {"id":"run:queued","ordinal":11,"status":"cancelled","userMessageId":"auto:11"}`)
		eventually(t, "cancelled bound queued run re-enables policy", func() bool {
			allow, _ := lastPolicy(chat)
			return allow
		})

		// In-doubt non-owner delivery (Trying with page/guest ID) fails closed even after dispatch returns.
		adp.members[threadID].locked(func() {
			adp.members[threadID].Chats[0].Trying = &handover{ID: pageMark + "in-doubt"}
		})
		adp.members[threadID].syncPolicy()
		eventually(t, "in-doubt non-owner Trying disables policy", func() bool {
			allow, _ := lastPolicy(chat)
			return !allow
		})
		adp.members[threadID].locked(func() {
			adp.members[threadID].Chats[0].Trying = nil
		})
		adp.members[threadID].syncPolicy()
		eventually(t, "cleared Trying re-enables policy", func() bool {
			allow, _ := lastPolicy(chat)
			return allow
		})

		// Guest message pushed -> OpT3Policy{false} is ACKed BEFORE message.dispatch reaches T3.
		dispatched := make(chan bool, 1)
		server.refuses(func(cmd map[string]any) error {
			if cmd["type"] == "message.dispatch" {
				allow, _ := lastPolicy(chat)
				dispatched <- allow
			}
			return nil
		})
		chat.push(fromGuest(99, "hello from guest"))
		select {
		case allowAtDispatch := <-dispatched:
			if allowAtDispatch {
				t.Fatal("AllowAgyPolicy was still true when guest message.dispatch reached T3")
			}
		case <-t.Context().Done():
			t.Fatal("timed out waiting for guest message dispatch")
		}
	})

	t.Run("non-owner dispatch waits for OpT3PolicyAck before calling T3 message.dispatch", func(t *testing.T) {
		server, chat, adp := connectedChat(t)
		withMore(t, chat, adp.members[threadID], board(12))
		_, _ = startOwnerRun(t, server, chat, 1)
		eventually(t, "active owner run enables policy", func() bool {
			allow, _ := lastPolicy(chat)
			return allow
		})

		// Hold OpT3PolicyAck on the fake broker while a board-page script message arrives.
		hold := make(chan struct{})
		chat.set(func() { chat.holdPolicyAck = hold })
		dispatched := make(chan struct{}, 1)
		server.refuses(func(cmd map[string]any) error {
			if cmd["type"] == "message.dispatch" {
				select {
				case dispatched <- struct{}{}:
				default:
				}
			}
			return nil
		})

		chat.push(ofPage(2, "page script act"))
		eventually(t, "adapter sent OpT3Policy{false}", func() bool {
			allow, _ := lastPolicy(chat)
			return !allow
		})
		// While OpT3PolicyAck is held, message.dispatch must NOT reach T3.
		select {
		case <-dispatched:
			t.Fatal("board-page message.dispatch reached T3 before OpT3PolicyAck arrived")
		case <-time.After(150 * time.Millisecond):
		}

		// Releasing the ACK allows dispatch to proceed.
		close(hold)
		select {
		case <-dispatched:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for board-page dispatch after OpT3PolicyAck")
		}
	})

	t.Run("update.Lost and Route taken (lost) both fail closed to false", func(t *testing.T) {
		server, chat, adp := connectedChat(t)
		_, _ = startOwnerRun(t, server, chat, 1)
		eventually(t, "policy initially enabled", func() bool {
			allow, count := lastPolicy(chat)
			return count > 0 && allow
		})
		m := adp.members[threadID]
		if err := m.take(t3.Update{Lost: true}); err != nil {
			t.Fatal(err)
		}
		eventually(t, "update.Lost disables policy", func() bool {
			allow, _ := lastPolicy(chat)
			return !allow
		})

		// Re-sync current stream so policy turns back on, then lose the route via "Route taken"
		// while blocking OpRecoverSessionResult so only m.lost+m.syncPolicy can emit false (I6).
		m.locked(func() { m.isCurrent = true })
		m.syncPolicy()
		eventually(t, "policy re-enabled", func() bool {
			allow, _ := lastPolicy(chat)
			return allow
		})
		blockRecover := make(chan struct{})
		t.Cleanup(func() { close(blockRecover) })
		chat.set(func() {
			chat.refuses = true
			chat.onLost = func() { <-blockRecover }
			_ = chat.conn.WriteJSON(tookAway(alpha()))
		})
		eventually(t, "Route taken disables policy before recover completes", func() bool {
			allow, _ := lastPolicy(chat)
			return !allow
		})
	})

	t.Run("watch exit without update.Lost fails closed to false (I6)", func(t *testing.T) {
		server, chat, adp := connectedChat(t)
		_, _ = startOwnerRun(t, server, chat, 1)
		eventually(t, "policy initially enabled", func() bool {
			allow, count := lastPolicy(chat)
			return count > 0 && allow
		})
		// Return directly from Follow (without emitting Update{Lost: true}) so only watch() exit runs syncPolicy().
		server.set(func() {
			server.unopened = &t3.CallError{Reason: "stream closed"}
			close(server.changed)
			server.changed = make(chan struct{})
		})
		eventually(t, "watch exit disables policy", func() bool {
			allow, _ := lastPolicy(chat)
			return !allow
		})
		_ = adp
	})

	t.Run("ACK timeout and lost connection fail closed with ErrDown without dirtying Trying (I6)", func(t *testing.T) {
		prevTimeout := policyAckTimeout
		policyAckTimeout = 100 * time.Millisecond
		t.Cleanup(func() { policyAckTimeout = prevTimeout })

		server, chat, adp := connectedChat(t)
		m := adp.members[threadID]
		_, _ = startOwnerRun(t, server, chat, 1)
		eventually(t, "policy initially enabled", func() bool {
			allow, _ := lastPolicy(chat)
			return allow
		})

		// 1. Held ACK times out -> returns t3.ErrDown and leaves Trying untouched.
		hold := make(chan struct{})
		t.Cleanup(func() { close(hold) })
		chat.set(func() { chat.holdPolicyAck = hold })
		if err := m.syncPolicyFalseAndWait(context.Background()); !errors.Is(err, t3.ErrDown) {
			t.Fatalf("syncPolicyFalseAndWait timeout err = %v, want t3.ErrDown", err)
		}
		m.locked(func() {
			if m.chat().Trying != nil {
				t.Fatalf("Trying dirtied after ACK timeout: %+v", m.chat().Trying)
			}
		})

		// 2. Connection drop while waiting for ACK -> failPolicyWaiters unblocks immediately with t3.ErrDown.
		policyAckTimeout = 5 * time.Second
		errCh := make(chan error, 1)
		go func() { errCh <- m.syncPolicyFalseAndWait(context.Background()) }()
		eventually(t, "waiter registered", func() bool {
			m.policyMu.Lock()
			defer m.policyMu.Unlock()
			return len(m.policyWaiters) > 0
		})
		chat.set(func() { _ = chat.conn.Close() })
		select {
		case err := <-errCh:
			if !errors.Is(err, t3.ErrDown) {
				t.Fatalf("syncPolicyFalseAndWait on dropped conn = %v, want t3.ErrDown", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("syncPolicyFalseAndWait hung after broker connection closed")
		}
	})

	t.Run("older broker without CapabilityT3Policy never receives OpT3Policy", func(t *testing.T) {
		server, chat := newFakeT3(), newFakeBroker(t)
		chat.accepts = []string{threadCapability, ipc.CapabilityRoutes, ipc.CapabilityT3Queued, ipc.CapabilityPermSession}
		startAdapter(t, server, t.TempDir())
		chat.push(message(1, "hello"))
		waitForTexts(t, server, 1)
		settle()
		var got []ipc.T3PolicyMsg
		chat.set(func() { got = slices.Clone(chat.policyFrames) })
		if len(got) != 0 {
			t.Fatalf("sent OpT3Policy to older broker: %+v", got)
		}
	})
}
