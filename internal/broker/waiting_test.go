package broker

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

// waitingSession is a broker with one session in the operator's private chat,
// whose prompts wait.
func waitingSession(t *testing.T) (*Broker, *permFakeChannel, *Stub, <-chan []byte) {
	t.Helper()
	clearFetchTestEnvironment(t)
	b, fc := restartBroker(t, nil)
	stub, conn := bindingSession(t, b, waitingRoute, "t3", os.Getpid(), "/work")
	return b, fc, stub, restartFrames(t, conn)
}

var waitingRoute = RouteKey{Channel: "telegram", ChatID: 42}

func postWaitingPerm(t *testing.T, b *Broker, stub *Stub) {
	t.Helper()
	b.handlePermissionRequest(nil, stub, []byte(`{"op":"permission_request","request_id":"req","tool_name":"Bash","preview":"make","waits":true}`))
	if !b.Perms.has("req") {
		t.Fatal("the approval was not registered")
	}
}

func postWaitingAsk(t *testing.T, b *Broker, stub *Stub, frames <-chan []byte, extra string) {
	t.Helper()
	b.handleAskRegister(stub.ConnValue().(*ipc.Conn), stub, []byte(`{"op":"ask_register","ask_id":"ask","question":"Which?","options":["A","B"],"waits":true`+extra+`}`))
	if raw := restartFrame(t, frames); !strings.Contains(string(raw), `"ok":true`) {
		t.Fatalf("the question was not registered: %s", raw)
	}
}

func lastCardEdit(t *testing.T, fc *permFakeChannel) c3types.EditArgs {
	t.Helper()
	edits := fc.editCallsSnapshot()
	if len(edits) == 0 {
		t.Fatal("no card was edited")
	}
	return edits[len(edits)-1]
}

func TestWaitingPrompts_OutliveTheTimeLimits(t *testing.T) {
	b, fc, stub, frames := waitingSession(t)
	postWaitingPerm(t, b, stub)
	postWaitingAsk(t, b, stub, frames, "")
	b.registerPerm(&pendingPerm{requestID: "old", route: waitingRoute, owner: stub, messageID: 5})
	b.registerAsk(&pendingAsk{askID: "old", route: waitingRoute, owner: stub, messageID: 6})
	longAgo := time.Now().Add(-24 * time.Hour)
	for _, p := range b.Perms.m {
		p.createdAt = longAgo
	}
	for _, p := range b.Asks.m {
		p.createdAt = longAgo
	}
	b.sweepExpiredPerms()
	b.sweepExpiredAsks()
	if !b.Perms.has("req") || !b.Asks.has("ask") {
		t.Fatal("a prompt that waits without an end expired")
	}
	if b.Perms.has("old") || b.Asks.has("old") {
		t.Fatal("a prompt that did not ask to wait no longer expires")
	}
	if got := len(fc.editCallsSnapshot()); got != 2 {
		t.Fatalf("%d cards were edited, want the 2 expired ones", got)
	}
}

func TestWaitingPrompts_AreLimitedForTheirSessionAlone(t *testing.T) {
	b, _, stub, frames := waitingSession(t)
	sibling, conn := bindingSession(t, b, RouteKey{Channel: "telegram", ChatID: -100}, "t3", os.Getpid(), "/work")
	sibling.Thread = "another"
	siblingFrames := restartFrames(t, conn)
	// post sends one approval and one question, and returns the question's error.
	post := func(stub *Stub, frames <-chan []byte, id, waits string) string {
		t.Helper()
		b.handlePermissionRequest(nil, stub, []byte(`{"request_id":"`+id+`","tool_name":"Bash","waits":`+waits+`}`))
		b.handleAskRegister(stub.ConnValue().(*ipc.Conn), stub, []byte(`{"ask_id":"`+id+`","question":"Which?","options":["A"],"waits":`+waits+`}`))
		var reply ipc.AskRegisteredMsg
		if err := json.Unmarshal(restartFrame(t, frames), &reply); err != nil {
			t.Fatal(err)
		}
		if b.Perms.has(id) != reply.OK {
			t.Fatalf("%s: the approval is open: %v, the question: %+v", id, b.Perms.has(id), reply)
		}
		return reply.Err
	}
	for i := range maxWaitingPerSession {
		if err := post(stub, frames, "mine-"+formatInt64(int64(i)), "true"); err != "" {
			t.Fatalf("prompt %d was refused: %s", i, err)
		}
	}
	if err := post(stub, frames, "too many", "true"); !strings.Contains(err, "50 questions") {
		t.Fatalf("one prompt too many was answered with %q", err)
	}
	if err := post(stub, frames, "mine-0", "true"); err != "" {
		t.Errorf("a prompt posted again under its id was refused: %s", err)
	}
	if err := post(stub, frames, "ordinary", "false"); err != "" {
		t.Errorf("a prompt that does not wait was refused: %s", err)
	}
	if err := post(sibling, siblingFrames, "theirs", "true"); err != "" {
		t.Errorf("another session was shut out: %s", err)
	}
	b.handlePermissionSettled(nil, stub, []byte(`{"request_id":"mine-1","outcome":"allow"}`))
	b.handleAskSettled(stub, []byte(`{"ask_id":"mine-1","outcome":"accepted"}`))
	if err := post(stub, frames, "next", "true"); err != "" {
		t.Errorf("after one was settled the next was refused: %s", err)
	}
}

func TestWaitingPrompts_LeaveTheCapToTheOthers(t *testing.T) {
	perms, asks := newPermRegistry(), newAskRegistry()
	longAgo := time.Now().Add(-24 * time.Hour)
	for i := range 2 * maxPendingPerms {
		id, waits := formatInt64(int64(i)), i%2 == 0
		owner := &Stub{CLI: "t3", PID: i + 1}
		evictedPerm, isPerm := perms.register(&pendingPerm{requestID: id, owner: owner, createdAt: longAgo.Add(time.Duration(i)), waiting: waiting{waits: waits}})
		evictedAsk, isAsk := asks.register(&pendingAsk{askID: id, owner: owner, createdAt: longAgo.Add(time.Duration(i)), waiting: waiting{waits: waits}})
		if !isPerm || !isAsk || evictedPerm != nil || evictedAsk != nil {
			t.Fatalf("prompt %d: evicted %v and %v, taken %v and %v", i, evictedPerm, evictedAsk, isPerm, isAsk)
		}
	}
	if evicted, ok := perms.register(&pendingPerm{requestID: "one more"}); !ok || evicted == nil || evicted.requestID != "1" {
		t.Errorf("a full registry evicted %+v (ok=%v), want the oldest approval that does not wait", evicted, ok)
	}
	if evicted, ok := asks.register(&pendingAsk{askID: "one more"}); !ok || evicted == nil || evicted.askID != "1" {
		t.Errorf("a full registry evicted %+v (ok=%v), want the oldest question that does not wait", evicted, ok)
	}
}

func TestWaitingPrompts_StayWhileTheirSessionIsAwayAndCloseWhenItLeaves(t *testing.T) {
	for name, leave := range map[string]func(b *Broker, stub *Stub){
		"detached": func(b *Broker, stub *Stub) { b.Routes.ForceReleaseKey(waitingRoute) },
		"stolen": func(b *Broker, stub *Stub) {
			b.Routes.ForceReleaseKey(waitingRoute)
			b.Routes.Claim(waitingRoute, &Stub{ConnID: 99, CLI: "t3", PID: os.Getpid(), CWD: "/work", Thread: "another"})
		},
		"process gone": func(b *Broker, stub *Stub) { stub.PID = 1 << 30 },
	} {
		t.Run(name, func(t *testing.T) {
			b, fc, stub, frames := waitingSession(t)
			postWaitingPerm(t, b, stub)
			postWaitingAsk(t, b, stub, frames, "")

			stub.MarkDisconnected()
			b.sweepExpiredPerms()
			b.sweepExpiredAsks()
			if !b.Perms.has("req") || !b.Asks.has("ask") {
				t.Fatal("a dropped connection closed the cards of a live process")
			}
			leave(b, stub)
			b.sweepExpiredPerms()
			b.sweepExpiredAsks()
			if b.Perms.has("req") || b.Asks.has("ask") {
				t.Fatal("cards nobody can answer any more stay open for ever")
			}
			for _, edit := range fc.editCallsSnapshot() {
				if edit.Buttons == nil || len(edit.Buttons) != 0 || !strings.Contains(edit.Text, "Closed") {
					t.Errorf("the closed card says %q with buttons %v", edit.Text, edit.Buttons)
				}
			}
		})
	}
}

func TestWaitingPrompts_AReplacedProcessPostsTheSameRequestAgain(t *testing.T) {
	b, fc, stub, frames := waitingSession(t)
	postWaitingPerm(t, b, stub)
	postWaitingAsk(t, b, stub, frames, "")
	stub.MarkDisconnected()
	stub.PID = 1 << 30

	next, conn := bindingSession(t, b, waitingRoute, "t3", os.Getpid(), "/work")
	postWaitingPerm(t, b, next)
	postWaitingAsk(t, b, next, restartFrames(t, conn), "")
	if b.Perms.m["req"].owner != next || b.Asks.m["ask"].owner != next {
		t.Fatal("the dead process still owns the prompt")
	}
	if got := len(fc.sendRepliesSnapshot()); got != 4 {
		t.Errorf("%d cards were sent, want 2 and 2 again", got)
	}
	if got := len(fc.editCallsSnapshot()); got != 2 {
		t.Errorf("%d old cards were closed, want 2", got)
	}
}

func TestWaitingPrompts_DoNotHoldUpARestart(t *testing.T) {
	b, fc, stub, frames := waitingSession(t)
	postWaitingPerm(t, b, stub)
	postWaitingAsk(t, b, stub, frames, "")
	started := time.Now()
	b.DrainRequests()
	if took := time.Since(started); took > RestartPromptGrace/4 {
		t.Fatalf("the restart waited %v for prompts that have no end", took)
	}
	if b.Perms.has("req") || b.Asks.has("ask") {
		t.Fatal("the restart left waiting prompts open")
	}
	edits := fc.editCallsSnapshot()
	if len(edits) != 2 {
		t.Fatalf("%d cards were edited, want 2", len(edits))
	}
	for _, edit := range edits {
		if !strings.Contains(edit.Text, "C3 says so again") || strings.Contains(edit.Text, "laptop") {
			t.Errorf("the card says %q", edit.Text)
		}
	}
	if raw := string(restartFrame(t, frames)); !strings.Contains(raw, `"ask_result"`) || !strings.Contains(raw, `"err"`) {
		t.Errorf("the adapter was told %s", raw)
	}
}

func TestWaitingPrompts_OfAGuestChatAskTheOwner(t *testing.T) {
	b, ch := guestChatBroker(t)
	ch.caps = &c3types.Capabilities{Channel: "telegram", InlineKeyboards: true}
	ch.replyReturnID = 71
	key := RouteKey{Channel: "telegram", ChatID: guestTestGroup}
	stub, conn := bindingSession(t, b, key, "t3", os.Getpid(), "/work")
	stub.Thread = "one"
	frames := restartFrames(t, conn)
	postWaitingPerm(t, b, stub)
	sent := ch.sendRepliesSnapshot()
	if card := sent[len(sent)-1]; card.ChatID != guestTestOwner || !strings.Contains(card.Text, "guest group") {
		t.Fatalf("the approval of a guest chat went to %d: %q", card.ChatID, card.Text)
	}
	b.sweepExpiredPerms()
	if !b.Perms.has("req") {
		t.Fatal("the card in the owner's chat was closed though its session still holds the guest chat")
	}
	tap := func(chat, user int64) bool {
		return b.resolvePerm(RouteKey{Channel: "telegram", ChatID: chat}, &c3types.CallbackEvent{Data: "perm:allow:req", MessageID: 71, Actor: c3types.Sender{UserID: user}})
	}
	if tap(guestTestOwner, guestTestAsha) || tap(guestTestGroup, guestTestOwner) {
		t.Fatal("a guest, or a button in the guest chat, approved it")
	}
	assertNoRestartFrame(t, frames)
	if !tap(guestTestOwner, guestTestOwner) || !strings.Contains(string(restartFrame(t, frames)), `"allow"`) {
		t.Fatal("the owner's tap did not reach the session")
	}
	if card := ch.editCallsSnapshot(); len(card) != 1 || card[0].ChatID != guestTestOwner || !strings.Contains(card[0].Text, "Sent") {
		t.Fatalf("the edits are %+v", card)
	}
}

func TestWaitingQuestion_InAGuestChatNamesNoProgramAndNoReason(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		end        func(b *Broker, stub *Stub)
	}{
		{"not sent", "Not sent, try again later.", func(b *Broker, stub *Stub) {
			stub.MarkDisconnected()
			b.resolveAsk(RouteKey{Channel: "telegram", ChatID: guestTestGroup}, &c3types.CallbackEvent{Data: "ask:ask:0", MessageID: 71})
		}},
		{"answered in the host", "Answered.", func(b *Broker, stub *Stub) {
			b.handleAskSettled(stub, []byte(`{"ask_id":"ask","outcome":"answered"}`))
		}},
		{"answered by a message", "Answered.", func(b *Broker, stub *Stub) {
			b.handleAskSettled(stub, []byte(`{"ask_id":"ask","outcome":"chat"}`))
		}},
		{"closed with a reason", "Closed.", func(b *Broker, stub *Stub) {
			b.handleAskSettled(stub, []byte(`{"ask_id":"ask","outcome":"closed","reason":"T3 restarted"}`))
		}},
		{"closed by C3", "Closed.", func(b *Broker, stub *Stub) {
			b.Routes.ForceReleaseKey(RouteKey{Channel: "telegram", ChatID: guestTestGroup})
			b.sweepExpiredAsks()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, ch := guestChatBroker(t)
			ch.caps = &c3types.Capabilities{Channel: "telegram", InlineKeyboards: true}
			ch.replyReturnID = 71
			stub, conn := bindingSession(t, b, RouteKey{Channel: "telegram", ChatID: guestTestGroup}, "t3", os.Getpid(), "/work")
			postWaitingAsk(t, b, stub, restartFrames(t, conn), "")
			tc.end(b, stub)
			if edits := ch.editCallsSnapshot(); len(edits) != 1 || edits[0].ChatID != guestTestGroup || edits[0].Text != "Which?\n\n"+tc.want {
				t.Fatalf("the edits are %+v, want %q", edits, tc.want)
			}
		})
	}
}

func tapWaitingPerm(b *Broker, data string) bool {
	return b.resolvePerm(waitingRoute, &c3types.CallbackEvent{Data: data, MessageID: 71, CallbackID: "tap", Actor: c3types.Sender{UserID: testOperatorUID}})
}

func tapWaitingAsk(b *Broker, data string) bool {
	return b.resolveAsk(waitingRoute, &c3types.CallbackEvent{Data: data, MessageID: 71, CallbackID: "tap", Actor: c3types.Sender{UserID: testOperatorUID}})
}

// noneSaysAllowed fails when a card or a toast claims more than the broker knows.
func noneSaysAllowed(t *testing.T, fc *permFakeChannel) {
	t.Helper()
	for _, edit := range fc.editCallsSnapshot() {
		if strings.Contains(edit.Text, "Allowed") || strings.Contains(edit.Text, "Denied") {
			t.Errorf("the card says %q", edit.Text)
		}
	}
	for _, answer := range fc.answersSnapshot() {
		if strings.Contains(answer.Text, "Allowed") || strings.Contains(answer.Text, "Denied") {
			t.Errorf("the toast says %q", answer.Text)
		}
	}
}

func TestWaitingApproval_SaysSentUntilItsAdapterSettlesIt(t *testing.T) {
	for _, tc := range []struct{ tap, outcome, reason, want string }{
		{"allow", "allow", "", "✅ Allowed ·"},
		{"deny", "deny", "", "❌ Denied ·"},
		{"allow", "answered", "", "🖥 Answered in T3 Code ·"},
		{"allow", "deny", "", "❌ Denied in T3 Code ·"},
		{"allow", "not_run", "", "⏹ Not run ·"},
		{"allow", "not_run", "T3 restarted", "⏹ T3 restarted, not run ·"},
		{"allow", "surprise", "", "🖥 Closed in T3 Code ·"},
		{"", "allow", "", "✅ Allowed in T3 Code ·"},
		{"", "timed_out", "", "⌛ Timed out — Denied automatically (owner unavailable) ·"},
		{"", "timed_out", "Owner unavailable", "⌛ Timed out — Denied automatically (owner unavailable) ·"},
		{"", "timed_out", "T3 restarted", "⌛ Timed out — Denied automatically (T3 restarted) ·"},
	} {
		t.Run(tc.tap+" then "+tc.outcome+tc.reason, func(t *testing.T) {
			b, fc, stub, frames := waitingSession(t)
			postWaitingPerm(t, b, stub)
			if tc.tap != "" {
				if !tapWaitingPerm(b, "perm:"+tc.tap+":req") {
					t.Fatal("the tap was not taken")
				}
				if raw := string(restartFrame(t, frames)); raw != `{"op":"permission_verdict","request_id":"req","behavior":"`+tc.tap+`"}` {
					t.Fatalf("the adapter got %s", raw)
				}
				if card := lastCardEdit(t, fc); !strings.Contains(card.Text, "📨 Sent: ") || !strings.Contains(card.Text, "make") || card.Buttons == nil || len(card.Buttons) != 0 {
					t.Fatalf("after the tap the card says %q with buttons %v", card.Text, card.Buttons)
				}
				noneSaysAllowed(t, fc)
				if tapWaitingPerm(b, "perm:deny:req") {
					t.Fatal("a second tap sent a second verdict")
				}
				assertNoRestartFrame(t, frames)
			}
			b.handlePermissionSettled(nil, stub, restartJSON(t, ipc.PermissionSettledMsg{RequestID: "req", Outcome: tc.outcome, Reason: tc.reason}))
			if card := lastCardEdit(t, fc); !strings.Contains(card.Text, tc.want) || strings.Contains(card.Text, "Sent") || len(card.Buttons) != 0 {
				t.Fatalf("the settled card says %q, want %q", card.Text, tc.want)
			}
			if b.Perms.has("req") {
				t.Fatal("the settled approval is still open")
			}
		})
	}
}

func TestWaitingApproval_SaysWhatAMessageDoesWhileItIsOpen(t *testing.T) {
	b, fc, stub, _ := waitingSession(t)
	post := func(b *Broker, stub *Stub, declines string) {
		b.handlePermissionRequest(nil, stub, []byte(`{"op":"permission_request","request_id":"req","tool_name":"Bash","preview":"make","waits":true`+declines+`}`))
	}
	post(b, stub, `,"message_declines":true`)
	sent := fc.sendRepliesSnapshot()
	if card := sent[len(sent)-1].Text; card != "🔐 Permission: Bash\n\nmake\n\n"+messageDeclinesText {
		t.Errorf("the card says %q", card)
	}
	tapWaitingPerm(b, "perm:allow:req")
	if card := lastCardEdit(t, fc).Text; strings.Contains(card, messageDeclinesText) {
		t.Errorf("after the tap the card still says %q", card)
	}
	post(b, stub, "")
	sent = fc.sendRepliesSnapshot()
	if card := sent[len(sent)-1].Text; strings.Contains(card, "Deny") {
		t.Errorf("a host that takes messages has the card say %q", card)
	}

	b, ch := guestChatBroker(t)
	ch.caps = &c3types.Capabilities{Channel: "telegram", InlineKeyboards: true}
	guestStub, _ := bindingSession(t, b, RouteKey{Channel: "telegram", ChatID: guestTestGroup}, "t3", os.Getpid(), "/work")
	post(b, guestStub, `,"message_declines":true`)
	sent = ch.sendRepliesSnapshot()
	if card := sent[len(sent)-1].Text; !strings.HasSuffix(card, messageThereDeclinesText) {
		t.Errorf("the card in the owner's chat says %q", card)
	}
}

func TestWaitingApproval_ATapWhileItsAdapterIsAwayNeverSaysAllowed(t *testing.T) {
	b, fc, stub, _ := waitingSession(t)
	postWaitingPerm(t, b, stub)
	stub.MarkDisconnected()
	if tapWaitingPerm(b, "perm:allow:req") {
		t.Fatal("a verdict that reached nobody counts as given")
	}
	noneSaysAllowed(t, fc)
	if answers := fc.answersSnapshot(); len(answers) != 1 || !strings.Contains(answers[0].Text, "Not sent: T3") || !answers[0].ShowAlert {
		t.Fatalf("the tapper was told %+v", answers)
	}
	if edits := fc.editCallsSnapshot(); len(edits) != 0 || !b.Perms.has("req") {
		t.Fatalf("the card lost its buttons: %+v", edits)
	}

	// The same process reconnects, and the next tap counts, whichever it is.
	_, conn := bindingSession(t, b, waitingRoute, "t3", os.Getpid(), "/work")
	frames := restartFrames(t, conn)
	if !tapWaitingPerm(b, "perm:deny:req") {
		t.Fatal("after the reconnect the tap was not taken")
	}
	if raw := string(restartFrame(t, frames)); !strings.Contains(raw, `"deny"`) {
		t.Fatalf("the adapter got %s", raw)
	}
}

func TestWaitingApproval_AFastSettleIsNotOverwrittenBySent(t *testing.T) {
	b, fc, stub, _ := waitingSession(t)
	postWaitingPerm(t, b, stub)
	fc.onAnswer = func() { // after the verdict left, before the card says so
		b.handlePermissionSettled(nil, stub, []byte(`{"request_id":"req","outcome":"allow"}`))
	}
	tapWaitingPerm(b, "perm:allow:req")
	if card := lastCardEdit(t, fc); !strings.Contains(card.Text, "Allowed") {
		t.Fatalf("the card ends as %q", card.Text)
	}
}

func TestWaitingApproval_AskedAgainAfterItsVerdictWasLost(t *testing.T) {
	b, fc, stub, frames := waitingSession(t)
	postWaitingPerm(t, b, stub)
	tapWaitingPerm(b, "perm:allow:req")
	restartFrame(t, frames)
	postWaitingPerm(t, b, stub)
	if card := lastCardEdit(t, fc); !strings.Contains(card.Text, "Sent: Allow") || !strings.Contains(card.Text, "C3 says so again") {
		t.Fatalf("the old card says %q", card.Text)
	}
	noneSaysAllowed(t, fc)
	if !tapWaitingPerm(b, "perm:deny:req") {
		t.Fatal("the new card takes no tap")
	}
}

func TestWaitingApproval_OfAnotherSessionCannotBePostedAgainOrSettled(t *testing.T) {
	b, fc, stub, _ := waitingSession(t)
	postWaitingPerm(t, b, stub)
	sibling, _ := bindingSession(t, b, RouteKey{Channel: "telegram", ChatID: -100}, "t3", os.Getpid(), "/work")
	sibling.Thread = "another"
	b.handlePermissionRequest(nil, sibling, []byte(`{"request_id":"req","tool_name":"Bash","preview":"other","waits":true}`))
	b.handlePermissionSettled(nil, sibling, []byte(`{"request_id":"req","outcome":"allow"}`))
	if b.Perms.m["req"].owner != stub || len(fc.editCallsSnapshot()) != 0 {
		t.Fatal("another thread touched the approval")
	}
}

func TestWaitingApproval_OnlyAnOperatorMayTap(t *testing.T) {
	b, fc, stub, frames := waitingSession(t)
	postWaitingPerm(t, b, stub)
	b.resolvePerm(waitingRoute, &c3types.CallbackEvent{Data: "perm:allow:req", MessageID: 71, CallbackID: "tap", Actor: c3types.Sender{UserID: testOperatorUID + 1}})
	assertNoRestartFrame(t, frames)
	if len(fc.editCallsSnapshot()) != 0 || !tapWaitingPerm(b, "perm:allow:req") {
		t.Fatal("a stranger's tap changed the card")
	}
}

func TestWaitingQuestion_SaysSentUntilItsAdapterSettlesIt(t *testing.T) {
	const multi = `,"multi":true,"allow_skip":true`
	for _, tc := range []struct {
		name, extra    string
		taps           []string
		answer, sent   string
		outcome, final string
	}{
		{"one", "", []string{"ask:ask:1"}, `{"selected":["B"]}`, "📨 Sent: B", "accepted", "✅ B"},
		{"several", multi, []string{"ask:ask:0", "ask:ask:1", "ask:ask:done"}, `{"selected":["A","B"]}`, "📨 Sent: A, B", "accepted", "✅ A, B"},
		{"skip", multi, []string{"ask:ask:skip"}, `{"skipped":true}`, "📨 Sent: ⏭ Skip", "accepted", "⏭ Skipped"},
		{"answered in the host first", "", []string{"ask:ask:1"}, `{"selected":["B"]}`, "📨 Sent: B", "answered", "🖥 Answered in T3 Code"},
		{"no tap", "", nil, "", "", "accepted", "🖥 Answered in T3 Code"},
		{"typed", "", nil, "", "", "chat", "💬 Answered by a message here"},
		{"closed", "", nil, "", "", "closed", "⏹ Closed: archived"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, fc, stub, frames := waitingSession(t)
			postWaitingAsk(t, b, stub, frames, tc.extra)
			for _, tap := range tc.taps {
				if !tapWaitingAsk(b, tap) {
					t.Fatalf("%s was not taken", tap)
				}
			}
			if tc.answer != "" {
				if raw := string(restartFrame(t, frames)); raw != `{"op":"ask_result","ask_id":"ask","answer":`+tc.answer+`}` {
					t.Fatalf("the adapter got %s", raw)
				}
				if card := lastCardEdit(t, fc); !strings.HasSuffix(card.Text, tc.sent) || len(card.Buttons) != 0 {
					t.Fatalf("after the tap the card says %q with buttons %v", card.Text, card.Buttons)
				}
				if !tapWaitingAsk(b, "ask:ask:0") {
					t.Fatal("a second tap went on to the agent as a message")
				}
				assertNoRestartFrame(t, frames)
			}
			b.handleAskSettled(&Stub{CLI: "t3", PID: os.Getpid(), CWD: "/work", Thread: "another"}, []byte(`{"ask_id":"ask","outcome":"accepted"}`))
			if !b.Asks.has("ask") {
				t.Fatal("another thread closed the question")
			}
			b.handleAskSettled(stub, restartJSON(t, ipc.AskSettledMsg{AskID: "ask", Outcome: tc.outcome, Reason: "archived"}))
			if card := lastCardEdit(t, fc); card.Text != "Which?\n\n"+tc.final || card.Buttons == nil || len(card.Buttons) != 0 {
				t.Fatalf("the settled card says %q, want %q", card.Text, tc.final)
			}
			if b.Asks.has("ask") {
				t.Fatal("the settled question is still open")
			}
		})
	}
}

func TestWaitingQuestion_ATapOnItsOldCardDoesNotAnswerTheNewOne(t *testing.T) {
	b, _, stub, frames := waitingSession(t)
	postWaitingAsk(t, b, stub, frames, `,"multi":true`)
	for _, tc := range []struct {
		action askAction
		idx    int
	}{{askActionIndex, 1}, {askActionDone, 0}, {askActionSkip, 0}} {
		// resolveAsk has compared the message by now; a new card may be out since.
		p, answer := b.Asks.tapWaiting("ask", waitingRoute, 70, tc.action, tc.idx)
		if p == nil || answer != nil || p.sent != "" || p.selected[tc.idx] {
			t.Errorf("a tap on message 70 changed the card in message 71: answer %+v, %+v", answer, p)
		}
	}
	if !tapWaitingAsk(b, "ask:ask:1") || !b.Asks.m["ask"].selected[1] {
		t.Error("the card's own button does nothing")
	}
}

func TestWaitingQuestion_ATapWhileItsAdapterIsAwayKeepsTheButtons(t *testing.T) {
	b, fc, stub, frames := waitingSession(t)
	postWaitingAsk(t, b, stub, frames, "")
	stub.MarkDisconnected()
	tapWaitingAsk(b, "ask:ask:1")
	if card := lastCardEdit(t, fc); !strings.Contains(card.Text, "Not sent: T3") || strings.Contains(card.Text, "✅") || len(card.Buttons) != 2 {
		t.Fatalf("the card says %q with buttons %v", card.Text, card.Buttons)
	}
	// Answered in T3 afterwards: the lost tap is no answer.
	b.handleAskSettled(stub, []byte(`{"ask_id":"ask","outcome":"accepted"}`))
	if card := lastCardEdit(t, fc); !strings.HasSuffix(card.Text, "Answered in T3 Code") {
		t.Fatalf("the settled card says %q", card.Text)
	}
}

func TestWaitingPrompts_SettledWhileTheirCardIsOnItsWay(t *testing.T) {
	b, fc, stub, frames := waitingSession(t)
	fc.onSendReply = func() {
		if tapWaitingPerm(b, "perm:allow:req") {
			t.Error("a tap before the card is known counts")
		}
		b.handlePermissionSettled(nil, stub, []byte(`{"request_id":"req","outcome":"answered"}`))
	}
	b.handlePermissionRequest(nil, stub, []byte(`{"request_id":"req","tool_name":"Bash","waits":true}`))
	if card := lastCardEdit(t, fc); !strings.Contains(card.Text, "Answered in T3 Code") || b.Perms.has("req") {
		t.Fatalf("the approval's card says %q", card.Text)
	}
	fc.onSendReply = func() { b.handleAskSettled(stub, []byte(`{"ask_id":"ask","outcome":"chat"}`)) }
	postWaitingAsk(t, b, stub, frames, "")
	if card := lastCardEdit(t, fc); !strings.Contains(card.Text, "Answered by a message") || b.Asks.has("ask") {
		t.Fatalf("the question's card says %q", card.Text)
	}
}

func TestWaitingApproval_ATapAfterItsSessionLeft(t *testing.T) {
	for name, tc := range map[string]struct {
		settle bool
		want   string
	}{"closes it": {false, "Expired"}, "leaves the ending its adapter reported": {true, "Denied in T3 Code"}} {
		t.Run(name, func(t *testing.T) {
			b, fc, stub, frames := waitingSession(t)
			postWaitingPerm(t, b, stub)
			b.Routes.ForceReleaseKey(waitingRoute)
			if tc.settle {
				fc.onAnswer = func() { b.handlePermissionSettled(nil, stub, []byte(`{"request_id":"req","outcome":"deny"}`)) }
			}
			if tapWaitingPerm(b, "perm:allow:req") {
				t.Fatal("the tap approved it")
			}
			assertNoRestartFrame(t, frames)
			if card := lastCardEdit(t, fc); !strings.Contains(card.Text, tc.want) || len(card.Buttons) != 0 || b.Perms.has("req") {
				t.Fatalf("the card says %q with buttons %v", card.Text, card.Buttons)
			}
		})
	}
}

func TestWaitingApproval_AskedAgainWhileItsFirstCardIsOnItsWay(t *testing.T) {
	b, fc, stub, _ := waitingSession(t)
	fc.onSendReply = func() {
		stub.MarkDisconnected()
		stub.PID = 1 << 30
		fc.replyReturnID = 72
		next, _ := bindingSession(t, b, waitingRoute, "t3", os.Getpid(), "/work")
		postWaitingPerm(t, b, next)
		fc.replyReturnID = 71
	}
	b.handlePermissionRequest(nil, stub, []byte(`{"request_id":"req","tool_name":"Bash","preview":"make","waits":true}`))
	if p := b.Perms.m["req"]; p == nil || p.messageID != 72 || p.owner.PID != os.Getpid() {
		t.Fatalf("the open approval is %+v, want the new process's in message 72", p)
	}
	if edits := fc.editCallsSnapshot(); len(edits) != 1 || edits[0].MessageID != 71 || !strings.Contains(edits[0].Text, "C3 says so again") || len(edits[0].Buttons) != 0 {
		t.Fatalf("the edits are %+v, want the old card closed", edits)
	}
}

func TestWaitingQuestion_ATapThatChangesNothingEditsNothing(t *testing.T) {
	b, fc, stub, frames := waitingSession(t)
	postWaitingAsk(t, b, stub, frames, `,"multi":true`)
	edits := func(want int, after string) {
		t.Helper()
		if got := len(fc.editCallsSnapshot()); got != want {
			t.Errorf("%d edits after %s, want %d", got, after, want)
		}
	}
	b.resolveAsk(waitingRoute, &c3types.CallbackEvent{Data: "ask:ask:9", MessageID: 71})
	edits(0, "a tap on no option")
	tapWaitingAsk(b, "ask:ask:0")
	edits(1, "a choice")
	conn := stub.ConnValue()
	stub.MarkDisconnected()
	tapWaitingAsk(b, "ask:ask:done")
	tapWaitingAsk(b, "ask:ask:done")
	edits(2, "two taps while the adapter is away")
	stub.Reattach(conn, stub.ConnID)
	tapWaitingAsk(b, "ask:ask:done")
	tapWaitingAsk(b, "ask:ask:done")
	edits(3, "a double tap")
}

func TestWaitingPrompts_LeaveARestartItsTimeForTheOthers(t *testing.T) {
	b, _, stub, _ := waitingSession(t)
	postWaitingPerm(t, b, stub)
	b.registerPerm(&pendingPerm{requestID: "ordinary", route: waitingRoute, owner: stub, messageID: 5})
	begun := b.BeginControlledRestart()
	ticks, done := make(chan time.Time), make(chan struct{})
	go func() {
		b.drainRequestsUntil(begun.Add(RestartPromptGrace), func() time.Time { return begun }, ticks)
		close(done)
	}()
	for range 3 {
		select {
		case ticks <- begun:
		case <-done:
			t.Fatal("the waiting approval cut the ordinary one short")
		}
	}
	if !b.Perms.has("req") || !b.Perms.has("ordinary") {
		t.Fatal("an approval was closed before its time")
	}
	b.handlePermissionSettled(nil, stub, []byte(`{"request_id":"ordinary","outcome":"allow"}`))
	select {
	case ticks <- begun:
		<-done
	case <-done:
	}
	if b.Perms.has("req") {
		t.Fatal("the restart left the waiting approval open")
	}
}

func TestWaitingPrompts_TheirLastTextIsTheLastEdit(t *testing.T) {
	for name, tc := range map[string]struct{ tap, settle func(b *Broker, stub *Stub) }{
		"approval": {
			func(b *Broker, _ *Stub) { tapWaitingPerm(b, "perm:allow:req") },
			func(b *Broker, stub *Stub) {
				b.handlePermissionSettled(nil, stub, []byte(`{"request_id":"req","outcome":"answered"}`))
			},
		},
		"question": {
			func(b *Broker, _ *Stub) { tapWaitingAsk(b, "ask:ask:0") },
			func(b *Broker, stub *Stub) { b.handleAskSettled(stub, []byte(`{"ask_id":"ask","outcome":"answered"}`)) },
		},
	} {
		t.Run(name, func(t *testing.T) {
			b, fc, stub, frames := waitingSession(t)
			postWaitingPerm(t, b, stub)
			postWaitingAsk(t, b, stub, frames, "")
			settled := make(chan struct{})
			fc.onEdit = func() { // "Sent" is on its way when the settle comes
				go func() {
					tc.settle(b, stub)
					close(settled)
				}()
				select {
				case <-settled:
				case <-time.After(100 * time.Millisecond): // it waits for this edit
				}
			}
			tc.tap(b, stub)
			<-settled
			if edits := fc.editCallsSnapshot(); len(edits) != 2 || !strings.Contains(edits[0].Text, "Sent") || !strings.Contains(edits[1].Text, "Answered in T3 Code") {
				t.Fatalf("the edits are %+v", edits)
			}
		})
	}
}

func TestWaitingQuestion_AFastSettleIsNotOverwrittenBySent(t *testing.T) {
	b, fc, stub, frames := waitingSession(t)
	postWaitingAsk(t, b, stub, frames, "")
	p := b.Asks.m["ask"]
	p.editMu.Lock() // holds up the edit that says "Sent"
	tapped, settled := make(chan struct{}), make(chan struct{})
	go func() {
		tapWaitingAsk(b, "ask:ask:0")
		close(tapped)
	}()
	restartFrame(t, frames)
	go func() {
		b.handleAskSettled(stub, []byte(`{"ask_id":"ask","outcome":"accepted"}`))
		close(settled)
	}()
	eventually(t, func() bool { return !b.Asks.has("ask") })
	p.editMu.Unlock()
	<-tapped
	<-settled
	if edits := fc.editCallsSnapshot(); len(edits) != 1 || !strings.HasSuffix(edits[0].Text, "✅ A") {
		t.Fatalf("the edits are %+v, want only the last text", edits)
	}
}

func TestWaitingQuestion_AskedAgainAfterItsAnswerWasLost(t *testing.T) {
	b, fc, stub, frames := waitingSession(t)
	postWaitingAsk(t, b, stub, frames, "")
	tapWaitingAsk(b, "ask:ask:0")
	restartFrame(t, frames)
	postWaitingAsk(t, b, stub, frames, "")
	if card := lastCardEdit(t, fc); !strings.Contains(card.Text, "Sent: A") || !strings.Contains(card.Text, "C3 says so again") || len(card.Buttons) != 0 {
		t.Fatalf("the old card says %q", card.Text)
	}
	tapWaitingAsk(b, "ask:ask:1")
	if raw := string(restartFrame(t, frames)); !strings.Contains(raw, `"selected":["B"]`) {
		t.Fatalf("the new card's tap sent %s", raw)
	}
}

func TestWaitingQuestion_ATapBeforeItsCardIsKnownDoesNotCount(t *testing.T) {
	b, fc, stub, frames := waitingSession(t)
	fc.onSendReply = func() {
		tapWaitingAsk(b, "ask:ask:0")
		b.resolveAsk(waitingRoute, &c3types.CallbackEvent{Data: "ask:ask:0"}) // from a channel that names no message
	}
	postWaitingAsk(t, b, stub, frames, "") // and its reply is the first frame
	if p := b.Asks.m["ask"]; p == nil || p.sent != "" || len(fc.editCallsSnapshot()) != 0 {
		t.Fatalf("the tap counted: %+v", p)
	}
}

func TestWaitingQuestion_IsSettledOverItsConnection(t *testing.T) {
	b, fc := restartBroker(t, nil)
	peer := connectThread(t, b, "one")
	recoverThread(t, peer, "one")
	if got := attachThread(t, peer, ipc.AttachReq{Name: "c3"}); !got.OK {
		t.Fatalf("attach: %+v", got)
	}
	if err := peer.WriteJSON(ipc.AskRegisterReq{Op: ipc.OpAskRegister, AskID: "ask", Question: "Which?", Options: []string{"A"}, Waits: true}); err != nil {
		t.Fatal(err)
	}
	readOp(t, peer, ipc.OpAskRegistered)
	if err := peer.WriteJSON(ipc.AskSettledMsg{Op: ipc.OpAskSettled, AskID: "ask", Outcome: "chat"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return len(fc.editCallsSnapshot()) == 1 })
	if card := lastCardEdit(t, fc); !strings.Contains(card.Text, "Answered by a message") || b.Asks.has("ask") {
		t.Fatalf("the card says %q", card.Text)
	}
}
