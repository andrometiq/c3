package broker

import (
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

func lastEdit(t *testing.T, fc *permFakeChannel) c3types.EditArgs {
	t.Helper()
	edits := fc.editCallsSnapshot()
	if len(edits) == 0 {
		t.Fatal("no card was edited")
	}
	return edits[len(edits)-1]
}

func TestWaitingPrompts_OutliveTheTimeLimitsAndTheCap(t *testing.T) {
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

	perms := newPermRegistry()
	asks := newAskRegistry()
	for i := range maxPendingPerms {
		perms.register(&pendingPerm{requestID: formatInt64(int64(i)), waits: i != 7})
		asks.register(&pendingAsk{askID: formatInt64(int64(i)), waits: i != 7})
	}
	if evicted, ok := perms.register(&pendingPerm{requestID: "one more", waits: true}); !ok || evicted == nil || evicted.requestID != "7" {
		t.Errorf("a full registry evicted %+v (ok=%v), want the only prompt that does not wait", evicted, ok)
	}
	if evicted, ok := asks.register(&pendingAsk{askID: "one more", waits: true}); !ok || evicted == nil || evicted.askID != "7" {
		t.Errorf("a full registry evicted %+v (ok=%v), want the only ask that does not wait", evicted, ok)
	}
	if _, ok := perms.register(&pendingPerm{requestID: "too many"}); ok {
		t.Error("a registry full of waiting prompts grew")
	}
	if _, ok := asks.register(&pendingAsk{askID: "too many"}); ok {
		t.Error("a registry full of waiting asks grew")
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
		if !strings.Contains(edit.Text, "comes back as a new card") || strings.Contains(edit.Text, "laptop") {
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
	key := RouteKey{Channel: "telegram", ChatID: guestTestGroup}
	stub, _ := bindingSession(t, b, key, "t3", os.Getpid(), "/work")
	stub.Thread = "one"
	postWaitingPerm(t, b, stub)
	sent := ch.sendRepliesSnapshot()
	if card := sent[len(sent)-1]; card.ChatID != guestTestOwner || !strings.Contains(card.Text, "guest group") {
		t.Fatalf("the approval of a guest chat went to %d: %q", card.ChatID, card.Text)
	}
	b.sweepExpiredPerms()
	if !b.Perms.has("req") {
		t.Fatal("the card in the owner's chat was closed though its session still holds the guest chat")
	}
}
