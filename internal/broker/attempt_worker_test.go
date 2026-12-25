package broker

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
)

func TestNegotiatedWorkerDeadlineHeldOnceAndLiveness(t *testing.T) {
	clearFetchTestEnvironment(t)
	// P6/P8: "Active attempts hold the route worker alive"; Held after termination excludes attempting rows.
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	fc := &fakeChannel{}
	b := brokerWithChannel(t, fastDebounceTelegram(), fc)
	t.Cleanup(b.Shutdown)
	b.Workers.idle = 20 * time.Millisecond
	b.HeldNotices = newFallbackTracker(time.Millisecond)
	key := MakeRouteKey("telegram", -100, nil)
	s, frames := negotiatedHolder(t, b, key, 1)
	in := inboundOn(-100, nil, 1, "deadline")
	if !b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: in}) {
		t.Fatal("submit")
	}
	f := nextDeliver(t, frames)
	b.Workers.mu.Lock()
	w := b.Workers.workers[key]
	b.Workers.mu.Unlock()
	time.Sleep(60 * time.Millisecond)
	select {
	case <-w.Done():
		t.Fatal("worker exited with active attempt")
	default:
	}
	w.updateAttempt(f.Token, func(a *attemptRecord) { a.Deadline = time.Now().Add(-time.Second) })
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && s.RenderRouteFor(key).State != "pull_only" {
		time.Sleep(time.Millisecond)
	}
	if s.RenderRouteFor(key).State != "pull_only" {
		t.Fatal("worker did not expire attempt")
	}
	select {
	case <-w.Done():
	case <-time.After(time.Second):
		t.Fatal("terminal attempt kept worker alive")
	}
	held := 0
	for deadline := time.Now().Add(5 * time.Second); held == 0 && time.Now().Before(deadline); time.Sleep(time.Millisecond) { // it has its own goroutine
		for _, reply := range fc.sendRepliesSnapshot() {
			if strings.Contains(reply.Text, "Held —") {
				held++
			}
		}
	}
	if held != 1 {
		t.Fatalf("Held notices=%d want 1", held)
	}
}
func TestNegotiatedAttemptResultDispatchedToWorker(t *testing.T) {
	clearFetchTestEnvironment(t)
	// P3: "the broker's token record names the route ... dispatched to that route worker".
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	b := brokerWithChannel(t, fastDebounceTelegram(), &fakeChannel{})
	t.Cleanup(b.Shutdown)

	key := MakeRouteKey("telegram", -100, nil)
	s, frames := negotiatedHolder(t, b, key, 1)
	b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, 1, "receipt")})
	f := nextDeliver(t, frames)
	raw, _ := json.Marshal(ipc.AttemptResultMsg{Op: ipc.OpAttemptResult, Token: f.Token, Outcome: "confirmed"})
	b.handleAttemptResult(s, raw)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		a := b.attempts.lookup(f.Token, time.Now())[0]
		if a.Outcome == "confirmed" {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("worker never retired confirmed attempt")
}
func TestNegotiatedProcessDeathReleasesImmediately(t *testing.T) {
	clearFetchTestEnvironment(t)
	// P6: "Process death ... releases every attempt immediately".
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	b := brokerWithChannel(t, fastDebounceTelegram(), &fakeChannel{})
	t.Cleanup(b.Shutdown)

	key := MakeRouteKey("telegram", -100, nil)
	s, frames := negotiatedHolder(t, b, key, 1)
	b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, 1, "death")})
	f := nextDeliver(t, frames)
	s.MarkDisconnected()
	b.releaseDelivery(s)
	a := b.attempts.lookup(f.Token, time.Now())[0]
	if a.Outcome != "released" || len(a.Retired) != 0 {
		t.Fatalf("death release: %+v", a)
	}
}
func TestNegotiatedReadbackDoesNotWaitForPushAdmission(t *testing.T) {
	clearFetchTestEnvironment(t)
	// P6: "receipt processing never waits behind a push".
	b, w, s, frames, ctx := negotiatedFixture(t)
	negotiatedAppend(t, w, 1, "first")
	w.scheduleAttempt(ctx, false)
	f := nextDeliver(t, frames)
	// Writer completion stays queued; the route can process evidence directly
	// without waiting to receive that completion or obtain the IPC write lock.
	w.handleAttemptResult(resultFor(s, f, "confirmed"))
	if b.attempts.lookup(f.Token, time.Now())[0].Outcome != "confirmed" {
		t.Fatal("receipt depended on writer completion")
	}
}

func nextWireOp(t *testing.T, peer *ipc.Conn, want ipc.Op) []byte {
	t.Helper()
	for {
		raw, err := peer.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		op, _ := ipc.PeekOp(raw)
		if op == want {
			return raw
		}
	}
}
func TestNegotiatedSocketReconnectAdoptsWithoutResend(t *testing.T) {
	clearFetchTestEnvironment(t)
	for _, transport := range []string{"channel", "inbox"} {
		t.Run(transport, func(t *testing.T) { testNegotiatedSocketReconnect(t, transport) })
	}
}
func testNegotiatedSocketReconnect(t *testing.T, transport string) {
	// P1/P6: "same living process ... uninterrupted claim ... transferring the claim generation".
	for _, changed := range []bool{false, true} {
		t.Run(map[bool]string{false: "adoption", true: "changed_offer_releases"}[changed], func(t *testing.T) {
			t.Setenv("C3_QUEUE_DIR", t.TempDir())
			b := brokerWithChannel(t, fastDebounceTelegram(), &fakeChannel{})
			t.Cleanup(b.Shutdown)

			first, closeFirst := peerPair(t, b)
			t.Cleanup(closeFirst)
			offer := channelOffer
			if transport == "inbox" {
				offer = strings.ReplaceAll(strings.ReplaceAll(channelOffer, `"channel":{"eligible":true}`, `"channel":{"eligible":false}`), `"inbox":{"eligible":false}`, `"inbox":{"eligible":true}`)
			}
			hello := ipc.HelloMsg{Build: "test", Op: ipc.OpHello, CLI: "claude", PID: os.Getpid(), CWD: "/work", Delivery: json.RawMessage(offer)}
			first.WriteJSON(hello)
			raw := nextWireOp(t, first, ipc.OpHelloAck)
			var ack ipc.HelloAckMsg
			json.Unmarshal(raw, &ack)
			first.WriteJSON(map[string]any{"op": "delivery_report", "accepted": []string{"channel", "inbox"}})
			old, _ := b.Stubs.Get(ack.ConnID)
			key := MakeRouteKey("telegram", -100, nil)
			b.Routes.Claim(key, old)
			old.AddRoute(key)
			old.MarkRouteConfirmed(key)
			b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, 1, "reconnect")})
			raw = nextWireOp(t, first, ipc.OpDeliver)
			var f ipc.DeliverMsg
			json.Unmarshal(raw, &f)
			closeFirst()
			if !changed {
				// P1/P6: a refreshed inbox fact is not a mode/milestone change.
				hello.Delivery = json.RawMessage(strings.Replace(offer, `"eligible":false`, `"eligible":false,"reason":"refreshed fact"`, 1))
			}
			if changed {
				hello.Delivery = json.RawMessage(strings.Replace(offer, `"fetch":"receipt"`, `"fetch":"consume"`, 1))
			}
			second, closeSecond := peerPair(t, b)
			t.Cleanup(closeSecond)
			second.WriteJSON(hello)
			raw = nextWireOp(t, second, ipc.OpHelloAck)
			json.Unmarshal(raw, &ack)
			second.WriteJSON(map[string]any{"op": "delivery_report", "accepted": []string{"channel", "inbox"}})
			next, _ := b.Stubs.Get(ack.ConnID)
			waitForVoiceCondition(t, "acceptance confirmed", next.negotiated)
			a := b.attempts.lookup(f.Token, time.Now())[0]
			if changed {
				if a.Outcome != "released" {
					t.Fatalf("changed offer retained attempt: %+v", a)
				}
				return
			}
			if !a.Adopted || a.Holder.ConnID != ack.ConnID || a.Token != f.Token {
				t.Fatalf("adoption: %+v", a)
			}
			second.WriteJSON(ipc.AttemptResultMsg{Op: ipc.OpAttemptResult, Token: f.Token, Outcome: "confirmed"})
			deadline := time.Now().Add(time.Second)
			for time.Now().Before(deadline) {
				if b.attempts.lookup(f.Token, time.Now())[0].Outcome == "confirmed" {
					return
				}
				time.Sleep(time.Millisecond)
			}
			t.Fatal("adopted receipt not retired")
		})
	}
}

func TestNegotiatedHeldRecountsAfterScheduling(t *testing.T) {
	clearFetchTestEnvironment(t)
	// P8: "the count is recomputed at the moment a delayed notice actually sends".
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	fc := &fakeChannel{}
	b := brokerWithChannel(t, mfWithTelegram(), fc)
	t.Cleanup(b.Shutdown)

	b.HeldNotices = newFallbackTracker(100 * time.Millisecond)
	key := MakeRouteKey("telegram", -100, nil)
	s, frames := negotiatedHolder(t, b, key, 1)
	in := inboundOn(-100, nil, 1, "visible only while queued")
	if _, err := b.Queue.AppendTracked(queueRouteKey(key), in); err != nil {
		t.Fatal(err)
	}
	s.delivery.mu.Lock()
	s.delivery.route(key).Held = 1
	s.delivery.mu.Unlock()
	b.notifyRenderRoute(s)
	b.wakeDelivery(key)
	f := nextDeliver(t, frames)
	settleNotice(t, b, key)
	if got := fc.sendRepliesSnapshot(); len(got) != 0 {
		t.Fatalf("false Held or route diagnostic during attempt: %+v", got)
	}
	raw, _ := json.Marshal(ipc.AttemptResultMsg{Op: ipc.OpAttemptResult, Token: f.Token, Outcome: "failed"})
	b.handleAttemptResult(s, raw)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		fc.mu.Lock()
		held := false
		for _, reply := range fc.replyCalls {
			held = held || strings.Contains(reply.Text, "Held —")
		}
		fc.mu.Unlock()
		if held {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("failed attempt never produced a recounted Held notice")
}

// While a message waits for its receipt, the tick leaves the queue file alone:
// what changes there behind the worker's back goes unseen. The retry on the
// next transport, the message that came meanwhile and a new holder still get
// their turn at once.
func TestTheTickReadsNoQueueAndMissesNothing(t *testing.T) {
	clearFetchTestEnvironment(t)
	b := brokerWithChannel(t, fastDebounceTelegram(), &fakeChannel{})
	t.Cleanup(b.Shutdown)
	key := MakeRouteKey("telegram", -100, nil)
	s, frames := negotiatedHolder(t, b, key, 1)
	enableInbox(s, true)
	outcome := func(f ipc.DeliverMsg) string { return b.attempts.lookup(f.Token, time.Now())[0].Outcome }

	b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, 1, "gone")})
	gone := nextDeliver(t, frames)
	time.Sleep(200 * time.Millisecond) // the writer's own pass is over
	rows, err := b.Queue.PeekTracked(queueRouteKey(key), -1)
	if err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	if _, err := b.Queue.RemoveRecordIDs(queueRouteKey(key), []string{rows[0].RecordID}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	if got := outcome(gone); got != "open" {
		t.Fatalf("the tick read the queue: attempt %s", got)
	}

	b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, 2, "second")})
	second := nextDeliver(t, frames) // the row of the first is gone, and this job looked
	b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, 3, "third")})
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		if n, _ := b.Queue.Pending(queueRouteKey(key)); n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the third message was not stored")
		}
	}
	(&RouteWorker{key: key, broker: b}).updateAttempt(second.Token, func(a *attemptRecord) { a.Deadline = time.Now() })
	retry := nextDeliver(t, frames)
	if retry.Transport == second.Transport || retry.Inbound.MessageID != 2 {
		t.Fatalf("after the time was up: %+v", retry)
	}
	raw, _ := json.Marshal(ipc.AttemptResultMsg{Op: ipc.OpAttemptResult, Token: retry.Token, Outcome: "confirmed"})
	b.handleAttemptResult(s, raw)
	third := nextDeliver(t, frames)
	if third.Inbound.MessageID != 3 {
		t.Fatalf("after the receipt: %+v", third)
	}

	b.Routes.Release(key, s.ConnID)
	_, nextFrames := negotiatedHolder(t, b, key, 2)
	b.wakeDelivery(key) // as an attach does; a tick between the two finds no holder
	if again := nextDeliver(t, nextFrames); again.Inbound.MessageID != 3 {
		t.Fatalf("the new holder got %+v", again)
	}
}

func TestFittingPrefixTriesFewTimes(t *testing.T) {
	for _, fitting := range []int{0, 1, 2, 499, 999, 1000} {
		tries := 0
		if got := fittingPrefix(1000, func(n int) bool { tries++; return n <= fitting }); got != fitting || tries > 10 {
			t.Errorf("%d fit: got %d in %d tries", fitting, got, tries)
		}
	}
}

// A long backlog goes out in parts, in order. The agent that ends between two of
// them leaves the unconfirmed part and the rest to the next one.
func TestALongBacklogArrivesInParts(t *testing.T) {
	clearFetchTestEnvironment(t)
	b := brokerWithChannel(t, fastDebounceTelegram(), &fakeChannel{})
	t.Cleanup(b.Shutdown)
	key := MakeRouteKey("telegram", -100, nil)
	for id := int64(1); id <= 120; id++ {
		negotiatedAppend(t, &RouteWorker{key: key, broker: b}, id, "waiting")
	}
	want := func(frames <-chan ipc.DeliverMsg, from, to int64) ipc.DeliverMsg {
		t.Helper()
		f := nextDeliver(t, frames)
		if len(f.Inbound.Merged) != int(to-from+1) {
			t.Fatalf("%d messages in one push, want %d to %d", len(f.Inbound.Merged), from, to)
		}
		for i, source := range f.Inbound.Merged {
			if source.MessageID != from+int64(i) {
				t.Fatalf("place %d holds message %d, want %d", i, source.MessageID, from+int64(i))
			}
		}
		return f
	}
	confirm := func(s *Stub, f ipc.DeliverMsg) {
		raw, _ := json.Marshal(ipc.AttemptResultMsg{Op: ipc.OpAttemptResult, Token: f.Token, Outcome: "confirmed"})
		b.handleAttemptResult(s, raw)
	}
	first, frames := negotiatedHolder(t, b, key, 1)
	b.wakeDelivery(key)
	confirm(first, want(frames, 1, 50))
	unconfirmed := want(frames, 51, 100)
	b.Routes.Release(key, first.ConnID)
	next, nextFrames := negotiatedHolder(t, b, key, 2)
	b.wakeDelivery(key)
	again := want(nextFrames, 51, 100)
	confirm(first, unconfirmed) // too late: the part is the next agent's now
	confirm(next, again)
	confirm(next, want(nextFrames, 101, 120))
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(time.Millisecond) {
		n, _ := b.Queue.Pending(queueRouteKey(key))
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d messages are still queued", n)
		}
	}
	select {
	case f := <-nextFrames:
		t.Fatalf("a push too many: %+v", f)
	case <-time.After(300 * time.Millisecond):
	}
}
