package broker

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/intake"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/queue"
)

// turnFixture is a session that takes events directly and says when it is in a turn.
func turnFixture(t *testing.T) (*Broker, *RouteWorker, *Stub, <-chan ipc.DeliverMsg, context.Context) {
	t.Helper()
	b, w, s, frames, ctx := negotiatedFixture(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddAllowedUser(7) }) // a guest's tap travels alone anyway
	tellTurns(b, s)
	return b, w, s, frames, ctx
}

func tellTurns(b *Broker, s *Stub) {
	b.buildHelloAck(ipc.HelloMsg{Capabilities: []string{"event_push_renders:1", ipc.CapabilityTurns}}, s)
	b.handleDeliveryReport(s, []byte(`{"op":"delivery_report","accepted":["channel","inbox"],"accepted_capabilities":["event_push_renders:1"],"live":{"channel":{"eligible":true,"event_push_renders":true},"inbox":{"eligible":false}}}`))
}

func reportTurn(b *Broker, s *Stub, inTurn bool) {
	live := ipc.DeliveryLive{Channel: ipc.DeliveryEligibility{Eligible: true, EventPushRenders: true}}
	raw, _ := json.Marshal(ipc.DeliveryReportMsg{Op: ipc.OpDeliveryReport, Live: live, InTurn: inTurn})
	b.handleDeliveryReport(s, raw)
}

func tapInbound(key RouteKey, data string) *c3types.Inbound {
	in := callbackInbound(key)
	in.Event.Callback.Data = data
	return in
}

func noDeliver(t *testing.T, frames <-chan ipc.DeliverMsg) {
	t.Helper()
	select {
	case f := <-frames:
		t.Fatalf("delivered: %+v", f)
	case <-time.After(50 * time.Millisecond):
	}
}

func wantDeliver(t *testing.T, frames <-chan ipc.DeliverMsg, text string, afterTurn bool) ipc.DeliverMsg {
	t.Helper()
	f := nextDeliver(t, frames)
	if !strings.Contains(f.Inbound.Text, text) || len(f.Inbound.Merged) != 0 || f.AfterTurn != afterTurn {
		t.Fatalf("got %+v, want %q alone, after_turn=%v", f, text, afterTurn)
	}
	return f
}

func takeResult(ctx context.Context, w *RouteWorker, job *attemptResultJob) { // as the run loop does
	select {
	case <-w.attemptWritten: // or the writer stops
	default:
	}
	w.handleAttemptResult(job)
	w.scheduleAttempt(ctx, false)
}

func TestTapBetweenTurnsGoesAtOnce(t *testing.T) {
	b, w, s, frames, ctx := turnFixture(t)
	w.flushEvent(ctx, tapInbound(w.key, "yes"))
	takeResult(ctx, w, resultFor(s, wantDeliver(t, frames, `data="yes"`, true), "confirmed"))
	if n, _ := b.Queue.Pending(queueRouteKey(w.key)); n != 0 {
		t.Fatalf("%d rows are left", n)
	}
	noDeliver(t, frames)
}

func TestTapsWaitForTheTurnsEnd(t *testing.T) {
	b, w, s, frames, ctx := turnFixture(t)
	reportTurn(b, s, true)
	w.flushEvent(ctx, tapInbound(w.key, "first"))
	w.flushEvent(ctx, tapInbound(w.key, "second"))
	noDeliver(t, frames)

	// What the user types steers the running turn.
	negotiatedAppend(t, w, 9, "typed")
	w.scheduleAttempt(ctx, true)
	takeResult(ctx, w, resultFor(s, wantDeliver(t, frames, "typed", false), "confirmed"))
	noDeliver(t, frames)

	// Neither a fetch nor a notice shows them, but they are in the queue.
	if rows, err := w.visibleAttemptRows(-1); err != nil || len(rows) != 0 {
		t.Fatalf("a fetch would take %+v (%v)", rows, err)
	}
	if rows, err := b.queuedRows(w.key); err != nil || len(rows) != 0 {
		t.Fatalf("a notice would count %+v (%v)", rows, err)
	}
	if n, _ := b.Queue.Pending(queueRouteKey(w.key)); n != 2 {
		t.Fatalf("%d rows are stored, want 2", n)
	}

	reportTurn(b, s, false)
	negotiatedAppend(t, w, 10, "typed later")
	w.scheduleAttempt(ctx, false)
	first := wantDeliver(t, frames, `data="first"`, true)
	reportTurn(b, s, true) // the first tap began a turn
	takeResult(ctx, w, resultFor(s, first, "confirmed"))
	takeResult(ctx, w, resultFor(s, wantDeliver(t, frames, "typed later", false), "confirmed"))
	noDeliver(t, frames)
	reportTurn(b, s, false)
	w.scheduleAttempt(ctx, false)
	takeResult(ctx, w, resultFor(s, wantDeliver(t, frames, `data="second"`, true), "confirmed"))
	noDeliver(t, frames)
	if n, _ := b.Queue.Pending(queueRouteKey(w.key)); n != 0 {
		t.Fatalf("%d rows are left", n)
	}
}

// A session without live delivery only fetches, which it always does in a turn.
func TestASessionThatOnlyFetchesGetsItsTap(t *testing.T) {
	b, w, s, frames, ctx := turnFixture(t)
	b.handleDeliveryReport(s, []byte(`{"op":"delivery_report","live":{"channel":{"eligible":false},"inbox":{"eligible":false}},"in_turn":true}`))
	w.flushEvent(ctx, tapInbound(w.key, "yes"))
	noDeliver(t, frames)
	if rows, err := w.visibleAttemptRows(-1); err != nil || len(rows) != 1 {
		t.Fatalf("a fetch gives %+v (%v)", rows, err)
	}
	if rows, err := b.queuedRows(w.key); err != nil || len(rows) != 1 {
		t.Fatalf("a notice would count %+v (%v)", rows, err)
	}
}

// The next session on the topic must not take an old tap for its own.
func TestATapAfterTheSessionQuitSaysSo(t *testing.T) {
	b, w, s, frames, ctx := turnFixture(t)
	s.MarkDisconnected()
	s.PID = 1 << 30
	w.flushEvent(ctx, tapInbound(w.key, "yes"))
	noDeliver(t, frames)
	rows, err := b.Queue.PeekTracked(queueRouteKey(w.key), -1)
	if err != nil || len(rows) != 1 || !strings.HasSuffix(rows[0].Inbound.Text, tapScopeText) {
		t.Fatalf("stored are %+v (%v)", rows, err)
	}
}

// A turn can begin between the broker's push and the adapter's write.
func TestTapThatMeetsATurnGoesBack(t *testing.T) {
	b, w, s, frames, ctx := turnFixture(t)
	w.flushEvent(ctx, tapInbound(w.key, "yes"))
	refused := resultFor(s, wantDeliver(t, frames, `data="yes"`, true), "failed")
	refused.Msg.Reason = ipc.ReasonInTurn
	reportTurn(b, s, true)
	takeResult(ctx, w, refused)
	noDeliver(t, frames)
	if state := s.RenderRouteFor(w.key).State; state == "pull_only" {
		t.Fatal("the route counts as broken")
	}
	reportTurn(b, s, false)
	w.scheduleAttempt(ctx, false)
	wantDeliver(t, frames, `data="yes"`, true)
}

func TestWaitingTapOutlivesTheSessionAndTheBroker(t *testing.T) {
	b, w, s, _, ctx := turnFixture(t)
	reportTurn(b, s, true)
	w.flushEvent(ctx, tapInbound(w.key, "yes"))

	// Without its session nothing hides the tap, so that the owner hears of it.
	s.MarkDisconnected()
	if rows, err := b.queuedRows(w.key); err != nil || len(rows) != 1 {
		t.Fatalf("a notice would count %+v (%v)", rows, err)
	}

	// Another broker over the same queue; the adapter's first report says that the turn is still on.
	next := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	next.Workers.Stop()
	t.Cleanup(next.Shutdown)
	heir, frames := negotiatedHolder(t, next, w.key, 2)
	tellTurns(next, heir)
	reportTurn(next, heir, true)
	successor := &RouteWorker{key: w.key, broker: next}
	t.Cleanup(func() {
		successor.disableAttemptTimer()
		if successor.attemptWriteCancel != nil {
			successor.attemptWriteCancel()
		}
	})
	successor.scheduleAttempt(ctx, false)
	noDeliver(t, frames)
	reportTurn(next, heir, false)
	successor.scheduleAttempt(ctx, false)
	takeResult(ctx, successor, resultFor(heir, wantDeliver(t, frames, `data="yes"`, true), "confirmed"))
	noDeliver(t, frames)
}

// The turn must be known before the first report opens the way for deliveries. Its
// "live" is unusable here, so that only that early step can take the turn.
func TestFirstReportCarriesTheTurn(t *testing.T) {
	b, _, s, _ := shadowFixture(t)
	b.configureDelivery(s, []byte(channelOffer))
	b.handleDeliveryReport(s, []byte(`{"op":"delivery_report","accepted":["channel","inbox"],"live":{},"in_turn":true}`))
	if tap := []queue.TrackedInbound{{Origin: queue.OriginTap}}; len(b.withoutWaitingTaps(s.Routes()[0], tap)) != 0 {
		t.Fatal("the turn is unknown until the next report")
	}
}

func TestTapWhileC3IsAboutToRestart(t *testing.T) {
	b, w, _, frames, ctx := turnFixture(t)
	b.prompts.draining.Store(true)
	w.flushEvent(ctx, tapInbound(w.key, "yes"))
	noDeliver(t, frames)
	if n, _ := b.Queue.Pending(queueRouteKey(w.key)); n != 1 {
		t.Fatalf("%d rows are stored, want 1", n)
	}
}

func TestAWaitingTapHoldsUpNothingElse(t *testing.T) {
	b, w, s, _, ctx := turnFixture(t)
	reportTurn(b, s, true)
	w.flushEvent(ctx, tapInbound(w.key, "yes"))
	msg := inboundOn(w.key.ChatID, nil, 9, "typed")
	msg.Channel = w.key.Channel
	id, err := b.Queue.AppendTrackedSource(queueRouteKey(w.key), msg, &intake.Source{Channel: msg.Channel, ChatID: msg.ChatID, MessageID: 9, UpdateID: 9, Text: msg.Text})
	if err != nil {
		t.Fatal(err)
	}
	if rows, total, blocked, err := w.intakeFetchRows("ready_prefix"); err != nil || len(rows) != 1 || rows[0].RecordID != id || total != 1 || blocked != nil {
		t.Fatalf("ready_prefix: rows=%+v total=%d blocked=%+v (%v)", rows, total, blocked, err)
	}

	// The owner asks what is stored: there the tap counts like any row.
	if list := b.renderQueueList(cmdScope{channel: w.key.Channel, chatID: w.key.ChatID}); !strings.Contains(list, "2 queued") {
		t.Fatalf("/queue: %s", list)
	}
	peeked := make(chan DrainPeekResult, 1)
	w.handleDrainPeek(&DrainPeekJob{ResultCh: peeked})
	if got := <-peeked; got.Err != nil || len(got.Pending) != 2 {
		t.Fatalf("/queue by name and /drain see %+v", got)
	}

	// With the message gone, the next held one gets a notice of its own.
	b.HeldNotices.reserveHeld(w.key)
	if _, err := b.Queue.RemoveRecordIDs(queueRouteKey(w.key), []string{id}); err != nil {
		t.Fatal(err)
	}
	b.notices.mu.Lock()
	b.updateNoticeLocked(w.key, true)
	b.notices.mu.Unlock()
	if b.HeldNotices.reserveHeld(w.key).IsZero() {
		t.Fatal("the tap keeps the last notice's episode open")
	}
}

// Between the turn's end and the turn that the first tap begins, no turn is on.
func TestTheSecondTapIsNotHeld(t *testing.T) {
	clearFetchTestEnvironment(t)
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	fc := &fakeChannel{}
	b := brokerWithChannel(t, mfWithTelegram(), fc)
	t.Cleanup(b.Shutdown)
	key := MakeRouteKey("telegram", -100, nil)
	s, frames := negotiatedHolder(t, b, key, 1)
	tellTurns(b, s)
	reportTurn(b, s, true)
	for i, data := range []string{"first", "second"} {
		b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: tapInbound(key, data)})
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
			if n, _ := b.Queue.Pending(queueRouteKey(key)); n == i+1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the tap isn't stored")
			}
		}
	}
	reportTurn(b, s, false)
	first := wantDeliver(t, frames, `data="first"`, true)
	b.evaluateNotices(key, true)
	time.Sleep(50 * time.Millisecond) // a notice has its own goroutine
	b.Workers.Submit(key, Job{Kind: JobAttemptResult, AttemptResult: resultFor(s, first, "confirmed")})
	wantDeliver(t, frames, `data="second"`, true)
	time.Sleep(50 * time.Millisecond)
	if notices := fc.sendRepliesSnapshot(); len(notices) != 0 {
		t.Fatalf("notices: %+v", notices)
	}
}

func TestAFailedTapLetsTheNextMessageGo(t *testing.T) {
	b, w, s, frames, ctx := turnFixture(t)
	report := func(inTurn bool) {
		both := ipc.DeliveryLive{Channel: ipc.DeliveryEligibility{Eligible: true, EventPushRenders: true}, Inbox: ipc.DeliveryEligibility{Eligible: true}}
		raw, _ := json.Marshal(ipc.DeliveryReportMsg{Op: ipc.OpDeliveryReport, Live: both, InTurn: inTurn})
		b.handleDeliveryReport(s, raw)
	}
	report(false)
	w.flushEvent(ctx, tapInbound(w.key, "yes"))
	tap := wantDeliver(t, frames, `data="yes"`, true)
	negotiatedAppend(t, w, 9, "typed")
	report(true)
	takeResult(ctx, w, resultFor(s, tap, "failed"))
	wantDeliver(t, frames, "typed", false)
}

func TestReportOfAnOldConnectionChangesNothing(t *testing.T) {
	b, _, _, _ := shadowFixture(t)
	hello := ipc.HelloMsg{CLI: "claude", PID: os.Getpid(), CWD: "/work", Delivery: json.RawMessage(channelOffer)}
	const accept = `{"op":"delivery_report","accepted":["channel","inbox"],"live":{"channel":{"eligible":true},"inbox":{"eligible":false}},"in_turn":true}`
	old := b.registerDeliveryHello(hello, nil, nil)
	b.handleDeliveryReport(old, []byte(accept))
	next := b.registerDeliveryHello(hello, nil, old)
	b.handleDeliveryReport(next, []byte(accept))
	reportTurn(b, old, false)
	if next.delivery != old.delivery || !next.delivery.inTurn {
		t.Fatal("the old connection ended the turn")
	}
}

func TestAGuestsTapStaysAGuests(t *testing.T) {
	b, w, _, _, _ := turnFixture(t)
	tap := tapInbound(w.key, "yes")
	tap.Sender, tap.Event.Callback.Actor = c3types.Sender{}, c3types.Sender{UserID: 99, Username: "visitor"}
	if got := b.markGuest(*eventMessage(tap)); got.Sender.Guest == "" {
		t.Fatalf("passes as the owner's: %+v", got)
	}
}

func TestATapThatC3HadNoTimeForIsStored(t *testing.T) {
	for _, tc := range []struct {
		name, data        string
		hasTurns, hasLeft bool
		want              int
	}{{"tap", "yes", true, false, 1}, {"C3's own card", "ask:abc12345:0", true, false, 0}, {"adapter without turns:1", "yes", false, false, 1}, {"no session", "yes", false, true, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			b, w, s, frames, _ := negotiatedFixture(t)
			if tc.hasTurns {
				tellTurns(b, s)
			}
			if tc.hasLeft {
				b.Routes.Release(w.key, s.ConnID)
			}
			w.queue = make(chan Job, 1)
			w.queue <- Job{Kind: JobInbound, Inbound: tapInbound(w.key, tc.data)}
			if isLeft, _ := w.shutdown(); isLeft != (tc.want == 1) {
				t.Fatalf("wakes the next worker: %v", isLeft)
			}
			noDeliver(t, frames) // that is for the next worker
			if n, _ := b.Queue.Pending(queueRouteKey(w.key)); n != tc.want {
				t.Fatalf("%d rows are stored, want %d", n, tc.want)
			}
		})
	}
}

// Telegram sends all again from the first message on that C3 gave back, but only to a C3 that starts anew.
func TestATapBehindAMessageGivenBackComesOnce(t *testing.T) {
	for name, want := range map[string]int{"C3 stops": 0, "only its worker": 1} {
		t.Run(name, func(t *testing.T) {
			b, w, s, _, _ := negotiatedFixture(t)
			tellTurns(b, s)
			message := inboundOn(w.key.ChatID, nil, 9, "typed")
			message.Channel = w.key.Channel
			w.queue = make(chan Job, 2)
			w.queue <- Job{Kind: JobInbound, Inbound: message}
			w.queue <- Job{Kind: JobInbound, Inbound: tapInbound(w.key, "yes")}
			if want == 1 {
				b.Workers = NewWorkerPool(context.Background(), time.Minute, b) // the fixture's has stopped
			}
			w.shutdown()
			if n, _ := b.Queue.Pending(queueRouteKey(w.key)); n != want {
				t.Errorf("%d stored, want %d", n, want)
			}
		})
	}
}

// The last chance of a tap at shutdown: without a store, the chat hears of it.
func TestATapThatShutdownCannotStoreIsSaid(t *testing.T) {
	b, w, _, _, _ := negotiatedFixture(t)
	b.Queue = nil
	w.queue = make(chan Job, 1)
	w.queue <- Job{Kind: JobInbound, Inbound: tapInbound(w.key, "yes")}
	if isLeft, _ := w.shutdown(); isLeft {
		t.Fatal("nothing is left for the next worker")
	}
	ch, _ := b.Channel("telegram")
	if replies := ch.(*fakeChannel).sendRepliesSnapshot(); len(replies) != 1 || !strings.Contains(replies[0].Text, "durable fallback failed") {
		t.Fatalf("notices: %+v", replies)
	}
}

// The one that held the chat at the tap is gone; the next one never sent those buttons.
func TestATapThatAnotherSessionTakesSaysWhoseItIs(t *testing.T) {
	b, w, first, _, ctx := turnFixture(t)
	reportTurn(b, first, true)
	w.flushEvent(ctx, tapInbound(w.key, "yes"))
	first.PID = 1 << 30
	first.MarkDisconnected()
	b.Routes.Release(w.key, first.ConnID)
	second, frames := negotiatedHolder(t, b, w.key, 2)
	tellTurns(b, second)
	w.scheduleAttempt(ctx, false)
	wantDeliver(t, frames, tapScopeText, true)
}

// It was tapped with no session there, and the one that comes back is in a turn.
func TestATapFromBeforeTheSessionWaitsForItsTurnToo(t *testing.T) {
	b, w, first, _, ctx := turnFixture(t)
	b.Routes.Release(w.key, first.ConnID)
	w.flushEvent(ctx, tapInbound(w.key, "yes"))
	second, frames := negotiatedHolder(t, b, w.key, 2)
	tellTurns(b, second)
	reportTurn(b, second, true)
	w.scheduleAttempt(ctx, false)
	noDeliver(t, frames)
	reportTurn(b, second, false)
	w.scheduleAttempt(ctx, false)
	wantDeliver(t, frames, `data="yes"`, true)
}

// The session that asked may be back with a new process, or C3 forgot the question in a crash.
func TestATapOnAQuestionThatIsGoneReachesTheSession(t *testing.T) {
	for _, cannotRender := range []bool{false, true} {
		b, w, holder, frames := shadowFixture(t)
		holder.SetCannotRender(cannotRender)
		w.flushEvent(context.Background(), tapInbound(w.key, "ask:expired1:0"))
		if !cannotRender {
			if f := waitInboundPush(t, frames); f.Inbound.Kind != c3types.InboundCallback {
				t.Errorf("delivered: %+v", f)
			}
			continue
		}
		rows, err := b.Queue.PeekTracked(queueRouteKey(w.key), -1)
		if err != nil || len(rows) != 1 || !strings.HasSuffix(rows[0].Inbound.Text, tapScopeText) {
			t.Errorf("stored are %+v (%v)", rows, err)
		}
	}
	b, w, _, frames, ctx := turnFixture(t)
	w.flushEvent(ctx, tapInbound(w.key, "ask:expired1:0"))
	wantDeliver(t, frames, tapScopeText, true)
	if n, _ := b.Queue.Pending(queueRouteKey(w.key)); n != 1 {
		t.Errorf("%d rows are stored", n)
	}
}

// Without turns:1 a tap waits for nothing.
func TestTapForAnOlderAdapterGoesAtOnce(t *testing.T) {
	b, w, _, frames, ctx := negotiatedFixture(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddAllowedUser(7) })
	w.flushEvent(ctx, tapInbound(w.key, "yes"))
	wantDeliver(t, frames, `data="yes"`, false)
}

// Answers to C3's own cards settle at once, in a turn too: something waits for them there.
func TestCardAnswersNeverWait(t *testing.T) {
	b, w, s, _, ctx := turnFixture(t)
	reportTurn(b, s, true)
	b.Asks.register(&pendingAsk{askID: "abc12345", route: w.key, options: []string{"A"}, messageID: 3, owner: s})
	b.Perms.register(&pendingPerm{requestID: "abcde", route: w.key, toolName: "Bash", messageID: 3, owner: s})
	w.flushEvent(ctx, tapInbound(w.key, "ask:abc12345:0"))
	w.flushEvent(ctx, tapInbound(w.key, "perm:allow:abcde"))
	if b.Asks.has("abc12345") || b.Perms.has("abcde") {
		t.Fatal("a card is still open")
	}
	if n, _ := b.Queue.Pending(queueRouteKey(w.key)); n != 0 {
		t.Fatalf("%d rows wait", n)
	}
}
