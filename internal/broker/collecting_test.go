package broker

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// flushOccurrences does what the loop does with a burst and the end of its window.
func (w *RouteWorker) flushOccurrences(ctx context.Context, occurrences []inboundOccurrence) {
	for _, item := range occurrences {
		w.accept(item, w.resender())
	}
	w.release(ctx)
}

func (w *RouteWorker) flushInbounds(ctx context.Context, batch []*c3types.Inbound) {
	w.flushOccurrences(ctx, unsourcedInbounds(batch))
}

func collectText(w *RouteWorker, id int64) {
	w.accept(occurrence(inboundOn(w.key.ChatID, nil, id, fmt.Sprint("text ", id)), nil), "Telegram")
}

func rowIDs(t *testing.T, w *RouteWorker) []int64 {
	t.Helper()
	rows, err := w.broker.Queue.PeekTracked(queueRouteKey(w.key), -1)
	if err != nil {
		t.Fatal(err)
	}
	ids := []int64{}
	for _, row := range rows {
		ids = append(ids, row.Inbound.MessageID)
	}
	return ids
}

func messageIDs(messages []c3types.Inbound) []int64 {
	ids := []int64{}
	for _, in := range messages {
		ids = append(ids, in.MessageID)
	}
	return ids
}

// legacyFixture is a worker without its loop and a live holder that confirms no receipts.
func legacyFixture(t *testing.T) (*RouteWorker, *Stub, <-chan ipc.InboundMsg) {
	t.Helper()
	clearFetchTestEnvironment(t)
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	b.Workers.Stop()
	t.Cleanup(b.Shutdown)
	key := MakeRouteKey("telegram", -100, nil)
	s, pushed := liveHolderFrames(t, b, key)
	s.AddRoute(key)
	s.MarkRouteConfirmed(key)
	return &RouteWorker{key: key, broker: b}, s, pushed
}

func longWindow(milliseconds int) *mappings.MappingsFile {
	mf := mfWithTelegram()
	cc := mf.Channels["telegram"]
	cc.DebounceMS = milliseconds
	mf.Channels["telegram"] = cc
	return mf
}

func TestAMessageIsOnDiskBeforeItsWindowEnds(t *testing.T) {
	clearFetchTestEnvironment(t)
	b := brokerWithChannel(t, longWindow(60_000), &fakeChannel{})
	t.Cleanup(b.Shutdown)
	key := MakeRouteKey("telegram", -100, nil)
	persisted := make(chan int64, 2)
	b.SetPersistedCallback("telegram", func(in *c3types.Inbound) { persisted <- in.MessageID })
	_, pushed := liveHolderFrames(t, b, key)

	b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, 1, "one")})

	select {
	case <-persisted:
	case <-time.After(20 * time.Second):
		t.Fatal("the source was not told that the message is stored")
	}
	if n, _ := b.Queue.Pending(queueRouteKey(key)); n != 1 {
		t.Fatalf("%d rows on disk, want 1", n)
	}
	b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, 2, "two")})
	<-persisted
	select {
	case push := <-pushed:
		t.Fatalf("pushed %q before the window ended", push.Inbound.Text)
	default:
	}
	b.Workers.Stop() // a push now would find nobody for its receipt
	select {
	case push := <-pushed:
		t.Fatalf("pushed %q while stopping", push.Inbound.Text)
	case <-time.After(50 * time.Millisecond):
	}
	if n, _ := b.Queue.Pending(queueRouteKey(key)); n != 2 {
		t.Fatalf("%d rows on disk after the stop, want 2", n)
	}
}

func TestAnIdleWorkerWaitsForTheReceiptOfItsLastPush(t *testing.T) {
	clearFetchTestEnvironment(t)
	b := brokerWithChannel(t, longWindow(60_000), &fakeChannel{})
	t.Cleanup(b.Shutdown)
	key := MakeRouteKey("telegram", -100, nil)
	s, pushed := liveHolderFrames(t, b, key)
	s.ReceiptConfirming = true // for others the worker waits anyway
	w := newRouteWorker(context.Background(), key, time.Second, b)
	defer w.Stop()
	w.Submit(Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, 1, "one")})
	waitInboundPush(t, pushed)
	select {
	case <-w.Done():
		t.Fatal("the worker left right after its push")
	case <-time.After(200 * time.Millisecond):
	}
}

// Whatever starts the scheduler or asks what waits must not see half a burst.
func TestNothingSeesABurstBeforeItsWindowEnds(t *testing.T) {
	_, w, s, frames, ctx := negotiatedFixture(t)
	look := func(when string) {
		t.Helper()
		w.tickAttempt(ctx)
		w.offer(ctx)
		if w.liveAttempt() != nil {
			t.Fatalf("%s: the scheduler took a row of an open window", when)
		}
		for _, job := range []*BacklogJob{{PeekN: 5}, {Status: true}, {Notice: true}} {
			result := make(chan BacklogResult, 1)
			job.ResultCh = result
			w.handleBacklog(ctx, job)
			if r := <-result; r.Err != nil || r.Total != 0 || len(r.Preview) != 0 || r.Status.Pending != 0 || len(r.NoticeRows) != 0 {
				t.Fatalf("%s: %+v sees %+v", when, job, r)
			}
		}
		for _, mode := range []string{"", "ready_prefix"} {
			if rows, total, blocked, err := w.intakeFetchRows(mode); err != nil || len(rows) != 0 || total != 0 || blocked != nil {
				t.Fatalf("%s: fetch %q sees %d of %d rows, blocked on %+v, %v", when, mode, len(rows), total, blocked, err)
			}
		}
		if n, err := w.broker.noticePending(w.key, s); n != 0 || err != nil {
			t.Fatalf("%s: a notice counts %d, %v", when, n, err)
		}
	}
	collectText(w, 1)
	look("after the first")
	collectText(w, 2)
	look("after the second")

	w.release(ctx)

	if f := nextDeliver(t, frames); f.Inbound.Text != "text 1\ntext 2" {
		t.Fatalf("delivered %q, want the whole burst", f.Inbound.Text)
	}
	if n := len(w.broker.collecting.routes); n != 0 {
		t.Fatalf("%d marks left after the release", n)
	}
}

func TestAFetchDuringTheWindowGetsOnlyWhatArrived(t *testing.T) {
	for _, tc := range []struct {
		name string
		job  FetchJob
	}{
		{"look", FetchJob{All: true}},
		{"look at two", FetchJob{Limit: 2}},
		{"look, with identities", FetchJob{All: true, Identities: true}},
		{"take", FetchJob{All: true, Ack: true}},
		{"take up to five", FetchJob{Limit: 5, Ack: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, s, pushed := legacyFixture(t)
			for _, id := range []int64{1, 2} { // from before
				if err := w.broker.Queue.Append(queueRouteKey(w.key), inboundOn(-100, nil, id, fmt.Sprint("text ", id))); err != nil {
					t.Fatal(err)
				}
			}
			collectText(w, 3)
			collectText(w, 4)

			result := make(chan FetchResult, 1)
			job := tc.job
			job.Owner, job.ResultCh = s, result
			w.handleFetch(context.Background(), &job)
			got := <-result

			if got.Err != nil || got.SkipReason != "" || got.Remaining != 0 || !slices.Equal(messageIDs(got.Messages), []int64{1, 2}) {
				t.Fatalf("fetched %v, remaining %d, %v %s", messageIDs(got.Messages), got.Remaining, got.Err, got.SkipReason)
			}
			older, left := 2, []int64{1, 2, 3, 4}
			if job.Ack {
				older, left = 0, []int64{3, 4}
			}
			if ids := rowIDs(t, w); !slices.Equal(ids, left) {
				t.Fatalf("rows left %v, want %v", ids, left)
			}
			w.release(context.Background())
			if push := waitInboundPush(t, pushed); push.Inbound.Text != "text 3\ntext 4" || push.Covered != 2 || push.Pending != older {
				t.Fatalf("push %q covering %d, %d older", push.Inbound.Text, push.Covered, push.Pending)
			}
		})
	}
}

func TestAReceiptFetchDuringTheWindowGetsOnlyWhatArrived(t *testing.T) {
	b, w, s, frames, ctx := negotiatedFixture(t)
	collectText(w, 1)
	w.release(ctx)
	first := nextDeliver(t, frames)
	collectText(w, 2)

	w.handleAttemptResult(resultFor(s, first, "confirmed"))
	w.scheduleAttempt(ctx, false)

	if ids := rowIDs(t, w); !slices.Equal(ids, []int64{2}) || w.liveAttempt() != nil {
		t.Fatalf("rows %v, attempt %+v: the receipt let the collecting row go", ids, w.liveAttempt())
	}
	<-w.attemptWritten
	w.release(ctx)
	if f := nextDeliver(t, frames); f.Inbound.MessageID != 2 {
		t.Fatalf("delivered %d", f.Inbound.MessageID)
	}
	if n := b.Queue.StatusFor(queueRouteKey(w.key)).Pending; n != 1 {
		t.Fatalf("%d pending, want the one on its way", n)
	}
}

// The disk takes longer than the window for the first message alone.
func TestABurstOnASlowDiskStaysOnePush(t *testing.T) {
	clearFetchTestEnvironment(t)
	b := brokerWithChannel(t, longWindow(20), &fakeChannel{})
	t.Cleanup(b.Shutdown)
	key := MakeRouteKey("telegram", -100, nil)
	_, pushed := liveHolderFrames(t, b, key)
	areAllSent := make(chan struct{})
	b.Queue.SyncDirTestHook = func() error {
		<-areAllSent
		return nil
	}
	want := []string{}
	for id := int64(1); id <= 10; id++ {
		text := fmt.Sprint("text ", id)
		want = append(want, text)
		if !b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, id, text)}) {
			t.Fatal("not accepted")
		}
		if id == 5 { // anything else in between doesn't end the burst
			b.Workers.Submit(key, Job{Kind: JobAttemptWake})
		}
	}
	time.Sleep(30 * time.Millisecond)
	close(areAllSent)

	if push := waitInboundPush(t, pushed); push.Inbound.Text != strings.Join(want, "\n") || push.Covered != 10 {
		t.Fatalf("push = %q covering %d", push.Inbound.Text, push.Covered)
	}
}

// Behind the end of the window waits a call that can take long, and then one more message.
func TestABurstDoesNotWaitForASendAfterItsWindow(t *testing.T) {
	clearFetchTestEnvironment(t)
	b := brokerWithChannel(t, longWindow(20), &fakeChannel{})
	t.Cleanup(b.Shutdown)
	key := MakeRouteKey("telegram", -100, nil)
	s, pushed := liveHolderFrames(t, b, key)
	areAllSent := make(chan struct{})
	storing := make(chan struct{}, 2)
	b.Queue.SyncDirTestHook = func() error {
		storing <- struct{}{}
		<-areAllSent
		return nil
	}
	b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, 1, "before the send")})
	b.Workers.Submit(key, Job{Kind: JobOutbound, Outbound: &OutboundJob{Tool: "typing", Owner: s, ResultCh: make(chan OutboundResult, 1)}})
	b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, 2, "after it")})
	<-storing // the window has begun
	time.Sleep(30 * time.Millisecond)
	close(areAllSent)
	for _, want := range []string{"before the send", "after it"} {
		if push := waitInboundPush(t, pushed); push.Inbound.Text != want {
			t.Fatalf("pushed %q, want %q", push.Inbound.Text, want)
		}
	}
}

// Each part of a burst is told only about the rows before it, not about the next part.
func TestAPartOfABurstDoesNotCountTheNextAsWaiting(t *testing.T) {
	w, _, pushed := legacyFixture(t)
	w.broker.mutateMappings(func(mf *mappings.MappingsFile) { *mf = *guestMappings() })
	for i, user := range []int64{guestTestOwner, guestTestAsha, guestTestOwner} {
		w.accept(occurrence(messageFrom(guestTestGroup, user, int64(i+1), "text"), nil), "Telegram")
	}
	w.release(context.Background())
	for i, older := range []int{0, 1, 2} { // the parts before it wait for their receipts
		if push := waitInboundPush(t, pushed); push.Inbound.MessageID != int64(i+1) || push.Pending != older {
			t.Fatalf("push %d says that %d older messages wait, want %d", push.Inbound.MessageID, push.Pending, older)
		}
	}
}

// A late transcript is stored behind the collecting rows, and still goes at once.
func TestAPushFromBehindTheCollectingRowsCountsTheOlderOnes(t *testing.T) {
	w, _, pushed := legacyFixture(t)
	if err := w.broker.Queue.Append(queueRouteKey(w.key), inboundOn(-100, nil, 1, "older")); err != nil {
		t.Fatal(err)
	}
	collectText(w, 2)
	late := inboundOn(-100, nil, 3, "late words")
	id, err := w.broker.Queue.AppendTracked(queueRouteKey(w.key), late)
	if err != nil {
		t.Fatal(err)
	}
	w.forwardOrFallbackCovering(context.Background(), late, []*c3types.Inbound{late}, 1, []string{id}, true)
	if push := waitInboundPush(t, pushed); push.Pending != 1 {
		t.Fatalf("%d older messages wait, want 1", push.Pending)
	}
}

func TestTheHolderAtTheEndOfTheWindowGetsTheBurst(t *testing.T) {
	w, s, _ := legacyFixture(t)
	collectText(w, 1)
	w.broker.Routes.Release(w.key, s.ConnID)
	next, pushed := liveHolderFrames(t, w.broker, w.key)
	next.AddRoute(w.key)
	collectText(w, 2)
	w.release(context.Background())
	if push := waitInboundPush(t, pushed); push.Inbound.Text != "text 1\ntext 2" {
		t.Fatalf("the new holder got %q", push.Inbound.Text)
	}
}

func TestACrashDuringTheWindowLosesNothing(t *testing.T) {
	_, w, _, _, _ := negotiatedFixture(t)
	collectText(w, 1)
	collectText(w, 2)

	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{}) // on the same folder; the first one never released
	t.Cleanup(b.Shutdown)
	_, frames := negotiatedHolder(t, b, w.key, 2)
	b.wakeDelivery(w.key)

	if f := nextDeliver(t, frames); f.Inbound.Text != "text 1\ntext 2" {
		t.Fatalf("after the restart the session got %q", f.Inbound.Text)
	}
}

func TestAVoiceNoteInItsWindowIsNotRecoveredToo(t *testing.T) {
	b := gateBroker(t, newGateChannel(100, nil))
	b.Workers.Stop()
	b.Voice.Stop()
	t.Cleanup(b.Shutdown)
	b.Voice = newVoiceScheduler(b, nil)
	t.Cleanup(b.Voice.Stop)
	b.Plugins.OnVoiceReceived(func(ctx context.Context, _ c3types.VoicePayload) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	})
	route, voice, _ := schedulerVoice(2, "note")
	w := &RouteWorker{key: route, broker: b}
	collectText(w, 1)
	w.accept(occurrence(&voice, nil), "Telegram")
	entries := func() int {
		b.Voice.mu.Lock()
		defer b.Voice.mu.Unlock()
		return len(b.Voice.entries)
	}

	b.Voice.RecoverPending()

	if n := entries(); n != 0 {
		t.Fatalf("%d notes went to speech to text before their window ended", n)
	}
	w.prevEchoDone = make(chan struct{})
	close(w.prevEchoDone)
	w.release(context.Background())
	if n := entries(); n != 1 {
		t.Fatalf("%d notes go to speech to text after the window, want 1", n)
	}
}

func TestAPanicInADeliveryHidesAndRepeatsNothing(t *testing.T) {
	w, _, pushed := legacyFixture(t)
	w.broker.mutateMappings(func(mf *mappings.MappingsFile) { *mf = *guestMappings() })
	w.broker.Plugins.OnInbound(func(_ context.Context, in *c3types.Inbound) (*c3types.Inbound, bool) {
		if in.MessageID == 1 {
			panic("a plugin")
		}
		return in, false
	})
	w.accept(occurrence(messageFrom(guestTestGroup, guestTestOwner, 1, "one"), nil), "Telegram")
	w.accept(occurrence(messageFrom(guestTestGroup, guestTestAsha, 2, "two"), nil), "Telegram")

	w.release(context.Background())

	if push := waitInboundPush(t, pushed); push.Inbound.MessageID != 2 || push.Pending != 1 {
		t.Fatalf("pushed %d with %d older ones waiting", push.Inbound.MessageID, push.Pending)
	}
	if n := w.countVisible(); n != 2 || len(w.batch) != 0 {
		t.Fatalf("%d of 2 rows can be fetched, %d still collecting", n, len(w.batch))
	}
}

func TestAPanicInADeliveryStillOffersTheRow(t *testing.T) {
	clearFetchTestEnvironment(t)
	b := brokerWithChannel(t, fastDebounceTelegram(), &fakeChannel{})
	t.Cleanup(b.Shutdown)
	hasPanicked := false
	b.Plugins.OnInbound(func(_ context.Context, in *c3types.Inbound) (*c3types.Inbound, bool) {
		if !hasPanicked {
			hasPanicked = true
			panic("a plugin")
		}
		return in, false
	})
	key := MakeRouteKey("telegram", -100, nil)
	_, frames := negotiatedHolder(t, b, key, 1)
	b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, 1, "hello")})
	if f := nextDeliver(t, frames); f.Inbound.MessageID != 1 {
		t.Fatalf("delivered %d", f.Inbound.MessageID)
	}
}

func TestAWorkerThatPanicsStillDeliversWhatItCollected(t *testing.T) {
	clearFetchTestEnvironment(t)
	b := brokerWithChannel(t, longWindow(60_000), &fakeChannel{})
	t.Cleanup(b.Shutdown)
	key := MakeRouteKey("telegram", -100, nil)
	s, pushed := liveHolderFrames(t, b, key)
	s.AddRoute(key)
	s.MarkRouteConfirmed(key)
	b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, 1, "one")})
	b.Workers.Submit(key, Job{Kind: JobAttemptAdopt}) // without its payload: nil dereference
	push := waitInboundPush(t, pushed)
	if push.Inbound.Text != "one" {
		t.Fatalf("pushed %q", push.Inbound.Text)
	}
	b.Workers.Submit(key, Job{Kind: JobConsume, Consume: &ConsumeJob{MessageID: 1, Token: push.DeliveryToken, Count: 1, Owner: s}})
	if n := pendingWithin(t, b, key, 0); n != 0 {
		t.Fatalf("%d rows queued after the receipt: the worker that knows the push is gone", n)
	}
}

// The attempt of a worker that ends has no writer: it would run out and pause the route.
func TestAWorkerThatPanicsLeavesTheBurstToTheNext(t *testing.T) {
	clearFetchTestEnvironment(t)
	b := brokerWithChannel(t, longWindow(60_000), &fakeChannel{})
	t.Cleanup(b.Shutdown)
	key := MakeRouteKey("telegram", -100, nil)
	_, frames := negotiatedHolder(t, b, key, 1)
	b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, 1, "one")})
	b.Workers.Submit(key, Job{Kind: JobAttemptAdopt}) // without its payload: nil dereference
	if f := nextDeliver(t, frames); f.Inbound.Text != "one" {
		t.Fatalf("delivered %q", f.Inbound.Text)
	}
}

// Else the attempt would run out, and the route pause.
func TestAReceiptThatWaitsWhenAWorkerPanicsStillCounts(t *testing.T) {
	clearFetchTestEnvironment(t)
	b := brokerWithChannel(t, fastDebounceTelegram(), &fakeChannel{})
	t.Cleanup(b.Shutdown)
	key := MakeRouteKey("telegram", -100, nil)
	s, frames := negotiatedHolder(t, b, key, 1)
	isBusy, goOn := make(chan struct{}), make(chan struct{})
	b.Plugins.OnInbound(func(_ context.Context, in *c3types.Inbound) (*c3types.Inbound, bool) {
		if in.MessageID == 2 {
			close(isBusy)
			<-goOn
		}
		return in, false
	})
	b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, 1, "one")})
	first := nextDeliver(t, frames)
	b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, 2, "two")})
	<-isBusy
	b.Workers.Submit(key, Job{Kind: JobAttemptAdopt}) // without its payload: nil dereference
	b.Workers.Submit(key, Job{Kind: JobAttemptResult, AttemptResult: resultFor(s, first, "confirmed")})
	close(goOn)
	if f := nextDeliver(t, frames); f.Inbound.Text != "two" {
		t.Fatalf("delivered %q", f.Inbound.Text)
	}
}

// What the last worker left can take longer than the idle time.
func TestAWorkerIsNotIdleRightAfterATakeover(t *testing.T) {
	w, s, pushed := legacyFixture(t)
	s.ReceiptConfirming = true // for others the worker waits anyway
	const idle = time.Second
	w.broker.Plugins.OnInbound(func(_ context.Context, in *c3types.Inbound) (*c3types.Inbound, bool) {
		time.Sleep(idle + 100*time.Millisecond)
		return in, false
	})
	collectText(w, 1)
	next := newRouteWorker(context.Background(), w.key, idle, w.broker)
	defer next.Stop()
	waitInboundPush(t, pushed)
	select {
	case <-next.Done():
		t.Fatal("the worker left right after its push")
	case <-time.After(200 * time.Millisecond):
	}
}

// C3 stopped right after the pool had started it.
func TestAWorkerThatStartsStoppedTakesNothingOver(t *testing.T) {
	w, _, pushed := legacyFixture(t)
	collectText(w, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	<-newRouteWorker(ctx, w.key, time.Hour, w.broker).Done()
	select {
	case push := <-pushed:
		t.Fatalf("pushed %q, and nobody is there for the receipt", push.Inbound.Text)
	case <-time.After(50 * time.Millisecond):
	}
	if n := len(w.broker.collecting.left(w.key)); n != 1 {
		t.Fatalf("%d messages left for the next worker, want 1", n)
	}
}

func TestAPanicWhileStoringIsAFailedStoreOnlyWithoutARow(t *testing.T) {
	w, _, pushed := legacyFixture(t)
	failed := 0
	w.broker.SetPersistFailedCallback("telegram", func(*c3types.Inbound) { failed++ })
	w.broker.SetPersistedCallback("telegram", func(in *c3types.Inbound) {
		if in.MessageID == 1 {
			panic("after the append")
		}
	})
	store := w.broker.Queue
	collectText(w, 1)
	if failed != 0 || len(w.batch) != 1 {
		t.Fatalf("a stored message counts as failed %d times, batch %d", failed, len(w.batch))
	}
	store.SyncDirTestHook = func() error { panic("in the append") }
	collectText(w, 2)
	store.SyncDirTestHook = nil
	if failed != 1 || len(w.batch) != 1 {
		t.Fatalf("an unstored message: told %d times, batch %d", failed, len(w.batch))
	}
	w.release(context.Background())
	if push := waitInboundPush(t, pushed); push.Inbound.MessageID != 1 {
		t.Fatalf("pushed %d", push.Inbound.MessageID)
	}
}

// The mark lapses for whoever asks from outside. The worker still goes by its
// batch: a row that a fetch looked at then would come again with the push.
func TestAfterALapseOnlyThePushBringsTheBatch(t *testing.T) {
	w, s, pushed := legacyFixture(t)
	collectText(w, 1)
	collectText(w, 2)
	w.windowEnds = time.Now().Add(-collectingGrace)
	w.markCollecting()
	if rows, err := w.broker.queuedRows(w.key); err != nil || len(rows) != 2 {
		t.Fatalf("%d rows seen from outside, %v; want 2", len(rows), err)
	}
	for _, job := range []*FetchJob{{All: true, Identities: true}, {All: true, Ack: true}} {
		result := make(chan FetchResult, 1)
		job.Owner, job.ResultCh = s, result
		w.handleFetch(context.Background(), job)
		if got := <-result; got.Err != nil || len(got.Messages) != 0 || got.Remaining != 0 {
			t.Fatalf("fetched %+v", got)
		}
	}

	w.release(context.Background())

	if push := waitInboundPush(t, pushed); push.Inbound.Text != "text 1\ntext 2" || push.Covered != 2 {
		t.Fatalf("pushed %q covering %d", push.Inbound.Text, push.Covered)
	}
}

func TestAfterALapseTheSchedulerStillWaitsForTheWindow(t *testing.T) {
	_, w, _, frames, ctx := negotiatedFixture(t)
	collectText(w, 1)
	collectText(w, 2)
	w.windowEnds = time.Now().Add(-collectingGrace)
	w.markCollecting()
	for _, mode := range []string{"", "ready_prefix"} {
		if rows, total, blocked, err := w.intakeFetchRows(mode); err != nil || len(rows) != 0 || total != 0 || blocked != nil {
			t.Fatalf("fetch %q sees %d of %d rows, blocked on %+v, %v", mode, len(rows), total, blocked, err)
		}
	}
	if w.tickAttempt(ctx); w.liveAttempt() != nil {
		t.Fatal("the scheduler took a row of an open window")
	}

	w.release(ctx)

	if f := nextDeliver(t, frames); f.Inbound.Text != "text 1\ntext 2" {
		t.Fatalf("delivered %q", f.Inbound.Text)
	}
}

// The recovery at the start read the file before the note was marked, or the
// session asks for the words, and they come before the window ends.
func TestWordsThatComeDuringTheWindowComeOnce(t *testing.T) {
	for _, tc := range []struct {
		name    string
		isAsked bool // retranscribe, for the first of the two
		early   int
	}{{"recovery, one early", false, 1}, {"recovery, both early", false, 2}, {"asked for", true, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			b := gateBroker(t, newGateChannel(100, nil))
			b.Workers.Stop()
			b.Voice.Stop()
			t.Cleanup(b.Shutdown)
			b.Voice = newVoiceScheduler(b, nil)
			t.Cleanup(b.Voice.Stop)
			jobs := make(chan Job, 4)
			b.Voice.submit = func(_ RouteKey, job Job) bool { jobs <- job; return true }
			b.Plugins.OnVoiceReceived(func(context.Context, c3types.VoicePayload) (string, error) { return "the words", nil })
			route, voice, att := schedulerVoice(1, "a")
			att.FileID = "b"
			voice.Attachments = append(voice.Attachments, att)
			s, pushed := liveHolderFrames(t, b, route)
			s.AddRoute(route)
			s.MarkRouteConfirmed(route)
			w := &RouteWorker{key: route, broker: b, prevEchoDone: make(chan struct{})}
			close(w.prevEchoDone)
			ctx := context.Background()
			resolve := func() {
				t.Helper()
				select {
				case job := <-jobs:
					w.handleResolveVoice(ctx, job.ResolveVoice)
				case <-time.After(20 * time.Second):
					t.Fatal("no words")
				}
			}

			w.accept(occurrence(&voice, nil), "Telegram")
			if tc.isAsked {
				if err := b.Voice.ScheduleManual(route, "", voice, voice.Attachments[0], false, nil); err != nil {
					t.Fatal(err)
				}
			} else {
				b.collecting.set(route, nil, time.Time{}) // as it is until the store returns
				b.Voice.RecoverPending()
				w.markCollecting()
			}
			for range tc.early {
				resolve()
			}
			w.release(ctx)
			for range 2 - tc.early {
				resolve()
			}

			push := waitInboundPush(t, pushed)
			w.handleConsume(ctx, &ConsumeJob{MessageID: push.Inbound.MessageID, Token: push.DeliveryToken, Count: push.Covered, Owner: s})
			b.Voice.mu.Lock()
			defer b.Voice.mu.Unlock()
			if n := len(b.Voice.entries); n != 0 {
				t.Fatalf("%d of the voices go to speech to text again", n)
			}
			if ids := rowIDs(t, w); len(ids) != 0 {
				t.Fatalf("still queued: %v", ids)
			}
		})
	}
}

// The session asked for the words, and they wait for the worker when the window ends.
func TestWordsThatWaitForTheWorkerWhenTheWindowEndsComeOnce(t *testing.T) {
	for _, tc := range []struct {
		name      string
		voices    int
		isFetched bool // the note, before its words
	}{{"one voice", 1, false}, {"one of two", 2, false}, {"after a fetch", 1, true}} {
		t.Run(tc.name, func(t *testing.T) {
			b := gateBroker(t, newGateChannel(100, nil))
			b.Workers.Stop()
			b.Voice.Stop()
			t.Cleanup(b.Shutdown)
			b.Voice = newVoiceScheduler(b, nil)
			t.Cleanup(b.Voice.Stop)
			b.Voice.resolveDelay = time.Millisecond
			jobs := make(chan Job, 4)
			b.Voice.submit = func(_ RouteKey, job Job) bool { jobs <- job; return true }
			b.Plugins.OnVoiceReceived(func(context.Context, c3types.VoicePayload) (string, error) { return "the words", nil })
			nextWords := func() *ResolveVoiceJob {
				t.Helper()
				select {
				case job := <-jobs:
					return job.ResolveVoice
				case <-time.After(20 * time.Second):
					t.Fatal("no words")
					return nil
				}
			}
			route, voice, att := schedulerVoice(1, "a")
			if tc.voices == 2 {
				att.FileID = "b"
				voice.Attachments = append(voice.Attachments, att)
			}
			s, _ := liveHolderFrames(t, b, route)
			s.AddRoute(route)
			s.MarkRouteConfirmed(route)
			w := &RouteWorker{key: route, broker: b, prevEchoDone: make(chan struct{})}
			close(w.prevEchoDone)
			ctx := context.Background()

			w.accept(occurrence(&voice, nil), "Telegram")
			if err := b.Voice.ScheduleManual(route, "", voice, voice.Attachments[0], false, nil); err != nil {
				t.Fatal(err)
			}
			waiting := nextWords()
			w.release(ctx)
			if tc.isFetched {
				w.handleFetch(ctx, &FetchJob{All: true, Ack: true, Owner: s, ResultCh: make(chan FetchResult, 1)})
			}
			w.handleResolveVoice(ctx, waiting)
			isDone := func() bool {
				b.Voice.mu.Lock()
				defer b.Voice.mu.Unlock()
				return len(b.Voice.entries) == 0
			}
			for !isDone() {
				w.handleResolveVoice(ctx, nextWords())
			}

			if n := len(w.coveredByPush[1]); n != 1 {
				t.Fatalf("pushed %d times", n)
			}
			select {
			case <-w.prevEchoDone:
			case <-time.After(20 * time.Second):
				t.Fatal("the readbacks after this one wait for ever")
			}
		})
	}
}

// A "Held" notice speaks for one episode of waiting. A row that is still collecting
// doesn't keep the last one open.
func TestACollectingRowDoesNotKeepAHeldEpisodeOpen(t *testing.T) {
	w, _, _ := legacyFixture(t)
	if w.broker.HeldNotices.reserveHeld(w.key).IsZero() {
		t.Fatal("setup: no notice reserved")
	}
	collectText(w, 1)
	w.broker.evaluateNotices(w.key, true)
	if w.broker.HeldNotices.reserveHeld(w.key).IsZero() {
		t.Fatal("the episode is still open, so the next message that waits gets no notice")
	}
}

// Messages, fetches, receipts and wakes in any order: each
// message reaches the session, none is taken by a fetch and then pushed.
func TestRandomOrdersLoseNothingAndRepeatNothing(t *testing.T) {
	const messages = 40
	for seed := uint64(0); seed < 4; seed++ {
		t.Run(fmt.Sprint("negotiated ", seed), func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 1))
			clearFetchTestEnvironment(t)
			b := brokerWithChannel(t, longWindow(5), &fakeChannel{})
			t.Cleanup(b.Shutdown)
			key := MakeRouteKey("telegram", -100, nil)
			s, frames := negotiatedHolder(t, b, key, 1)
			var got []int64
			deadline := time.After(60 * time.Second)
			for sent := int64(0); len(got) < messages; {
				if sent < messages && random.IntN(2) == 0 {
					sent++
					if !b.Workers.SubmitWait(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, sent, fmt.Sprint(sent))}) {
						t.Fatal("not accepted")
					}
				}
				switch random.IntN(5) {
				case 0:
					b.wakeDelivery(key)
				case 1:
					result := make(chan BacklogResult, 1)
					if b.Workers.Submit(key, Job{Kind: JobBacklog, Backlog: &BacklogJob{Notice: true, ResultCh: result}}) {
						<-result // or the jobs pile up, and a receipt comes too late to count
					}
				case 2:
					time.Sleep(time.Duration(random.IntN(8)) * time.Millisecond)
				}
				select {
				case f := <-frames:
					if len(f.Inbound.Merged) == 0 {
						got = append(got, f.Inbound.MessageID)
					}
					for _, source := range f.Inbound.Merged {
						got = append(got, source.MessageID)
					}
					if !b.Workers.SubmitWait(key, Job{Kind: JobAttemptResult, AttemptResult: resultFor(s, f, "confirmed")}) {
						t.Fatal("no room for the receipt")
					}
				case <-deadline:
					t.Fatalf("only %d of %d messages came: %v", len(got), messages, got)
				default:
				}
			}
			for i, id := range got {
				if id != int64(i+1) {
					t.Fatalf("delivered %v", got)
				}
			}
		})
		t.Run(fmt.Sprint("legacy ", seed), func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 2))
			w, s, pushed := legacyFixture(t)
			ctx := context.Background()
			taken, seen := map[int64]bool{}, map[int64]bool{}
			for sent := int64(0); sent < messages || len(w.batch) > 0; {
				switch random.IntN(4) {
				case 0, 1:
					if sent < messages {
						sent++
						collectText(w, sent)
					}
				case 2:
					result := make(chan FetchResult, 1)
					w.handleFetch(ctx, &FetchJob{Limit: random.IntN(4), Ack: true, Owner: s, ResultCh: result})
					for _, in := range (<-result).Messages {
						taken[in.MessageID], seen[in.MessageID] = true, true
					}
				case 3:
					if len(w.batch) == 0 {
						continue
					}
					w.release(ctx)
					push := waitInboundPush(t, pushed)
					ids := []int64{push.Inbound.MessageID}
					for _, source := range push.Inbound.Merged {
						ids = append(ids, source.MessageID)
					}
					for _, id := range ids {
						if taken[id] {
							t.Fatalf("%d was pushed after a fetch had taken it", id)
						}
						seen[id] = true
					}
					if random.IntN(2) == 0 {
						w.handleConsume(ctx, &ConsumeJob{MessageID: push.Inbound.MessageID, Token: push.DeliveryToken, Count: push.Covered, Owner: s})
					}
				}
			}
			if len(seen) != messages {
				t.Fatalf("%d of %d messages reached the session", len(seen), messages)
			}
		})
	}
}

// Drained rows behind an open window would be out of reach, right after their drain said that they are there.
func TestADrainIntoAnOpenWindowEndsIt(t *testing.T) {
	clearFetchTestEnvironment(t)
	b := brokerWithChannel(t, longWindow(60_000), &fakeChannel{})
	t.Cleanup(b.Shutdown)
	key := MakeRouteKey("telegram", -100, nil)
	b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, 1, "one")})
	drained := make(chan DrainAppendResult, 1)
	b.Workers.Submit(key, Job{Kind: JobDrainAppend, DrainAppend: &DrainAppendJob{From: "elsewhere", ResultCh: drained,
		Messages: []DrainAppendMessage{{Inbound: *inboundOn(-100, nil, 2, "drained"), SourceRecordID: "row"}}}})
	seen := make(chan BacklogResult, 1)
	b.Workers.Submit(key, Job{Kind: JobBacklog, Backlog: &BacklogJob{PeekN: 5, ResultCh: seen}})
	if r := <-drained; r.Err != nil || r.Pending != 2 {
		t.Fatalf("drained: %+v", r)
	}
	if r := <-seen; r.Err != nil || r.Total != 2 {
		t.Fatalf("a fetch would see %d rows, %v; want 2", r.Total, r.Err)
	}
}

func TestTheIndexCountsLeaveOutAnOpenWindow(t *testing.T) {
	w, _, _ := legacyFixture(t)
	counts := func() (int, int) {
		return w.broker.pendingArrived(w.key), len(w.broker.queueIndex(cmdScope{channel: "telegram", chatID: -100}))
	}
	collectText(w, 1)
	if rows, queues := counts(); rows != 0 || queues != 0 {
		t.Fatalf("%d rows in %d queues during the window", rows, queues)
	}
	w.release(context.Background())
	if rows, queues := counts(); rows != 1 || queues != 1 {
		t.Fatalf("%d rows in %d queues after it", rows, queues)
	}
}

// Of a route that a fetch doesn't get to, it says how much waits there.
func TestAFetchDoesNotCountTheOpenWindowsOfOtherRoutes(t *testing.T) {
	for _, tc := range []struct {
		name  string
		mode  string
		left  int // rows on the first route
		setUp func(t *testing.T, b *Broker, s *Stub, first, second RouteKey)
	}{
		{"skipped", "", 0, func(_ *testing.T, _ *Broker, s *Stub, _, second RouteKey) {
			s.ClearRouteIf(second)
			s.AddRoute(second) // held, but not confirmed
		}},
		{"behind a skipped one", "ready_prefix", 0, func(_ *testing.T, _ *Broker, s *Stub, first, _ RouteKey) {
			s.ClearRouteIf(first)
			s.AddRoute(first)
		}},
		{"failed", "", 0, func(t *testing.T, b *Broker, _ *Stub, first, second RouteKey) {
			appendReadyPrefixRow(t, b, first, false, false, false)
			b.drains.tryAcquire(queueRouteKey(second).File())
		}},
		{"behind a blocked one", "ready_prefix", 1, func(t *testing.T, b *Broker, _ *Stub, first, _ RouteKey) {
			appendReadyPrefixRow(t, b, first, true, false, false)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clearFetchTestEnvironment(t)
			b, s, routes := readyPrefixFixture(t)
			b.mutateMappings(func(mf *mappings.MappingsFile) { *mf = *longWindow(60_000) })
			second := routes[1]
			appendReadyPrefixRow(t, b, second, false, false, false)
			b.Workers.Submit(second, Job{Kind: JobInbound, Inbound: inboundOn(-100, ptrI64Val(2), 1, "collecting")})
			seen := make(chan BacklogResult, 1)
			b.Workers.Submit(second, Job{Kind: JobBacklog, Backlog: &BacklogJob{PeekN: 5, ResultCh: seen}})
			if r := <-seen; r.Total != 1 || b.Queue.StatusFor(queueRouteKey(second)).Pending != 2 {
				t.Fatalf("setup: %d of %d rows arrived", r.Total, b.Queue.StatusFor(queueRouteKey(second)).Pending)
			}
			tc.setUp(t, b, s, routes[0], second)

			resp := b.fetchSelectedRoutes(s, ipc.FetchQueueReq{ID: "q", Mode: tc.mode, All: true, Ack: true, Lease: []byte("true")}, routes)

			if resp.Remaining != tc.left+1 {
				t.Fatalf("%d remaining, want %d: %+v", resp.Remaining, tc.left+1, resp)
			}
		})
	}
}

func TestADroppedMessageIsNotOffered(t *testing.T) {
	b, w, _, _, ctx := negotiatedFixture(t)
	b.Plugins.OnInbound(func(context.Context, *c3types.Inbound) (*c3types.Inbound, bool) { return nil, true })
	collectText(w, 1)
	w.release(ctx)
	if w.liveAttempt() != nil {
		t.Fatal("a plugin dropped it, and it goes to the session")
	}
}

func TestEveryWayOutOfTheStoreEndsTheCount(t *testing.T) {
	for name, breakIt := range map[string]func(*Broker){
		"no queue": func(b *Broker) { b.Queue = nil },
		"a panic":  func(b *Broker) { b.Queue.SyncDirTestHook = func() error { panic("the store") } },
	} {
		t.Run(name, func(t *testing.T) {
			w, _, _ := legacyFixture(t)
			breakIt(w.broker)
			w.unstored.Add(1)
			w.accept(accepted(Job{Inbound: inboundOn(-100, nil, 1, "one")}), "")
			if n := w.unstored.Load(); n != 0 {
				t.Fatalf("%d messages still count as not stored", n)
			}
		})
	}
}

// What a worker leaves behind can be more than one act.
func TestBoardActsAreNeverMerged(t *testing.T) {
	w, s, _ := legacyFixture(t)
	w.key = boardRouteKey(1)
	w.broker.Routes.Release(MakeRouteKey("telegram", -100, nil), s.ConnID)
	_, pushed := liveHolderFrames(t, w.broker, w.key)
	for id := int64(1); id <= 2; id++ {
		in := inboundOn(1, nil, id, fmt.Sprint("act ", id))
		in.Channel = w.key.Channel
		w.accept(occurrence(in, nil), "")
	}
	w.release(context.Background())
	for _, want := range []string{"act 1", "act 2"} {
		if push := waitInboundPush(t, pushed); push.Inbound.Text != want {
			t.Fatalf("pushed %q, want %q", push.Inbound.Text, want)
		}
	}
}
