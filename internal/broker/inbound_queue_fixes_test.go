package broker

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/queue"
)

// C1 (broker side): a delivered EVENT push must NOT consume any queued backlog.
// handleConsume with Count<=0 (the event-ack shape) must skip the consume — a
// 0→1 bump here would drop a real queued message the event never delivered.
func TestHandleConsume_ZeroCountDoesNotConsumeBacklog(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()

	tid := int64(914)
	key := MakeRouteKey("telegram", -100, &tid)
	qrk := queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &tid}
	const n = 3
	for i := int64(1); i <= n; i++ {
		_ = b.Queue.Append(qrk, &c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: i, Text: "m", Timestamp: time.Now()})
	}

	w := newRouteWorker(context.Background(), key, time.Hour, b)
	defer w.Stop()

	// A zero-covered ack (the event shape) must consume nothing.
	w.handleConsume(context.Background(), &ConsumeJob{MessageID: 99, Count: 0})

	if got, _ := b.Queue.Pending(qrk); got != n {
		t.Fatalf("event/zero-covered ack consumed backlog; pending=%d, want %d (all still queued)", got, n)
	}
}

// C1 (broker side, end-to-end through the ack handler): a live EVENT delivered
// while N backlog messages are queued must leave all N still queued. The adapter
// guard means an event push is never acked; even if an older adapter did ack with
// Count=0 (the event's Covered), handleInboundDelivered + handleConsume drop it.
func TestHandleInboundDelivered_EventAckLeavesBacklogIntact(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()

	tid := int64(914)
	key := MakeRouteKey("telegram", -100, &tid)
	qrk := queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &tid}
	const n = 4
	for i := int64(1); i <= n; i++ {
		_ = b.Queue.Append(qrk, &c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: i, Text: "m", Timestamp: time.Now()})
	}
	stub := claimedHolder(t, b, key)
	bindOutputRouteForTest(stub, &key)
	confirmOutputRouteForTest(stub) // confirmed claim, so the Count=0 no-op is proven by the Count<1 branch, not the §5 tripwire

	// An event push acked with Count=0 (its Covered) — must be a no-op consume.
	raw, _ := json.Marshal(ipc.InboundDeliveredMsg{Op: ipc.OpInboundDelivered, UpdateID: 50, OK: true, Count: 0})
	b.handleInboundDelivered(stub, raw)

	// Give any (incorrectly) submitted JobConsume a chance to run, then assert
	// nothing was consumed.
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if got, _ := b.Queue.Pending(qrk); got != n {
			t.Fatalf("event ack consumed backlog; pending dropped to %d, want %d", got, n)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got, _ := b.Queue.Pending(qrk); got != n {
		t.Fatalf("after event ack, pending=%d, want %d (no backlog message lost)", got, n)
	}
}

// C1 (forwardOrFallback): an EVENT pushed to a live claimed holder must be
// stamped Covered=0 on the wire (an event is never queued, so it covers zero
// stored lines). A merged text push covers its appended lines; an event covers 0.
func TestForwardOrFallback_EventStampsCoveredZero(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	mf := mfWithTelegram()
	fc := &fakeChannel{}
	b := brokerWithChannel(t, mf, fc)
	defer b.Shutdown()

	tid := int64(914)
	key := MakeRouteKey("telegram", -100, &tid)

	// A live holder with a real conn so forwardOrFallback takes the claimed branch
	// and writes the InboundMsg we can read off the wire.
	agent, brokerSide := newConnPair(t)
	stub := &Stub{CLI: "claude", PID: 1, ConnID: 7, Conn: brokerSide}
	b.Routes.Claim(key, stub)

	w := newRouteWorker(context.Background(), key, time.Hour, b)
	defer w.Stop()

	event := &c3types.Inbound{
		Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 2200,
		Kind:  c3types.InboundPollResult,
		Event: &c3types.InboundEvent{PollResult: &c3types.PollResult{PollID: "p", IsClosed: true}},
	}
	go w.forwardOrFallback(context.Background(), event, 0)

	raw, err := agent.ReadFrame()
	if err != nil {
		t.Fatalf("read pushed event frame: %v", err)
	}
	var msg ipc.InboundMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		t.Fatal(err)
	}
	if msg.Covered != 0 {
		t.Fatalf("event push Covered = %d, want 0 (events cover zero stored lines)", msg.Covered)
	}
}

// C2: a disk-full Append for message M must NOT poison the dedup set. The first
// (failing) Append must leave M unrecorded so a LATER successful redelivery of M
// IS persisted (not dedup-suppressed and lost), and the offset then advances.
func TestFlushInbounds_AppendFailDoesNotPoisonDedup(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	mf := mfWithTelegram()
	fc := &fakeChannel{}
	b := brokerWithChannel(t, mf, fc)
	defer b.Shutdown()

	tid := int64(914)
	key := MakeRouteKey("telegram", -100, &tid)
	qrk := queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &tid}

	w := newRouteWorker(context.Background(), key, time.Hour, b)
	defer w.Stop()

	// Track which update_ids got marked persisted (the offset-eligibility signal).
	var persisted []int64
	b.SetPersistedCallback("telegram", func(in *c3types.Inbound) { persisted = append(persisted, in.MessageID) })

	// Force the FIRST Append to fail deterministically: build a store, then remove
	// its directory out from under it so Append's OpenFile(O_CREATE) fails. Swap
	// back to the working store for the redelivery.
	good := b.Queue
	brokenDir := t.TempDir()
	brokenStore, err := queue.NewStore(brokenDir)
	if err != nil {
		t.Fatal(err)
	}
	if rmErr := os.RemoveAll(brokenDir); rmErr != nil {
		t.Fatalf("setup: remove broken dir: %v", rmErr)
	}
	b.Queue = brokenStore

	in := &c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 77, Text: "hi", Timestamp: time.Now()}
	w.flushInbounds(context.Background(), []*c3types.Inbound{in})

	if len(persisted) != 0 {
		t.Fatalf("failed Append must NOT markPersisted; persisted=%v, want none", persisted)
	}

	// Restore a working store and redeliver the SAME message_id. It must NOT be
	// dedup-suppressed (the failed Append never recorded it) — it must persist now.
	b.Queue = good
	in2 := &c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 77, Text: "hi", Timestamp: time.Now()}
	w.flushInbounds(context.Background(), []*c3types.Inbound{in2})

	if got, _ := b.Queue.Pending(qrk); got != 1 {
		t.Fatalf("redelivery after a failed Append must persist; pending=%d, want 1 (message not lost)", got)
	}
	if len(persisted) != 1 || persisted[0] != 77 {
		t.Fatalf("redelivery must markPersisted update 77; persisted=%v", persisted)
	}
}

// C3: a dedup-SKIP must still markPersisted so the redelivery's update_id is
// MarkDone'd and the contiguous-prefix offset advances over BOTH the original and
// the redelivery — never wedging. Feed the same message_id twice; the second is a
// dedup-skip; assert the message is stored ONCE and BOTH update_ids were marked.
func TestFlushInbounds_DedupSkipMarksPersisted(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()

	tid := int64(914)
	key := MakeRouteKey("telegram", -100, &tid)
	qrk := queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &tid}
	w := newRouteWorker(context.Background(), key, time.Hour, b)
	defer w.Stop()

	var marked int
	b.SetPersistedCallback("telegram", func(in *c3types.Inbound) { marked++ })

	first := &c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 8, Text: "hi", Timestamp: time.Now()}
	w.flushInbounds(context.Background(), []*c3types.Inbound{first})
	// Redelivery (same message_id) — a dedup-skip.
	redeliver := &c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 8, Text: "hi", Timestamp: time.Now()}
	w.flushInbounds(context.Background(), []*c3types.Inbound{redeliver})

	if got, _ := b.Queue.Pending(qrk); got != 1 {
		t.Fatalf("dedup-skip must store the message ONCE; pending=%d, want 1", got)
	}
	// markPersisted must fire for BOTH deliveries: the first (real Append) AND the
	// dedup-skip (so its update_id is MarkDone'd and the offset doesn't stall).
	if marked != 2 {
		t.Fatalf("markPersisted fired %d times; want 2 (real Append + dedup-skip), else the redelivery's update_id strands the offset", marked)
	}
}

// Item 1 (worker side): on a durable Append FAILURE, flushInbounds must fire the
// persist-FAILED callback (so the telegram channel evicts the poll-side dedup and
// the held offset's redelivery genuinely retries) and must NOT fire the persist
// (success) callback (the offset must HOLD — loss-free).
func TestFlushInbounds_AppendFailNotifiesPersistFailed(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()

	tid := int64(914)
	key := MakeRouteKey("telegram", -100, &tid)
	w := newRouteWorker(context.Background(), key, time.Hour, b)
	defer w.Stop()

	var persisted, failed []int64
	b.SetPersistedCallback("telegram", func(in *c3types.Inbound) { persisted = append(persisted, in.MessageID) })
	b.SetPersistFailedCallback("telegram", func(in *c3types.Inbound) { failed = append(failed, in.MessageID) })

	// Force the Append to fail: a store whose backing dir was removed.
	brokenDir := t.TempDir()
	brokenStore, err := queue.NewStore(brokenDir)
	if err != nil {
		t.Fatal(err)
	}
	if rmErr := os.RemoveAll(brokenDir); rmErr != nil {
		t.Fatalf("setup: remove broken dir: %v", rmErr)
	}
	b.Queue = brokenStore

	in := &c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 77, Text: "hi", Timestamp: time.Now()}
	w.flushInbounds(context.Background(), []*c3types.Inbound{in})

	if len(persisted) != 0 {
		t.Fatalf("a failed Append must NOT fire the persist(success) callback; persisted=%v", persisted)
	}
	if len(failed) != 1 || failed[0] != 77 {
		t.Fatalf("a failed Append must fire the persist-FAILED callback for msg 77; failed=%v", failed)
	}
}

// Queue-disabled intake holds offsets and completes only the staged association.
func TestFlushInbounds_NilQueueNeverMarksPersisted(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()

	// Disable the durable queue (simulate the init-failed degrade).
	b.Queue = nil

	tid := int64(914)
	key := MakeRouteKey("telegram", -100, &tid)
	w := newRouteWorker(context.Background(), key, time.Hour, b)
	defer w.Stop()

	var marked, failed, frozen []int64
	b.SetPersistedCallback("telegram", func(in *c3types.Inbound) { marked = append(marked, in.MessageID) })
	b.SetPersistFailedCallback("telegram", func(in *c3types.Inbound) { failed = append(failed, in.MessageID) })
	NewBrokerHost(b, "telegram").SetPersistFrozenCallback(func(in *c3types.Inbound) { frozen = append(frozen, in.MessageID) })
	NewBrokerHost(b, "web").SetPersistFrozenCallback(func(*c3types.Inbound) { t.Error("Telegram intake notified web") })

	batch := []*c3types.Inbound{
		{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 10, Text: "a", Timestamp: time.Now()},
		{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 11, Text: "b", Timestamp: time.Now()},
	}
	w.flushInbounds(context.Background(), batch)

	if len(marked) != 0 || len(failed) != 0 {
		t.Fatalf("nil-Queue must neither acknowledge nor forget dedup; persisted=%v failed=%v", marked, failed)
	}
	if len(frozen) != 2 || frozen[0] != 10 || frozen[1] != 11 {
		t.Fatalf("nil-Queue must complete each staged association; frozen=%v, want [10 11]", frozen)
	}
}

// I5: a batch mixing one NEW + one ALREADY-SEEN message must yield Covered=1
// (only the new line was appended), not 2. The merged push's Covered is the count
// of ACTUAL successful Appends — so the Claude ack consumes exactly 1.
func TestFlushInbounds_MixedBatchCoveredCountsActualAppends(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	mf := mfWithTelegram()
	cc := mf.Channels["telegram"]
	cc.DebounceMS = 100
	mf.Channels["telegram"] = cc
	fc := &fakeChannel{}
	b := brokerWithChannel(t, mf, fc)
	defer b.Shutdown()

	tid := int64(914)
	key := MakeRouteKey("telegram", -100, &tid)
	qrk := queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &tid}

	// A live holder with a real conn so forwardOrFallback writes the merged push.
	agent, brokerSide := newConnPair(t)
	stub := &Stub{CLI: "claude", PID: 1, ConnID: 7, Conn: brokerSide}
	b.Routes.Claim(key, stub)

	// Install the worker in the pool so the later handler-submitted consume
	// reaches the SAME worker that recorded this push's covered identities.
	b.Workers.mu.Lock()
	w := b.Workers.spawnLocked(key)
	b.Workers.mu.Unlock()

	// Pre-seed msg 1 as already-seen by appending+recording it (simulate a prior
	// delivery). Feed a batch [1 (seen), 2 (new)]: only 2 is appended → Covered=1.
	w.dedup.record(1)
	_ = b.Queue.Append(qrk, &c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 1, Text: "old", Timestamp: time.Now()})

	for _, in := range []*c3types.Inbound{
		{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 1, Text: "dup", Timestamp: time.Now()},
		{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 2, Text: "new", Timestamp: time.Now()},
	} {
		if !w.Submit(Job{Kind: JobInbound, Inbound: in}) {
			t.Fatal("submit inbound batch")
		}
	}

	raw, err := agent.ReadFrame()
	if err != nil {
		t.Fatalf("read merged push: %v", err)
	}
	var msg ipc.InboundMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		t.Fatal(err)
	}
	if msg.Covered != 1 {
		t.Fatalf("mixed batch (1 new + 1 already-seen) Covered = %d, want 1 (only the new line appended)", msg.Covered)
	}
	if msg.Inbound.Text != "new" {
		t.Fatalf("mixed batch pushed Text = %q, want %q (dedup-suppressed replay must not be pushed live)", msg.Inbound.Text, "new")
	}

	// And the ack of Count=1 must consume exactly one (the new line + the pre-seed
	// = 2 queued; consuming 1 leaves 1).
	bindOutputRouteForTest(stub, &key)
	confirmOutputRouteForTest(stub) // live-push ack consume requires a confirmed claim (§5 tripwire)
	ackRaw, _ := json.Marshal(ipc.InboundDeliveredMsg{Op: ipc.OpInboundDelivered, UpdateID: 2, OK: true, Count: msg.Covered})
	b.handleInboundDelivered(stub, ackRaw)
	deadline := time.Now().Add(2 * time.Second)
	for {
		if n, _ := b.Queue.Pending(qrk); n == 1 {
			break
		}
		if time.Now().After(deadline) {
			n, _ := b.Queue.Pending(qrk)
			t.Fatalf("ack(Count=1) should consume exactly 1; pending=%d, want 1", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestFlushInbounds_SuppressedAndFailedAppendsNotPushedLive(t *testing.T) {
	queueDir := t.TempDir()
	t.Setenv("C3_QUEUE_DIR", queueDir)
	fc := &fakeChannel{}
	b := brokerWithChannel(t, mfWithTelegram(), fc)
	defer b.Shutdown()

	tid := int64(914)
	key := MakeRouteKey("telegram", -100, &tid)
	qrk := queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &tid}
	_, pushes := liveHolderFrames(t, b, key)
	w := newRouteWorker(context.Background(), key, time.Hour, b)
	defer w.Stop()

	// 1) Pure dedup-suppressed replay must not push live.
	w.dedup.record(10)
	w.flushInbounds(context.Background(), []*c3types.Inbound{
		{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 10, Text: "replay", Timestamp: time.Now()},
	})
	// 2) Failed durable append (simulated by blocking the route file with a dir)
	// must not push live either.
	routeFile := filepath.Join(queueDir, qrk.File()+".jsonl")
	if err := os.Mkdir(routeFile, 0700); err != nil {
		t.Fatal(err)
	}
	w.flushInbounds(context.Background(), []*c3types.Inbound{
		{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 11, Text: "disk-full", Timestamp: time.Now()},
	})
	if err := os.Remove(routeFile); err != nil {
		t.Fatal(err)
	}

	// Follow with a normal message; it must be the very first frame received.
	w.flushInbounds(context.Background(), []*c3types.Inbound{
		{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 12, Text: "after", Timestamp: time.Now()},
	})
	got := waitInboundPush(t, pushes)
	if got.Inbound.Text != "after" {
		t.Fatalf("first pushed frame = %q (covered=%d); want %q — suppressed/failed message was pushed live",
			got.Inbound.Text, got.Covered, "after")
	}
}

func TestFlushInbounds_MergedPresentationNeverPersists(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()

	topicID := int64(914)
	key := MakeRouteKey("telegram", -100, &topicID)
	holder, pushes := liveHolderFrames(t, b, key)
	w := newRouteWorker(context.Background(), key, time.Hour, b)
	defer w.Stop()

	firstOrigin := &c3types.ForwardOrigin{Kind: "user", Name: "Forwarded Alice"}
	secondOrigin := &c3types.ForwardOrigin{Kind: "channel", Name: "News Desk"}
	batch := []*c3types.Inbound{
		{
			Channel: "telegram", ChatID: -100, TopicID: &topicID, MessageID: 901, Text: "first", Timestamp: time.Now(),
			MediaGroupID: "album-7", ForwardOrigin: firstOrigin,
			Attachments: []c3types.Attachment{{Kind: "photo", FileID: "photo-901"}},
		},
		{
			Channel: "telegram", ChatID: -100, TopicID: &topicID, MessageID: 902, Text: "second", Timestamp: time.Now(),
			ForwardOrigin: secondOrigin,
			Attachments:   []c3types.Attachment{{Kind: "document", FileID: "document-902"}},
		},
	}

	w.flushInbounds(context.Background(), batch)
	push := waitInboundPush(t, pushes)
	if push.Inbound.Text != "first\nsecond" {
		t.Fatalf("merged wire Text = %q, want byte-identical newline join", push.Inbound.Text)
	}
	if len(push.Inbound.Merged) != 2 {
		t.Fatalf("live push Merged count = %d, want 2", len(push.Inbound.Merged))
	}
	if got := []int64{push.Inbound.Attachments[0].SourceMessageID, push.Inbound.Attachments[1].SourceMessageID}; got[0] != 901 || got[1] != 902 {
		t.Fatalf("live attachment source ids = %v, want [901 902]", got)
	}

	rows, err := b.Queue.Peek(queueRouteKey(key), -1)
	if err != nil {
		t.Fatalf("peek stored rows: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("stored row count = %d, want 2", len(rows))
	}
	if rows[0].MediaGroupID != "album-7" || rows[0].ForwardOrigin == nil || *rows[0].ForwardOrigin != *firstOrigin {
		t.Fatalf("first stored row lost ingest provenance: %+v", rows[0])
	}
	if rows[1].ForwardOrigin == nil || *rows[1].ForwardOrigin != *secondOrigin {
		t.Fatalf("second stored row lost forward provenance: %+v", rows[1])
	}
	for i, row := range rows {
		if len(row.Merged) != 0 {
			t.Errorf("stored row %d leaked Merged: %+v", i, row.Merged)
		}
		for _, attachment := range row.Attachments {
			if attachment.SourceMessageID != 0 {
				t.Errorf("stored row %d attachment leaked SourceMessageID: %+v", i, attachment)
			}
		}
	}

	// Do not process an OpInboundDelivered ack: the holder dies after the live
	// write but before proving it handled the turn. The next delivery's confirmed-
	// death sweep must preserve the two original discrete rows exactly once,
	// never append a duplicate or the merged presentation sent over IPC.
	holder.MarkDisconnected()
	holder.PID = deadPID(t)
	deathProbe := &c3types.Inbound{
		Channel: "telegram", ChatID: -100, TopicID: &topicID, MessageID: 999,
		Kind: c3types.InboundPollResult,
		Event: &c3types.InboundEvent{
			PollResult: &c3types.PollResult{PollID: "death-probe", IsClosed: true},
		},
	}
	w.forwardOrFallback(context.Background(), deathProbe, 0)

	recovered, err := b.Queue.Peek(queueRouteKey(key), -1)
	if err != nil {
		t.Fatalf("peek rows after holder death: %v", err)
	}
	if len(recovered) != 2 {
		t.Fatalf("rows after pending-ack recovery = %d, want 2 unchanged durable rows: %+v", len(recovered), recovered)
	}
	if !reflect.DeepEqual(recovered, rows) {
		t.Fatalf("recovery changed the discrete originals: %+v", recovered)
	}
	for i, row := range recovered {
		if len(row.Merged) != 0 {
			t.Errorf("re-queued row %d leaked Merged: %+v", i, row.Merged)
		}
		for _, attachment := range row.Attachments {
			if attachment.SourceMessageID != 0 {
				t.Errorf("re-queued row %d attachment leaked SourceMessageID: %+v", i, attachment)
			}
		}
	}
}

func TestForwardOrFallbackCovering_AppendFallbackPersistsDiscreteSources(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()

	topicID := int64(914)
	key := MakeRouteKey("telegram", -100, &topicID)
	w := newRouteWorker(context.Background(), key, time.Hour, b)
	defer w.Stop()
	sources := []*c3types.Inbound{
		{
			Channel: "telegram", ChatID: -100, TopicID: &topicID, MessageID: 701, Text: "first", Timestamp: time.Now(),
			Attachments: []c3types.Attachment{{Kind: "photo", FileID: "P701"}},
		},
		{
			Channel: "telegram", ChatID: -100, TopicID: &topicID, MessageID: 702, Text: "second", Timestamp: time.Now(),
			Attachments: []c3types.Attachment{{Kind: "document", FileID: "D702"}},
		},
	}
	presentation := mergeBatch(sources)

	// An exact empty covered-ID set is the transient-all-appends-failed shape.
	// With no holder, append-if-absent must retry each discrete source rather than
	// persisting the merged presentation copy.
	w.forwardOrFallbackCovering(context.Background(), presentation, sources, 0, nil, true)

	rows, err := b.Queue.Peek(queueRouteKey(key), -1)
	if err != nil {
		t.Fatalf("Peek: %v", err)
	}
	if len(rows) != 2 || rows[0].MessageID != 701 || rows[1].MessageID != 702 {
		t.Fatalf("append fallback rows = %+v, want discrete messages 701 and 702", rows)
	}
	for i, row := range rows {
		if len(row.Merged) != 0 || len(row.Attachments) != 1 || row.Attachments[0].SourceMessageID != 0 {
			t.Errorf("append fallback row %d leaked merged presentation: %+v", i, row)
		}
	}
}

// I7: per-topic /status uses the owning worker, without an off-worker file
// read. With no active attempt exclusions, its count agrees with StatusFor.
func TestStatusForTopic_UsesIndexNotFiles(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()

	tid := int64(914)
	qrk := queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &tid}
	_ = b.Queue.Append(qrk, &c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 1, Text: "x", Timestamp: time.Now().Add(-2 * time.Hour)})

	out := b.statusForTopic("telegram", -100, &tid)
	if want := "1 queued"; !strings.Contains(out, want) {
		t.Fatalf("statusForTopic = %q, want it to contain %q (from the index)", out, want)
	}

	// StatusFor (the index read) must agree with the appended count.
	if st := b.Queue.StatusFor(qrk); st.Pending != 1 {
		t.Fatalf("StatusFor.Pending = %d, want 1 (index-backed)", st.Pending)
	}
}

// I7: the attach backlog summary comes from ONE worker job (JobBacklog) that
// returns the total + preview atomically — exercised via backlogSummary.
func TestBacklogSummary_AtomicViaWorkerJob(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()

	tid := int64(914)
	key := MakeRouteKey("telegram", -100, &tid)
	qrk := queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &tid}
	for i := int64(1); i <= 5; i++ {
		_ = b.Queue.Append(qrk, &c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: i, Text: "m", Timestamp: time.Now()})
	}

	count, items := b.backlogSummary(key)
	if count != 5 {
		t.Fatalf("backlog total = %d, want 5", count)
	}
	if len(items) != backlogSummaryMax {
		t.Fatalf("backlog preview has %d items, want %d (capped)", len(items), backlogSummaryMax)
	}
	if items[0].MessageID != 1 {
		t.Fatalf("backlog preview must be oldest-first; first id = %d, want 1", items[0].MessageID)
	}

	// The backlog read is a PEEK — it must not have consumed anything.
	if n, _ := b.Queue.Pending(qrk); n != 5 {
		t.Fatalf("backlog summary must not consume; pending=%d, want 5", n)
	}
}

// The "ALSO" item: handleInboundDelivered surfaces a dropped consume. We can't
// easily force a full worker queue here, but we CAN assert the happy path still
// dispatches the consume (the !ok branch only logs). This guards that the Submit
// return value is consulted (it compiles + runs through the ok branch).
func TestHandleInboundDelivered_DispatchesConsume(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()

	tid := int64(914)
	key := MakeRouteKey("telegram", -100, &tid)
	qrk := queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &tid}
	recordID, err := b.Queue.AppendTracked(qrk, &c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: &tid, MessageID: 1, Text: "m", Timestamp: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	stub := claimedHolder(t, b, key)
	bindOutputRouteForTest(stub, &key)
	confirmOutputRouteForTest(stub) // live-push ack consume requires a confirmed claim (§5 tripwire)
	b.Workers.mu.Lock()
	w := b.Workers.spawnLocked(key)
	b.Workers.mu.Unlock()
	w.recordCoveredByPush(1, "", []string{recordID})
	// The other half of the synthetic push: the ack is routed by the route the
	// push went out on, recorded on the stub at push time (see Stub.pushRoutes).
	// Without it this fabricated ack matches no push and consumes nothing.
	stub.RecordPushRoute(1, "", key)

	raw, _ := json.Marshal(ipc.InboundDeliveredMsg{Op: ipc.OpInboundDelivered, UpdateID: 1, OK: true, Count: 1})
	b.handleInboundDelivered(stub, raw)

	deadline := time.Now().Add(2 * time.Second)
	for {
		if n, _ := b.Queue.Pending(qrk); n == 0 {
			break
		}
		if time.Now().After(deadline) {
			n, _ := b.Queue.Pending(qrk)
			t.Fatalf("ack(Count=1) should consume the single queued line; pending=%d, want 0", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
