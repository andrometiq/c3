package broker

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// protoLogBuf is a goroutine-safe log sink. The broker's goroutines (HandleConn,
// notices) keep logging while a test reads, so a plain bytes.Buffer would race.
type protoLogBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *protoLogBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *protoLogBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *protoLogBuf) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

// captureProtoLog redirects the default logger to a goroutine-safe buffer for
// the duration of the test and returns a reader for it.
func captureProtoLog(t *testing.T) *protoLogBuf {
	t.Helper()
	lb := &protoLogBuf{}
	oldOut, oldFlags := log.Writer(), log.Flags()
	log.SetOutput(lb)
	log.SetFlags(0)
	t.Cleanup(func() {
		log.SetOutput(oldOut)
		log.SetFlags(oldFlags)
	})
	return lb
}

func mappingsWithTopic() *mappings.MappingsFile {
	mf := emptyMappings()
	mf.Channels["telegram"] = mappings.ChannelConfig{
		DefaultGroup: "main",
		Groups:       map[string]mappings.GroupConfig{"main": {ChatID: -100}},
		Topics: []mappings.Topic{
			{ChatID: -100, TopicID: 281, Name: "c3", Group: "main"},
		},
	}
	return mf
}

// A newer/older adapter is warned and the connection remains live for safe
// operations. State changes are covered separately below.
func TestHello_ProtocolMismatch_WarnsAndKeepsSafeOpsLive(t *testing.T) {
	lb := captureProtoLog(t)
	peer, done := runHandlerWithPeer(t, mappingsWithTopic())
	defer done()

	peerVersion := ipc.ProtocolVersion + 1
	if err := peer.WriteJSON(ipc.HelloMsg{Build: "test",
		Op: ipc.OpHello, CLI: "claude", PID: 4242, CWD: "/x",
		ProtocolVersion: peerVersion,
	}); err != nil {
		t.Fatal(err)
	}

	raw, err := peer.ReadFrame()
	if err != nil {
		t.Fatalf("no reply to a version-mismatched hello: %v", err)
	}
	op, err := ipc.PeekOp(raw)
	if err != nil {
		t.Fatal(err)
	}
	if op == ipc.OpError {
		t.Fatalf("broker REFUSED a version mismatch (sent %s) — it must warn and continue: %s", op, raw)
	}
	var ack ipc.HelloAckMsg
	if err := json.Unmarshal(raw, &ack); err != nil {
		t.Fatal(err)
	}
	if ack.Op != ipc.OpHelloAck {
		t.Fatalf("op=%q, want hello_ack", ack.Op)
	}
	if ack.ConnID == 0 {
		t.Error("ConnID should be assigned — the stub must be registered despite the mismatch")
	}
	if ack.ProtocolVersion != ipc.ProtocolVersion {
		t.Errorf("ack.ProtocolVersion = %d, want %d (broker must stamp its own version)",
			ack.ProtocolVersion, ipc.ProtocolVersion)
	}

	out := lb.String()
	if !strings.Contains(out, "PROTOCOL VERSION MISMATCH") {
		t.Errorf("no mismatch warning logged; log was:\n%s", out)
	}
	for _, want := range []string{
		"v" + strconv.Itoa(peerVersion),         // the peer's version
		"v" + strconv.Itoa(ipc.ProtocolVersion), // ours
		"cli=claude",
		"pid=4242",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("warning does not name %q; log was:\n%s", want, out)
		}
	}

	// The load-bearing assertion: the connection is LIVE, not just un-refused.
	if err := peer.WriteJSON(ipc.ListTopicsReq{Op: ipc.OpListTopics}); err != nil {
		t.Fatalf("write on a mismatched connection failed: %v", err)
	}
	raw, err = peer.ReadFrame()
	if err != nil {
		t.Fatalf("mismatched connection was closed instead of served: %v", err)
	}
	var resp ipc.TopicsListMsg
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Op != ipc.OpTopicsList || len(resp.Topics) != 1 || resp.Topics[0].Name != "c3" {
		t.Errorf("post-mismatch op not served correctly: %+v", resp)
	}
}

func TestProtocolMismatch_RefusesDestructiveAndOwnershipChangingOps(t *testing.T) {
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()

	tidA, tidB := int64(281), int64(412)
	keyA := MakeRouteKey("telegram", -100, &tidA)
	pid, cwd := os.Getpid(), "/work"

	// Seed a live claim on a disconnected prior stub. The mismatched hello below
	// takes the real reconnect path and inherits this claim, proving the gate
	// protects already-owned state rather than merely refusing a fresh attach.
	old := b.Stubs.Register("claude", pid, cwd, nil)
	if _, ok := b.Routes.Claim(keyA, old); !ok {
		t.Fatal("seed claim")
	}
	bindOutputRouteForTest(old, &keyA)
	confirmOutputRouteForTest(old)

	qrk := queueRouteKey(keyA)
	if err := b.Queue.Append(qrk, &c3types.Inbound{
		Channel: "telegram", ChatID: -100, TopicID: &tidA,
		MessageID: 7, Text: "must remain durable", Timestamp: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	peer, done := peerPair(t, b)
	defer done()
	peerVersion := ipc.CompatibleProtocolMax + 1
	if err := peer.WriteJSON(ipc.HelloMsg{Build: "test",
		Op: ipc.OpHello, CLI: "claude", PID: pid, CWD: cwd,
		ProtocolVersion: peerVersion,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.ReadFrame(); err != nil {
		t.Fatal(err)
	}
	holder, claimed := b.Routes.Holder(keyA)
	if !claimed || holder == old {
		t.Fatal("setup: mismatched reconnect did not inherit the existing claim")
	}
	if got := holder.PeerProtocolVersion(); got != peerVersion {
		t.Fatalf("stub forgot the observed dialect: got v%d, want v%d", got, peerVersion)
	}

	// Safe peek remains live.
	if err := peer.WriteJSON(ipc.FetchQueueReq{Op: ipc.OpFetchQueue, ID: "peek", Limit: 1, Ack: false}); err != nil {
		t.Fatal(err)
	}
	raw, err := peer.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var peek ipc.FetchQueueResp
	if err := json.Unmarshal(raw, &peek); err != nil {
		t.Fatal(err)
	}
	if peek.Err != "" || len(peek.Messages) != 1 {
		t.Fatalf("safe fetch_queue(ack=false) was not served on mismatched connection: %+v", peek)
	}

	// Destructive fetch is refused before the worker can consume, in one step or in two.
	for _, req := range []any{
		ipc.FetchQueueReq{Op: ipc.OpFetchQueue, ID: "drain", Limit: 1, Ack: true},
		ipc.FetchQueueReq{Op: ipc.OpFetchQueue, ID: "look", Limit: 1, Identities: true},
		ipc.FetchTakeMsg{Op: ipc.OpFetchTake, Members: []ipc.FetchReceiptMember{{RecordID: "row"}}},
	} {
		if err := peer.WriteJSON(req); err != nil {
			t.Fatal(err)
		}
		raw, err = peer.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		var drain ipc.FetchQueueResp
		if err := json.Unmarshal(raw, &drain); err != nil {
			t.Fatal(err)
		}
		if drain.Err == "" {
			t.Fatalf("%+v executed under incompatible protocol v%d", req, peerVersion)
		}
	}
	if n, _ := b.Queue.Pending(qrk); n != 1 {
		t.Fatalf("incompatible destructive fetch consumed the queue; pending=%d, want 1", n)
	}

	// Plant a genuine live-push correlation; an incompatible delivered ack still
	// must not consume it.
	b.Workers.mu.Lock()
	w := b.Workers.spawnLocked(keyA)
	b.Workers.mu.Unlock()
	w.recordCoveredByPush(7, "token-7", []string{"record-7"})
	holder.RecordPushRoute(7, "token-7", keyA)
	if err := peer.WriteJSON(ipc.InboundDeliveredMsg{
		Op: ipc.OpInboundDelivered, UpdateID: 7, OK: true, Count: 1, DeliveryToken: "token-7",
	}); err != nil {
		t.Fatal(err)
	}
	raw, err = peer.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var refused ipc.ErrorMsg
	if json.Unmarshal(raw, &refused) != nil || refused.Op != ipc.OpError {
		t.Fatalf("incompatible inbound_delivered was not refused: %s", raw)
	}
	if n, _ := b.Queue.Pending(qrk); n != 1 {
		t.Fatalf("incompatible inbound_delivered consumed the queue; pending=%d, want 1", n)
	}

	// Retranscribe is not a read-only operation: a successful call can rewrite
	// the queued record's durable Text. Refuse it before the STT callback runs.
	sttCalled := false
	b.Plugins.OnVoiceReceived(func(context.Context, c3types.VoicePayload) (string, error) {
		sttCalled = true
		return "replacement", nil
	})
	if err := peer.WriteJSON(ipc.RetranscribeReq{
		Op: ipc.OpRetranscribe, ID: "retry-voice", FileID: "voice-7", MessageID: 7,
	}); err != nil {
		t.Fatal(err)
	}
	raw, err = peer.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var retranscribed ipc.RetranscribeResp
	if json.Unmarshal(raw, &retranscribed) != nil || retranscribed.ID != "retry-voice" || retranscribed.Err == "" {
		t.Fatalf("incompatible retranscribe was not refused with its request ID: %s", raw)
	}
	if sttCalled {
		t.Fatal("incompatible retranscribe reached the STT callback")
	}
	queued, err := b.Queue.Peek(qrk, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(queued) != 1 || queued[0].Text != "must remain durable" {
		t.Fatalf("incompatible retranscribe changed durable queue state: %+v", queued)
	}

	// Attach/recover/release are all ownership changes and must leave A held.
	if err := peer.WriteJSON(ipc.AttachReq{
		Op: ipc.OpAttach, ChatID: -200, TopicID: &tidB, Group: "work", CWD: cwd,
	}); err != nil {
		t.Fatal(err)
	}
	raw, err = peer.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var attached ipc.AttachedMsg
	if json.Unmarshal(raw, &attached) != nil || attached.OK {
		t.Fatalf("incompatible attach changed ownership: %s", raw)
	}

	if err := peer.WriteJSON(ipc.RecoverSessionReq{
		Op: ipc.OpRecoverSession, StableSessionID: "session-1", CWD: cwd,
	}); err != nil {
		t.Fatal(err)
	}
	raw, err = peer.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var recovered ipc.RecoverSessionResp
	if json.Unmarshal(raw, &recovered) != nil || recovered.Err == "" {
		t.Fatalf("incompatible recover_session was not refused: %s", raw)
	}

	if err := peer.WriteJSON(ipc.ReleaseReq{Op: ipc.OpRelease}); err != nil {
		t.Fatal(err)
	}
	raw, err = peer.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	if json.Unmarshal(raw, &refused) != nil || refused.Op != ipc.OpError {
		t.Fatalf("incompatible release was not refused: %s", raw)
	}
	if got := holder.OutputRoute(); got == nil || *got != keyA {
		t.Fatalf("incompatible ownership op changed the inherited route: got %v, want %v", got, keyA)
	}
}

// An adapter from before this field existed omits protocol_version entirely.
// That is version 1 by definition: no warning, no error, business as usual.
func TestHello_AbsentProtocolVersion_MeansV1_NoWarning(t *testing.T) {
	lb := captureProtoLog(t)
	peer, done := runHandlerWithPeer(t, mappingsWithTopic())
	defer done()

	// Marshal by hand to be certain the key is absent from the wire, exactly as
	// an older build would send it.
	legacy := []byte(`{"op":"hello","cli":"claude","pid":7,"cwd":"/x"}`)
	if bytes.Contains(legacy, []byte("protocol_version")) {
		t.Fatal("fixture must not carry protocol_version")
	}
	// json.RawMessage marshals verbatim, so this hits the wire byte-for-byte.
	if err := peer.WriteJSON(json.RawMessage(legacy)); err != nil {
		t.Fatal(err)
	}

	raw, err := peer.ReadFrame()
	if err != nil {
		t.Fatalf("legacy hello got no ack: %v", err)
	}
	var ack ipc.HelloAckMsg
	if err := json.Unmarshal(raw, &ack); err != nil {
		t.Fatal(err)
	}
	if ack.Op != ipc.OpHelloAck || ack.ConnID == 0 {
		t.Fatalf("legacy hello not accepted: %+v", ack)
	}
	if ack.ProtocolVersion != ipc.ProtocolVersion {
		t.Errorf("ack.ProtocolVersion = %d, want %d", ack.ProtocolVersion, ipc.ProtocolVersion)
	}
	if out := lb.String(); strings.Contains(out, "PROTOCOL VERSION MISMATCH") {
		t.Errorf("absent protocol_version must NOT warn (absence == v1); log was:\n%s", out)
	}
}

// The matching case: an adapter of the same build states its version explicitly
// and gets no warning.
func TestHello_MatchingProtocolVersion_NoWarning(t *testing.T) {
	lb := captureProtoLog(t)
	peer, done := runHandlerWithPeer(t, mappingsWithTopic())
	defer done()

	if err := peer.WriteJSON(ipc.HelloMsg{Build: "test",
		Op: ipc.OpHello, CLI: "codex", PID: 9, CWD: "/x",
		ProtocolVersion: ipc.ProtocolVersion,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.ReadFrame(); err != nil {
		t.Fatal(err)
	}
	if out := lb.String(); strings.Contains(out, "PROTOCOL VERSION MISMATCH") {
		t.Errorf("same-version hello must not warn; log was:\n%s", out)
	}
}
