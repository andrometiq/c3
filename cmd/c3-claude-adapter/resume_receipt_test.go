//go:build linux || darwin

package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/queue"
	"github.com/Andrometiq/c3/internal/sessionhandoff"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// resumedSession models a host started fresh as conversation A that then ran
// an in-process /resume of conversation B: the hook rewrites only B's alias and
// the owner alias, so the exact env key A keeps naming A's transcript.
func resumedSession(t *testing.T) (a *adapter, output *safeBuffer, stale, current string) {
	t.Helper()
	t.Setenv("CLAUDE_CODE_SESSION_ID", "A")
	dir := t.TempDir()
	stale, current = filepath.Join(dir, "A.jsonl"), filepath.Join(dir, "B.jsonl")
	for _, path := range []string{stale, current} {
		if err := os.WriteFile(path, []byte("{}\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	writeOwnerHandoff(t, "A", sessionhandoff.Entry{StableSessionID: "A", TranscriptPath: stale, Source: "startup", UnixNano: 10})
	resumed := sessionhandoff.Entry{StableSessionID: "B", TranscriptPath: current, Source: "resume", UnixNano: 20}
	writeOwnerHandoff(t, "B", resumed)
	writeOwnerHandoff(t, testOwnerKey, resumed)

	a = newAdapter()
	a.ownerKey, a.ownerKeyOK = testOwnerKey, true
	a.initialRenderRoute = ipc.RenderRoute{State: ipc.RenderCapable}
	a.deliveryHostInitialized.Store(true)
	output = &safeBuffer{}
	a.notifyTx = newNotifyTransport(&mcp.IOTransport{Reader: nopCloseReader{strings.NewReader("")}, Writer: nopCloseWriter{output}})
	if _, err := a.notifyTx.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	return a, output, stale, current
}

type channelPush struct {
	token, attempt, messageID, merged string
}

// channelPushes decodes every channel notification the adapter wrote.
func channelPushes(t *testing.T, output *safeBuffer) []channelPush {
	t.Helper()
	var pushes []channelPush
	for _, line := range strings.Split(strings.TrimSpace(string(output.Bytes())), "\n") {
		var notification struct {
			Method string `json:"method"`
			Params struct {
				Meta map[string]string `json:"meta"`
			} `json:"params"`
		}
		if json.Unmarshal([]byte(line), &notification) != nil || notification.Params.Meta["c3_delivery_id"] == "" {
			continue
		}
		meta := notification.Params.Meta
		pushes = append(pushes, channelPush{meta["c3_delivery_id"], meta["c3_attempt"], meta["message_id"], meta["merged_message_ids"]})
	}
	return pushes
}

func appendHostRecord(t *testing.T, path string, record []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write(record); err != nil {
		t.Fatal(err)
	}
}

func hostChannelRecord(push channelPush) []byte {
	raw, _ := json.Marshal(map[string]any{"type": "user", "message": map[string]any{
		"role": "user", "content": `<channel source="c3" c3_attempt="` + push.attempt + `" c3_delivery_id="` + push.token + `">voice</channel>`,
	}})
	return append(raw, '\n')
}

func TestResumedSessionUsesResumedTranscript(t *testing.T) {
	isolateAdapterTest(t)
	a, _, _, current := resumedSession(t)
	if got := a.permissionTranscriptPath(); got != current {
		t.Fatalf("transcript=%q, want resumed %q", got, current)
	}
	entry, ok := a.watchForHandoff(context.Background(), "A", time.Millisecond, 0)
	if !ok || entry.StableSessionID != "B" {
		t.Fatalf("startup recovery resolved %+v, want B", entry)
	}
}

// Live push, fetch ack and a later arrival on one resumed session, through the
// real broker: each member is delivered once and retired by its receipt.
func TestResumedSessionDeliversEachMemberOnce(t *testing.T) {
	isolateAdapterTest(t)
	for _, name := range []string{"C3_QUEUE_DIR", "XDG_CONFIG_HOME"} {
		t.Setenv(name, t.TempDir())
	}
	a, output, stale, current := resumedSession(t)
	b := newTestBroker(t, reconnectSwitchMappings())
	t.Cleanup(b.Shutdown)
	if err := b.RegisterChannel(&reconnectSwitchChannel{}); err != nil {
		t.Fatal(err)
	}
	client, server := net.Pipe()
	t.Cleanup(func() { client.Close() })
	a.Conn = ipc.NewConn(client)
	go b.HandleConn(server)
	ctx, cancel := context.WithCancel(context.Background())
	a.runCtx = ctx
	if err := a.hello(); err != nil {
		t.Fatal(err)
	}
	if !a.deliveryAccepted.Load() || !a.fetchReceiptAccepted() {
		t.Fatal("negotiated channel and fetch receipt modes not accepted")
	}
	stub := b.Stubs.Snapshot()[0]
	topic := int64(281)
	key := broker.MakeRouteKey("telegram", -100, &topic)
	route := queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &topic}
	b.Routes.Claim(key, stub)
	stub.AddRoute(key)
	stub.MarkRouteConfirmed(key)
	stub.SetOutputRoute(key)
	done := make(chan struct{})
	go func() { a.brokerReader(ctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		client.Close()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("reader did not stop")
		}
	})
	staleBefore, err := os.ReadFile(stale)
	if err != nil {
		t.Fatal(err)
	}

	inbound := func(id int64) {
		t.Helper()
		in := &c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: &topic, MessageID: id, Text: "voice", Timestamp: time.Now()}
		if !b.Workers.Submit(key, broker.Job{Kind: broker.JobInbound, Inbound: in}) {
			t.Fatal("worker refused inbound")
		}
	}
	nextPush := func(seen int) channelPush {
		t.Helper()
		waitReadiness(t, "no live push", func() bool { return len(channelPushes(t, output)) > seen })
		return channelPushes(t, output)[seen]
	}
	retired := func(what string) {
		t.Helper()
		waitReadiness(t, what, func() bool { n, _ := b.Queue.Pending(route); return n == 0 })
	}

	// A live push the session received counts as delivered.
	inbound(1)
	first := nextPush(0)
	appendHostRecord(t, current, hostChannelRecord(first))
	retired("live receipt in the resumed transcript did not retire the row")

	// A new arrival is pushed alone, without the delivered member.
	inbound(2)
	second := nextPush(1)
	if second.messageID != "2" || second.merged != "" || second.token == first.token {
		t.Fatalf("second push %+v redelivered earlier members", second)
	}
	appendHostRecord(t, current, hostChannelRecord(second))
	retired("second receipt did not retire the row")

	// An unconfirmed live push leaves its rows queued; fetch_queue ack then
	// retires them, so the next push carries only the new arrival.
	output.fail(io.ErrClosedPipe)
	inbound(3)
	inbound(4)
	peek := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Arguments: json.RawMessage(`{"limit":"all","ack":false}`)}}
	deadline := time.Now().Add(10 * time.Second)
	for {
		result, err := a.toolFetchQueue(ctx, peek)
		if err == nil && !result.IsError && strings.Count(result.Content[0].(*mcp.TextContent).Text, "voice") == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("failed live push did not return both rows to the queue")
		}
		time.Sleep(20 * time.Millisecond)
	}
	request := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Arguments: json.RawMessage(`{"limit":"all","ack":true}`)}}
	request.Params.Meta = map[string]any{"claudecode/toolUseId": "tool-fetch"}
	result, err := a.toolFetchQueue(ctx, request)
	if err != nil || result.IsError {
		t.Fatal(result, err)
	}
	text := result.Content[0].(*mcp.TextContent).Text
	if strings.Count(text, "member ") != 2 {
		t.Fatalf("fetch returned wrong members: %s", text)
	}
	appendHostRecord(t, current, fetchTranscriptResult("tool-fetch", text, false))
	retired("fetch ack receipt did not retire the rows")
	output.fail(nil)
	inbound(5)
	third := nextPush(2)
	if third.messageID != "5" || third.merged != "" {
		t.Fatalf("push after fetch ack %+v redelivered fetched members", third)
	}
	appendHostRecord(t, current, hostChannelRecord(third))
	retired("third receipt did not retire the row")

	if pushes := channelPushes(t, output); len(pushes) != 3 {
		t.Fatalf("pushes=%+v, want each message delivered once", pushes)
	}
	staleAfter, err := os.ReadFile(stale)
	if err != nil {
		t.Fatal(err)
	}
	if string(staleBefore) != string(staleAfter) {
		t.Fatal("previous conversation transcript changed")
	}
}

// A receipt in another conversation's transcript is not proof; the broker's
// retry with a new token still confirms once the session records it.
func TestResumedSessionUnconfirmedDeliveryStillRetries(t *testing.T) {
	isolateAdapterTest(t)
	a, output, stale, current := resumedSession(t)
	a.acceptDelivery(a.deliveryOffer(), &ipc.DeliveryAcceptance{Version: 1, Modes: []string{"channel"}})
	if !a.deliveryAccepted.Load() {
		t.Fatal("channel delivery not accepted")
	}
	peerSide, brokerSide := net.Pipe()
	t.Cleanup(func() { peerSide.Close(); brokerSide.Close() })
	a.Conn = ipc.NewConn(brokerSide)
	frames := make(chan []byte, 16)
	go func() {
		peer := ipc.NewConn(peerSide)
		for {
			raw, err := peer.ReadFrame()
			if err != nil {
				return
			}
			frames <- raw
		}
	}()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	a.runCtx = ctx
	confirmed := func(token string, wait time.Duration) bool {
		t.Helper()
		deadline := time.After(wait)
		for {
			select {
			case raw := <-frames:
				var result ipc.AttemptResultMsg
				if json.Unmarshal(raw, &result) == nil && result.Op == ipc.OpAttemptResult && result.Token == token && result.Outcome == "confirmed" {
					return true
				}
			case <-deadline:
				return false
			}
		}
	}
	deliver := func(token string, deadline int64) channelPush {
		t.Helper()
		raw, _ := json.Marshal(ipc.DeliverMsg{Op: ipc.OpDeliver, Token: token, Transport: "channel", DeadlineMS: deadline,
			Inbound: c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: 1, Text: "voice"}})
		a.handleDeliver(ctx, raw)
		waitDeliveryWritten(t, a, token)
		pushes := channelPushes(t, output)
		return pushes[len(pushes)-1]
	}

	first := deliver("GROUP-1", 200)
	appendHostRecord(t, stale, hostChannelRecord(first))
	if confirmed(first.token, 500*time.Millisecond) {
		t.Fatal("receipt in the previous conversation's transcript confirmed delivery")
	}
	retry := deliver("GROUP-2", 2000)
	if retry.attempt == first.attempt {
		t.Fatal("retry reused the attempt marker")
	}
	appendHostRecord(t, current, hostChannelRecord(retry))
	if !confirmed(retry.token, 2*time.Second) {
		t.Fatal("retry was not confirmed by the session transcript")
	}
}

// Reconnecting to a fresh broker after an in-process /resume or /clear must
// keep the resumed conversation (via the owner alias) rather than snapping
// backwards to the stale startup CLAUDE_CODE_SESSION_ID handoff.
func TestResumedSessionReconnectKeepsResumedIdentity(t *testing.T) {
	isolateAdapterTest(t)
	a, _, _, current := resumedSession(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	a.runCtx = ctx

	broker := adaptertest.NewPipeBroker(t, &a.Session)
	resumedB := sessionhandoff.Entry{StableSessionID: "B", TranscriptPath: current, Source: "resume", UnixNano: 20}
	establishSettledIdentity(a, resumedB)
	a.stampAttach(ipc.AttachReq{Op: ipc.OpAttach, Name: "topic-b"})

	a.recoverAfterReplay(ctx, a.replayLastAttach())

	var gotAttach bool
	var gotRecover bool
	deadline := time.After(2 * time.Second)
	for !(gotAttach && gotRecover) {
		select {
		case raw := <-broker.Frames:
			op, _ := ipc.PeekOp(raw)
			switch op {
			case ipc.OpAttach:
				var req ipc.AttachReq
				if err := json.Unmarshal(raw, &req); err != nil {
					t.Fatalf("unmarshal attach: %v", err)
				}
				if !req.Replay || req.Name != "topic-b" {
					t.Fatalf("unexpected attach replay: %+v", req)
				}
				gotAttach = true
			case ipc.OpRecoverSession:
				var req ipc.RecoverSessionReq
				if err := json.Unmarshal(raw, &req); err != nil {
					t.Fatalf("unmarshal recover: %v", err)
				}
				if req.StableSessionID != "B" {
					t.Fatalf("reconnect recovered %q, want resumed conversation \"B\"", req.StableSessionID)
				}
				gotRecover = true
			}
		case <-deadline:
			t.Fatalf("timed out waiting for reconnect replay+recover (gotAttach=%v gotRecover=%v)", gotAttach, gotRecover)
		}
	}
}

// First-activity recovery before the background watch fires must also follow
// the newer owner alias rather than the stale startup env key.
func TestResumedSessionFirstActivityRecoversResumedIdentity(t *testing.T) {
	isolateAdapterTest(t)
	a, _, _, _ := resumedSession(t)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		a.runCtx = ctx

		broker := adaptertest.NewPipeBroker(t, &a.Session)
		a.recheckRecoverOnFirstActivity(ctx)
		synctest.Wait()

		select {
		case raw := <-broker.Frames:
			var req ipc.RecoverSessionReq
			if err := json.Unmarshal(raw, &req); err != nil || req.Op != ipc.OpRecoverSession || req.StableSessionID != "B" {
				t.Fatalf("first-activity recover = %+v (err=%v), want StableSessionID=\"B\"", req, err)
			}
		default:
			t.Fatal("missing first-activity recover frame")
		}
	})
}
