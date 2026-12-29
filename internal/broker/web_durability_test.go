package broker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	webchannel "github.com/Andrometiq/c3/internal/channel/web"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

func startWebBrokerForDurability(t *testing.T, debounceMS int) (b *Broker, webCh *webchannel.Channel, client *http.Client, baseURL string, queueDir string) {
	t.Helper()
	queueDir = t.TempDir()
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	t.Setenv("C3_QUEUE_DIR", queueDir)

	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := probe.Addr().String()
	_ = probe.Close()

	mf := mfWithTelegram()
	telegram := mf.Channels["telegram"]
	telegram.MasterUserID = 42
	mf.Channels["telegram"] = telegram
	mf.Channels["web"] = mappings.ChannelConfig{Listen: address, DebounceMS: debounceMS}
	mf.Allowlist = &mappings.Allowlist{Users: []int64{42}, Groups: []int64{-100}}
	b = brokerWithChannel(t, mf, &fakeChannel{replyReturnID: 900})
	t.Cleanup(func() { b.Shutdown() })

	webCh = webchannel.New()
	if err := b.RegisterChannel(webCh); err != nil {
		t.Fatal(err)
	}
	baseURL = "http://" + address
	link, err := webCh.MintLoginLink(42)
	if err != nil {
		t.Fatal(err)
	}
	_, token, ok := strings.Cut(link, "#")
	if !ok || token == "" {
		t.Fatalf("unexpected login link %q", link)
	}
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	client = &http.Client{
		Jar: jar,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	authReq, err := http.NewRequest(http.MethodPost, baseURL+"/auth", strings.NewReader(`{"token":"`+token+`"}`))
	if err != nil {
		t.Fatal(err)
	}
	authReq.Header.Set("Origin", baseURL)
	authReq.Header.Set("Content-Type", "application/json")
	authResp, err := client.Do(authReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = authResp.Body.Close()
	if authResp.StatusCode != http.StatusSeeOther {
		t.Fatalf("POST /auth status=%d, want 303", authResp.StatusCode)
	}
	return b, webCh, client, baseURL, queueDir
}

func postWebSend(t *testing.T, client *http.Client, baseURL, text, clientID string) (int, []byte) {
	t.Helper()
	payload, err := json.Marshal(map[string]string{"text": text, "client_id": clientID})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, baseURL+"/send", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Origin", baseURL)
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, body
}

// TestWebSendPersistsToQueueBeforeAccept proves that when POST /send returns
// 202 ("sent" in the browser), the message is already durably written to disk
// in b.Queue, without blocking on the debounce window or adapter delivery.
func TestWebSendPersistsToQueueBeforeAccept(t *testing.T) {
	// Use a 5-second debounce window so adapter delivery does not happen before
	// we inspect the queue, and verify POST /send still returns promptly.
	b, _, client, baseURL, queueDir := startWebBrokerForDurability(t, 5000)

	webRoute := MakeRouteKey("web", 42, nil)
	start := time.Now()
	status, body := postWebSend(t, client, baseURL, "persisted before accept", "dur-ok-1")
	elapsed := time.Since(start)
	if status != http.StatusAccepted {
		t.Fatalf("POST /send status=%d body=%s, want 202", status, string(body))
	}
	if elapsed >= 2*time.Second {
		t.Fatalf("POST /send waited %s; should return as soon as stored without waiting for debounce", elapsed)
	}

	var reply struct {
		MessageID int64 `json:"message_id"`
	}
	if err := json.Unmarshal(body, &reply); err != nil || reply.MessageID <= 0 {
		t.Fatalf("invalid 202 body: %s", string(body))
	}

	// Immediately inspect both b.Queue and the on-disk .jsonl file without any polling/sleep.
	qrk := queueRouteKey(webRoute)
	rows, err := b.Queue.Peek(qrk, -1)
	if err != nil {
		t.Fatalf("Queue.Peek failed: %v", err)
	}
	if len(rows) != 1 || rows[0].MessageID != reply.MessageID || rows[0].Text != "persisted before accept" {
		t.Fatalf("queue rows immediately after 202 = %+v, want 1 row with id=%d", rows, reply.MessageID)
	}
	raw, err := os.ReadFile(filepath.Join(queueDir, qrk.File()+".jsonl"))
	if err != nil || !strings.Contains(string(raw), "persisted before accept") {
		t.Fatalf("on-disk queue file missing message immediately after 202: err=%v raw=%q", err, string(raw))
	}
}

// TestWebSendReturnsErrorWhenQueuePersistFails proves that when b.Queue append
// fails on disk, POST /send returns an error (500) instead of 202/"sent", does
// not forward an unstored message to an attached adapter, and succeeds cleanly
// on retry with the same client_id once disk writes recover.
func TestWebSendReturnsErrorWhenQueuePersistFails(t *testing.T) {
	b, _, client, baseURL, queueDir := startWebBrokerForDurability(t, 50)

	// Attach a live session to the web route so we also verify no unstored
	// message is pushed to the adapter when queue persistence fails.
	peer, done := peerPair(t, b)
	defer done()
	helloAck(t, peer, "/work")
	attached := readAttach(t, peer, ipc.AttachReq{Op: ipc.OpAttach, Expr: "web"})
	if !attached.OK {
		t.Fatalf("attach web failed: %+v", attached)
	}

	// Block the web route's .jsonl file path with a directory so os.OpenFile fails with EISDIR.
	webRoute := MakeRouteKey("web", 42, nil)
	qrk := queueRouteKey(webRoute)
	blocker := filepath.Join(queueDir, qrk.File()+".jsonl")
	if err := os.MkdirAll(blocker, 0o700); err != nil {
		t.Fatal(err)
	}

	status, body := postWebSend(t, client, baseURL, "should fail persist", "dur-fail-1")
	if status != http.StatusInternalServerError {
		t.Fatalf("POST /send with failing queue status=%d body=%s, want 500", status, string(body))
	}
	var errResp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &errResp); err != nil || errResp.Error == "" {
		t.Fatalf("expected JSON error body, got %q", string(body))
	}

	// Verify nothing was delivered to the attached session.
	received := make(chan string, 1)
	go func() {
		raw, err := peer.ReadFrame()
		if err == nil {
			received <- string(raw)
		}
	}()
	select {
	case frame := <-received:
		t.Fatalf("attached session received frame despite queue persist failure: %s", frame)
	case <-time.After(150 * time.Millisecond):
	}

	// Remove the blocker and retry with the same client_id: must persist and return 202.
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	status, body = postWebSend(t, client, baseURL, "should fail persist", "dur-fail-1")
	if status != http.StatusAccepted {
		t.Fatalf("retry after queue recovery status=%d body=%s, want 202", status, string(body))
	}
	select {
	case frame := <-received:
		if !strings.Contains(frame, "should fail persist") {
			t.Fatalf("unexpected frame delivered after retry: %s", frame)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for retried message delivery")
	}
}

// TestWebSendReturnsErrorWhenQueueDisabled proves degraded mode (b.Queue == nil)
// does not accept web chat messages as "sent".
func TestWebSendReturnsErrorWhenQueueDisabled(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	degradeQueueDir(t)

	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := probe.Addr().String()
	_ = probe.Close()

	mf := mfWithTelegram()
	telegram := mf.Channels["telegram"]
	telegram.MasterUserID = 42
	mf.Channels["telegram"] = telegram
	mf.Channels["web"] = mappings.ChannelConfig{Listen: address}
	mf.Allowlist = &mappings.Allowlist{Users: []int64{42}}
	b := brokerWithChannel(t, mf, &fakeChannel{replyReturnID: 900})
	defer b.Shutdown()
	if b.Queue != nil {
		t.Fatal("expected degraded broker with Queue == nil")
	}

	webCh := webchannel.New()
	if err := b.RegisterChannel(webCh); err != nil {
		t.Fatal(err)
	}
	baseURL := "http://" + address
	link, err := webCh.MintLoginLink(42)
	if err != nil {
		t.Fatal(err)
	}
	_, token, _ := strings.Cut(link, "#")
	jar, _ := cookiejar.New(nil)
	client := &http.Client{
		Jar: jar,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	authReq, _ := http.NewRequest(http.MethodPost, baseURL+"/auth", strings.NewReader(`{"token":"`+token+`"}`))
	authReq.Header.Set("Origin", baseURL)
	authReq.Header.Set("Content-Type", "application/json")
	authResp, err := client.Do(authReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = authResp.Body.Close()

	status, body := postWebSend(t, client, baseURL, "no queue", "degraded-1")
	if status != http.StatusInternalServerError {
		t.Fatalf("POST /send with nil Queue status=%d body=%s, want 500", status, string(body))
	}
}

func TestEmitDurableContextCanceledAndShutdown(t *testing.T) {
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()
	host := NewBrokerHost(b, "web")

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	err := host.EmitDurable(canceled, &c3types.Inbound{
		Channel: "web", ChatID: 42, MessageID: 1, Text: "canceled",
		Timestamp: time.Now(), ConvKind: c3types.ConvKindDM, Kind: c3types.InboundMessage, V: c3types.InboundRecordVersion,
	})
	if !errors.Is(err, channel.ErrEmitBusy) {
		t.Fatalf("canceled ctx EmitDurable err=%v, want ErrEmitBusy", err)
	}

	b.Shutdown()
	err = host.EmitDurable(context.Background(), &c3types.Inbound{
		Channel: "web", ChatID: 42, MessageID: 2, Text: "after shutdown",
		Timestamp: time.Now(), ConvKind: c3types.ConvKindDM, Kind: c3types.InboundMessage, V: c3types.InboundRecordVersion,
	})
	if !errors.Is(err, channel.ErrEmitBusy) {
		t.Fatalf("post-shutdown EmitDurable err=%v, want ErrEmitBusy", err)
	}
}

// TestWebSendAbandonedWaitAfterEnqueueDoesNotDuplicateOnRetry reproduces the
// abandoned-wait duplicate bug: POST /send enqueues the job on the route worker
// while the worker is busy on an earlier job, the HTTP client cancels its
// request before storage runs, the worker later finishes storing the row and
// then idles out (clearing in-memory deliveredDedup), and the client retries
// with the same client_id. Only 1 row must be stored in b.Queue.
func TestWebSendAbandonedWaitAfterEnqueueDoesNotDuplicateOnRetry(t *testing.T) {
	b, _, client, baseURL, _ := startWebBrokerForDurability(t, 50)
	// Use a short worker idle timeout so the worker exits after storing and
	// drops its in-memory deliveredDedup before the retry arrives.
	b.Workers.Stop()
	b.Workers = NewWorkerPool(b.ctx, 80*time.Millisecond, b)

	webRoute := MakeRouteKey("web", 42, nil)
	workerBlocked := make(chan struct{})
	releaseWorker := make(chan struct{})
	b.Plugins.OnInbound(func(_ context.Context, in *c3types.Inbound) (*c3types.Inbound, bool) {
		if in.IsEvent() && in.Event != nil && in.Event.System != nil && in.Event.System.Title == "pause-worker" {
			close(workerBlocked)
			<-releaseWorker
			return nil, true
		}
		return in, false
	})

	// Hold the web route worker inside flushEvent while leaving w.queue open.
	if !b.Workers.Submit(webRoute, Job{
		Kind: JobInbound,
		Inbound: &c3types.Inbound{
			Channel: "web", ChatID: 42, Kind: c3types.InboundSystem,
			Event: &c3types.InboundEvent{System: &c3types.SystemEvent{Title: "pause-worker"}},
		},
	}) {
		t.Fatal("failed to submit worker blocker event")
	}
	select {
	case <-workerBlocked:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for worker to enter blocker")
	}

	// Send POST /send and cancel the HTTP request once the job is queued in w.queue.
	reqCtx, cancelReq := context.WithCancel(context.Background())
	payload, _ := json.Marshal(map[string]string{"text": "store once", "client_id": "abandon-1"})
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, baseURL+"/send", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Origin", baseURL)
	req.Header.Set("Content-Type", "application/json")
	reqErrCh := make(chan error, 1)
	go func() {
		resp, err := client.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		reqErrCh <- err
	}()

	deadline := time.Now().Add(5 * time.Second)
	for b.Workers.unstored() == 0 {
		if time.Now().After(deadline) {
			close(releaseWorker)
			t.Fatal("timed out waiting for POST /send job to enqueue on route worker")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancelReq()
	select {
	case err := <-reqErrCh:
		if err == nil {
			close(releaseWorker)
			t.Fatal("expected canceled HTTP request to fail before worker was released")
		}
	case <-time.After(5 * time.Second):
		close(releaseWorker)
		t.Fatal("timed out waiting for canceled HTTP request to unwind")
	}

	// Unblock the worker so it finishes storing the queued message in b.Queue.
	close(releaseWorker)

	// Wait for the worker to finish storing AND idle out (dropping deliveredDedup).
	qrk := queueRouteKey(webRoute)
	deadline = time.Now().Add(5 * time.Second)
	for {
		rows, err := b.Queue.Peek(qrk, -1)
		if err == nil && len(rows) == 1 && b.Workers.Active() == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("worker did not finish storing and idle out: active=%d", b.Workers.Active())
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Retry with the same client_id after the worker has idled out: must return
	// 202 and MUST NOT emit a second row into b.Queue.
	status, body := postWebSend(t, client, baseURL, "store once", "abandon-1")
	if status != http.StatusAccepted {
		t.Fatalf("retry status=%d body=%s, want 202", status, string(body))
	}
	rows, err := b.Queue.Peek(qrk, -1)
	if err != nil {
		t.Fatalf("Queue.Peek failed: %v", err)
	}
	if len(rows) != 1 || rows[0].Text != "store once" {
		t.Fatalf("queue rows after retry = %+v, want exactly 1 row (no duplicate)", rows)
	}
}

// TestEmitDurableBrokerShutdownWithQueuedStoredChUnblocks verifies that broker
// shutdown unblocks a queued StoredCh wait cleanly with an ErrEmitBusy error
// instead of hanging — both when the worker is blocked and abandoned by
// ShutdownWithin, and when a resender route drains the queued job in shutdown().
func TestEmitDurableBrokerShutdownWithQueuedStoredChUnblocks(t *testing.T) {
	t.Run("abandoned blocked worker unblocks EmitDurable", func(t *testing.T) {
		b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
		webRoute := MakeRouteKey("web", 42, nil)
		entered := make(chan struct{})
		release := make(chan struct{})
		defer close(release)
		b.Plugins.OnInbound(func(_ context.Context, in *c3types.Inbound) (*c3types.Inbound, bool) {
			if in.IsEvent() {
				close(entered)
				<-release
				return nil, true
			}
			return in, false
		})
		if !b.Workers.Submit(webRoute, Job{
			Kind: JobInbound,
			Inbound: &c3types.Inbound{
				Channel: "web", ChatID: 42, Kind: c3types.InboundSystem,
				Event: &c3types.InboundEvent{System: &c3types.SystemEvent{Title: "block"}},
			},
		}) {
			t.Fatal("failed to submit blocker")
		}
		<-entered

		host := NewBrokerHost(b, "web")
		errCh := make(chan error, 1)
		go func() {
			errCh <- host.EmitDurable(context.Background(), &c3types.Inbound{
				Channel: "web", ChatID: 42, MessageID: 7, Text: "queued during shutdown",
				Timestamp: time.Now(), ConvKind: c3types.ConvKindDM, Kind: c3types.InboundMessage, V: c3types.InboundRecordVersion,
			})
		}()

		deadline := time.Now().Add(5 * time.Second)
		for b.Workers.unstored() == 0 {
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for durable job to enqueue")
			}
			time.Sleep(10 * time.Millisecond)
		}

		b.ShutdownWithin(60 * time.Millisecond)
		select {
		case err := <-errCh:
			if !errors.Is(err, channel.ErrEmitBusy) {
				t.Fatalf("EmitDurable err after broker shutdown = %v, want ErrEmitBusy", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("EmitDurable hung after broker shutdown with queued StoredCh")
		}
	})

	t.Run("drained resender worker answers StoredCh on shutdown", func(t *testing.T) {
		b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
		tgRoute := MakeRouteKey("telegram", -100, nil)
		entered := make(chan struct{})
		b.Plugins.OnInbound(func(ctx context.Context, in *c3types.Inbound) (*c3types.Inbound, bool) {
			if in.IsEvent() {
				close(entered)
				<-ctx.Done()
				return nil, true
			}
			return in, false
		})
		if !b.Workers.Submit(tgRoute, Job{
			Kind: JobInbound,
			Inbound: &c3types.Inbound{
				Channel: "telegram", ChatID: -100, Kind: c3types.InboundSystem,
				Event: &c3types.InboundEvent{System: &c3types.SystemEvent{Title: "block"}},
			},
		}) {
			t.Fatal("failed to submit blocker")
		}
		<-entered

		host := NewBrokerHost(b, "telegram")
		storedCh, err := host.SubmitDurable(context.Background(), &c3types.Inbound{
			Channel: "telegram", ChatID: -100, MessageID: 8, Text: "queued on telegram",
			Timestamp: time.Now(), ConvKind: c3types.ConvKindGroup, Kind: c3types.InboundMessage, V: c3types.InboundRecordVersion,
		})
		if err != nil {
			b.Shutdown()
			t.Fatalf("SubmitDurable failed: %v", err)
		}

		shutdownDone := make(chan struct{})
		go func() {
			b.Shutdown()
			close(shutdownDone)
		}()

		select {
		case err := <-storedCh:
			if !errors.Is(err, channel.ErrEmitBusy) {
				t.Fatalf("storedCh err on shutdown drain = %v, want ErrEmitBusy", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("storedCh hung on broker shutdown drain")
		}
		<-shutdownDone
	})
}
