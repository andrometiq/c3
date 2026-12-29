package web

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/intake"
)

type durableFakeHost struct {
	*fakeHost
	durableMu  sync.Mutex
	onSubmit   func(ctx context.Context, inbound *c3types.Inbound, sources ...*intake.Source) (<-chan error, error)
	durableErr []error
}

var _ channel.DurableEmitter = (*durableFakeHost)(nil)

func (h *durableFakeHost) SubmitDurable(ctx context.Context, inbound *c3types.Inbound, sources ...*intake.Source) (<-chan error, error) {
	h.durableMu.Lock()
	fn := h.onSubmit
	var err error
	if fn == nil && len(h.durableErr) > 0 {
		err = h.durableErr[0]
		h.durableErr = h.durableErr[1:]
	}
	h.durableMu.Unlock()
	if fn != nil {
		ch, submitErr := fn(ctx, inbound, sources...)
		h.mu.Lock()
		cp := *inbound
		h.emitted = append(h.emitted, &cp)
		h.sources = append(h.sources, intake.Optional(sources).Clone())
		h.mu.Unlock()
		return ch, submitErr
	}
	h.mu.Lock()
	cp := *inbound
	h.emitted = append(h.emitted, &cp)
	h.sources = append(h.sources, intake.Optional(sources).Clone())
	h.mu.Unlock()
	if errors.Is(err, channel.ErrEmitBusy) {
		return nil, err
	}
	ch := make(chan error, 1)
	ch <- err
	return ch, nil
}

func newDurableHandlerChannel() (*Channel, *durableFakeHost, *http.Cookie) {
	c, base, cookie := newHandlerChannel()
	host := &durableFakeHost{fakeHost: base}
	c.host = host
	return c, host, cookie
}

func TestSendDurablePersistenceFailureAndRetry(t *testing.T) {
	c, host, cookie := newDurableHandlerChannel()
	host.durableErr = []error{errors.New("disk full"), channel.ErrEmitBusy, nil}

	body := `{"text":"must be stored","client_id":"durable-retry-1"}`

	// 1. Storage failure returns 500 with error, does not echo, and leaves client_id retryable.
	first := sendRequest(c, cookie, body)
	if first.Code != http.StatusInternalServerError {
		t.Fatalf("storage failure status=%d body=%s, want 500", first.Code, first.Body.String())
	}
	var errBody struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(first.Body.Bytes(), &errBody); err != nil || errBody.Error == "" {
		t.Fatalf("storage failure body=%q, want JSON error", first.Body.String())
	}
	c.replayMu.Lock()
	replayCount := len(c.replay)
	c.replayMu.Unlock()
	if replayCount != 0 {
		t.Fatalf("storage failure echoed %d events, want 0", replayCount)
	}

	// 2. Worker busy (rejected before enqueue) returns 503 with Retry-After: 2 and does not echo.
	second := sendRequest(c, cookie, body)
	if second.Code != http.StatusServiceUnavailable || second.Header().Get("Retry-After") != "2" {
		t.Fatalf("busy status/Retry-After=%d/%q, want 503/2", second.Code, second.Header().Get("Retry-After"))
	}

	// 3. Once storage recovers, retrying the same client_id succeeds with 202 and the same message_id.
	third := sendRequest(c, cookie, body)
	if third.Code != http.StatusAccepted {
		t.Fatalf("retry after recovery status=%d body=%s, want 202", third.Code, third.Body.String())
	}
	var secondReply, thirdReply struct {
		MessageID int64 `json:"message_id"`
	}
	if err := json.Unmarshal(second.Body.Bytes(), &secondReply); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(third.Body.Bytes(), &thirdReply); err != nil {
		t.Fatal(err)
	}
	if secondReply.MessageID == 0 || secondReply.MessageID != thirdReply.MessageID {
		t.Fatalf("message_id mismatch across retry: busy=%d ok=%d", secondReply.MessageID, thirdReply.MessageID)
	}
	rows := host.emittedSnapshot()
	if len(rows) != 3 || rows[0].MessageID != rows[1].MessageID || rows[1].MessageID != rows[2].MessageID {
		t.Fatalf("expected 3 durable attempts with identical message_id, got %+v", rows)
	}
	c.replayMu.Lock()
	replayCount = len(c.replay)
	c.replayMu.Unlock()
	if replayCount != 1 {
		t.Fatalf("expected 1 echoed own event after durable accept, got %d", replayCount)
	}
}

func TestSendWaitsForDurableStoreBeforeAccepting(t *testing.T) {
	c, host, cookie := newDurableHandlerChannel()
	entered := make(chan struct{})
	storedCh := make(chan error, 1)
	host.onSubmit = func(ctx context.Context, inbound *c3types.Inbound, _ ...*intake.Source) (<-chan error, error) {
		close(entered)
		return storedCh, nil
	}

	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		done <- sendRequest(c, cookie, `{"text":"wait for disk","client_id":"wait-1"}`)
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for SubmitDurable call")
	}

	select {
	case res := <-done:
		t.Fatalf("POST /send returned early (%d %s) before durable store completed", res.Code, res.Body.String())
	case <-time.After(50 * time.Millisecond):
	}

	c.replayMu.Lock()
	replayBefore := len(c.replay)
	c.replayMu.Unlock()
	if replayBefore != 0 {
		t.Fatalf("message echoed before durable store finished: replay=%d", replayBefore)
	}

	storedCh <- nil
	select {
	case res := <-done:
		if res.Code != http.StatusAccepted {
			t.Fatalf("POST /send status=%d body=%s, want 202", res.Code, res.Body.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for POST /send to complete after durable store")
	}
}

func TestSendConcurrentRetryJoinsInFlightStore(t *testing.T) {
	c, host, cookie := newDurableHandlerChannel()
	entered := make(chan struct{})
	storedCh := make(chan error, 1)
	host.onSubmit = func(ctx context.Context, inbound *c3types.Inbound, _ ...*intake.Source) (<-chan error, error) {
		close(entered)
		return storedCh, nil
	}

	body := `{"text":"join pending","client_id":"join-1"}`
	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() { firstDone <- sendRequest(c, cookie, body) }()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first SubmitDurable")
	}

	secondDone := make(chan *httptest.ResponseRecorder, 1)
	go func() { secondDone <- sendRequest(c, cookie, body) }()
	time.Sleep(40 * time.Millisecond)

	if got := len(host.emittedSnapshot()); got != 1 {
		t.Fatalf("concurrent retry called SubmitDurable %d times, want 1", got)
	}

	storedCh <- nil
	first := <-firstDone
	second := <-secondDone
	if first.Code != http.StatusAccepted || second.Code != http.StatusAccepted {
		t.Fatalf("statuses=%d/%d, want 202/202", first.Code, second.Code)
	}
	if first.Body.String() != second.Body.String() {
		t.Fatalf("bodies differ across joined retry: %q vs %q", first.Body.String(), second.Body.String())
	}
	c.replayMu.Lock()
	replayCount := len(c.replay)
	c.replayMu.Unlock()
	if replayCount != 1 {
		t.Fatalf("expected 1 echoed own event, got %d", replayCount)
	}
}

type durableBoardFakeHost struct {
	*fakeBoardHost
	durableMu  sync.Mutex
	onSubmit   func(ctx context.Context, inbound *c3types.Inbound, sources ...*intake.Source) (<-chan error, error)
	durableErr []error
}

var _ channel.DurableEmitter = (*durableBoardFakeHost)(nil)

func (h *durableBoardFakeHost) SubmitDurable(ctx context.Context, inbound *c3types.Inbound, sources ...*intake.Source) (<-chan error, error) {
	h.durableMu.Lock()
	fn := h.onSubmit
	var err error
	if fn == nil && len(h.durableErr) > 0 {
		err = h.durableErr[0]
		h.durableErr = h.durableErr[1:]
	}
	h.durableMu.Unlock()
	if fn != nil {
		ch, submitErr := fn(ctx, inbound, sources...)
		h.mu.Lock()
		cp := *inbound
		h.emitted = append(h.emitted, &cp)
		h.sources = append(h.sources, intake.Optional(sources).Clone())
		h.mu.Unlock()
		return ch, submitErr
	}
	h.mu.Lock()
	cp := *inbound
	h.emitted = append(h.emitted, &cp)
	h.sources = append(h.sources, intake.Optional(sources).Clone())
	h.mu.Unlock()
	if errors.Is(err, channel.ErrEmitBusy) {
		return nil, err
	}
	ch := make(chan error, 1)
	ch <- err
	return ch, nil
}

func TestBoardActDurablePersistenceFailure(t *testing.T) {
	c, boardHost, cookie := newBoardTest(t)
	createBoard(t, c, "plan")
	host := &durableBoardFakeHost{
		fakeBoardHost: boardHost,
		durableErr:    []error{errors.New("disk full"), nil},
	}
	c.board.mu.Lock()
	c.board.host = host
	c.board.mu.Unlock()

	body := `{"op":"comment","part":"p1","text":"save me","client_id":"board-dur-1"}`
	first := postAct(c, cookie, "plan", body)
	if first.Code != http.StatusInternalServerError || !strings.Contains(first.Body.String(), `"unavailable"`) {
		t.Fatalf("board act storage failure status=%d body=%s, want 500 unavailable", first.Code, first.Body.String())
	}
	if len(boardStateOf(t, c, cookie, "plan").Log) != 0 {
		t.Fatal("board act was logged despite durable storage failure")
	}

	second := postAct(c, cookie, "plan", body)
	if second.Code != http.StatusAccepted {
		t.Fatalf("board act retry status=%d body=%s, want 202", second.Code, second.Body.String())
	}
	if len(boardStateOf(t, c, cookie, "plan").Log) != 1 {
		t.Fatal("board act retry was not logged after storage recovered")
	}
}

func TestSendDurableAndSendReplySessionSaveNoDeadlock(t *testing.T) {
	c, host, cookie := newDurableHandlerChannel()
	c.persistMu.Lock()
	c.stateDirectory = t.TempDir()
	c.stateReady = true
	c.persistMu.Unlock()
	// Force the next SendReply's nextID call to trigger saveSessionsLocked.
	c.idMu.Lock()
	c.nextReplyID = c.savedReplyID
	c.idMu.Unlock()

	host.onSubmit = func(context.Context, *c3types.Inbound, ...*intake.Source) (<-chan error, error) {
		ch := make(chan error, 1)
		go func() {
			_, err := c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "concurrent reply"})
			ch <- err
		}()
		return ch, nil
	}

	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		done <- sendRequest(c, cookie, `{"text":"no deadlock","client_id":"deadlock-1"}`)
	}()

	select {
	case res := <-done:
		if res.Code != http.StatusAccepted {
			t.Fatalf("status=%d body=%s, want 202", res.Code, res.Body.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock between acceptInbound and SendReply -> saveSessionsLocked")
	}
}

// TestSendAndBoardActDeadlineExpiryReturns503OverRealHTTP proves that
// emitWaitTimeout is strictly shorter than postDeadlineTimeout so a stalled
// durable store returns a real HTTP 503 with Retry-After: 2 over a real TCP
// connection (rather than dying with EOF at the HTTP write deadline), and that
// once storage completes in the background, retrying the same client_id returns
// 202 without emitting twice.
func TestSendAndBoardActDeadlineExpiryReturns503OverRealHTTP(t *testing.T) {
	if emitWaitTimeout >= postDeadlineTimeout {
		t.Fatalf("default emitWaitTimeout (%s) must be strictly shorter than postDeadlineTimeout (%s)", emitWaitTimeout, postDeadlineTimeout)
	}
	origWait := emitWaitTimeout
	emitWaitTimeout = 100 * time.Millisecond
	t.Cleanup(func() { emitWaitTimeout = origWait })

	c, boardBaseHost, cookie := newBoardTest(t)
	webHost := &durableFakeHost{fakeHost: &fakeHost{gate: channel.GateInboundAllow}}
	c.host = webHost

	createBoard(t, c, "plan")
	boardHost := &durableBoardFakeHost{fakeBoardHost: boardBaseHost}
	c.board.mu.Lock()
	c.board.host = boardHost
	c.board.mu.Unlock()

	webStoredCh := make(chan error, 1)
	webHost.onSubmit = func(context.Context, *c3types.Inbound, ...*intake.Source) (<-chan error, error) {
		return webStoredCh, nil
	}
	boardStoredCh := make(chan error, 1)
	boardHost.onSubmit = func(context.Context, *c3types.Inbound, ...*intake.Source) (<-chan error, error) {
		return boardStoredCh, nil
	}

	srv := httptest.NewServer(c.routes())
	t.Cleanup(srv.Close)
	c.lifecycleMu.Lock()
	c.allowedOrigin[normalizeOrigin(srv.URL)] = true
	c.lifecycleMu.Unlock()

	postJSON := func(path, body string) (*http.Response, []byte) {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, srv.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Origin", srv.URL)
		req.Header.Set("Content-Type", "application/json")
		req.AddCookie(cookie)
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("POST %s failed over real HTTP (expected 503, not EOF): %v", path, err)
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read body for POST %s: %v", path, err)
		}
		return resp, raw
	}

	// 1. POST /send stalls past emitWaitTimeout -> real HTTP 503 with Retry-After: 2.
	sendBody := `{"text":"slow store","client_id":"http-timeout-1"}`
	resp, raw := postJSON("/send", sendBody)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("POST /send status=%d body=%s, want 503", resp.StatusCode, string(raw))
	}
	if got := resp.Header.Get("Retry-After"); got != "2" {
		t.Fatalf("POST /send Retry-After=%q, want 2", got)
	}
	var busyReply struct {
		MessageID int64 `json:"message_id"`
	}
	if err := json.Unmarshal(raw, &busyReply); err != nil || busyReply.MessageID <= 0 {
		t.Fatalf("POST /send 503 body=%q, want positive message_id", string(raw))
	}

	// 2. POST /board/plan/act stalls past emitWaitTimeout -> real HTTP 503 with Retry-After: 2.
	actBody := `{"op":"comment","part":"p1","text":"slow act","client_id":"board-timeout-1"}`
	actResp, actRaw := postJSON("/board/plan/act", actBody)
	if actResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("POST /board/plan/act status=%d body=%s, want 503", actResp.StatusCode, string(actRaw))
	}
	if got := actResp.Header.Get("Retry-After"); got != "2" {
		t.Fatalf("POST /board/plan/act Retry-After=%q, want 2", got)
	}

	// 3. Complete both background stores and retry -> 202 with NO second SubmitDurable.
	webStoredCh <- nil
	boardStoredCh <- nil

	retryResp, retryRaw := postJSON("/send", sendBody)
	if retryResp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /send retry status=%d body=%s, want 202", retryResp.StatusCode, string(retryRaw))
	}
	var okReply struct {
		MessageID int64 `json:"message_id"`
	}
	if err := json.Unmarshal(retryRaw, &okReply); err != nil || okReply.MessageID != busyReply.MessageID {
		t.Fatalf("POST /send retry body=%q, want message_id=%d", string(retryRaw), busyReply.MessageID)
	}
	if got := len(webHost.emittedSnapshot()); got != 1 {
		t.Fatalf("POST /send emitted %d times across timeout+retry, want 1", got)
	}

	actRetryResp, actRetryRaw := postJSON("/board/plan/act", actBody)
	if actRetryResp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /board/plan/act retry status=%d body=%s, want 202", actRetryResp.StatusCode, string(actRetryRaw))
	}
	if got := len(boardHost.emittedSnapshot()); got != 1 {
		t.Fatalf("POST /board/plan/act emitted %d times across timeout+retry, want 1", got)
	}
}

func TestVoiceNoteSubmittedNotDroppedOnBoardClose(t *testing.T) {
	prevTimeout := emitWaitTimeout
	emitWaitTimeout = 40 * time.Millisecond
	t.Cleanup(func() { emitWaitTimeout = prevTimeout })

	c, host, _ := newDurableHandlerChannel()
	c.persistMu.Lock()
	c.stateDirectory = t.TempDir()
	c.stateReady = true
	c.persistMu.Unlock()

	voiceDir, err := c.ensureVoiceDirectory()
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("ogg-bytes")
	fileID := strings.Repeat("a", 32)
	audioPath := filepath.Join(voiceDir, fileID+".oga")
	if err := os.WriteFile(audioPath, body, 0o600); err != nil {
		t.Fatal(err)
	}

	storedCh := make(chan error, 1)
	host.onSubmit = func(_ context.Context, _ *c3types.Inbound, _ ...*intake.Source) (<-chan error, error) {
		return storedCh, nil
	}
	key := clientMessageKey{scope: "plan", sessionID: "sess-v", clientID: "voice-1"}
	records := map[clientMessageKey]*clientMessage{
		key: {
			messageID:     42,
			kind:          "voice",
			textHash:      voiceHash("", body),
			created:       time.Now(),
			voiceFileID:   fileID,
			voiceSize:     int64(len(body)),
			voiceDuration: 1.2,
		},
	}
	route := c.webChatInbound()
	route.records = records

	// Drive through acceptVoice so submitAndWait itself marks voiceSubmitted.
	_, status, err := c.acceptVoice(context.Background(), route, key, c3types.Sender{UserID: 1, Username: "op"}, "audio/ogg", "", body, func(_ *c3types.Inbound, _ float64) {})
	if err != nil || status != http.StatusServiceUnavailable {
		t.Fatalf("acceptVoice while store stalls: status=%d err=%v, want 503 nil", status, err)
	}

	record := records[key]
	record.mu.Lock()
	c.dropVoiceFile(record)
	keptID := record.voiceFileID
	record.mu.Unlock()
	if _, err := os.Stat(audioPath); err != nil {
		t.Fatalf("dropVoiceFile deleted submitted audio file: %v", err)
	}
	if keptID != fileID {
		t.Fatalf("dropVoiceFile cleared voiceFileID for submitted voice note")
	}

	storedCh <- nil
	// Wait for background completion so no goroutine lingers.
	_, doneStatus, doneErr := c.acceptVoice(context.Background(), route, key, c3types.Sender{UserID: 1, Username: "op"}, "audio/ogg", "", body, func(_ *c3types.Inbound, _ float64) {})
	if doneErr != nil || doneStatus != http.StatusAccepted {
		t.Fatalf("acceptVoice after store completes: status=%d err=%v, want 202 nil", doneStatus, doneErr)
	}

	// An unsubmitted voice note (board closes before submit) is cleaned up normally.
	fileID2 := strings.Repeat("b", 32)
	audioPath2 := filepath.Join(voiceDir, fileID2+".oga")
	if err := os.WriteFile(audioPath2, body, 0o600); err != nil {
		t.Fatal(err)
	}
	key2 := clientMessageKey{scope: "plan", sessionID: "sess-v", clientID: "voice-2"}
	records[key2] = &clientMessage{
		messageID:     43,
		kind:          "voice",
		textHash:      voiceHash("", body),
		created:       time.Now(),
		voiceFileID:   fileID2,
		voiceSize:     int64(len(body)),
		voiceDuration: 1.2,
	}
	closedRoute := route
	closedRoute.checkOpen = func() error { return errBoardClosed }
	_, _, closeErr := c.acceptVoice(context.Background(), closedRoute, key2, c3types.Sender{UserID: 1, Username: "op"}, "audio/ogg", "", body, func(_ *c3types.Inbound, _ float64) {})
	if !errors.Is(closeErr, errBoardClosed) {
		t.Fatalf("closed board acceptVoice err=%v, want errBoardClosed", closeErr)
	}
	if _, err := os.Stat(audioPath2); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("dropVoiceFile did not remove unsubmitted audio file on closed board: err=%v", err)
	}
}

func TestUploadedFileDoesNotBlockOtherBoardWhileEmitStalls(t *testing.T) {
	u, boardHost := newBoardUploadTest(t)
	fileA := u.putFile(1, "a.mp4", bytes.Repeat([]byte("a"), 16))
	u.link = u.openBoard("other")
	fileB := u.putFile(2, "b.mp4", bytes.Repeat([]byte("b"), 16))

	boardA, ok := u.c.board.BoardByName("plan")
	if !ok {
		t.Fatal("board plan missing")
	}

	stalledA := make(chan struct{})
	releaseA := make(chan error, 1)
	host := &durableBoardFakeHost{
		fakeBoardHost: boardHost,
		onSubmit: func(ctx context.Context, inbound *c3types.Inbound, _ ...*intake.Source) (<-chan error, error) {
			if inbound.ChatID == boardA.Number {
				close(stalledA)
				return releaseA, nil
			}
			ch := make(chan error, 1)
			ch <- nil
			return ch, nil
		},
	}
	u.c.board.mu.Lock()
	u.c.board.host = host
	u.c.board.mu.Unlock()

	type uploadResp struct {
		status int
		body   string
	}
	doneA := make(chan uploadResp, 1)
	go func() {
		st, body := u.postUploaded("plan", fileA, "up-a-1", nil)
		doneA <- uploadResp{st, body}
	}()

	select {
	case <-stalledA:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for board plan upload emit to start")
	}

	// While board plan's emit is stalled, board other's uploaded-file act must
	// complete immediately without blocking on global uploads.actMu.
	doneB := make(chan uploadResp, 1)
	go func() {
		st, body := u.postUploaded("other", fileB, "up-b-1", nil)
		doneB <- uploadResp{st, body}
	}()
	select {
	case resB := <-doneB:
		if resB.status != http.StatusAccepted {
			t.Fatalf("board other upload status=%d body=%s, want 202", resB.status, resB.body)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("board other uploaded-file act blocked on board plan's stalled emit (uploads.actMu held across wait)")
	}

	releaseA <- nil
	select {
	case resA := <-doneA:
		if resA.status != http.StatusAccepted {
			t.Fatalf("board plan upload status=%d body=%s, want 202", resA.status, resA.body)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for board plan upload to finish")
	}
}
