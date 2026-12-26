package web

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
)

func persistentHost() *fakeHost {
	return &fakeHost{
		webConfig: Config{}, telegram: telegramConfig{MasterUserID: 42, DMChatID: 42},
		registered: true, allowed: true,
	}
}

func startPersistentChannel(t *testing.T, host *fakeHost, now func() time.Time) *Channel {
	t.Helper()
	c := New()
	if now != nil {
		c.now = now
	}
	c.listenFunc = func(_, _ string) (net.Listener, error) { return newFakeListener(), nil }
	if err := c.Start(context.Background(), host); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return c
}

func persistentSend(c *Channel, cookie *http.Cookie, body string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	r := request(http.MethodPost, "/send", body, cookie, false)
	r.Header.Set("Origin", c.baseURL)
	c.routes().ServeHTTP(recorder, r)
	return recorder
}

func TestPersistenceRoundTrip(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	first := startPersistentChannel(t, persistentHost(), nil)
	cookieValue, err := first.createSession(loginToken{userID: 42, username: "operator"})
	if err != nil {
		t.Fatal(err)
	}
	cookie := &http.Cookie{Name: sessionCookieName, Value: cookieValue}

	replyIDs := make([]int64, 0, 3)
	for index := 1; index <= 3; index++ {
		id, err := first.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: fmt.Sprintf("reply-%d", index)})
		if err != nil {
			t.Fatal(err)
		}
		replyIDs = append(replyIDs, id)
	}
	first.publish(streamEvent{
		kind: "own",
		payload: streamPayload{
			MessageID: 99, ClientID: "persist-own", Text: "browser question", Timestamp: streamTimestamp(first.now()),
		},
	})
	if first.nextEventID != 4 {
		t.Fatalf("nextEventID=%d, want 4", first.nextEventID)
	}
	if err := first.Stop(); err != nil {
		t.Fatal(err)
	}

	second := startPersistentChannel(t, persistentHost(), nil)
	defer second.Stop()
	if second.nextInboundFloor != 99 {
		t.Fatalf("inbound floor from own replay event=%d, want 99", second.nextInboundFloor)
	}
	if key, current, ok := second.authenticate(request(http.MethodGet, "/", "", cookie, false), false); !ok || key != sessionKey(cookieValue) || current.userID != 42 {
		t.Fatalf("persisted cookie authentication=%q/%+v/%v", key, current, ok)
	}

	recorder, cancel, done := startSSE(second, cookie, "", "")
	waitFor(t, func() bool {
		_, body := recorder.snapshot()
		return strings.Contains(body, "browser question")
	})
	_, body := recorder.snapshot()
	for _, expected := range []string{
		"id: 1\nevent: message", "\"message_id\":1", "id: 2\nevent: message", "\"message_id\":2",
		"id: 3\nevent: message", "\"message_id\":3", "id: 4\nevent: own", "\"message_id\":99",
	} {
		if !strings.Contains(body, expected) {
			t.Fatalf("restart replay missing %q: %q", expected, body)
		}
	}
	if strings.Contains(body, "history may be incomplete") {
		t.Fatalf("complete restart replay was flagged incomplete: %q", body)
	}
	cancel()
	<-done

	resumed, resumedCancel, resumedDone := startSSE(second, cookie, "4", "")
	waitFor(t, func() bool {
		_, body := resumed.snapshot()
		return strings.Contains(body, "event: presence") // written right before any replay
	})
	_, resumedBody := resumed.snapshot()
	if !strings.Contains(resumedBody, "event: prefs") || strings.Contains(resumedBody, "event: message") || strings.Contains(resumedBody, "event: own") || strings.Contains(resumedBody, "event: edit") || strings.Contains(resumedBody, "history may be incomplete") {
		t.Fatalf("Last-Event-ID at ring tip replayed data: %q", resumedBody)
	}
	resumedCancel()
	<-resumedDone

	nextReply, err := second.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "after restart"})
	if err != nil {
		t.Fatal(err)
	}
	if nextReply <= 3 || second.nextEventID <= 4 { // some are left out
		t.Fatalf("continued reply/event ids=%d/%d, want them above 3/4 (old replies %v)", nextReply, second.nextEventID, replyIDs)
	}

	directory, err := stateDir()
	if err != nil {
		t.Fatal(err)
	}
	assertMode(t, directory, 0700)
	for _, name := range []string{"sessions.json", "replay.jsonl"} {
		assertMode(t, filepath.Join(directory, name), 0600)
	}
	sessionsData, err := os.ReadFile(filepath.Join(directory, "sessions.json"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(sessionsData, []byte(cookieValue)) || !bytes.Contains(sessionsData, []byte(sessionKey(cookieValue))) {
		t.Fatal("sessions state contains the raw cookie or omits its hash")
	}
	replayData, err := os.ReadFile(filepath.Join(directory, "replay.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(replayData, []byte(cookieValue)) {
		t.Fatal("replay state contains the raw cookie")
	}
}

func TestReplayReloadsAttachment(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	first := startPersistentChannel(t, persistentHost(), nil)
	source := writeDocumentSource(t, t.TempDir(), "replay.html", "<!doctype html><p>replay</p>")
	if _, err := first.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Media: []c3types.MediaItem{{
		Kind: c3types.MediaFile, Path: source, Caption: "Replay document",
	}}}); err != nil {
		t.Fatal(err)
	}
	want := first.replay[0].payload.Attachment
	if err := first.Stop(); err != nil {
		t.Fatal(err)
	}

	second := startPersistentChannel(t, persistentHost(), nil)
	defer second.Stop()
	if len(second.replay) != 1 || second.replay[0].kind != "message" || second.replay[0].payload.Attachment == nil {
		t.Fatalf("reloaded replay=%+v", second.replay)
	}
	if got := second.replay[0].payload.Attachment; *got != *want || second.replay[0].payload.Text != "Replay document" {
		t.Fatalf("reloaded attachment/text=%+v/%q, want %+v/%q", got, second.replay[0].payload.Text, want, "Replay document")
	}
}

func TestStatusOnlyReplyIDSurvivesRestart(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	first := startPersistentChannel(t, persistentHost(), nil)
	statusID, err := first.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "📨 Held — nothing lost.", Notice: c3types.NoticeHeld})
	if err != nil {
		t.Fatal(err)
	}
	if statusID != 1 || len(first.replay) != 0 {
		t.Fatalf("status id/ring=%d/%d, want 1/0", statusID, len(first.replay))
	}
	if err := first.Stop(); err != nil {
		t.Fatal(err)
	}

	second := startPersistentChannel(t, persistentHost(), nil)
	defer second.Stop()
	replyID, err := second.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "after status restart"})
	if err != nil {
		t.Fatal(err)
	}
	if replyID <= statusID {
		t.Fatalf("reply id after status-only restart=%d, want >%d", replyID, statusID)
	}
}

// Only its kind makes a line one of C3's notices. A reply that begins like one
// is kept, and a notice isn't, whatever its first characters are.
func TestANoticeIsToldByItsKindNotItsText(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	first := startPersistentChannel(t, persistentHost(), nil)
	cookie := loginCookie(t, first)
	stream, cancel, done := startSSE(first, cookie, "", "")
	waitFor(t, func() bool { return streamCount(first) == 1 })
	replies := []string{"⚠️ The deploy failed. Shall I roll back?", "📨 Held up at the review.", "⏸ Permission is what I need from you."}
	for _, text := range replies {
		if _, err := first.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: text}); err != nil {
			t.Fatal(err)
		}
	}
	for _, kind := range []c3types.NoticeKind{c3types.NoticeHeld, c3types.NoticePermission, c3types.NoticeWarning} {
		if _, err := first.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "plain " + string(kind), Notice: kind}); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, func() bool { _, body := stream.snapshot(); return strings.Contains(body, `"text":"plain warning"`) })
	_, body := stream.snapshot()
	if strings.Count(body, "event: message") != 3 || strings.Count(body, "event: status") != 3 ||
		!strings.Contains(body, `"notice":"held"`) || !strings.Contains(body, `"notice":"permission"`) || !strings.Contains(body, `"notice":"warning"`) {
		t.Fatalf("want three messages and three notices with their kind: %q", body)
	}
	cancel()
	<-done
	if err := first.Stop(); err != nil {
		t.Fatal(err)
	}
	second := startPersistentChannel(t, persistentHost(), nil)
	defer second.Stop()
	var kept []string
	for _, event := range second.replay {
		kept = append(kept, event.payload.Text)
	}
	if !slices.Equal(kept, replies) {
		t.Fatalf("kept after a restart: %q, want %q", kept, replies)
	}
}

// A reply that can't be saved is an error for the session and shows on no page,
// so sending it again can't make two. The operator's own words still show.
func TestAReplyThatCannotBeSavedIsNotSent(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	c := startPersistentChannel(t, persistentHost(), nil)
	cookie := loginCookie(t, c)
	document := writeDocumentSource(t, t.TempDir(), "plan.html", "<!doctype html><p>plan</p>")
	reply := func(text string) (int64, error) {
		return c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: text})
	}
	first, err := reply("first")
	if err != nil {
		t.Fatal(err)
	}
	stream, cancel, done := startSSE(c, cookie, "", "")
	waitFor(t, func() bool { return streamCount(c) == 1 })
	log := filepath.Join(c.stateDirectory, "replay.jsonl")
	if err := errors.Join(os.Rename(log, log+".away"), os.Mkdir(log, 0o700)); err != nil {
		t.Fatal(err)
	}
	if id, err := reply("again"); err == nil || id != 0 {
		t.Fatalf("an unsaved reply was reported as sent: id=%d err=%v", id, err)
	}
	if id, err := c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Media: []c3types.MediaItem{{Kind: c3types.MediaFile, Path: document}}}); err == nil || id != 0 {
		t.Fatalf("an unsaved document was reported as sent: id=%d err=%v", id, err)
	}
	if _, err := c.EditMessage(c3types.EditArgs{Channel: Name, ChatID: 42, MessageID: first, Text: "lost edit"}); err == nil {
		t.Fatal("an unsaved edit was reported as done")
	}
	if sent := persistentSend(c, cookie, `{"text":"my own words","client_id":"own"}`); sent.Code != http.StatusAccepted {
		t.Fatalf("send=%d %s", sent.Code, sent.Body.String())
	}
	if err := errors.Join(os.Remove(log), os.Rename(log+".away", log)); err != nil {
		t.Fatal(err)
	}
	if _, err := reply("again"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { _, body := stream.snapshot(); return strings.Contains(body, `"text":"again"`) })
	_, body := stream.snapshot()
	if strings.Count(body, `"text":"again"`) != 1 || strings.Contains(body, "lost edit") || strings.Contains(body, "plan.html") || !strings.Contains(body, "my own words") {
		t.Fatalf("the page saw %q, want the second try once, the operator's words, and nothing else that wasn't saved", body)
	}
	cancel()
	<-done
	if err := c.Stop(); err != nil {
		t.Fatal(err)
	}
	restarted := startPersistentChannel(t, persistentHost(), nil)
	defer restarted.Stop()
	if len(restarted.replay) != 2 || restarted.replay[0].payload.Text != "first" || restarted.replay[1].payload.Text != "again" {
		t.Fatalf("after a restart: %+v", restarted.replay)
	}
}

func TestInboundIDFloorSurvivesClientMessageTTL(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	currentTime := time.Date(2026, 8, 30, 12, 0, 0, 0, time.UTC)
	first := startPersistentChannel(t, persistentHost(), func() time.Time { return currentTime })
	cookieValue, err := first.createSession(loginToken{userID: 42, username: "operator"})
	if err != nil {
		t.Fatal(err)
	}
	cookie := &http.Cookie{Name: sessionCookieName, Value: cookieValue}
	accepted := persistentSend(first, cookie, `{"text":"first","client_id":"first"}`)
	if accepted.Code != http.StatusAccepted {
		t.Fatalf("first send status=%d body=%s", accepted.Code, accepted.Body.String())
	}
	var firstResult struct {
		MessageID int64 `json:"message_id"`
	}
	if err := json.Unmarshal(accepted.Body.Bytes(), &firstResult); err != nil {
		t.Fatal(err)
	}
	currentTime = currentTime.Add(clientMessageTTL)
	if err := first.Stop(); err != nil {
		t.Fatal(err)
	}

	second := startPersistentChannel(t, persistentHost(), func() time.Time { return currentTime })
	defer second.Stop()
	next := persistentSend(second, cookie, `{"text":"second","client_id":"second"}`)
	if next.Code != http.StatusAccepted {
		t.Fatalf("second send status=%d body=%s", next.Code, next.Body.String())
	}
	var nextResult struct {
		MessageID int64 `json:"message_id"`
	}
	if err := json.Unmarshal(next.Body.Bytes(), &nextResult); err != nil {
		t.Fatal(err)
	}
	if nextResult.MessageID <= firstResult.MessageID {
		t.Fatalf("inbound id after TTL restart=%d, want >%d", nextResult.MessageID, firstResult.MessageID)
	}
}

func TestWholeFileCorruptReplayKeepsStoredCounterFloors(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	directory, err := stateDir()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	stored := persistedState{Version: stateVersion, NextReplyID: 41, NextInboundID: 51, NextEventID: 61, Sessions: []persistedSession{}, ClientMessages: []persistedClientMessage{}}
	data, err := json.Marshal(stored)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "sessions.json"), append(data, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "replay.jsonl"), bytes.Repeat([]byte("x"), 2<<20), 0600); err != nil {
		t.Fatal(err)
	}
	host := persistentHost()
	c := startPersistentChannel(t, host, nil)
	defer c.Stop()
	if c.nextReplyID != 41 || c.nextInboundFloor != 51 || c.nextEventID != 61 || len(c.replay) != 0 {
		t.Fatalf("restored floors/replay=%d/%d/%d/%d, want 41/51/61/0", c.nextReplyID, c.nextInboundFloor, c.nextEventID, len(c.replay))
	}
	if got := c.nextInboundMessageID(); got != 52 {
		t.Fatalf("next inbound id=%d, want 52", got)
	}
	replyID, err := c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "after corrupt replay"})
	if err != nil {
		t.Fatal(err)
	}
	if replyID != 42 || c.nextEventID != 62 {
		t.Fatalf("next reply/event ids=%d/%d, want 42/62", replyID, c.nextEventID)
	}
	matches, err := filepath.Glob(filepath.Join(directory, "replay.jsonl.corrupt-*"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("corrupt replay rename matches=%v err=%v", matches, err)
	}
	if !strings.Contains(host.logText(), "corrupt replay.jsonl renamed") {
		t.Fatalf("missing corrupt replay log: %q", host.logText())
	}
}

func assertMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "windows" {
		return
	}
	if got := info.Mode().Perm(); got != want {
		t.Fatalf("%s mode=%#o, want %#o", filepath.Base(path), got, want)
	}
}

func TestLoadPrunesIdleSessionsAndStaleClientMessages(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	base := time.Date(2026, 8, 30, 12, 0, 0, 0, time.UTC)
	now := func() time.Time { return base }
	first := startPersistentChannel(t, persistentHost(), now)
	activeValue, err := first.createSession(loginToken{userID: 42, username: "operator"})
	if err != nil {
		t.Fatal(err)
	}
	idleValue, err := first.createSession(loginToken{userID: 42, username: "operator"})
	if err != nil {
		t.Fatal(err)
	}
	activeCookie := &http.Cookie{Name: sessionCookieName, Value: activeValue}
	response := persistentSend(first, activeCookie, `{"text":"old request","client_id":"stale-client"}`)
	if response.Code != http.StatusAccepted {
		t.Fatalf("send status=%d body=%s", response.Code, response.Body.String())
	}
	first.authMu.Lock()
	idle := first.sessions[sessionKey(idleValue)]
	idle.lastSeen = base.Add(-sessionIdleTTL)
	idle.savedLastSeen = idle.lastSeen
	first.authMu.Unlock()
	first.clientMu.Lock()
	first.clientMessages[clientMessageKey{sessionID: sessionKey(activeValue), clientID: "stale-client"}].created = base.Add(-clientMessageTTL)
	first.clientMu.Unlock()
	if err := first.saveSessions(); err != nil {
		t.Fatal(err)
	}
	if err := first.Stop(); err != nil {
		t.Fatal(err)
	}

	second := startPersistentChannel(t, persistentHost(), now)
	defer second.Stop()
	if _, _, ok := second.authenticate(request(http.MethodGet, "/", "", activeCookie, false), false); !ok {
		t.Fatal("active session was pruned")
	}
	if _, _, ok := second.authenticate(request(http.MethodGet, "/", "", &http.Cookie{Name: sessionCookieName, Value: idleValue}, false), false); ok {
		t.Fatal("idle session survived load")
	}
	if len(second.clientMessages) != 0 {
		t.Fatalf("stale client messages=%d, want 0", len(second.clientMessages))
	}

	directory, _ := stateDir()
	data, err := os.ReadFile(filepath.Join(directory, "sessions.json"))
	if err != nil {
		t.Fatal(err)
	}
	var stored persistedState
	if err := json.Unmarshal(data, &stored); err != nil {
		t.Fatal(err)
	}
	if len(stored.Sessions) != 1 || len(stored.ClientMessages) != 0 {
		t.Fatalf("pruned state=%+v", stored)
	}
}

func TestSessionLastSeenIsPersistedAtMostEveryFiveMinutes(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	currentTime := time.Date(2026, 8, 30, 12, 0, 0, 0, time.UTC)
	c := startPersistentChannel(t, persistentHost(), func() time.Time { return currentTime })
	defer c.Stop()
	cookieValue, err := c.createSession(loginToken{userID: 42, username: "operator"})
	if err != nil {
		t.Fatal(err)
	}
	cookie := &http.Cookie{Name: sessionCookieName, Value: cookieValue}
	directory, _ := stateDir()
	path := filepath.Join(directory, "sessions.json")

	readLastSeen := func() time.Time {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var stored persistedState
		if err := json.Unmarshal(data, &stored); err != nil {
			t.Fatal(err)
		}
		if len(stored.Sessions) != 1 {
			t.Fatalf("sessions=%d, want 1", len(stored.Sessions))
		}
		return stored.Sessions[0].LastSeen
	}

	currentTime = currentTime.Add(time.Minute)
	if _, _, ok := c.authenticate(request(http.MethodGet, "/", "", cookie, false), true); !ok {
		t.Fatal("session did not authenticate")
	}
	if got := readLastSeen(); !got.Equal(currentTime.Add(-time.Minute)) {
		t.Fatalf("last_seen persisted too early: %s", got)
	}
	if err := c.saveSessions(); err != nil {
		t.Fatal(err)
	}
	if got := readLastSeen(); !got.Equal(currentTime) {
		t.Fatalf("unrelated state rewrite persisted last_seen=%s, want %s", got, currentTime)
	}

	currentTime = currentTime.Add(4 * time.Minute)
	if _, _, ok := c.authenticate(request(http.MethodGet, "/", "", cookie, false), true); !ok {
		t.Fatal("session did not authenticate")
	}
	if got := readLastSeen(); !got.Equal(currentTime.Add(-4 * time.Minute)) {
		t.Fatalf("last_seen persisted before rewritten touch interval: %s", got)
	}

	currentTime = currentTime.Add(time.Minute)
	if _, _, ok := c.authenticate(request(http.MethodGet, "/", "", cookie, false), true); !ok {
		t.Fatal("session did not authenticate")
	}
	c.waitBackground()
	if got := readLastSeen(); !got.Equal(currentTime) {
		t.Fatalf("last_seen=%s, want %s", got, currentTime)
	}
}

func TestCorruptSessionsAreRenamedAndIgnored(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	directory, err := stateDir()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "sessions.json"), []byte(`{"version":1,"sessions":[`), 0600); err != nil {
		t.Fatal(err)
	}
	host := persistentHost()
	c := startPersistentChannel(t, host, nil)
	defer c.Stop()
	if len(c.sessions) != 0 {
		t.Fatalf("loaded corrupt sessions=%d", len(c.sessions))
	}
	matches, err := filepath.Glob(filepath.Join(directory, "sessions.json.corrupt-*"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("corrupt rename matches=%v err=%v", matches, err)
	}
	if !strings.Contains(host.logText(), "corrupt sessions.json renamed") {
		t.Fatalf("missing corrupt-state log: %q", host.logText())
	}
}

func TestInvalidTextDigestRenamesSessionsAsCorrupt(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	directory, err := stateDir()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 8, 30, 12, 0, 0, 0, time.UTC)
	key := sessionKey("not-a-real-cookie")
	stored := persistedState{
		Version:  stateVersion,
		Sessions: []persistedSession{{Key: key, UserID: 42, Username: "operator", Created: now, LastSeen: now}},
		ClientMessages: []persistedClientMessage{{
			Session: key, ClientID: "bad-hash", MessageID: 1, TextSHA256: strings.Repeat("z", 64), Outcome: "accepted", At: now,
		}},
	}
	data, err := json.Marshal(stored)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "sessions.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	host := persistentHost()
	c := startPersistentChannel(t, host, func() time.Time { return now })
	defer c.Stop()
	matches, err := filepath.Glob(filepath.Join(directory, "sessions.json.corrupt-*"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("invalid-digest corrupt rename matches=%v err=%v", matches, err)
	}
	if len(c.sessions) != 0 || len(c.clientMessages) != 0 {
		t.Fatalf("invalid-digest state loaded sessions/client messages=%d/%d", len(c.sessions), len(c.clientMessages))
	}
}

func TestCorruptReplayLineIsSkipped(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	directory, err := stateDir()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	first, _ := json.Marshal(persistedReplayEvent{Sequence: 1, Kind: "message", Payload: streamPayload{MessageID: 1, Text: "first"}})
	second, _ := json.Marshal(persistedReplayEvent{Sequence: 2, Kind: "edit", Payload: streamPayload{MessageID: 1, Text: "edited"}})
	data := append(append(append(first, '\n'), []byte("not json\n")...), second...)
	data = append(data, '\n')
	if err := os.WriteFile(filepath.Join(directory, "replay.jsonl"), data, 0600); err != nil {
		t.Fatal(err)
	}
	host := persistentHost()
	c := startPersistentChannel(t, host, nil)
	defer c.Stop()
	if len(c.replay) != 2 || c.replay[0].sequence != 1 || c.replay[1].sequence != 2 || c.nextEventID != 2 {
		t.Fatalf("replay=%+v next=%d", c.replay, c.nextEventID)
	}
	if count := strings.Count(host.logText(), "skipping corrupt replay.jsonl line"); count != 1 {
		t.Fatalf("corrupt-line logs=%d: %q", count, host.logText())
	}
}

func TestReplayTornTrailingLineIsTrimmedBeforeNextAppend(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	directory, err := stateDir()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, "replay.jsonl")
	first, _ := json.Marshal(persistedReplayEvent{Sequence: 1, Kind: "message", Payload: streamPayload{MessageID: 1, Text: "before torn"}})
	data := append(append(first, '\n'), []byte(`{"sequence":2,"kind":"message","pay`)...) // no trailing newline
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}

	c1 := startPersistentChannel(t, persistentHost(), nil)
	if len(c1.replay) != 1 || c1.replay[0].payload.Text != "before torn" {
		t.Fatalf("first load replay=%+v", c1.replay)
	}
	if _, err := c1.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "after torn"}); err != nil {
		t.Fatal(err)
	}
	if err := c1.Stop(); err != nil {
		t.Fatal(err)
	}

	c2 := startPersistentChannel(t, persistentHost(), nil)
	defer c2.Stop()
	if len(c2.replay) != 2 || c2.replay[1].payload.Text != "after torn" {
		t.Fatalf("event appended after torn trailing line was lost: replay=%+v", c2.replay)
	}
}

// A crash can keep back only the newline of the last line: that line is whole.
func TestReplayKeepsALastLineWithoutItsNewline(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	send := func(texts ...string) *Channel {
		t.Helper()
		c := startPersistentChannel(t, persistentHost(), nil)
		for _, text := range texts {
			if _, err := c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: text}); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Stop(); err != nil {
			t.Fatal(err)
		}
		return c
	}
	path := filepath.Join(send("one", "two").stateDirectory, "replay.jsonl")
	if err := os.WriteFile(path, []byte(strings.TrimSuffix(readFile(t, path), "\n")), 0o600); err != nil {
		t.Fatal(err)
	}
	send("three")
	var texts []string
	for _, event := range send().replay {
		texts = append(texts, event.payload.Text)
	}
	if got := strings.Join(texts, " "); got != "one two three" {
		t.Fatalf("replay after two restarts=%q, want all three lines", got)
	}
}

// Only the race detector can fail this one.
func TestSavingSessionsWhileOthersSignInAndOut(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	c := startPersistentChannel(t, persistentHost(), nil)
	defer c.Stop()
	saved := make(chan struct{})
	var others sync.WaitGroup
	others.Go(func() {
		for {
			select {
			case <-saved:
				return
			default:
				c.authMu.Lock()
				c.sessions["other"] = &session{userID: 42}
				delete(c.sessions, "other")
				c.authMu.Unlock()
			}
		}
	})
	for range 20 {
		if err := c.saveSessions(); err != nil {
			t.Error(err)
		}
	}
	close(saved)
	others.Wait()
}

func TestFirstReplayAppendCreatesProtectedFile(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	c := startPersistentChannel(t, persistentHost(), nil)
	defer c.Stop()
	directory, err := stateDir()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, "replay.jsonl")
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("replay file exists before first event: %v", err)
	}
	if _, err := c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "first durable event"}); err != nil {
		t.Fatal(err)
	}
	assertMode(t, path, 0600)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if lines := bytes.Count(data, []byte{'\n'}); lines != 1 {
		t.Fatalf("first replay append lines=%d, want 1", lines)
	}
}

func TestReplayCompactionKeepsLatestEvents(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	directory, err := stateDir()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, "replay.jsonl")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	encoder := json.NewEncoder(file)
	for sequence := int64(1); sequence <= replayCompactLineLimit+1; sequence++ {
		if err := encoder.Encode(persistedReplayEvent{
			Sequence: sequence, Kind: "message",
			Payload: streamPayload{MessageID: sequence, Text: fmt.Sprintf("event-%d", sequence)},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	c := startPersistentChannel(t, persistentHost(), nil)
	defer c.Stop()
	wantFirst := int64(replayCompactLineLimit + 2 - replayLimit)
	if len(c.replay) != replayLimit || c.replay[0].sequence != wantFirst || c.replay[replayLimit-1].sequence != replayCompactLineLimit+1 || c.nextEventID != replayCompactLineLimit+1 || c.nextReplyID != replayCompactLineLimit+1 {
		t.Fatalf("compacted ring len/first/last/event/reply=%d/%d/%d/%d/%d", len(c.replay), c.replay[0].sequence, c.replay[replayLimit-1].sequence, c.nextEventID, c.nextReplyID)
	}

	compacted, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer compacted.Close()
	scanner := bufio.NewScanner(compacted)
	var sequences []int64
	for scanner.Scan() {
		var saved persistedReplayEvent
		if err := json.Unmarshal(scanner.Bytes(), &saved); err != nil {
			t.Fatal(err)
		}
		sequences = append(sequences, saved.Sequence)
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if len(sequences) != replayLimit || sequences[0] != wantFirst || sequences[len(sequences)-1] != replayCompactLineLimit+1 {
		t.Fatalf("compacted file sequences=%v", sequences)
	}
}

func TestClientMessageConflictSurvivesRestart(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	first := startPersistentChannel(t, persistentHost(), nil)
	cookieValue, err := first.createSession(loginToken{userID: 42, username: "operator"})
	if err != nil {
		t.Fatal(err)
	}
	cookie := &http.Cookie{Name: sessionCookieName, Value: cookieValue}
	accepted := persistentSend(first, cookie, `{"text":"original","client_id":"same-client"}`)
	if accepted.Code != http.StatusAccepted {
		t.Fatalf("accepted status=%d body=%s", accepted.Code, accepted.Body.String())
	}
	if err := first.Stop(); err != nil {
		t.Fatal(err)
	}

	second := startPersistentChannel(t, persistentHost(), nil)
	defer second.Stop()
	conflict := persistentSend(second, cookie, `{"text":"changed","client_id":"same-client"}`)
	if conflict.Code != http.StatusConflict || !strings.Contains(conflict.Body.String(), errClientIDConflict.Error()) {
		t.Fatalf("restart conflict status/body=%d/%q", conflict.Code, conflict.Body.String())
	}
}

func snapshotWebDir(stateHome string) string {
	return filepath.Join(stateHome, "c3", "web")
}

func copyStateSnapshot(t *testing.T, srcStateDir string) string {
	t.Helper()
	dstHome := t.TempDir()
	dstDir := snapshotWebDir(dstHome)
	if err := os.MkdirAll(dstDir, 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{sessionsFile, "replay.jsonl"} {
		data, err := os.ReadFile(filepath.Join(srcStateDir, name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dstDir, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	return dstHome
}

func loadStateSnapshot(t *testing.T, stateHome string) *Channel {
	t.Helper()
	t.Setenv("XDG_STATE_HOME", stateHome)
	c := startPersistentChannel(t, persistentHost(), nil)
	t.Cleanup(func() { _ = c.Stop() })
	return c
}

func TestCounterReservationReducesSessionsSaves(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	c := startPersistentChannel(t, persistentHost(), nil)
	defer c.Stop()
	// First reply reserves blocks for reply and event counters in sessions.json.
	firstID, err := c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "reply-1"})
	if err != nil {
		t.Fatal(err)
	}
	sessionsPath := filepath.Join(c.stateDirectory, sessionsFile)
	// Hold the file open so the OS cannot reuse its inode if it were replaced.
	held, err := os.Open(sessionsPath)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	before, err := held.Stat()
	if err != nil {
		t.Fatal(err)
	}

	for i := 2; i <= 10; i++ {
		if _, err := c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: fmt.Sprintf("reply-%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 5; i++ {
		if _, err := c.EditMessage(c3types.EditArgs{Channel: Name, ChatID: 42, MessageID: firstID, Text: fmt.Sprintf("edit-%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 3; i++ {
		if _, err := c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "held", Notice: c3types.NoticeHeld}); err != nil {
			t.Fatal(err)
		}
	}
	after, err := os.Stat(sessionsPath)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(before, after) {
		t.Fatal("sessions.json was rewritten during steady-state replies, edits, and notices inside a reserved block")
	}

	// Crossing the reserved block ceiling triggers a new reservation save.
	c.idMu.Lock()
	c.savedReplyID = c.nextReplyID
	c.savedEventID = c.nextEventID
	c.idMu.Unlock()
	if _, err := c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "cross-block"}); err != nil {
		t.Fatal(err)
	}
	crossed, err := os.Stat(sessionsPath)
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(before, crossed) {
		t.Fatal("sessions.json was not updated after crossing the reserved ceiling")
	}
}

func TestCounterMonotonicityAcrossCrashPoints(t *testing.T) {
	t.Run("crash between nextReplyMessageID and appendReplay", func(t *testing.T) {
		t.Setenv("XDG_STATE_HOME", t.TempDir())
		c := startPersistentChannel(t, persistentHost(), nil)
		defer c.Stop()
		id1 := c.nextReplyMessageID()
		snap1 := copyStateSnapshot(t, c.stateDirectory)
		id2 := c.nextReplyMessageID() // inside the same reserved block, no sessions.json save
		snap2 := copyStateSnapshot(t, c.stateDirectory)

		for _, tc := range []struct {
			snap string
			want int64
		}{{snap1, id1}, {snap2, id2}} {
			reloaded := loadStateSnapshot(t, tc.snap)
			got, err := reloaded.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "after crash"})
			if err != nil {
				t.Fatal(err)
			}
			if got <= tc.want {
				t.Fatalf("reply id after crash=%d, want >%d", got, tc.want)
			}
		}
	})

	t.Run("crash between nextInboundMessageID and emit or persist", func(t *testing.T) {
		t.Setenv("XDG_STATE_HOME", t.TempDir())
		host := persistentHost()
		var snapshots []struct {
			id   int64
			snap string
		}
		var c *Channel
		host.onGate = func(in *c3types.Inbound) {
			snapshots = append(snapshots, struct {
				id   int64
				snap string
			}{id: in.MessageID, snap: copyStateSnapshot(t, c.stateDirectory)})
		}
		c = startPersistentChannel(t, host, nil)
		defer c.Stop()
		cookieValue, err := c.createSession(loginToken{userID: 42, username: "operator"})
		if err != nil {
			t.Fatal(err)
		}
		cookie := &http.Cookie{Name: sessionCookieName, Value: cookieValue}
		for i := 1; i <= 2; i++ {
			resp := persistentSend(c, cookie, fmt.Sprintf(`{"text":"msg-%d","client_id":"c-%d"}`, i, i))
			if resp.Code != http.StatusAccepted {
				t.Fatalf("send %d=%d %s", i, resp.Code, resp.Body.String())
			}
		}
		if len(snapshots) != 2 {
			t.Fatalf("snapshots=%d, want 2", len(snapshots))
		}
		for i, snap := range snapshots {
			reloaded := loadStateSnapshot(t, snap.snap)
			if got := reloaded.nextInboundMessageID(); got <= snap.id {
				t.Fatalf("snapshot %d: next inbound id=%d, want >%d", i+1, got, snap.id)
			}
		}
	})

	t.Run("crash after 503 returning message_id to browser", func(t *testing.T) {
		t.Setenv("XDG_STATE_HOME", t.TempDir())
		host := persistentHost()
		host.emitResults = []bool{false}
		c := startPersistentChannel(t, host, nil)
		defer c.Stop()
		cookieValue, err := c.createSession(loginToken{userID: 42, username: "operator"})
		if err != nil {
			t.Fatal(err)
		}
		cookie := &http.Cookie{Name: sessionCookieName, Value: cookieValue}
		resp := persistentSend(c, cookie, `{"text":"busy","client_id":"busy-1"}`)
		if resp.Code != http.StatusServiceUnavailable {
			t.Fatalf("status=%d body=%s, want 503", resp.Code, resp.Body.String())
		}
		var body struct {
			MessageID int64 `json:"message_id"`
		}
		if err := json.Unmarshal(resp.Body.Bytes(), &body); err != nil || body.MessageID <= 0 {
			t.Fatalf("503 body=%q err=%v", resp.Body.String(), err)
		}
		snap := copyStateSnapshot(t, c.stateDirectory)
		reloaded := loadStateSnapshot(t, snap)
		next := persistentSend(reloaded, cookie, `{"text":"fresh","client_id":"fresh-1"}`)
		if next.Code != http.StatusAccepted {
			t.Fatalf("reloaded send=%d %s", next.Code, next.Body.String())
		}
		var nextBody struct {
			MessageID int64 `json:"message_id"`
		}
		if err := json.Unmarshal(next.Body.Bytes(), &nextBody); err != nil {
			t.Fatal(err)
		}
		if nextBody.MessageID <= body.MessageID {
			t.Fatalf("inbound id after 503 crash=%d, want >%d", nextBody.MessageID, body.MessageID)
		}
	})

	t.Run("crash after live-only notices without replay line", func(t *testing.T) {
		t.Setenv("XDG_STATE_HOME", t.TempDir())
		c := startPersistentChannel(t, persistentHost(), nil)
		defer c.Stop()
		n1, err := c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "held 1", Notice: c3types.NoticeHeld})
		if err != nil {
			t.Fatal(err)
		}
		n2, err := c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "held 2", Notice: c3types.NoticeHeld})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(filepath.Join(c.stateDirectory, "replay.jsonl")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected no replay.jsonl for notices, stat err=%v", err)
		}
		snap := copyStateSnapshot(t, c.stateDirectory)
		reloaded := loadStateSnapshot(t, snap)
		got, err := reloaded.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "real reply"})
		if err != nil {
			t.Fatal(err)
		}
		if got <= n2 || n2 <= n1 {
			t.Fatalf("notice/reply ids=%d/%d/%d", n1, n2, got)
		}
	})

	t.Run("corrupt replay set aside after messages inside reserved block", func(t *testing.T) {
		t.Setenv("XDG_STATE_HOME", t.TempDir())
		c := startPersistentChannel(t, persistentHost(), nil)
		defer c.Stop()
		cookieValue, err := c.createSession(loginToken{userID: 42, username: "operator"})
		if err != nil {
			t.Fatal(err)
		}
		cookie := &http.Cookie{Name: sessionCookieName, Value: cookieValue}
		var maxReply, maxInbound int64
		for i := 1; i <= 5; i++ {
			id, err := c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: fmt.Sprintf("r-%d", i)})
			if err != nil {
				t.Fatal(err)
			}
			maxReply = id
			resp := persistentSend(c, cookie, fmt.Sprintf(`{"text":"in-%d","client_id":"in-%d"}`, i, i))
			if resp.Code != http.StatusAccepted {
				t.Fatalf("send %d=%d", i, resp.Code)
			}
			var parsed struct {
				MessageID int64 `json:"message_id"`
			}
			_ = json.Unmarshal(resp.Body.Bytes(), &parsed)
			maxInbound = parsed.MessageID
		}
		maxEvent := c.nextEventID
		snap := copyStateSnapshot(t, c.stateDirectory)
		if err := os.WriteFile(filepath.Join(snapshotWebDir(snap), "replay.jsonl"), bytes.Repeat([]byte("x"), 2<<20), 0600); err != nil {
			t.Fatal(err)
		}
		reloaded := loadStateSnapshot(t, snap)
		replyID, err := reloaded.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "after corrupt"})
		if err != nil {
			t.Fatal(err)
		}
		inboundID := reloaded.nextInboundMessageID()
		if replyID <= maxReply || inboundID <= maxInbound || reloaded.nextEventID <= maxEvent {
			t.Fatalf("after corrupt replay got reply=%d inbound=%d event=%d, want > %d/%d/%d",
				replyID, inboundID, reloaded.nextEventID, maxReply, maxInbound, maxEvent)
		}
	})

	t.Run("trimmed or rotated replay keeps floors", func(t *testing.T) {
		t.Setenv("XDG_STATE_HOME", t.TempDir())
		c := startPersistentChannel(t, persistentHost(), nil)
		defer c.Stop()
		cookieValue, err := c.createSession(loginToken{userID: 42, username: "operator"})
		if err != nil {
			t.Fatal(err)
		}
		cookie := &http.Cookie{Name: sessionCookieName, Value: cookieValue}
		resp := persistentSend(c, cookie, `{"text":"in-1","client_id":"trim-1"}`)
		if resp.Code != http.StatusAccepted {
			t.Fatalf("send=%d", resp.Code)
		}
		var maxReply int64
		for i := 1; i <= 3; i++ {
			id, err := c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: fmt.Sprintf("r-%d", i)})
			if err != nil {
				t.Fatal(err)
			}
			maxReply = id
		}
		maxEvent := c.nextEventID
		snap := copyStateSnapshot(t, c.stateDirectory)
		// Simulate external rotation/truncation removing all lines from replay.jsonl.
		if err := os.WriteFile(filepath.Join(snapshotWebDir(snap), "replay.jsonl"), nil, 0600); err != nil {
			t.Fatal(err)
		}
		reloaded := loadStateSnapshot(t, snap)
		replyID, err := reloaded.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "after rotate"})
		if err != nil {
			t.Fatal(err)
		}
		if inboundID := reloaded.nextInboundMessageID(); inboundID <= 1 || replyID <= maxReply || reloaded.nextEventID <= maxEvent {
			t.Fatalf("after rotated replay got reply=%d inbound=%d event=%d, want > %d/1/%d",
				replyID, inboundID, reloaded.nextEventID, maxReply, maxEvent)
		}
	})

	t.Run("startup compaction saves recovered floors before dropping old lines", func(t *testing.T) {
		stateHome := t.TempDir()
		dir := snapshotWebDir(stateHome)
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		file, err := os.OpenFile(filepath.Join(dir, "replay.jsonl"), os.O_CREATE|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		enc := json.NewEncoder(file)
		// Line 1 is an inbound own event that will be dropped by startup compaction.
		if err := enc.Encode(persistedReplayEvent{Sequence: 1, Kind: "own", Payload: streamPayload{MessageID: 99, Text: "old own"}}); err != nil {
			t.Fatal(err)
		}
		for seq := int64(2); seq <= replayCompactLineLimit+1; seq++ {
			if err := enc.Encode(persistedReplayEvent{Sequence: seq, Kind: "message", Payload: streamPayload{MessageID: seq - 1, Text: "r"}}); err != nil {
				t.Fatal(err)
			}
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		first := loadStateSnapshot(t, stateHome)
		snap := copyStateSnapshot(t, first.stateDirectory)
		second := loadStateSnapshot(t, snap)
		if second.nextInboundFloor < 99 {
			t.Fatalf("inbound floor lost after startup compaction=%d, want >=99", second.nextInboundFloor)
		}
	})

	t.Run("failed append on live-broadcast own event never repeats event id", func(t *testing.T) {
		t.Setenv("XDG_STATE_HOME", t.TempDir())
		c := startPersistentChannel(t, persistentHost(), nil)
		defer c.Stop()
		cookieValue, err := c.createSession(loginToken{userID: 42, username: "operator"})
		if err != nil {
			t.Fatal(err)
		}
		cookie := &http.Cookie{Name: sessionCookieName, Value: cookieValue}
		if _, err := c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "first"}); err != nil {
			t.Fatal(err)
		}
		stream, cancel, done := startSSE(c, cookie, "", "")
		waitFor(t, func() bool { return streamCount(c) == 1 })

		replayPath := filepath.Join(c.stateDirectory, "replay.jsonl")
		savedReplay, err := os.ReadFile(replayPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(os.Remove(replayPath), os.Mkdir(replayPath, 0700)); err != nil {
			t.Fatal(err)
		}
		// Own event fails appendReplay but still broadcasts its event id to the browser.
		resp := persistentSend(c, cookie, `{"text":"live unsaved","client_id":"unsaved-own"}`)
		if resp.Code != http.StatusAccepted {
			t.Fatalf("send=%d %s", resp.Code, resp.Body.String())
		}
		broadcastSeq := c.nextEventID
		waitFor(t, func() bool {
			_, body := stream.snapshot()
			return strings.Contains(body, fmt.Sprintf("id: %d\nevent: own", broadcastSeq))
		})
		cancel()
		<-done

		// Snapshot sessions.json plus the pre-failure replay.jsonl (missing broadcastSeq).
		snap := t.TempDir()
		snapDir := snapshotWebDir(snap)
		if err := os.MkdirAll(snapDir, 0700); err != nil {
			t.Fatal(err)
		}
		sessData, err := os.ReadFile(filepath.Join(c.stateDirectory, sessionsFile))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(snapDir, sessionsFile), sessData, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(snapDir, "replay.jsonl"), savedReplay, 0600); err != nil {
			t.Fatal(err)
		}
		// Restore replayPath so defer c.Stop() cleans up cleanly.
		_ = errors.Join(os.Remove(replayPath), os.WriteFile(replayPath, savedReplay, 0600))

		reloaded := loadStateSnapshot(t, snap)
		if _, err := reloaded.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "after fail"}); err != nil {
			t.Fatal(err)
		}
		if reloaded.nextEventID <= broadcastSeq {
			t.Fatalf("event id after failed append=%d, want >%d", reloaded.nextEventID, broadcastSeq)
		}
	})

	t.Run("downgrade to previous version reads v1 sessions.json with safe floors", func(t *testing.T) {
		t.Setenv("XDG_STATE_HOME", t.TempDir())
		c := startPersistentChannel(t, persistentHost(), nil)
		defer c.Stop()
		cookieValue, err := c.createSession(loginToken{userID: 42, username: "operator"})
		if err != nil {
			t.Fatal(err)
		}
		cookie := &http.Cookie{Name: sessionCookieName, Value: cookieValue}
		var maxReply, maxInbound int64
		for i := 1; i <= 6; i++ {
			id, err := c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: fmt.Sprintf("r-%d", i)})
			if err != nil {
				t.Fatal(err)
			}
			maxReply = id
			resp := persistentSend(c, cookie, fmt.Sprintf(`{"text":"m-%d","client_id":"d-%d"}`, i, i))
			if resp.Code != http.StatusAccepted {
				t.Fatalf("send %d=%d", i, resp.Code)
			}
			var parsed struct {
				MessageID int64 `json:"message_id"`
			}
			_ = json.Unmarshal(resp.Body.Bytes(), &parsed)
			maxInbound = parsed.MessageID
		}
		noticeID, err := c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "notice", Notice: c3types.NoticeHeld})
		if err != nil {
			t.Fatal(err)
		}
		maxReply = noticeID
		maxEvent := c.nextEventID

		// Snapshot without Stop() and decode strictly as the prior version does.
		data, err := os.ReadFile(filepath.Join(c.stateDirectory, sessionsFile))
		if err != nil {
			t.Fatal(err)
		}
		var stored persistedState
		if err := decodeState(data, &stored); err != nil {
			t.Fatalf("strict v1 decode failed: %v", err)
		}
		if stored.NextReplyID < maxReply || stored.NextInboundID < maxInbound || stored.NextEventID < maxEvent {
			t.Fatalf("v1 floors=%d/%d/%d, want >= %d/%d/%d",
				stored.NextReplyID, stored.NextInboundID, stored.NextEventID, maxReply, maxInbound, maxEvent)
		}
	})
}

// A page that loads takes a first event above 1 for a gap.
func TestTheFirstEventAfterARestartIsNumberOne(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	first := startPersistentChannel(t, persistentHost(), nil)
	defer first.Stop()
	if _, err := first.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "held", Notice: c3types.NoticeHeld}); err != nil {
		t.Fatal(err)
	}
	second := loadStateSnapshot(t, copyStateSnapshot(t, first.stateDirectory))
	if _, err := second.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: "hello"}); err != nil {
		t.Fatal(err)
	}
	if _, replay, isIncomplete := second.connectStream("test-session", ""); isIncomplete || len(replay) != 1 {
		t.Fatalf("incomplete=%v, %d events", isIncomplete, len(replay))
	}
}
