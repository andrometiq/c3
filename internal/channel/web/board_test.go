package web

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/fstest"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/capability"
	"github.com/Andrometiq/c3/internal/channel"
)

// fakeBoardHost is the broker side of a board: fakeHost's gate and Emit plus
// the BoardHost extension.
type fakeBoardHost struct {
	*fakeHost
	boardMu  sync.Mutex
	held     map[int64]int
	heldErr  error
	closed   []int64
	closeErr error
	onClose  func(number int64)
}

func (host *fakeBoardHost) CloseBoardRoute(number int64) error {
	host.boardMu.Lock()
	host.closed = append(host.closed, number)
	hook, err := host.onClose, host.closeErr
	host.boardMu.Unlock()
	if hook != nil {
		hook(number)
	}
	return err
}

func (host *fakeBoardHost) HeldCount(number int64) (int, error) {
	host.boardMu.Lock()
	defer host.boardMu.Unlock()
	return host.held[number], host.heldErr
}

func (host *fakeBoardHost) setHeld(number int64, count int) {
	host.boardMu.Lock()
	host.held[number] = count
	host.boardMu.Unlock()
}

var boardFixtures = fstest.MapFS{
	"board.html":         {Data: []byte(`<!doctype html><title>shell</title><iframe sandbox="allow-scripts"></iframe><script src="/board/assets/board.js"></script>`)},
	"board.js":           {Data: []byte("/* shell fixture */")},
	"upload.js":          {Data: []byte("/* upload fixture */")},
	"board-sdk.js":       {Data: []byte("window.c3 = {fixture: 'sdk'};")},
	"board-starter.html": {Data: []byte(`<!doctype html><title>starter</title><div data-c3-part="1">one</div><script>c3.threads()</script>`)},
}

var testOwner = channel.BoardOwner{CLI: "claude", SessionID: "session-1", CWD: "/work/project"}

func newFakeBoardHost() *fakeBoardHost {
	return &fakeBoardHost{
		fakeHost: &fakeHost{telegram: telegramConfig{MasterUserID: 42}, registered: true, allowed: true},
		held:     make(map[int64]int),
	}
}

// startBoardChannel starts web's state and the board channel in the current
// XDG_STATE_HOME with fixture page files; each option runs just before the
// board channel starts.
func startBoardChannel(t *testing.T, host *fakeBoardHost, options ...func(*Channel)) *Channel {
	t.Helper()
	c := New()
	c.host = host
	c.operatorID = 42
	c.baseURL = "http://127.0.0.1:8371"
	c.allowedOrigin = map[string]bool{"http://127.0.0.1:8371": true, "http://localhost:8371": true}
	c.heartbeatInterval = time.Hour
	if err := c.loadState(host); err != nil {
		t.Fatal(err)
	}
	c.board.assets = boardFixtures
	for _, option := range options {
		option(c)
	}
	if err := c.board.Start(context.Background(), host); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Stop() }) // else background work still writes while the test's folder is removed
	return c
}

// newBoardTest is a started board channel with one operator login.
func newBoardTest(t *testing.T) (*Channel, *fakeBoardHost, *http.Cookie) {
	t.Helper()
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir()) // DownloadAttachment's copies
	host := newFakeBoardHost()
	c := startBoardChannel(t, host)
	return c, host, loginCookie(t, c)
}

func loginCookie(t *testing.T, c *Channel) *http.Cookie {
	t.Helper()
	value, err := c.createSession(loginToken{userID: 42, username: "operator"})
	if err != nil {
		t.Fatal(err)
	}
	return &http.Cookie{Name: sessionCookieName, Value: value}
}

func createBoard(t *testing.T, c *Channel, name string) channel.Board {
	t.Helper()
	board, isCreated, err := c.board.CreateBoard(name, testOwner)
	if err != nil || !isCreated {
		t.Fatalf("CreateBoard(%q)=%+v/%v/%v", name, board, isCreated, err)
	}
	return board
}

func writePageFile(t *testing.T, name, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func sendPage(t *testing.T, c *Channel, number int64, contents string, replyTo int64) int64 {
	t.Helper()
	args := c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: number,
		Media: []c3types.MediaItem{{Kind: c3types.MediaFile, Path: writePageFile(t, "page.html", contents)}}}
	if replyTo > 0 {
		args.ReplyTo = &replyTo
	}
	id, err := c.board.SendReply(args)
	if err != nil {
		t.Fatalf("send page: %v", err)
	}
	return id
}

func boardLog(t *testing.T, c *Channel, name string) []boardLogEntry {
	t.Helper()
	var log []boardLogEntry
	if err := c.board.withBoardNamed(name, func(board *boardState) error {
		log = append(log, board.log...)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return log
}

func boardStreamCount(c *Channel, name string) int {
	count := 0
	_ = c.board.withBoardNamed(name, func(board *boardState) error { count = len(board.streams); return nil })
	return count
}

func startBoardSSE(t *testing.T, c *Channel, cookie *http.Cookie, name, lastID string) (*streamRecorder, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := request(http.MethodGet, "/board/"+name+"/events", "", cookie, false).WithContext(ctx)
	if lastID != "" {
		r.Header.Set("Last-Event-ID", lastID)
	}
	before := boardStreamCount(c, name)
	recorder := newStreamRecorder()
	done := make(chan struct{})
	go func() {
		c.routes().ServeHTTP(recorder, r)
		close(done)
	}()
	waitFor(t, func() bool { return boardStreamCount(c, name) == before+1 })
	return recorder, func() { cancel(); <-done }
}

// A page left open makes no request that would find its sign-in too old: its own
// streams have to end.
func TestStreamsEndWithAnIdleSignIn(t *testing.T) {
	c, _, cookie := newBoardTest(t)
	createBoard(t, c, "plan")
	c.heartbeatInterval = 5 * time.Millisecond
	board, stopBoard := startBoardSSE(t, c, cookie, "plan", "")
	defer stopBoard()
	chat, stopChat, _ := startSSE(c, cookie, "", "")
	defer stopChat()
	beats := func(stream *streamRecorder) bool {
		_, body := stream.snapshot()
		return strings.Contains(body, ":hb")
	}
	waitFor(t, func() bool { return beats(board) && beats(chat) })
	if boardStreamCount(c, "plan") != 1 || streamCount(c) != 1 {
		t.Fatal("a live sign-in lost its streams")
	}

	c.authMu.Lock()
	for _, current := range c.sessions {
		current.lastSeen = current.lastSeen.Add(-sessionIdleTTL)
	}
	c.authMu.Unlock()
	waitFor(t, func() bool { return boardStreamCount(c, "plan") == 0 && streamCount(c) == 0 })
}

// A sign-out between a stream's sign-in check and its registration finds no
// stream to close, so the stream has to end by itself.
func TestAStreamThatConnectsAtASignOutEnds(t *testing.T) {
	for path, lockOf := range map[string]func(c *Channel) *sync.Mutex{
		"/events":            func(c *Channel) *sync.Mutex { return &c.replayMu },
		"/board/plan/events": func(c *Channel) *sync.Mutex { return &c.board.mu },
	} {
		c, _, cookie := newBoardTest(t)
		createBoard(t, c, "plan")
		key := sessionKey(cookie.Value)
		checkedAt := func() time.Time {
			c.authMu.Lock()
			defer c.authMu.Unlock()
			return c.sessions[key].lastSeen
		}
		c.authMu.Lock()
		c.sessions[key].lastSeen = c.sessions[key].lastSeen.Add(-time.Minute)
		c.authMu.Unlock()
		before := checkedAt()

		registering := lockOf(c)
		registering.Lock()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			c.routes().ServeHTTP(newStreamRecorder(), request(http.MethodGet, path, "", cookie, false).WithContext(ctx))
			close(done)
		}()
		waitFor(t, func() bool { return checkedAt().After(before) })
		c.authMu.Lock()
		delete(c.sessions, key)
		c.authMu.Unlock()
		registering.Unlock()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Errorf("GET %s outlived the sign-out", path)
		}
		cancel()
		<-done
	}
}

func TestBoardReplyReachesOnlyThatBoardsViewers(t *testing.T) {
	c, _, cookie := newBoardTest(t)
	plan, other := createBoard(t, c, "plan"), createBoard(t, c, "other")
	planStream, stopPlan := startBoardSSE(t, c, cookie, "plan", "")
	defer stopPlan()
	otherStream, stopOther := startBoardSSE(t, c, cookie, "other", "")
	defer stopOther()
	webStream, cancelWeb, _ := startSSE(c, cookie, "", "")
	defer cancelWeb()
	waitFor(t, func() bool { return streamCount(c) == 1 })

	id, err := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, Text: "answer for plan"})
	if err != nil || id != 1 {
		t.Fatalf("SendReply=%d/%v, want the board's first id", id, err)
	}
	waitFor(t, func() bool { _, body := planStream.snapshot(); return strings.Contains(body, "answer for plan") })
	if _, body := planStream.snapshot(); !strings.Contains(body, "id: 1\nevent: message\n") {
		t.Fatalf("plan stream lacks the logged message event: %q", body)
	}
	time.Sleep(20 * time.Millisecond)
	if _, body := otherStream.snapshot(); strings.Contains(body, "answer for plan") {
		t.Fatalf("other board's viewer got plan's reply: %q", body)
	}
	if _, body := webStream.snapshot(); strings.Contains(body, "answer for plan") || len(c.replay) != 0 {
		t.Fatalf("web chat got a board reply: stream %q replay %d", body, len(c.replay))
	}
	if log := boardLog(t, c, "other"); len(log) != 0 {
		t.Fatalf("other board logged %+v", log)
	}
	if _, err := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: other.Number + 10, Text: "x"}); !errors.Is(err, errNoBoard) {
		t.Fatalf("reply to an unknown board number: %v", err)
	}
	if _, err := c.board.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: plan.Number, Text: "x"}); err == nil {
		t.Fatal("a reply addressed to the web channel was taken by the board channel")
	}
	if _, err := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, Text: " \n"}); err == nil {
		t.Fatal("an empty reply was logged")
	}
	if log := boardLog(t, c, "plan"); len(log) != 1 {
		t.Fatalf("plan's log %+v, want only the one answer", log)
	}
}

func TestBoardRefusesNonHTMLMedia(t *testing.T) {
	c, _, _ := newBoardTest(t)
	plan := createBoard(t, c, "plan")
	page := writePageFile(t, "page.html", "<p>ok</p>")
	directory := filepath.Join(t.TempDir(), "folder.html")
	if err := os.Mkdir(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		args c3types.ReplyArgs
	}{
		{"photo", c3types.ReplyArgs{Media: []c3types.MediaItem{{Kind: c3types.MediaPhoto, Path: page}}}},
		{"png file", c3types.ReplyArgs{Media: []c3types.MediaItem{{Kind: c3types.MediaFile, Path: writePageFile(t, "image.png", "png")}}}},
		{"two files", c3types.ReplyArgs{Media: []c3types.MediaItem{{Kind: c3types.MediaFile, Path: page}, {Kind: c3types.MediaFile, Path: page}}}},
		{"url", c3types.ReplyArgs{Media: []c3types.MediaItem{{Kind: c3types.MediaFile, URL: "https://example.invalid/page.html"}}}},
		{"directory", c3types.ReplyArgs{Media: []c3types.MediaItem{{Kind: c3types.MediaFile, Path: directory}}}},
		{"missing", c3types.ReplyArgs{Media: []c3types.MediaItem{{Kind: c3types.MediaFile, Path: directory + "/none.html"}}}},
		{"too big", c3types.ReplyArgs{Media: []c3types.MediaItem{{Kind: c3types.MediaFile, Path: writePageFile(t, "big.html", strings.Repeat("x", channel.BoardPageMaxBytes+1))}}}},
		{"buttons", c3types.ReplyArgs{Text: "pick", Buttons: [][]c3types.Button{{{Text: "a", Data: "a"}}}}},
		{"poll", c3types.ReplyArgs{Poll: &c3types.PollSpec{Question: "q", Options: []string{"a", "b"}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			test.args.Channel, test.args.ChatID = channel.BoardChannelName, plan.Number
			if _, err := c.board.SendReply(test.args); err == nil {
				t.Fatal("accepted")
			}
		})
	}
	if fifo := filepath.Join(t.TempDir(), "pipe.html"); exec.Command("mkfifo", fifo).Run() == nil {
		done := make(chan error, 1)
		go func() {
			_, err := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number,
				Media: []c3types.MediaItem{{Kind: c3types.MediaFile, Path: fifo}}})
			done <- err
		}()
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("a FIFO was taken as a page")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("sending a FIFO as the page blocked")
		}
	}
	if board, _ := c.board.BoardByName("plan"); board.Number != plan.Number || len(boardLog(t, c, "plan")) != 0 {
		t.Fatalf("a refused send left a trace: %+v", boardLog(t, c, "plan"))
	}
	sendPage(t, c, plan.Number, "<p>ok</p>", 0)
	if log := boardLog(t, c, "plan"); len(log) != 1 || log[0].Op != "page" || log[0].Rev != 1 {
		t.Fatalf("the one HTML file was not stored as rev 1: %+v", log)
	}
}

func TestNewRevisionIsStoredLoggedAndAnnounced(t *testing.T) {
	c, _, cookie := newBoardTest(t)
	plan := createBoard(t, c, "plan")
	stream, stop := startBoardSSE(t, c, cookie, "plan", "")
	defer stop()
	answer, _ := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, Text: "draft"})

	for rev := 1; rev <= 7; rev++ {
		sendPage(t, c, plan.Number, "<title>Plan v"+string(rune('0'+rev))+"</title><p>rev</p>", answer)
	}
	last := int64(7)
	directory := filepath.Join(c.board.directory, "plan")
	for rev := int64(1); rev <= last; rev++ {
		info, err := os.Stat(boardRevisionPath(directory, rev))
		if err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
			t.Fatalf("revision %d: %v/%v, want it kept with mode 0600", rev, info, err)
		}
	}
	record, err := os.ReadFile(filepath.Join(directory, boardRecordName))
	if err != nil || !strings.Contains(string(record), `"rev":7`) || !strings.Contains(string(record), `"title":"Plan v7"`) {
		t.Fatalf("board.json=%s/%v, want rev 7 and the page's title", record, err)
	}
	log := boardLog(t, c, "plan")
	page := log[len(log)-1]
	if page.Op != "page" || page.Rev != last || page.ReplyTo != answer || page.Dir != "out" {
		t.Fatalf("last log entry %+v, want the page at rev %d answering %d", page, last, answer)
	}
	waitFor(t, func() bool {
		_, body := stream.snapshot()
		return strings.Contains(body, `event: page`) && strings.Contains(body, `"rev":7`)
	})
	info, err := os.Stat(directory)
	if err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0o700 {
		t.Fatalf("board directory mode %v/%v, want 0700", info.Mode().Perm(), err)
	}
}

// A page is published by its log line: when the broker dies before board.json
// says so (here its save fails), the next start finishes it, title included.
func TestAPageWhoseRecordWasNeverSavedIsStillThePage(t *testing.T) {
	c, host, _ := newBoardTest(t)
	plan := createBoard(t, c, "plan")
	sendPage(t, c, plan.Number, "<title>One</title>", 0)
	record := filepath.Join(c.board.directory, "plan", boardRecordName)
	saved := readFile(t, record)
	// A non-empty directory where board.json goes makes its atomic rename fail.
	if err := os.Remove(record); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(record, "blocker"), 0o700); err != nil {
		t.Fatal(err)
	}
	sendPage(t, c, plan.Number, "<title>Two</title>", 0)
	if err := os.RemoveAll(record); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(record, []byte(saved), 0o600); err != nil {
		t.Fatal(err)
	}

	restarted := startBoardChannel(t, host)
	if page, _, err := restarted.board.revisionWithNumber("plan", ""); err != nil || string(page) != "<title>Two</title>" {
		t.Fatalf("page after the restart: %q, %v, want the logged one", page, err)
	}
	if record := readFile(t, record); !strings.Contains(record, `"rev":2`) || !strings.Contains(record, `"title":"Two"`) {
		t.Fatalf("board.json after the restart: %s, want page 2", record)
	}
}

// A page that couldn't be logged (its disk is full) never happened: the one
// before stays the page, and the next takes its number.
func TestAPageThatCannotBeLoggedChangesNothing(t *testing.T) {
	c, _, cookie := newBoardTest(t)
	plan := createBoard(t, c, "plan")
	sendPage(t, c, plan.Number, "<p>one</p>", 0)
	log := filepath.Join(c.board.directory, "plan", boardLogName)
	if err := os.Rename(log, log+".away"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(log, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number,
		Media: []c3types.MediaItem{{Kind: c3types.MediaFile, Path: writePageFile(t, "page.html", "<p>lost</p>")}}}); err == nil {
		t.Fatal("a page whose log line failed was accepted")
	}
	if id, err := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, Text: "lost words"}); err == nil || id != 0 {
		t.Fatalf("a text whose log line failed was reported as sent: id=%d err=%v", id, err)
	}
	if page, _, err := c.board.revisionWithNumber("plan", ""); err != nil || string(page) != "<p>one</p>" {
		t.Fatalf("page after the failure: %q, %v", page, err)
	}
	if err := os.Remove(log); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(log+".away", log); err != nil {
		t.Fatal(err)
	}
	sendPage(t, c, plan.Number, "<p>two</p>", 0)
	if state := boardStateOf(t, c, cookie, "plan"); state.Rev != 2 {
		t.Fatalf("rev %d after the next page, want 2", state.Rev)
	}
}

func TestLintWarnsButNeverRefuses(t *testing.T) {
	c, host, cookie := newBoardTest(t)
	plan := createBoard(t, c, "plan")
	stream, stop := startBoardSSE(t, c, cookie, "plan", "")
	defer stop()

	sendPage(t, c, plan.Number, `<p data-c3-part="1">clean</p><script>document.body.dataset.x = 1</script>`, 0)
	if strings.Contains(host.logText(), "lint") {
		t.Fatalf("a clean page was warned about: %s", host.logText())
	}
	risky := `<form action="/x"></form><a href="https://example.invalid" target="_blank">x</a><script>localStorage.x = 1; fetch("/y")</script>`
	sendPage(t, c, plan.Number, risky, 0)
	board, _ := c.board.BoardByName("plan")
	served, _, err := c.board.revisionWithNumber(board.Name, "")
	if err != nil || string(served) != risky {
		t.Fatalf("the warned page was not stored as the current page: %q/%v", served, err)
	}
	logged := host.logText()
	for _, want := range []string{"storage", "network", "outside URL", "form", "new windows"} {
		if !strings.Contains(logged, want) {
			t.Fatalf("lint log %q lacks %q", logged, want)
		}
	}
	waitFor(t, func() bool { _, body := stream.snapshot(); return strings.Contains(body, "event: notice") })
	if _, body := stream.snapshot(); strings.Count(body, "event: notice") != 1 {
		t.Fatalf("want one strip notice, for the risky page only: %q", body)
	}
}

func TestBoardSurvivesBrokerRestart(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	host := newFakeBoardHost()
	first := startBoardChannel(t, host)
	plan := createBoard(t, first, "plan")
	createBoard(t, first, "other")
	answer, _ := first.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, Text: "answer"})
	sendPage(t, first, plan.Number, "<title>Plan</title><p>v1</p>", answer)
	logPath := filepath.Join(first.board.directory, "plan", boardLogName)
	file, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = file.WriteString(`{"seq":3,"at":"2026-`) // a crash mid-append
	_ = file.Close()

	host.queuedMax = 40 // an inbound the broker queued but the log never saw
	second := startBoardChannel(t, host)
	restored, ok := second.board.BoardByName("plan")
	if !ok || restored.Number != plan.Number || restored.Owner != testOwner || restored.IsClosed {
		t.Fatalf("restored board %+v/%v, want %+v", restored, ok, plan)
	}
	if log := boardLog(t, second, "plan"); len(log) != 2 || log[1].Rev != 1 {
		t.Fatalf("restored log %+v, want the message and the page", log)
	}
	if page, _, err := second.board.revisionWithNumber("plan", ""); err != nil || string(page) != "<title>Plan</title><p>v1</p>" {
		t.Fatalf("restored page %q/%v", page, err)
	}
	id, err := second.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, Text: "after restart"})
	if err != nil || id != 41 {
		t.Fatalf("first id after restart=%d/%v, want 41 (above the held queue)", id, err)
	}
	if log := boardLog(t, second, "plan"); log[len(log)-1].Seq != 3 {
		t.Fatalf("seq after the torn line=%d, want 3", log[len(log)-1].Seq)
	}
	if lines := strings.Count(readFile(t, logPath), "\n"); lines != 3 {
		t.Fatalf("log has %d lines after the torn one was cut, want 3", lines)
	}
	third, _, err := second.board.CreateBoard("third", testOwner)
	if err != nil || third.Number != 3 {
		t.Fatalf("next board number=%d/%v, want 3 (never reused)", third.Number, err)
	}
	if log := boardLog(t, startBoardChannel(t, host), "plan"); len(log) != 3 || log[2].Text != "after restart" {
		t.Fatalf("the entry appended after the torn line did not survive the next restart: %+v", log)
	}
}

// A crash can keep back only the newline of the last line: that line is whole.
func TestBoardLogKeepsALastLineWithoutItsNewline(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	host := newFakeBoardHost()
	first := startBoardChannel(t, host)
	plan := createBoard(t, first, "plan")
	reply := func(c *Channel, text string) {
		t.Helper()
		if _, err := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, Text: text}); err != nil {
			t.Fatal(err)
		}
	}
	reply(first, "one")
	reply(first, "two")
	logPath := filepath.Join(first.board.directory, "plan", boardLogName)
	if err := os.WriteFile(logPath, []byte(strings.TrimSuffix(readFile(t, logPath), "\n")), 0o600); err != nil {
		t.Fatal(err)
	}
	reply(startBoardChannel(t, host), "three")
	var texts []string
	for _, entry := range boardLog(t, startBoardChannel(t, host), "plan") {
		texts = append(texts, entry.Text)
	}
	if got := strings.Join(texts, " "); got != "one two three" {
		t.Fatalf("log after two restarts=%q, want all three lines", got)
	}
}

// fullDisk is the log file on a disk with room bytes left: a write keeps what
// fits and fails, as write(2) does on a full disk.
type fullDisk struct {
	*os.File
	room int
}

func (disk fullDisk) Write(data []byte) (int, error) {
	written, _ := disk.File.Write(data[:min(disk.room, len(data))])
	return written, syscall.ENOSPC
}

// An append the disk cuts short leaves no fragment behind: the next entry is a
// line of its own, and every delivered answer is still there after a restart.
func TestAFailedLogAppendLeavesNoFragment(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	host := newFakeBoardHost()
	first := startBoardChannel(t, host)
	plan := createBoard(t, first, "plan")
	if _, err := first.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, Text: "before"}); err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(first.board.directory, "plan", boardLogName)
	before := readFile(t, logPath)
	file, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	line, _ := json.Marshal(boardLogEntry{Seq: 2, Dir: "out", ID: 2, Op: "message", Text: "never logged"})
	err = appendBoardLine(fullDisk{File: file, room: 12}, append(line, '\n'))
	_ = file.Close()
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("append on a full disk=%v, want ENOSPC", err)
	}
	if after := readFile(t, logPath); after != before {
		t.Fatalf("the failed append left %q behind", strings.TrimPrefix(after, before))
	}
	if _, err := first.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, Text: "delivered after"}); err != nil {
		t.Fatal(err)
	}
	if log := boardLog(t, startBoardChannel(t, host), "plan"); len(log) != 2 || log[0].Text != "before" || log[1].Text != "delivered after" {
		t.Fatalf("log after a restart %+v, want both answers", log)
	}
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestUnreadableBoardRecordStopsTheBoardChannel(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	host := newFakeBoardHost()
	first := startBoardChannel(t, host)
	createBoard(t, first, "plan")
	if err := os.WriteFile(filepath.Join(first.board.directory, "plan", boardRecordName), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	second := New()
	second.host = host
	if err := second.loadState(host); err != nil {
		t.Fatal(err)
	}
	if err := second.board.Start(context.Background(), host); err == nil || !strings.Contains(err.Error(), "plan") {
		t.Fatalf("Start with an unreadable board.json: %v, want an error naming the board", err)
	}
	if _, _, err := second.board.CreateBoard("next", testOwner); !errors.Is(err, errBoardsStopped) {
		t.Fatalf("a board was created on a channel that failed to start: %v", err)
	}
}

func TestBoardKeeperRules(t *testing.T) {
	c, _, _ := newBoardTest(t)
	plan := createBoard(t, c, "plan")
	if plan.Number != 1 || plan.Link != "http://127.0.0.1:8371/board/plan" || plan.Owner != testOwner {
		t.Fatalf("created board %+v", plan)
	}
	again, isCreated, err := c.board.CreateBoard("plan", channel.BoardOwner{CLI: "codex", SessionID: "other", CWD: "/elsewhere"})
	if err != nil || isCreated || again != plan {
		t.Fatalf("taken name returned %+v/%v/%v, want the stored board unchanged", again, isCreated, err)
	}
	for _, name := range []string{"assets", "Plan", "-plan", "../plan", ""} {
		if _, _, err := c.board.CreateBoard(name, testOwner); err == nil {
			t.Fatalf("CreateBoard(%q) accepted", name)
		}
	}
	if byNumber, ok := c.board.BoardByNumber(plan.Number); !ok || byNumber != plan {
		t.Fatalf("BoardByNumber=%+v/%v", byNumber, ok)
	}
	if boards := c.board.Boards(); len(boards) != 1 || boards[0] != plan {
		t.Fatalf("Boards=%+v", boards)
	}
	if starter, err := c.board.StarterHTML(); err != nil || !strings.Contains(starter, "c3.threads()") {
		t.Fatalf("StarterHTML=%q/%v", starter, err)
	}
	c.board.assets = fstest.MapFS{}
	if _, err := c.board.StarterHTML(); err == nil {
		t.Fatal("StarterHTML succeeded on a build without the starter")
	}
}

// A board changes its owner only from the one named, while it is open, and in
// its file before anywhere else.
func TestHandOverBoard(t *testing.T) {
	c, host, _ := newBoardTest(t)
	plan := createBoard(t, c, "plan")
	next := channel.BoardOwner{CLI: "t3#thread", SessionID: "thread-1", CWD: "/work/other"}
	ownerIn := func(c *Channel) channel.BoardOwner {
		t.Helper()
		board, ok := c.board.BoardByName("plan")
		if !ok {
			t.Fatal("no board plan")
		}
		return board.Owner
	}

	if err := c.board.HandOverBoard(plan.Number, next, testOwner); !errors.Is(err, errBoardOwner) || ownerIn(c) != testOwner {
		t.Fatalf("handed over from somebody else: %v, owner %+v", err, ownerIn(c))
	}
	directory := c.board.directory
	c.board.directory = filepath.Join(directory, "gone")
	if err := c.board.HandOverBoard(plan.Number, testOwner, next); err == nil || ownerIn(c) != testOwner {
		t.Fatalf("handed over without saving it: %v, owner %+v", err, ownerIn(c))
	}
	c.board.directory = directory
	if err := c.board.HandOverBoard(plan.Number, testOwner, next); err != nil || ownerIn(c) != next {
		t.Fatalf("handed over: %v, owner %+v", err, ownerIn(c))
	}
	if again := startBoardChannel(t, host); ownerIn(again) != next {
		t.Fatalf("after a restart the owner is %+v", ownerIn(again))
	}

	if err := c.board.withBoardNamed("plan", func(board *boardState) error { board.record.Closed = true; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := c.board.HandOverBoard(plan.Number, next, testOwner); !errors.Is(err, errBoardClosed) || ownerIn(c) != next {
		t.Fatalf("a closed board: %v, owner %+v", err, ownerIn(c))
	}
}

// TestBoardSendsTakeOnlyBoardDestinations: every send the session makes
// refuses a destination that is not a board route, as SendReply does.
func TestBoardSendsTakeOnlyBoardDestinations(t *testing.T) {
	c, _, _ := newBoardTest(t)
	plan := createBoard(t, c, "plan")
	answer, err := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, Text: "draft"})
	if err != nil {
		t.Fatal(err)
	}
	topic := int64(5)
	before := len(boardLog(t, c, "plan"))
	for name, send := range map[string]func() error{
		"reply to web": func() error {
			_, err := c.board.SendReply(c3types.ReplyArgs{Channel: "web", ChatID: plan.Number, Text: "x"})
			return err
		},
		"reply, topic": func() error {
			_, err := c.board.SendReply(c3types.ReplyArgs{ChatID: plan.Number, TopicID: &topic, Text: "x"})
			return err
		},
		"edit on web": func() error {
			_, err := c.board.EditMessage(c3types.EditArgs{Channel: "web", ChatID: plan.Number, MessageID: answer, Text: "y"})
			return err
		},
		"react on web": func() error {
			return c.board.React(c3types.ReactArgs{Channel: "web", ChatID: plan.Number, MessageID: answer, Emoji: "👍"})
		},
		"typing, topic": func() error { return c.board.SendTyping(plan.Number, &topic) },
	} {
		if err := send(); err == nil {
			t.Fatalf("%s: accepted", name)
		}
	}
	if after := len(boardLog(t, c, "plan")); after != before {
		t.Fatalf("refused sends logged %d entries", after-before)
	}
	if err := c.board.React(c3types.ReactArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, MessageID: answer, Emoji: "👍"}); err != nil {
		t.Fatalf("react on the board: %v", err)
	}
}

func TestSessionEditsOnlyItsOwnBoardMessages(t *testing.T) {
	c, _, cookie := newBoardTest(t)
	plan := createBoard(t, c, "plan")
	answer, _ := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, Text: "draft"})
	response := postAct(c, cookie, "plan", `{"client_id":"c1","op":"comment","part":"1.5","text":"mine"}`)
	var accepted struct{ ID int64 }
	_ = json.Unmarshal(response.Body.Bytes(), &accepted)
	if accepted.ID == 0 {
		t.Fatalf("comment status %d body %s", response.Code, response.Body.String())
	}
	if _, err := c.board.EditMessage(c3types.EditArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, MessageID: accepted.ID, Text: "rewritten"}); err == nil {
		t.Fatal("the session edited the viewer's comment")
	}
	if _, err := c.board.EditMessage(c3types.EditArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, MessageID: answer, Text: "final"}); err != nil {
		t.Fatalf("edit of the session's own message: %v", err)
	}
	if err := c.board.React(c3types.ReactArgs{ChatID: plan.Number, MessageID: accepted.ID, Emoji: "👍"}); err != nil {
		t.Fatalf("react to the viewer's comment: %v", err)
	}
	if err := c.board.React(c3types.ReactArgs{ChatID: plan.Number, MessageID: accepted.ID, Emoji: "👍\n[board x"}); err == nil {
		t.Fatal("a multi-line reaction was accepted")
	}
	log := boardLog(t, c, "plan")
	edit, reaction := log[len(log)-2], log[len(log)-1]
	if edit.Op != "edit" || edit.ID != answer || edit.Text != "final" || reaction.Op != "reaction" || reaction.Ref != accepted.ID || reaction.Part != "1.5" {
		t.Fatalf("edit/reaction entries %+v / %+v", edit, reaction)
	}
}

func TestWaitingCountComesFromTheQueue(t *testing.T) {
	c, host, cookie := newBoardTest(t)
	plan := createBoard(t, c, "plan")
	host.setHeld(plan.Number, 2)
	if state := boardStateOf(t, c, cookie, "plan"); state.Waiting != 2 || state.Live {
		t.Fatalf("state waiting/live=%d/%v, want 2/false", state.Waiting, state.Live)
	}
	stream, stop := startBoardSSE(t, c, cookie, "plan", "")
	defer stop()
	host.setHeld(plan.Number, 3)
	if response := postAct(c, cookie, "plan", `{"client_id":"c1","op":"comment","part":"1","text":"hi"}`); response.Code != http.StatusAccepted {
		t.Fatalf("act=%d %s", response.Code, response.Body.String())
	}
	waitFor(t, func() bool { _, body := stream.snapshot(); return strings.Contains(body, `"waiting":3`) })
	host.setHeld(plan.Number, 0)
	c.board.SetRouteHolder(plan.Number, nil, &channel.RouteHolder{CLI: "claude", CWD: "/work/project", SessionID: "session-1"})
	waitFor(t, func() bool {
		_, body := stream.snapshot()
		return strings.Contains(body, `"waiting":0`) && strings.Contains(body, `"live":true`)
	})
	if state := boardStateOf(t, c, cookie, "plan"); !state.Live || state.Holder["cli"] != "claude" || state.Holder["cwd"] != "/work/project" {
		t.Fatalf("state after holder change %+v", state)
	}
	host.setHeld(plan.Number, 1)
	if _, err := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, Text: "📨 Held — nothing lost. 1 message queued.", Notice: c3types.NoticeHeld}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { _, body := stream.snapshot(); return strings.Contains(body, `"waiting":1`) })
	if log := boardLog(t, c, "plan"); log[len(log)-1].Op != "comment" {
		t.Fatalf("a Held notice reached the log: %+v", log[len(log)-1])
	}
}

// TestAnAnswerIsAlwaysLogged: the session's text is logged whatever it starts
// with, in the thread it answers or in none; only a notice of C3's isn't.
func TestAnAnswerIsAlwaysLogged(t *testing.T) {
	c, _, cookie := newBoardTest(t)
	plan := createBoard(t, c, "plan")
	act := postAct(c, cookie, "plan", `{"client_id":"c1","op":"comment","part":"1","text":"is this safe?"}`)
	var accepted struct {
		ID int64 `json:"id"`
	}
	if act.Code != http.StatusAccepted || json.Unmarshal(act.Body.Bytes(), &accepted) != nil || accepted.ID == 0 {
		t.Fatalf("act=%d %s", act.Code, act.Body.String())
	}
	answer := "⚠️ Not yet: the migration drops a column."
	id, err := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, Text: answer, ReplyTo: &accepted.ID})
	log := boardLog(t, c, "plan")
	last := log[len(log)-1]
	if err != nil || id == 0 || last.ID != id || last.Op != "message" || last.Text != answer || last.ReplyTo != accepted.ID || last.Part != "1" {
		t.Fatalf("answer id=%d err=%v, last log entry %+v, want the answer logged on part 1", id, err, last)
	}
	for _, text := range []string{answer, "📨 Held up at the review.", "⏸ Permission is what I need."} {
		id, err := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, Text: text})
		log = boardLog(t, c, "plan")
		if last := log[len(log)-1]; err != nil || id == 0 || last.ID != id || last.Text != text {
			t.Fatalf("%q answering nothing: id=%d err=%v, last log entry %+v, want it logged", text, id, err, last)
		}
	}
	stream, stop := startBoardSSE(t, c, cookie, "plan", "")
	defer stop()
	if id, err := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, Text: "C3 is restarting.", Notice: c3types.NoticeWarning}); err != nil || id != 0 || len(boardLog(t, c, "plan")) != len(log) {
		t.Fatalf("a notice of C3's: id=%d err=%v, log grew to %d", id, err, len(boardLog(t, c, "plan")))
	}
	waitFor(t, func() bool {
		_, body := stream.snapshot()
		return strings.Contains(body, "event: notice") && strings.Contains(body, "C3 is restarting.")
	})
}

// TestBoardTextIsPlain: boards show text as typed, so the gate downgrades
// markup and the guidance asks for plain text.
func TestBoardTextIsPlain(t *testing.T) {
	c, _, _ := newBoardTest(t)
	caps := c.board.Capabilities()
	parts, _, _, err := capability.Gate(caps, c3types.Outbound{Channel: channel.BoardChannelName, ChatID: 1, Text: "**bold**", Markup: c3types.MarkupMarkdown})
	if err != nil || len(parts) != 1 || parts[0].Markup != c3types.MarkupNone || parts[0].Text != "**bold**" {
		t.Fatalf("gate parts=%+v err=%v, want the text as typed with no markup", parts, err)
	}
	if guidance := capability.GuidanceFor(caps); !strings.Contains(guidance, "Formatting: NONE") {
		t.Fatalf("board guidance does not ask for plain text:\n%s", guidance)
	}
}

// The waiting count follows the queue down: once the session takes what
// waited, the board's viewers hear 0 with no new request from them.
func TestWaitingCountReturnsToZeroOnceTheSessionTakesTheActions(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	host, clock := newFakeBoardHost(), &fakeTimers{}
	c := startBoardChannel(t, host, func(c *Channel) { c.board.after = clock.after })
	cookie := loginCookie(t, c)
	board := createBoard(t, c, "plan")
	c.board.SetRouteHolder(board.Number, nil, &channel.RouteHolder{CLI: "claude", CWD: "/work/plan", SessionID: "session-1"})
	stream := &boardStream{events: make(chan boardEvent, 16), done: make(chan struct{})}
	_ = c.board.withBoard(board.Number, func(state *boardState) error { state.streams[stream] = struct{}{}; return nil })

	host.setHeld(board.Number, 1) // the comment waits in the queue until the session takes it
	if response := postAct(c, cookie, "plan", `{"client_id":"w1","op":"comment","part":"1","text":"hello"}`); response.Code != http.StatusAccepted {
		t.Fatalf("act: %d %s", response.Code, response.Body)
	}
	host.setHeld(board.Number, 0) // the session took it
	clock.advance(boardWaitingRecheck)

	var told []int
	for len(stream.events) > 0 {
		event := <-stream.events
		var status struct{ Waiting *int }
		if event.kind == "status" && json.Unmarshal(event.data, &status) == nil && status.Waiting != nil {
			told = append(told, *status.Waiting)
		}
	}
	if len(told) < 2 || told[len(told)-2] != 1 || told[len(told)-1] != 0 {
		t.Fatalf("waiting counts the viewers heard = %v, want 1 then 0", told)
	}
	clock.advance(time.Minute)
	if len(stream.events) != 0 {
		t.Fatalf("%d more events after the count reached 0, want the rechecks to stop", len(stream.events))
	}
}

func TestMissingHeldCountIsLoggedOnceAndKeepsTheLastCount(t *testing.T) {
	c, host, cookie := newBoardTest(t)
	createBoard(t, c, "plan")
	other := createBoard(t, c, "other")
	host.setHeld(other.Number, 2)
	if state := boardStateOf(t, c, cookie, "other"); state.Waiting != 2 {
		t.Fatalf("waiting=%d, want 2", state.Waiting)
	}
	host.boardMu.Lock()
	host.heldErr = errors.New("the durable queue is disabled for this run")
	host.boardMu.Unlock()
	for range 3 {
		for _, name := range []string{"plan", "other"} {
			boardStateOf(t, c, cookie, name)
		}
		c.board.SetRouteHolder(other.Number, nil, nil)
	}
	if state := boardStateOf(t, c, cookie, "other"); state.Waiting != 2 {
		t.Fatalf("waiting=%d after the count went away, want the last value 2", state.Waiting)
	}
	host.mu.Lock()
	logged := 0
	for _, line := range host.logs {
		if strings.Contains(line, "held count") {
			logged++
		}
	}
	host.mu.Unlock()
	if logged != 1 {
		t.Fatalf("held-count failure logged %d times, want once", logged)
	}
}

func TestAsyncPruneStateFilesDebounces(t *testing.T) {
	c, _, _ := newBoardTest(t)
	now := time.Date(2026, 8, 30, 12, 0, 0, 0, time.UTC)
	c.now = func() time.Time { return now }
	c.voiceRetention = 1
	c.pruneInterval = 30 * time.Second

	dir, err := c.ensurePrivateDirectory(boardFilesDirectory)
	if err != nil {
		t.Fatal(err)
	}
	writeFile := func(name string, age time.Duration) {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
		mt := now.Add(-age)
		if err := os.Chtimes(p, mt, mt); err != nil {
			t.Fatal(err)
		}
	}
	writeFile("a", 3*time.Hour)
	writeFile("b", 2*time.Hour)
	c.pruneStateFilesAsync(boardFilesDirectory, "")
	c.waitBackground()
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Fatalf("first prune left %d files, want 1", len(entries))
	}

	// Second call within 30s debounce window is skipped.
	writeFile("c", 1*time.Hour)
	now = now.Add(10 * time.Second)
	c.pruneStateFilesAsync(boardFilesDirectory, "")
	c.waitBackground()
	if entries, _ := os.ReadDir(dir); len(entries) != 2 {
		t.Fatalf("debounced call pruned early, left %d files, want 2", len(entries))
	}

	// Call after 30s window runs and prunes back to 1.
	now = now.Add(25 * time.Second)
	c.pruneStateFilesAsync(boardFilesDirectory, "")
	c.waitBackground()
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Fatalf("post-window prune left %d files, want 1", len(entries))
	}
}

// A prune asked for within the debounce window still runs once the window
// has passed: a burst of uploads doesn't leave more than the retention until
// the next upload.
func TestDebouncedPruneRunsOnceTheWindowHasPassed(t *testing.T) {
	c, _, _ := newBoardTest(t)
	c.now = time.Now
	c.voiceRetention = 1
	c.pruneInterval = 100 * time.Millisecond
	dir, err := c.ensurePrivateDirectory(boardFilesDirectory)
	if err != nil {
		t.Fatal(err)
	}
	write := func(name string, age time.Duration) {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
		modified := time.Now().Add(-age)
		if err := os.Chtimes(path, modified, modified); err != nil {
			t.Fatal(err)
		}
	}
	write("a", time.Hour)
	c.pruneStateFilesAsync(boardFilesDirectory, "")
	c.waitBackground()
	write("b", 2*time.Hour)
	write("c", 3*time.Hour)
	c.pruneStateFilesAsync(boardFilesDirectory, "") // within the window
	for end := time.Now().Add(3 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		c.waitBackground()
		entries, _ := os.ReadDir(dir)
		if len(entries) == 1 {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("the prune asked for within the window never ran: %d files left, want 1", len(entries))
		}
	}
}

// Once Stop has begun no background work starts: its Add would race Stop's
// Wait, or its work run after Stop returned.
func TestNoBackgroundWorkStartsOnceStopHasBegun(t *testing.T) {
	c, _, _ := newBoardTest(t)
	c.voiceRetention = 1
	c.pruneInterval = 0
	dir, err := c.ensurePrivateDirectory(boardFilesDirectory)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Stop(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a", "b", "c"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	c.pruneStateFilesAsync(boardFilesDirectory, "")
	c.waitBackground()
	if entries, _ := os.ReadDir(dir); len(entries) != 3 {
		t.Fatalf("a prune ran after Stop: %d files left, want 3", len(entries))
	}
}

// Stop waits for background work still running only until its deadline: a
// stuck disk write doesn't hold shutdown, and Stop says it left work behind.
func TestStopWaitsForBackgroundWorkOnlyUntilItsDeadline(t *testing.T) {
	c, _, _ := newBoardTest(t)
	c.stopTimeout = 100 * time.Millisecond
	stuck := make(chan struct{})
	if !c.goBackground(func() { <-stuck }) {
		t.Fatal("background work refused before Stop")
	}
	stopped := make(chan error, 1)
	go func() { stopped <- c.Stop() }()
	select {
	case err := <-stopped:
		if err == nil {
			t.Error("Stop left stuck background work behind without saying so")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Stop waited on stuck background work past its deadline")
	}
	close(stuck)
	c.waitBackground()
}

func TestCloseReleasesTheBoardAndTellsTheSession(t *testing.T) {
	c, host, cookie := newBoardTest(t)
	plan := createBoard(t, c, "plan")
	answer, _ := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, Text: "draft"})
	closedFirst := false
	host.onClose = func(number int64) {
		board, _ := c.board.BoardByNumber(number)
		closedFirst = board.IsClosed
	}
	stream, stop := startBoardSSE(t, c, cookie, "plan", "")
	defer stop()
	w := httptest.NewRecorder()
	c.routes().ServeHTTP(w, request(http.MethodPost, "/board/plan/close", "", cookie, true))
	if w.Code != http.StatusNoContent || len(host.closed) != 1 || host.closed[0] != plan.Number || !closedFirst {
		t.Fatalf("close=%d released=%v closed-before-release=%v", w.Code, host.closed, closedFirst)
	}
	waitFor(t, func() bool { _, body := stream.snapshot(); return strings.Contains(body, `"closed":true`) })
	act := postAct(c, cookie, "plan", `{"client_id":"c2","op":"approve","ref":`+itoa(answer)+`}`)
	if act.Code != http.StatusConflict || !strings.Contains(act.Body.String(), `"closed"`) {
		t.Fatalf("act on a closed board=%d %s, want 409 closed", act.Code, act.Body.String())
	}
	if _, err := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number, Text: "late"}); !errors.Is(err, errBoardClosed) {
		t.Fatalf("reply to a closed board: %v", err)
	}
	if !strings.Contains(readFile(t, filepath.Join(c.board.directory, "plan", boardRecordName)), `"closed":true`) {
		t.Fatal("closed was not stored")
	}
	host.closeErr = errors.New("route still held")
	w = httptest.NewRecorder()
	c.routes().ServeHTTP(w, request(http.MethodPost, "/board/plan/close", "", cookie, true))
	if w.Code != http.StatusInternalServerError || len(host.closed) != 2 {
		t.Fatalf("a repeated close after a failed release=%d released=%v, want a second release try and 500", w.Code, host.closed)
	}
}

// The broker sends the real file's path, which may have no extension, and the name that the agent gave.
func TestAPageOrDocumentGoesByItsGivenName(t *testing.T) {
	stored := writePageFile(t, "6f1e2c", "<p>stored</p>")
	media := []c3types.MediaItem{{Kind: c3types.MediaFile, Path: stored, Name: "page.html"}}
	page, err := readBoardPage(media)
	if err != nil || string(page) != "<p>stored</p>" {
		t.Errorf("page = %q (%v)", page, err)
	}
	media[0] = c3types.MediaItem{Kind: c3types.MediaFile, Path: writePageFile(t, "real.html", ""), Name: "page.txt"}
	if _, err := readBoardPage(media); err == nil {
		t.Error("a page named .txt was accepted")
	}
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	c, _, _ := newHandlerChannel()
	media[0] = c3types.MediaItem{Kind: c3types.MediaFile, Path: stored, Name: "report.html"}
	if _, err := c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: 42, Media: media}); err != nil || c.replay[0].payload.Attachment.Name != "report.html" {
		t.Errorf("web chat: %+v (%v)", c.replay, err)
	}
}
