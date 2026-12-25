package web

import (
	"bytes"
	"encoding/json"
	"fmt"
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
)

func boardHistoryOf(t *testing.T, c *Channel, cookie *http.Cookie) boardHistoryView {
	t.Helper()
	response := serve(c, request(http.MethodGet, "/board/plan/history", "", cookie, false))
	var view boardHistoryView
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &view) != nil {
		t.Fatalf("GET history=%d %s", response.Code, response.Body.String())
	}
	return view
}

func sendBoardText(t *testing.T, c *Channel, number, replyTo int64, text string) int64 {
	t.Helper()
	id, err := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: number, Text: text, ReplyTo: &replyTo})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// Each row says what its page answers in the owner's own words, without the
// page's quote; what an approval approved; the caption of a page that answers
// nothing. A restart reads the same list.
func TestHistoryRowsSayWhatEachPageAnswers(t *testing.T) {
	c, host, cookie := newBoardTest(t)
	plan := createBoard(t, c, "plan")
	act := func(body string) int64 { t.Helper(); return acceptedID(t, postAct(c, cookie, "plan", body)) }

	if _, err := c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: plan.Number,
		Media: []c3types.MediaItem{{Kind: c3types.MediaFile, Path: writePageFile(t, "page.html", "<p>1</p>"), Caption: "First\ndraft"}}}); err != nil {
		t.Fatal(err)
	}
	comment := act(`{"client_id":"a","op":"comment","part":"pricing","text":"make this shorter","quote":"Our prices\nare long"}`)
	sendPage(t, c, plan.Number, "<p>2</p>", comment)
	proposal := sendBoardText(t, c, plan.Number, comment, "Shall I rename it?\n[apply: Rename it]")
	approve := act(`{"client_id":"b","op":"approve","ref":` + itoa(proposal) + `,"note":"go"}`)
	sendPage(t, c, plan.Number, "<p>3</p>", approve)
	tap := act(`{"client_id":"c","op":"tap","part":"2","value":"pick-b","from_page":true}`)
	sendPage(t, c, plan.Number, "<p>4</p>", tap)
	voice := logVoiceAct(t, c, "plan", "3")
	if _, err := c.board.SendReadback(c3types.ReadbackArgs{ChatID: plan.Number, ReplyTo: &voice, Transcript: "move it up"}); err != nil {
		t.Fatal(err)
	}
	sendPage(t, c, plan.Number, "<p>5</p>", voice)
	sendPage(t, c, plan.Number, "<p>6</p>", proposal) // answers the agent's own message: nobody's words

	view := boardHistoryOf(t, c, cookie)
	want := []boardVersion{
		{Rev: 6, ReplyTo: proposal},
		{Rev: 5, ReplyTo: voice, Op: "voice", Part: "3", Words: "move it up"},
		{Rev: 4, ReplyTo: tap, Op: "tap", Part: "2", Words: "pick-b", FromPage: true},
		{Rev: 3, ReplyTo: approve, Op: "approve", Words: "Rename it"},
		{Rev: 2, ReplyTo: comment, Op: "comment", Part: "pricing", Words: "make this shorter"},
		{Rev: 1, Caption: "First draft"},
	}
	if view.Rev != 6 || len(view.Versions) != len(want) {
		t.Fatalf("history %+v, want %d versions, current 6", view, len(want))
	}
	for index, version := range view.Versions {
		if version.At.IsZero() {
			t.Errorf("version %d has no time", version.Rev)
		}
		version.At = time.Time{}
		if want[index].Part == "" {
			version.Part = "" // the approve took the proposal's part
		}
		if version != want[index] {
			t.Errorf("row %d = %+v, want %+v", index, version, want[index])
		}
	}
	if again := boardHistoryOf(t, startBoardChannelWithLogin(t, host, cookie), cookie); fmt.Sprint(again) != fmt.Sprint(view) {
		t.Fatalf("history after a restart %+v, want %+v", again, view)
	}
}

// The list reaches past the log lines kept in memory, over a thousand
// versions, and leaves out a version whose file is gone.
func TestHistoryReachesPastTheKeptLog(t *testing.T) {
	c, host, cookie := newBoardTest(t)
	createBoard(t, c, "plan")
	const versions = 1200
	directory := filepath.Join(c.board.directory, "plan")
	var log bytes.Buffer
	encoder := json.NewEncoder(&log)
	for rev := int64(1); rev <= versions; rev++ {
		_ = encoder.Encode(boardLogEntry{Seq: 2*rev - 1, At: time.Now(), Dir: "in", ID: 2*rev - 1, Op: "comment", Part: "1", Text: "change " + itoa(rev)})
		_ = encoder.Encode(boardLogEntry{Seq: 2 * rev, At: time.Now(), Dir: "out", ID: 2 * rev, Op: "page", ReplyTo: 2*rev - 1, Rev: rev})
		if rev == 2 {
			continue // an older broker deleted this one
		}
		if err := os.WriteFile(boardRevisionPath(directory, rev), []byte("<p>"+itoa(rev)+"</p>"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(directory, boardLogName), log.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	started := time.Now()
	c = startBoardChannelWithLogin(t, host, cookie)
	t.Logf("start with %d versions: %v", versions, time.Since(started))
	view := boardHistoryOf(t, c, cookie)
	if view.Rev != versions || len(view.Versions) != versions-1 {
		t.Fatalf("current %d with %d versions, want %d with %d", view.Rev, len(view.Versions), versions, versions-1)
	}
	oldest, next := view.Versions[versions-2], view.Versions[versions-3]
	if oldest.Rev != 1 || oldest.Words != "change 1" || next.Rev != 3 {
		t.Fatalf("oldest rows %+v, %+v, want 1 with its words, then 3", oldest, next)
	}
	if log := boardLog(t, c, "plan"); len(log) != channel.BoardLogHistoryEntries {
		t.Fatalf("%d log lines in memory, want %d", len(log), channel.BoardLogHistoryEntries)
	}
	if page, _, err := c.board.revisionWithNumber("plan", "1"); err != nil || string(page) != "<p>1</p>" {
		t.Fatalf("oldest version: %q, %v", page, err)
	}
}

func TestHistoryIsTheSignedInOwnersOnly(t *testing.T) {
	c, _, cookie := newBoardTest(t)
	createBoard(t, c, "plan")
	history := func(name string, cookie *http.Cookie, origin string) *http.Request {
		r := request(http.MethodGet, "/board/"+name+"/history", "", cookie, false)
		if origin != "" {
			r.Header.Set("Origin", origin)
		}
		return r
	}
	expectBoardError(t, serve(c, history("plan", nil, "")), http.StatusUnauthorized, "unauthorized")
	expectBoardError(t, serve(c, history("plan", cookie, "https://evil.example")), http.StatusForbidden, "forbidden")
	expectBoardError(t, serve(c, history("ghost", cookie, "")), http.StatusNotFound, "not_found")
	if empty := serve(c, history("plan", cookie, "")); empty.Code != http.StatusOK || empty.Body.String() != "{\"rev\":0,\"versions\":[]}\n" {
		t.Fatalf("history before the first page=%d %s", empty.Code, empty.Body.String())
	}
}

// startBoardChannelWithLogin is the broker started again on the same state,
// with the same operator signed in.
func startBoardChannelWithLogin(t *testing.T, host *fakeBoardHost, cookie *http.Cookie) *Channel {
	t.Helper()
	c := startBoardChannel(t, host)
	*cookie = *loginCookie(t, c)
	return c
}

func postRestore(c *Channel, cookie *http.Cookie, rev, from int64) *httptest.ResponseRecorder {
	return serve(c, request(http.MethodPost, "/board/plan/restore", fmt.Sprintf(`{"rev":%d,"from":%d}`, rev, from), cookie, true))
}

// restored takes rev back and returns the number it is the current page under.
func restored(t *testing.T, c *Channel, cookie *http.Cookie, rev, from int64) int64 {
	t.Helper()
	response := postRestore(c, cookie, rev, from)
	var answer struct{ Rev int64 }
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &answer) != nil {
		t.Fatalf("restore %d from %d=%d %s", rev, from, response.Code, response.Body.String())
	}
	return answer.Rev
}

// newRestoreTest is board plan at version 3 of the pages "<title>V1</title>" on.
func newRestoreTest(t *testing.T) (*Channel, *fakeBoardHost, *http.Cookie, channel.Board) {
	t.Helper()
	c, host, cookie := newBoardTest(t)
	plan := createBoard(t, c, "plan")
	for _, title := range []string{"V1", "V2", "V3"} {
		sendPage(t, c, plan.Number, "<title>"+title+"</title>", 0)
	}
	return c, host, cookie, plan
}

func trySendPage(t *testing.T, c *Channel, number int64, contents string, replyTo int64) error {
	t.Helper()
	args := c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: number,
		Media: []c3types.MediaItem{{Kind: c3types.MediaFile, Path: writePageFile(t, "page.html", contents)}}}
	if replyTo > 0 {
		args.ReplyTo = &replyTo
	}
	_, err := c.board.SendReply(args)
	return err
}

// commentText posts the owner's comment and returns its id and the line the
// session got for it.
func commentText(t *testing.T, c *Channel, host *fakeBoardHost, cookie *http.Cookie, clientID string) (int64, string) {
	t.Helper()
	id := acceptedID(t, postAct(c, cookie, "plan", `{"client_id":"`+clientID+`","op":"comment","part":"1","text":"and now?"}`))
	emitted := host.emittedSnapshot()
	return id, emitted[len(emitted)-1].Text
}

func putBackText(c *Channel, backTo, rev int64) string {
	return fmt.Sprintf("The owner put the page back to version %d (as version %d). Unless your file already starts from version %d or a later one, copy %s over it before you change anything.",
		backTo, rev, rev, boardRevisionPath(filepath.Join(c.board.directory, "plan"), rev))
}

// Going back puts the old page on top as a new version, for every open tab, and
// erases nothing; going back from that is the undo.
func TestGoingBackPutsTheOldPageOnTop(t *testing.T) {
	c, _, cookie, _ := newRestoreTest(t)
	stream, stop := startBoardSSE(t, c, cookie, "plan", "")
	defer stop()

	if rev := restored(t, c, cookie, 1, 3); rev != 4 {
		t.Fatalf("the return is version %d, want 4", rev)
	}
	if state := boardStateOf(t, c, cookie, "plan"); state.Rev != 4 || state.Title != "V1" {
		t.Fatalf("rev %d title %q, want 4 and the old page's title", state.Rev, state.Title)
	}
	if page, _, err := c.board.revisionWithNumber("plan", ""); err != nil || string(page) != "<title>V1</title>" {
		t.Fatalf("page %q, %v", page, err)
	}
	log := boardLog(t, c, "plan")
	if line := log[len(log)-1]; line.Op != "page" || line.Dir != "out" || line.Rev != 4 || line.BackTo != 1 || line.From != "operator" {
		t.Fatalf("log line %+v, want a page line back to 1 by the owner", line)
	}
	waitFor(t, func() bool {
		_, body := stream.snapshot()
		return strings.Contains(body, "event: page") && strings.Contains(body, `"rev":4,"back_to":1`)
	})
	if rev := restored(t, c, cookie, 3, 4); rev != 5 {
		t.Fatalf("the undo is version %d, want 5", rev)
	}
	view := boardHistoryOf(t, c, cookie)
	if len(view.Versions) != 5 || view.Versions[0].BackTo != 3 || view.Versions[1].BackTo != 1 || view.Versions[2].BackTo != 0 {
		t.Fatalf("history %+v, want all 5 versions, the top two returns", view.Versions)
	}
}

// A retry whose first answer was lost makes no second copy and spends no rate,
// also after a restart; two devices asking at once make one.
func TestGoingBackTwiceMakesOneCopy(t *testing.T) {
	c, host, cookie, _ := newRestoreTest(t)
	var both sync.WaitGroup
	for range 2 {
		both.Add(1)
		go func() {
			defer both.Done()
			if response := postRestore(c, cookie, 1, 3); response.Code != http.StatusOK || response.Body.String() != "{\"rev\":4}\n" {
				t.Errorf("restore=%d %s", response.Code, response.Body.String())
			}
		}()
	}
	both.Wait()
	for range channel.BoardActsPerMinute {
		if rev := restored(t, c, cookie, 1, 3); rev != 4 {
			t.Fatalf("the retry made version %d", rev)
		}
	}
	c = startBoardChannelWithLogin(t, host, cookie)
	if rev := restored(t, c, cookie, 1, 3); rev != 4 || len(boardHistoryOf(t, c, cookie).Versions) != 4 {
		t.Fatalf("the retry after a restart made version %d", rev)
	}
}

func TestGoingBackIsRefused(t *testing.T) {
	c, _, cookie, plan := newRestoreTest(t)
	const path, body = "/board/plan/restore", `{"rev":1,"from":3}`
	expectBoardError(t, serve(c, request(http.MethodPost, path, body, nil, true)), http.StatusUnauthorized, "unauthorized")
	for _, origin := range []string{"https://evil.example", "null", ""} {
		r := request(http.MethodPost, path, body, cookie, false)
		if origin != "" {
			r.Header.Set("Origin", origin)
		}
		expectBoardError(t, serve(c, r), http.StatusForbidden, "forbidden")
	}
	expectBoardError(t, serve(c, request(http.MethodPost, "/board/ghost/restore", body, cookie, true)), http.StatusNotFound, "not_found")
	for _, bad := range []string{`{"rev":0,"from":3}`, `{"rev":3,"from":3}`, `{"rev":1}`, `{"rev":1,"from":3,"by":"me"}`, `nonsense`} {
		expectBoardError(t, serve(c, request(http.MethodPost, path, bad, cookie, true)), http.StatusBadRequest, "invalid")
	}
	expectBoardError(t, postRestore(c, cookie, 4, 3), http.StatusNotFound, "not_found")
	expectBoardError(t, postRestore(c, cookie, 1, 2), http.StatusConflict, "conflict") // another device, or the agent, was first
	expectBoardError(t, postRestore(c, cookie, 1, 9), http.StatusConflict, "conflict")
	if err := os.Remove(boardRevisionPath(filepath.Join(c.board.directory, "plan"), 2)); err != nil {
		t.Fatal(err)
	}
	expectBoardError(t, postRestore(c, cookie, 2, 3), http.StatusNotFound, "not_found") // an older broker deleted it
	if state := boardStateOf(t, c, cookie, "plan"); state.Rev != 3 {
		t.Fatalf("a refused return moved the page to %d", state.Rev)
	}

	from := int64(3)
	to := func(turn int) int64 { return []int64{1, 3}[turn%2] } // the version it already is costs nothing
	for turn := range channel.BoardActsPerMinute {
		from = restored(t, c, cookie, to(turn), from)
	}
	limited := postRestore(c, cookie, to(channel.BoardActsPerMinute), from)
	expectBoardError(t, limited, http.StatusTooManyRequests, "rate")
	if limited.Header().Get("Retry-After") == "" {
		t.Fatal("no Retry-After on a return past the rate")
	}
	if over := postAct(c, cookie, "plan", `{"client_id":"a","op":"comment","part":"1","text":"x"}`); over.Code != http.StatusTooManyRequests {
		t.Fatalf("an act after a minute's returns=%d, want them to share the owner's rate", over.Code)
	}
	if response := serve(c, request(http.MethodPost, "/board/plan/close", "", cookie, true)); response.Code != http.StatusNoContent {
		t.Fatalf("close=%d", response.Code)
	}
	expectBoardError(t, postRestore(c, cookie, 1, from), http.StatusConflict, "closed")
	if board, _ := c.board.BoardByNumber(plan.Number); !board.IsClosed || len(boardHistoryOf(t, c, cookie).Versions) == 0 {
		t.Fatal("a read-only board's history can't be read")
	}
}

// Every line of the owner's after going back tells the session until a page
// replaces the return, whichever line reaches it first, also after a restart,
// and in words the owner's and the page's text can't fake.
func TestEveryLineTellsOfTheReturnUntilAPageReplacesIt(t *testing.T) {
	c, host, cookie, plan := newRestoreTest(t)
	expect := func(what, line string, isTold bool) {
		t.Helper()
		if strings.HasSuffix(line, "\n[board plan] "+putBackText(c, 1, 4)) != isTold || strings.Contains(line, "put the page back") != isTold {
			t.Fatalf("%s: line %q, want it to tell of the return: %v", what, line, isTold)
		}
	}
	_, line := commentText(t, c, host, cookie, "before")
	expect("before the return", line, false)
	restored(t, c, cookie, 1, 3)
	voice := postVoice(c, cookie, "plan", nil, map[string]string{"X-Client-Id": "voice", "X-Board-Part": "1", "X-Voice-Segment": "1", "X-Voice-Unsent": "refused"})
	acceptedID(t, voice)
	emitted := host.emittedSnapshot()
	expect("a voice note", emitted[len(emitted)-1].Text, true)
	pencil := acceptedID(t, postAct(c, cookie, "plan", pencilBody("pen", "2", freeformSelection)))
	acceptedID(t, postAct(c, cookie, "plan", `{"client_id":"cmd","op":"comment","part":"2","text":"make it blue","ref":`+itoa(pencil)+`}`))
	emitted = host.emittedSnapshot()
	expect("a pencil command", emitted[len(emitted)-1].Text, true)
	if lines := strings.Split(emitted[len(emitted)-1].Text, "\n"); !couldForgeBoardLine(lines[len(lines)-1]) {
		t.Fatal("the owner's or the page's text could carry this line")
	}
	c = startBoardChannelWithLogin(t, host, cookie)
	comment, line := commentText(t, c, host, cookie, "after")
	expect("after a restart", line, true)

	// The comment can reach the session before the voice note, which waits for
	// its transcript: the page that answers it is taken on the comment's word.
	if err := trySendPage(t, c, plan.Number, "<title>New</title>", comment); err != nil {
		t.Fatal(err)
	}
	_, line = commentText(t, c, host, cookie, "replaced")
	expect("once a page replaced the return", line, false)
}

// The page's script speaks for no one: its act neither tells the session of the
// return nor lets a page over it, and the owner's next line still tells.
func TestThePagesActTellsNothingOfTheReturn(t *testing.T) {
	c, host, cookie, plan := newRestoreTest(t)
	restored(t, c, cookie, 1, 3)
	tap := acceptedID(t, postAct(c, cookie, "plan", `{"client_id":"tap","op":"tap","part":"1","value":"b","from_page":true}`))
	if line := host.emittedSnapshot()[0].Text; strings.Contains(line, "put the page back") {
		t.Fatalf("the page's own tap tells of the return: %q", line)
	}
	if _, line := commentText(t, c, host, cookie, "own"); !strings.Contains(line, putBackText(c, 1, 4)) {
		t.Fatalf("the owner's line after the page's tap: %q", line)
	}
	if err := trySendPage(t, c, plan.Number, "<title>Stale</title>", tap); err == nil {
		t.Fatal("a page answering the page's own tap was taken over the return")
	}
}

// A page is taken when the line it answers told of the return it replaces,
// whatever the order of their ids and also after a restart; a line from before
// it, or one that told of an earlier return, doesn't count.
func TestAPageIsTakenOnTheWordOfTheLineItAnswers(t *testing.T) {
	t.Run("a return while a voice note uploads", func(t *testing.T) {
		gate := t.TempDir()
		fakeFFmpeg(t, gate)
		c, host, cookie, plan := newRestoreTest(t)
		responses := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			responses <- postVoice(c, cookie, "plan", []byte("audio"), map[string]string{"X-Client-Id": "voice", "X-Board-Part": "1"})
		}()
		waitFor(t, func() bool { _, err := os.Stat(filepath.Join(gate, "started")); return err == nil })
		restored(t, c, cookie, 1, 3)
		if err := os.WriteFile(filepath.Join(gate, "release"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		voice := acceptedID(t, <-responses)
		if line := host.emittedSnapshot()[0].Text; !strings.Contains(line, putBackText(c, 1, 4)) {
			t.Fatalf("voice line %q", line)
		}
		c = startBoardChannelWithLogin(t, host, cookie)
		if err := trySendPage(t, c, plan.Number, "<title>New</title>", voice); err != nil {
			t.Fatalf("a page answering the voice note that told of the return: %v", err)
		}
	})
	t.Run("a second return", func(t *testing.T) {
		c, host, cookie, plan := newRestoreTest(t)
		before, _ := commentText(t, c, host, cookie, "before")
		restored(t, c, cookie, 1, 3)
		first, _ := commentText(t, c, host, cookie, "first")
		restored(t, c, cookie, 2, 4)
		second, line := commentText(t, c, host, cookie, "second")
		if !strings.Contains(line, putBackText(c, 2, 5)) {
			t.Fatalf("line after the second return %q", line)
		}
		for _, line := range []int64{before, first} {
			c = startBoardChannelWithLogin(t, host, cookie)
			if err := trySendPage(t, c, plan.Number, "<title>Stale</title>", line); err == nil || !strings.Contains(err.Error(), putBackText(c, 2, 5)) {
				t.Fatalf("a page answering line %d, which told nothing of the second return: %v", line, err)
			}
		}
		c = startBoardChannelWithLogin(t, host, cookie)
		if err := trySendPage(t, c, plan.Number, "<title>New</title>", second); err != nil {
			t.Fatal(err)
		}
	})
}

// The line ending a recording whose parts stopped is one the session answers
// too, so it tells of a return as any other does.
func TestTheLineEndingARecordingTellsOfTheReturn(t *testing.T) {
	test := newRecordingTest(t)
	board, _ := test.c.board.BoardByName("plan")
	sendPage(t, test.c, board.Number, "<p>1</p>", 0)
	sendPage(t, test.c, board.Number, "<p>2</p>", 0)
	test.send("a", 1, true, "refused")
	restored(t, test.c, test.cookie, 1, 2)
	test.clock.advance(boardVoiceWait)
	emitted := test.host.emittedSnapshot()
	if ended := emitted[len(emitted)-1].Text; !strings.HasSuffix(ended, "no further part arrived.\n[board plan] "+putBackText(test.c, 1, 3)) {
		t.Fatalf("ending line %q", ended)
	}
}

// A page the session sent before it could know of the return is refused once,
// with what to do; the one sent after that is taken, whatever it answers. A line
// queued before the refusal and read after it says when to leave the file be.
func TestAPageUnawareOfTheReturnIsRefusedOnce(t *testing.T) {
	c, host, cookie, plan := newRestoreTest(t)
	asked, _ := commentText(t, c, host, cookie, "a")
	restored(t, c, cookie, 1, 3)
	queued, note := commentText(t, c, host, cookie, "b")
	err := trySendPage(t, c, plan.Number, "<title>Stale</title>", asked)
	if err == nil || !strings.Contains(err.Error(), putBackText(c, 1, 4)) || !strings.Contains(err.Error(), "send the page again") {
		t.Fatalf("a page over the return: %v, want it refused with what to do", err)
	}
	if state := boardStateOf(t, c, cookie, "plan"); state.Rev != 4 || state.Title != "V1" {
		t.Fatalf("the refused page changed the board: %d %q", state.Rev, state.Title)
	}
	sendBoardText(t, c, plan.Number, asked, "on it") // a text is never refused
	if err := trySendPage(t, c, plan.Number, "<title>V1 plus a</title>", asked); err != nil {
		t.Fatalf("the page after the refusal: %v", err)
	}
	if !strings.Contains(note, "Unless your file already starts from version 4 or a later one, copy ") {
		t.Fatalf("the queued line %q would have the session drop its change", note)
	}
	if err := trySendPage(t, c, plan.Number, "<title>V1 plus a and b</title>", queued); err != nil {
		t.Fatalf("a page once the return is replaced: %v", err)
	}
	// Another return is another refusal.
	restored(t, c, cookie, 1, 6)
	if err := trySendPage(t, c, plan.Number, "<title>Stale</title>", 0); err == nil {
		t.Fatal("a page over a second return was taken")
	}
}

// A broker that dies on the way leaves the return either not made (its file
// alone was copied) or made whole: current, told and refused over, and not
// copied again by the owner's retry.
func TestACrashWhileGoingBackLeavesItWholeOrNotMade(t *testing.T) {
	t.Run("only the file was copied", func(t *testing.T) {
		c, host, cookie, _ := newRestoreTest(t)
		if err := storeBoardRevision(filepath.Join(c.board.directory, "plan"), 4, []byte("<title>V1</title>")); err != nil {
			t.Fatal(err)
		}
		c = startBoardChannelWithLogin(t, host, cookie)
		if view := boardHistoryOf(t, c, cookie); view.Rev != 3 || len(view.Versions) != 3 {
			t.Fatalf("history after the crash %+v, want version 3 on top", view)
		}
		if rev := restored(t, c, cookie, 1, 3); rev != 4 {
			t.Fatalf("the retry made version %d, want 4", rev)
		}
	})
	t.Run("the line was logged, the record not saved", func(t *testing.T) {
		c, host, cookie, plan := newRestoreTest(t)
		record := filepath.Join(c.board.directory, "plan", boardRecordName)
		before := readFile(t, record)
		restored(t, c, cookie, 1, 3)
		if err := os.WriteFile(record, []byte(before), 0o600); err != nil {
			t.Fatal(err)
		}
		c = startBoardChannelWithLogin(t, host, cookie)
		if state := boardStateOf(t, c, cookie, "plan"); state.Rev != 4 || state.Title != "V1" {
			t.Fatalf("after the crash rev %d title %q, want the return", state.Rev, state.Title)
		}
		if rev := restored(t, c, cookie, 1, 3); rev != 4 {
			t.Fatalf("the retry made version %d, want none", rev)
		}
		if err := trySendPage(t, c, plan.Number, "<title>Stale</title>", 0); err == nil {
			t.Fatal("a page over the return was taken after the crash")
		}
		if err := trySendPage(t, c, plan.Number, "<title>Mine</title>", 0); err != nil {
			t.Fatal(err)
		}
	})
}

// An older broker refuses a board.json with a field it doesn't know, and all
// its boards with it: a return leaves only the fields v0.5 reads.
func TestAnOlderBrokerStillReadsABoardThatWentBack(t *testing.T) {
	c, _, cookie, _ := newRestoreTest(t)
	restored(t, c, cookie, 1, 3)
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(readFile(t, filepath.Join(c.board.directory, "plan", boardRecordName))), &fields); err != nil {
		t.Fatal(err)
	}
	for _, known := range []string{"number", "owner", "title", "rev", "closed"} {
		delete(fields, known)
	}
	if len(fields) != 0 {
		t.Fatalf("board.json has fields an older broker refuses: %v", fields)
	}
}

func versionNumbers(view boardHistoryView) string {
	var numbers []int64
	for _, version := range view.Versions {
		numbers = append(numbers, version.Rev)
	}
	return fmt.Sprint(numbers)
}

// changeLogLine rewrites the line of page rev in plan's log; "" drops it.
func changeLogLine(t *testing.T, c *Channel, rev int64, replacement string) {
	t.Helper()
	path := filepath.Join(c.board.directory, "plan", boardLogName)
	var lines []string
	for _, line := range strings.SplitAfter(readFile(t, path), "\n") {
		if strings.Contains(line, fmt.Sprintf(`"rev":%d`, rev)) {
			line = replacement
		}
		lines = append(lines, line)
	}
	if err := os.WriteFile(path, []byte(strings.Join(lines, "")), 0o600); err != nil {
		t.Fatal(err)
	}
}

// A stored page no log line names (an older broker died before logging it, or
// its line is damaged) is still a version: listed by its number and its file's
// time, never overwritten. A file above the current version was never published.
func TestAStoredPageNoLineNamesIsStillListed(t *testing.T) {
	for name, test := range map[string]struct {
		rev  int64
		line string
	}{
		"board.json ahead of the log": {3, ""},
		"an unreadable line mid-log":  {2, "{\"seq\":2,\"at\":\n"},
	} {
		t.Run(name, func(t *testing.T) {
			c, host, cookie, plan := newRestoreTest(t)
			changeLogLine(t, c, test.rev, test.line)
			directory := filepath.Join(c.board.directory, "plan")
			if err := storeBoardRevision(directory, 4, []byte("never published")); err != nil {
				t.Fatal(err)
			}
			c = startBoardChannelWithLogin(t, host, cookie)
			view := boardHistoryOf(t, c, cookie)
			if view.Rev != 3 || versionNumbers(view) != "[3 2 1]" {
				t.Fatalf("history at %d: %s, want 3 2 1", view.Rev, versionNumbers(view))
			}
			info, err := os.Stat(boardRevisionPath(directory, test.rev))
			if err != nil {
				t.Fatal(err)
			}
			unnamed := view.Versions[3-test.rev]
			if !unnamed.At.Equal(info.ModTime()) {
				t.Fatalf("version %d at %v, want its file's time %v", test.rev, unnamed.At, info.ModTime())
			}
			unnamed.At = time.Time{}
			if unnamed != (boardVersion{Rev: test.rev}) {
				t.Fatalf("version %+v, want its number and time only", unnamed)
			}
			sendPage(t, c, plan.Number, "<title>V4</title>", 0)
			if view := boardHistoryOf(t, c, cookie); versionNumbers(view) != "[4 3 2 1]" {
				t.Fatalf("history after the next page %s", versionNumbers(view))
			}
			if page, _, err := c.board.revisionWithNumber("plan", itoa(test.rev)); err != nil || string(page) != "<title>V"+itoa(test.rev)+"</title>" {
				t.Fatalf("version %d now reads %q, %v", test.rev, page, err)
			}
		})
	}
}

// A page published over the return by an older broker that never logged it
// replaced the return: nothing is told or refused over it.
func TestAReturnUnderAnUnloggedPageIsOver(t *testing.T) {
	c, host, cookie, plan := newRestoreTest(t)
	restored(t, c, cookie, 1, 3)
	told, _ := commentText(t, c, host, cookie, "a")
	sendPage(t, c, plan.Number, "<title>Replaced</title>", told)
	changeLogLine(t, c, 5, "")
	c = startBoardChannelWithLogin(t, host, cookie)
	if _, line := commentText(t, c, host, cookie, "b"); strings.Contains(line, "put the page back") {
		t.Fatalf("line under version 5 tells of version 4: %q", line)
	}
	if err := trySendPage(t, c, plan.Number, "<title>Next</title>", 0); err != nil {
		t.Fatal(err)
	}
}

// With board.json behind the log and its newest page unreadable, the board
// starts at the page board.json names, and the next page still takes a number
// no published page has.
func TestTheNextPageNeverTakesAPublishedPagesNumber(t *testing.T) {
	c, cookie, plan := boardBehindItsLog(t)
	if err := trySendPage(t, c, plan.Number, "<title>V6</title>", 0); err != nil { // the return never came to be
		t.Fatal(err)
	}
	if page, _, err := c.board.revisionWithNumber("plan", "4"); err != nil || string(page) != "<title>V4</title>" {
		t.Fatalf("version 4 now reads %q, %v", page, err)
	}
	if view := boardHistoryOf(t, c, cookie); view.Rev != 6 || versionNumbers(view) != "[6 4 3 2 1]" {
		t.Fatalf("history at %d: %s", view.Rev, versionNumbers(view))
	}
}

// There the history lists version 4 above the current one: the owner can go to
// it, and a retry gets the same answer though the numbers jumped.
func TestGoingToAVersionAboveTheCurrentOne(t *testing.T) {
	c, cookie, _ := boardBehindItsLog(t)
	for range 2 {
		if rev := restored(t, c, cookie, 4, 3); rev != 6 {
			t.Fatalf("version 4 is back as %d, want 6", rev)
		}
	}
	if page, _, err := c.board.revisionWithNumber("plan", "6"); err != nil || string(page) != "<title>V4</title>" {
		t.Fatalf("version 6 reads %q, %v", page, err)
	}
}

// boardBehindItsLog starts a board at version 3 whose log names 4 and 5:
// board.json was never saved after them, and 5's file is gone.
func boardBehindItsLog(t *testing.T) (*Channel, *http.Cookie, channel.Board) {
	t.Helper()
	c, host, cookie, plan := newRestoreTest(t)
	directory := filepath.Join(c.board.directory, "plan")
	record := filepath.Join(directory, boardRecordName)
	before := readFile(t, record)
	sendPage(t, c, plan.Number, "<title>V4</title>", 0)
	restored(t, c, cookie, 1, 4)
	if err := os.WriteFile(record, []byte(before), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(boardRevisionPath(directory, 5)); err != nil {
		t.Fatal(err)
	}
	c = startBoardChannelWithLogin(t, host, cookie)
	if state := boardStateOf(t, c, cookie, "plan"); state.Rev != 3 {
		t.Fatalf("starts at %d, want 3", state.Rev)
	}
	return c, cookie, plan
}

// An older broker, back after board.json fell behind, gives a logged number to
// another page: the history has the number once, for the page now stored.
func TestAReusedNumberIsListedOnce(t *testing.T) {
	c, host, cookie, _ := newRestoreTest(t)
	directory := filepath.Join(c.board.directory, "plan")
	if err := storeBoardRevision(directory, 3, []byte("<title>Other</title>")); err != nil {
		t.Fatal(err)
	}
	if err := appendBoardLog(directory, boardLogEntry{Seq: 9, At: time.Now(), Dir: "out", ID: 9, Op: "page", Text: "Other", Rev: 3}); err != nil {
		t.Fatal(err)
	}
	c = startBoardChannelWithLogin(t, host, cookie)
	if view := boardHistoryOf(t, c, cookie); versionNumbers(view) != "[3 2 1]" || view.Versions[0].Caption != "Other" {
		t.Fatalf("history %+v, want 3 once, as the later page", view.Versions)
	}
}
