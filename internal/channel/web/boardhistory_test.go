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
	if page, err := c.board.revision("plan", "1"); err != nil || string(page) != "<p>1</p>" {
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
	return fmt.Sprintf("The owner put the page back to version %d (now version %d). Your file is out of date: copy %s over it before you change anything.",
		backTo, rev, boardRevisionPath(filepath.Join(c.board.directory, "plan"), rev))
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
	if page, err := c.board.revision("plan", ""); err != nil || string(page) != "<title>V1</title>" {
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
	for _, bad := range []string{`{"rev":0,"from":3}`, `{"rev":3,"from":3}`, `{"rev":4,"from":3}`, `{"rev":1}`, `{"rev":1,"from":3,"by":"me"}`, `nonsense`} {
		expectBoardError(t, serve(c, request(http.MethodPost, path, bad, cookie, true)), http.StatusBadRequest, "invalid")
	}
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
	for range channel.BoardActsPerMinute {
		from = restored(t, c, cookie, 1, from)
	}
	limited := postRestore(c, cookie, 1, from)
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

// The owner's first line after going back tells the session, once, on a line
// the owner's and the page's text can't fake.
func TestTheOwnersNextLineTellsOfTheReturn(t *testing.T) {
	c, host, cookie, _ := newRestoreTest(t)
	if _, line := commentText(t, c, host, cookie, "before"); strings.Contains(line, "put the page back") {
		t.Fatalf("line before any return %q", line)
	}
	restored(t, c, cookie, 1, 3)
	// A selection is only logged, so it tells the session nothing yet.
	pencil := acceptedID(t, postAct(c, cookie, "plan", pencilBody("pen", "2", freeformSelection)))
	id := acceptedID(t, postAct(c, cookie, "plan", `{"client_id":"cmd","op":"comment","part":"2","text":"make it blue","ref":`+itoa(pencil)+`}`))
	emitted := host.emittedSnapshot()
	lines := strings.Split(emitted[len(emitted)-1].Text, "\n")
	if want := "[board plan] " + putBackText(c, 1, 4); len(lines) != 3 || lines[2] != want {
		t.Fatalf("line %d after the return:\n%q\nwant its last line %q", id, lines, want)
	}
	if !couldForgeBoardLine(lines[2]) {
		t.Fatal("the owner's or the page's text could carry this line")
	}
	if _, line := commentText(t, c, host, cookie, "second"); strings.Contains(line, "put the page back") {
		t.Fatalf("the session is told twice: %q", line)
	}
	if _, line := commentText(t, startBoardChannelWithLogin(t, host, cookie), host, cookie, "third"); strings.Contains(line, "put the page back") {
		t.Fatalf("the session is told again after a restart: %q", line)
	}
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
// with what to do; the next is taken, whatever it answers.
func TestAPageUnawareOfTheReturnIsRefusedOnce(t *testing.T) {
	c, host, cookie, plan := newRestoreTest(t)
	asked, _ := commentText(t, c, host, cookie, "a")
	restored(t, c, cookie, 1, 3)
	err := trySendPage(t, c, plan.Number, "<title>Stale</title>", asked)
	if err == nil || !strings.Contains(err.Error(), putBackText(c, 1, 4)) || !strings.Contains(err.Error(), "C3 takes the next page you send") {
		t.Fatalf("a page over the return: %v, want it refused with what to do", err)
	}
	if state := boardStateOf(t, c, cookie, "plan"); state.Rev != 4 || state.Title != "V1" {
		t.Fatalf("the refused page changed the board: %d %q", state.Rev, state.Title)
	}
	// The session knows now: a note would have it drop what it is changing.
	if _, line := commentText(t, c, host, cookie, "b"); strings.Contains(line, "put the page back") {
		t.Fatalf("told again after the refusal: %q", line)
	}
	if err := trySendPage(t, c, plan.Number, "<title>Mine</title>", asked); err != nil {
		t.Fatalf("the page after the refusal: %v", err)
	}
	if err := trySendPage(t, c, plan.Number, "<title>Next</title>", 0); err != nil {
		t.Fatalf("a page once the return is replaced: %v", err)
	}
	// Another return is another refusal.
	restored(t, c, cookie, 1, 6)
	if err := trySendPage(t, c, plan.Number, "<title>Stale</title>", 0); err == nil {
		t.Fatal("a page over a second return was taken")
	}
}

// A page answering a line sent after the return is taken at once: that line, or
// one before it, told the session. Text answers are never refused.
func TestAPageAnsweringALineAfterTheReturnIsTaken(t *testing.T) {
	c, host, cookie, plan := newRestoreTest(t)
	restored(t, c, cookie, 1, 3)
	sendBoardText(t, c, plan.Number, 1, "on it")
	commentText(t, c, host, cookie, "a")
	later, _ := commentText(t, c, host, cookie, "b")
	if err := trySendPage(t, c, plan.Number, "<title>New</title>", later); err != nil {
		t.Fatalf("a page answering line %d: %v", later, err)
	}
	if state := boardStateOf(t, c, cookie, "plan"); state.Rev != 5 || state.Title != "New" {
		t.Fatalf("page %d %q", state.Rev, state.Title)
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
