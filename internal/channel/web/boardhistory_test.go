package web

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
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
