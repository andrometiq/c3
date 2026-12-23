package web

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

// newBoardUploadTest is the real routes with the boards "plan" and "other", and
// plan's own upload link.
func newBoardUploadTest(t *testing.T) (*uploadTest, *fakeBoardHost) {
	t.Helper()
	c, host, cookie := newBoardTest(t)
	createBoard(t, c, "plan")
	createBoard(t, c, "other")
	u := serveUploads(t, c, host.fakeHost, cookie, false)
	u.link = u.openBoard("plan")
	return u, host
}

func (u *uploadTest) openBoard(name string) string {
	u.Helper()
	response, answer := u.send("POST", "/board/"+name+"/upload", nil)
	u.expect(response, answer, http.StatusOK, "")
	var opened struct{ Path string }
	if err := json.Unmarshal([]byte(answer), &opened); err != nil || !strings.HasPrefix(opened.Path, "/board/"+name+"/upload/") {
		u.Fatalf("opened %s", answer)
	}
	return opened.Path
}

// putFile registers and sends content under a selection of its own.
func (u *uploadTest) putFile(selection int, name string, content []byte) string {
	u.Helper()
	id := u.register(selection, want(name, content))[0].ID
	for offset := 0; offset < len(content); offset += uploadPieceLimit {
		end := min(offset+uploadPieceLimit, len(content))
		if response := u.piece(id, offset, content[offset:end]); response.Header.Get("Upload-Offset") != strconv.Itoa(end) {
			u.Fatalf("the piece at %d: %d", offset, response.StatusCode)
		}
	}
	return id
}

func (u *uploadTest) postUploaded(board, fileID, clientID string, changes map[string]string) (int, string) {
	u.Helper()
	headers := []string{"X-Upload-File", fileID, "Content-Type", "video/mp4"}
	for key, value := range fileHeaders(clientID, changes) {
		headers = append(headers, key, value)
	}
	response, answer := u.send("POST", "/board/"+board+"/file", nil, headers...)
	return response.StatusCode, strings.TrimSpace(answer)
}

func (u *uploadTest) wantUploaded(status int, answer, board, fileID, clientID string, changes map[string]string) {
	u.Helper()
	if gotStatus, got := u.postUploaded(board, fileID, clientID, changes); gotStatus != status || got != answer {
		u.Fatalf("act %s on %s: %d %s, want %d %s", clientID, board, gotStatus, got, status, answer)
	}
}

const (
	claimConflict = `{"error":"conflict"}`
	claimUnknown  = `{"error":"not_found"}`
)

// A link takes files for its own route only, at that route's own address: a
// board's link is no link of the chat's or a topic's page, nor of another board,
// and theirs is none of the board's.
func TestAnUploadLinkWorksOnlyWhereItBelongs(t *testing.T) {
	u, _ := newBoardUploadTest(t)
	content := testContent(1000)
	plan := u.link
	id := u.register(1, want("a.mp4", content))[0].ID
	topic, err := u.c.CreateUploadLink(channel.UploadRoute{Channel: "telegram", ChatID: -100})
	if err != nil {
		t.Fatal(err)
	}
	_, answer := u.send("POST", "/upload", nil)
	var chat struct{ Path string }
	if err := json.Unmarshal([]byte(answer), &chat); err != nil {
		t.Fatal(err)
	}
	last := func(path string) string { return path[strings.LastIndex(path, "/")+1:] }
	register, _ := json.Marshal(map[string]any{"selection": selectionID(9), "files": []uploadWanted{want("b.mp4", content)}})
	for where, link := range map[string]string{
		"the board's on the upload page": "/upload/" + last(plan),
		"the board's on another board":   "/board/other/upload/" + last(plan),
		"the board's on no board":        "/board/nowhere/upload/" + last(plan),
		"the chat's on the board":        "/board/plan/upload/" + last(chat.Path),
		"a topic's on the board":         "/board/plan/upload/" + last(topic.URL),
		"an unknown one on the board":    "/board/plan/upload/" + selectionID(5),
	} {
		for _, call := range []struct{ method, path, body string }{
			{"POST", "/files", string(register)}, {"HEAD", "/files/" + id, ""}, {"PATCH", "/files/" + id, "x"}, {"DELETE", "/files/" + id, ""},
			{"POST", "/done", fmt.Sprintf(`{"selection":%q,"files":[]}`, selectionID(1))}, {"GET", "", ""},
		} {
			if strings.HasPrefix(link, "/board/") && (call.path == "/done" || call.method == "GET") {
				continue // not a board's route
			}
			response, answer := u.send(call.method, link+call.path, strings.NewReader(call.body), "Upload-Offset", "0")
			if response.StatusCode != http.StatusGone {
				t.Errorf("%s: %s %s = %d %s, want 410", where, call.method, call.path, response.StatusCode, answer)
			}
		}
	}
	if offset := u.offsetOf(id); offset != 0 {
		t.Fatalf("a refused request wrote %d bytes", offset)
	}
	for _, call := range []string{"/done", ""} { // only an act hands a board's file over
		if response, answer := u.send("POST", plan+call, strings.NewReader("{}")); response.StatusCode != http.StatusNotFound && response.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("POST %s on a board = %d %s", call, response.StatusCode, answer)
		}
	}
}

func TestABoardsUploadRoutesNeedTheOwnerOnTheShell(t *testing.T) {
	u, host := newBoardUploadTest(t)
	content := testContent(1000)
	id := u.putFile(1, "a.mp4", content)
	owner := u.cookie
	for name, headers := range map[string][]string{
		"the page's sandboxed frame": {"Origin", "null"},
		"another site":               {"Origin", "https://elsewhere.example.test"},
		"no origin":                  {"Origin", ""},
		"signed out":                 {},
	} {
		wantStatus := http.StatusForbidden
		if u.cookie = owner; name == "signed out" {
			u.cookie, wantStatus = &http.Cookie{Name: sessionCookieName, Value: "someone-else"}, http.StatusUnauthorized
		}
		for _, call := range []struct{ method, path string }{
			{"POST", "/board/plan/upload"}, {"POST", u.link + "/files"}, {"PATCH", u.link + "/files/" + id}, {"DELETE", u.link + "/files/" + id}, {"POST", "/board/plan/file"},
		} {
			all := append([]string{"Upload-Offset", "0", "X-Upload-File", id, "X-Client-Id", "p", "X-Board-Part", "1", "X-File-Name", "a.mp4"}, headers...)
			if response, answer := u.send(call.method, call.path, nil, all...); response.StatusCode != wantStatus {
				t.Errorf("%s: %s %s = %d %s, want %d", name, call.method, call.path, response.StatusCode, answer, wantStatus)
			}
		}
	}
	if len(host.emittedSnapshot()) != 0 {
		t.Fatalf("the session got %+v", host.emittedSnapshot())
	}
	if u.cookie = owner; u.offsetOf(id) != len(content) {
		t.Fatal("a refused request changed the file")
	}
	response, answer := u.send("POST", "/board/nowhere/upload", nil)
	u.expect(response, answer, http.StatusNotFound, "not_found")
}

// The page's own way to the shell takes no file, uploaded or not.
func TestThePageCanNotNameAnUploadedFile(t *testing.T) {
	u, host := newBoardUploadTest(t)
	id := u.putFile(1, "a.mp4", testContent(1000))
	for _, body := range []string{
		`{"client_id":"j","op":"file","part":"1","text":"x"}`,
		fmt.Sprintf(`{"client_id":"j","op":"file","part":"1","upload":%q}`, id),
		fmt.Sprintf(`{"client_id":"j","op":"comment","part":"1","text":"x","file_id":%q}`, id),
	} {
		if response := postAct(u.c, u.cookie, "plan", body); response.Code != http.StatusBadRequest {
			t.Errorf("%s = %d, want 400", body, response.Code)
		}
	}
	comment := request("POST", "/board/plan/act", `{"client_id":"c","op":"comment","part":"1","text":"x"}`, u.cookie, true)
	comment.Header.Set("X-Upload-File", id)
	serve(u.c, comment)
	if emitted := host.emittedSnapshot(); len(emitted) != 1 || len(emitted[0].Attachments) != 0 {
		t.Fatalf("the session got %+v", emitted)
	}
}

// A file over the 20 MB of a file act goes up in pieces and reaches the session
// as that act does: its line, caption, reply, and an id download_attachment takes.
func TestABigFileReachesTheSessionAsAFileAct(t *testing.T) {
	u, host := newBoardUploadTest(t)
	response := postAct(u.c, u.cookie, "plan", `{"client_id":"c","op":"comment","part":"1","text":"look here"}`)
	comment := acceptedID(t, response)
	content := testContent(boardFileLimit + 1)
	id := u.putFile(1, "Site walk.mp4", content)
	changes := map[string]string{"X-File-Name": "Site%20walk.mp4", "X-Caption": "the%20north%20wall", "X-Reply-To": itoa(comment)}
	status, answer := u.postUploaded("plan", id, "big", changes)
	var accepted struct{ ID int64 }
	if json.Unmarshal([]byte(answer), &accepted); status != http.StatusAccepted || accepted.ID <= comment {
		t.Fatalf("%d %s", status, answer)
	}
	emitted := host.emittedSnapshot()
	line := fmt.Sprintf("[board plan · 1 · msg %d · reply to msg %d \"look here\"] File \"Site walk.mp4\":\nthe north wall", accepted.ID, comment)
	attachment := c3types.Attachment{Kind: "document", FileID: id, MIME: "video/mp4", Size: int64(len(content)), Name: "Site walk.mp4"}
	if len(emitted) != 2 || emitted[1].Text != line || len(emitted[1].Attachments) != 1 || emitted[1].Attachments[0] != attachment {
		t.Fatalf("the session got %+v, want %q with %+v", emitted[1:], line, attachment)
	}
	if !bytes.Equal(u.fetch(id), content) {
		t.Fatal("the bytes changed")
	}
	if log := readFile(t, filepath.Join(u.c.stateDirectory, "boards", "plan", "log.jsonl")); strings.Contains(log, id) || !strings.Contains(log, "Site walk.mp4") {
		t.Fatalf("the board's log: %s", log)
	}
	if _, err := os.Stat(filepath.Join(u.c.stateDirectory, "board-files")); err == nil {
		t.Fatal("a second copy was kept")
	}
	u.nothingToDeliver() // its act was its delivery
}

func TestAnUploadedPictureIsADocumentWithoutAPreview(t *testing.T) {
	u, host := newBoardUploadTest(t)
	id := u.putFile(1, "wall.png", []byte("\x89PNG\r\n\x1a\nnot really an image"))
	if status, answer := u.postUploaded("plan", id, "p", map[string]string{"Content-Type": "image/png"}); status != http.StatusAccepted {
		t.Fatalf("%d %s", status, answer)
	}
	if got := host.emittedSnapshot()[0].Attachments[0]; got.Kind != "document" || got.FileID != id {
		t.Fatalf("attached %+v", got)
	}
}

// An uploaded file is one act's: the same act again gets the first answer, any
// other is refused, and what isn't a complete file of this board is no file.
func TestAnUploadedFileIsOneActsOnly(t *testing.T) {
	u, host := newBoardUploadTest(t)
	content := testContent(1000)
	id := u.putFile(1, "a.mp4", content)
	half := u.register(2, want("half.mp4", testContent(2000)))[0].ID
	u.piece(half, 0, content)
	plan := u.link
	u.link = u.openBoard("other")
	others := u.putFile(3, "b.mp4", content)
	u.link = plan
	u.wantUploaded(http.StatusConflict, `{"error":"incomplete"}`, "plan", half, "act-0", nil)
	u.wantUploaded(http.StatusNotFound, claimUnknown, "plan", others, "act-0", nil)
	u.wantUploaded(http.StatusNotFound, claimUnknown, "other", id, "act-0", nil)
	u.wantUploaded(http.StatusNotFound, claimUnknown, "plan", uploadIDPrefix+selectionID(8), "act-0", nil)
	u.wantUploaded(http.StatusBadRequest, `{"error":"invalid"}`, "plan", "../state.json", "act-0", nil)
	if response, _ := u.send("POST", "/board/plan/file", strings.NewReader("bytes"), "X-Upload-File", id, "X-Client-Id", "act-0", "X-Board-Part", "1", "X-File-Name", "a.mp4"); response.StatusCode != http.StatusBadRequest {
		t.Fatalf("a body beside an uploaded file: %d", response.StatusCode)
	}

	_, first := u.postUploaded("plan", id, "act-1", nil)
	u.wantUploaded(http.StatusAccepted, first, "plan", id, "act-1", nil)
	u.wantUploaded(http.StatusConflict, claimConflict, "plan", id, "act-2", nil)
	u.wantUploaded(http.StatusConflict, claimConflict, "plan", id, "act-1", map[string]string{"X-Caption": "other%20words"})
	u.wantUploaded(http.StatusNotFound, claimUnknown, "other", id, "act-1", nil)
	response, answer := u.send("DELETE", u.link+"/files/"+id, nil)
	u.expect(response, answer, http.StatusConflict, "closed")
	if emitted := host.emittedSnapshot(); len(emitted) != 1 || !strings.Contains(first, itoa(emitted[0].MessageID)) {
		t.Fatalf("the session got %+v after %s", emitted, first)
	}

	u.reopen()
	u.c.boardClientMessages = map[clientMessageKey]*clientMessage{} // not kept over a restart
	u.wantUploaded(http.StatusAccepted, first, "plan", id, "act-1", nil)
	u.wantUploaded(http.StatusConflict, claimConflict, "plan", id, "act-2", nil)
	if len(host.emittedSnapshot()) != 1 {
		t.Fatal("told twice")
	}
}

// Its act takes a file out of what was never sent, which goes after a day.
func TestASentFileOutlivesTheUnfinishedOnes(t *testing.T) {
	u, _ := newBoardUploadTest(t)
	content := testContent(1000)
	id := u.putFile(1, "a.mp4", content)
	u.postUploaded("plan", id, "act-1", nil)
	u.pass(25 * time.Hour)
	u.nothingToDeliver()
	if !bytes.Equal(u.fetch(id), content) {
		t.Fatal("other bytes")
	}
}

func TestTwoActsRacingForOneUploadedFile(t *testing.T) {
	u, host := newBoardUploadTest(t)
	id := u.putFile(1, "a.mp4", testContent(1000))
	const acts = 8
	answers := make([]string, acts)
	var wait sync.WaitGroup
	for i := range acts {
		wait.Add(1)
		go func() {
			defer wait.Done()
			status, answer := u.postUploaded("plan", id, fmt.Sprintf("act-%d", i/2), nil) // each twice
			answers[i] = fmt.Sprintf("%d %s", status, answer)
		}()
	}
	wait.Wait()
	emitted := host.emittedSnapshot()
	if len(emitted) != 1 {
		t.Fatalf("the session was told %d times: %v", len(emitted), answers)
	}
	accepted := 0
	for i := 0; i < acts; i += 2 {
		switch {
		case answers[i] != answers[i+1]:
			t.Errorf("one act got %s and %s", answers[i], answers[i+1])
		case answers[i] == fmt.Sprintf(`202 {"id":%d}`, emitted[0].MessageID):
			accepted++
		case answers[i] != "409 "+claimConflict:
			t.Errorf("an act got %s", answers[i])
		}
	}
	if accepted != 1 {
		t.Errorf("%d acts accepted: %v", accepted, answers)
	}
}

// A broker that stops after the claim and before the session heard of the file:
// that act gets it still, no other does.
func TestARestartBetweenAClaimAndItsAct(t *testing.T) {
	u, host := newBoardUploadTest(t)
	id := u.putFile(1, "a.mp4", testContent(1000))
	statePath := filepath.Join(u.c.uploads.directory, uploadStateName)
	var atTheStop string
	host.onGate = func(*c3types.Inbound) { atTheStop = readFile(t, statePath) }
	host.emitResults = []bool{false}
	if status, answer := u.postUploaded("plan", id, "act-1", nil); status != http.StatusServiceUnavailable {
		t.Fatalf("%d %s, want the act lost", status, answer)
	}
	host.onGate = nil
	if err := os.WriteFile(statePath, []byte(atTheStop), 0o600); err != nil {
		t.Fatal(err)
	}
	u.reopen()
	u.c.boardClientMessages = map[clientMessageKey]*clientMessage{}
	lost := len(host.emittedSnapshot())
	u.wantUploaded(http.StatusConflict, claimConflict, "plan", id, "act-2", nil)
	if status, answer := u.postUploaded("plan", id, "act-1", nil); status != http.StatusAccepted {
		t.Fatalf("the same act after the restart: %d %s", status, answer)
	}
	if emitted := host.emittedSnapshot()[lost:]; len(emitted) != 1 || emitted[0].Attachments[0].FileID != id {
		t.Fatalf("the session got %+v", emitted)
	}
}

// An act C3 refuses gives its file back: the same file again needs no byte, and
// another act may have it.
func TestARefusedActGivesItsFileBack(t *testing.T) {
	u, host := newBoardUploadTest(t)
	content := testContent(1000)
	id := u.putFile(1, "a.mp4", content)
	host.emitResults = []bool{false}
	if status, answer := u.postUploaded("plan", id, "act-1", nil); status != http.StatusServiceUnavailable {
		t.Fatalf("with a full queue: %d %s", status, answer)
	}
	u.wantUploaded(http.StatusBadRequest, `{"error":"invalid"}`, "plan", id, "act-1", map[string]string{"X-Reply-To": "999"}) // answers no message
	if ticket := u.register(2, want("a.mp4", content))[0]; ticket.ID != id || ticket.Offset != int64(len(content)) {
		t.Fatalf("the same file again: %+v, want %s complete", ticket, id)
	}
	u.nothingToDeliver()
	if status, answer := u.postUploaded("plan", id, "act-2", nil); status != http.StatusAccepted {
		t.Fatalf("another act: %d %s", status, answer)
	}
}

// A second act that comes while C3 decides on the first waits for the outcome:
// it is not refused for a file that is free a moment later.
func TestAnActWaitsForTheOneBeforeItOnItsFile(t *testing.T) {
	u, host := newBoardUploadTest(t)
	id := u.putFile(1, "a.mp4", testContent(1000))
	second := make(chan string, 1)
	var once sync.Once
	host.onGate = func(*c3types.Inbound) {
		once.Do(func() {
			go func() {
				status, answer := u.postUploaded("plan", id, "act-2", nil)
				second <- fmt.Sprintf("%d %s", status, answer)
			}()
			time.Sleep(200 * time.Millisecond) // long enough for an act that doesn't wait to be answered
		})
	}
	host.emitResults = []bool{false}
	u.wantUploaded(http.StatusServiceUnavailable, `{"error":"offline"}`, "plan", id, "act-1", nil)
	if answer := <-second; !strings.HasPrefix(answer, "202 ") {
		t.Fatalf("the second act: %s", answer)
	}
}

// The server answers before the boards are loaded and after they stopped: an
// upload must hear "try again" then, not that its link is over.
func TestABoardsUploadCarriesOnOverARestart(t *testing.T) {
	u, host := newBoardUploadTest(t)
	content := testContent(1000)
	id := u.register(1, want("a.mp4", content))[0].ID
	u.piece(id, 0, content[:500])
	if err := u.c.board.Stop(); err != nil {
		t.Fatal(err)
	}
	response, _ := u.send("HEAD", u.link+"/files/"+id, nil)
	u.expect(response, "", http.StatusServiceUnavailable, "offline")
	response = u.piece(id, 500, content[500:])
	u.expect(response, "", http.StatusServiceUnavailable, "offline")
	if err := u.c.board.Start(t.Context(), host); err != nil {
		t.Fatal(err)
	}
	if offset := u.offsetOf(id); offset != 500 {
		t.Fatalf("C3 has %d bytes, want 500", offset)
	}
}

// Read-only from one moment to the next: no more bytes, no act, but what is
// there can still be taken away.
func TestAClosedBoardTakesNoBytes(t *testing.T) {
	u, host := newBoardUploadTest(t)
	content := testContent(1000)
	id := u.register(1, want("a.mp4", content))[0].ID
	u.piece(id, 0, content[:500])
	whole := u.putFile(2, "b.mp4", content)
	if response := serve(u.c, request("POST", "/board/plan/close", "", u.cookie, true)); response.Code >= 300 {
		t.Fatalf("close: %d %s", response.Code, response.Body)
	}
	response, answer := u.send("PATCH", u.link+"/files/"+id, bytes.NewReader(content[500:]), "Upload-Offset", "500")
	u.expect(response, answer, http.StatusConflict, "closed")
	if response.Header.Get("Upload-Offset") != "" {
		t.Fatal("answered with an offset, which the page takes for an ordinary mismatch")
	}
	u.refuseRegister(http.StatusConflict, "closed", want("c.mp4", content))
	response, answer = u.send("POST", "/board/plan/upload", nil)
	u.expect(response, answer, http.StatusConflict, "closed")
	u.wantUploaded(http.StatusConflict, `{"error":"closed"}`, "plan", whole, "act-1", nil)
	response, answer = u.send("DELETE", u.link+"/files/"+id, nil)
	u.expect(response, answer, http.StatusNoContent, "")
	if len(host.emittedSnapshot()) != 0 {
		t.Fatal("the session got a file on a closed board")
	}
}

// Nobody sent it with an act, so no session hears of it; it goes after a day.
func TestABoardsFileWithoutAnActIsNeverDelivered(t *testing.T) {
	u, _ := newBoardUploadTest(t)
	content := testContent(1000)
	id := u.putFile(1, "a.mp4", content)
	for range 23 {
		u.pass(time.Hour)
		u.nothingToDeliver()
	}
	if ticket := u.register(1, want("a.mp4", content))[0]; ticket.ID != id || ticket.Offset != int64(len(content)) {
		t.Fatalf("after 23 h: %+v", ticket)
	}
	u.pass(24 * time.Hour)
	u.nothingToDeliver()
	if _, err := os.Stat(u.c.uploads.filePath(id)); !os.IsNotExist(err) {
		t.Fatal("it stayed after a day")
	}
}

// One that no session opened is told of on its board like any other.
func TestABoardsUnopenedFileIsReportedAfterTwoWeeks(t *testing.T) {
	u, _ := newBoardUploadTest(t)
	id := u.putFile(1, "a.mp4", testContent(1000))
	u.postUploaded("plan", id, "act-1", nil)
	u.pass(14 * 24 * time.Hour)
	_, unfetched := u.c.SweepUploads()
	if len(unfetched) != 1 || unfetched[0].Route.Channel != channel.BoardChannelName || len(unfetched[0].Files) != 1 || unfetched[0].Files[0].Name != "a.mp4" {
		t.Fatalf("unopened: %+v", unfetched)
	}
}

// What C3 says about it answers the file's line, so it shows in that part's
// thread. Once the line has left the log it shows in the general chat.
func TestTheNoticeOfAnUnopenedFileShowsInAThread(t *testing.T) {
	u, host := newBoardUploadTest(t)
	id := u.putFile(1, "a.mp4", testContent(1000))
	u.postUploaded("plan", id, "act-1", nil)
	line := host.emittedSnapshot()[0]
	say := func(replyTo int64) string {
		t.Helper()
		sent, err := u.c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: line.ChatID, ReplyTo: &replyTo, Text: "🗑 1 file never opened"})
		if err != nil {
			t.Fatal(err)
		}
		var part string
		if err := u.c.board.withBoard(line.ChatID, func(board *boardState) error {
			entry, _ := board.entry(sent)
			part = entry.Part
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return part
	}
	if part := say(line.MessageID); part != "1" {
		t.Fatalf("it shows on part %q, want 1", part)
	}
	for range channel.BoardLogHistoryEntries {
		if _, err := u.c.board.SendReply(c3types.ReplyArgs{Channel: channel.BoardChannelName, ChatID: line.ChatID, Text: "Filler."}); err != nil {
			t.Fatal(err)
		}
	}
	for _, gone := range []int64{line.MessageID, 0} { // 0: C3 stopped before its act was in
		if part := say(gone); part != "general" {
			t.Fatalf("answering line %d, which is gone, it shows on part %q, want general", gone, part)
		}
	}
}

func TestABoardWithUploadsOffSaysSoForGood(t *testing.T) {
	u, _ := newBoardUploadTest(t)
	store := u.c.uploads
	u.c.uploads = nil
	defer func() { u.c.uploads = store }()
	response, answer := u.send("POST", "/board/plan/upload", nil)
	u.expect(response, answer, http.StatusNotImplemented, "uploads_off") // 503 would be tried for ever
	if status, answer := u.postUploaded("plan", uploadIDPrefix+selectionID(1), "a", nil); status != http.StatusNotImplemented {
		t.Fatalf("the act: %d %s", status, answer)
	}
}

func TestUploadedFileAcceptsChunkedEmptyBodyAndRefusesNonEmpty(t *testing.T) {
	u, _ := newBoardUploadTest(t)
	id := u.putFile(1, "a.mp4", testContent(1000))

	postWith := func(clientID string, body io.Reader) (int, string) {
		t.Helper()
		headers := []string{"X-Upload-File", id, "Content-Type", "video/mp4"}
		for key, value := range fileHeaders(clientID, nil) {
			headers = append(headers, key, value)
		}
		response, answer := u.send("POST", "/board/plan/file", body, headers...)
		return response.StatusCode, strings.TrimSpace(answer)
	}

	// Non-empty chunked body (ContentLength == -1) must still be refused.
	if status, answer := postWith("act-nonempty", struct{ io.Reader }{strings.NewReader("x")}); status != http.StatusBadRequest || answer != `{"error":"invalid"}` {
		t.Fatalf("non-empty chunked body: %d %s, want 400 invalid", status, answer)
	}
	// Empty chunked body (ContentLength == -1, 0 bytes) must be accepted.
	if status, answer := postWith("act-chunked-empty", struct{ io.Reader }{strings.NewReader("")}); status != http.StatusAccepted {
		t.Fatalf("empty chunked body: %d %s, want 202", status, answer)
	}
}
