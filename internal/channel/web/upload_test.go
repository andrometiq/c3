package web

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/mappings"
)

// uploadTest is the real routes on a real listener, a signed-in client, and one
// upload link of a topic.
type uploadTest struct {
	*testing.T
	c      *Channel
	host   *fakeHost
	server *httptest.Server
	cookie *http.Cookie
	link   string
	offset atomic.Int64 // added to the clock
	free   atomic.Int64
}

func newUploadTest(t *testing.T, isHTTP2 bool) *uploadTest {
	t.Helper()
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	c, host, cookie := newHandlerChannel()
	c.stateDirectory = t.TempDir()
	u := serveUploads(t, c, host, cookie, isHTTP2)
	topic := int64(7)
	link, err := c.CreateUploadLink(channel.UploadRoute{Channel: "telegram", ChatID: -100, TopicID: &topic})
	if err != nil {
		t.Fatal(err)
	}
	u.link = strings.TrimPrefix(link.URL, c.baseURL)
	return u
}

func serveUploads(t *testing.T, c *Channel, host *fakeHost, cookie *http.Cookie, isHTTP2 bool) *uploadTest {
	t.Helper()
	u := &uploadTest{T: t, c: c, host: host, cookie: cookie}
	u.free.Store(1 << 40)
	start := time.Now()
	c.now = func() time.Time { return start.Add(time.Duration(u.offset.Load())) }
	u.reopen()
	u.server = httptest.NewUnstartedServer(c.routes())
	if isHTTP2 {
		u.server.EnableHTTP2 = true
		u.server.StartTLS()
	} else {
		u.server.Start()
	}
	c.allowedOrigin[u.server.URL] = true
	t.Cleanup(func() {
		c.uploads.stop()
		u.server.Close()
		eventually(t, "a sign-in was still being saved", func() bool { // into a directory that goes now
			c.authMu.Lock()
			defer c.authMu.Unlock()
			return !c.touchSaveInFlight
		})
	})
	return u
}

// reopen is a broker restart, as the upload store sees it.
func (u *uploadTest) reopen() {
	u.Helper()
	if u.c.uploads != nil {
		u.c.uploads.stop()
	}
	if u.c.uploads = u.c.openUploads(u.host); u.c.uploads == nil {
		u.Fatal(u.host.logText())
	}
	u.c.uploads.diskFree = func(string) (int64, error) { return u.free.Load(), nil }
}

func (u *uploadTest) pass(d time.Duration) { u.offset.Add(int64(d)) }

func (u *uploadTest) send(method, path string, body io.Reader, headers ...string) (*http.Response, string) {
	u.Helper()
	r, err := http.NewRequest(method, u.server.URL+path, body)
	if err != nil {
		u.Fatal(err)
	}
	r.AddCookie(u.cookie)
	r.Header.Set("Origin", u.server.URL)
	for i := 0; i < len(headers); i += 2 {
		if r.Header.Set(headers[i], headers[i+1]); headers[i+1] == "" {
			r.Header.Del(headers[i])
		}
	}
	response, err := u.server.Client().Do(r)
	if err != nil {
		u.Fatalf("%s %s: %v", method, path, err)
	}
	defer response.Body.Close()
	answer, _ := io.ReadAll(response.Body)
	return response, string(answer)
}

func (u *uploadTest) expect(response *http.Response, answer string, status int, code string) {
	u.Helper()
	if response.StatusCode != status || code != "" && response.Header.Get("Upload-Error") != code {
		u.Fatalf("got %d %q %s, want %d %q", response.StatusCode, response.Header.Get("Upload-Error"), answer, status, code)
	}
}

func selectionID(n int) string { return fmt.Sprintf("%032x", n) }

func want(path string, content []byte) uploadWanted {
	sum := sha256.Sum256(content)
	return uploadWanted{Path: path, Size: int64(len(content)), Fingerprint: hex.EncodeToString(sum[:])}
}

func (u *uploadTest) register(selection int, wanted ...uploadWanted) []uploadTicket {
	u.Helper()
	body, _ := json.Marshal(map[string]any{"selection": selectionID(selection), "files": wanted})
	response, answer := u.send("POST", u.link+"/files", bytes.NewReader(body))
	u.expect(response, answer, http.StatusOK, "")
	var tickets struct{ Files []uploadTicket }
	if err := json.Unmarshal([]byte(answer), &tickets); err != nil || len(tickets.Files) != len(wanted) {
		u.Fatalf("register answered %s", answer)
	}
	return tickets.Files
}

func (u *uploadTest) refuseRegister(status int, code string, wanted ...uploadWanted) {
	u.Helper()
	body, _ := json.Marshal(map[string]any{"selection": selectionID(999), "files": wanted})
	response, answer := u.send("POST", u.link+"/files", bytes.NewReader(body))
	u.expect(response, answer, status, code)
}

func (u *uploadTest) piece(id string, offset int, piece []byte) *http.Response {
	u.Helper()
	response, _ := u.send("PATCH", u.link+"/files/"+id, bytes.NewReader(piece), "Upload-Offset", strconv.Itoa(offset))
	return response
}

func (u *uploadTest) upload(id string, content []byte) {
	u.Helper()
	if response := u.piece(id, 0, content); response.StatusCode != http.StatusNoContent {
		u.Fatalf("piece: %d %s", response.StatusCode, response.Header.Get("Upload-Error"))
	}
}

func (u *uploadTest) offsetOf(id string) int {
	u.Helper()
	response, _ := u.send("HEAD", u.link+"/files/"+id, nil)
	if response.StatusCode != http.StatusNoContent {
		u.Fatalf("HEAD: %d %s", response.StatusCode, response.Header.Get("Upload-Error"))
	}
	offset, err := strconv.Atoi(response.Header.Get("Upload-Offset"))
	if err != nil {
		u.Fatal(err)
	}
	return offset
}

func (u *uploadTest) done(selection int, ids ...string) (received, missing int) {
	u.Helper()
	body, _ := json.Marshal(map[string]any{"selection": selectionID(selection), "files": ids})
	response, answer := u.send("POST", u.link+"/done", bytes.NewReader(body))
	u.expect(response, answer, http.StatusOK, "")
	var outcome struct{ Received, Missing int }
	if err := json.Unmarshal([]byte(answer), &outcome); err != nil {
		u.Fatal(err)
	}
	return outcome.Received, outcome.Missing
}

// deliver plays the broker for the one selection that waits.
func (u *uploadTest) deliver() channel.UploadDelivery {
	u.Helper()
	deliveries, _ := u.c.SweepUploads()
	if len(deliveries) != 1 {
		u.Fatalf("%d selections to deliver, want 1", len(deliveries))
	}
	if _, err := u.c.AnnounceUpload(deliveries[0].ID, 55, "announced"); err != nil {
		u.Fatal(err)
	}
	if err := u.c.FinishUpload(deliveries[0].ID); err != nil {
		u.Fatal(err)
	}
	return deliveries[0]
}

func (u *uploadTest) nothingToDeliver() {
	u.Helper()
	if deliveries, _ := u.c.SweepUploads(); len(deliveries) != 0 {
		u.Fatalf("something to deliver: %+v", deliveries)
	}
}

func (u *uploadTest) fetch(id string) []byte {
	u.Helper()
	path, err := u.c.FetchUpload(id)
	if err != nil {
		u.Fatal(err)
	}
	content, err := os.ReadFile(path)
	if err != nil {
		u.Fatal(err)
	}
	return content
}

func testContent(size int) []byte {
	content := make([]byte, size)
	for i := range content {
		content[i] = byte(i * 31 >> 3)
	}
	return content
}

func eventually(t *testing.T, what string, isTrue func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !isTrue(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal(what)
		}
	}
}

// startSilentPiece opens a PATCH that sends the start of a piece and then
// nothing, as a phone does that left the network.
func (u *uploadTest) startSilentPiece(id string, offset int, start []byte) (end func()) {
	u.Helper()
	body, feed := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	r, _ := http.NewRequestWithContext(ctx, "PATCH", u.server.URL+u.link+"/files/"+id, body)
	r.AddCookie(u.cookie)
	r.Header.Set("Origin", u.server.URL)
	r.Header.Set("Upload-Offset", strconv.Itoa(offset))
	go func() {
		if response, err := u.server.Client().Do(r); err == nil {
			response.Body.Close()
		}
	}()
	if _, err := feed.Write(start); err != nil {
		u.Fatal(err)
	}
	eventually(u.T, "the silent piece never reached the disk", func() bool {
		info, err := os.Stat(u.c.uploads.filePath(id))
		return err == nil && info.Size() == int64(offset+len(start))
	})
	return func() { cancel(); feed.Close() }
}

func TestUploadInPiecesReachesTheSessionIntact(t *testing.T) {
	u := newUploadTest(t, false)
	content := testContent(3 << 20)
	id := u.register(1, want("Meeting.M4A", content))[0].ID
	for offset := 0; offset < len(content); offset += 1 << 20 {
		if response := u.piece(id, offset, content[offset:offset+1<<20]); response.Header.Get("Upload-Offset") != strconv.Itoa(offset+1<<20) {
			t.Fatalf("after the piece at %d: %d %q", offset, response.StatusCode, response.Header.Get("Upload-Offset"))
		}
	}
	u.nothingToDeliver()
	for range 2 { // a lost answer is asked for again
		if received, missing := u.done(1, id); received != 1 || missing != 0 {
			t.Fatalf("done: %d received, %d missing", received, missing)
		}
	}
	delivery := u.deliver()
	if delivery.Route.Channel != "telegram" || delivery.Route.ChatID != -100 || *delivery.Route.TopicID != 7 || delivery.Sender.UserID != 42 {
		t.Fatalf("delivered to %+v from %+v", delivery.Route, delivery.Sender)
	}
	if len(delivery.Files) != 1 || delivery.Files[0] != (channel.UploadedFile{ID: id, Name: "Meeting.M4A", Size: 3 << 20}) {
		t.Fatalf("delivered %+v", delivery.Files)
	}
	u.done(1, id)
	u.nothingToDeliver()

	if got := u.fetch(id); !bytes.Equal(got, content) {
		t.Fatal("the fetched file differs")
	}
	path, _ := u.c.FetchUpload(id)
	if filepath.Base(path) != strings.TrimPrefix(id, "up-")+".m4a" {
		t.Fatalf("fetched as %s", path)
	}
	if _, err := os.Stat(u.c.uploads.filePath(id)); !os.IsNotExist(err) {
		t.Fatal("a second copy stayed behind")
	}
	if runtime.GOOS != "windows" {
		if info, _ := os.Stat(path); info.Mode().Perm() != 0o600 {
			t.Fatalf("fetched file mode %v", info.Mode())
		}
	}
}

func TestUploadKeepsWhatCameOfACutPiece(t *testing.T) {
	u := newUploadTest(t, false)
	content := testContent(1 << 20)
	id := u.register(1, want("a.bin", content))[0].ID
	drop := u.startSilentPiece(id, 0, content[:300_000])
	drop()
	eventually(t, "the cut piece was not counted", func() bool { return u.offsetOf(id) == 300_000 })
	if response := u.piece(id, 300_000, content[300_000:]); response.StatusCode != http.StatusNoContent {
		t.Fatalf("resume: %d", response.StatusCode)
	}
	u.done(1, id)
	u.deliver()
	if !bytes.Equal(u.fetch(id), content) {
		t.Fatal("the resumed file differs")
	}
}

// After a network change the old connection stays open and silent. The new one
// must not wait for it, nor lose what it brought.
func TestUploadNewRequestTakesOverASilentOne(t *testing.T) {
	for _, isHTTP2 := range []bool{false, true} {
		t.Run(fmt.Sprintf("http2=%t", isHTTP2), func(t *testing.T) {
			u := newUploadTest(t, isHTTP2)
			content := testContent(1 << 20)
			id := u.register(1, want("a.bin", content))[0].ID
			defer u.startSilentPiece(id, 0, content[:200_000])()
			start := time.Now()
			if offset := u.offsetOf(id); offset != 200_000 {
				t.Fatalf("offset %d after the takeover", offset)
			}
			defer u.startSilentPiece(id, 200_000, content[200_000:500_000])()
			// A piece takes over too; its offset is stale by then, and it is told.
			response := u.piece(id, 200_000, content[200_000:])
			u.expect(response, "", http.StatusConflict, "offset")
			if response.Header.Get("Upload-Offset") != "500000" {
				t.Fatalf("told offset %s", response.Header.Get("Upload-Offset"))
			}
			if took := time.Since(start); took > 5*time.Second {
				t.Fatalf("the takeover took %s", took)
			}
			u.uploadRest(id, 500_000, content)
			u.done(1, id)
			u.deliver()
			if !bytes.Equal(u.fetch(id), content) {
				t.Fatal("the file differs")
			}
		})
	}
}

func (u *uploadTest) uploadRest(id string, offset int, content []byte) {
	u.Helper()
	if response := u.piece(id, offset, content[offset:]); response.StatusCode != http.StatusNoContent {
		u.Fatalf("rest from %d: %d", offset, response.StatusCode)
	}
}

func TestUploadRepeatedAndWrongPiecesChangeNothing(t *testing.T) {
	u := newUploadTest(t, false)
	content := testContent(1000)
	id := u.register(1, want("a.bin", content))[0].ID
	u.piece(id, 0, content[:600])
	for _, offset := range []int{0, 599, 601, -1, 5000} {
		response := u.piece(id, offset, content[:100])
		if u.expect(response, "", http.StatusConflict, "offset"); response.Header.Get("Upload-Offset") != "600" {
			t.Fatalf("offset %d answered %s", offset, response.Header.Get("Upload-Offset"))
		}
	}
	response, _ := u.send("PATCH", u.link+"/files/"+id, strings.NewReader("x"))
	u.expect(response, "", http.StatusBadRequest, "invalid")
	// More than the file holds: only what belongs to it is taken.
	u.expect(u.piece(id, 600, append(bytes.Clone(content[600:]), "extra"...)), "", http.StatusRequestEntityTooLarge, "")
	u.done(1, id)
	u.deliver()
	if !bytes.Equal(u.fetch(id), content) {
		t.Fatal("the file differs")
	}
}

func TestUploadPieceIsBounded(t *testing.T) {
	u := newUploadTest(t, false)
	content := testContent(uploadPieceLimit + 10)
	id := u.register(1, want("a.bin", content))[0].ID
	u.expect(u.piece(id, 0, content), "", http.StatusRequestEntityTooLarge, "too_big")
	if offset := u.offsetOf(id); offset != uploadPieceLimit {
		t.Fatalf("kept %d", offset)
	}
}

func TestUploadResumesAfterAReloadAndABrokerRestart(t *testing.T) {
	u := newUploadTest(t, false)
	first, second := testContent(1000), testContent(2000)
	tickets := u.register(1, want("a.bin", first), want("b.bin", second))
	u.upload(tickets[0].ID, first)
	u.piece(tickets[1].ID, 0, second[:1500])
	u.reopen()

	// The page was reloaded and the same files picked: a new selection. The same
	// name with other content is another file.
	changed := want("b.bin", testContent(1999))
	again := u.register(2, want("a.bin", first), want("b.bin", second), changed)
	if again[0] != (uploadTicket{ID: tickets[0].ID, Offset: 1000}) || again[1] != (uploadTicket{ID: tickets[1].ID, Offset: 1500}) {
		t.Fatalf("resumed as %+v, was %+v", again, tickets)
	}
	if again[2].Offset != 0 || again[2].ID == tickets[1].ID {
		t.Fatalf("a changed file resumed another: %+v", again[2])
	}
	u.uploadRest(again[1].ID, 1500, second)
	if received, missing := u.done(2, again[0].ID, again[1].ID); received != 2 || missing != 1 {
		t.Fatalf("%d received, %d missing", received, missing)
	}
	u.deliver()
	u.nothingToDeliver() // the first selection went with its files
	if !bytes.Equal(u.fetch(again[1].ID), second) {
		t.Fatal("the resumed file differs")
	}
	// Once delivered, the same file sent again is a new one.
	if fresh := u.register(3, want("a.bin", first))[0]; fresh.Offset != 0 || fresh.ID == tickets[0].ID {
		t.Fatalf("a delivered file was taken for an unfinished one: %+v", fresh)
	}
}

func TestUploadRepeatedRegisterAnswersTheSame(t *testing.T) {
	u := newUploadTest(t, false)
	same := want("a.bin", testContent(10))
	first := u.register(1, same, same) // one file picked twice is two files
	if first[0].ID == first[1].ID {
		t.Fatal("two files got one id")
	}
	second := u.register(1, same, same)
	if ids := first[0].ID + first[1].ID; ids != second[0].ID+second[1].ID && ids != second[1].ID+second[0].ID {
		t.Fatalf("answered %+v then %+v", first, second)
	}
	u.done(1)
	u.upload(first[0].ID, testContent(10))
	if _, answer := u.send("POST", u.link+"/done", strings.NewReader(fmt.Sprintf(`{"selection":%q,"files":[%q]}`, selectionID(1), first[1].ID))); !strings.Contains(answer, "incomplete") {
		t.Fatalf("done with an unfinished file answered %s", answer)
	}
}

// On plain HTTP the page has no hash of a file's bytes, so the same file picked again after a reload looks new.
func TestUploadFileStartedOverIsNotMissing(t *testing.T) {
	u := newUploadTest(t, false)
	content := testContent(2000)
	cutOff := u.register(1, want("a.bin", content), want("b.bin", content))
	u.piece(cutOff[0].ID, 0, content[:1200])
	again := want("a.bin", content)
	again.Fingerprint = want("", []byte("another")).Fingerprint
	ticket := u.register(1, again)[0]
	if ticket.ID == cutOff[0].ID || ticket.Offset != 0 {
		t.Fatalf("picked again: %+v", ticket)
	}
	if _, err := os.Stat(u.c.uploads.filePath(cutOff[0].ID)); !os.IsNotExist(err) {
		t.Fatalf("the cut-off bytes are still there: %v", err)
	}
	u.upload(ticket.ID, content)
	if received, missing := u.done(1, ticket.ID); received != 1 || missing != 1 { // b.bin
		t.Fatalf("%d received, %d missing, want 1 and 1", received, missing)
	}
}

// The page is gone, but C3 may still be reading its last piece when the file is picked again.
func TestUploadFileStartedOverWhileAPieceIsOpenIsNotMissing(t *testing.T) {
	u := newUploadTest(t, false)
	content := testContent(2000)
	cutOff := u.register(1, want("a.bin", content), want("b.bin", content))
	defer u.startSilentPiece(cutOff[0].ID, 0, content[:1200])()
	again := want("a.bin", content)
	again.Fingerprint = want("", []byte("another")).Fingerprint
	ticket := u.register(1, again)[0]
	u.upload(ticket.ID, content)
	if received, missing := u.done(1, ticket.ID); received != 1 || missing != 1 { // b.bin
		t.Fatalf("%d received, %d missing, want 1 and 1", received, missing)
	}
}

func TestUploadIdleSelectionDeliversWhatCameAndStaysResumable(t *testing.T) {
	u := newUploadTest(t, false)
	first, second := testContent(1000), testContent(2000)
	tickets := u.register(1, want("a.bin", first), want("b.bin", second))
	u.upload(tickets[0].ID, first)
	u.piece(tickets[1].ID, 0, second[:1200])
	u.pass(29 * time.Minute)
	u.nothingToDeliver()
	u.pass(2 * time.Minute)
	if delivery := u.deliver(); len(delivery.Files) != 1 || delivery.Files[0].ID != tickets[0].ID || delivery.Missing != 1 {
		t.Fatalf("delivered %+v", delivery)
	}
	u.nothingToDeliver()

	// The same page comes back: it finishes the other file and says it is done.
	u.pass(3 * time.Hour)
	if offset := u.offsetOf(tickets[0].ID); offset != 1000 {
		t.Fatalf("the delivered file's offset is %d", offset)
	}
	u.uploadRest(tickets[1].ID, u.offsetOf(tickets[1].ID), second)
	if received, missing := u.done(1, tickets[0].ID, tickets[1].ID); received != 1 || missing != 0 {
		t.Fatalf("%d received, %d missing", received, missing)
	}
	if delivery := u.deliver(); delivery.Files[0].ID != tickets[1].ID || delivery.Missing != 0 {
		t.Fatalf("delivered %+v", delivery)
	}
	if !bytes.Equal(u.fetch(tickets[1].ID), second) {
		t.Fatal("the file differs")
	}
}

func TestUploadUnfinishedFilesGoAfterADay(t *testing.T) {
	u := newUploadTest(t, false)
	content := testContent(1000)
	id := u.register(1, want("a.bin", content))[0].ID
	u.piece(id, 0, content[:500])
	for range 3 {
		u.pass(20 * time.Hour)
		u.nothingToDeliver()
		if offset := u.offsetOf(id); offset != 500 && offset != 600 && offset != 700 {
			t.Fatalf("offset %d", offset)
		}
		u.piece(id, u.offsetOf(id), content[:100]) // progress starts the day over
	}
	u.pass(24 * time.Hour)
	u.nothingToDeliver()
	if _, err := os.Stat(u.c.uploads.filePath(id)); !os.IsNotExist(err) {
		t.Fatal("the unfinished file stayed")
	}
}

func TestUploadAccess(t *testing.T) {
	u := newUploadTest(t, false)
	content := testContent(1000)
	id := u.register(1, want("a.bin", content))[0].ID
	other, err := u.c.CreateUploadLink(channel.UploadRoute{Channel: "telegram", ChatID: -200})
	if err != nil {
		t.Fatal(err)
	}
	otherLink := strings.TrimPrefix(other.URL, u.c.baseURL)
	wrongLink := "/upload/" + selectionID(1)
	file := "/files/" + id
	register := fmt.Sprintf(`{"selection":%q,"files":[{"path":"b","size":1,"fingerprint":%q}]}`, selectionID(2), want("", nil).Fingerprint)
	done := fmt.Sprintf(`{"selection":%q,"files":[]}`, selectionID(1))
	for _, route := range []struct{ method, path, body string }{
		{"POST", "/files", register}, {"HEAD", file, ""}, {"PATCH", file, "x"}, {"DELETE", file, ""}, {"POST", "/done", done},
	} {
		t.Run(route.method+route.path, func(t *testing.T) {
			u := &uploadTest{T: t, c: u.c, host: u.host, server: u.server, cookie: u.cookie}
			ask := func(link string, headers ...string) (*http.Response, string) {
				return u.send(route.method, link+route.path, strings.NewReader(route.body), append(headers, "Upload-Offset", "0")...)
			}
			response, answer := ask("/upload/" + strings.TrimPrefix(wrongLink, "/upload/"))
			u.expect(response, answer, http.StatusGone, "expired")
			if route.path != "/files" { // the link of another route doesn't reach this one's files
				response, answer = ask(otherLink)
				u.expect(response, answer, http.StatusNotFound, "not_found")
			}
			link := "/upload/" + firstLinkOf(u.c, -100)
			response, answer = ask(link, "Origin", "https://elsewhere.example.test")
			u.expect(response, answer, http.StatusForbidden, "forbidden")
			if route.method != "HEAD" {
				response, answer = ask(link, "Origin", "")
				u.expect(response, answer, http.StatusForbidden, "forbidden")
			}
			u.cookie = &http.Cookie{Name: sessionCookieName, Value: "someone-else"}
			response, answer = ask(link)
			u.expect(response, answer, http.StatusUnauthorized, "unauthorized")
			if response.Header.Get("Access-Control-Allow-Origin") != "" {
				t.Fatal("a CORS header")
			}
		})
	}
	if response, _ := u.send("GET", u.link+file, nil); response.StatusCode == http.StatusOK {
		t.Fatal("an upload was served back")
	}
	if offset := u.offsetOf(id); offset != 0 {
		t.Fatalf("a refused request wrote %d bytes", offset)
	}

	u.pass(23 * time.Hour)
	u.offsetOf(id) // a use moves the expiry on
	u.pass(23 * time.Hour)
	u.offsetOf(id)
	u.pass(24 * time.Hour)
	for _, session := range u.c.sessions {
		session.lastSeen = u.c.now() // the sign-in outlives the link
	}
	response, answer := u.send("HEAD", u.link+file, nil)
	u.expect(response, answer, http.StatusGone, "expired")
}

func firstLinkOf(c *Channel, chatID int64) string {
	c.uploads.mu.Lock()
	defer c.uploads.mu.Unlock()
	for id, link := range c.uploads.state.Links {
		if link.Route.ChatID == chatID {
			return id
		}
	}
	return ""
}

func TestUploadThroughTheFront(t *testing.T) {
	c, _, _ := newFrontTest(t)
	c.stateDirectory = t.TempDir()
	c.uploads = c.openUploads(c.host)
	link, err := c.CreateUploadLink(channel.UploadRoute{Channel: "telegram", ChatID: 1})
	if err != nil {
		t.Fatal(err)
	}
	path, isOnFront := strings.CutPrefix(link.URL, frontOrigin)
	if !isOnFront {
		t.Fatalf("the link is %s, want it on the front", link.URL)
	}
	body := fmt.Sprintf(`{"selection":%q,"files":[{"path":"b","size":1,"fingerprint":%q}]}`, selectionID(2), want("", nil).Fingerprint)
	if w := serve(c, frontRequest("POST", path+"/files", body, frontAddress, frontOperator)); w.Code != http.StatusOK {
		t.Fatalf("the front's operator: %d %s", w.Code, w.Body)
	}
	if w := serve(c, frontRequest("POST", path+"/files", body, frontAddress, "someone@example.test")); w.Code != http.StatusForbidden {
		t.Fatalf("someone else on the front: %d", w.Code)
	}
	if w := serve(c, frontRequest("POST", "/upload", "", frontAddress, frontOperator)); w.Code != http.StatusOK {
		t.Fatalf("the web chat on the front: %d %s", w.Code, w.Body)
	}
	useLocalFrom(c)
	if w := serve(c, frontRequest("POST", "/upload", "", "127.0.0.1", frontOperator)); w.Code != http.StatusNotFound {
		t.Fatalf("a boards-only front opened an upload page: %d", w.Code)
	}
	link, err = c.CreateUploadLink(channel.UploadRoute{Channel: "telegram", ChatID: 1})
	if err != nil || !strings.HasPrefix(link.URL, c.baseURL+"/upload/") {
		t.Fatalf("with a boards-only front the link is %s/%v", link.URL, err)
	}
}

// The web chat's own page asks for one: the same link every time while it lives,
// so a reloaded page knows what it left unfinished.
func TestUploadLinkOfTheWebChatIsReused(t *testing.T) {
	u := newUploadTest(t, false)
	open := func() string {
		response, answer := u.send("POST", "/upload", nil)
		u.expect(response, answer, http.StatusOK, "")
		var page struct{ Path string }
		if err := json.Unmarshal([]byte(answer), &page); err != nil {
			t.Fatal(err)
		}
		return page.Path
	}
	first := open()
	if route := u.c.uploads.state.Links[strings.TrimPrefix(first, "/upload/")].Route; route != (channel.UploadRoute{Channel: Name, ChatID: 42}) {
		t.Fatalf("the link's route is %+v", route)
	}
	u.pass(time.Hour)
	if _, err := u.c.CreateUploadLink(channel.UploadRoute{Channel: Name, ChatID: 42}); err != nil { // the session's own
		t.Fatal(err)
	}
	u.pass(22 * time.Hour)
	if again := open(); again != first {
		t.Fatalf("opened as %s, then as %s", first, again)
	}
	u.pass(23 * time.Hour) // opening it was a use
	if again := open(); again != first {
		t.Fatalf("a used link was replaced: %s, then %s", first, again)
	}
	u.pass(24 * time.Hour)
	for _, session := range u.c.sessions {
		session.lastSeen = u.c.now() // the sign-in outlives the link
	}
	fresh := open()
	if fresh == first {
		t.Fatal("an expired link was handed out")
	}
	if response, _ := u.send("GET", fresh, nil); response.StatusCode != http.StatusOK {
		t.Fatalf("the new link's page: %d", response.StatusCode)
	}

	response, answer := u.send("POST", "/upload", nil, "Origin", "https://elsewhere.example.test")
	u.expect(response, answer, http.StatusForbidden, "forbidden")
	u.cookie = &http.Cookie{Name: sessionCookieName, Value: "someone-else"}
	response, answer = u.send("POST", "/upload", nil)
	u.expect(response, answer, http.StatusUnauthorized, "unauthorized")
}

// On the web chat files are the owner's own message, once.
func TestUploadAnnouncedOnTheWebChatIsTheOwnersMessage(t *testing.T) {
	u := newUploadTest(t, false)
	content := testContent(1000)
	send := func(n int, link string) channel.UploadDelivery {
		u.link = link
		id := u.register(n, want("Meeting.m4a", content))[0].ID
		u.upload(id, content)
		u.done(n, id)
		return u.deliver()
	}
	send(1, u.link) // a topic's
	if len(u.c.replay) != 0 {
		t.Fatalf("a topic's files showed in the web chat: %+v", u.c.replay)
	}
	_, answer := u.send("POST", "/upload", nil)
	var page struct{ Path string }
	if err := json.Unmarshal([]byte(answer), &page); err != nil {
		t.Fatal(err)
	}
	delivery := send(2, page.Path)
	if len(u.c.replay) != 1 || u.c.replay[0].kind != "own" || u.c.replay[0].payload.Text != "announced" {
		t.Fatalf("the chat shows %+v", u.c.replay)
	}
	if shown, stored := u.c.replay[0].payload.MessageID, u.c.uploads.state.Selections[delivery.ID].MessageID; shown != stored || shown == 0 || shown == 55 {
		t.Fatalf("shown as message %d, delivered as %d", shown, stored)
	}
}

func TestUploadRoomIsCheckedUpFront(t *testing.T) {
	u := newUploadTest(t, false)
	u.c.uploads.maxFile, u.c.uploads.maxTotal = 1000, 2500
	if tickets := u.register(1, want("big", testContent(1001)), want("ok", testContent(1000))); tickets[0].Error != "file_too_big" || tickets[0].ID != "" || tickets[1].ID == "" {
		t.Fatalf("tickets %+v", tickets)
	}
	u.refuseRegister(http.StatusInsufficientStorage, "store_full", want("a", testContent(999)), want("b", testContent(998))) // 1000 still to come
	u.refuseRegister(http.StatusRequestEntityTooLarge, "too_big_in_all", want("a", testContent(999)), want("b", testContent(998)), want("c", testContent(997)))
	u.free.Store(uploadDiskFloor + 1500)
	u.refuseRegister(http.StatusInsufficientStorage, "no_space", want("a", testContent(600)))
	u.register(2, want("a", testContent(400)))
	u.free.Store(uploadDiskFloor + 1400 + 199)
	u.refuseRegister(http.StatusInsufficientStorage, "no_space", want("folder/a", testContent(100))) // the zip needs it twice
	u.refuseRegister(http.StatusRequestEntityTooLarge, "too_many_files", make([]uploadWanted, uploadMaxFiles+1)...)
	u.refuseRegister(http.StatusBadRequest, "invalid")
	u.refuseRegister(http.StatusBadRequest, "invalid", uploadWanted{Path: "a", Size: -1, Fingerprint: want("", nil).Fingerprint})
	u.refuseRegister(http.StatusBadRequest, "invalid", uploadWanted{Path: "a", Size: 1, Fingerprint: "x"})
}

// A folder needs its size again for its zip, from when it is accepted until it
// is packed, whatever else comes meanwhile.
func TestUploadKeepsRoomForAZipStillToCome(t *testing.T) {
	u := newUploadTest(t, false)
	content := testContent(3 << 20)
	folder := u.register(1, want("trip/a.bin", content))[0].ID
	u.free.Store(uploadDiskFloor + 5<<20) // less than the folder's 3 MB twice
	u.refuseRegister(http.StatusInsufficientStorage, "no_space", want("later.bin", testContent(1000)))
	u.free.Store(uploadDiskFloor + 6<<20 + 1000)
	other := u.register(2, want("later.bin", testContent(1000)))[0].ID
	u.upload(folder, content)
	u.done(1, folder)
	u.free.Store(uploadDiskFloor + 3<<20 + 1000)
	u.refuseRegister(http.StatusInsufficientStorage, "no_space", want("big.bin", testContent(1000)))

	u.free.Store(uploadDiskFloor + 3<<20 - 1)
	u.nothingToDeliver()
	if entries, _ := os.ReadDir(filepath.Join(u.c.uploads.directory, uploadFilesName)); len(entries) != 1 || !strings.Contains(u.host.logText(), "not packed yet") {
		t.Fatalf("a zip was begun without room for it: %v", entries)
	}
	u.free.Store(uploadDiskFloor + 3<<20)
	if delivery := u.deliver(); delivery.Files[0].Name != "trip.zip" {
		t.Fatalf("delivered %+v", delivery)
	}
	u.register(3, want("big.bin", testContent(1000))) // its room is free again
	u.offsetOf(other)
}

// The bytes of a zip that are written already are off the free space, so they
// aren't kept free for it again.
func TestUploadWhileAZipIsWrittenCountsItOnce(t *testing.T) {
	u := newUploadTest(t, false)
	first, second := testContent(3<<20), testContent(3<<20+1)
	tickets := u.register(1, want("trip/a.bin", first), want("trip/b.bin", second))
	u.upload(tickets[0].ID, first)
	u.upload(tickets[1].ID, second)
	u.done(1, tickets[0].ID, tickets[1].ID)

	files := filepath.Join(u.c.uploads.directory, uploadFilesName)
	storedBytes := func() (total int64) {
		entries, _ := os.ReadDir(files)
		for _, entry := range entries {
			if info, err := entry.Info(); err == nil {
				total += info.Size()
			}
		}
		return total
	}
	const spare = 10_000 // the zip's last few KB are still in memory
	u.free.Store(uploadDiskFloor + 6<<20 + 1 + spare)
	now, hasTried := u.c.uploads.now, false
	u.c.uploads.now = func() time.Time { // called for each file that goes into the zip
		if !hasTried && storedBytes() > 8<<20 {
			hasTried = true
			u.free.Add(-3 << 20) // the zip's first file
			u.register2(want("later.bin", testContent(1000)))
			u.refuseRegister(http.StatusInsufficientStorage, "no_space", want("big.bin", testContent(2*spare)))
		}
		return now()
	}
	u.deliver()
	if !hasTried {
		t.Fatal("nothing was registered while the zip was written")
	}
}

// A list of files may take long on a weak network, and one that was cut is sent
// again, not refused.
func TestUploadSlowOrCutListIsNoRefusal(t *testing.T) {
	u := newUploadTest(t, false)
	for _, path := range []string{"/files", "/done"} {
		connection, err := net.Dial("tcp", u.server.Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(connection, "POST %s HTTP/1.1\r\nHost: x\r\nOrigin: %s\r\nCookie: %s\r\nContent-Length: 500\r\n\r\n{\"selection\":", u.link+path, u.server.URL, u.cookie)
		_ = connection.(*net.TCPConn).CloseWrite()
		response, err := http.ReadResponse(bufio.NewReader(connection), nil)
		if err != nil {
			t.Fatal(err)
		}
		u.expect(response, "", http.StatusRequestTimeout, "cut")
		_ = connection.Close()
	}

	writer := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	r := httptest.NewRequest("POST", "/", iotest.OneByteReader(strings.NewReader(`{"a": 1}`)))
	var body struct{ A int }
	if err := decodeUploadJSON(writer, r, &body); err != nil || body.A != 1 || writer.count < 8 {
		t.Fatalf("%+v/%v; the deadline moved %d times for 8 reads", body, err, writer.count)
	}
}

type deadlineRecorder struct {
	*httptest.ResponseRecorder
	count int
}

func (r *deadlineRecorder) SetReadDeadline(time.Time) error { r.count++; return nil }

func TestUploadStopsWhenTheDiskFillsAndGoesOnAfter(t *testing.T) {
	u := newUploadTest(t, false)
	content := testContent(1000)
	id := u.register(1, want("a.bin", content))[0].ID
	u.piece(id, 0, content[:400])
	u.free.Store(uploadDiskFloor - 1)
	u.expect(u.piece(id, 400, content[400:]), "", http.StatusInsufficientStorage, "no_space")
	response, _ := u.send("HEAD", u.link+"/files/"+id, nil)
	u.expect(response, "", http.StatusInsufficientStorage, "no_space")
	u.free.Store(1 << 40)
	u.uploadRest(id, u.offsetOf(id), content)
}

func TestUploadFolderAndManyFilesArriveAsOneZip(t *testing.T) {
	eleven := map[string]string{}
	for i := range 11 {
		eleven[fmt.Sprintf("%d.txt", i)] = fmt.Sprint(i)
	}
	for _, test := range []struct {
		name  string
		files [][2]string // the browser's path, and the path in the zip
	}{
		{"holiday.zip", [][2]string{{"holiday/a.jpg", "holiday/a.jpg"}, {"holiday/day 2/a.jpg", "holiday/day 2/a.jpg"}, {"holiday/empty", "holiday/empty"}}},
		{"files.zip", [][2]string{ // hostile
			{"../../etc/passwd", "etc/passwd"}, {"/etc/passwd", "etc/passwd (2)"}, {`..\ETC\passwd`, "ETC/passwd (3)"},
			{"a/.. /b\x00\n.txt", "a/b__.txt"}, {"", "file"}, {"a/" + strings.Repeat("n", 200) + ".pdf", "a/" + strings.Repeat("n", 116) + ".pdf"}}},
		{"files.zip", func() (files [][2]string) {
			for name := range eleven {
				files = append(files, [2]string{name, name})
			}
			return files
		}()},
	} {
		t.Run(test.name, func(t *testing.T) {
			u := newUploadTest(t, false)
			var wanted []uploadWanted
			var ids []string
			for i, file := range test.files {
				content := testContent(100 * i)
				wanted = append(wanted, want(file[0], content))
			}
			for i, ticket := range u.register(1, wanted...) {
				ids = append(ids, ticket.ID)
				if i > 0 { // the first is empty: there is nothing to send
					u.upload(ticket.ID, testContent(100*i))
				}
			}
			u.done(1, ids...)
			delivery := u.deliver()
			if len(delivery.Files) != 1 || delivery.Files[0].Name != test.name || delivery.Received != len(test.files) {
				t.Fatalf("delivered %+v", delivery)
			}
			archive := u.fetch(delivery.Files[0].ID)
			reader, err := zip.NewReader(bytes.NewReader(archive), int64(len(archive)))
			if err != nil || len(reader.File) != len(test.files) {
				t.Fatalf("zip of %d files: %v", len(reader.File), err)
			}
			for i, entry := range reader.File {
				source, err := entry.Open()
				if err != nil {
					t.Fatal(err)
				}
				content, err := io.ReadAll(source)
				if err != nil || entry.Name != test.files[i][1] || !bytes.Equal(content, testContent(100*i)) {
					t.Errorf("entry %d is %q of %d bytes (%v), want %q", i, entry.Name, len(content), err, test.files[i][1])
				}
			}
			if left, _ := os.ReadDir(filepath.Join(u.c.uploads.directory, uploadFilesName)); len(left) != 0 {
				t.Fatalf("%d parts stayed behind", len(left))
			}
		})
	}
}

func TestUploadSurvivesARestartInEveryStage(t *testing.T) {
	u := newUploadTest(t, false)
	content := testContent(1000)
	id := u.register(1, want("folder/a.bin", content))[0].ID
	u.upload(id, content)
	u.done(1, id)
	u.reopen() // closed, not packed
	deliveries, _ := u.c.SweepUploads()
	u.reopen() // packed, not announced
	again, _ := u.c.SweepUploads()
	if len(deliveries) != 1 || len(again) != 1 || again[0].ID != deliveries[0].ID || again[0].Files[0] != deliveries[0].Files[0] || again[0].MessageID != 0 {
		t.Fatalf("before %+v, after %+v", deliveries, again)
	}
	if messageID, err := u.c.AnnounceUpload(again[0].ID, 55, ""); err != nil || messageID != 55 {
		t.Fatalf("announced as %d/%v", messageID, err)
	}
	u.reopen() // announced, not delivered: the announcement isn't repeated
	if again, _ = u.c.SweepUploads(); len(again) != 1 || again[0].MessageID != 55 {
		t.Fatalf("after the announcement: %+v", again)
	}
	if err := u.c.FinishUpload(again[0].ID); err != nil {
		t.Fatal(err)
	}
	u.reopen()
	u.nothingToDeliver()
	u.fetch(again[0].Files[0].ID)
	u.reopen()
	u.fetch(again[0].Files[0].ID)
}

func TestUploadBrokenStateSweepsNothingAway(t *testing.T) {
	u := newUploadTest(t, false)
	id := u.register(1, want("a.bin", testContent(1000)))[0].ID
	u.piece(id, 0, testContent(500))
	if err := os.WriteFile(filepath.Join(u.c.uploads.directory, uploadStateName), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	filePath := u.c.uploads.filePath(id)
	u.c.uploads = u.c.openUploads(u.host)
	if u.c.uploads != nil || !strings.Contains(u.host.logText(), "uploads are off") {
		t.Fatalf("a broken state opened: %s", u.host.logText())
	}
	if _, err := os.Stat(filePath); err != nil {
		t.Fatal(err)
	}
	if _, err := u.c.CreateUploadLink(channel.UploadRoute{}); err == nil {
		t.Fatal("a link without a store")
	}
	if w := serve(u.c, request("HEAD", u.link+"/files/"+id, "", u.cookie, true)); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("without a store: %d", w.Code)
	}
	u.reopenEmpty()
}

func (u *uploadTest) reopenEmpty() {
	_ = os.Remove(filepath.Join(u.c.stateDirectory, uploadsDirectory, uploadStateName))
	u.reopen()
}

func TestUploadPruning(t *testing.T) {
	u := newUploadTest(t, false)
	send := func(n int) string {
		content := testContent(1000 + n)
		id := u.register(n, want("a.bin", content))[0].ID
		u.upload(id, content)
		u.done(n, id)
		u.deliver()
		u.pass(time.Minute)
		return id
	}
	unfetched, older, newer := send(1), send(2), send(3)
	u.fetch(older)
	u.pass(time.Minute)
	u.fetch(newer)
	u.c.uploads.maxTotal = 4000
	send(4) // makes room for itself
	if _, err := u.c.FetchUpload(older); err == nil || !strings.Contains(err.Error(), "make room") {
		t.Fatalf("the oldest fetched file: %v", err)
	}
	u.fetch(newer)
	u.c.uploads.maxTotal = 3100
	u.refuseRegister(http.StatusInsufficientStorage, "store_full", want("b", testContent(2100))) // unfetched files never give way
	u.fetch(newer)                                                                               // and a fetched one only when that helps

	u.pass(15 * 24 * time.Hour)
	_, unfetchedDeliveries := u.c.SweepUploads()
	if len(unfetchedDeliveries) != 2 {
		t.Fatalf("%d selections nobody fetched, want 2", len(unfetchedDeliveries))
	}
	for _, delivery := range unfetchedDeliveries {
		if _, err := os.Stat(u.c.uploads.filePath(delivery.Files[0].ID)); err != nil {
			t.Fatalf("removed before anybody was told: %v", err)
		}
		if err := u.c.DropUpload(delivery.ID); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := u.c.FetchUpload(unfetched); err == nil || !strings.Contains(err.Error(), "no session fetched it") {
		t.Fatalf("an expired file: %v", err)
	}
	if _, again := u.c.SweepUploads(); len(again) != 0 {
		t.Fatal("expired twice")
	}
	if _, err := u.c.FetchUpload("up-" + selectionID(5)); err == nil {
		t.Fatal("an unknown id was found")
	}
	u.pass(91 * 24 * time.Hour)
	u.nothingToDeliver()
	if _, err := u.c.FetchUpload(unfetched); err == nil || !strings.Contains(err.Error(), "no uploaded file") {
		t.Fatalf("the record of a removed file never goes: %v", err)
	}
	u.fetch(newer) // it is still there, so is its record
}

// Files the broker could tell nobody of are never removed without a word.
func TestUploadNobodyWasToldOfStays(t *testing.T) {
	u := newUploadTest(t, false)
	content := testContent(1000)
	id := u.register(1, want("a.bin", content))[0].ID
	u.upload(id, content)
	u.done(1, id)
	for range 3 {
		u.pass(30 * 24 * time.Hour)
		if deliveries, _ := u.c.SweepUploads(); len(deliveries) != 1 {
			t.Fatalf("%d deliveries, want it still offered", len(deliveries))
		}
	}
	if !bytes.Equal(u.fetch(id), content) {
		t.Fatal("the bytes changed")
	}
}

func TestUploadFetchAcrossDisks(t *testing.T) {
	u := newUploadTest(t, false)
	otherDisk, err := os.MkdirTemp("/dev/shm", "c3-upload-test-")
	if err != nil {
		t.Skip("no second file system to fetch to")
	}
	t.Cleanup(func() { _ = os.RemoveAll(otherDisk) })
	u.c.uploads.cacheDirectory = otherDisk
	content := testContent(1000)
	id := u.register(1, want("a.bin", content))[0].ID
	u.upload(id, content)
	u.done(1, id)
	u.deliver()
	if !bytes.Equal(u.fetch(id), content) {
		t.Fatal("the copied file differs")
	}
	if _, err := os.Stat(u.c.uploads.filePath(id)); !os.IsNotExist(err) {
		t.Fatal("a second copy stayed behind")
	}
}

func TestUploadRemove(t *testing.T) {
	u := newUploadTest(t, false)
	content := testContent(1000)
	tickets := u.register(1, want("a", content), want("b", content))
	defer u.startSilentPiece(tickets[0].ID, 0, content[:100])()
	response, answer := u.send("DELETE", u.link+"/files/"+tickets[0].ID, nil) // ends the piece under way
	u.expect(response, answer, http.StatusNoContent, "")
	if _, err := os.Stat(u.c.uploads.filePath(tickets[0].ID)); !os.IsNotExist(err) {
		t.Fatal("the removed file stayed")
	}
	u.upload(tickets[1].ID, content)
	if received, missing := u.done(1, tickets[1].ID); received != 1 || missing != 0 {
		t.Fatalf("%d received, %d missing", received, missing)
	}
	response, answer = u.send("DELETE", u.link+"/files/"+tickets[1].ID, nil)
	u.expect(response, answer, http.StatusConflict, "closed")
}

func TestUploadRemoveThatCouldNotBeSavedCanBeRepeated(t *testing.T) {
	u := newUploadTest(t, false)
	id := u.register(1, want("a.bin", testContent(1000)))[0].ID
	u.upload(id, testContent(1000))
	directory := u.c.uploads.directory
	u.c.uploads.directory = filepath.Join(directory, "missing") // state.json can't be written there
	response, answer := u.send("DELETE", u.link+"/files/"+id, nil)
	u.expect(response, answer, http.StatusInternalServerError, "unavailable")
	u.c.uploads.directory = directory
	response, answer = u.send("DELETE", u.link+"/files/"+id, nil)
	u.expect(response, answer, http.StatusNoContent, "")
	if _, err := os.Stat(u.c.uploads.filePath(id)); !os.IsNotExist(err) {
		t.Fatal("the removed file's bytes stayed")
	}
}

func TestUploadRegisterSaveFailureRollsBackStateAndFiles(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("read-only folder permissions are not enforced here")
	}
	u := newUploadTest(t, false)
	u.c.uploads.maxTotal = 1500

	oldContent := testContent(1000)
	oldID := u.register(1, want("old.bin", oldContent))[0].ID
	u.upload(oldID, oldContent)
	u.done(1, oldID)
	u.deliver()
	if got := u.fetch(oldID); !bytes.Equal(got, oldContent) {
		t.Fatal("initial fetch mismatch")
	}

	otherContent := testContent(200)
	otherID := u.register(2, want("other.bin", otherContent))[0].ID
	u.upload(otherID, otherContent)

	filesDir := filepath.Join(u.c.uploads.directory, uploadFilesName)
	beforeEntries, err := os.ReadDir(filesDir)
	if err != nil {
		t.Fatal(err)
	}

	// Make the upload root read-only so state.json fails to save while files/ stays writable.
	dir := u.c.uploads.directory
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	body, _ := json.Marshal(map[string]any{
		"selection": selectionID(3),
		"files": []uploadWanted{
			want("other.bin", otherContent),
			want("empty.bin", nil),
			want("big.bin", testContent(900)),
		},
	})
	response, answer := u.send("POST", u.link+"/files", bytes.NewReader(body))
	u.expect(response, answer, http.StatusInternalServerError, "unavailable")

	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}

	// Fetched file must not have been evicted or unlinked.
	if got := u.fetch(oldID); !bytes.Equal(got, oldContent) {
		t.Fatal("fetched file changed or vanished after failed register")
	}
	// Other selection must still exist and accept /done.
	if received, missing := u.done(2, otherID); received != 1 || missing != 0 {
		t.Fatalf("other selection /done = %d/%d, want 1/0", received, missing)
	}
	// Failed selection must not remain in memory, and no stray 0-byte file may remain on disk.
	u.c.uploads.mu.Lock()
	_, leaked := u.c.uploads.state.Selections[selectionID(3)]
	u.c.uploads.mu.Unlock()
	if leaked {
		t.Fatal("failed selection leaked into memory")
	}
	afterEntries, err := os.ReadDir(filesDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterEntries) != len(beforeEntries) {
		t.Fatalf("files dir count = %d, want %d (stray 0-byte file left behind)", len(afterEntries), len(beforeEntries))
	}
}

// Stop must not wait for an upload under way, and its bytes stay.
func TestUploadStopEndsOpenPieces(t *testing.T) {
	u := newUploadTest(t, false)
	content := testContent(1000)
	id := u.register(1, want("a", content))[0].ID
	defer u.startSilentPiece(id, 0, content[:100])()
	u.c.uploads.stop()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := u.server.Config.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown waited for the piece: %v", err)
	}
	u.reopen()
	if ticket := u.register2(want("a", content)); ticket.Offset != 100 {
		t.Fatalf("offset %d after the stop", ticket.Offset)
	}
}

func (u *uploadTest) register2(wanted uploadWanted) uploadTicket {
	u.Helper()
	tickets, err := u.c.uploads.register(strings.TrimPrefix(u.link, "/upload/"), selectionID(2), c3types.Sender{}, []uploadWanted{wanted})
	if err != nil {
		u.Fatal(err)
	}
	return tickets[0]
}

func TestUploadStartWiresTheStoreAndItsLimits(t *testing.T) {
	c, _, _ := startWithFakeListener(t, Config{Upload: mappings.WebUpload{MaxFileMB: 3, MaxTotalMB: 7}}, nil)
	if c.uploads == nil || c.uploads.maxFile != 3<<20 || c.uploads.maxTotal != 7<<20 {
		t.Fatalf("uploads %+v", c.uploads)
	}
	if err := c.Stop(); err != nil {
		t.Fatal(err)
	}
	c.uploads.mu.Lock()
	isStopped := c.uploads.isStopped
	c.uploads.mu.Unlock()
	if !isStopped {
		t.Fatal("Stop returned while a sweep could still write")
	}
	defaults, _, _ := startWithFakeListener(t, Config{}, nil)
	if defaults.uploads.maxFile != 1<<30 || defaults.uploads.maxTotal != 5<<30 {
		t.Fatalf("default limits %d/%d", defaults.uploads.maxFile, defaults.uploads.maxTotal)
	}
	if err := New().Start(context.Background(), &fakeHost{webConfig: Config{Upload: mappings.WebUpload{MaxFileMB: 9000}}, registered: true, allowed: true, telegram: telegramConfig{MasterUserID: 42}}); err == nil {
		t.Fatal("a file limit over the total was accepted")
	}
}

func TestDiskFree(t *testing.T) {
	if free, err := diskFree(t.TempDir()); err != nil || free <= 0 {
		t.Fatalf("diskFree: %d/%v", free, err)
	}
}
