package web

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/mappings"
)

const testPublicShareOrigin = "https://share.example.test"

var shareTestPNG = []byte("\x89PNG\r\n\x1a\n" + strings.Repeat("P", 32))

func freeShareTestAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func newPublicShareBoardTest(t *testing.T) (*Channel, *fakeBoardHost, *http.Cookie, http.Handler) {
	t.Helper()
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	host := newFakeBoardHost()
	c := startBoardChannel(t, host, func(ch *Channel) {
		ch.cfg.PublicShare = &mappings.WebPublicShareConfig{
			Listen:    "127.0.0.1:18899",
			PublicURL: testPublicShareOrigin,
		}
	})
	return c, host, loginCookie(t, c), c.publicShareHandler()
}

func publicShareReq(method, target, token, origin string, body io.Reader) *http.Request {
	req := httptest.NewRequest(method, target, body)
	if token != "" {
		req.Header.Set(boardShareHeaderName, token)
	}
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	return req
}

func TestPublicShareConfigValidation(t *testing.T) {
	if err := validateConfig(Config{
		Listen: "127.0.0.1:8371",
		PublicShare: &mappings.WebPublicShareConfig{
			Listen:    "127.0.0.1:18805",
			PublicURL: testPublicShareOrigin,
		},
	}); err != nil {
		t.Fatalf("valid config refused: %v", err)
	}

	if err := validateConfig(Config{
		Listen: "127.0.0.1:8371",
		PublicShare: &mappings.WebPublicShareConfig{
			Listen:    "127.0.0.1:8371",
			PublicURL: testPublicShareOrigin,
		},
	}); err == nil {
		t.Fatal("colliding public_share.listen was accepted")
	}

	if err := validateConfig(Config{
		Listen: "127.0.0.1:8371",
		PublicShare: &mappings.WebPublicShareConfig{
			Listen:    "127.0.0.1:18805",
			PublicURL: "https://share.example.test/subpath",
		},
	}); err == nil {
		t.Fatal("public_share.public_url with path was accepted")
	}
}

func TestPublicShareDisabledRefusesMinting(t *testing.T) {
	c, _, _ := newBoardTest(t)
	createBoard(t, c, "demo")
	if _, err := c.CreateBoardShare("demo", "Guest", "editor", "", 0); err == nil || !strings.Contains(err.Error(), "channels.web.public_share is not configured") {
		t.Fatalf("CreateBoardShare without public_share = %v, want clear disabled error", err)
	}
}

func TestPublicShareLifecyclePersistenceAndNoRawTokenOnDisk(t *testing.T) {
	c, host, _, handler := newPublicShareBoardTest(t)
	createBoard(t, c, "demo")

	created, err := c.CreateBoardShare("demo", "  Demo\nGuest  ", "editor", "ext-guest-1", 24*time.Hour)
	if err != nil {
		t.Fatalf("CreateBoardShare: %v", err)
	}
	if !strings.HasPrefix(created.ShareID, "sh_") || len(created.Token) < 32 {
		t.Fatalf("unexpected share id/token: %+v", created)
	}
	if created.Label != "Demo Guest" || created.Role != "editor" || created.SenderID != "ext-guest-1" {
		t.Fatalf("unexpected normalized metadata: %+v", created)
	}
	wantURL := testPublicShareOrigin + "/board/demo?k=" + created.Token
	if created.URL != wantURL {
		t.Fatalf("URL = %q, want %q", created.URL, wantURL)
	}
	if created.ExpiresAt == nil {
		t.Fatal("expected ExpiresAt to be set")
	}

	// Verify raw token is NEVER persisted on disk; only its SHA-256 hex digest.
	recordBytes, err := os.ReadFile(filepath.Join(c.board.directory, "demo", boardRecordName))
	if err != nil {
		t.Fatalf("read board.json: %v", err)
	}
	if strings.Contains(string(recordBytes), created.Token) {
		t.Fatal("raw share token leaked into board.json on disk")
	}
	if !strings.Contains(string(recordBytes), sha256Hex(created.Token)) {
		t.Fatal("expected SHA-256 hash of share token in board.json")
	}

	// List shares returns metadata only, never token or hash.
	shares, err := c.ListBoardShares("demo")
	if err != nil || len(shares) != 1 {
		t.Fatalf("ListBoardShares = %+v / %v, want 1 share", shares, err)
	}
	if shares[0].ShareID != created.ShareID || shares[0].Label != "Demo Guest" || shares[0].Role != "editor" || shares[0].Revoked {
		t.Fatalf("unexpected summary: %+v", shares[0])
	}
	listedJSON, _ := json.Marshal(shares)
	if strings.Contains(string(listedJSON), created.Token) || strings.Contains(string(listedJSON), sha256Hex(created.Token)) {
		t.Fatal("ListBoardShares leaked token or token hash")
	}

	// Reload board channel from disk and verify the share still authenticates.
	reloaded := startBoardChannel(t, host, func(ch *Channel) {
		ch.cfg.PublicShare = &mappings.WebPublicShareConfig{
			Listen:    "127.0.0.1:18899",
			PublicURL: testPublicShareOrigin,
		}
	})
	rec := httptest.NewRecorder()
	reloaded.publicShareHandler().ServeHTTP(rec, publicShareReq(http.MethodGet, "/board/demo/state", created.Token, "", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("reloaded state = %d %s, want 200", rec.Code, rec.Body.String())
	}

	// Revoke on original instance and verify immediate rejection.
	if err := c.RevokeBoardShare("demo", created.ShareID); err != nil {
		t.Fatalf("RevokeBoardShare: %v", err)
	}
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, publicShareReq(http.MethodGet, "/board/demo/state", created.Token, "", nil))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("revoked state = %d, want 403", rec.Code)
	}
}

func TestPublicShareRouteScopingAndAuthIsolation(t *testing.T) {
	c, _, ownerCookie, handler := newPublicShareBoardTest(t)
	createBoard(t, c, "alpha")
	createBoard(t, c, "beta")

	shareA, err := c.CreateBoardShare("alpha", "Guest A", "editor", "", 0)
	if err != nil {
		t.Fatal(err)
	}

	// Non-board and operator routes MUST return 404 on public_share.
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/"},
		{http.MethodGet, "/login"},
		{http.MethodPost, "/login/link"},
		{http.MethodGet, "/auth"},
		{http.MethodPost, "/auth"},
		{http.MethodPost, "/logout"},
		{http.MethodGet, "/board"},
		{http.MethodGet, "/events"},
		{http.MethodPost, "/send"},
		{http.MethodGet, "/files/any-token"},
		{http.MethodGet, "/healthz"},
		{http.MethodGet, "/ca.crt"},
		{http.MethodGet, "/board/assets/other.js"},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.AddCookie(ownerCookie)
		req.Header.Set(boardShareHeaderName, shareA.Token)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Errorf("public_share %s %s = %d, want 404", tc.method, tc.path, rec.Code)
		}
	}

	// GET /board/assets/board.js is served without authentication.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/board/assets/board.js", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /board/assets/board.js = %d, want 200", rec.Code)
	}

	// Operator session cookie alone does NOT authenticate on public_share (and never redirects to /login).
	req := httptest.NewRequest(http.MethodGet, "/board/alpha", nil)
	req.AddCookie(ownerCookie)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /board/alpha with only owner cookie = %d (loc=%q), want 401", rec.Code, rec.Header().Get("Location"))
	}

	// Valid ?k= opens shell, sets HttpOnly SameSite=Lax Secure Path=/board/alpha cookie and strict CSP.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/board/alpha?k="+shareA.Token, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /board/alpha?k=... = %d %s, want 200", rec.Code, rec.Body.String())
	}
	if csp := rec.Header().Get("Content-Security-Policy"); !strings.Contains(csp, "frame-src "+testPublicShareOrigin+"/board/alpha/page") {
		t.Fatalf("CSP = %q, want frame-src pinned to public_share origin", csp)
	}
	var shareCookie *http.Cookie
	for _, ck := range rec.Result().Cookies() {
		if ck.Name == boardShareCookieName {
			shareCookie = ck
		}
	}
	if shareCookie == nil || shareCookie.Value != shareA.Token || shareCookie.Path != "/board/alpha" || !shareCookie.HttpOnly || !shareCookie.Secure || shareCookie.SameSite != http.SameSiteLaxMode {
		t.Fatalf("unexpected share cookie: %+v", shareCookie)
	}

	// Cookie alone works on /board/alpha/state.
	req = httptest.NewRequest(http.MethodGet, "/board/alpha/state", nil)
	req.AddCookie(shareCookie)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /board/alpha/state via cookie = %d %s, want 200", rec.Code, rec.Body.String())
	}
	var alphaState boardStateView
	if err := json.Unmarshal(rec.Body.Bytes(), &alphaState); err != nil {
		t.Fatal(err)
	}

	// Cross-board isolation: board alpha token and cap CANNOT access board beta or nonexistent board.
	for _, target := range []string{
		"/board/beta",
		"/board/beta/state",
		"/board/beta/events",
		"/board/beta/page?cap=" + alphaState.Cap,
		"/board/nonexistent",
		"/board/nonexistent/state",
	} {
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, publicShareReq(http.MethodGet, target, shareA.Token, "", nil))
		if rec.Code != http.StatusForbidden && rec.Code != http.StatusNotFound {
			t.Errorf("cross-board GET %s with alpha token/cap = %d, want 403 or 404", target, rec.Code)
		}
	}
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, publicShareReq(http.MethodPost, "/board/beta/act", shareA.Token, testPublicShareOrigin,
		strings.NewReader(`{"client_id":"c1","op":"comment","part":"1","text":"hi"}`)))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("cross-board POST /board/beta/act = %d, want 403", rec.Code)
	}

	// Cross-listener capability isolation: guest cap cannot open primary listener, owner cap cannot open public_share.
	rec = httptest.NewRecorder()
	c.routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/board/alpha/page?cap="+alphaState.Cap, nil))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("guest cap on primary listener = %d, want 403", rec.Code)
	}
	ownerState := boardStateOf(t, c, ownerCookie, "alpha")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/board/alpha/page?cap="+ownerState.Cap, nil))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("owner cap on public_share listener = %d, want 403", rec.Code)
	}
}

func TestPublicShareHolderPrivacyAndRoleIsolation(t *testing.T) {
	c, _, ownerCookie, handler := newPublicShareBoardTest(t)
	board := createBoard(t, c, "plan")
	sendPage(t, c, board.Number, `<!doctype html><title>Plan</title><section data-c3-part="1">hello</section>`, 0)

	// Attach a live holder with a sensitive local CWD.
	const sensitiveCWD = "/private/local/workspace/secret-repo"
	c.board.SetRouteHolder(board.Number, nil, &channel.RouteHolder{
		CLI: "claude", PID: 1234, CWD: sensitiveCWD, SessionID: "session-1",
	})

	editorShare, err := c.CreateBoardShare("plan", "Editor Guest", "editor", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	viewerShare, err := c.CreateBoardShare("plan", "ReadOnly Guest", "viewer", "", 0)
	if err != nil {
		t.Fatal(err)
	}

	// Owner still sees holder on primary listener.
	ownerState := boardStateOf(t, c, ownerCookie, "plan")
	if ownerState.Holder["cwd"] != sensitiveCWD || ownerState.Viewer["role"] != "owner" {
		t.Fatalf("owner state missing holder/role: %+v", ownerState)
	}

	// Guest editor and guest viewer NEVER see holder or cwd in /state.
	for _, tc := range []struct {
		token    string
		wantRole string
		wantLbl  string
	}{
		{editorShare.Token, "guest", "Editor Guest"},
		{viewerShare.Token, "viewer", "ReadOnly Guest"},
	} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, publicShareReq(http.MethodGet, "/board/plan/state", tc.token, "", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("state (%s) = %d %s", tc.wantRole, rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), sensitiveCWD) || strings.Contains(rec.Body.String(), `"holder"`) {
			t.Fatalf("guest /state leaked holder/cwd: %s", rec.Body.String())
		}
		var view boardStateView
		if err := json.Unmarshal(rec.Body.Bytes(), &view); err != nil {
			t.Fatal(err)
		}
		if view.Viewer["role"] != tc.wantRole || view.Viewer["label"] != tc.wantLbl {
			t.Fatalf("viewer = %+v, want role=%q label=%q", view.Viewer, tc.wantRole, tc.wantLbl)
		}
		// Page loads via guest cap.
		pageRec := httptest.NewRecorder()
		handler.ServeHTTP(pageRec, httptest.NewRequest(http.MethodGet, "/board/plan/page?cap="+view.Cap, nil))
		if pageRec.Code != http.StatusOK || !strings.Contains(pageRec.Body.String(), "hello") {
			t.Fatalf("guest page (%s) = %d", tc.wantRole, pageRec.Code)
		}
	}

	// Guest SSE status events (initial AND live holder update) MUST NOT leak holder/cwd.
	sseCtx, sseCancel := context.WithCancel(context.Background())
	defer sseCancel()
	sseReq := publicShareReq(http.MethodGet, "/board/plan/events", viewerShare.Token, "", nil).WithContext(sseCtx)
	sseRec := newStreamRecorder()
	sseDone := make(chan struct{})
	go func() {
		defer close(sseDone)
		handler.ServeHTTP(sseRec, sseReq)
	}()
	waitFor(t, func() bool {
		_, body := sseRec.snapshot()
		return strings.Contains(body, "event: status")
	})
	c.board.SetRouteHolder(board.Number, nil, &channel.RouteHolder{
		CLI: "codex", PID: 5678, CWD: "/another/secret/path", SessionID: "session-1",
	})
	_ = c.board.SendTyping(board.Number, nil)
	waitFor(t, func() bool {
		_, body := sseRec.snapshot()
		return strings.Contains(body, `"typing":true`)
	})
	sseCancel()
	<-sseDone
	_, sseBody := sseRec.snapshot()
	if strings.Contains(sseBody, sensitiveCWD) || strings.Contains(sseBody, "/another/secret/path") || strings.Contains(sseBody, `"holder"`) {
		t.Fatalf("guest SSE leaked holder/cwd: %s", sseBody)
	}

	// POST /close returns 403 for both editor and viewer guests.
	for _, token := range []string{editorShare.Token, viewerShare.Token} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, publicShareReq(http.MethodPost, "/board/plan/close", token, testPublicShareOrigin, nil))
		if rec.Code != http.StatusForbidden {
			t.Fatalf("guest POST /close = %d, want 403", rec.Code)
		}
	}

	// Viewer role gets 403 on POST /act, POST /file, POST /pencil/{id}/crop.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, publicShareReq(http.MethodPost, "/board/plan/act", viewerShare.Token, testPublicShareOrigin,
		strings.NewReader(`{"client_id":"v1","op":"comment","part":"1","text":"hi"}`)))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("viewer POST /act = %d, want 403", rec.Code)
	}

	fileReq := publicShareReq(http.MethodPost, "/board/plan/file", viewerShare.Token, testPublicShareOrigin, strings.NewReader("abc"))
	fileReq.Header.Set("X-Client-Id", "vf1")
	fileReq.Header.Set("X-Board-Part", "1")
	fileReq.Header.Set("X-File-Name", "note.txt")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, fileReq)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("viewer POST /file = %d, want 403", rec.Code)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, publicShareReq(http.MethodPost, "/board/plan/pencil/1/crop", viewerShare.Token, testPublicShareOrigin, bytes.NewReader(shareTestPNG)))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("viewer POST /pencil/1/crop = %d, want 403", rec.Code)
	}

	// Origin: null (sandboxed iframe) and foreign origins are rejected on guest writes.
	for _, badOrigin := range []string{"null", "https://evil.example.test"} {
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, publicShareReq(http.MethodPost, "/board/plan/act", editorShare.Token, badOrigin,
			strings.NewReader(`{"client_id":"o1","op":"comment","part":"1","text":"hi"}`)))
		if rec.Code != http.StatusForbidden {
			t.Fatalf("guest write with Origin %q = %d, want 403", badOrigin, rec.Code)
		}
	}
}

func TestPublicShareEditorMagicPencilCropAndLiveUpdate(t *testing.T) {
	c, host, _, handler := newPublicShareBoardTest(t)
	board := createBoard(t, c, "site")
	sendPage(t, c, board.Number, `<!doctype html><title>Shop</title><section id="pricing" data-c3-part="2"><h2>Pricing</h2></section>`, 0)

	share, err := c.CreateBoardShare("site", "Demo Guest", "editor", "ext-guest-42", 0)
	if err != nil {
		t.Fatal(err)
	}

	// Open SSE stream for guest editor.
	sseCtx, sseCancel := context.WithCancel(context.Background())
	defer sseCancel()
	sseReq := publicShareReq(http.MethodGet, "/board/site/events", share.Token, "", nil).WithContext(sseCtx)
	sseRec := newStreamRecorder()
	sseDone := make(chan struct{})
	go func() {
		defer close(sseDone)
		handler.ServeHTTP(sseRec, sseReq)
	}()
	waitFor(t, func() bool {
		_, body := sseRec.snapshot()
		return strings.Contains(body, "event: status")
	})

	// 1. Guest draws Magic Pencil selection.
	pencilBody := `{"client_id":"gp1","op":"pencil","part":"2","selection":{` +
		`"shape":"rectangle","points":[[10,20],[120,20],[120,90],[10,90]],` +
		`"viewport":{"width":390,"height":844},"scroll":{"x":0,"y":0},"document":{"width":390,"height":1200},` +
		`"elements":[{"selector":"#pricing > h2","tag":"h2","text":"Pricing","part":"2","box":{"x":12,"y":24,"width":100,"height":30},"coverage":0.9}]}}`
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, publicShareReq(http.MethodPost, "/board/site/act", share.Token, testPublicShareOrigin, strings.NewReader(pencilBody)))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("guest pencil POST /act = %d %s, want 202", rec.Code, rec.Body.String())
	}
	var pencilResp struct {
		ID int64 `json:"id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &pencilResp); err != nil || pencilResp.ID <= 0 {
		t.Fatalf("pencil resp = %s / %v", rec.Body.String(), err)
	}

	// 2. Guest uploads Magic Pencil crop and fetches it back via /media/{id}.
	cropReq := publicShareReq(http.MethodPost, fmt.Sprintf("/board/site/pencil/%d/crop", pencilResp.ID), share.Token, testPublicShareOrigin, bytes.NewReader(shareTestPNG))
	cropReq.Header.Set("Content-Type", "image/png")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, cropReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("guest crop upload = %d %s, want 200", rec.Code, rec.Body.String())
	}
	mediaRec := httptest.NewRecorder()
	handler.ServeHTTP(mediaRec, publicShareReq(http.MethodGet, fmt.Sprintf("/board/site/media/%d", pencilResp.ID), share.Token, "", nil))
	if mediaRec.Code != http.StatusOK || mediaRec.Header().Get("Content-Type") != "image/png" {
		t.Fatalf("guest GET /media = %d ct=%q", mediaRec.Code, mediaRec.Header().Get("Content-Type"))
	}

	// 3. Guest comments answering the pencil selection.
	commentBody := fmt.Sprintf(`{"client_id":"gc1","op":"comment","part":"2","ref":%d,"text":"make the heading blue"}`, pencilResp.ID)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, publicShareReq(http.MethodPost, "/board/site/act", share.Token, testPublicShareOrigin, strings.NewReader(commentBody)))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("guest comment POST /act = %d %s, want 202", rec.Code, rec.Body.String())
	}

	emitted := host.emittedSnapshot()
	if len(emitted) != 1 {
		t.Fatalf("emitted count = %d, want 1", len(emitted))
	}
	in := emitted[0]
	wantPrefix := fmt.Sprintf(`[board site · 2 · msg %d · guest "Demo Guest" · reply to msg %d `, in.MessageID, pencilResp.ID)
	if !strings.HasPrefix(in.Text, wantPrefix) || !strings.Contains(in.Text, "make the heading blue") || !strings.Contains(in.Text, pencilLinePrefix) {
		t.Fatalf("unexpected guest inbound text:\n%s", in.Text)
	}
	if in.Guest != "Demo Guest" || in.GuestShareID != share.ShareID || in.GuestSenderID != "ext-guest-42" {
		t.Fatalf("unexpected guest fields: Guest=%q ShareID=%q SenderID=%q", in.Guest, in.GuestShareID, in.GuestSenderID)
	}
	if in.Sender.UserID != 0 || in.Sender.Username != "ext-guest-42" {
		t.Fatalf("unexpected guest sender: %+v", in.Sender)
	}
	if len(in.Attachments) != 1 || in.Attachments[0].Kind != "photo" || !strings.HasPrefix(in.Attachments[0].Name, "magic-pencil-crop") {
		t.Fatalf("expected crop photo attachment, got %+v", in.Attachments)
	}

	// 4. Agent publishes rev 2 -> guest SSE receives page event and guest can fetch raw rev 2 via cap.
	sendPage(t, c, board.Number, `<!doctype html><title>Shop</title><section id="pricing" data-c3-part="2"><h2 style="color:blue">Pricing</h2></section>`, in.MessageID)
	waitFor(t, func() bool {
		_, body := sseRec.snapshot()
		return strings.Contains(body, "event: page") && strings.Contains(body, `"rev":2`)
	})

	stateRec := httptest.NewRecorder()
	handler.ServeHTTP(stateRec, publicShareReq(http.MethodGet, "/board/site/state", share.Token, "", nil))
	var view boardStateView
	if err := json.Unmarshal(stateRec.Body.Bytes(), &view); err != nil {
		t.Fatal(err)
	}
	rawRec := httptest.NewRecorder()
	handler.ServeHTTP(rawRec, httptest.NewRequest(http.MethodGet, "/board/site/page?cap="+view.Cap+"&rev=2&raw=1", nil))
	if rawRec.Code != http.StatusOK || !strings.Contains(rawRec.Body.String(), "color:blue") {
		t.Fatalf("guest raw rev 2 = %d %s", rawRec.Code, rawRec.Body.String())
	}

	// 5. Revoking the share immediately closes the guest's active SSE stream and invalidates cap!
	if err := c.RevokeBoardShare("site", share.ShareID); err != nil {
		t.Fatal(err)
	}
	select {
	case <-sseDone:
	case <-time.After(2 * time.Second):
		t.Fatal("active guest SSE stream was not closed on share revocation")
	}
	capAfterRevoke := httptest.NewRecorder()
	handler.ServeHTTP(capAfterRevoke, httptest.NewRequest(http.MethodGet, "/board/site/page?cap="+view.Cap, nil))
	if capAfterRevoke.Code != http.StatusForbidden {
		t.Fatalf("guest cap after revocation = %d, want 403", capAfterRevoke.Code)
	}
}

func TestPublicShareExpirationAndRealListenerLifecycle(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())

	now := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	host := newFakeBoardHost()
	webAddr := freeShareTestAddr(t)
	psBindAddr := freeShareTestAddr(t)
	host.webConfig = Config{
		Listen: webAddr,
		PublicShare: &mappings.WebPublicShareConfig{
			Listen:    psBindAddr,
			PublicURL: testPublicShareOrigin,
		},
	}
	c := New()
	c.now = func() time.Time { return now }
	c.heartbeatInterval = time.Hour
	c.board.assets = boardFixtures

	if err := c.Start(context.Background(), host); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = c.Stop() })
	if err := c.board.Start(context.Background(), host); err != nil {
		t.Fatalf("board.Start: %v", err)
	}
	t.Cleanup(func() { _ = c.board.Stop() })

	createBoard(t, c, "ttltest")
	share, err := c.CreateBoardShare("ttltest", "Expiring Guest", "editor", "", time.Hour)
	if err != nil {
		t.Fatal(err)
	}

	c.lifecycleMu.Lock()
	psAddr := c.publicShareListen
	c.lifecycleMu.Unlock()
	if psAddr == "" {
		t.Fatal("publicShareListen is empty after Start")
	}

	// Hit the real TCP public_share listener before expiry.
	req, _ := http.NewRequest(http.MethodGet, "http://"+psAddr+"/board/ttltest/state", nil)
	req.Header.Set(boardShareHeaderName, share.Token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("HTTP GET public_share: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("pre-expiry state = %d %s, want 200", resp.StatusCode, string(bodyBytes))
	}
	var view boardStateView
	if err := json.Unmarshal(bodyBytes, &view); err != nil {
		t.Fatal(err)
	}

	// Advance clock past TTL -> both state and page cap fail with 403.
	now = now.Add(time.Hour + time.Second)
	req, _ = http.NewRequest(http.MethodGet, "http://"+psAddr+"/board/ttltest/state", nil)
	req.Header.Set(boardShareHeaderName, share.Token)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("post-expiry state = %d, want 403", resp.StatusCode)
	}

	resp, err = http.Get("http://" + psAddr + "/board/ttltest/page?cap=" + view.Cap)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("post-expiry page cap = %d, want 403", resp.StatusCode)
	}
}

func TestBoardSandboxAllowsAppsWithoutSameOrigin(t *testing.T) {
	for _, want := range []string{
		"img-src data: blob:",
		"media-src data: blob:",
		"connect-src 'none'",
		"base-uri 'none'",
		"form-action 'none'",
		"frame-ancestors 'self'",
		"sandbox allow-scripts allow-forms allow-modals allow-popups allow-popups-to-escape-sandbox allow-downloads",
	} {
		if !strings.Contains(boardPageCSP, want) {
			t.Errorf("boardPageCSP missing %q: %s", want, boardPageCSP)
		}
	}
	if strings.Contains(boardPageCSP, "allow-same-origin") {
		t.Fatalf("boardPageCSP must NEVER contain allow-same-origin: %s", boardPageCSP)
	}
	sdk := readPage(t, "board-sdk.js")
	for _, want := range []string{`"localStorage"`, `"sessionStorage"`, "Object.defineProperty(window, storageName"} {
		if !strings.Contains(sdk, want) {
			t.Errorf("board-sdk.js missing storage shim piece %q", want)
		}
	}
}
