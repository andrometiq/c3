package web

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/channel"
)

// newRealAssetsTest is a started web+board+upload channel backed by the real
// embedded pages (pages embed.FS) so CSP, script serving and gzip compression
// are exercised against the files C3 actually ships.
func newRealAssetsTest(t *testing.T) (*Channel, *http.Cookie, string) {
	t.Helper()
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	host := newFakeBoardHost()
	c := startBoardChannel(t, host, func(c *Channel) {
		c.board.assets = pages
		c.uploads = c.openUploads(host)
	})
	if c.uploads == nil {
		t.Fatal("upload store failed to open")
	}
	createBoard(t, c, "plan")
	link, err := c.CreateUploadLink(channel.UploadRoute{Channel: Name, ChatID: 42})
	if err != nil {
		t.Fatal(err)
	}
	return c, loginCookie(t, c), strings.TrimPrefix(link.URL, c.baseURL)
}

func cspDirective(policy, name string) (string, bool) {
	for _, part := range strings.Split(policy, ";") {
		fields := strings.Fields(part)
		if len(fields) > 0 && strings.EqualFold(fields[0], name) {
			return strings.Join(fields[1:], " "), true
		}
	}
	return "", false
}

func hasVaryToken(header http.Header, token string) bool {
	for _, value := range header.Values("Vary") {
		for _, part := range strings.Split(value, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

func TestNoC3PageAllowsInlineScriptsAndAllScriptsAreServed(t *testing.T) {
	c, cookie, uploadPath := newRealAssetsTest(t)
	routes := c.routes()

	scriptTagRe := regexp.MustCompile(`(?is)<script\b([^>]*)>(.*?)</script>`)
	srcAttrRe := regexp.MustCompile(`(?i)\bsrc\s*=\s*"([^"]+)"`)
	styleBlockRe := regexp.MustCompile(`(?is)<style\b[^>]*>.*?</style>`)
	inlineEventRe := regexp.MustCompile(`(?i)<[^>]+\s+on[a-z]+\s*=`)

	pageCases := []struct {
		path       string
		cookie     *http.Cookie
		wantStatus int
	}{
		{"/", cookie, http.StatusOK},
		{"/login", nil, http.StatusOK},
		{"/auth", nil, http.StatusOK},
		{uploadPath, cookie, http.StatusOK},
		{"/upload/" + selectionID(9), cookie, http.StatusGone},
		{"/board", cookie, http.StatusOK},
		{"/board/plan", cookie, http.StatusOK},
	}

	seenScripts := map[string]bool{}
	for _, tc := range pageCases {
		w := httptest.NewRecorder()
		routes.ServeHTTP(w, request(http.MethodGet, tc.path, "", tc.cookie, false))
		if w.Code != tc.wantStatus {
			t.Fatalf("GET %s=%d, want %d", tc.path, w.Code, tc.wantStatus)
		}
		policy := w.Header().Get("Content-Security-Policy")
		scriptSrc, ok := cspDirective(policy, "script-src")
		if !ok {
			t.Fatalf("GET %s missing script-src in CSP %q", tc.path, policy)
		}
		tokens := strings.Fields(scriptSrc)
		if !slices.Contains(tokens, "'self'") {
			t.Errorf("GET %s script-src=%q, want 'self'", tc.path, scriptSrc)
		}
		for _, forbidden := range []string{"'unsafe-inline'", "'unsafe-eval'", "*"} {
			if slices.Contains(tokens, forbidden) {
				t.Errorf("GET %s script-src=%q must not allow %s", tc.path, scriptSrc, forbidden)
			}
		}
		body := w.Body.String()
		withoutStyles := styleBlockRe.ReplaceAllString(body, "")
		if match := inlineEventRe.FindString(withoutStyles); match != "" {
			t.Errorf("GET %s contains inline event handler %q", tc.path, match)
		}
		for _, match := range scriptTagRe.FindAllStringSubmatch(body, -1) {
			attrs, inner := match[1], strings.TrimSpace(match[2])
			srcMatch := srcAttrRe.FindStringSubmatch(attrs)
			if srcMatch == nil || inner != "" {
				t.Errorf("GET %s contains inline script tag <script%s>%s</script>", tc.path, attrs, inner)
				continue
			}
			src := srcMatch[1]
			seenScripts[src] = true
			sw := httptest.NewRecorder()
			routes.ServeHTTP(sw, request(http.MethodGet, src, "", tc.cookie, false))
			if sw.Code != http.StatusOK {
				t.Errorf("GET %s (named by %s)=%d, want 200", src, tc.path, sw.Code)
				continue
			}
			mediaType, _, err := mime.ParseMediaType(sw.Header().Get("Content-Type"))
			if err != nil || mediaType != "text/javascript" {
				t.Errorf("GET %s Content-Type=%q, want text/javascript", src, sw.Header().Get("Content-Type"))
			}
			if sw.Header().Get("X-Content-Type-Options") != "nosniff" || sw.Header().Get("Cache-Control") != "no-cache" || sw.Header().Get("ETag") == "" {
				t.Errorf("GET %s headers nosniff=%q cache=%q etag=%q", src, sw.Header().Get("X-Content-Type-Options"), sw.Header().Get("Cache-Control"), sw.Header().Get("ETag"))
			}
			if sw.Body.Len() == 0 {
				t.Errorf("GET %s returned empty body", src)
			}
		}
	}
	for _, want := range []string{"/web.js", "/login.js", "/auth.js", "/upload-page.js", "/board/assets/upload.js", "/board/assets/board.js"} {
		if !seenScripts[want] {
			t.Errorf("expected script %s to be referenced by C3's pages", want)
		}
	}

	// Authenticated scripts stay gated off the front; login/auth scripts work signed out.
	for _, path := range []string{"/web.js", "/upload-page.js", "/board/assets/board.js", "/board/assets/upload.js"} {
		w := httptest.NewRecorder()
		routes.ServeHTTP(w, request(http.MethodGet, path, "", nil, false))
		if w.Code != http.StatusUnauthorized {
			t.Errorf("unauthenticated GET %s=%d, want 401", path, w.Code)
		}
	}
	for _, path := range []string{"/login.js", "/auth.js"} {
		w := httptest.NewRecorder()
		routes.ServeHTTP(w, request(http.MethodGet, path, "", nil, false))
		if w.Code != http.StatusOK {
			t.Errorf("unauthenticated GET %s=%d, want 200", path, w.Code)
		}
	}

	// A boards-only front (local from) must not expose web.js even if called directly.
	fc, _, _ := newFrontTest(t)
	useLocalFrom(fc)
	for _, path := range []string{"/web.js", "/upload-page.js", "/login.js", "/auth.js"} {
		if w := serve(fc, frontRequest(http.MethodGet, path, "", "127.0.0.1", frontOperator)); w.Code != http.StatusNotFound {
			t.Errorf("boards-only front GET %s=%d, want 404", path, w.Code)
		}
	}
	direct := httptest.NewRecorder()
	fc.handleWebScript(direct, frontRequest(http.MethodGet, "/web.js", "", "127.0.0.1", frontOperator))
	if direct.Code != http.StatusNotFound {
		t.Errorf("boards-only front handleWebScript=%d, want 404", direct.Code)
	}
}

func TestEmbeddedFilesGzipDecodesIdenticallyAndExclusionsStayUncompressed(t *testing.T) {
	c, cookie, uploadPath := newRealAssetsTest(t)
	plan, _ := c.board.BoardByName("plan")
	sendPage(t, c, plan.Number, "<!doctype html><p>personal board page</p>", 0)
	capToken := boardStateOf(t, c, cookie, "plan").Cap
	docSource := writeDocumentSource(t, t.TempDir(), "secret.html", "<!doctype html><p>personal document</p>")
	docToken, _, err := c.storeDocument(docSource, "secret.html")
	if err != nil {
		t.Fatal(err)
	}
	routes := c.routes()

	compressedCases := []struct {
		path       string
		cookie     *http.Cookie
		wantStatus int
	}{
		{"/", cookie, http.StatusOK},
		{"/login", nil, http.StatusOK},
		{"/auth", nil, http.StatusOK},
		{uploadPath, cookie, http.StatusOK},
		{"/upload/" + selectionID(9), cookie, http.StatusGone},
		{"/board/plan", cookie, http.StatusOK},
		{"/web.js", cookie, http.StatusOK},
		{"/login.js", nil, http.StatusOK},
		{"/auth.js", nil, http.StatusOK},
		{"/upload-page.js", cookie, http.StatusOK},
		{"/board/assets/board.js", cookie, http.StatusOK},
		{"/board/assets/upload.js", cookie, http.StatusOK},
		{"/sw.js", nil, http.StatusOK},
		{"/manifest.webmanifest", nil, http.StatusOK},
		{"/icon.svg", nil, http.StatusOK},
	}

	for _, tc := range compressedCases {
		rawResp := httptest.NewRecorder()
		routes.ServeHTTP(rawResp, request(http.MethodGet, tc.path, "", tc.cookie, false))
		if rawResp.Code != tc.wantStatus {
			t.Fatalf("GET %s raw=%d, want %d", tc.path, rawResp.Code, tc.wantStatus)
		}
		if got := rawResp.Header().Get("Content-Encoding"); got != "" {
			t.Errorf("GET %s without Accept-Encoding had Content-Encoding=%q", tc.path, got)
		}
		if !hasVaryToken(rawResp.Header(), "Accept-Encoding") {
			t.Errorf("GET %s raw missing Vary: Accept-Encoding (got %v)", tc.path, rawResp.Header().Values("Vary"))
		}
		if got := rawResp.Header().Get("Content-Length"); got != strconv.Itoa(rawResp.Body.Len()) {
			t.Errorf("GET %s raw Content-Length=%q, want %d", tc.path, got, rawResp.Body.Len())
		}

		gzReq := request(http.MethodGet, tc.path, "", tc.cookie, false)
		gzReq.Header.Set("Accept-Encoding", "gzip, deflate, br")
		gzResp := httptest.NewRecorder()
		routes.ServeHTTP(gzResp, gzReq)
		if gzResp.Code != tc.wantStatus {
			t.Fatalf("GET %s gzip=%d, want %d", tc.path, gzResp.Code, tc.wantStatus)
		}
		if got := gzResp.Header().Get("Content-Encoding"); got != "gzip" {
			t.Fatalf("GET %s with Accept-Encoding: gzip had Content-Encoding=%q", tc.path, got)
		}
		if !hasVaryToken(gzResp.Header(), "Accept-Encoding") {
			t.Errorf("GET %s gzip missing Vary: Accept-Encoding", tc.path)
		}
		if got := gzResp.Header().Get("Content-Length"); got != strconv.Itoa(gzResp.Body.Len()) {
			t.Errorf("GET %s gzip Content-Length=%q, want %d", tc.path, got, gzResp.Body.Len())
		}
		if gzResp.Body.Len() >= rawResp.Body.Len() {
			t.Errorf("GET %s gzip len=%d not smaller than raw len=%d", tc.path, gzResp.Body.Len(), rawResp.Body.Len())
		}
		reader, err := gzip.NewReader(bytes.NewReader(gzResp.Body.Bytes()))
		if err != nil {
			t.Fatalf("GET %s gzip reader: %v", tc.path, err)
		}
		decoded, err := io.ReadAll(reader)
		closeErr := reader.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("GET %s gzip decode: %v / %v", tc.path, err, closeErr)
		}
		if !bytes.Equal(decoded, rawResp.Body.Bytes()) {
			t.Errorf("GET %s gzipped body decoded to different bytes (got %d, want %d)", tc.path, len(decoded), rawResp.Body.Len())
		}

		// gzip;q=0 refuses compression.
		q0Req := request(http.MethodGet, tc.path, "", tc.cookie, false)
		q0Req.Header.Set("Accept-Encoding", "gzip;q=0")
		q0Resp := httptest.NewRecorder()
		routes.ServeHTTP(q0Resp, q0Req)
		if q0Resp.Header().Get("Content-Encoding") != "" || !bytes.Equal(q0Resp.Body.Bytes(), rawResp.Body.Bytes()) {
			t.Errorf("GET %s with gzip;q=0 sent encoding=%q", tc.path, q0Resp.Header().Get("Content-Encoding"))
		}

		// HEAD matches GET headers and sends an empty body for both encodings.
		for _, accept := range []string{"", "gzip"} {
			headReq := request(http.MethodHead, tc.path, "", tc.cookie, false)
			wantResp := rawResp
			if accept != "" {
				headReq.Header.Set("Accept-Encoding", accept)
				wantResp = gzResp
			}
			headResp := httptest.NewRecorder()
			routes.ServeHTTP(headResp, headReq)
			if headResp.Code != tc.wantStatus || headResp.Body.Len() != 0 {
				t.Errorf("HEAD %s (%q)=%d len=%d, want %d empty", tc.path, accept, headResp.Code, headResp.Body.Len(), tc.wantStatus)
			}
			for _, hdr := range []string{"Content-Encoding", "Content-Length", "Content-Type", "ETag"} {
				if headResp.Header().Get(hdr) != wantResp.Header().Get(hdr) {
					t.Errorf("HEAD %s (%q) %s=%q, want %q", tc.path, accept, hdr, headResp.Header().Get(hdr), wantResp.Header().Get(hdr))
				}
			}
		}
	}

	// Pages with personal/secret content, API answers, binary assets, and SSE streams stay uncompressed.
	uncompressedCases := []struct {
		path   string
		cookie *http.Cookie
	}{
		{"/board", cookie},
		{"/board/plan/page?cap=" + capToken, nil},
		{"/files/" + docToken, cookie},
		{"/board/plan/state", cookie},
		{"/healthz", nil},
		{"/audio/unlock", cookie},
		{"/apple-touch-icon.png", nil},
		{"/icon-192.png", nil},
		{"/icon-512.png", nil},
	}
	for _, tc := range uncompressedCases {
		r := request(http.MethodGet, tc.path, "", tc.cookie, false)
		r.Header.Set("Accept-Encoding", "gzip")
		w := httptest.NewRecorder()
		routes.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("GET %s=%d, want 200", tc.path, w.Code)
		}
		if got := w.Header().Get("Content-Encoding"); got != "" {
			t.Errorf("GET %s must stay uncompressed, got Content-Encoding=%q", tc.path, got)
		}
	}

	// Event streams stay uncompressed.
	for _, path := range []string{"/events", "/board/plan/events"} {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		r := request(http.MethodGet, path, "", cookie, false).WithContext(ctx)
		r.Header.Set("Accept-Encoding", "gzip")
		w := newStreamRecorder()
		routes.ServeHTTP(w, r)
		if got := w.Header().Get("Content-Encoding"); got != "" {
			t.Errorf("SSE GET %s must stay uncompressed, got Content-Encoding=%q", path, got)
		}
	}
}

func TestEmbeddedScriptsIfNoneMatchAndHead(t *testing.T) {
	c, cookie, _ := newRealAssetsTest(t)
	routes := c.routes()

	for _, path := range []string{"/web.js", "/login.js", "/auth.js", "/upload-page.js", "/board/assets/board.js", "/board/assets/upload.js"} {
		rawResp := httptest.NewRecorder()
		routes.ServeHTTP(rawResp, request(http.MethodGet, path, "", cookie, false))
		rawTag := rawResp.Header().Get("ETag")

		gzReq := request(http.MethodGet, path, "", cookie, false)
		gzReq.Header.Set("Accept-Encoding", "gzip")
		gzResp := httptest.NewRecorder()
		routes.ServeHTTP(gzResp, gzReq)
		gzTag := gzResp.Header().Get("ETag")

		if rawTag == "" || gzTag == "" || rawTag == gzTag {
			t.Fatalf("%s ETags raw=%q gzip=%q, want distinct non-empty strong tags", path, rawTag, gzTag)
		}

		// Matching If-None-Match (strong, weak, list, wildcard) returns 304 for GET and HEAD.
		for _, tc := range []struct {
			name, method, accept, inm, wantTag string
		}{
			{"raw strong", http.MethodGet, "", rawTag, rawTag},
			{"raw weak", http.MethodGet, "", "W/" + rawTag, rawTag},
			{"raw head", http.MethodHead, "", rawTag, rawTag},
			{"gzip strong", http.MethodGet, "gzip", gzTag, gzTag},
			{"gzip weak", http.MethodGet, "gzip", "W/" + gzTag, gzTag},
			{"gzip list", http.MethodGet, "gzip", `"stale", ` + gzTag, gzTag},
			{"gzip wildcard", http.MethodGet, "gzip", "*", gzTag},
			{"gzip head", http.MethodHead, "gzip", gzTag, gzTag},
		} {
			r := request(tc.method, path, "", cookie, false)
			if tc.accept != "" {
				r.Header.Set("Accept-Encoding", tc.accept)
			}
			r.Header.Set("If-None-Match", tc.inm)
			w := httptest.NewRecorder()
			routes.ServeHTTP(w, r)
			if w.Code != http.StatusNotModified || w.Body.Len() != 0 {
				t.Errorf("%s %s (%s)=%d len=%d, want 304 empty", tc.method, path, tc.name, w.Code, w.Body.Len())
			}
			if w.Header().Get("ETag") != tc.wantTag || w.Header().Get("Cache-Control") != "no-cache" || !hasVaryToken(w.Header(), "Accept-Encoding") {
				t.Errorf("%s %s (%s) 304 headers etag=%q cache=%q vary=%v", tc.method, path, tc.name, w.Header().Get("ETag"), w.Header().Get("Cache-Control"), w.Header().Values("Vary"))
			}
		}

		// A tag from the other representation (or a stale tag) must not match.
		for _, tc := range []struct {
			name, accept, inm, wantEnc, wantTag string
		}{
			{"gzip with raw tag", "gzip", rawTag, "gzip", gzTag},
			{"raw with gzip tag", "", gzTag, "", rawTag},
			{"gzip with stale tag", "gzip", `"stale"`, "gzip", gzTag},
		} {
			r := request(http.MethodGet, path, "", cookie, false)
			if tc.accept != "" {
				r.Header.Set("Accept-Encoding", tc.accept)
			}
			r.Header.Set("If-None-Match", tc.inm)
			w := httptest.NewRecorder()
			routes.ServeHTTP(w, r)
			if w.Code != http.StatusOK || w.Header().Get("Content-Encoding") != tc.wantEnc || w.Header().Get("ETag") != tc.wantTag {
				t.Errorf("GET %s (%s)=%d enc=%q etag=%q, want 200 %q %q", path, tc.name, w.Code, w.Header().Get("Content-Encoding"), w.Header().Get("ETag"), tc.wantEnc, tc.wantTag)
			}
		}
	}
}

func TestAcceptsGzip(t *testing.T) {
	for _, tc := range []struct {
		headers []string
		want    bool
	}{
		{nil, false},
		{[]string{""}, false},
		{[]string{"gzip"}, true},
		{[]string{"GZIP"}, true},
		{[]string{"x-gzip"}, true},
		{[]string{"br, gzip;q=0.8"}, true},
		{[]string{"gzip;q=1.0"}, true},
		{[]string{"gzip;q=0"}, false},
		{[]string{"gzip; q=0.000"}, false},
		{[]string{"gzip;q=0, *;q=1"}, false},
		{[]string{"gzip;q=bad"}, false},
		{[]string{"gzip;q=NaN"}, false},
		{[]string{"gzip;q=2"}, false},
		{[]string{"br, deflate"}, false},
		{[]string{"notgzip"}, false},
		{[]string{"deflate", "gzip"}, true},
	} {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		for _, h := range tc.headers {
			r.Header.Add("Accept-Encoding", h)
		}
		if got := acceptsGzip(r); got != tc.want {
			t.Errorf("acceptsGzip(%q)=%v, want %v", tc.headers, got, tc.want)
		}
	}
}
