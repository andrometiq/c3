package web

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/mappings"
)

func TestUploadPageNeedsASignInAndReturnsToTheLink(t *testing.T) {
	u := newUploadTest(t, false)
	ask := func(path string) (*http.Response, string) {
		u.server.Client().CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		return u.send("GET", path, nil)
	}
	if response, page := ask(u.link); response.StatusCode != http.StatusOK || !strings.Contains(page, "Choose files") || strings.Contains(page, "<body data-expired>") ||
		response.Header.Get("Content-Security-Policy") == "" {
		t.Fatalf("the page: %d", response.StatusCode)
	}
	if response, page := ask("/upload/" + selectionID(1)); response.StatusCode != http.StatusGone || !strings.Contains(page, "<body data-expired>") {
		t.Fatalf("an unknown link: %d", response.StatusCode)
	}
	u.cookie = &http.Cookie{Name: sessionCookieName, Value: "someone-else"}
	if response, _ := ask(u.link); response.StatusCode != http.StatusSeeOther || response.Header.Get("Location") != "/login?next="+u.link {
		t.Fatalf("signed out: %d to %q", response.StatusCode, response.Header.Get("Location"))
	}
	if response, _ := ask("/upload/%2F%2Felsewhere.example.test"); response.Header.Get("Location") != "/login" {
		t.Fatalf("a path that is no link returns to %q", response.Header.Get("Location"))
	}
	// Both sign-in scripts follow only a path that is an upload link.
	for _, name := range []string{"login.js", "auth.js"} {
		script, err := pages.ReadFile(name)
		if err != nil || !strings.Contains(string(script), `/^\/upload\/[0-9a-f]{32}$/`) {
			t.Errorf("%s doesn't check where it returns to", name)
		}
	}
}

// The web chat shows the page in a frame; no other page may be framed, and no
// other site may frame this one.
func TestUploadPageAloneMayBeFramedByTheChat(t *testing.T) {
	u := newUploadTest(t, false)
	for path, ancestors := range map[string][2]string{u.link: {"SAMEORIGIN", "'self'"}, "/upload/" + selectionID(1): {"SAMEORIGIN", "'self'"},
		"/": {"DENY", "'none'"}, "/login": {"DENY", "'none'"}} {
		response, _ := u.send("GET", path, nil)
		if options, policy := response.Header.Get("X-Frame-Options"), response.Header.Get("Content-Security-Policy"); options != ancestors[0] ||
			!strings.Contains(policy, "frame-ancestors "+ancestors[1]+";") || !strings.Contains(policy, "default-src 'self';") {
			t.Errorf("%s: %q, %q", path, options, policy)
		}
	}
}

// TestUploadBrowserHarness serves the real upload routes for a browser driver
// (scripts/board/check-upload.mjs), the web chat with them, and a fake broker that
// delivers at once and writes down what the session would fetch.
func TestUploadBrowserHarness(t *testing.T) {
	infoPath := os.Getenv("C3_UPLOAD_HARNESS")
	if infoPath == "" {
		t.Skip("set C3_UPLOAD_HARNESS to an info file path to serve the upload page for a browser driver")
	}
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	c, host, _ := newHandlerChannel()
	c.stateDirectory = t.TempDir()
	c.cfg.Upload = mappings.WebUpload{MaxFileMB: 30}
	if c.uploads = c.openUploads(host); c.uploads == nil {
		t.Fatal(host.logText())
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c.allowedOrigin = map[string]bool{os.Getenv("C3_UPLOAD_HARNESS_ORIGIN"): true}
	routes := c.routes()
	var isLimited atomic.Bool
	server := &http.Server{ReadHeaderTimeout: 10 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isLimited.Load() && r.ContentLength > 1<<20 {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		routes.ServeHTTP(w, r)
	})}
	go server.Serve(listener)
	defer server.Close()

	link, err := c.CreateUploadLink(channel.UploadRoute{Channel: "telegram", ChatID: 1})
	if err != nil {
		t.Fatal(err)
	}
	signIn, err := c.MintLoginLink(42)
	if err != nil {
		t.Fatal(err)
	}
	_, token, _ := strings.Cut(signIn, "#")
	info, _ := json.Marshal(map[string]any{
		"port": listener.Addr().(*net.TCPAddr).Port, "link": strings.TrimPrefix(link.URL, c.baseURL), "token": token,
		"deliveries": infoPath + ".deliveries", "control": infoPath + ".control",
	})
	if err := os.WriteFile(infoPath, info, 0o600); err != nil {
		t.Fatal(err)
	}
	seconds, err := strconv.Atoi(os.Getenv("C3_UPLOAD_HARNESS_SECONDS"))
	if err != nil || seconds <= 0 {
		seconds = 300
	}
	for deadline := time.Now().Add(time.Duration(seconds) * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if _, err := os.Stat(infoPath); err != nil {
			return
		}
		if os.Remove(infoPath+".control") == nil {
			isLimited.Store(true)
		}
		deliveries, _ := c.SweepUploads()
		for _, delivery := range deliveries {
			if _, err := c.AnnounceUpload(delivery.ID, 55, "📎 "+delivery.Files[0].Name); err != nil {
				t.Fatal(err)
			}
			if err := c.FinishUpload(delivery.ID); err != nil {
				t.Fatal(err)
			}
			recordHarnessDelivery(t, c, infoPath+".deliveries", delivery)
		}
	}
}

func recordHarnessDelivery(t *testing.T, c *Channel, logPath string, delivery channel.UploadDelivery) {
	type entry struct {
		Name    string  `json:"name"`
		Size    int64   `json:"size"`
		SHA256  string  `json:"sha256"`
		Entries []entry `json:"entries,omitempty"`
	}
	var files []entry
	for _, file := range delivery.Files {
		path, err := c.FetchUpload(file.ID)
		if err != nil {
			t.Fatal(err)
		}
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		_ = os.Remove(path) // the check's files add up, and /tmp is often memory
		recorded := entry{Name: file.Name, Size: file.Size, SHA256: harnessHash(content)}
		if archive, err := zip.NewReader(bytes.NewReader(content), int64(len(content))); err == nil {
			for _, member := range archive.File {
				source, err := member.Open()
				if err != nil {
					t.Fatal(err)
				}
				inside, err := io.ReadAll(source)
				if err != nil {
					t.Fatal(err)
				}
				recorded.Entries = append(recorded.Entries, entry{Name: member.Name, Size: int64(len(inside)), SHA256: harnessHash(inside)})
			}
		}
		files = append(files, recorded)
	}
	line, _ := json.Marshal(map[string]any{"files": files, "received": delivery.Received, "missing": delivery.Missing})
	log, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	if _, err := log.Write(append(line, '\n')); err != nil {
		t.Fatal(err)
	}
}

func harnessHash(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}
