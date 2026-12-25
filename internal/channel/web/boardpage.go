package web

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"html"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/Andrometiq/c3/internal/channel"
)

const (
	boardPageCSP = documentContentSecurityPolicy + "; connect-src 'none'"
	// The shell holds the cookie and shows agent strings, so it runs only its
	// own script file: no inline script or event handlers. blob: images and
	// media are the owner's own files, previewed before they are sent.
	boardShellCSP = "default-src 'self'; script-src 'self'; style-src 'unsafe-inline'; img-src 'self' blob:; media-src 'self' blob:; " +
		"object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'"
	// The shell records voice and opens the camera for the owner's photos and
	// videos; the page's frame gets neither.
	boardShellPermissions = "microphone=(self), camera=(self)"
	boardRawCSP           = "default-src 'none'; sandbox"
)

var boardLintRules = []struct {
	pattern *regexp.Regexp
	warning string
}{
	{regexp.MustCompile(`localStorage|sessionStorage`), "uses browser storage, which throws in a board frame"},
	{regexp.MustCompile(`\bfetch\(|XMLHttpRequest`), "makes network requests, which a board frame blocks"},
	{regexp.MustCompile(`(?i)\b(?:src|href)\s*=\s*["']?\s*https?://`), "loads or links an outside URL, which a board frame blocks"},
	{regexp.MustCompile(`(?i)<form\b`), "has a form, which a board frame cannot submit"},
	{regexp.MustCompile(`(?i)\btarget\s*=\s*["']?_blank`), "opens new windows, which a board frame cannot"},
	{regexp.MustCompile(`(?i)\bdata-c3-part\s*=\s*["']?page(?:["'\s/>]|$)`), `uses the part address "page", which C3 keeps for Magic Pencil selections outside parts`},
}

var (
	boardPagePrologue = regexp.MustCompile(`(?is)^\x{FEFF}?(?:\s|<!--.*?-->)*(?:<!doctype[^>]*>)?`)
	boardPageTitle    = regexp.MustCompile(`(?is)<title[^>]*>(.*?)</title>`)
)

func (c *Channel) handleBoardList(w http.ResponseWriter, r *http.Request) {
	if _, status := c.boardViewer(r, false); status != 0 {
		refuseBoardPage(w, r, status)
		return
	}
	var list strings.Builder
	for _, board := range c.board.Boards() {
		state := ""
		if board.IsClosed {
			state = " (closed)"
		}
		fmt.Fprintf(&list, "<li><a href=\"/board/%s\">%s</a>%s</li>", board.Name, board.Name, state)
	}
	setPageHeaders(w)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprintf(w, "<!doctype html><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width, initial-scale=1\"><title>Boards</title><h1>Boards</h1><ul>%s</ul>", list.String())
}

// handleBoardShell serves C3's shell, whose frame may load only this board's
// page and which no opener can reach.
func (c *Channel) handleBoardShell(w http.ResponseWriter, r *http.Request) {
	if _, status := c.boardViewer(r, false); status != 0 {
		refuseBoardPage(w, r, status)
		return
	}
	name := r.PathValue("name")
	if _, ok := c.board.BoardByName(name); !ok {
		http.NotFound(w, r)
		return
	}
	var (
		file  embeddedFile
		shell []byte
		err   error
	)
	useEmbedded := isEmbeddedPages(c.board.assets)
	if useEmbedded {
		var ok bool
		file, ok = embeddedFiles["board.html"]
		if !ok {
			err = fs.ErrNotExist
		}
	} else {
		shell, err = fs.ReadFile(c.board.assets, "board.html")
	}
	if err != nil {
		http.Error(w, "page unavailable", http.StatusInternalServerError)
		return
	}
	setPageHeaders(w)
	w.Header().Set("Content-Security-Policy", boardShellCSP+"; frame-src "+c.requestOrigin(r)+"/board/"+name+"/page")
	w.Header().Set("Permissions-Policy", boardShellPermissions)
	w.Header().Set("Cross-Origin-Opener-Policy", "same-origin")
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if useEmbedded {
		writeEmbeddedBody(w, r, http.StatusOK, file)
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(shell)))
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	_, _ = w.Write(shell)
}

func refuseBoardPage(w http.ResponseWriter, r *http.Request, status int) {
	if status == http.StatusUnauthorized {
		http.Redirect(w, r, "/login", http.StatusSeeOther)
		return
	}
	http.Error(w, "forbidden", status)
}

var boardAssetTypes = map[string]string{"board.js": "text/javascript", "upload.js": "text/javascript"}

// boardAssetETag is the tag for asset name, whose bytes are data. The shell's
// own embedded assets (pages) are hashed once per process; any other asset
// set (a harness's folder, another embed) is hashed as served.
func boardAssetETag(assets fs.FS, name string, data []byte) string {
	if isEmbeddedPages(assets) {
		if file, ok := embeddedFiles[name]; ok {
			return file.etag
		}
	}
	sum := sha256.Sum256(data)
	return fmt.Sprintf(`"%x"`, sum[:16])
}

func etagMatches(header, etag string) bool {
	if header == "" || etag == "" {
		return false
	}
	want := strings.TrimPrefix(etag, "W/")
	for _, part := range strings.Split(header, ",") {
		tag := strings.TrimSpace(part)
		if tag == "*" || tag == etag || (want != "" && strings.TrimPrefix(tag, "W/") == want) {
			return true
		}
	}
	return false
}

func (c *Channel) handleBoardAsset(w http.ResponseWriter, r *http.Request) {
	if _, status := c.boardViewer(r, false); status != 0 {
		http.Error(w, http.StatusText(status), status)
		return
	}
	name := strings.TrimPrefix(r.URL.Path, channel.BoardAssetPathPrefix)
	contentType, ok := boardAssetTypes[name]
	if !ok {
		http.NotFound(w, r)
		return
	}
	if isEmbeddedPages(c.board.assets) {
		serveCachedEmbedded(w, r, name, contentType)
		return
	}
	asset, err := fs.ReadFile(c.board.assets, name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	etag := boardAssetETag(c.board.assets, name, asset)
	w.Header().Set("ETag", etag)
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if etagMatches(r.Header.Get("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Length", strconv.Itoa(len(asset)))
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	_, _ = w.Write(asset)
}

// handleBoardPage needs the frame capability, never a cookie: a frame-started
// request may carry none. On the front the cap counts only on a request the
// front vouches for.
func (c *Channel) handleBoardPage(w http.ResponseWriter, r *http.Request) {
	name, query := r.PathValue("name"), r.URL.Query()
	if !c.board.isCapabilityValid(name, query.Get("cap"), c.capabilityViewers(r)) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	rawRev := query.Get("rev")
	page, rev, err := c.board.revisionWithNumber(name, rawRev)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	isRaw := query.Get("raw") == "1"
	var sdk []byte
	if !isRaw {
		if sdk, err = fs.ReadFile(c.board.assets, "board-sdk.js"); err != nil {
			c.board.logf("board: serve %q page: %v", name, err)
			http.Error(w, "page unavailable", http.StatusInternalServerError)
			return
		}
	}
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "no-referrer")
	// Closes what the CSP leaves open in Chrome 152+: preconnect, a blocked
	// navigation's TCP connection, WebRTC. On the 304 too, for cached pages.
	w.Header().Set("Connection-Allowlist", "()")
	if rawRev != "" && rev > 0 {
		// A stored revision never changes, but the SDK inlined into it does
		// with an upgrade, and a wiped and recreated board numbers its
		// revisions from 1 again: the ETag hashes the page's bytes (and the
		// SDK's, inlined), and the owner's browser asks again each time
		// (private, no-cache) instead of keeping the page for an hour.
		pageSum := sha256.Sum256(page)
		etag := fmt.Sprintf(`"board-rev-%d-raw-%x"`, rev, pageSum[:16])
		if !isRaw {
			both := sha256.New()
			both.Write(pageSum[:])
			both.Write(sdk)
			etag = fmt.Sprintf(`"board-rev-%d-%x"`, rev, both.Sum(nil)[:16])
		}
		w.Header().Set("ETag", etag)
		w.Header().Set("Cache-Control", "private, no-cache")
		if etagMatches(r.Header.Get("If-None-Match"), etag) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
	} else {
		w.Header().Set("Cache-Control", "no-store")
	}
	if isRaw {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Content-Security-Policy", boardRawCSP)
		_, _ = w.Write(page)
		return
	}
	page, err = inlineBoardSDK(page, sdk)
	if err != nil {
		c.board.logf("board: serve %q page: %v", name, err)
		http.Error(w, "page unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Content-Security-Policy", boardPageCSP)
	_, _ = w.Write(page)
}

func (b *boardChannel) revisionWithNumber(name, rawRev string) ([]byte, int64, error) {
	var path, placeholder string
	var resolvedRev int64
	err := b.withBoardNamed(name, func(board *boardState) error {
		rev := board.record.Rev
		if rawRev != "" {
			parsed, err := strconv.ParseInt(rawRev, 10, 64)
			if err != nil || parsed < 1 || parsed > rev {
				return errNoBoard
			}
			rev = parsed
		}
		resolvedRev = rev
		if rev == 0 {
			placeholder = "<!doctype html><meta charset=\"utf-8\"><title>" + html.EscapeString(board.record.Title) + "</title><p>No page yet: the session has not sent one.</p>"
		}
		path = boardRevisionPath(filepath.Join(b.directory, board.name), rev)
		return nil
	})
	if err != nil || placeholder != "" {
		return []byte(placeholder), resolvedRev, err
	}
	data, err := os.ReadFile(path)
	return data, resolvedRev, err
}

// inlineBoardSDK puts C3's SDK first: after any byte-order mark, comments and
// doctype, where the parser opens <head>, so it runs before the page's scripts.
func inlineBoardSDK(page, sdk []byte) ([]byte, error) {
	if bytes.Contains(bytes.ToLower(sdk), []byte("</script")) {
		return nil, errors.New("board SDK source contains </script")
	}
	offset := len(boardPagePrologue.Find(page))
	inlined := make([]byte, 0, len(page)+len(sdk)+len("<script></script>"))
	inlined = append(inlined, page[:offset]...)
	inlined = append(inlined, "<script>"...)
	inlined = append(inlined, sdk...)
	inlined = append(inlined, "</script>"...)
	return append(inlined, page[offset:]...), nil
}

// lintBoardPage names what will break in the sandboxed frame. It warns; the
// page is stored either way.
func lintBoardPage(page []byte) []string {
	var warnings []string
	for _, rule := range boardLintRules {
		if rule.pattern.Match(page) {
			warnings = append(warnings, rule.warning)
		}
	}
	return warnings
}

func pageTitle(page []byte, fallback string) string {
	match := boardPageTitle.FindSubmatch(page)
	if match == nil {
		return fallback
	}
	title := []rune(strings.TrimSpace(html.UnescapeString(string(match[1]))))
	if len(title) == 0 {
		return fallback
	}
	return string(title[:min(len(title), 200)])
}
