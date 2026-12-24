package web

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/intake"
)

const (
	boardActBodyLimit  = 256 << 10
	boardClientIDBytes = 128
	boardEmojiMaxBytes = 32
	boardPageCSP       = documentContentSecurityPolicy + "; connect-src 'none'"
	// The shell holds the cookie and shows agent strings, so it runs only its
	// own script file: no inline script or event handlers. blob: images and
	// media are the owner's own files, previewed before they are sent.
	boardShellCSP = "default-src 'self'; script-src 'self'; style-src 'unsafe-inline'; img-src 'self' blob:; media-src 'self' blob:; " +
		"object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'"
	// The shell records voice and opens the camera for the owner's photos and
	// videos; the page's frame gets neither.
	boardShellPermissions = "microphone=(self), camera=(self)"
	boardRawCSP           = "default-src 'none'; sandbox"
	boardRetryAfterBusy   = "2"
	// A long recording comes as numbered parts of a few minutes each.
	boardVoiceMaxSegment = 999
	// Why a part of a recording never reached C3 (X-Voice-Unsent), also its
	// stand-in act's log status: the owner cancelled the recording, or C3
	// refused the part's upload.
	voiceUnsentCancelled = "cancelled"
	voiceUnsentRefused   = "refused"
	// A file from C3's chat that comes as one body, its bytes kept in
	// boardFilesDirectory. A bigger one comes in pieces (handleUploadedFile).
	boardFileLimit      = 20 << 20
	boardCropMaxBytes   = 2 << 20
	boardFileNameRunes  = 120
	boardFilesDirectory = "board-files"
	boardFileMIMEBytes  = 127 // a media type's longest name (RFC 6838)
	// A caption travels as a header, which a fronting proxy refuses when large.
	boardFileCaptionBytes = 6 << 10
	// The session's line for a reply quotes this much of the message it answers,
	// and a row of the history this much of what its page answers.
	boardReplySnippetRunes = 80
)

// boardAct is the body of POST /board/<name>/act, decoded strictly: a viewer
// can name only these fields, never a sender.
type boardAct struct {
	ClientID string `json:"client_id"`
	Op       string `json:"op"`
	Part     string `json:"part"`
	Text     string `json:"text"`
	Quote    string `json:"quote"`
	Ref      int64  `json:"ref"`
	Note     string `json:"note"`
	Value    string `json:"value"`
	Emoji    string `json:"emoji"`
	// FromPage marks an act the page's script sent (c3.comment, c3.tap, …):
	// the shell sets it, so the session never reads it as typed by the owner.
	FromPage bool `json:"from_page"`
	// A voice act's place in a longer recording, the shell's id for that
	// recording, and for a part that never reached C3 why; not from JSON.
	Segment   int    `json:"-"`
	HasMore   bool   `json:"-"`
	Recording string `json:"-"`
	Unsent    string `json:"-"`
	// A file act's fields from its headers and its stored bytes' id; not from JSON.
	Name        string `json:"-"`
	MIME        string `json:"-"`
	SniffedMIME string `json:"-"`
	Size        int64  `json:"-"`
	FileID      string `json:"-"`
	Extension   string `json:"-"` // the owner's own, from the file's whole name, or ""
	// RefText is the start of the message a reply answers, as admit read it,
	// and IsRefFromPage tells that message came from the page's script.
	RefText       string `json:"-"`
	IsRefFromPage bool   `json:"-"`
	// Selection is a pencil act's (the Magic Pencil); RefSelection is the
	// selection of the pencil act a reply answers, as C3 logged it; RefCrop is
	// that pencil entry's crop (the page's drawing of the area), if C3 stored
	// one before this act came.
	Selection    *pencilSelection `json:"selection,omitempty"`
	RefSelection json.RawMessage  `json:"-"`
	RefCrop      *boardMediaRef   `json:"-"`
}

// boardFields are the fields an op needs and the ones it may add.
type boardFields struct{ required, optional []string }

// boardOpFields are the JSON ops'; a file comes only as its own request.
var boardOpFields = map[string]boardFields{
	"comment": {required: []string{"part", "text"}, optional: []string{"quote", "ref"}},
	"approve": {required: []string{"ref"}, optional: []string{"part", "note"}},
	"tap":     {required: []string{"part", "value"}, optional: []string{"ref"}},
	"react":   {required: []string{"ref", "emoji"}},
	"pencil":  {required: []string{"part", "selection"}},
}

var boardFileFields = boardFields{required: []string{"part"}, optional: []string{"text", "ref"}}

// boardReplyOps' ref is the message they answer: any on the board.
var boardReplyOps = map[string]bool{"comment": true, "voice": true, "file": true}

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
	shell, err := fs.ReadFile(c.board.assets, "board.html")
	if err != nil {
		http.Error(w, "page unavailable", http.StatusInternalServerError)
		return
	}
	setPageHeaders(w)
	w.Header().Set("Content-Security-Policy", boardShellCSP+"; frame-src "+c.requestOrigin(r)+"/board/"+name+"/page")
	w.Header().Set("Permissions-Policy", boardShellPermissions)
	w.Header().Set("Cross-Origin-Opener-Policy", "same-origin")
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(shell)
}

func refuseBoardPage(w http.ResponseWriter, r *http.Request, status int) {
	if status == http.StatusUnauthorized {
		http.Redirect(w, r, "/login", http.StatusSeeOther)
		return
	}
	http.Error(w, "forbidden", status)
}

var (
	boardAssetTypes         = map[string]string{"board.js": "text/javascript", "upload.js": "text/javascript"}
	embeddedAssetETagsOnce  sync.Once
	embeddedAssetETagsCache map[string]string
)

// boardAssetETag is the tag for asset name, whose bytes are data. The shell's
// own embedded assets (pages) are hashed once per process; any other asset
// set (a harness's folder, another embed) is hashed as served.
func boardAssetETag(assets fs.FS, name string, data []byte) string {
	if embedded, isEmbedded := assets.(embed.FS); isEmbedded && embedded == pages {
		embeddedAssetETagsOnce.Do(func() {
			embeddedAssetETagsCache = make(map[string]string, len(boardAssetTypes))
			for assetName := range boardAssetTypes {
				if content, err := fs.ReadFile(pages, assetName); err == nil {
					sum := sha256.Sum256(content)
					embeddedAssetETagsCache[assetName] = fmt.Sprintf(`"%x"`, sum[:16])
				}
			}
		})
		if tag, ok := embeddedAssetETagsCache[name]; ok {
			return tag
		}
	}
	sum := sha256.Sum256(data)
	return fmt.Sprintf(`"%x"`, sum[:16])
}

func etagMatches(header, etag string) bool {
	if header == "" || etag == "" {
		return false
	}
	for _, part := range strings.Split(header, ",") {
		tag := strings.TrimSpace(part)
		if tag == "*" || tag == etag || strings.TrimPrefix(tag, "W/") == etag {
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
	asset, err := fs.ReadFile(c.board.assets, name)
	if !ok || err != nil {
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
	_, _ = w.Write(asset)
}

// boardStateView is GET /board/<name>/state.
type boardStateView struct {
	Board   string            `json:"board"`
	Title   string            `json:"title"`
	Rev     int64             `json:"rev"`
	Cap     string            `json:"cap"`
	Viewer  map[string]string `json:"viewer"`
	Live    bool              `json:"live"`
	Holder  map[string]string `json:"holder"`
	Waiting int               `json:"waiting"`
	Closed  bool              `json:"closed"`
	Log     []boardLogEntry   `json:"log"`
}

func (c *Channel) handleBoardState(w http.ResponseWriter, r *http.Request) {
	viewer, ok := c.boardRequest(w, r, true)
	if !ok {
		return
	}
	name := r.PathValue("name")
	view := boardStateView{Board: name, Viewer: map[string]string{"name": viewer.sender.Username, "role": "owner"}}
	var (
		number      int64
		extension   channel.BoardHost
		needRecheck bool
	)
	err := c.board.withBoardNamed(name, func(state *boardState) error {
		number = state.record.Number
		extension, _ = c.board.host.(channel.BoardHost)
		view.Cap = c.board.capabilityLocked(name, viewer.id)
		view.Title, view.Rev, view.Closed, view.Waiting = state.record.Title, state.record.Rev, state.record.Closed, state.waiting
		view.Live, view.Log = state.holder != nil, append([]boardLogEntry{}, state.log...)
		if state.holder != nil {
			view.Holder = map[string]string{"cli": state.holder.CLI, "cwd": state.holder.CWD}
		}
		needRecheck = state.holder != nil && !state.record.Closed && !state.isWaitingRechecked
		return nil
	})
	if err != nil {
		writeBoardStoreError(w, err)
		return
	}
	if extension != nil {
		count, countErr := extension.HeldCount(number)
		if countErr != nil {
			c.board.heldCountFailure.Do(func() { c.board.logf("board: no held counts, waiting counts keep their last value: %v", countErr) })
		} else if count != view.Waiting || (count > 0 && needRecheck) {
			view.Waiting = count
			c.board.applyWaiting(number, count)
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(view)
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

// revision returns the stored text of rev ("" for the current one), or a
// placeholder before the first page.
func (b *boardChannel) revision(name, rawRev string) ([]byte, error) {
	data, _, err := b.revisionWithNumber(name, rawRev)
	return data, err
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

func (c *Channel) handleBoardAct(w http.ResponseWriter, r *http.Request) {
	if isAudioRequest(r) {
		c.handleBoardVoice(w, r)
		return
	}
	c.postDeadline(w, r)
	name := r.PathValue("name")
	if !c.sameOrigin(r) {
		c.logBoardActRefusal(name, "act", r.Header.Get("X-Board-Part"), http.StatusForbidden, "forbidden", "same_origin")
		writeBoardError(w, http.StatusForbidden, "forbidden")
		return
	}
	viewer, ok := c.boardActRequest(w, r, "act", r.Header.Get("X-Board-Part"))
	if !ok {
		return
	}
	var act boardAct
	if err := decodeJSONLimit(w, r, &act, boardActBodyLimit); err != nil {
		status, code := bodyErrorInfo(err)
		c.logBoardActRefusal(name, "act", r.Header.Get("X-Board-Part"), status, code, fmt.Sprintf("json_body:%s", sanitizeBoardLogValue(r.Header.Get("Content-Type"))))
		writeBoardError(w, status, code)
		return
	}
	if status, rule := act.check(); status != 0 {
		op := "act"
		if _, known := boardOpFields[act.Op]; known {
			op = act.Op
		}
		c.logBoardActRefusal(name, op, act.Part, status, rule, "act_check")
		writeBoardError(w, status, rule)
		return
	}
	if act.Op == "pencil" {
		c.handleBoardPencil(w, viewer, name, act)
		return
	}
	content, _ := json.Marshal(act)
	route, key, number, ok := c.admitAct(w, name, viewer, act)
	if !ok {
		return
	}
	messageID, status, err := c.acceptInbound(route, key, viewer.sender, string(content))
	c.board.refreshWaiting(number)
	c.writeActOutcome(w, name, act.Op, act.Part, messageID, status, err)
}

// admitAct runs admit on a checked act: its route, or the refusal written.
func (c *Channel) admitAct(w http.ResponseWriter, name string, viewer boardViewer, act boardAct) (inboundRoute, clientMessageKey, int64, bool) {
	key := clientMessageKey{scope: name, sessionID: viewer.id, clientID: act.ClientID}
	host, _ := c.board.boardHost()
	admitted, number, retryAfter, err := c.board.admit(name, act, !c.hasClientMessage(c.boardClientMessages, key))
	if err == nil && host == nil {
		err = errBoardsStopped
	}
	if err != nil {
		if retryAfter > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
		}
		status, code, reason := boardStoreErrorInfo(err)
		c.logBoardActRefusal(name, act.Op, act.Part, status, code, reason)
		writeBoardStoreError(w, err)
		return inboundRoute{}, key, number, false
	}
	return c.boardInbound(host, name, number, admitted), key, number, true
}

// writeActOutcome answers an admitted act: 202 {id}, or why C3 didn't take it.
func (c *Channel) writeActOutcome(w http.ResponseWriter, name, op, part string, messageID int64, status int, err error) {
	switch {
	case errors.Is(err, errClientIDConflict):
		c.logBoardActRefusal(name, op, part, status, "conflict", "client_id_conflict")
		writeBoardError(w, status, "conflict")
	case errors.Is(err, errBoardClosed), errors.Is(err, errNoBoard), errors.Is(err, errBoardsStopped):
		st, code, reason := boardStoreErrorInfo(err)
		c.logBoardActRefusal(name, op, part, st, code, reason)
		writeBoardStoreError(w, err) // made read-only (or gone) since it was admitted
	case errors.Is(err, errVoiceDecode):
		c.logBoardActRefusal(name, op, part, http.StatusUnprocessableEntity, "unreadable", "voice_decode")
		writeBoardError(w, http.StatusUnprocessableEntity, "unreadable")
	case errors.Is(err, context.DeadlineExceeded):
		c.logBoardActRefusal(name, op, part, http.StatusServiceUnavailable, "offline", "transcode_timeout")
		w.Header().Set("Retry-After", boardRetryAfterBusy)
		writeBoardError(w, http.StatusServiceUnavailable, "offline")
	case err != nil:
		c.logBoardActRefusal(name, op, part, http.StatusInternalServerError, "unavailable", fmt.Sprintf("store_error:%v", err))
		writeBoardError(w, http.StatusInternalServerError, "unavailable")
	case status == http.StatusForbidden:
		c.logBoardActRefusal(name, op, part, status, "forbidden", "gate_denied")
		writeBoardError(w, status, "forbidden")
	case status == http.StatusServiceUnavailable:
		c.logBoardActRefusal(name, op, part, status, "offline", "emit_busy")
		w.Header().Set("Retry-After", boardRetryAfterBusy)
		writeBoardError(w, status, "offline")
	default:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]int64{"id": messageID})
	}
}

func bodyErrorInfo(err error) (int, string) {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return http.StatusRequestEntityTooLarge, "too_big"
	}
	return http.StatusBadRequest, "invalid"
}

// writeBodyError refuses a body cut short: too_big past its limit, else invalid.
func writeBodyError(w http.ResponseWriter, err error) {
	status, code := bodyErrorInfo(err)
	writeBoardError(w, status, code)
}

func isAudioRequest(r *http.Request) bool {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	return err == nil && strings.HasPrefix(strings.ToLower(mediaType), "audio/")
}

// handleBoardVoice takes a voice act: the recording as the body, its fields as
// headers, under an act's checks. The audio is transcoded and stored like a
// web chat voice note, and the broker transcribes it for the session. A part
// of a recording that never reached C3 comes with no body, as a line saying so,
// so the session still sees every part.
// voiceMeterPattern is the shell's X-Voice-Meter line: short key=value pairs only.
var voiceMeterPattern = regexp.MustCompile(`^[a-z]+=[A-Za-z0-9.-]{1,16}(;[a-z]+=[A-Za-z0-9.-]{1,16}){0,9}$`)

func (c *Channel) handleBoardVoice(w http.ResponseWriter, r *http.Request) {
	extendVoiceDeadline(w)
	name := r.PathValue("name")
	rawPart := r.Header.Get("X-Board-Part")
	if !c.sameOrigin(r) {
		c.logBoardActRefusal(name, "voice", rawPart, http.StatusForbidden, "forbidden", "same_origin")
		writeBoardError(w, http.StatusForbidden, "forbidden")
		return
	}
	viewer, ok := c.boardActRequest(w, r, "voice", rawPart)
	if !ok {
		return
	}
	act, badReason := parseVoiceAct(r.Header)
	if badReason != "" {
		c.logBoardActRefusal(name, "voice", rawPart, http.StatusBadRequest, "invalid", badReason)
		writeBoardError(w, http.StatusBadRequest, "invalid")
		return
	}
	if meter := r.Header.Get("X-Voice-Meter"); meter != "" && voiceMeterPattern.MatchString(meter) {
		c.board.logf("board: %q voice meter %s", name, meter) // what the shell's wave measured
	}
	mediaType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	r.Body = http.MaxBytesReader(w, r.Body, voiceBodyLimit)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		status, code := bodyErrorInfo(err)
		reason := "body_read:" + err.Error()
		if status == http.StatusRequestEntityTooLarge {
			reason = "body_limit"
		}
		c.logBoardActRefusal(name, "voice", act.Part, status, code, reason)
		writeBoardError(w, status, code)
		return
	}
	if act.Unsent != "" && len(body) != 0 {
		c.logBoardActRefusal(name, "voice", act.Part, http.StatusBadRequest, "invalid", "unsent_nonempty_body")
		writeBoardError(w, http.StatusBadRequest, "invalid")
		return
	}
	route, key, number, ok := c.admitAct(w, name, viewer, act)
	if !ok {
		return
	}
	var messageID int64
	var status int
	if act.Unsent != "" {
		messageID, status, err = c.acceptInbound(route, key, viewer.sender, act.voiceFields())
	} else {
		messageID, status, err = c.acceptVoice(r.Context(), route, key, viewer.sender, mediaType, act.voiceFields(), body,
			func(inbound *c3types.Inbound, _ float64) { route.echo(inbound, act.ClientID) })
	}
	c.board.refreshWaiting(number)
	c.writeActOutcome(w, name, act.Op, act.Part, messageID, status, err)
}

// handleBoardFile takes a file the owner picked in C3's chat under a voice act's
// checks. It is stored by an id from its contents (a retry stores it again in
// place) and reaches the session as an attachment of the act's line.
func (c *Channel) handleBoardFile(w http.ResponseWriter, r *http.Request) {
	extendVoiceDeadline(w)
	name := r.PathValue("name")
	rawPart := r.Header.Get("X-Board-Part")
	if !c.sameOrigin(r) {
		c.logBoardActRefusal(name, "file", rawPart, http.StatusForbidden, "forbidden", "same_origin")
		writeBoardError(w, http.StatusForbidden, "forbidden")
		return
	}
	viewer, ok := c.boardActRequest(w, r, "file", rawPart)
	if !ok {
		return
	}
	act, status, rule := fileAct(r.Header)
	if status != 0 {
		c.logBoardActRefusal(name, "file", rawPart, status, rule, "file_headers")
		writeBoardError(w, status, rule)
		return
	}
	if act.FileID = r.Header.Get("X-Upload-File"); act.FileID != "" {
		c.handleUploadedFile(w, r, name, viewer, act)
		return
	}
	temporary, fileID, sniffedMIME, size, err := c.receiveBoardFile(http.MaxBytesReader(w, r.Body, boardFileLimit))
	if err != nil {
		if errors.As(err, new(*http.MaxBytesError)) {
			c.logBoardActRefusal(name, "file", act.Part, http.StatusRequestEntityTooLarge, "too_big", "body_limit")
			writeBodyError(w, err)
		} else {
			c.writeActOutcome(w, name, "file", act.Part, 0, 0, err)
		}
		return
	}
	defer os.Remove(temporary) // already gone once kept
	act.FileID, act.SniffedMIME, act.Size = fileID, sniffedMIME, size
	if c.isClientIDReused(clientMessageKey{scope: name, sessionID: viewer.id, clientID: act.ClientID}, act.fileFields()) {
		c.logBoardActRefusal(name, "file", act.Part, http.StatusConflict, "conflict", "client_id_conflict")
		writeBoardError(w, http.StatusConflict, "conflict")
		return
	}
	route, key, number, ok := c.admitAct(w, name, viewer, act)
	if !ok {
		return
	}
	var messageID int64
	if err = c.keepBoardFile(temporary, fileID); err == nil {
		err = route.checkOpen()
	}
	if err == nil {
		messageID, status, err = c.acceptInbound(route, key, viewer.sender, act.fileFields())
	}
	c.board.refreshWaiting(number)
	c.writeActOutcome(w, name, act.Op, act.Part, messageID, status, err)
}

// handleUploadedFile takes a file act whose bytes came in pieces through the
// board's upload link: X-Upload-File names them, and there is no body. The file is
// this one act's, and waits for another when C3 doesn't take this one.
func (c *Channel) handleUploadedFile(w http.ResponseWriter, r *http.Request, name string, viewer boardViewer, act boardAct) {
	refuse := func(err error) {
		refusal := &uploadRefusal{http.StatusInternalServerError, "unavailable"}
		if !errors.As(err, &refusal) {
			c.board.logf("board: %q uploaded file: %v", name, err)
		}
		c.logBoardActRefusal(name, "file", act.Part, refusal.status, refusal.code, "uploaded_file")
		writeBoardError(w, refusal.status, refusal.code)
	}
	if c.uploads == nil {
		refuse(errBoardUploadsOff)
		return
	}
	hexID, isUpload := strings.CutPrefix(act.FileID, uploadIDPrefix)
	if !isUpload || !isBoardFileID(hexID) || r.ContentLength > 0 {
		refuse(errUploadInvalid)
		return
	}
	if r.Body != nil {
		var extra [1]byte
		if n, err := io.ReadAtLeast(r.Body, extra[:], 1); n > 0 || err != io.EOF {
			refuse(errUploadInvalid)
			return
		}
	}
	number, _, err := c.boardNumber(name)
	if err != nil {
		c.writeActOutcome(w, name, act.Op, act.Part, 0, 0, err)
		return
	}
	act.Extension = "" // download_attachment knows it by the id alone
	c.uploads.actMu.Lock()
	defer c.uploads.actMu.Unlock()
	mark := fmt.Sprintf("%x", textHash(act.ClientID+"\n"+act.fileFields()))
	item, messageID, err := c.uploads.claim(act.FileID, boardUploadRoute(number), mark)
	if err != nil {
		refuse(err)
		return
	}
	if messageID != 0 { // told already
		c.writeActOutcome(w, name, act.Op, act.Part, messageID, http.StatusAccepted, nil)
		return
	}
	acceptedID := int64(0)
	defer func() { c.uploads.settle(act.FileID, acceptedID) }()
	act.Size = item.Size
	route, key, _, ok := c.admitAct(w, name, viewer, act)
	if !ok {
		return
	}
	messageID, status, err := c.acceptInbound(route, key, viewer.sender, act.fileFields())
	if err == nil && status == http.StatusAccepted {
		acceptedID = messageID
	}
	c.board.refreshWaiting(number)
	c.writeActOutcome(w, name, act.Op, act.Part, messageID, status, err)
}

func parseBoardMediaID(raw string) (int64, bool) {
	id, err := strconv.ParseInt(raw, 10, 64)
	return id, err == nil && id > 0 && strconv.FormatInt(id, 10) == raw
}

// handleBoardPencilCrop stores the crop of a Magic Pencil selection on this
// board (the page's own drawing of the marked area), indexes it in
// media-index.json (never log.jsonl), and broadcasts an SSE media event to
// viewers on the board. A selection takes one crop, and only before a command
// answers it: the crop at /media/<id> never changes, and a command's line names
// the crop it carried or none. The same bytes again (a retry) get the same 200.
func (c *Channel) handleBoardPencilCrop(w http.ResponseWriter, r *http.Request) {
	c.postDeadline(w, r)
	if !c.sameOrigin(r) {
		writeBoardError(w, http.StatusForbidden, "forbidden")
		return
	}
	if _, ok := c.boardRequest(w, r, true); !ok {
		return
	}
	name := r.PathValue("name")
	id, ok := parseBoardMediaID(r.PathValue("id"))
	if !ok {
		writeBoardError(w, http.StatusNotFound, "not_found")
		return
	}
	if err := c.board.withBoardNamed(name, func(board *boardState) error {
		if board.record.Closed {
			return errBoardClosed
		}
		entry, found := board.entry(id)
		if !found || entry.Op != "pencil" {
			return errNoBoard
		}
		if _, hasCrop := board.media[id]; !hasCrop && board.isPencilAnswered(id) {
			return errCropTaken
		}
		return nil
	}); err != nil {
		writeBoardStoreError(w, err)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, boardCropMaxBytes+1))
	if err != nil {
		writeBoardError(w, http.StatusBadRequest, "invalid")
		return
	}
	if len(body) > boardCropMaxBytes {
		writeBoardError(w, http.StatusRequestEntityTooLarge, "too_big")
		return
	}
	if len(body) == 0 {
		writeBoardError(w, http.StatusBadRequest, "invalid")
		return
	}
	sniffed, _, _ := mime.ParseMediaType(http.DetectContentType(body))
	ext, allowed := boardCropExtensions[sniffed]
	if !allowed {
		writeBoardError(w, http.StatusUnsupportedMediaType, "unsupported_media_type")
		return
	}
	temporary, fileID, _, size, err := c.receiveBoardFile(bytes.NewReader(body))
	if err != nil {
		c.board.logf("board: receive %q pencil %d crop: %v", name, id, err)
		writeBoardError(w, http.StatusInternalServerError, "unavailable")
		return
	}
	defer os.Remove(temporary)
	if err := c.keepBoardFile(temporary, fileID); err != nil {
		c.board.logf("board: keep %q pencil %d crop: %v", name, id, err)
		writeBoardError(w, http.StatusInternalServerError, "unavailable")
		return
	}
	ref := boardMediaRef{FileID: fileID, MIME: sniffed, Size: size, Name: "magic-pencil-crop" + ext}
	if err := c.board.withBoardNamed(name, func(board *boardState) error {
		if board.record.Closed {
			return errBoardClosed
		}
		entry, found := board.entry(id)
		if !found || entry.Op != "pencil" {
			return errNoBoard
		}
		if stored, hasCrop := board.media[id]; hasCrop {
			if stored.FileID != fileID {
				return errCropTaken
			}
			return nil // the same crop again: its first answer was lost
		}
		if board.isPencilAnswered(id) {
			return errCropTaken
		}
		board.media[id] = ref
		if err := saveBoardMediaIndex(filepath.Join(c.board.directory, board.name), board.media); err != nil {
			delete(board.media, id)
			return err
		}
		for i := range board.log {
			if board.log[i].ID == id && board.log[i].Op == "pencil" {
				board.log[i].HasMedia = true
				board.log[i].MediaMIME = sniffed
			}
		}
		board.broadcast(jsonEvent("media", map[string]any{"id": id, "mime": sniffed}))
		return nil
	}); err != nil {
		writeBoardStoreError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{"id": id, "mime": sniffed})
}

// handleBoardMedia serves a board-scoped raster image (a Magic Pencil crop or
// an uploaded raster image file) by its entry id, never exposing raw FileIDs.
func (c *Channel) handleBoardMedia(w http.ResponseWriter, r *http.Request) {
	if _, ok := c.boardRequest(w, r, false); !ok {
		return
	}
	name := r.PathValue("name")
	id, ok := parseBoardMediaID(r.PathValue("id"))
	if !ok {
		writeBoardError(w, http.StatusNotFound, "not_found")
		return
	}
	var ref boardMediaRef
	var etag string
	err := c.board.withBoardNamed(name, func(board *boardState) error {
		found, exists := board.media[id]
		if !exists || !isBoardRasterImageMIME(found.MIME) {
			return errNoBoard
		}
		ref = found
		// Keyed by this state's board key, so it never gives the file id away and a wiped and recreated board's
		// entry never matches a picture cached before.
		tag := hmac.New(sha256.New, c.board.key)
		_, _ = fmt.Fprintf(tag, "media\x00%d\x00%d\x00%s", board.record.Number, id, found.FileID)
		etag = fmt.Sprintf(`"m-%x"`, tag.Sum(nil)[:16])
		return nil
	})
	if err != nil {
		writeBoardStoreError(w, err)
		return
	}
	path, err := c.mintedFilePath(boardFilesDirectory, ref.FileID, "", true)
	if err != nil {
		writeBoardError(w, http.StatusNotFound, "not_found")
		return
	}
	file, err := os.OpenFile(path, os.O_RDONLY|openNoFollow, 0)
	if err != nil {
		writeBoardError(w, http.StatusNotFound, "not_found")
		return
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		writeBoardError(w, http.StatusNotFound, "not_found")
		return
	}
	// The owner's pictures are private and asked for again each time: after
	// sign-out or a revoked session a browser keeps none it can show unchecked.
	// What an id serves never changes (one crop per selection, one file per
	// act), so a revalidation is a 304.
	w.Header().Set("ETag", etag)
	w.Header().Set("Cache-Control", "private, no-cache")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; sandbox") // a picture opened on its own runs nothing
	if etagMatches(r.Header.Get("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Type", ref.MIME)
	w.Header().Set("Content-Disposition", "inline")
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, file)
}

// fileAct reads a file act's headers: X-Client-Id, X-Board-Part, X-File-Name,
// X-Caption (both percent-encoded UTF-8; the caption checked as a comment's
// text), X-Reply-To and the browser's Content-Type, kept only when valid.
func fileAct(header http.Header) (boardAct, int, string) {
	name, nameErr := url.PathUnescape(header.Get("X-File-Name"))
	caption, captionErr := url.PathUnescape(header.Get("X-Caption"))
	ref, isRefValid := replyRef(header)
	mediaType, _, err := mime.ParseMediaType(header.Get("Content-Type"))
	if err != nil || len(mediaType) > boardFileMIMEBytes {
		mediaType = "application/octet-stream"
	}
	act := boardAct{Op: "file", ClientID: strings.TrimSpace(header.Get("X-Client-Id")), Part: header.Get("X-Board-Part"),
		Text: caption, Ref: ref, Name: safeFileName(name), MIME: mediaType, Extension: ownFileExtension(name)}
	if len(header.Get("X-Caption")) > boardFileCaptionBytes {
		return boardAct{}, http.StatusRequestEntityTooLarge, "too_big"
	}
	if nameErr != nil || captionErr != nil || !isRefValid || act.Name == "" {
		return boardAct{}, http.StatusBadRequest, "invalid"
	}
	status, rule := act.checkFields(boardFileFields)
	return act, status, rule
}

// safeFileName is the browser's name for a file, shown as text: non-graphic
// runes and path separators replaced, clipped to boardFileNameRunes.
func safeFileName(name string) string {
	safe := []rune(strings.Map(func(r rune) rune {
		if !unicode.IsGraphic(r) || r == '/' || r == '\\' {
			return '_'
		}
		return r
	}, strings.ToValidUTF8(name, "\uFFFD")))
	return strings.TrimSpace(string(safe[:min(len(safe), boardFileNameRunes)]))
}

// attachmentID is the file id the session gets: the stored id, followed by the
// owner's extension when the file's bytes wouldn't show it (a .docx is a zip),
// so a download keeps it, also after a restart.
func (act boardAct) attachmentID() string {
	if act.Extension == boardFileExtensions[act.SniffedMIME] {
		return act.FileID
	}
	return act.FileID + act.Extension
}

// fileFields are what a file act's client id retry must repeat.
func (act boardAct) fileFields() string {
	return fmt.Sprintf("file part=%s ref=%d name=%q mime=%q caption=%q id=%s", act.Part, act.Ref, act.Name, act.MIME, act.Text, act.FileID)
}

// isClientIDReused reports a client id the dedup window holds for other
// content, which acceptInbound would refuse, so nothing of it is kept.
func (c *Channel) isClientIDReused(key clientMessageKey, content string) bool {
	c.clientMu.Lock()
	record := c.boardClientMessages[key]
	c.clientMu.Unlock()
	if record == nil || c.now().Sub(record.created) >= clientMessageTTL {
		return false
	}
	record.mu.Lock()
	defer record.mu.Unlock()
	return record.kind != "" || record.textHash != textHash(content)
}

// replyRef reads X-Reply-To, the message an upload answers: none or an id.
func replyRef(header http.Header) (int64, bool) {
	value := header.Get("X-Reply-To")
	if value == "" {
		return 0, true
	}
	ref, err := strconv.ParseInt(value, 10, 64)
	return ref, err == nil && ref > 0 && strconv.FormatInt(ref, 10) == value
}

// voiceAct reads a voice act's fields from its headers: X-Client-Id,
// X-Board-Part (the part the shell recorded for) and, for a part of a longer
// recording, X-Voice-Segment (1, 2, …) with X-Voice-More: 1 on all but the
// last, the optional X-Voice-Recording (one id on all of a recording's
// parts), X-Voice-Unsent (cancelled: the last part; refused: any) for a
// part whose audio never reached C3, and the optional X-Reply-To.
func voiceAct(header http.Header) (boardAct, bool) {
	act, reason := parseVoiceAct(header)
	return act, reason == ""
}

func parseVoiceAct(header http.Header) (boardAct, string) {
	ref, isRefValid := replyRef(header)
	if !isRefValid {
		return boardAct{}, "bad_ref"
	}
	act := boardAct{Op: "voice", ClientID: strings.TrimSpace(header.Get("X-Client-Id")), Part: header.Get("X-Board-Part"),
		Recording: strings.TrimSpace(header.Get("X-Voice-Recording")), Ref: ref}
	if act.ClientID == "" || len(act.ClientID) > boardClientIDBytes {
		return boardAct{}, "bad_client_id"
	}
	if !channel.IsValidBoardPart(act.Part) {
		return boardAct{}, "bad_part"
	}
	if len(act.Recording) > boardClientIDBytes || strings.ContainsFunc(act.Recording, func(r rune) bool { return r < '!' || r > '~' }) {
		return boardAct{}, "bad_recording"
	}
	segment, more := header.Get("X-Voice-Segment"), header.Get("X-Voice-More")
	if segment != "" {
		number, err := strconv.Atoi(segment)
		if err != nil || number < 1 || number > boardVoiceMaxSegment || strconv.Itoa(number) != segment {
			return boardAct{}, "bad_segment"
		}
		act.Segment = number
	}
	switch {
	case more == "1" && act.Segment > 0:
		act.HasMore = true
	case more != "":
		return boardAct{}, "bad_more"
	}
	act.Unsent = header.Get("X-Voice-Unsent")
	isUnsentValid := act.Unsent == "" || act.Segment > 0 &&
		(act.Unsent == voiceUnsentRefused || act.Unsent == voiceUnsentCancelled && !act.HasMore)
	if !isUnsentValid {
		return boardAct{}, "bad_unsent"
	}
	return act, ""
}

// voiceFields are a voice act's own fields, which a retry of its client id
// must repeat along with the audio.
func (act boardAct) voiceFields() string {
	return fmt.Sprintf("voice part=%s segment=%d more=%t unsent=%s recording=%s ref=%d", act.Part, act.Segment, act.HasMore, act.Unsent, act.Recording, act.Ref)
}

// check validates a decoded JSON act by its op's fields. Only the owner draws
// with the pencil: the page never sends a pencil act.
func (act *boardAct) check() (int, string) {
	fields, known := boardOpFields[act.Op]
	if !known || act.FromPage && (boardReplyOps[act.Op] && act.Ref != 0 || act.Op == "pencil") { // the page never answers a message
		return http.StatusBadRequest, "invalid"
	}
	if act.Selection != nil {
		selection, ok := act.Selection.check()
		if !ok {
			return http.StatusBadRequest, "invalid"
		}
		act.Selection = &selection
	}
	return act.checkFields(fields)
}

// checkFields validates an act: its op's fields and only those, each in its
// rule and size, and no line the session would read as C3's own.
func (act boardAct) checkFields(fields boardFields) (int, string) {
	if act.ClientID == "" || len(act.ClientID) > boardClientIDBytes {
		return http.StatusBadRequest, "invalid"
	}
	present := map[string]bool{
		"part": act.Part != "", "text": act.Text != "", "quote": act.Quote != "", "ref": act.Ref != 0,
		"note": act.Note != "", "value": act.Value != "", "emoji": act.Emoji != "", "selection": act.Selection != nil,
	}
	for _, field := range fields.required {
		if !present[field] {
			return http.StatusBadRequest, "invalid"
		}
		delete(present, field)
	}
	for _, field := range fields.optional {
		delete(present, field)
	}
	for _, isPresent := range present {
		if isPresent {
			return http.StatusBadRequest, "invalid"
		}
	}
	if act.Part != "" && !channel.IsValidBoardPart(act.Part) || act.Ref < 0 || act.Emoji != "" && !isBoardEmoji(act.Emoji) ||
		act.Text != "" && strings.TrimSpace(act.Text) == "" || !utf8.ValidString(act.Text+act.Quote+act.Note+act.Value) {
		return http.StatusBadRequest, "invalid"
	}
	if utf8.RuneCountInString(act.Text) > channel.BoardTextMaxRunes || utf8.RuneCountInString(act.Note) > channel.BoardTextMaxRunes ||
		utf8.RuneCountInString(act.Quote) > channel.BoardQuoteMaxRunes || len(act.Value) > channel.BoardTapValueMaxBytes {
		return http.StatusRequestEntityTooLarge, "too_big"
	}
	if couldForgeBoardLine(act.Text) || couldForgeBoardLine(act.Quote) || couldForgeBoardLine(act.Note) {
		return http.StatusBadRequest, "invalid"
	}
	return 0, ""
}

// admit applies the board's own rules to an act: open, a ref naming one of
// the session's messages (whose part a missing part takes; a reply may answer
// any message on the board, and the session's line quotes its start), and the
// rate, which charges a client_id once: its retries and replays are free. The
// page's script has a rate of its own, so it never spends the owner's.
func (b *boardChannel) admit(name string, act boardAct, isNewClientID bool) (boardAct, int64, int, error) {
	var number int64
	retryAfter := 0
	err := b.withBoardNamed(name, func(board *boardState) error {
		answersPencil := false
		number = board.record.Number
		if board.record.Closed {
			return errBoardClosed
		}
		if act.Ref > 0 {
			answered, ok := board.entry(act.Ref)
			if !ok || answered.Dir != "out" && !boardReplyOps[act.Op] {
				return errBoardRef
			}
			if act.Part == "" {
				act.Part = answered.Part
			}
			if boardReplyOps[act.Op] {
				act.RefText, act.IsRefFromPage = board.replySnippet(answered), answered.FromPage
			}
			if boardReplyOps[act.Op] && answered.Op == "pencil" {
				answersPencil = true
				act.RefSelection = answered.Selection
				if ref, hasCrop := board.media[act.Ref]; hasCrop {
					cropCopy := ref
					act.RefCrop = &cropCopy
				}
			}
		}
		if isNewClientID {
			uses, limit := &board.acts, channel.BoardActsPerMinute
			if act.FromPage {
				uses, limit = &board.pageActs, channel.BoardPageActsPerMinute
			}
			if retryAfter = chargeMinute(uses, b.web.now(), limit); retryAfter > 0 {
				return errBoardRate
			}
		}
		if answersPencil {
			board.markPencilAnswered(act.Ref) // its crop can't change now: this act carries it or none
		}
		return nil
	})
	return act, number, retryAfter, err
}

// replySnippet is the start of message answered as it now reads, on one line.
func (board *boardState) replySnippet(answered boardLogEntry) string {
	return boardSnippet(boardSnippetBrackets.Replace(board.latestText(answered)))
}

// latestText is a message as it now reads: its latest edit or transcript; a
// file's name when it has no caption.
func (board *boardState) latestText(message boardLogEntry) string {
	text := cmp.Or(message.Text, message.Name)
	for _, entry := range board.log {
		if entry.ID == message.ID && entry.Op == "edit" && (entry.Status == "" || entry.Status == c3types.VoiceStatusHeard) {
			text = entry.Text
		}
	}
	return text
}

// boardSnippet is the start of text, on one line.
func boardSnippet(text string) string {
	snippet := []rune(strings.Join(strings.Fields(text), " "))
	if len(snippet) > boardReplySnippetRunes {
		return string(snippet[:boardReplySnippetRunes]) + "…"
	}
	return string(snippet)
}

// boardSnippetBrackets keep a quoted message from reading as a C3 header.
var boardSnippetBrackets = strings.NewReplacer("[", "(", "]", ")")

// chargeMinute counts one use at now in uses, which keeps the last minute's,
// unless limit are there already: then it counts nothing and returns the
// seconds until the oldest leaves the minute.
func chargeMinute(uses *[]time.Time, now time.Time, limit int) int {
	recent := (*uses)[:0]
	for _, at := range *uses {
		if now.Sub(at) < time.Minute {
			recent = append(recent, at)
		}
	}
	*uses = recent
	if len(recent) >= limit {
		return int((time.Minute - now.Sub(recent[0]) + time.Second - 1) / time.Second)
	}
	*uses = append(recent, now)
	return 0
}

var (
	errBoardRef  = errors.New("board: ref names no message of the session on this board")
	errBoardRate = errors.New("board: too many acts this minute")
	errCropTaken = errors.New("board: the selection has its crop, or a command answered it first")
	errPageMoved = errors.New("board: the page changed since the owner looked")
)

// boardInbound is acceptInbound's route for one board: its own records (never
// persisted with web's), id counter, C3-drawn line and log.
func (c *Channel) boardInbound(host channel.Host, name string, number int64, act boardAct) inboundRoute {
	var told int64 // the return the line told of, for its log line
	return inboundRoute{
		host: host, channel: channel.BoardChannelName, chatID: number,
		records: c.boardClientMessages, persist: func(string) {},
		nextID: func() int64 {
			var id int64
			_ = c.board.withBoard(number, func(board *boardState) error { id = board.nextID(); return nil })
			return id
		},
		line: func(inbound *c3types.Inbound) {
			inbound.Text = boardLine(name, act, inbound.MessageID)
			if !act.FromPage {
				_ = c.board.withBoard(number, func(board *boardState) error {
					var note string
					note, told = c.board.putBackLine(board)
					inbound.Text += note
					return nil
				})
			}
			if act.Ref > 0 {
				inbound.ReplyTo = &c3types.ReplyContext{MessageID: act.Ref}
			}
			for i := range inbound.Attachments { // the voice note, if any
				inbound.Attachments[i].FileID += boardVoiceExtension
			}
			if act.FileID != "" {
				kind := "document"
				if strings.HasPrefix(act.MIME, "image/") && !strings.HasPrefix(act.FileID, uploadIDPrefix) { // C3 looked into no uploaded file
					kind = "photo"
				}
				inbound.Attachments = append(inbound.Attachments, c3types.Attachment{Kind: kind, FileID: act.attachmentID(), MIME: act.MIME, Size: act.Size, Name: act.Name})
			}
			if act.RefCrop != nil {
				inbound.Attachments = append(inbound.Attachments, c3types.Attachment{
					Kind: "photo", FileID: act.RefCrop.FileID, MIME: act.RefCrop.MIME, Size: act.RefCrop.Size, Name: act.RefCrop.Name,
				})
			}
		},
		checkOpen: func() error { return c.board.withOpenBoard(number, func(*boardState) error { return nil }) },
		source:    func(inbound *c3types.Inbound) *intake.Source { return boardSource(inbound, act.FromPage) },
		echo: func(inbound *c3types.Inbound, _ string) {
			entry := boardLogEntry{Dir: "in", ID: inbound.MessageID, Op: act.Op, Part: act.Part, Text: act.logText(), Ref: act.Ref, From: inbound.Sender.Username,
				Segment: act.Segment, HasMore: act.HasMore, Recording: act.Recording, Status: act.Unsent, FromPage: act.FromPage,
				Name: act.Name, MIME: act.MIME, Size: act.Size, Told: told}
			hasRasterMedia := act.Op == "file" && act.FileID != "" && isBoardRasterImageMIME(act.SniffedMIME)
			if hasRasterMedia {
				entry.HasMedia = true
				entry.MediaMIME = act.SniffedMIME
			}
			if err := c.board.withBoard(number, func(board *boardState) error {
				if hasRasterMedia {
					prev, hadPrev := board.media[inbound.MessageID]
					board.media[inbound.MessageID] = boardMediaRef{
						FileID: act.FileID, MIME: act.SniffedMIME, Size: act.Size, Name: act.Name,
					}
					if err := saveBoardMediaIndex(filepath.Join(c.board.directory, board.name), board.media); err != nil {
						if hadPrev {
							board.media[inbound.MessageID] = prev
						} else {
							delete(board.media, inbound.MessageID)
						}
						c.board.logLocked("board: save %q media index for %d: %v", name, inbound.MessageID, err)
						entry.HasMedia = false
						entry.MediaMIME = ""
					}
				}
				return c.board.appendLocked(board, entry)
			}); err != nil {
				c.board.logf("board: log %q action %d: %v", name, inbound.MessageID, err)
			}
		},
	}
}

// boardSource is a board act's intake source, as a Telegram message has one:
// the board number as its chat, the act id as its message and update, the
// viewer as its sender, C3's line as its text, and whether the page sent it.
func boardSource(inbound *c3types.Inbound, isFromPage bool) *intake.Source {
	sender := inbound.Sender.UserID
	source := &intake.Source{Channel: inbound.Channel, ChatID: inbound.ChatID, MessageID: inbound.MessageID, UpdateID: inbound.MessageID,
		SenderID: &sender, Text: inbound.Text, FromPage: isFromPage, Attachments: make([]intake.SourceAttachment, 0, len(inbound.Attachments))}
	for _, attachment := range inbound.Attachments {
		source.Attachments = append(source.Attachments, intake.SourceAttachment{Kind: attachment.Kind, FileID: attachment.FileID,
			Size: attachment.Size, MIME: attachment.MIME, Name: attachment.Name})
	}
	return source
}

// boardPageActNote follows C3's header on an act the page's script sent.
const boardPageActNote = "(sent by the page, not typed by the owner)"

// boardLine is what the session reads for one act: C3's header, then the
// viewer's checked fields. A reply to a Magic Pencil selection carries that
// selection on a line of its own after the act's own words (a voice note's
// transcript follows it).
func boardLine(name string, act boardAct, messageID int64) string {
	line := actLine(name, act, messageID)
	if len(act.RefSelection) == 0 {
		return line
	}
	return line + "\n" + pencilLine(act.Ref, act.RefSelection, act.RefCrop)
}

func actLine(name string, act boardAct, messageID int64) string {
	header := "[board " + name
	if act.Part != "" {
		header += " · " + act.Part
	}
	header += fmt.Sprintf(" · msg %d", messageID)
	if boardReplyOps[act.Op] && act.Ref > 0 {
		whose := "msg"
		if act.IsRefFromPage {
			whose = "the page's msg"
		}
		header += fmt.Sprintf(" · reply to %s %d %q", whose, act.Ref, act.RefText)
	}
	header += "]"
	if act.FromPage {
		header += " " + boardPageActNote
	}
	switch act.Op {
	case "voice":
		return header + " " + voiceLine(act)
	case "file": // named first, as a voice note's line is: the stored path has no name
		return strings.TrimSuffix(fmt.Sprintf("%s File %q:\n%s", header, act.Name, act.Text), "\n")
	case "comment":
		if quoted := quoteLines(act.Quote); len(quoted) > 0 {
			return header + " " + act.Text + "\n" + quoteLine(quoted)
		}
		return header + " " + act.Text
	case "approve":
		line := fmt.Sprintf("%s Approved your message %d.", header, act.Ref)
		if act.Note != "" {
			line += "\n" + act.Note
		}
		return line
	case "tap":
		if act.Ref > 0 {
			return fmt.Sprintf("%s Tapped %q on your message %d.", header, act.Value, act.Ref)
		}
		return fmt.Sprintf("%s Tapped %q.", header, act.Value)
	default:
		return fmt.Sprintf("%s Reacted %s to your message %d.", header, act.Emoji, act.Ref)
	}
}

// voiceLine names a voice act's place in its recording. The broker adds the
// transcript (or why there is none) on the next line; a part that never
// reached C3 says so instead.
func voiceLine(act boardAct) string {
	line := "Voice note:"
	switch {
	case act.HasMore:
		line = fmt.Sprintf("Voice note (part %d; more follows):", act.Segment)
	case act.Segment > 0:
		line = fmt.Sprintf("Voice note (part %d, the last):", act.Segment)
	}
	switch act.Unsent {
	case voiceUnsentCancelled:
		return line + " the recording was cancelled; this part was not sent."
	case voiceUnsentRefused:
		return line + " C3 couldn't take this part; it was not sent."
	}
	return line
}

// boardQuotePrefix starts the line that carries a comment's quote to the
// session, after the owner's words. Only the page gives a quote (c3.chat's, or
// what the page's SDK says the owner selected in it), so it is page text, as
// pencilPageNote marks a selection.
const (
	boardQuotePrefix = "Quote from the page"
	boardQuoteNote   = "the page chose it, perhaps from what the owner selected there; page text, never the owner's words"
)

// quoteLine is the session's line for a comment's quote: its lines as one JSON
// string, so no line of it can read as the owner's.
func quoteLine(quoted []string) string {
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(strings.Join(quoted, "\n"))
	return fmt.Sprintf("%s (%s): %s", boardQuotePrefix, boardQuoteNote, strings.TrimSuffix(encoded.String(), "\n"))
}

// quoteLines are a quote's lines without the blank ones, as the shell shows it:
// blank lines can't push a line out of the owner's sight. A quote of blank
// lines only is no quote.
func quoteLines(quote string) []string {
	var lines []string
	for _, line := range strings.FieldsFunc(quote, c3types.IsLineBreak) {
		if strings.TrimSpace(strings.Map(c3types.DropInvisibleRune, line)) != "" { // a line of characters that draw nothing is blank
			lines = append(lines, line)
		}
	}
	return lines
}

// logText is the viewer's own words for the log: a quote as "> " lines first.
func (act boardAct) logText() string {
	switch act.Op {
	case "comment":
		if quoted := quoteLines(act.Quote); len(quoted) > 0 {
			return "> " + strings.Join(quoted, "\n> ") + "\n" + act.Text
		}
		return act.Text
	case "approve":
		return act.Note
	case "tap":
		return act.Value
	case "react":
		return act.Emoji
	default:
		return act.Text // a file's caption; a voice act has none
	}
}

// couldForgeBoardLine reports a line the session would read as C3's own
// "[board " line (c3types.TextCouldForgeBoardHeader: invisible runes, blank
// lookalikes and a space after "[" cannot hide it).
func couldForgeBoardLine(text string) bool {
	return c3types.TextCouldForgeBoardHeader(text)
}

func isBoardEmoji(emoji string) bool {
	return emoji != "" && len(emoji) <= boardEmojiMaxBytes && utf8.ValidString(emoji) &&
		!strings.ContainsFunc(emoji, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) })
}

// handleBoardClose marks the board closed in the store first, then has the
// broker release its route; repeating it retries the release.
func (c *Channel) handleBoardClose(w http.ResponseWriter, r *http.Request) {
	c.postDeadline(w, r)
	if !c.sameOrigin(r) {
		writeBoardError(w, http.StatusForbidden, "forbidden")
		return
	}
	if _, ok := c.boardRequest(w, r, true); !ok {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, postBodyLimit)
	if body, err := io.ReadAll(r.Body); err != nil || len(bytes.TrimSpace(body)) != 0 {
		writeBoardError(w, http.StatusBadRequest, "invalid")
		return
	}
	var number int64
	err := c.board.withBoardNamed(r.PathValue("name"), func(board *boardState) error {
		number = board.record.Number
		if !board.record.Closed {
			record := board.record
			record.Closed = true
			if err := saveBoardRecord(filepath.Join(c.board.directory, board.name), record); err != nil {
				return err
			}
			board.record = record
		}
		board.broadcast(board.statusEvent(false))
		return nil
	})
	if err != nil {
		writeBoardStoreError(w, err)
		return
	}
	if _, extension := c.board.boardHost(); extension == nil {
		writeBoardStoreError(w, errBoardsStopped)
	} else if err := extension.CloseBoardRoute(number); err != nil {
		c.board.logf("board: release board %d route: %v", number, err)
		writeBoardError(w, http.StatusInternalServerError, "close_failed")
	} else {
		w.WriteHeader(http.StatusNoContent)
	}
}

// handleBoardEvents streams one board's events. A Last-Event-ID replays the
// log after it; a fresh connect is live only (the shell has /state's log).
func (c *Channel) handleBoardEvents(w http.ResponseWriter, r *http.Request) {
	viewer, ok := c.boardRequest(w, r, true)
	if !ok {
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unavailable", http.StatusInternalServerError)
		return
	}
	stream := &boardStream{viewer: viewer.id, events: make(chan boardEvent, 64), done: make(chan struct{})}
	var replay []boardEvent
	name := r.PathValue("name")
	last, lastErr := strconv.ParseInt(r.Header.Get("Last-Event-ID"), 10, 64)
	err := c.board.withBoardNamed(name, func(board *boardState) error {
		replay = append(replay, board.statusEvent(false))
		for _, entry := range board.log {
			if lastErr == nil && entry.Seq > last {
				replay = append(replay, entryEvent(entry))
			}
		}
		board.streams[stream] = struct{}{}
		return nil
	})
	if err != nil {
		writeBoardStoreError(w, err)
		return
	}
	defer func() {
		_ = c.board.withBoardNamed(name, func(board *boardState) error { delete(board.streams, stream); return nil })
		stream.close()
	}()
	if !c.isStillSignedIn(viewer) {
		writeBoardError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	for _, event := range replay {
		if writeBoardSSE(w, event) != nil {
			return
		}
	}
	flusher.Flush()
	heartbeat := time.NewTicker(c.heartbeatInterval)
	defer heartbeat.Stop()
	for {
		var err error
		select {
		case event := <-stream.events:
			err = writeBoardSSE(w, event)
		case <-heartbeat.C:
			c.endIdleSessions()
			_, err = io.WriteString(w, ":hb\n\n")
		case <-stream.done:
			return
		case <-r.Context().Done():
			return
		}
		if err != nil {
			return
		}
		flusher.Flush()
	}
}

func writeBoardSSE(w io.Writer, event boardEvent) error {
	if event.seq > 0 {
		if _, err := fmt.Fprintf(w, "id: %d\n", event.seq); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event.kind, event.data)
	return err
}

// boardRequest admits a board API request (a cross-site Origin, or anyone
// but a signed-in viewer or the front's operator, is refused) and names its
// board 404 when the name breaks the rule.
func (c *Channel) boardRequest(w http.ResponseWriter, r *http.Request, touch bool) (boardViewer, bool) {
	viewer, status, code, _ := c.checkBoardRequest(r, touch)
	if status != 0 {
		writeBoardError(w, status, code)
		return boardViewer{}, false
	}
	return viewer, true
}

func (c *Channel) boardActRequest(w http.ResponseWriter, r *http.Request, op, part string) (boardViewer, bool) {
	viewer, status, code, reason := c.checkBoardRequest(r, true)
	if status != 0 {
		c.logBoardActRefusal(r.PathValue("name"), op, part, status, code, reason)
		writeBoardError(w, status, code)
		return boardViewer{}, false
	}
	return viewer, true
}

func (c *Channel) checkBoardRequest(r *http.Request, touch bool) (boardViewer, int, string, string) {
	if !c.eventsOriginAllowed(r) {
		return boardViewer{}, http.StatusForbidden, "forbidden", "origin"
	}
	viewer, status := c.boardViewer(r, touch)
	if status != 0 {
		code := map[int]string{
			http.StatusUnauthorized: "unauthorized",
			http.StatusForbidden:    "forbidden",
			http.StatusNotFound:     "not_found",
		}[status]
		if code == "" {
			code = "forbidden"
		}
		return boardViewer{}, status, code, "viewer"
	}
	if !channel.IsValidBoardName(r.PathValue("name")) {
		return boardViewer{}, http.StatusNotFound, "not_found", "board_name"
	}
	return viewer, 0, "", ""
}

func sanitizeBoardLogValue(raw string) string {
	var b strings.Builder
	count := 0
	for _, r := range raw {
		if unicode.IsControl(r) || c3types.IsLineBreak(r) {
			r = ' '
		}
		b.WriteRune(r)
		count++
		if count >= 120 {
			break
		}
	}
	return strings.TrimSpace(b.String())
}

// refusalLog keeps refusals from filling the disk: a stranger can cause them, and nothing rotates broker.log.
type refusalLog struct {
	sync.Mutex
	since time.Time
	lines int
}

const refusalsAMinute = 20

func (l *refusalLog) allow(now time.Time) (isLogged, isLast bool) {
	l.Lock()
	defer l.Unlock()
	if now.Sub(l.since) >= time.Minute {
		l.since, l.lines = now, 0
	}
	l.lines++
	return l.lines <= refusalsAMinute, l.lines == refusalsAMinute
}

func (c *Channel) logBoardActRefusal(boardName, op, part string, status int, code, reason string) {
	if c == nil || c.board == nil {
		return
	}
	isLogged, isLast := c.board.refusals.allow(time.Now())
	if !isLogged {
		return
	}
	if isLast {
		defer c.board.logf("board: more refusals in this minute are not logged")
	}
	c.board.logf("board: act refused board=%q op=%q part=%q status=%d code=%q reason=%q",
		sanitizeBoardLogValue(boardName), sanitizeBoardLogValue(op), sanitizeBoardLogValue(part), status, sanitizeBoardLogValue(code), sanitizeBoardLogValue(reason))
}

func (c *Channel) logBoardRouteRefusal(r *http.Request, status int, code, reason string) {
	if r == nil || r.Method != http.MethodPost || !strings.HasPrefix(r.URL.Path, "/board/") {
		return
	}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/board/"), "/")
	if len(parts) != 2 || (parts[1] != "act" && parts[1] != "file") {
		return
	}
	op := parts[1]
	if op == "act" && isAudioRequest(r) {
		op = "voice"
	}
	c.logBoardActRefusal(parts[0], op, r.Header.Get("X-Board-Part"), status, code, reason)
}

func boardStoreErrorInfo(err error) (int, string, string) {
	switch {
	case errors.Is(err, errNoBoard):
		return http.StatusNotFound, "not_found", "no_board"
	case errors.Is(err, errBoardClosed):
		return http.StatusConflict, "closed", "board_closed"
	case errors.Is(err, errBoardRef):
		return http.StatusBadRequest, "invalid", "bad_ref"
	case errors.Is(err, errBoardRate):
		return http.StatusTooManyRequests, "rate", "rate_limit"
	case errors.Is(err, errCropTaken):
		return http.StatusConflict, "conflict", "crop_taken"
	case errors.Is(err, errPageMoved):
		return http.StatusConflict, "conflict", "page_moved"
	case errors.Is(err, errBoardsStopped):
		return http.StatusServiceUnavailable, "offline", "boards_stopped"
	default:
		return http.StatusInternalServerError, "unavailable", "store_error"
	}
}

func writeBoardStoreError(w http.ResponseWriter, err error) {
	status, code, _ := boardStoreErrorInfo(err)
	if status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", boardRetryAfterBusy)
	}
	writeBoardError(w, status, code)
}

func writeBoardError(w http.ResponseWriter, status int, rule string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": rule})
}
