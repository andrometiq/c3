package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"

	"github.com/Andrometiq/c3/internal/c3types"
)

const (
	boardActBodyLimit = 256 << 10
	// A file from C3's chat that comes as one body, its bytes kept in
	// boardFilesDirectory. A bigger one comes in pieces (handleUploadedFile).
	boardFileLimit      = 20 << 20
	boardFilesDirectory = "board-files"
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

func (c *Channel) handleBoardAct(w http.ResponseWriter, r *http.Request) {
	if isAudioRequest(r) {
		c.handleBoardVoice(w, r)
		return
	}
	c.postDeadline(w, r)
	name := r.PathValue("name")
	if !c.sameOrigin(r) {
		c.logBoardActRefusal(name, "act", r.Header.Get("X-Board-Part"), http.StatusForbidden, "forbidden", "same_origin")
		writeJSONError(w, http.StatusForbidden, "forbidden")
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
		writeJSONError(w, status, code)
		return
	}
	if status, rule := act.check(); status != 0 {
		op := "act"
		if _, known := boardOpFields[act.Op]; known {
			op = act.Op
		}
		c.logBoardActRefusal(name, op, act.Part, status, rule, "act_check")
		writeJSONError(w, status, rule)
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
	messageID, status, err := c.acceptInbound(r.Context(), route, key, viewer.sender, string(content))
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
		writeJSONError(w, status, "conflict")
	case errors.Is(err, errBoardClosed), errors.Is(err, errNoBoard), errors.Is(err, errBoardsStopped):
		st, code, reason := boardStoreErrorInfo(err)
		c.logBoardActRefusal(name, op, part, st, code, reason)
		writeBoardStoreError(w, err) // made read-only (or gone) since it was admitted
	case errors.Is(err, errVoiceDecode):
		c.logBoardActRefusal(name, op, part, http.StatusUnprocessableEntity, "unreadable", "voice_decode")
		writeJSONError(w, http.StatusUnprocessableEntity, "unreadable")
	case errors.Is(err, context.DeadlineExceeded):
		c.logBoardActRefusal(name, op, part, http.StatusServiceUnavailable, "offline", "transcode_timeout")
		w.Header().Set("Retry-After", boardRetryAfterBusy)
		writeJSONError(w, http.StatusServiceUnavailable, "offline")
	case err != nil:
		c.logBoardActRefusal(name, op, part, http.StatusInternalServerError, "unavailable", fmt.Sprintf("store_error:%v", err))
		writeJSONError(w, http.StatusInternalServerError, "unavailable")
	case status == http.StatusForbidden:
		c.logBoardActRefusal(name, op, part, status, "forbidden", "gate_denied")
		writeJSONError(w, status, "forbidden")
	case status == http.StatusServiceUnavailable:
		c.logBoardActRefusal(name, op, part, status, "offline", "emit_busy")
		w.Header().Set("Retry-After", boardRetryAfterBusy)
		writeJSONError(w, status, "offline")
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
	writeJSONError(w, status, code)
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
		writeJSONError(w, http.StatusForbidden, "forbidden")
		return
	}
	viewer, ok := c.boardActRequest(w, r, "voice", rawPart)
	if !ok {
		return
	}
	act, badReason := parseVoiceAct(r.Header)
	if badReason != "" {
		c.logBoardActRefusal(name, "voice", rawPart, http.StatusBadRequest, "invalid", badReason)
		writeJSONError(w, http.StatusBadRequest, "invalid")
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
		writeJSONError(w, status, code)
		return
	}
	if act.Unsent != "" && len(body) != 0 {
		c.logBoardActRefusal(name, "voice", act.Part, http.StatusBadRequest, "invalid", "unsent_nonempty_body")
		writeJSONError(w, http.StatusBadRequest, "invalid")
		return
	}
	route, key, number, ok := c.admitAct(w, name, viewer, act)
	if !ok {
		return
	}
	var messageID int64
	var status int
	if act.Unsent != "" {
		messageID, status, err = c.acceptInbound(r.Context(), route, key, viewer.sender, act.voiceFields())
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
		writeJSONError(w, http.StatusForbidden, "forbidden")
		return
	}
	viewer, ok := c.boardActRequest(w, r, "file", rawPart)
	if !ok {
		return
	}
	act, status, rule := fileAct(r.Header)
	if status != 0 {
		c.logBoardActRefusal(name, "file", rawPart, status, rule, "file_headers")
		writeJSONError(w, status, rule)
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
		writeJSONError(w, http.StatusConflict, "conflict")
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
		messageID, status, err = c.acceptInbound(r.Context(), route, key, viewer.sender, act.fileFields())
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
		writeJSONError(w, refusal.status, refusal.code)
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
	fields := act.fileFields()
	mark := fmt.Sprintf("%x", textHash(act.ClientID+"\n"+fields))
	key := clientMessageKey{scope: name, sessionID: viewer.id, clientID: act.ClientID}
	fileID := act.FileID
	// Hold uploads.actMu only for fast local claim + admit + pending setup and
	// settle, never across broker waits. A second act targeting the same fileID
	// waits on that file's in-flight channel (bounded by emitWaitTimeout) so it
	// sees the settled outcome without blocking acts for other files or boards.
	var item uploadItem
	var messageID int64
	var waitCtx context.Context
	var cancelWait context.CancelFunc
	for {
		c.uploads.actMu.Lock()
		if pendingID, pending := c.lookupPendingClientMessage(c.boardClientMessages, key, "", textHash(fields), c.now()); pending != nil {
			c.uploads.actMu.Unlock()
			if cancelWait != nil {
				cancelWait()
			}
			emitCtx, cancel := withEmitWaitTimeout(r.Context())
			defer cancel()
			messageID, status, err := c.waitPending(emitCtx, pendingID, pending)
			c.board.refreshWaiting(number)
			c.writeActOutcome(w, name, act.Op, act.Part, messageID, status, err)
			return
		}
		if waitCh := c.uploads.inFlight[fileID]; waitCh != nil {
			c.uploads.actMu.Unlock()
			if waitCtx == nil {
				waitCtx, cancelWait = withEmitWaitTimeout(r.Context())
			}
			select {
			case <-waitCh:
				continue
			case <-waitCtx.Done():
				cancelWait()
				c.writeActOutcome(w, name, act.Op, act.Part, 0, http.StatusServiceUnavailable, nil)
				return
			}
		}
		item, messageID, err = c.uploads.claim(fileID, boardUploadRoute(number), mark)
		break
	}
	if cancelWait != nil {
		cancelWait()
	}
	if err != nil {
		c.uploads.actMu.Unlock()
		refuse(err)
		return
	}
	if messageID != 0 { // told already
		c.uploads.actMu.Unlock()
		c.writeActOutcome(w, name, act.Op, act.Part, messageID, http.StatusAccepted, nil)
		return
	}
	act.Size = item.Size
	now := c.now()
	route, key, _, ok := c.admitAct(w, name, viewer, act)
	if !ok {
		c.uploads.settle(fileID, 0)
		c.uploads.actMu.Unlock()
		return
	}
	attempt := c.beginClientMessage(route.records, key, "", textHash(fields), now, route.nextID)
	if !attempt.owner && attempt.pending == nil {
		if attempt.status == http.StatusAccepted {
			c.uploads.settle(fileID, attempt.messageID)
		} else {
			c.uploads.settle(fileID, 0)
		}
		c.uploads.actMu.Unlock()
		c.board.refreshWaiting(number)
		c.writeActOutcome(w, name, act.Op, act.Part, attempt.messageID, attempt.status, attempt.err)
		return
	}
	if !attempt.owner {
		c.uploads.actMu.Unlock()
		emitCtx, cancel := withEmitWaitTimeout(r.Context())
		defer cancel()
		messageID, status, err := c.waitPending(emitCtx, attempt.messageID, attempt.pending)
		c.board.refreshWaiting(number)
		c.writeActOutcome(w, name, act.Op, act.Part, messageID, status, err)
		return
	}
	inFlightDone := c.uploads.markActInFlightLocked(fileID)
	baseEcho := route.echo
	route.echo = func(inbound *c3types.Inbound, clientID string) {
		baseEcho(inbound, clientID)
		c.uploads.actMu.Lock()
		c.uploads.settle(fileID, inbound.MessageID)
		c.uploads.clearActInFlightLocked(fileID, inFlightDone)
		c.uploads.actMu.Unlock()
	}
	route.runFailed = func(resetPending func()) {
		c.uploads.actMu.Lock()
		c.uploads.settle(fileID, 0)
		resetPending()
		c.uploads.clearActInFlightLocked(fileID, inFlightDone)
		c.uploads.actMu.Unlock()
	}
	c.uploads.actMu.Unlock()

	messageID, status, err := c.runInboundAttempt(r.Context(), route, key, viewer.sender, fields, now, attempt)
	c.board.refreshWaiting(number)
	c.writeActOutcome(w, name, act.Op, act.Part, messageID, status, err)
}
