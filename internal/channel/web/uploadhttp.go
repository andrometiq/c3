package web

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

// The upload routes. An upload is resumed the way tus does it: HEAD tells the
// offset C3 has, PATCH appends a piece there, and a wrong offset is answered
// with the right one, so a lost or repeated piece never harms the file.

const uploadRegisterLimit = 2 << 20 // uploadMaxFiles names and fingerprints

// openUploads opens the upload store. Without it the rest of the web channel
// still works, and every upload route answers that uploads are off.
func (c *Channel) openUploads(host channel.Host) *uploadStore {
	directory, err := c.ensurePrivateDirectory(uploadsDirectory)
	if err == nil {
		var store *uploadStore
		if store, err = openUploadStore(directory, c.cfg.Upload, c.now, host.Logf); err == nil {
			return store
		}
	}
	host.Logf("web: uploads are off: %v", err)
	return nil
}

// admitUpload checks an upload request: C3's sign-in or the front, for a write
// (isWrite) this site's own page, and that the link is one for this address.
func (c *Channel) admitUpload(w http.ResponseWriter, r *http.Request, isWrite bool) (boardViewer, bool) {
	viewer, status := c.boardViewer(r, true)
	if status == 0 && (isWrite && !c.sameOrigin(r) || !c.eventsOriginAllowed(r)) {
		status = http.StatusForbidden
	}
	code := "forbidden"
	if status == http.StatusUnauthorized {
		code = "unauthorized"
	}
	if status == 0 && c.uploads == nil {
		status, code = http.StatusServiceUnavailable, "offline"
		if r.PathValue("name") != "" {
			status, code = errBoardUploadsOff.status, errBoardUploadsOff.code
		}
	}
	if status != 0 {
		c.writeUploadError(w, &uploadRefusal{status, code})
		return boardViewer{}, false
	}
	if link := r.PathValue("link"); link != "" {
		if err := c.checkUploadPlace(r, link); err != nil {
			c.writeUploadError(w, err)
			return boardViewer{}, false
		}
	}
	return viewer, true
}

// checkUploadPlace: a board's link works under that board only, where a page made
// read-only takes no more bytes, and every other link under /upload only.
func (c *Channel) checkUploadPlace(r *http.Request, link string) error {
	route := c.uploads.routeOf(link)
	name := r.PathValue("name")
	if name == "" {
		if route.Channel == channel.BoardChannelName {
			return errUploadLink
		}
		return nil
	}
	number, isClosed, err := c.boardNumber(name)
	if errors.Is(err, errBoardsStopped) {
		return errUploadsStopped // C3 is starting or stopping: the page tries again
	}
	if err != nil || route != boardUploadRoute(number) {
		return errUploadLink
	}
	if isClosed && (r.Method == http.MethodPost || r.Method == http.MethodPatch) {
		return errUploadClosed
	}
	return nil
}

func boardUploadRoute(number int64) channel.UploadRoute {
	return channel.UploadRoute{Channel: channel.BoardChannelName, ChatID: number}
}

func (c *Channel) boardNumber(name string) (number int64, isClosed bool, err error) {
	err = c.board.withBoardNamed(name, func(board *boardState) error {
		number, isClosed = board.record.Number, board.record.Closed
		return nil
	})
	return number, isClosed, err
}

// writeUploadError names the refusal in the body, and in a header for HEAD.
func (c *Channel) writeUploadError(w http.ResponseWriter, err error) {
	refusal := &uploadRefusal{http.StatusInternalServerError, "unavailable"}
	if !errors.As(err, &refusal) {
		c.host.Logf("web: upload: %v", err)
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Upload-Error", refusal.code)
	writeBoardError(w, refusal.status, refusal.code)
}

func (c *Channel) writeUploadBodyError(w http.ResponseWriter, err error) {
	refusal := errUploadInvalid
	switch {
	case errors.As(err, new(*http.MaxBytesError)):
		refusal = errUploadTooMany
	case errors.As(err, new(uploadReadError)):
		refusal = errUploadCut
	}
	c.writeUploadError(w, refusal)
}

// decodeUploadJSON reads a list of files, which may take as long as it keeps
// coming.
func decodeUploadJSON(w http.ResponseWriter, r *http.Request, target any) error {
	writer := &uploadWriter{setReadDeadline: http.NewResponseController(w).SetReadDeadline}
	r.Body = io.NopCloser(&uploadPieceReader{r.Body, writer})
	return decodeJSONLimit(w, r, target, uploadRegisterLimit)
}

func writeUploadJSON(w http.ResponseWriter, answer any) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(answer)
}

// handleUploadOpen gives the web chat the page its 📎 shows.
func (c *Channel) handleUploadOpen(w http.ResponseWriter, r *http.Request) {
	if _, ok := c.admitUpload(w, r, true); !ok {
		return
	}
	link, err := c.uploads.linkFor(channel.UploadRoute{Channel: Name, ChatID: c.operatorID})
	if err != nil {
		c.writeUploadError(w, err)
		return
	}
	writeUploadJSON(w, map[string]string{"path": "/upload/" + link})
}

// handleBoardUploadOpen gives a board's shell the address its big files go to.
// They reach the session only with a file act that names them (handleUploadedFile).
func (c *Channel) handleBoardUploadOpen(w http.ResponseWriter, r *http.Request) {
	if _, ok := c.admitUpload(w, r, true); !ok {
		return
	}
	name := r.PathValue("name")
	number, isClosed, err := c.boardNumber(name)
	if err == nil && isClosed {
		err = errBoardClosed
	}
	if err != nil {
		status, code, _ := boardStoreErrorInfo(err)
		c.writeUploadError(w, &uploadRefusal{status, code})
		return
	}
	link, err := c.uploads.linkFor(boardUploadRoute(number))
	if err != nil {
		c.writeUploadError(w, err)
		return
	}
	writeUploadJSON(w, map[string]string{"path": "/board/" + name + "/upload/" + link})
}

// handleUploadPage serves the page, which only the web chat may frame. Signed out
// it goes to C3's sign-in, which comes back to the link.
func (c *Channel) handleUploadPage(w http.ResponseWriter, r *http.Request) {
	link := r.PathValue("link")
	if _, status := c.boardViewer(r, true); status == http.StatusUnauthorized && isBoardFileID(link) {
		http.Redirect(w, r, "/login?next=/upload/"+link, http.StatusSeeOther)
		return
	} else if status != 0 {
		refuseBoardPage(w, r, status)
		return
	}
	page, err := pages.ReadFile("upload.html")
	if err != nil || c.uploads == nil {
		http.Error(w, "uploads are off", http.StatusServiceUnavailable)
		return
	}
	setPageHeaders(w)
	w.Header().Set("X-Frame-Options", "SAMEORIGIN")
	w.Header().Set("Content-Security-Policy", strings.Replace(w.Header().Get("Content-Security-Policy"), "frame-ancestors 'none'", "frame-ancestors 'self'", 1))
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	err = c.checkUploadPlace(r, link)
	if err == nil {
		err = c.uploads.useLink(link)
	}
	if err != nil {
		page = bytes.Replace(page, []byte("<body>"), []byte("<body data-expired>"), 1)
		w.WriteHeader(http.StatusGone)
	}
	_, _ = w.Write(page)
}

func (c *Channel) handleUploadRegister(w http.ResponseWriter, r *http.Request) {
	viewer, ok := c.admitUpload(w, r, true)
	if !ok {
		return
	}
	var body struct {
		Selection string         `json:"selection"`
		Files     []uploadWanted `json:"files"`
	}
	if err := decodeUploadJSON(w, r, &body); err != nil {
		c.writeUploadBodyError(w, err)
		return
	}
	tickets, err := c.uploads.register(r.PathValue("link"), body.Selection, viewer.sender, body.Files)
	if err != nil {
		c.writeUploadError(w, err)
		return
	}
	writeUploadJSON(w, map[string]any{"files": tickets, "max_file_bytes": c.uploads.maxFile})
}

// withUploadFile runs work as the one request at work on the file the path names
// and answers with the offset C3 then has.
func (c *Channel) withUploadFile(w http.ResponseWriter, r *http.Request, work func(*uploadFile, *uploadWriter) error) {
	link := r.PathValue("link")
	controller := http.NewResponseController(w)
	file, writer, err := c.uploads.take(r.Context(), link, r.PathValue("id"), controller.SetReadDeadline)
	if err != nil {
		c.writeUploadError(w, err)
		return
	}
	defer c.uploads.release(file, writer)
	err = work(file, writer)
	w.Header().Set("Upload-Offset", strconv.FormatInt(file.received, 10))
	if err != nil {
		c.writeUploadError(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
}

func (c *Channel) handleUploadOffset(w http.ResponseWriter, r *http.Request) {
	if _, ok := c.admitUpload(w, r, false); !ok {
		return
	}
	c.withUploadFile(w, r, func(file *uploadFile, _ *uploadWriter) error { return c.uploads.checkDisk(file) })
}

func (c *Channel) handleUploadPiece(w http.ResponseWriter, r *http.Request) {
	if _, ok := c.admitUpload(w, r, true); !ok {
		return
	}
	offset, err := strconv.ParseInt(r.Header.Get("Upload-Offset"), 10, 64)
	if err != nil {
		c.writeUploadError(w, errUploadInvalid)
		return
	}
	c.withUploadFile(w, r, func(file *uploadFile, writer *uploadWriter) error {
		body := http.MaxBytesReader(w, r.Body, max(0, min(uploadPieceLimit, file.Size-offset)))
		err := c.uploads.append(r.PathValue("link"), file, offset, &uploadPieceReader{body, writer})
		switch {
		case err == nil || errors.As(err, new(*uploadRefusal)):
			return err
		case errors.As(err, new(*http.MaxBytesError)):
			return &uploadRefusal{http.StatusRequestEntityTooLarge, "too_big"}
		case errors.As(err, new(uploadReadError)):
			return errUploadCut // nobody is likely to read this
		case c.uploads.checkDisk(file) != nil:
			return errUploadDiskFull
		}
		return err
	})
}

// uploadPieceReader gives the sender uploadStall more after each read, and marks
// its errors as the connection's, not the disk's.
type uploadPieceReader struct {
	body   io.Reader
	writer *uploadWriter
}

type uploadReadError struct{ error }

func (e uploadReadError) Unwrap() error { return e.error }

func (r *uploadPieceReader) Read(buffer []byte) (int, error) {
	r.writer.keepAlive()
	n, err := r.body.Read(buffer)
	if err != nil && err != io.EOF {
		err = uploadReadError{err}
	}
	return n, err
}

func (c *Channel) handleUploadRemove(w http.ResponseWriter, r *http.Request) {
	if _, ok := c.admitUpload(w, r, true); !ok {
		return
	}
	c.withUploadFile(w, r, func(file *uploadFile, _ *uploadWriter) error {
		return c.uploads.remove(r.PathValue("link"), file)
	})
}

func (c *Channel) handleUploadDone(w http.ResponseWriter, r *http.Request) {
	if _, ok := c.admitUpload(w, r, true); !ok {
		return
	}
	var body struct {
		Selection string   `json:"selection"`
		Files     []string `json:"files"`
	}
	if err := decodeUploadJSON(w, r, &body); err != nil {
		c.writeUploadBodyError(w, err)
		return
	}
	received, missing, err := c.uploads.finish(r.PathValue("link"), body.Selection, body.Files)
	if err != nil {
		c.writeUploadError(w, err)
		return
	}
	if host, ok := c.host.(channel.UploadHost); ok && received > 0 {
		host.UploadsReady()
	}
	writeUploadJSON(w, map[string]int{"received": received, "missing": missing})
}

var errUploadsOff = errors.New("uploads are off: C3 could not open its upload store (see the broker log)")

// CreateUploadLink makes a link whose files go to route.
func (c *Channel) CreateUploadLink(route channel.UploadRoute) (channel.UploadLink, error) {
	if c.uploads == nil {
		return channel.UploadLink{}, errUploadsOff
	}
	id, expires, err := c.uploads.createLink(route)
	if err != nil {
		return channel.UploadLink{}, err
	}
	base := c.ChatFrontOrigin() // a boards-only front doesn't serve uploads
	if base == "" {
		base = c.baseURL
	}
	return channel.UploadLink{URL: base + "/upload/" + id, Expires: expires}, nil
}

func (c *Channel) SweepUploads() (deliveries, unfetched []channel.UploadDelivery) {
	if c.uploads == nil {
		return nil, nil
	}
	return c.uploads.sweep()
}

// AnnounceUpload: on the web chat's own route the files are the owner's own
// message, with an inbound id of its own.
func (c *Channel) AnnounceUpload(id string, sentID int64, text string) (messageID int64, err error) {
	isWebChat := false
	err = c.uploads.advance(id, func(selection *uploadSelection) {
		isWebChat = selection.Route.Channel == Name
		if messageID = sentID; isWebChat {
			messageID = c.nextInboundMessageID()
		}
		selection.Stage, selection.MessageID = uploadAnnounced, messageID
	})
	if isWebChat { // also when that wasn't saved: it isn't announced again
		c.echoOwnMessage(&c3types.Inbound{MessageID: messageID, Text: text, Timestamp: c.now()}, "")
	}
	return messageID, err
}

func (c *Channel) FinishUpload(id string) error {
	return c.uploads.advance(id, func(selection *uploadSelection) { selection.Stage = uploadDelivered })
}

func (c *Channel) DropUpload(id string) error { return c.uploads.drop(id) }

func (c *Channel) FetchUpload(fileID string) (string, error) {
	if c.uploads == nil {
		return "", errUploadsOff
	}
	return c.uploads.fetch(fileID)
}
