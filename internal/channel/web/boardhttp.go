package web

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

const boardRetryAfterBusy = "2"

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
	var number int64
	err := c.board.withBoardNamed(name, func(state *boardState) error {
		number = state.record.Number
		view.Cap = c.board.capabilityLocked(name, viewer.id)
		view.Title, view.Rev, view.Closed, view.Waiting = state.record.Title, state.record.Rev, state.record.Closed, state.waiting
		view.Live, view.Log = state.holder != nil, append([]boardLogEntry{}, state.log...)
		if state.holder != nil {
			view.Holder = map[string]string{"cli": state.holder.CLI, "cwd": state.holder.CWD}
		}
		return nil
	})
	if err != nil {
		writeBoardStoreError(w, err)
		return
	}
	if count, ok := c.board.refreshWaiting(number); ok {
		view.Waiting = count
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(view)
}

// handleBoardClose marks the board closed in the store first, then has the
// broker release its route; repeating it retries the release.
func (c *Channel) handleBoardClose(w http.ResponseWriter, r *http.Request) {
	c.postDeadline(w, r)
	if !c.sameOrigin(r) {
		writeJSONError(w, http.StatusForbidden, "forbidden")
		return
	}
	if _, ok := c.boardRequest(w, r, true); !ok {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, postBodyLimit)
	if body, err := io.ReadAll(r.Body); err != nil || len(bytes.TrimSpace(body)) != 0 {
		writeJSONError(w, http.StatusBadRequest, "invalid")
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
		writeJSONError(w, http.StatusInternalServerError, "close_failed")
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
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	serveStream(c, w, r, replay, stream.events, stream.done, func(w io.Writer, event boardEvent) error {
		return writeSSE(w, event.seq, event.kind, event.data)
	})
}

// boardRequest admits a board API request (a cross-site Origin, or anyone
// but a signed-in viewer or the front's operator, is refused) and names its
// board 404 when the name breaks the rule.
func (c *Channel) boardRequest(w http.ResponseWriter, r *http.Request, touch bool) (boardViewer, bool) {
	viewer, status, code, _ := c.checkBoardRequest(r, touch)
	if status != 0 {
		writeJSONError(w, status, code)
		return boardViewer{}, false
	}
	return viewer, true
}

func (c *Channel) boardActRequest(w http.ResponseWriter, r *http.Request, op, part string) (boardViewer, bool) {
	viewer, status, code, reason := c.checkBoardRequest(r, true)
	if status != 0 {
		c.logBoardActRefusal(r.PathValue("name"), op, part, status, code, reason)
		writeJSONError(w, status, code)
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

// refusalLog keeps refusals from filling the disk: a stranger can cause them, and a running broker's log only grows.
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

var (
	errBoardRef  = errors.New("board: ref names no message of the session on this board")
	errBoardRate = errors.New("board: too many acts this minute")
	errCropTaken = errors.New("board: the selection has its crop, or a command answered it first")
	errPageMoved = errors.New("board: the page changed since the owner looked")
)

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
	writeJSONError(w, status, code)
}
