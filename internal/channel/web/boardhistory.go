package web

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/channel"
)

// boardVersion is one version of a board's page: a row of GET
// /board/<name>/history. Its fields are read once, when its log line is, so
// the list reaches past the log lines kept in memory.
type boardVersion struct {
	Rev     int64     `json:"rev"`
	At      time.Time `json:"at"`
	Caption string    `json:"caption,omitempty"` // the start of the agent's
	BackTo  int64     `json:"back_to,omitempty"` // the version the owner went back to
	ReplyTo int64     `json:"reply_to,omitempty"`
	// The act the page answers, if it is one of the owner's (or of the page's
	// script, FromPage) and was in the kept log: Words is the start of it. For
	// an approval they are what was approved: the button's label, else the
	// start of the approved message.
	Op       string `json:"op,omitempty"`
	Part     string `json:"part,omitempty"`
	Words    string `json:"words,omitempty"`
	FromPage bool   `json:"from_page,omitempty"`
}

// boardProposal is board.js PROPOSAL: the last line that makes an agent's
// message a proposal, with its button's label.
var boardProposal = regexp.MustCompile(`(?:^|\n)\[apply: ([^\]\n]{1,24})\]$`)

// version is the page line entry as a row of the history.
func (board *boardState) version(entry boardLogEntry) boardVersion {
	version := boardVersion{Rev: entry.Rev, At: entry.At, Caption: boardSnippet(entry.Text), BackTo: entry.BackTo, ReplyTo: entry.ReplyTo}
	if answered, ok := board.entry(entry.ReplyTo); ok && answered.Dir == "in" {
		version.Op, version.Part, version.FromPage = answered.Op, answered.Part, answered.FromPage
		version.Words = boardSnippet(board.ownWords(answered))
	}
	return version
}

// ownWords is what act says without the page's quote, which logText puts first.
func (board *boardState) ownWords(act boardLogEntry) string {
	text := board.latestText(act)
	switch act.Op {
	case "comment":
		for strings.HasPrefix(text, "> ") && strings.Contains(text, "\n") {
			_, text, _ = strings.Cut(text, "\n")
		}
	case "approve":
		approved, _ := board.entry(act.Ref)
		text = board.latestText(approved)
		if label := boardProposal.FindStringSubmatch(text); label != nil {
			text = label[1]
		}
	}
	return text
}

// publishLocked makes page the board's next version, under the log line entry.
// The line comes before the record: a crash or a full disk in between leaves a
// version loadBoard finishes, never one the history and the session miss. b.mu
// held.
func (b *boardChannel) publishLocked(board *boardState, page []byte, entry boardLogEntry) (boardLogEntry, error) {
	record := board.record
	record.Rev = max(record.Rev, board.lastRev) + 1 // the record can be behind the log (finishPublish failed)
	record.Title = pageTitle(page, board.name)
	entry.Dir, entry.Op, entry.Rev, entry.ID = "out", "page", record.Rev, board.nextID()
	directory := filepath.Join(b.directory, board.name)
	if err := storeBoardRevision(directory, record.Rev, page); err != nil {
		return entry, err
	}
	if err := b.appendLocked(board, entry); err != nil {
		return entry, err
	}
	board.record = record
	if err := saveBoardRecord(directory, record); err != nil {
		b.logLocked("board: %q is at page %d, its log says: %v", board.name, record.Rev, err)
	}
	return entry, nil
}

// boardHistoryView is GET /board/<name>/history: the current version's number
// and every version whose page is still stored, newest first. One no log line
// names has only its number and its file's time.
type boardHistoryView struct {
	Rev      int64          `json:"rev"`
	Versions []boardVersion `json:"versions"`
}

func (b *boardChannel) history(name string) (boardHistoryView, error) {
	var view boardHistoryView
	var directory string
	err := b.withBoardNamed(name, func(board *boardState) error {
		view.Rev, view.Versions = board.record.Rev, append([]boardVersion{}, board.versions...)
		directory = filepath.Join(b.directory, board.name)
		return nil
	})
	if err != nil {
		return view, err
	}
	files, err := os.ReadDir(filepath.Join(directory, boardPagesName))
	if err != nil {
		return view, err
	}
	stored := make(map[int64]fs.DirEntry, len(files))
	for _, file := range files {
		if rev, err := strconv.ParseInt(strings.TrimSuffix(file.Name(), ".html"), 10, 64); err == nil {
			stored[rev] = file
		}
	}
	view.Versions = slices.DeleteFunc(view.Versions, func(version boardVersion) bool {
		isStored := stored[version.Rev] != nil
		delete(stored, version.Rev)
		return !isStored
	})
	for rev, file := range stored {
		if info, err := file.Info(); err == nil && rev <= view.Rev { // one above was never published
			view.Versions = append(view.Versions, boardVersion{Rev: rev, At: info.ModTime().UTC()})
		}
	}
	slices.SortFunc(view.Versions, func(a, b boardVersion) int { return cmp.Compare(b.Rev, a.Rev) })
	return view, nil
}

func (c *Channel) handleBoardHistory(w http.ResponseWriter, r *http.Request) {
	if _, ok := c.boardRequest(w, r, true); !ok {
		return
	}
	view, err := c.board.history(r.PathValue("name"))
	if err != nil {
		writeBoardStoreError(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(view)
}

// boardPutBack is the owner's return to version backTo, made page rev. Until a
// page replaces it, each line of the owner's tells the session, whose own file
// may be out of date (putBackLine), and a page that answers none of those lines
// is refused once (isRefused, forgotten at a restart).
type boardPutBack struct {
	rev, backTo int64
	isRefused   bool
}

// putBackNote tells the session of the return and what to do, in words that
// stay true read late or twice. b.mu held.
func (b *boardChannel) putBackNote(board *boardState) string {
	back := board.putBack
	return fmt.Sprintf("%s%d (as version %d). Unless your file already starts from version %d or a later one, copy %s over it before you change anything.",
		channel.BoardPutBackPrefix, back.backTo, back.rev, back.rev, boardRevisionPath(filepath.Join(b.directory, board.name), back.rev))
}

// putBackLine is that note as the last line of an act of the owner's, and the
// return it tells of, for the act's log line; "" and 0 with no return to tell.
// It opens as only C3's lines may (couldForgeBoardLine), so no text sent on the
// board passes for it, and the broker keeps it on a voice note's transcript
// row. b.mu held.
func (b *boardChannel) putBackLine(board *boardState) (string, int64) {
	if board.putBack == nil {
		return "", 0
	}
	return "\n[board " + board.name + "] " + b.putBackNote(board), board.putBack.rev
}

// refuseUnaware refuses, once, a page that would silently undo the owner's
// return: one answering no line that told of it. b.mu held.
func (b *boardChannel) refuseUnaware(board *boardState, replyTo int64) error {
	if board.putBack == nil || board.putBack.isRefused {
		return nil
	}
	if answered, _ := board.entry(replyTo); answered.Told == board.putBack.rev {
		return nil
	}
	board.putBack.isRefused = true
	return fmt.Errorf("board: page not taken. %s Then make your change again, if the owner still wants it, and send the page again", b.putBackNote(board))
}

// restore puts version rev back on top as a new version, for the viewer named
// by, who was looking at version from. A retry, or another tab, finds it done.
func (b *boardChannel) restore(name, by string, rev, from int64) (current int64, retryAfter int, err error) {
	err = b.withBoardNamed(name, func(board *boardState) error {
		if board.record.Closed {
			return errBoardClosed
		}
		if back := board.putBack; back != nil && back.backTo == rev {
			current = back.rev
			return nil
		}
		if board.record.Rev != from {
			return errPageMoved
		}
		page, err := os.ReadFile(boardRevisionPath(filepath.Join(b.directory, board.name), rev))
		if errors.Is(err, fs.ErrNotExist) {
			return errNoBoard
		}
		if err != nil {
			return err
		}
		if retryAfter = chargeMinute(&board.acts, b.web.now(), channel.BoardActsPerMinute); retryAfter > 0 {
			return errBoardRate
		}
		entry, err := b.publishLocked(board, page, boardLogEntry{BackTo: rev, From: by})
		current = entry.Rev
		return err
	})
	return current, retryAfter, err
}

// handleBoardRestore takes {rev, from}: go back to version rev from version
// from, the one the owner was looking at.
func (c *Channel) handleBoardRestore(w http.ResponseWriter, r *http.Request) {
	c.postDeadline(w, r)
	if !c.sameOrigin(r) {
		writeBoardError(w, http.StatusForbidden, "forbidden")
		return
	}
	viewer, ok := c.boardRequest(w, r, true)
	if !ok {
		return
	}
	var target struct {
		Rev  int64 `json:"rev"`
		From int64 `json:"from"`
	}
	if err := decodeJSONLimit(w, r, &target, postBodyLimit); err != nil {
		writeBodyError(w, err)
		return
	}
	if target.Rev < 1 || target.From < 1 || target.From == target.Rev { // Rev is above From while board.json is behind the log
		writeBoardError(w, http.StatusBadRequest, "invalid")
		return
	}
	name := r.PathValue("name")
	current, retryAfter, err := c.board.restore(name, viewer.sender.Username, target.Rev, target.From)
	if err != nil {
		if retryAfter > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
		}
		if status, _, _ := boardStoreErrorInfo(err); status == http.StatusInternalServerError {
			c.board.logf("board: put %q back to page %d: %v", name, target.Rev, err)
		}
		writeBoardStoreError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]int64{"rev": current})
}
