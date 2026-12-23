package web

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

// boardVersion is one version of a board's page: a row of GET
// /board/<name>/history. Its fields are read once, when its log line is, so
// the list reaches past the log lines kept in memory.
type boardVersion struct {
	Rev     int64     `json:"rev"`
	At      time.Time `json:"at"`
	Caption string    `json:"caption,omitempty"` // the start of the agent's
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
	version := boardVersion{Rev: entry.Rev, At: entry.At, Caption: boardSnippet(entry.Text), ReplyTo: entry.ReplyTo}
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
	record.Rev++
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
// and every version whose page is still stored, newest first.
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
	stored := make(map[string]bool, len(files))
	for _, file := range files {
		stored[file.Name()] = true
	}
	view.Versions = slices.DeleteFunc(view.Versions, func(version boardVersion) bool {
		return !stored[filepath.Base(boardRevisionPath(directory, version.Rev))]
	})
	slices.Reverse(view.Versions)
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
