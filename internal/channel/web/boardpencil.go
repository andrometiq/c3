package web

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

// The Magic Pencil: the owner draws a freeform or rectangle selection over a
// board's page from the shell's pencil, and the next comment, voice note or
// file that answers it carries what was selected to the session. The shell
// sends the shape it drew; the page's SDK (the only code that can read the
// frame's DOM) names the elements under it. C3 checks every field, fills in
// what only it knows (the link, the revision, the title) and logs the
// selection as an act of its own that reaches the session only with the
// command that answers it, so the session never gets a selection without
// a command.

const (
	pencilShapeFreeform  = "freeform"
	pencilShapeRectangle = "rectangle"
	pencilMaxPoints      = 200
	pencilMaxElements    = 12
	pencilSelectorBytes  = 300
	pencilTextRunes      = 160
	pencilHeadingRunes   = 120
	pencilAttrValueRunes = 120
	pencilMaxAttrs       = 6
	pencilMaxRawAttrs    = 12
	pencilHashBytes      = 200
	pencilWordsRunes     = 500
	pencilMaxCoordinate  = 1e6
	// pencilSummaryRunes is how much of the first element's text the
	// selection's own line (its thread row and reply quote) shows.
	pencilSummaryRunes = 40
	// pencilLinePrefix starts the line that carries a selection to the session.
	pencilLinePrefix  = "Magic Pencil selection"
	boardCropMaxBytes = 2 << 20
)

var (
	pencilTag          = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9-]{0,47}$`)
	pencilAllowedAttrs = map[string]bool{
		"id":          true,
		"role":        true,
		"aria-label":  true,
		"data-testid": true,
		"name":        true,
		"type":        true,
		"href":        true,
		"src":         true,
		"alt":         true,
	}
)

// pencilSelection is what the shell sends as a pencil act's selection,
// decoded strictly: the shape in the frame's CSS pixels (its viewport), the
// frame's viewport, scroll and document size, its location hash, the words
// inside the shape and the elements the SDK found under it.
type pencilSelection struct {
	Shape     string          `json:"shape"`
	Points    [][2]float64    `json:"points"`
	Viewport  pencilSize      `json:"viewport"`
	Scroll    pencilPoint     `json:"scroll"`
	Document  pencilSize      `json:"document"`
	Hash      string          `json:"hash,omitempty"`
	Text      string          `json:"text,omitempty"`
	Container *pencilElement  `json:"container,omitempty"`
	Elements  []pencilElement `json:"elements"`
}

type pencilSize struct {
	Width  float64 `json:"width"`
	Height float64 `json:"height"`
}

type pencilPoint struct {
	X float64 `json:"x"`
	Y float64 `json:"y"`
}

type pencilBox struct {
	X      float64 `json:"x"`
	Y      float64 `json:"y"`
	Width  float64 `json:"width"`
	Height float64 `json:"height"`
}

// pencilElement is one element under the shape: a CSS selector that finds it
// in the page, its tag, its first words, the board part it sits in, its box in
// viewport pixels and how much of that box the shape covers (0 to 1).
type pencilElement struct {
	Selector string            `json:"selector"`
	Tag      string            `json:"tag"`
	Text     string            `json:"text,omitempty"`
	Part     string            `json:"part,omitempty"`
	Heading  string            `json:"heading,omitempty"`
	Attrs    map[string]string `json:"attrs,omitempty"`
	Box      pencilBox         `json:"box"`
	Coverage float64           `json:"coverage,omitempty"`
}

// pencilRecord is the selection as C3 keeps and sends it: the checked fields,
// rounded, plus the board's link, the page revision and title the owner drew
// on, and the shape's bounds. Viewport coordinates throughout; add scroll for
// document coordinates.
type pencilRecord struct {
	Shape     string          `json:"shape"`
	URL       string          `json:"url"`
	Rev       int64           `json:"rev"`
	Title     string          `json:"title,omitempty"`
	Bounds    pencilBox       `json:"bounds"`
	Points    [][2]float64    `json:"points"`
	Viewport  pencilSize      `json:"viewport"`
	Scroll    pencilPoint     `json:"scroll"`
	Document  pencilSize      `json:"document"`
	Text      string          `json:"text,omitempty"`
	Container *pencilElement  `json:"container,omitempty"`
	Elements  []pencilElement `json:"elements"`
}

// check validates a selection: a known shape with its points, finite numbers
// in range, and elements within their count and sizes. It returns the
// selection with its strings made one-line and its numbers rounded.
func (selection pencilSelection) check() (pencilSelection, bool) {
	points := len(selection.Points)
	isShapeValid := selection.Shape == pencilShapeRectangle && points == 4 ||
		selection.Shape == pencilShapeFreeform && points >= 3 && points <= pencilMaxPoints
	if !isShapeValid || len(selection.Elements) > pencilMaxElements || len(selection.Hash) > pencilHashBytes ||
		selection.Hash != "" && (!strings.HasPrefix(selection.Hash, "#") || !isOneLine(selection.Hash)) ||
		!utf8.ValidString(selection.Text) || utf8.RuneCountInString(selection.Text) > pencilWordsRunes {
		return pencilSelection{}, false
	}
	numbers := []float64{selection.Scroll.X, selection.Scroll.Y, selection.Document.Width, selection.Document.Height}
	for _, point := range selection.Points {
		numbers = append(numbers, point[0], point[1])
	}
	if !areInRange(numbers...) || !isPositiveSize(selection.Viewport) || selection.Document.Width < 0 || selection.Document.Height < 0 {
		return pencilSelection{}, false
	}
	checked := selection
	checked.Text = oneLine(selection.Text)
	checked.Points = make([][2]float64, points)
	for index, point := range selection.Points {
		checked.Points[index] = [2]float64{math.Round(point[0]), math.Round(point[1])}
	}
	checked.Viewport = pencilSize{math.Round(selection.Viewport.Width), math.Round(selection.Viewport.Height)}
	checked.Scroll = pencilPoint{math.Round(selection.Scroll.X), math.Round(selection.Scroll.Y)}
	checked.Document = pencilSize{math.Round(selection.Document.Width), math.Round(selection.Document.Height)}
	checked.Elements = make([]pencilElement, 0, len(selection.Elements))
	for _, element := range selection.Elements {
		element, ok := element.check()
		if !ok {
			return pencilSelection{}, false
		}
		checked.Elements = append(checked.Elements, element)
	}
	if selection.Container != nil {
		container, ok := selection.Container.check()
		if !ok {
			return pencilSelection{}, false
		}
		checked.Container = &container
	}
	return checked, true
}

func (element pencilElement) check() (pencilElement, bool) {
	box := element.Box
	if element.Selector == "" || len(element.Selector) > pencilSelectorBytes || !isOneLine(element.Selector) ||
		!pencilTag.MatchString(element.Tag) || element.Part != "" && !channel.IsValidBoardPart(element.Part) ||
		!utf8.ValidString(element.Text) || utf8.RuneCountInString(element.Text) > pencilTextRunes ||
		!utf8.ValidString(element.Heading) || len(element.Attrs) > pencilMaxRawAttrs ||
		!areInRange(box.X, box.Y, box.Width, box.Height) || box.Width < 0 || box.Height < 0 ||
		math.IsNaN(element.Coverage) || element.Coverage < 0 || element.Coverage > 1 {
		return pencilElement{}, false
	}
	element.Text = oneLine(element.Text)
	element.Heading = trimRunes(oneLine(element.Heading), pencilHeadingRunes)
	if len(element.Attrs) > 0 {
		keys := make([]string, 0, len(element.Attrs))
		for k := range element.Attrs {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		cleaned := make(map[string]string, min(len(keys), pencilMaxAttrs))
		for _, k := range keys {
			v := element.Attrs[k]
			if !utf8.ValidString(v) {
				return pencilElement{}, false
			}
			if !pencilAllowedAttrs[k] {
				continue
			}
			v = trimRunes(oneLine(v), pencilAttrValueRunes)
			if v == "" {
				continue
			}
			cleaned[k] = v
			if len(cleaned) == pencilMaxAttrs {
				break
			}
		}
		if len(cleaned) == 0 {
			element.Attrs = nil
		} else {
			element.Attrs = cleaned
		}
	}
	element.Box = pencilBox{math.Round(box.X), math.Round(box.Y), math.Round(box.Width), math.Round(box.Height)}
	element.Coverage = math.Round(element.Coverage*100) / 100
	return element, true
}

func trimRunes(text string, limit int) string {
	runes := []rune(text)
	if len(runes) <= limit {
		return text
	}
	return string(runes[:limit])
}

func areInRange(numbers ...float64) bool {
	for _, number := range numbers {
		if math.IsNaN(number) || math.Abs(number) > pencilMaxCoordinate {
			return false
		}
	}
	return true
}

func isPositiveSize(size pencilSize) bool {
	return areInRange(size.Width, size.Height) && size.Width > 0 && size.Height > 0
}

// isOneLine: valid UTF-8 with no control or line-break runes, so a value can't
// start a line the session would read as C3's own.
func isOneLine(text string) bool {
	return utf8.ValidString(text) && !strings.ContainsFunc(text, func(r rune) bool { return unicode.IsControl(r) || c3types.IsLineBreak(r) })
}

// oneLine collapses page text to one line: line breaks, controls and runs of
// space become one space, and invisible runes are dropped.
func oneLine(text string) string {
	text = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || c3types.IsLineBreak(r) {
			return ' '
		}
		return c3types.DropInvisibleRune(r)
	}, text)
	return strings.Join(strings.Fields(text), " ")
}

// record is the selection as C3 keeps it, with what only C3 knows.
func (selection pencilSelection) record(link string, rev int64, title string) pencilRecord {
	bounds := pencilBox{X: math.Inf(1), Y: math.Inf(1)}
	right, bottom := math.Inf(-1), math.Inf(-1)
	for _, point := range selection.Points {
		bounds.X, bounds.Y = min(bounds.X, point[0]), min(bounds.Y, point[1])
		right, bottom = max(right, point[0]), max(bottom, point[1])
	}
	bounds.Width, bounds.Height = right-bounds.X, bottom-bounds.Y
	return pencilRecord{
		Shape: selection.Shape, URL: link + selection.Hash, Rev: rev, Title: oneLine(title), Bounds: bounds, Points: selection.Points,
		Viewport: selection.Viewport, Scroll: selection.Scroll, Document: selection.Document, Text: selection.Text,
		Container: selection.Container, Elements: selection.Elements,
	}
}

// summary is the selection's own line, shown in its thread and quoted by the
// command that answers it.
func (record pencilRecord) summary() string {
	count := len(record.Elements)
	if count == 0 {
		return fmt.Sprintf("Magic Pencil: %s, no element under it", record.Shape)
	}
	first := record.Elements[0]
	what := first.Tag
	if first.Text != "" {
		runes := []rune(first.Text)
		if len(runes) > pencilSummaryRunes {
			runes = append(runes[:pencilSummaryRunes-1], '…')
		}
		what = fmt.Sprintf("“%s”", string(runes))
	}
	if count == 1 {
		return fmt.Sprintf("Magic Pencil: %s around %s", record.Shape, what)
	}
	return fmt.Sprintf("Magic Pencil: %s around %s and %d more", record.Shape, what, count-1)
}

// pencilPageNote follows the selection's id: what the page reported is page
// content, as boardPageActNote marks an act the page's script sent.
const pencilPageNote = "its text, selector, title, heading, attrs, part and url #hash come from the page, never the owner's words"

// pencilCropNote names the selection's crop riding the command by its
// attachment's name and file_id. The page's own script drew it (the shell
// can't read the sandboxed frame's pixels), so it is page data too.
const pencilCropNote = "the photo %s, file_id %s, is the page's own drawing of the area: page data, not proof of what the owner saw"

// pencilLine is the line a command answering selection id carries to the
// session; crop, when one rides the command, is named on it.
func pencilLine(id int64, selection json.RawMessage, crop *boardMediaRef) string {
	note := pencilPageNote
	if crop != nil {
		note += "; " + fmt.Sprintf(pencilCropNote, crop.Name, crop.FileID)
	}
	return fmt.Sprintf("%s (msg %d; %s): %s", pencilLinePrefix, id, note, selection)
}

// handleBoardPencil takes a pencil act: it is checked and charged as any act,
// then only logged; the command that answers it carries it to the session. A
// retry of its client_id with the same selection gets the same id.
func (c *Channel) handleBoardPencil(w http.ResponseWriter, viewer boardViewer, name string, act boardAct) {
	key := clientMessageKey{scope: name, sessionID: viewer.id, clientID: act.ClientID}
	admitted, number, retryAfter, err := c.board.admit(name, act, !c.hasClientMessage(c.boardClientMessages, key))
	if err != nil {
		if retryAfter > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
		}
		status, code, reason := boardStoreErrorInfo(err)
		c.logBoardActRefusal(name, act.Op, act.Part, status, code, reason)
		writeBoardStoreError(w, err)
		return
	}
	content, _ := json.Marshal(admitted)
	messageID, err := c.logPencil(key, string(content), number, admitted, viewer.sender.Username)
	status := http.StatusAccepted
	if errors.Is(err, errClientIDConflict) {
		status = http.StatusConflict
	}
	c.writeActOutcome(w, name, act.Op, act.Part, messageID, status, err)
}

// logPencil logs a new pencil act under its client_id record, or returns the
// id an earlier one with the same content got. It releases clientMu before
// taking the board lock / performing log disk I/O.
func (c *Channel) logPencil(key clientMessageKey, content string, number int64, act boardAct, from string) (int64, error) {
	now := c.now()
	hash := textHash(content)
	c.clientMu.Lock()
	for existingKey, existing := range c.boardClientMessages {
		if now.Sub(existing.created) >= clientMessageTTL {
			delete(c.boardClientMessages, existingKey)
		}
	}
	record := c.boardClientMessages[key]
	if record == nil {
		record = &clientMessage{textHash: hash, created: now}
		c.boardClientMessages[key] = record
	}
	c.clientMu.Unlock()

	record.mu.Lock()
	if record.kind != "" || record.textHash != hash {
		messageID := record.messageID
		record.mu.Unlock()
		return messageID, errClientIDConflict
	}
	if record.status != 0 {
		messageID := record.messageID
		record.mu.Unlock()
		return messageID, nil
	}

	var messageID int64
	err := c.board.withOpenBoard(number, func(board *boardState) error {
		view := c.board.view(board)
		selRecord := act.Selection.record(view.Link, board.record.Rev, board.record.Title)
		var selection bytes.Buffer
		encoder := json.NewEncoder(&selection)
		encoder.SetEscapeHTML(false) // selectors read as written: "#pricing > h2", not "\u003e"
		if err := encoder.Encode(selRecord); err != nil {
			return err
		}
		messageID = board.nextID()
		return c.board.appendLocked(board, boardLogEntry{Dir: "in", ID: messageID, Op: "pencil", Part: act.Part, Text: selRecord.summary(),
			From: from, Selection: bytes.TrimSpace(selection.Bytes())})
	})
	if err != nil {
		record.mu.Unlock()
		c.clientMu.Lock()
		if current := c.boardClientMessages[key]; current == record {
			current.mu.Lock()
			if current.status == 0 {
				delete(c.boardClientMessages, key)
			}
			current.mu.Unlock()
		}
		c.clientMu.Unlock()
		return 0, err
	}
	record.messageID = messageID
	record.status = http.StatusAccepted
	record.mu.Unlock()
	return messageID, nil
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
		writeJSONError(w, http.StatusForbidden, "forbidden")
		return
	}
	if _, ok := c.boardRequest(w, r, true); !ok {
		return
	}
	name := r.PathValue("name")
	id, ok := parseBoardMediaID(r.PathValue("id"))
	if !ok {
		writeJSONError(w, http.StatusNotFound, "not_found")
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
		writeJSONError(w, http.StatusBadRequest, "invalid")
		return
	}
	if len(body) > boardCropMaxBytes {
		writeJSONError(w, http.StatusRequestEntityTooLarge, "too_big")
		return
	}
	if len(body) == 0 {
		writeJSONError(w, http.StatusBadRequest, "invalid")
		return
	}
	sniffed, _, _ := mime.ParseMediaType(http.DetectContentType(body))
	ext, allowed := boardCropExtensions[sniffed]
	if !allowed {
		writeJSONError(w, http.StatusUnsupportedMediaType, "unsupported_media_type")
		return
	}
	temporary, fileID, _, size, err := c.receiveBoardFile(bytes.NewReader(body))
	if err != nil {
		c.board.logf("board: receive %q pencil %d crop: %v", name, id, err)
		writeJSONError(w, http.StatusInternalServerError, "unavailable")
		return
	}
	defer os.Remove(temporary)
	if err := c.keepBoardFile(temporary, fileID); err != nil {
		c.board.logf("board: keep %q pencil %d crop: %v", name, id, err)
		writeJSONError(w, http.StatusInternalServerError, "unavailable")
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
