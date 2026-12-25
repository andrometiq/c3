package web

import (
	"bytes"
	"cmp"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/osutil"
)

// Board storage lives under <web state dir>/boards: <name>/board.json, every
// page version <name>/pages/<rev>.html, the append-only <name>/log.jsonl,
// and capability.key, the frame capability's HMAC key.
const (
	boardsDirectoryName = "boards"
	boardRecordName     = "board.json"
	boardLogName        = "log.jsonl"
	boardMediaIndexName = "media-index.json"
	boardPagesName      = "pages"
	boardKeyName        = "capability.key"
	boardKeyBytes       = 32
)

// boardMediaRef names one raster image kept for a board entry (either a Magic
// Pencil crop or an uploaded raster image file) in board-files/<FileID>.
// Persisted only in <boardDir>/media-index.json, never in log.jsonl, /state, or SSE.
type boardMediaRef struct {
	FileID string `json:"file_id"`
	MIME   string `json:"mime"`
	Size   int64  `json:"size"`
	Name   string `json:"name"`
}

var (
	// boardRasterImageMIMEs are the safe raster image types served inline by
	// GET /board/<name>/media/<id> and indexed in media-index.json.
	boardRasterImageMIMEs = map[string]bool{
		"image/png":  true,
		"image/webp": true,
		"image/jpeg": true,
		"image/gif":  true,
	}
	// boardCropExtensions are the raster image types accepted for Magic Pencil crops.
	boardCropExtensions = map[string]string{
		"image/webp": ".webp",
		"image/png":  ".png",
		"image/jpeg": ".jpg",
	}
)

func isBoardRasterImageMIME(mediaType string) bool {
	return boardRasterImageMIMEs[mediaType]
}

// boardRecord is board.json. Rev is the current page revision, 0 before the
// first page; it is the one switch that decides which stored page is served.
type boardRecord struct {
	Number int64              `json:"number"`
	Owner  channel.BoardOwner `json:"owner"`
	Title  string             `json:"title"`
	Rev    int64              `json:"rev"`
	Closed bool               `json:"closed"`
}

// boardLogEntry is one log.jsonl line, one /state log item and one replayable
// SSE event. Dir is "in" for a viewer's action and "out" for the session's.
type boardLogEntry struct {
	Seq     int64     `json:"seq"`
	At      time.Time `json:"at"`
	Dir     string    `json:"dir"`
	ID      int64     `json:"id"`
	Op      string    `json:"op"`
	Part    string    `json:"part"`
	Text    string    `json:"text"`
	Ref     int64     `json:"ref"`
	ReplyTo int64     `json:"reply_to"`
	From    string    `json:"from"`
	Rev     int64     `json:"rev,omitempty"`
	// BackTo is the earlier version a page line is a copy of, when the owner
	// went back to it. It is only here: an older broker, which reads a log line
	// with fields it doesn't know, refuses a board.json with one.
	BackTo int64 `json:"back_to,omitempty"`
	// Told is the version of the owner's return that an act's line told the
	// session of (putBackLine), so a page answering the act may replace it.
	Told int64 `json:"told,omitempty"`
	// A voice act's part of a longer recording (0 for a whole one), whether
	// more parts follow it, and the shell's id for the recording, if any.
	// C3's voice_ended line carries the part it ended after as Segment.
	Segment   int    `json:"segment,omitempty"`
	HasMore   bool   `json:"has_more,omitempty"`
	Recording string `json:"recording,omitempty"`
	// Status is a voice act's status. On its edit: heard (Text is the
	// transcript), no_speech, slow (still transcribing) or failed (Text is
	// C3's notice). On the act of a part that never reached C3: cancelled or
	// refused.
	Status string `json:"status,omitempty"`
	// FromPage: the page's script sent this act, not the owner's own typing.
	FromPage bool `json:"from_page,omitempty"`
	// A file act's name (made safe), MIME type and size; never its stored id.
	Name string `json:"name,omitempty"`
	MIME string `json:"mime,omitempty"`
	Size int64  `json:"size,omitempty"`
	// HasMedia and MediaMIME indicate that GET /board/<name>/media/<id> serves
	// a safe raster image for this entry; never its stored FileID.
	HasMedia  bool   `json:"has_media,omitempty"`
	MediaMIME string `json:"media_mime,omitempty"`
	// Selection is a pencil act's, as C3 checked and completed it.
	Selection json.RawMessage `json:"selection,omitempty"`
}

// loadBoards reads every board. A board whose record is unreadable, or two
// boards with one number, fail the load: a board skipped here could have its
// number given to a new board and receive the old one's held messages.
func loadBoards(directory string, logger stateLogger) (map[string]*boardState, error) {
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return nil, fmt.Errorf("board: create boards directory: %w", err)
	}
	if err := os.Chmod(directory, 0o700); err != nil {
		return nil, fmt.Errorf("board: protect boards directory: %w", err)
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		return nil, fmt.Errorf("board: list boards: %w", err)
	}
	boards := make(map[string]*boardState)
	owners := make(map[int64]string)
	for _, entry := range entries {
		if !entry.IsDir() || !channel.IsValidBoardName(entry.Name()) {
			continue
		}
		board, err := loadBoard(filepath.Join(directory, entry.Name()), entry.Name(), logger)
		if err != nil {
			return nil, err
		}
		if other, taken := owners[board.record.Number]; taken {
			return nil, fmt.Errorf("board: boards %q and %q share number %d", other, board.name, board.record.Number)
		}
		owners[board.record.Number] = board.name
		boards[board.name] = board
	}
	return boards, nil
}

func loadBoard(directory, name string, logger stateLogger) (*boardState, error) {
	data, err := os.ReadFile(filepath.Join(directory, boardRecordName))
	if err != nil {
		return nil, fmt.Errorf("board: read %q: %w", name, err)
	}
	var record boardRecord
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&record); err != nil || record.Number <= 0 || record.Rev < 0 {
		return nil, fmt.Errorf("board: %q has an invalid %s", name, boardRecordName)
	}
	board := newBoardState(name, record)
	media, err := loadBoardMediaIndex(directory, name, logger)
	if err != nil {
		return nil, err
	}
	board.media = media
	if err := board.loadLog(filepath.Join(directory, boardLogName), logger); err != nil {
		return nil, err
	}
	if err := board.finishPublish(directory); err != nil {
		logger.Logf("board: %q starts at page %d: %v", name, board.record.Rev, err)
	}
	if board.putBack != nil && board.putBack.rev != board.record.Rev {
		board.putBack = nil // an older broker published over it unlogged, or its file is gone
	}
	return board, nil
}

// finishPublish moves the record on to a version that was logged but whose
// record was never saved (publishLocked died in between, or its disk was full).
func (board *boardState) finishPublish(directory string) error {
	if len(board.versions) == 0 {
		return nil
	}
	newest := board.versions[len(board.versions)-1].Rev
	if newest <= board.record.Rev {
		return nil
	}
	page, err := os.ReadFile(boardRevisionPath(directory, newest))
	if err != nil {
		return err
	}
	board.record.Rev, board.record.Title = newest, pageTitle(page, board.name)
	return saveBoardRecord(directory, board.record)
}

func loadBoardMediaIndex(directory, name string, logger stateLogger) (map[int64]boardMediaRef, error) {
	index := make(map[int64]boardMediaRef)
	path := filepath.Join(directory, boardMediaIndexName)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return index, nil
	}
	if err != nil {
		return nil, fmt.Errorf("board: read %q %s: %w", name, boardMediaIndexName, err)
	}
	var raw map[string]boardMediaRef
	if err := json.Unmarshal(data, &raw); err != nil {
		logger.Logf("board: %q ignoring corrupt %s: %v", name, boardMediaIndexName, err)
		return index, nil
	}
	for rawID, ref := range raw {
		id, parseErr := strconv.ParseInt(rawID, 10, 64)
		if parseErr != nil || id <= 0 || !isBoardFileID(ref.FileID) || !isBoardRasterImageMIME(ref.MIME) {
			logger.Logf("board: %q skipping invalid %s entry %q", name, boardMediaIndexName, rawID)
			continue
		}
		index[id] = ref
	}
	return index, nil
}

func saveBoardMediaIndex(directory string, index map[int64]boardMediaRef) error {
	raw := make(map[string]boardMediaRef, len(index))
	for id, ref := range index {
		raw[strconv.FormatInt(id, 10)] = ref
	}
	data, err := json.Marshal(raw)
	if err != nil {
		return err
	}
	if err := osutil.WriteFileAtomicNoFollow(filepath.Join(directory, boardMediaIndexName), append(data, '\n'), 0o600); err != nil {
		return fmt.Errorf("board: save %s: %w", boardMediaIndexName, err)
	}
	return nil
}

func isBoardFileID(fileID string) bool {
	decoded, err := hex.DecodeString(fileID)
	return err == nil && len(decoded) == 16 && hex.EncodeToString(decoded) == fileID
}

// loadLog replays log.jsonl into memory. A torn last line (a crash mid-append)
// is cut off so the next append starts on a line of its own; one that lacks only
// its newline is whole, and gets it instead.
func (board *boardState) loadLog(path string, logger stateLogger) error {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("board: read %q log: %w", board.name, err)
	}
	lastLine := data[bytes.LastIndexByte(data, '\n')+1:]
	if json.Valid(lastLine) {
		if err := endLastLine(path); err != nil {
			return fmt.Errorf("board: end last %q log line: %w", board.name, err)
		}
	} else if torn := len(lastLine); torn > 0 {
		data = data[:len(data)-torn]
		if err := os.Truncate(path, int64(len(data))); err != nil {
			return fmt.Errorf("board: cut torn %q log line: %w", board.name, err)
		}
		logger.Logf("board: %q log ended in a torn line; cut %d bytes", board.name, torn)
	}
	for index, line := range bytes.Split(data, []byte{'\n'}) {
		if len(line) == 0 {
			continue
		}
		var entry boardLogEntry
		if err := json.Unmarshal(line, &entry); err != nil || entry.Seq <= board.lastSeq {
			logger.Logf("board: %q skipping corrupt log line %d", board.name, index+1)
			continue
		}
		board.remember(entry)
	}
	return nil
}

// createBoardDirectory builds the board in a hidden staging directory and
// renames it into place, so a crash never leaves a board without its record.
func createBoardDirectory(root, name string, record boardRecord) error {
	staging, err := os.MkdirTemp(root, "."+name+"-")
	if err != nil {
		return fmt.Errorf("board: stage %q: %w", name, err)
	}
	defer os.RemoveAll(staging)
	if err := os.Mkdir(filepath.Join(staging, boardPagesName), 0o700); err != nil {
		return fmt.Errorf("board: stage %q pages: %w", name, err)
	}
	if err := saveBoardRecord(staging, record); err != nil {
		return err
	}
	if err := os.Rename(staging, filepath.Join(root, name)); err != nil {
		return fmt.Errorf("board: create %q: %w", name, err)
	}
	return syncDirectory(root)
}

func saveBoardRecord(directory string, record boardRecord) error {
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	if err := osutil.WriteFileAtomicNoFollow(filepath.Join(directory, boardRecordName), append(data, '\n'), 0o600); err != nil {
		return fmt.Errorf("board: save %s: %w", boardRecordName, err)
	}
	return nil
}

func appendBoardLog(directory string, entry boardLogEntry) error {
	line, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(filepath.Join(directory, boardLogName), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("board: open log: %w", err)
	}
	err = appendBoardLine(file, append(line, '\n'))
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return fmt.Errorf("board: append log: %w", err)
	}
	return nil
}

// boardLogFile is the open log.jsonl that appendBoardLine writes to; a test
// stands in a disk that fills up mid-line.
type boardLogFile interface {
	io.Writer
	Stat() (os.FileInfo, error)
	Sync() error
	Truncate(size int64) error
}

// appendBoardLine appends one whole line, or nothing: a failed write (a full
// disk writes part of it) is cut back to the size before, or the fragment
// would join the next line and both would be skipped as corrupt at the next
// load, a delivered entry gone with them.
func appendBoardLine(file boardLogFile, line []byte) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if _, err = file.Write(line); err == nil {
		err = file.Sync()
	}
	if err != nil {
		if cutErr := file.Truncate(info.Size()); cutErr != nil {
			err = errors.Join(err, fmt.Errorf("cut back the partial line: %w", cutErr))
		}
	}
	return err
}

func boardRevisionPath(directory string, rev int64) string {
	return filepath.Join(directory, boardPagesName, strconv.FormatInt(rev, 10)+".html")
}

// storeBoardRevision keeps page as version rev. No version is ever deleted; a
// limit on what a board keeps would belong here, and the history already lists
// only the versions whose file exists.
func storeBoardRevision(directory string, rev int64, page []byte) error {
	if err := osutil.WriteFileAtomicNoFollow(boardRevisionPath(directory, rev), page, 0o600); err != nil {
		return fmt.Errorf("board: store revision %d: %w", rev, err)
	}
	return nil
}

type headSniffer struct {
	buf []byte
	max int
}

func (s *headSniffer) Write(p []byte) (int, error) {
	if rem := s.max - len(s.buf); rem > 0 {
		n := min(rem, len(p))
		s.buf = append(s.buf, p[:n]...)
	}
	return len(p), nil
}

func (s *headSniffer) sniffMIME() string {
	if len(s.buf) == 0 {
		return ""
	}
	mediaType, _, _ := mime.ParseMediaType(http.DetectContentType(s.buf))
	return mediaType
}

// receiveBoardFile streams a file act's body into a temporary file beside the
// kept ones, hashing it and sniffing its first 512 bytes on the way: its id is
// the hash's first 16 bytes.
func (c *Channel) receiveBoardFile(body io.Reader) (temporary, fileID, sniffedMIME string, size int64, err error) {
	directory, err := c.ensurePrivateDirectory(boardFilesDirectory)
	if err != nil {
		return "", "", "", 0, err
	}
	file, err := channel.CreateTemp(directory, "upload-*")
	if err != nil {
		return "", "", "", 0, err
	}
	hash := sha256.New()
	sniffer := &headSniffer{max: 512}
	size, err = io.Copy(io.MultiWriter(file, hash, sniffer), body)
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(file.Name())
		return "", "", "", 0, err
	}
	return file.Name(), hex.EncodeToString(hash.Sum(nil)[:16]), sniffer.sniffMIME(), size, nil
}

// keepBoardFile puts a received file in place as board-files/<id> and triggers
// background retention pruning without blocking the upload request.
func (c *Channel) keepBoardFile(temporary, fileID string) error {
	directory, err := c.stateSubdirectory(boardFilesDirectory)
	if err == nil {
		err = os.Rename(temporary, filepath.Join(directory, fileID))
	}
	if err == nil {
		err = syncDirectory(directory)
	}
	if err == nil {
		c.pruneStateFilesAsync(boardFilesDirectory, "")
	}
	return err
}

// boardFileExtensions name a file copied out for the agent by its sniffed type,
// when its id carries no extension of the owner's, so an image or a PDF opens as one.
var boardFileExtensions = map[string]string{"image/png": ".png", "image/jpeg": ".jpg", "image/gif": ".gif", "image/webp": ".webp",
	"application/pdf": ".pdf", "application/zip": ".zip", "text/plain": ".txt", "text/html": ".html", "text/xml": ".xml"}

// ownFileExtension is the lowercased extension of the owner's name for a file:
// a dot, then 1 to 10 ASCII letters or digits, at least one a letter ("v1.2"
// has none). Anything else is "".
func ownFileExtension(name string) string {
	extension := strings.ToLower(filepath.Ext(name))
	if !fileExtensionPattern.MatchString(extension) || strings.Trim(extension, ".0123456789") == "" {
		return ""
	}
	return extension
}

var fileExtensionPattern = regexp.MustCompile(`^\.[a-z0-9]{1,10}$`)

// splitBoardFileID splits a file id the session was given (boardAct.attachmentID)
// into the stored id and the owner's extension. Any other string comes back
// whole, which no store takes for an id.
func splitBoardFileID(fileID string) (id, extension string) {
	id, _, _ = strings.Cut(fileID, ".")
	extension = fileID[len(id):]
	if extension != ownFileExtension(extension) {
		return fileID, ""
	}
	return id, extension
}

// copyBoardFile copies a stored file into dir as <id><extension>; without an
// extension, it is the one of the type the file's first 512 bytes show.
func copyBoardFile(stored, dir, extension string) (string, error) {
	file, err := os.Open(stored)
	if err != nil {
		return "", err
	}
	head := make([]byte, 512)
	read, _ := io.ReadFull(file, head)
	_ = file.Close()
	mediaType, _, _ := mime.ParseMediaType(http.DetectContentType(head[:read]))
	temporary, _, err := channel.CopyToTemp(stored, dir, "*.part")
	if err != nil {
		return "", err
	}
	if extension == "" {
		extension = boardFileExtensions[mediaType]
	}
	path := filepath.Join(dir, filepath.Base(stored)+extension)
	if err := os.Rename(temporary, path); err != nil {
		_ = os.Remove(temporary)
		return "", err
	}
	return path, nil
}

// readBoardPage loads the one HTML file an agent sends as a board's page.
func readBoardPage(media []c3types.MediaItem) ([]byte, error) {
	if len(media) != 1 {
		return nil, errors.New("board: send exactly one HTML file per page")
	}
	item := media[0]
	if item.Kind != c3types.MediaFile || item.Path == "" || item.URL != "" {
		return nil, fmt.Errorf("board: a page must be one local HTML file (kind %q, path, no URL)", c3types.MediaFile)
	}
	name := cmp.Or(item.Name, filepath.Base(item.Path))
	if _, ok := allowedDocumentExtension(name); !ok {
		return nil, fmt.Errorf("board: %q is not an .html or .htm file", name)
	}
	// Stat before opening: opening a FIFO would block the send.
	if info, err := os.Stat(item.Path); err != nil || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("board: %q is not a readable regular file", item.Path)
	}
	file, err := os.Open(item.Path)
	if err != nil {
		return nil, fmt.Errorf("board: open page: %w", err)
	}
	defer file.Close()
	if info, err := file.Stat(); err != nil || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("board: %q changed while opening", item.Path)
	}
	page, err := io.ReadAll(io.LimitReader(file, channel.BoardPageMaxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("board: read page: %w", err)
	}
	if len(page) > channel.BoardPageMaxBytes {
		return nil, fmt.Errorf("board: page is over the %d-byte (5 MiB) limit", channel.BoardPageMaxBytes)
	}
	return page, nil
}

func loadOrCreateBoardKey(path string) ([]byte, error) {
	key, err := os.ReadFile(path)
	if err == nil {
		if len(key) != boardKeyBytes {
			return nil, fmt.Errorf("board: %s must hold %d bytes", boardKeyName, boardKeyBytes)
		}
		return key, os.Chmod(path, 0o600)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("board: read %s: %w", boardKeyName, err)
	}
	key = make([]byte, boardKeyBytes)
	if _, err := rand.Read(key); err != nil {
		return nil, err
	}
	if err := osutil.WriteFileAtomicNoFollow(path, key, 0o600); err != nil {
		return nil, fmt.Errorf("board: save %s: %w", boardKeyName, err)
	}
	return key, nil
}

// boardNameIsReserved: "assets" names the shell's asset path, never a board.
func boardNameIsReserved(name string) bool { return "/board/"+name+"/" == channel.BoardAssetPathPrefix }
