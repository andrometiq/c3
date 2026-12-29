package web

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/osutil"
)

// Files sent through upload links live under <web state dir>/uploads:
// state.json is every link, selection and file record, and files/<id> holds
// the bytes, whose length is the offset an upload resumes from.
const (
	uploadsDirectory = "uploads"
	uploadStateName  = "state.json"
	uploadFilesName  = "files"
	uploadIDPrefix   = "up-"

	uploadLinkTTL       = 24 * time.Hour      // after its last use
	uploadIdleClose     = 30 * time.Minute    // a selection this idle delivers what it has
	uploadUnfinishedTTL = 24 * time.Hour      // an unfinished file without progress
	uploadUnfetchedTTL  = 14 * 24 * time.Hour // a delivered file no session fetched
	uploadRecordTTL     = 90 * 24 * time.Hour // the record of a removed file; queue rows live as long
	uploadSaveInterval  = time.Minute         // between saves that only move a last-use time

	uploadMaxFiles    = 2000
	uploadMaxUnzipped = 10 // more files than this, or a folder, arrive as one zip
	uploadPieceLimit  = 8 << 20
	uploadStall       = 30 * time.Second // of silence ends a piece
)

// uploadDiskFloor is kept free on the disk whatever is uploaded.
const uploadDiskFloor = 512 << 20

// uploadRefusal is an upload error the page puts into words by its code.
type uploadRefusal struct {
	status int
	code   string
}

func (r *uploadRefusal) Error() string { return "upload refused: " + r.code }

var (
	errUploadLink       = &uploadRefusal{http.StatusGone, "expired"}
	errUploadFile       = &uploadRefusal{http.StatusNotFound, "not_found"}
	errUploadInvalid    = &uploadRefusal{http.StatusBadRequest, "invalid"}
	errUploadClosed     = &uploadRefusal{http.StatusConflict, "closed"}
	errUploadIncomplete = &uploadRefusal{http.StatusConflict, "incomplete"}
	errUploadOffset     = &uploadRefusal{http.StatusConflict, "offset"}
	errUploadTooMany    = &uploadRefusal{http.StatusRequestEntityTooLarge, "too_many_files"}
	errUploadTooBig     = &uploadRefusal{http.StatusRequestEntityTooLarge, "too_big_in_all"}
	errUploadStoreFull  = &uploadRefusal{http.StatusInsufficientStorage, "store_full"}
	errUploadDiskFull   = &uploadRefusal{http.StatusInsufficientStorage, "no_space"}
	errUploadCut        = &uploadRefusal{http.StatusRequestTimeout, "cut"}
	errUploadClaimed    = &uploadRefusal{http.StatusConflict, "conflict"}
	errBoardUploadsOff  = &uploadRefusal{http.StatusNotImplemented, "uploads_off"} // not 503, which a board's shell tries again
	errUploadsStopped   = &uploadRefusal{http.StatusServiceUnavailable, "offline"}
)

type uploadStage string

// A selection's life. Everything after open is the broker's to move on.
const (
	uploadOpen      uploadStage = "open"
	uploadClosed    uploadStage = "closed"
	uploadAnnounced uploadStage = "announced"
	uploadDelivered uploadStage = "delivered"
)

type uploadState struct {
	Links      map[string]*uploadLink      `json:"links"`
	Selections map[string]*uploadSelection `json:"selections"`
}

type uploadLink struct {
	Route    channel.UploadRoute `json:"route"`
	Created  time.Time           `json:"created"`
	LastUsed time.Time           `json:"last_used"`
}

// uploadSelection is what the owner picked at once: one delivery.
type uploadSelection struct {
	Link      string              `json:"link"`
	Route     channel.UploadRoute `json:"route"` // outlives the link
	Sender    c3types.Sender      `json:"sender"`
	Stage     uploadStage         `json:"stage"`
	Progress  time.Time           `json:"progress"` // when bytes last came, then when it closed
	Files     []*uploadFile       `json:"files,omitempty"`
	Missing   int                 `json:"missing,omitempty"`
	Items     []*uploadItem       `json:"items,omitempty"` // what the session gets, once packed
	MessageID int64               `json:"message_id,omitempty"`
	ClaimedBy string              `json:"claimed_by,omitempty"` // the board act this one file is for

	zipPath string // of the zip being written, under the store's lock
}

// uploadFile is one file as the owner's browser sends it.
type uploadFile struct {
	ID          string `json:"id"`
	Path        string `json:"path"` // cleaned, relative, with /
	Size        int64  `json:"size"`
	Fingerprint string `json:"fingerprint"`

	received int64 // written only by the file's uploadWriter, under the store's lock
}

func (f *uploadFile) isComplete() bool { return f.received == f.Size }

// uploadItem is one file as the session fetches it.
type uploadItem struct {
	ID      string    `json:"id"`
	Name    string    `json:"name"`
	Size    int64     `json:"size"`
	Fetched time.Time `json:"fetched,omitzero"`
	Removed time.Time `json:"removed,omitzero"`
}

// uploadWriter is the one request at work on a file. A newer request takes the
// file over: after a network change the old connection can stay silent for long,
// and it must not hold up the new one.
type uploadWriter struct {
	mu              sync.Mutex
	setReadDeadline func(time.Time) error
	isOver          bool
	finished        chan struct{}
}

func (w *uploadWriter) keepAlive() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.isOver {
		_ = w.setReadDeadline(time.Now().Add(uploadStall))
	}
}

func (w *uploadWriter) interrupt() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.isOver {
		w.isOver = true
		_ = w.setReadDeadline(time.Now())
	}
}

type uploadStore struct {
	directory      string
	cacheDirectory string // where fetched files go, for the session to read
	maxFile        int64
	maxTotal       int64
	now            func() time.Time
	logf           func(format string, args ...any)
	diskFree       func(directory string) (int64, error)

	mu        sync.Mutex // guards what follows
	state     uploadState
	saved     []byte // state.json's content
	savedAt   time.Time
	writers   map[string]*uploadWriter
	isStopped bool

	actMu    sync.Mutex               // serializes per-file claim/admit/pending setup and settle; never held across broker waits
	inFlight map[string]chan struct{} // fileID -> closed when the active act on fileID settles; guarded by actMu
	fetchMu  sync.Mutex               // one fetch at a time; a move across disks is slow, so mu isn't held
}

func (s *uploadStore) markActInFlightLocked(fileID string) chan struct{} {
	if s.inFlight == nil {
		s.inFlight = make(map[string]chan struct{})
	}
	done := make(chan struct{})
	s.inFlight[fileID] = done
	return done
}

func (s *uploadStore) clearActInFlightLocked(fileID string, done chan struct{}) {
	if s.inFlight != nil && s.inFlight[fileID] == done {
		delete(s.inFlight, fileID)
		close(done)
	}
}

// openUploadStore reads the state. An unreadable state is an error, never an
// empty store: that would sweep away files sessions still wait for.
func openUploadStore(directory string, limits mappings.WebUpload, now func() time.Time, logf func(string, ...any)) (*uploadStore, error) {
	cacheDirectory, err := channel.AttachmentCacheDir(channel.UploadCacheName)
	if err != nil {
		return nil, err
	}
	maxFileMB, maxTotalMB := limits.LimitsMB()
	s := &uploadStore{
		directory: directory, cacheDirectory: cacheDirectory,
		maxFile: maxFileMB << 20, maxTotal: maxTotalMB << 20,
		now: now, logf: logf, diskFree: diskFree,
		state:   uploadState{Links: map[string]*uploadLink{}, Selections: map[string]*uploadSelection{}},
		writers: map[string]*uploadWriter{},
	}
	if err := os.MkdirAll(filepath.Join(directory, uploadFilesName), 0o700); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(filepath.Join(directory, uploadStateName))
	if err == nil {
		err = json.Unmarshal(data, &s.state)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("read %s: %w", uploadStateName, err)
	}
	return s, s.readFiles()
}

// readFiles takes each file's offset from its length on disk and removes the
// files no record names, which a crash left behind.
func (s *uploadStore) readFiles() error {
	entries, err := os.ReadDir(filepath.Join(s.directory, uploadFilesName))
	if err != nil {
		return err
	}
	isKnown := map[string]bool{}
	for _, selection := range s.state.Selections {
		for _, item := range selection.Items {
			isKnown[item.ID] = true
		}
		for _, file := range selection.Files {
			if selection.Items != nil {
				file.received = file.Size // packed: its bytes are the items' now
				continue
			}
			isKnown[file.ID] = true
			if info, err := os.Lstat(s.filePath(file.ID)); err == nil {
				file.received = min(info.Size(), file.Size)
			}
		}
	}
	for _, entry := range entries {
		if !isKnown[entry.Name()] {
			_ = os.Remove(s.filePath(entry.Name()))
		}
	}
	return nil
}

func (s *uploadStore) filePath(id string) string {
	return filepath.Join(s.directory, uploadFilesName, id)
}

func (s *uploadStore) saveLocked() error {
	data, err := json.Marshal(s.state)
	if err == nil && !bytes.Equal(data, s.saved) {
		err = osutil.WriteFileAtomicNoFollow(filepath.Join(s.directory, uploadStateName), data, 0o600)
	}
	if err != nil {
		return fmt.Errorf("save uploads: %w", err)
	}
	s.saved, s.savedAt = data, s.now()
	return nil
}

// stop ends the open requests, so a stopping channel doesn't wait for them;
// what they wrote stays.
func (s *uploadStore) stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.isStopped = true
	for _, writer := range s.writers {
		writer.interrupt()
	}
}

func (s *uploadStore) createLink(route channel.UploadRoute) (string, time.Time, error) {
	id, err := randomHexID()
	if err != nil {
		return "", time.Time{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	s.state.Links[id] = &uploadLink{Route: route, Created: now, LastUsed: now}
	return id, now.Add(uploadLinkTTL), s.saveLocked()
}

// linkFor returns the live link of a route without a topic, or a new one. The
// oldest, so a page that is opened again knows what it left unfinished.
func (s *uploadStore) linkFor(route channel.UploadRoute) (string, error) {
	s.mu.Lock()
	oldest := ""
	for id, link := range s.state.Links {
		if link.Route == route && s.now().Sub(link.LastUsed) < uploadLinkTTL && (oldest == "" || link.Created.Before(s.state.Links[oldest].Created)) {
			oldest = id
		}
	}
	if oldest != "" {
		defer s.mu.Unlock()
		_, err := s.linkLocked(oldest)
		return oldest, err
	}
	s.mu.Unlock()
	id, _, err := s.createLink(route)
	return id, err
}

// linkLocked returns a live link and counts this as a use of it.
func (s *uploadStore) linkLocked(id string) (*uploadLink, error) {
	if s.isStopped {
		return nil, errUploadsStopped
	}
	link := s.state.Links[id]
	now := s.now()
	if link == nil || now.Sub(link.LastUsed) >= uploadLinkTTL {
		return nil, errUploadLink
	}
	link.LastUsed = now
	if now.Sub(s.savedAt) >= uploadSaveInterval {
		return link, s.saveLocked()
	}
	return link, nil
}

func (s *uploadStore) useLink(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.linkLocked(id)
	return err
}

// routeOf is where a link's files go; an unknown link has the zero route.
func (s *uploadStore) routeOf(id string) channel.UploadRoute {
	s.mu.Lock()
	defer s.mu.Unlock()
	if link := s.state.Links[id]; link != nil {
		return link.Route
	}
	return channel.UploadRoute{}
}

// uploadWanted is one file of a selection as the page names it.
type uploadWanted struct {
	Path        string `json:"path"`
	Size        int64  `json:"size"`
	Fingerprint string `json:"fingerprint"`
}

// uploadTicket answers one uploadWanted: the file's id and the offset C3 has,
// or why it can't come.
type uploadTicket struct {
	ID     string `json:"id,omitempty"`
	Offset int64  `json:"offset"`
	Error  string `json:"error,omitempty"`
}

// register opens a selection, or repeats the answer for one already open. A file
// this link has an undelivered copy of (the same fingerprint, path and size)
// carries on from there.
func (s *uploadStore) register(linkID, selectionID string, sender c3types.Sender, wanted []uploadWanted) ([]uploadTicket, error) {
	if !isBoardFileID(selectionID) || len(wanted) == 0 {
		return nil, errUploadInvalid
	}
	if len(wanted) > uploadMaxFiles {
		return nil, errUploadTooMany
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	link, err := s.linkLocked(linkID)
	if err != nil {
		return nil, err
	}
	selection := s.state.Selections[selectionID]
	if selection != nil && (selection.Link != linkID || selection.Stage != uploadOpen) {
		return nil, errUploadClosed
	}

	undelivered := map[uploadWanted][]*uploadFile{}
	for _, other := range s.state.Selections {
		if other.Link == linkID && other.Stage == uploadOpen {
			for _, file := range other.Files {
				key := uploadWanted{file.Path, file.Size, file.Fingerprint}
				undelivered[key] = append(undelivered[key], file)
			}
		}
	}
	tickets := make([]uploadTicket, len(wanted))
	files := make([]*uploadFile, 0, len(wanted))
	isTaken := map[*uploadFile]bool{}
	var remaining, total int64
	for i, want := range wanted {
		want.Path = cleanUploadPath(want.Path)
		if want.Size < 0 || !validSHA256(want.Fingerprint) {
			return nil, errUploadInvalid
		}
		if want.Size > s.maxFile {
			tickets[i].Error = "file_too_big"
			continue
		}
		var file *uploadFile
		if candidates := undelivered[want]; len(candidates) > 0 {
			sort.Slice(candidates, func(a, b int) bool { return candidates[a].received > candidates[b].received })
			file, undelivered[want] = candidates[0], candidates[1:]
			isTaken[file] = true
		} else {
			id, err := randomHexID()
			if err != nil {
				return nil, err
			}
			file = &uploadFile{ID: uploadIDPrefix + id, Path: want.Path, Size: want.Size, Fingerprint: want.Fingerprint}
		}
		files = append(files, file)
		tickets[i] = uploadTicket{ID: file.ID, Offset: file.received}
		remaining += file.Size - file.received
		total += file.Size
	}
	if len(files) == 0 {
		return tickets, nil
	}
	evict, err := s.checkRoomLocked(selection, files, isTaken, remaining, total)
	if err != nil {
		return nil, err
	}

	var createdZero []string
	for _, file := range files {
		if file.Size == 0 && !isTaken[file] {
			if err := os.WriteFile(s.filePath(file.ID), nil, 0o600); err != nil {
				for _, id := range createdZero {
					_ = removeIfPresent(s.filePath(id))
				}
				return nil, err
			}
			createdZero = append(createdZero, file.ID)
		}
	}
	wasNew := selection == nil
	var prevSelection uploadSelection
	if !wasNew {
		prevSelection = *selection
	} else {
		selection = &uploadSelection{Link: linkID, Route: link.Route, Stage: uploadOpen}
		s.state.Selections[selectionID] = selection
	}
	type selectionSnapshot struct {
		selection *uploadSelection
		files     []*uploadFile
	}
	var otherSnapshots map[string]selectionSnapshot
	for id, other := range s.state.Selections {
		if other.Stage != uploadOpen {
			continue
		}
		before := other.Files
		kept := keepUploadFiles(before, func(file *uploadFile) bool { return !isTaken[file] })
		if len(kept) == len(before) {
			continue
		}
		if other != selection {
			if otherSnapshots == nil {
				otherSnapshots = make(map[string]selectionSnapshot)
			}
			otherSnapshots[id] = selectionSnapshot{selection: other, files: before}
		}
		other.Files = kept
		if len(other.Files) == 0 && other != selection {
			delete(s.state.Selections, id)
		}
	}
	// Without a hash (plain HTTP) a file picked again starts over: what came of it before a reload is not a missing file.
	isJoining := map[uploadWanted]bool{}
	for _, file := range files {
		isJoining[uploadWanted{Path: file.Path, Size: file.Size}] = true
	}
	var replaced []*uploadFile
	selection.Files = keepUploadFiles(selection.Files, func(file *uploadFile) bool {
		if file.isComplete() || s.writers[file.ID] != nil || !isJoining[uploadWanted{Path: file.Path, Size: file.Size}] {
			return true
		}
		replaced = append(replaced, file)
		return false
	})
	now := s.now()
	selection.Files = append(selection.Files, files...)
	selection.Sender = sender
	selection.Progress = now
	for _, item := range evict {
		item.Removed = now
	}
	if err := s.saveLocked(); err != nil {
		for _, item := range evict {
			item.Removed = time.Time{}
		}
		if wasNew {
			delete(s.state.Selections, selectionID)
		} else {
			*selection = prevSelection
		}
		for id, snapshot := range otherSnapshots {
			snapshot.selection.Files = snapshot.files
			s.state.Selections[id] = snapshot.selection
		}
		for _, id := range createdZero {
			_ = removeIfPresent(s.filePath(id))
		}
		return nil, err
	}
	for _, item := range evict {
		s.unlinkItemLocked(item)
	}
	for _, file := range replaced {
		_ = removeIfPresent(s.filePath(file.ID))
	}
	return tickets, nil
}

func keepUploadFiles(files []*uploadFile, isKept func(*uploadFile) bool) []*uploadFile {
	kept := make([]*uploadFile, 0, len(files))
	for _, file := range files {
		if isKept(file) {
			kept = append(kept, file)
		}
	}
	return kept
}

// checkRoomLocked refuses a selection that can't fit, before a byte of it comes:
// in C3's own total, for which fetched files give way, and on the disk, where a
// selection that becomes a zip needs its size twice until it is packed. Other
// uploads count with what they still need. selection is the one files join, if
// it exists already.
func (s *uploadStore) checkRoomLocked(selection *uploadSelection, files []*uploadFile, isTaken map[*uploadFile]bool, remaining, total int64) ([]*uploadItem, error) {
	if total > s.maxTotal {
		return nil, errUploadTooBig
	}
	var largestZip int64 // zips are packed one at a time, and each makes room for the next
	for _, other := range s.state.Selections {
		if other.Items != nil {
			continue
		}
		isIdle := s.now().Sub(other.Progress) >= uploadIdleClose
		kept := keepUploadFiles(other.Files, func(file *uploadFile) bool { return !isTaken[file] && (!isIdle || file.isComplete()) })
		for _, file := range kept {
			remaining += file.Size - file.received
		}
		if other == selection {
			files = append(kept, files...)
			continue
		}
		zipRemaining := zipBytes(kept)
		if info, err := os.Stat(other.zipPath); err == nil { // being written: that much is off the free space already
			zipRemaining -= info.Size()
		}
		largestZip = max(largestZip, zipRemaining)
	}
	largestZip = max(largestZip, zipBytes(files))
	free, err := s.diskFree(s.directory)
	if err != nil {
		return nil, err
	}
	if free-uploadDiskFloor < remaining+largestZip {
		return nil, errUploadDiskFull
	}
	evict, ok := s.roomPlanLocked(remaining)
	if !ok {
		return nil, errUploadStoreFull
	}
	return evict, nil
}

// take makes the caller the file's one writer, ending the request that was.
// release must follow.
func (s *uploadStore) take(ctx context.Context, linkID, fileID string, setReadDeadline func(time.Time) error) (*uploadFile, *uploadWriter, error) {
	for {
		s.mu.Lock()
		if _, err := s.linkLocked(linkID); err != nil {
			s.mu.Unlock()
			return nil, nil, err
		}
		_, file := s.fileLocked(linkID, fileID)
		if file == nil {
			s.mu.Unlock()
			return nil, nil, errUploadFile
		}
		current := s.writers[fileID]
		if current == nil {
			writer := &uploadWriter{setReadDeadline: setReadDeadline, finished: make(chan struct{})}
			s.writers[fileID] = writer
			s.mu.Unlock()
			return file, writer, nil
		}
		s.mu.Unlock()
		current.interrupt()
		select {
		case <-current.finished:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
}

func (s *uploadStore) release(file *uploadFile, writer *uploadWriter) {
	writer.mu.Lock()
	writer.isOver = true
	writer.mu.Unlock()
	s.mu.Lock()
	delete(s.writers, file.ID)
	s.mu.Unlock()
	close(writer.finished)
}

func (s *uploadStore) fileLocked(linkID, fileID string) (*uploadSelection, *uploadFile) {
	for _, selection := range s.state.Selections {
		if selection.Link != linkID {
			continue
		}
		for _, file := range selection.Files {
			if file.ID == fileID {
				return selection, file
			}
		}
	}
	return nil, nil
}

// checkDisk refuses to go on with an unfinished file when the disk is short. A
// refusal sent while a piece still comes can look like a dropped connection, so
// asking for the offset repeats it.
func (s *uploadStore) checkDisk(file *uploadFile) error {
	if file.isComplete() {
		return nil
	}
	free, err := s.diskFree(s.directory)
	if err != nil {
		return err
	}
	if free < uploadDiskFloor {
		return errUploadDiskFull
	}
	return nil
}

// append adds one piece at offset, which must be the file's own. What came of a
// piece that was cut is kept and counted once it is on disk.
func (s *uploadStore) append(linkID string, file *uploadFile, offset int64, piece io.Reader) error {
	if offset != file.received {
		return errUploadOffset
	}
	if file.isComplete() {
		return nil
	}
	if err := s.checkDisk(file); err != nil {
		return err
	}
	part, err := os.OpenFile(s.filePath(file.ID), os.O_CREATE|os.O_WRONLY|openNoFollow, 0o600)
	if err != nil {
		return err
	}
	defer part.Close()
	if err := part.Truncate(offset); err != nil { // bytes past it were never counted
		return err
	}
	if _, err := part.Seek(offset, io.SeekStart); err != nil {
		return err
	}
	written, pieceErr := io.Copy(part, piece)
	if err := part.Sync(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	file.received = offset + written
	if selection, _ := s.fileLocked(linkID, file.ID); selection != nil && written > 0 {
		selection.Progress = s.now()
	}
	return pieceErr
}

// remove takes an undelivered file out of its selection.
func (s *uploadStore) remove(linkID string, file *uploadFile) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	selection, _ := s.fileLocked(linkID, file.ID)
	if selection == nil {
		return errUploadFile
	}
	if selection.Stage != uploadOpen {
		return errUploadClosed
	}
	before := selection.Files
	selection.Files = keepUploadFiles(before, func(other *uploadFile) bool { return other != file })
	if err := s.saveLocked(); err != nil {
		selection.Files = before // or its bytes would stay with no record of them
		return err
	}
	return removeIfPresent(s.filePath(file.ID))
}

// finish closes a selection for delivery once every file the page names has
// arrived, and tells how many did and didn't. Asked again it says the same.
func (s *uploadStore) finish(linkID, selectionID string, fileIDs []string) (received, missing int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.linkLocked(linkID); err != nil {
		return 0, 0, err
	}
	selection := s.state.Selections[selectionID]
	if selection == nil || selection.Link != linkID {
		return 0, 0, errUploadFile
	}
	if selection.Stage != uploadOpen {
		return len(selection.Files), selection.Missing, nil
	}
	isNamed := make(map[string]bool, len(fileIDs))
	for _, id := range fileIDs {
		isNamed[id] = true
	}
	complete := 0
	for _, file := range selection.Files {
		if file.isComplete() {
			complete++
		} else if isNamed[file.ID] {
			return 0, 0, errUploadIncomplete
		}
	}
	if complete == 0 {
		return 0, len(selection.Files), nil
	}
	if err := s.closeLocked(selection, true); err != nil {
		return 0, 0, err
	}
	return len(selection.Files), selection.Missing, s.saveLocked()
}

// closeLocked closes selection with its complete files. The unfinished ones stay
// resumable in an open selection: a new one when the page is done with this one
// (isPageDone), else this one, which the page may still come back to finish.
func (s *uploadStore) closeLocked(selection *uploadSelection, isPageDone bool) error {
	complete := keepUploadFiles(selection.Files, (*uploadFile).isComplete)
	unfinished := keepUploadFiles(selection.Files, func(file *uploadFile) bool { return !file.isComplete() })
	closing := selection
	if len(unfinished) > 0 {
		id, err := randomHexID()
		if err != nil {
			return err
		}
		other := *selection
		s.state.Selections[id] = &other
		if isPageDone {
			other.Files = unfinished
		} else {
			selection.Files = unfinished
			closing = &other
		}
	}
	hasCome := map[uploadWanted]bool{}
	for _, file := range complete {
		hasCome[uploadWanted{Path: file.Path, Size: file.Size}] = true
	}
	missing := keepUploadFiles(unfinished, func(file *uploadFile) bool { return !hasCome[uploadWanted{Path: file.Path, Size: file.Size}] }) // one started over while its last piece was open is not
	closing.Files, closing.Missing = complete, len(missing)
	closing.Stage, closing.Progress = uploadClosed, s.now()
	return nil
}

func removeIfPresent(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// cleanUploadPath makes the browser's path for a file a relative one that stays
// inside whatever it is unpacked into. C3 names the stored file itself.
func cleanUploadPath(raw string) string {
	var parts []string
	for _, part := range strings.Split(strings.ReplaceAll(raw, `\`, "/"), "/") {
		part = cleanUploadName(part)
		if part != "" && part != "." && part != ".." {
			parts = append(parts, part)
		}
	}
	if len(parts) == 0 {
		return "file"
	}
	return strings.Join(parts, "/")
}

// cleanUploadName is safeFileName that keeps a long name's extension.
func cleanUploadName(name string) string {
	extension := filepath.Ext(name)
	if runes := []rune(name); len(runes) > boardFileNameRunes && len(extension) <= 11 {
		name = string(runes[:boardFileNameRunes-len(extension)]) + extension
	}
	return safeFileName(name)
}
