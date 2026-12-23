package web

import (
	"archive/zip"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/channel"
)

// What happens to a selection once it is closed: packed, handed to the broker,
// fetched by the session, and in the end removed.

// sweep does the store's time-based work, packs closed selections, and returns
// what the broker still has to deliver and which delivered selections hold files
// nobody fetched in time.
func (s *uploadStore) sweep() (deliveries, unfetched []channel.UploadDelivery) {
	s.mu.Lock()
	if s.isStopped {
		s.mu.Unlock()
		return nil, nil
	}
	s.expireLocked()
	var closed []string
	for id, selection := range s.state.Selections {
		switch {
		case selection.Stage == uploadClosed && selection.Items == nil:
			closed = append(closed, id)
		case selection.Stage == uploadDelivered && selection.hasUnfetched() && s.now().Sub(selection.Progress) >= uploadUnfetchedTTL:
			unfetched = append(unfetched, selection.delivery(id))
		}
	}
	s.mu.Unlock()

	for _, id := range closed {
		if err := s.pack(id); err != nil {
			s.logf("web: upload %s is not packed yet, trying again: %v", id, err)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, selection := range s.state.Selections {
		if selection.Items != nil && (selection.Stage == uploadClosed || selection.Stage == uploadAnnounced) {
			deliveries = append(deliveries, selection.delivery(id))
		}
	}
	return deliveries, unfetched
}

func (s *uploadStore) expireLocked() {
	now := s.now()
	for id, link := range s.state.Links {
		if now.Sub(link.LastUsed) >= uploadLinkTTL {
			delete(s.state.Links, id)
		}
	}
	for id, selection := range s.state.Selections {
		idle := now.Sub(selection.Progress)
		switch {
		case selection.Stage == uploadOpen && s.isBeingWrittenLocked(selection):
		case selection.Stage == uploadOpen && idle >= uploadUnfinishedTTL && (!selection.hasComplete() || selection.isBoards()):
			for _, file := range selection.Files {
				s.logRemoval(removeIfPresent(s.filePath(file.ID)))
			}
			delete(s.state.Selections, id)
		case selection.Stage == uploadOpen && idle >= uploadIdleClose && selection.hasComplete() && !selection.isBoards():
			if err := s.closeLocked(selection, false); err != nil {
				s.logf("web: close idle upload: %v", err)
			}
		case selection.Stage == uploadDelivered && idle >= uploadRecordTTL && selection.isRemoved():
			delete(s.state.Selections, id)
		case selection.Stage == uploadDelivered && idle >= uploadLinkTTL:
			selection.Files = nil // kept only for a page that asks again
		}
	}
	s.makeRoomLocked(0) // the limit may be lower than it was
	if err := s.saveLocked(); err != nil {
		s.logf("web: %v", err)
	}
}

func (s *uploadStore) logRemoval(err error) {
	if err != nil {
		s.logf("web: remove upload: %v", err)
	}
}

func (s *uploadStore) isBeingWrittenLocked(selection *uploadSelection) bool {
	for _, file := range selection.Files {
		if s.writers[file.ID] != nil {
			return true
		}
	}
	return false
}

func (selection *uploadSelection) hasComplete() bool {
	return len(keepUploadFiles(selection.Files, (*uploadFile).isComplete)) > 0
}

// isBoards: a board's file goes to the session with its act, never by itself.
func (selection *uploadSelection) isBoards() bool {
	return selection.Route.Channel == channel.BoardChannelName
}

func (selection *uploadSelection) hasUnfetched() bool {
	for _, item := range selection.Items {
		if item.Fetched.IsZero() && item.Removed.IsZero() {
			return true
		}
	}
	return false
}

func (selection *uploadSelection) isRemoved() bool {
	for _, item := range selection.Items {
		if item.Removed.IsZero() {
			return false
		}
	}
	return true
}

func (selection *uploadSelection) delivery(id string) channel.UploadDelivery {
	delivery := channel.UploadDelivery{
		ID: id, Route: selection.Route, Sender: selection.Sender,
		Received: len(selection.Files), Missing: selection.Missing, MessageID: selection.MessageID,
	}
	for _, item := range selection.Items {
		if item.Fetched.IsZero() && item.Removed.IsZero() {
			delivery.Files = append(delivery.Files, channel.UploadedFile{ID: item.ID, Name: item.Name, Size: item.Size})
		}
	}
	return delivery
}

// isZipUpload: a folder, or more files than a session would want one by one.
func isZipUpload(files []*uploadFile) bool {
	if len(files) > uploadMaxUnzipped {
		return true
	}
	for _, file := range files {
		if strings.Contains(file.Path, "/") {
			return true
		}
	}
	return false
}

// zipBytes is the room a selection's zip takes, 0 when it becomes none.
func zipBytes(files []*uploadFile) (total int64) {
	if !isZipUpload(files) {
		return 0
	}
	for _, file := range files {
		total += file.Size
	}
	return total
}

// pack settles what the session gets for a closed selection: its files, or one
// zip of them. The bytes are copied without the lock: a closed selection's files
// don't change, and only the broker's one sweeper packs.
func (s *uploadStore) pack(id string) error {
	s.mu.Lock()
	selection := s.state.Selections[id]
	files := selection.Files
	s.mu.Unlock()

	var items []*uploadItem
	if !isZipUpload(files) {
		for _, file := range files {
			items = append(items, &uploadItem{ID: file.ID, Name: file.Path, Size: file.Size})
		}
	} else {
		item, err := s.packZip(selection, files)
		if err != nil {
			return err
		}
		items = []*uploadItem{item}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	selection.Items = items
	if err := s.saveLocked(); err != nil {
		selection.Items = nil
		return err
	}
	if isZipUpload(files) {
		for _, file := range files {
			s.logRemoval(removeIfPresent(s.filePath(file.ID)))
		}
	}
	return nil
}

func (s *uploadStore) packZip(selection *uploadSelection, files []*uploadFile) (*uploadItem, error) {
	free, err := s.diskFree(s.directory)
	if err != nil {
		return nil, err
	}
	if free-uploadDiskFloor < zipBytes(files) {
		return nil, errUploadDiskFull
	}
	hexID, err := randomHexID()
	if err != nil {
		return nil, err
	}
	id := uploadIDPrefix + hexID
	target, err := os.OpenFile(s.filePath(id), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	selection.zipPath = target.Name()
	s.mu.Unlock()
	err = s.writeZip(target, files)
	if err == nil {
		err = target.Sync()
	}
	info, statErr := target.Stat()
	if err = errors.Join(err, statErr, target.Close()); err != nil {
		_ = os.Remove(target.Name())
		return nil, fmt.Errorf("zip: %w", err)
	}
	return &uploadItem{ID: id, Name: zipName(files), Size: info.Size()}, nil
}

func (s *uploadStore) writeZip(target io.Writer, files []*uploadFile) error {
	archive := zip.NewWriter(target)
	isUsed := map[string]bool{}
	for _, file := range files {
		// Stored, not compressed: most big files are compressed already.
		entry, err := archive.CreateHeader(&zip.FileHeader{Name: unusedZipPath(file.Path, isUsed), Method: zip.Store, Modified: s.now()})
		if err != nil {
			return err
		}
		if err := copyFileTo(entry, s.filePath(file.ID)); err != nil {
			return err
		}
	}
	return archive.Close()
}

func copyFileTo(target io.Writer, name string) error {
	source, err := os.Open(name)
	if err != nil {
		return err
	}
	defer source.Close()
	_, err = io.Copy(target, source)
	return err
}

// unusedZipPath numbers a path that is taken, compared as a file system that
// ignores case would.
func unusedZipPath(name string, isUsed map[string]bool) string {
	extension := path.Ext(name)
	candidate := name
	for n := 2; isUsed[strings.ToLower(candidate)]; n++ {
		candidate = strings.TrimSuffix(name, extension) + " (" + strconv.Itoa(n) + ")" + extension
	}
	isUsed[strings.ToLower(candidate)] = true
	return candidate
}

// zipName is the folder's name when the selection is one folder.
func zipName(files []*uploadFile) string {
	folder, _, isFolder := strings.Cut(files[0].Path, "/")
	for _, file := range files {
		isFolder = isFolder && strings.HasPrefix(file.Path, folder+"/")
	}
	if isFolder {
		return folder + ".zip"
	}
	return "files.zip"
}

// claim gives the act by the one complete file of a board it names, and to no
// other act. Asked again by the same act it answers the same, with the act's
// message id once settle recorded one.
func (s *uploadStore) claim(fileID string, route channel.UploadRoute, by string) (item uploadItem, messageID int64, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.isStopped {
		return uploadItem{}, 0, errUploadsStopped
	}
	if claimed := s.claimedLocked(fileID); claimed != nil && claimed.Route == route {
		if claimed.ClaimedBy != by {
			return uploadItem{}, 0, errUploadClaimed
		}
		return *claimed.Items[0], claimed.MessageID, nil
	}
	for id, selection := range s.state.Selections {
		if selection.Route != route || selection.Stage != uploadOpen {
			continue
		}
		for _, file := range selection.Files {
			if file.ID != fileID {
				continue
			}
			if !file.isComplete() {
				return uploadItem{}, 0, errUploadIncomplete
			}
			claimedID, err := randomHexID()
			if err != nil {
				return uploadItem{}, 0, err
			}
			item := &uploadItem{ID: file.ID, Name: path.Base(file.Path), Size: file.Size}
			s.state.Selections[claimedID] = &uploadSelection{Link: selection.Link, Route: route, Sender: selection.Sender, Stage: uploadDelivered,
				Progress: s.now(), Files: []*uploadFile{file}, Items: []*uploadItem{item}, ClaimedBy: by}
			before := selection.Files
			selection.Files = keepUploadFiles(before, func(other *uploadFile) bool { return other != file })
			if len(selection.Files) == 0 {
				delete(s.state.Selections, id)
			}
			if err := s.saveLocked(); err != nil {
				delete(s.state.Selections, claimedID)
				selection.Files, s.state.Selections[id] = before, selection
				return uploadItem{}, 0, err
			}
			return *item, 0, nil
		}
	}
	return uploadItem{}, 0, errUploadFile
}

func (s *uploadStore) claimedLocked(fileID string) *uploadSelection {
	for _, selection := range s.state.Selections {
		if selection.ClaimedBy != "" && selection.Items[0].ID == fileID {
			return selection
		}
	}
	return nil
}

// settle ends a claim: the session heard of the file as messageID or, with 0, the
// act was refused and the file waits for another one, as before.
func (s *uploadStore) settle(fileID string, messageID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	claimed := s.claimedLocked(fileID)
	switch {
	case claimed == nil:
		return
	case messageID != 0:
		claimed.MessageID = messageID
	case len(claimed.Files) > 0: // else a claim from before a restart, a day old: only its own act may repeat it
		claimed.Stage, claimed.Progress, claimed.Items, claimed.ClaimedBy = uploadOpen, s.now(), nil, ""
	}
	if err := s.saveLocked(); err != nil {
		s.logf("web: upload %s: %v", fileID, err)
	}
}

func (s *uploadStore) advance(id string, change func(*uploadSelection)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	selection := s.state.Selections[id]
	if selection == nil {
		return errUploadFile
	}
	change(selection)
	return s.saveLocked()
}

// drop removes the files of a selection no session will fetch. Call it only once
// somebody was told.
func (s *uploadStore) drop(id string) error {
	return s.advance(id, s.dropLocked)
}

func (s *uploadStore) dropLocked(selection *uploadSelection) {
	selection.Stage = uploadDelivered
	for _, item := range selection.Items {
		if item.Fetched.IsZero() && item.Removed.IsZero() {
			s.removeItemLocked(item)
		}
	}
}

func (s *uploadStore) unlinkItemLocked(item *uploadItem) {
	s.logRemoval(removeIfPresent(s.filePath(item.ID)))
	s.logRemoval(removeIfPresent(s.cachePath(item)))
}

func (s *uploadStore) removeItemLocked(item *uploadItem) {
	item.Removed = s.now()
	s.unlinkItemLocked(item)
}

// roomPlanLocked returns fetched files, oldest first, whose removal makes room
// for needed more bytes in the total, without removing them yet.
func (s *uploadStore) roomPlanLocked(needed int64) ([]*uploadItem, bool) {
	excess := needed - s.maxTotal
	var fetched []*uploadItem
	var fetchedBytes int64
	for _, selection := range s.state.Selections {
		if selection.Items == nil {
			for _, file := range selection.Files {
				excess += file.received
			}
		}
		for _, item := range selection.Items {
			if !item.Removed.IsZero() {
				continue
			}
			excess += item.Size
			if !item.Fetched.IsZero() {
				fetched = append(fetched, item)
				fetchedBytes += item.Size
			}
		}
	}
	if excess > fetchedBytes {
		return nil, false
	}
	sort.Slice(fetched, func(a, b int) bool { return fetched[a].Fetched.Before(fetched[b].Fetched) })
	var evict []*uploadItem
	for _, item := range fetched {
		if excess <= 0 {
			break
		}
		evict = append(evict, item)
		excess -= item.Size
	}
	return evict, true
}

// makeRoomLocked removes fetched files, oldest first, until needed more bytes fit
// in the total. When they can't fit it removes none and says false.
func (s *uploadStore) makeRoomLocked(needed int64) bool {
	evict, ok := s.roomPlanLocked(needed)
	if !ok {
		return false
	}
	for _, item := range evict {
		s.removeItemLocked(item)
	}
	return true
}

var uploadExtension = regexp.MustCompile(`^\.[a-z0-9]{1,10}$`)

// cachePath is where a fetched item goes: C3's own name, with the extension of
// the owner's, so the session's tools know what it is.
func (s *uploadStore) cachePath(item *uploadItem) string {
	extension := strings.ToLower(path.Ext(item.Name))
	if !uploadExtension.MatchString(extension) {
		extension = ""
	}
	return filepath.Join(s.cacheDirectory, strings.TrimPrefix(item.ID, uploadIDPrefix)+extension)
}

// fetch moves an uploaded file to where the session reads it, without a second
// copy on disk, and returns that path; asked again it returns the same one.
func (s *uploadStore) fetch(fileID string) (string, error) {
	s.fetchMu.Lock()
	defer s.fetchMu.Unlock()
	item := s.item(fileID)
	if item == nil {
		return "", fmt.Errorf("no uploaded file has the id %s", fileID)
	}
	if !item.Removed.IsZero() {
		reason := "to make room"
		if item.Fetched.IsZero() {
			reason = "because no session fetched it"
		}
		return "", fmt.Errorf("C3 removed the uploaded file %q on %s %s; ask the sender to upload it again", item.Name, item.Removed.Format(time.DateOnly), reason)
	}
	target := s.cachePath(item)
	if _, err := os.Lstat(target); err != nil {
		if err := s.moveToCache(s.filePath(item.ID), target); err != nil {
			return "", fmt.Errorf("fetch the uploaded file %q: %w", item.Name, err)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if stored := s.itemLocked(fileID); stored != nil && stored.Fetched.IsZero() {
		stored.Fetched = s.now()
		return target, s.saveLocked()
	}
	return target, nil
}

func (s *uploadStore) moveToCache(source, target string) error {
	if _, err := os.Lstat(source); err != nil {
		return err
	}
	if err := os.MkdirAll(s.cacheDirectory, 0o700); err != nil {
		return err
	}
	if os.Rename(source, target) == nil {
		return nil
	}
	temporary, _, err := channel.CopyToTemp(source, s.cacheDirectory, "*.part") // another disk
	if err != nil {
		return err
	}
	if err := os.Rename(temporary, target); err != nil {
		_ = os.Remove(temporary)
		return err
	}
	return os.Remove(source)
}

// item returns a copy, so it can be read without the lock.
func (s *uploadStore) item(fileID string) *uploadItem {
	s.mu.Lock()
	defer s.mu.Unlock()
	if item := s.itemLocked(fileID); item != nil {
		found := *item
		return &found
	}
	return nil
}

func (s *uploadStore) itemLocked(fileID string) *uploadItem {
	for _, selection := range s.state.Selections {
		for _, item := range selection.Items {
			if item.ID == fileID {
				return item
			}
		}
	}
	return nil
}
