package web

import (
	"crypto/hmac"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
)

func parseBoardMediaID(raw string) (int64, bool) {
	id, err := strconv.ParseInt(raw, 10, 64)
	return id, err == nil && id > 0 && strconv.FormatInt(id, 10) == raw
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
		writeJSONError(w, http.StatusNotFound, "not_found")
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
		writeJSONError(w, http.StatusNotFound, "not_found")
		return
	}
	file, err := os.OpenFile(path, os.O_RDONLY|openNoFollow, 0)
	if err != nil {
		writeJSONError(w, http.StatusNotFound, "not_found")
		return
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		writeJSONError(w, http.StatusNotFound, "not_found")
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
