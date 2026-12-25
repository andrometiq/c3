package web

import (
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// stateSubdirectory is name under the web state directory. It is called under
// a client record's lock (a voice note's file), so it must not take persistMu:
// a session save holds that and then waits for each record. Background work
// gets its directory from its caller.
func (c *Channel) stateSubdirectory(name string) (string, error) {
	directory := c.stateDirectory
	if directory == "" {
		var err error
		directory, err = stateDir()
		if err != nil {
			return "", err
		}
	}
	return filepath.Join(directory, name), nil
}

// ensurePrivateDirectory makes name in the web state directory: 0700, no link.
func (c *Channel) ensurePrivateDirectory(name string) (string, error) {
	directory, err := c.stateSubdirectory(name)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return "", fmt.Errorf("web: create %s directory: %w", name, err)
	}
	if err := os.Chmod(directory, 0o700); err != nil {
		return "", fmt.Errorf("web: protect %s directory: %w", name, err)
	}
	info, err := os.Lstat(directory)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("web: %s directory is not a private directory", name)
	}
	return directory, nil
}

// mintedFilePath resolves a file C3 named by a 32-hex id (and its own
// extension) in a state directory; with requireFile, a regular file there.
func (c *Channel) mintedFilePath(directoryName, fileID, extension string, requireFile bool) (string, error) {
	return c.resolveMintedFilePath(directoryName, fileID, []string{extension}, requireFile)
}

// resolveMintedFilePath resolves a 32-hex file id across one or more allowed
// extensions in directoryName; with requireFile, exactly one regular file must
// match and non-regular matches are refused.
func (c *Channel) resolveMintedFilePath(directoryName, fileID string, extensions []string, requireFile bool) (string, error) {
	decoded, err := hex.DecodeString(fileID)
	if err != nil || len(decoded) != 16 || hex.EncodeToString(decoded) != fileID {
		return "", fmt.Errorf("web: invalid %s file id", directoryName)
	}
	directory, err := c.stateSubdirectory(directoryName)
	if err != nil {
		return "", err
	}
	cleanDirectory := filepath.Clean(directory)
	candidates := make([]string, len(extensions))
	for i, extension := range extensions {
		path := filepath.Join(directory, fileID+extension)
		if filepath.Dir(path) != cleanDirectory {
			return "", fmt.Errorf("web: %s path escaped its directory", directoryName)
		}
		candidates[i] = path
	}
	if !requireFile {
		if len(candidates) != 1 {
			return "", fmt.Errorf("web: %s file unavailable", directoryName)
		}
		return candidates[0], nil
	}
	directoryInfo, err := os.Lstat(directory)
	if err != nil || !directoryInfo.IsDir() || directoryInfo.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("web: %s directory unavailable", directoryName)
	}
	var found string
	for _, path := range candidates {
		info, statErr := os.Lstat(path)
		if os.IsNotExist(statErr) {
			continue
		}
		if statErr != nil || !info.Mode().IsRegular() || found != "" {
			return "", fmt.Errorf("web: %s file unavailable", directoryName)
		}
		found = path
	}
	if found == "" {
		return "", fmt.Errorf("web: %s file unavailable", directoryName)
	}
	return found, nil
}

// pruneStateFilesAsync triggers a debounced, non-blocking background prune for
// directoryName so uploads never stall on directory scans or removals. At most
// one prune runs per directory at a time, and at most once per pruneInterval;
// one asked for meanwhile runs once after it, so a burst never leaves more than
// the retention until the next upload.
func (c *Channel) pruneStateFilesAsync(directoryName, extension string) {
	keep := c.voiceRetention
	if keep < 0 {
		return
	}
	directory, err := c.stateSubdirectory(directoryName)
	if err != nil {
		return
	}
	c.lifecycleMu.Lock()
	host := c.host
	c.lifecycleMu.Unlock()
	now := c.now()
	c.pruneMu.Lock()
	if c.pruneRunning == nil {
		c.pruneRunning = make(map[string]bool)
	}
	if c.pruneLastAt == nil {
		c.pruneLastAt = make(map[string]time.Time)
	}
	if c.pruneAgain == nil {
		c.pruneAgain = make(map[string]bool)
	}
	if c.pruneTimers == nil {
		c.pruneTimers = make(map[string]*time.Timer)
	}
	if c.pruneRunning[directoryName] {
		c.pruneAgain[directoryName] = true // asked again once the running one is through
		c.pruneMu.Unlock()
		return
	}
	if last := c.pruneLastAt[directoryName]; c.pruneInterval > 0 && !last.IsZero() && now.Sub(last) < c.pruneInterval {
		if c.pruneTimers[directoryName] == nil && !c.isStopping() {
			c.pruneTimers[directoryName] = time.AfterFunc(c.pruneInterval-now.Sub(last), func() {
				c.pruneMu.Lock()
				delete(c.pruneTimers, directoryName)
				c.pruneMu.Unlock()
				c.pruneStateFilesAsync(directoryName, extension)
			})
		}
		c.pruneMu.Unlock()
		return
	}
	c.pruneRunning[directoryName] = true
	c.pruneLastAt[directoryName] = now
	c.pruneMu.Unlock()
	done := func() {
		c.pruneMu.Lock()
		delete(c.pruneRunning, directoryName)
		isAskedAgain := c.pruneAgain[directoryName]
		delete(c.pruneAgain, directoryName)
		c.pruneMu.Unlock()
		if isAskedAgain {
			c.pruneStateFilesAsync(directoryName, extension)
		}
	}
	if !c.goBackground(func() {
		defer done()
		pruneDirectoryFiles(directory, directoryName, keep, func(name string) bool {
			return filepath.Ext(name) == extension
		}, host)
		if directoryName == boardFilesDirectory {
			c.board.dropGoneMedia(directory) // a pruned crop or photo leaves the media index
		}
	}) {
		done() // shutting down: a later upload prunes
	}
}

func pruneDirectoryFiles(directory, label string, keep int, match func(string) bool, logger stateLogger) {
	entries, err := os.ReadDir(directory)
	if err != nil {
		return
	}
	type retainedFile struct {
		path     string
		name     string
		modified time.Time
	}
	files := make([]retainedFile, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !match(entry.Name()) {
			continue
		}
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		files = append(files, retainedFile{
			path: filepath.Join(directory, entry.Name()), name: entry.Name(), modified: info.ModTime(),
		})
	}
	sort.Slice(files, func(i, j int) bool {
		if files[i].modified.Equal(files[j].modified) {
			return files[i].name > files[j].name
		}
		return files[i].modified.After(files[j].modified)
	})
	if keep >= len(files) {
		return
	}
	for _, file := range files[keep:] {
		if err := os.Remove(file.path); err != nil && logger != nil {
			logger.Logf("web: prune retained %s %s: %v", label, file.name, err)
		}
	}
}
