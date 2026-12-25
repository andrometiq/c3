package web

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

var documentExtensions = []string{".html", ".htm"}

func (c *Channel) filesDirectoryPath() (string, error) {
	return c.stateSubdirectory(filesDirectoryName)
}

func (c *Channel) ensureFilesDirectory() (string, error) {
	return c.ensurePrivateDirectory(filesDirectoryName)
}

func allowedDocumentExtension(name string) (string, bool) {
	extension := strings.ToLower(filepath.Ext(name))
	for _, allowed := range documentExtensions {
		if extension == allowed {
			return extension, true
		}
	}
	return "", false
}

func (c *Channel) storeDocument(path, name string) (string, int, error) {
	info, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return "", 0, fmt.Errorf("web: document file not found: %s", path)
		}
		return "", 0, fmt.Errorf("web: stat document file %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return "", 0, fmt.Errorf("web: document path is not a regular file: %s", path)
	}
	if info.Size() > maxDocumentBytes {
		return "", 0, fmt.Errorf("web: document file too large: %s is %d bytes, over the %d-byte (5 MiB) send limit", path, info.Size(), maxDocumentBytes)
	}
	extension, ok := allowedDocumentExtension(name)
	if !ok {
		return "", 0, fmt.Errorf("web: document extension %q is not supported; send an .html or .htm file", filepath.Ext(name))
	}

	source, err := os.Open(path)
	if err != nil {
		return "", 0, fmt.Errorf("web: open document file %s: %w", path, err)
	}
	defer source.Close()
	openedInfo, err := source.Stat()
	if err != nil {
		return "", 0, fmt.Errorf("web: inspect opened document file %s: %w", path, err)
	}
	if !openedInfo.Mode().IsRegular() || openedInfo.Size() > maxDocumentBytes {
		return "", 0, fmt.Errorf("web: document file changed while opening: %s", path)
	}
	return c.retainDocument(source, extension)
}

func (c *Channel) retainDocument(source io.Reader, extension string) (string, int, error) {
	directory, err := c.ensureFilesDirectory()
	if err != nil {
		return "", 0, err
	}
	token, err := randomHexID()
	if err != nil {
		return "", 0, fmt.Errorf("web: create document token: %w", err)
	}
	destinationPath := filepath.Join(directory, token+extension)
	destination, err := os.OpenFile(destinationPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY|openNoFollow, 0o600)
	if err != nil {
		return "", 0, fmt.Errorf("web: create retained document: %w", err)
	}
	removeDestination := true
	defer func() {
		if removeDestination {
			_ = os.Remove(destinationPath)
		}
	}()

	written, copyErr := io.Copy(destination, io.LimitReader(source, maxDocumentBytes+1))
	if copyErr == nil && written > maxDocumentBytes {
		copyErr = fmt.Errorf("document grew beyond the %d-byte (5 MiB) send limit while being copied", maxDocumentBytes)
	}
	if copyErr == nil {
		copyErr = destination.Sync()
	}
	closeErr := destination.Close()
	if copyErr == nil {
		copyErr = closeErr
	}
	if copyErr != nil {
		return "", 0, fmt.Errorf("web: retain document: %w", copyErr)
	}
	if err := os.Chmod(destinationPath, 0o600); err != nil {
		return "", 0, fmt.Errorf("web: protect retained document: %w", err)
	}
	if err := syncDirectory(directory); err != nil {
		return "", 0, fmt.Errorf("web: sync files directory: %w", err)
	}
	removeDestination = false
	c.pruneFiles()
	return token, int(written), nil
}

func (c *Channel) localFilePath(token string) (string, error) {
	return c.resolveMintedFilePath(filesDirectoryName, token, documentExtensions, true)
}

func (c *Channel) pruneFiles() {
	directory, err := c.filesDirectoryPath()
	if err != nil {
		return
	}
	c.lifecycleMu.Lock()
	host := c.host
	c.lifecycleMu.Unlock()
	pruneDirectoryFiles(directory, "document", filesRetention, func(name string) bool {
		_, ok := allowedDocumentExtension(name)
		return ok
	}, host)
}
