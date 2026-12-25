package osutil

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
)

// WriteFileAtomic replaces path through a temporary file and a rename, so a
// crash or a full disk leaves the old file or the new one, never half of it.
// If path is a link, the file it points to is replaced and the link stays.
func WriteFileAtomic(path string, data []byte, mode os.FileMode) error {
	if target, err := filepath.EvalSymlinks(path); err == nil {
		path = target
	}
	return WriteFileAtomicNoFollow(path, data, mode)
}

// WriteFileAtomicNoFollow is WriteFileAtomic without following a link at path:
// the link itself is replaced and its target is untouched.
func WriteFileAtomicNoFollow(path string, data []byte, mode os.FileMode) (err error) {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*.tmp")
	if err != nil {
		return fmt.Errorf("create tempfile: %w", err)
	}
	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmp.Name())
		}
	}()
	if err := tmp.Chmod(mode); err != nil {
		return fmt.Errorf("chmod tempfile: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		return fmt.Errorf("write tempfile: %w", err)
	}
	// Without this a power cut can keep the rename and lose the data.
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("fsync tempfile: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close tempfile: %w", err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("rename %s -> %s: %w", tmp.Name(), path, err)
	}
	if err := SyncDir(dir); err != nil {
		return fmt.Errorf("fsync parent dir of %s: %w", path, err)
	}
	return nil
}

// SyncDir makes a rename in dir durable. Windows refuses to sync a folder and
// leaves that to the file system.
func SyncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// IsExecutable reports whether info is a program. Windows has no mode bit for it.
func IsExecutable(info os.FileInfo, goos string) bool {
	return !info.IsDir() && (goos == "windows" || info.Mode()&0o111 != 0)
}
