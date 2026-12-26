package osutil

import (
	"os"
	"path/filepath"
)

const maxLogBytes = 10 << 20

// OpenLog opens the log at path to add to it. One over 10 MB first becomes
// path.1, in place of the last one; a process that has it open goes on writing
// there. If it can't be renamed, as on Windows while it is open, it grows on.
func OpenLog(path string) (*os.File, error) {
	if isLogFull(path) {
		// One process at a time looks again and renames. Else the second of two
		// would put the first one's new file in place of the old log.
		if dir, err := os.Open(filepath.Dir(path)); err == nil {
			if tryLock(dir) && isLogFull(path) {
				_ = os.Rename(path, path+".1")
			}
			_ = dir.Close()
		}
	}
	return os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
}

func isLogFull(path string) bool {
	info, err := os.Lstat(path) // a link is left alone
	return err == nil && info.Size() > maxLogBytes
}
