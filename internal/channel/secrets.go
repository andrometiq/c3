package channel

import (
	"errors"
	"sync"
)

var (
	secretFilesMu sync.Mutex
	secretFiles   []func() ([]string, error)
)

// RegisterSecretFiles adds the keys that a package keeps on disk to those the
// broker never sends to a chat. A channel or a plugin calls it in init, so that
// they are known when it is off, too. A listed file need not exist.
func RegisterSecretFiles(list func() ([]string, error)) {
	secretFilesMu.Lock()
	defer secretFilesMu.Unlock()
	secretFiles = append(secretFiles, list)
}

// SecretFiles returns the paths of every key registered, those on disk now. After an error the others are still there.
func SecretFiles() ([]string, error) {
	secretFilesMu.Lock()
	defer secretFilesMu.Unlock()
	var files []string
	var failed error
	for _, list := range secretFiles {
		some, err := list()
		failed = errors.Join(failed, err)
		files = append(files, some...)
	}
	return files, failed
}
