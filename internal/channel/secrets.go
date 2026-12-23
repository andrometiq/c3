package channel

import "sync"

var (
	secretFilesMu sync.Mutex
	secretFiles   []func() ([]string, error)
)

// RegisterSecretFiles adds the keys that a channel keeps on disk to those the
// broker never sends to a chat. The channel's package calls it in init, so that
// they are known when the channel is off, too.
func RegisterSecretFiles(list func() ([]string, error)) {
	secretFilesMu.Lock()
	defer secretFilesMu.Unlock()
	secretFiles = append(secretFiles, list)
}

// SecretFiles returns the paths of every key registered, those on disk now.
func SecretFiles() ([]string, error) {
	secretFilesMu.Lock()
	defer secretFilesMu.Unlock()
	var files []string
	for _, list := range secretFiles {
		some, err := list()
		if err != nil {
			return nil, err
		}
		files = append(files, some...)
	}
	return files, nil
}
