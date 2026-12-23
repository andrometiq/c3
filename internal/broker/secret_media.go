package broker

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/mappings"
)

// secretFolders hold C3's own keys: its config, with the bot token, and the key
// to T3.
func secretFolders() ([]string, error) {
	config, err := mappings.DefaultPath()
	if err != nil {
		return nil, err
	}
	state := os.Getenv("XDG_STATE_HOME")
	if state == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil, err
		}
		state = filepath.Join(home, ".local", "state")
	}
	return []string{filepath.Dir(config), filepath.Join(state, "c3", "t3")}, nil
}

// refuseSecretMedia fails when an item's file is in one of C3's own secret
// folders, whatever links lead there. An agent can be talked into sending a
// file, and a key in a chat gives away the bot or the machine's agents.
func refuseSecretMedia(media []c3types.MediaItem) error {
	for _, item := range media {
		if item.Path == "" {
			continue
		}
		absolute, err := filepath.Abs(item.Path)
		if err == nil {
			absolute, err = filepath.EvalSymlinks(absolute)
		}
		if errors.Is(err, os.ErrNotExist) {
			continue // the channel says so
		}
		folders, foldersErr := secretFolders()
		if err = errors.Join(err, foldersErr); err != nil {
			return fmt.Errorf("nothing was sent: C3 can't tell which file %s is: %w", item.Path, err)
		}
		for _, folder := range folders {
			if isInside(absolute, folder) {
				return fmt.Errorf("nothing was sent: %s is in %s, where C3 keeps its own keys and settings, and those never go to a chat", item.Path, folder)
			}
		}
	}
	return nil
}

// isInside compares the folders themselves, not their names: one folder can be
// written in two ways, as by another case on macOS.
func isInside(resolved, folder string) bool {
	secret, err := os.Stat(folder)
	if err != nil {
		return false // no folder, nothing in it
	}
	for path := resolved; ; path = filepath.Dir(path) {
		if info, err := os.Stat(path); err == nil && os.SameFile(info, secret) {
			return true
		}
		if path == filepath.Dir(path) {
			return false
		}
	}
}
