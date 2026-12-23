package broker

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/mappings"
)

// openableMedia returns media with the real path of every local file, links
// resolved, and refuses the whole reply when one of them isn't there or is one of
// C3's own secrets: a key in a chat gives away the bot or the machine's agents.
//
// It stops an agent that was talked into sending a key, not one that swaps the
// file between this check and the channel's opening it: that one has a shell of
// the same user and needs no reply for it.
func openableMedia(media []c3types.MediaItem) ([]c3types.MediaItem, error) {
	media = slices.Clone(media)
	var secrets []os.FileInfo
	for i := range media {
		item := &media[i]
		if item.URL != "" {
			// A Bot API server of one's own may read "file:" from this machine.
			if address := strings.ToLower(item.URL); !strings.HasPrefix(address, "http://") && !strings.HasPrefix(address, "https://") {
				return nil, fmt.Errorf("nothing was sent: %q is not an http or https address; a file on this machine goes in path", item.URL)
			}
		}
		if item.Path == "" {
			continue
		}
		if secrets == nil {
			var err error
			if secrets, err = c3Secrets(); err != nil {
				return nil, fmt.Errorf("nothing was sent: C3 can't tell its own secrets apart: %w", err)
			}
		}
		path := item.Path
		if !filepath.IsAbs(path) { // not Join, nor Abs: they drop "link/.." as if it led nowhere
			folder, err := os.Getwd()
			if err != nil {
				return nil, fmt.Errorf("nothing was sent: %w", err)
			}
			path = folder + string(filepath.Separator) + path
		}
		resolved, err := filepath.EvalSymlinks(path)
		if err != nil {
			return nil, fmt.Errorf("nothing was sent: %s can't be opened: %w", item.Path, err)
		}
		// Where the file is, and where the name for it is: a link in a secret folder is C3's as well.
		folder, name := filepath.Split(path)
		if folder, err = filepath.EvalSymlinks(folder); err != nil {
			return nil, fmt.Errorf("nothing was sent: %s can't be opened: %w", item.Path, err)
		}
		if isSecret(resolved, secrets) || isSecret(folder, secrets) {
			return nil, fmt.Errorf("nothing was sent: %s belongs to C3's own keys and settings, and those never go to a chat", item.Path)
		}
		item.Path = resolved
		if item.Name == "" {
			item.Name = name // not what a link leads to
		}
	}
	return media, nil
}

// c3Secrets returns C3's config folder, with the bot token, the folder of its key
// to T3, all that is in the two or linked from there, the keys of its channels and
// plugins, and /proc, where Linux shows the broker's own environment.
func c3Secrets() ([]os.FileInfo, error) {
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
	paths, err := channel.SecretFiles()
	if err != nil {
		return nil, err
	}
	paths = append(paths, "/proc")
	for _, folder := range []string{filepath.Dir(config), filepath.Join(state, "c3", "t3")} {
		if real, err := filepath.EvalSymlinks(folder); err == nil {
			folder = real // WalkDir doesn't follow a link, not even here
		}
		err := filepath.WalkDir(folder, func(path string, _ fs.DirEntry, err error) error {
			if paths = append(paths, path); errors.Is(err, fs.ErrPermission) {
				return nil // C3 can't open it either
			}
			return err
		})
		if err != nil && !isMissing(err) {
			return nil, err
		}
	}
	secrets := []os.FileInfo{}
	for _, path := range paths {
		info, err := os.Stat(path)
		if err == nil {
			secrets = append(secrets, info)
		} else if !isMissing(err) && !errors.Is(err, fs.ErrPermission) {
			return nil, err
		}
	}
	return secrets, nil
}

// isMissing: also when what should be a folder above it is a file.
func isMissing(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR)
}

// isSecret compares the files themselves, path's and those of the folders it is
// in: one file can have two names, and one folder two spellings, as on macOS.
func isSecret(path string, secrets []os.FileInfo) bool {
	for {
		if info, err := os.Stat(path); err == nil && slices.ContainsFunc(secrets, func(secret os.FileInfo) bool { return os.SameFile(info, secret) }) {
			return true
		}
		if path == filepath.Dir(path) {
			return false
		}
		path = filepath.Dir(path)
	}
}
