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

	"github.com/Andrometiq/c3/internal/c3dir"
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
// the same user and needs no reply for it. An item with Inside is opened here, once,
// so nothing can be swapped. The caller closes what is open, also after an error.
func openableMedia(media []c3types.MediaItem) ([]c3types.MediaItem, error) {
	media = slices.Clone(media)
	var secrets []os.FileInfo
	for i := range media {
		item := &media[i]
		if item.URL != "" {
			// A Bot API server of one's own may read "file:" from this machine.
			if address := strings.ToLower(item.URL); !strings.HasPrefix(address, "http://") && !strings.HasPrefix(address, "https://") {
				return media, fmt.Errorf("nothing was sent: %q is not an http or https address; a file on this machine goes in path", item.URL)
			}
		}
		if item.Path == "" {
			continue
		}
		if secrets == nil {
			var err error
			if secrets, err = c3Secrets(); err != nil {
				return media, fmt.Errorf("nothing was sent: C3 can't tell its own secrets apart: %w", err)
			}
		}
		path := item.Path
		if !filepath.IsAbs(path) { // not Join, nor Abs: they drop "link/.." as if it led nowhere
			folder, err := os.Getwd()
			if err != nil {
				return media, fmt.Errorf("nothing was sent: %w", err)
			}
			path = folder + string(filepath.Separator) + path
		}
		resolved, err := filepath.EvalSymlinks(path)
		if err != nil {
			return media, fmt.Errorf("nothing was sent: %s can't be opened: %w", item.Path, err)
		}
		// Where the file is, and where the name for it is: a link in a secret folder is C3's as well.
		folder, name := filepath.Split(path)
		if folder, err = filepath.EvalSymlinks(folder); err != nil {
			return media, fmt.Errorf("nothing was sent: %s can't be opened: %w", item.Path, err)
		}
		where, isOwn := resolved, false
		if item.Inside != "" {
			if holdsState(item.Inside) {
				return media, fmt.Errorf("nothing was sent: %s holds C3's own state too, so no file goes out of it without a question", item.Inside)
			}
			file, opened, err := openInside(resolved, item.Inside)
			if item.SetFile(file); err != nil {
				return media, fmt.Errorf("nothing was sent: %s can't be opened: %w", item.Path, err)
			}
			where, isOwn = filepath.Dir(resolved), isOneOf(opened, secrets) // another file can stand there by now
		}
		if isOwn || isSecret(where, secrets) || isSecret(folder, secrets) {
			return media, fmt.Errorf("nothing was sent: %s belongs to C3's own keys and settings, and those never go to a chat", item.Path)
		}
		item.Path = resolved
		if item.Name == "" {
			item.Name = name // not what a link leads to
		}
	}
	return media, nil
}

// holdsState says whether C3's own state is in a folder, as it is in the home folder, or around it: the messages of all
// chats, among others. The file that was opened can't tell where it lay, so the folder has to.
func holdsState(folder string) bool {
	state, _ := c3dir.State()
	return isUnder(state, folder) || isUnder(folder, state)
}

func isUnder(path, folder string) bool {
	if real, err := filepath.EvalSymlinks(path); err == nil {
		path = real
	}
	info, err := os.Stat(folder)
	return err == nil && isSecret(path, []os.FileInfo{info})
}

// openInside opens a regular file that is in folder. path has its links resolved, so if one stands in it now, it was put
// there since, and the folder's own handle lets none lead out.
func openInside(path, folder string) (*os.File, os.FileInfo, error) {
	folder, err := filepath.EvalSymlinks(folder)
	if err != nil {
		return nil, nil, err
	}
	name, err := filepath.Rel(folder, path)
	if err != nil {
		return nil, nil, err
	}
	root, err := os.OpenRoot(folder)
	if err != nil {
		return nil, nil, err
	}
	defer root.Close()
	file, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0) // a pipe would wait for somebody to write
	if err != nil {
		return nil, nil, err
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = file.Close()
		return nil, nil, errors.New("it isn't a regular file")
	}
	return file, info, nil
}

// c3Secrets returns C3's config folder, with the bot token, the folder of its key
// to T3, all that is in the two or linked from there, the keys of its channels and
// plugins, and /proc, where Linux shows the broker's own environment.
func c3Secrets() ([]os.FileInfo, error) {
	config, err := mappings.DefaultPath()
	if err != nil {
		return nil, err
	}
	t3State, err := c3dir.T3State()
	if err != nil {
		return nil, err
	}
	paths, err := channel.SecretFiles()
	if err != nil {
		return nil, err
	}
	paths = append(paths, "/proc")
	for _, folder := range []string{filepath.Dir(config), t3State} {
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
		if info, err := os.Stat(path); err == nil && isOneOf(info, secrets) {
			return true
		}
		if path == filepath.Dir(path) {
			return false
		}
		path = filepath.Dir(path)
	}
}

func isOneOf(file os.FileInfo, secrets []os.FileInfo) bool {
	return slices.ContainsFunc(secrets, func(secret os.FileInfo) bool { return os.SameFile(file, secret) })
}
