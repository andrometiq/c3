package web

import (
	"io/fs"
	"os"
	"path/filepath"

	"github.com/Andrometiq/c3/internal/channel"
)

func init() { channel.RegisterSecretFiles(secretFiles) }

// secretFileNames are the files below the web state folder that would let
// somebody else in: who holds them can pose as C3's web server, make a board's
// frame links, or send files as the owner. sessions.json holds hashes, but also
// who signs in. Pages and files that people sent stay sendable.
var secretFileNames = []string{
	caKeyFile, serverKeyFile, sessionsFile,
	filepath.Join(boardsDirectoryName, boardKeyName),
	filepath.Join(uploadsDirectory, uploadStateName),
}

func secretFiles() ([]string, error) {
	state, err := stateDir()
	if err != nil {
		return nil, err
	}
	var files []string
	for _, name := range secretFileNames {
		path := filepath.Join(state, name)
		files = append(files, path)
		// A write that a crash cut off leaves one of these (writeAtomic, prepareCertificateFile).
		unfinished, err := fs.Glob(os.DirFS(filepath.Dir(path)), "."+filepath.Base(path)+"-*")
		if err != nil {
			return nil, err
		}
		for _, name := range unfinished {
			files = append(files, filepath.Join(filepath.Dir(path), name))
		}
	}
	return files, nil
}
