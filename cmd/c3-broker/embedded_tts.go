package main

import (
	"bytes"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"

	"github.com/Andrometiq/c3/internal/updater"
	"github.com/Andrometiq/c3/internal/version"
	ttsassets "github.com/Andrometiq/c3/plugins/c3/tts"
)

var (
	embeddedTTSExecutablePath       = os.Executable
	embeddedTTSUserHomeDir          = os.UserHomeDir
	embeddedTTSRuntime        fs.FS = ttsassets.Runtime
)

// ensureEmbeddedReleaseTTS materializes or refreshes the embedded runtime for
// release builds when no executable-adjacent bundle is present and the
// user-data bundle is missing or differs from this binary's shipped files.
func ensureEmbeddedReleaseTTS() (bool, error) {
	if version.IsDev() {
		return false, nil
	}
	executable, err := embeddedTTSExecutablePath()
	if err != nil {
		return false, fmt.Errorf("resolve executable for embedded TTS repair: %w", err)
	}
	if resolved, resolveErr := filepath.EvalSymlinks(executable); resolveErr == nil {
		executable = resolved
	}
	if updater.ValidateTTSBundle(filepath.Join(filepath.Dir(executable), "plugins", "c3", "tts")) == nil {
		return false, nil
	}

	home, err := embeddedTTSUserHomeDir()
	if err != nil || home == "" {
		if err == nil {
			err = fmt.Errorf("empty home directory")
		}
		return false, fmt.Errorf("resolve home for embedded TTS repair: %w", err)
	}
	dest := filepath.Join(home, ".local", "share", "c3")
	bundleDir := filepath.Join(dest, "plugins", "c3", "tts")
	// A source checkout has its own files there, and git keeps them current.
	_, gitErr := os.Stat(filepath.Join(dest, ".git"))
	if updater.ValidateTTSBundle(bundleDir) == nil && (gitErr == nil || embeddedTTSMatches(bundleDir, embeddedTTSRuntime)) {
		return false, nil
	}
	previous, err := updater.InstallTTSBundleFS(dest, embeddedTTSRuntime)
	if err != nil {
		return false, err
	}
	if previous != "" {
		log.Printf("c3-broker: replaced text-to-speech files that differ from this release; the old ones are in %s", previous)
	}
	return true, nil
}

func embeddedTTSMatches(bundleDir string, src fs.FS) bool {
	return fs.WalkDir(src, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		want, err := fs.ReadFile(src, name)
		if err != nil {
			return err
		}
		got, err := os.ReadFile(filepath.Join(bundleDir, filepath.FromSlash(name)))
		if err == nil && !bytes.Equal(got, want) {
			err = fmt.Errorf("%s differs", name)
		}
		return err
	}) == nil
}
