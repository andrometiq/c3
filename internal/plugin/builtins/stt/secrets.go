package stt

import (
	"os"
	"path/filepath"

	"github.com/Andrometiq/c3/internal/channel"
)

func init() {
	channel.RegisterSecretFiles(func() ([]string, error) { return []string{EnvPath(), os.Getenv("STT_ENV_FILE")}, nil })
}

// EnvPath is where `c3-broker setup` writes the speech keys. stt-handler.py reads
// them there, unless STT_ENV_FILE names another file.
func EnvPath() string {
	home, err := os.UserHomeDir()
	if err != nil {
		home = os.Getenv("HOME")
	}
	return filepath.Join(home, ".claude", "stt.env")
}
