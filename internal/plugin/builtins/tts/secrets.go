package tts

import (
	"os"
	"path/filepath"

	"github.com/Andrometiq/c3/internal/channel"
)

func init() {
	channel.RegisterSecretFiles(func() ([]string, error) {
		home, err := os.UserHomeDir()
		if err != nil {
			home = os.Getenv("HOME")
		}
		// The two places where tts-handler.py looks for its keys.
		return []string{filepath.Join(home, ".claude", "tts.env"), os.Getenv("TTS_ENV_FILE")}, nil
	})
}
