package telegram

import (
	"os"
	"path/filepath"

	"github.com/Andrometiq/c3/internal/channel"
)

func init() {
	channel.RegisterSecretFiles(func() ([]string, error) { return []string{LegacyEnvPath()}, nil })
}

// LegacyEnvPath is where C3's Python prototype kept the bot token. migrate-legacy
// copies it from there and leaves the file.
func LegacyEnvPath() string {
	home, err := os.UserHomeDir()
	if err != nil {
		home = os.Getenv("HOME")
	}
	return filepath.Join(home, ".claude", "channels", "telegram", ".env")
}
