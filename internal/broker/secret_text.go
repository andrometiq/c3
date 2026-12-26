package broker

import (
	"bytes"
	"errors"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/t3"
)

var errKeyInText = errors.New("nothing was sent: it holds one of C3's own keys, and those never go to a chat. Leave the key out")

var (
	tokenInJSON = regexp.MustCompile(`(?i)"(?:bot_)?token"\s*:\s*"([^"\s]{16,})"`)
	keyInPEM    = regexp.MustCompile(`(?m)^([A-Za-z0-9+/=]{40,})\r?$`)
	keyInEnv    = regexp.MustCompile(`(?im)^\s*(?:export\s+)?\w*(?:KEY|TOKEN|SECRET)\s*=\s*(?:"([^"\n]{16,})"|'([^'\n]{16,})'|["']?([^\s"'#]{16,}))`)
)

// refuseKeys refuses a call that holds one of C3's keys as it is written in C3's files: the bot token, the key to T3,
// a speech key, the boards' key or a line of one of the web server's. It stops an agent that was talked into quoting one, not
// one that hides it: written another way or cut in two, a key still passes.
func refuseKeys(args ...any) error {
	for _, key := range c3Keys() {
		if holds(args, key) {
			return errKeyInText
		}
	}
	return nil
}

// withoutKeys takes the lines out of a list of an agent's work that hold such a key. The beginning of one is enough, because a
// host cuts long lines.
func withoutKeys(lines []channel.WorkLine) []channel.WorkLine {
	lines = slices.Clone(lines)
	for _, key := range c3Keys() {
		for i := range lines {
			if strings.Contains(lines[i].Text, key[:min(len(key), 12)]) {
				lines[i].Text = "Not shown, as it holds one of C3's keys"
			}
		}
	}
	return lines
}

func holds(value any, key string) bool {
	switch value := value.(type) {
	case string:
		return strings.Contains(value, key)
	case []string:
		return strings.Contains(strings.Join(value, "\n"), key)
	case []any:
		for _, item := range value {
			if holds(item, key) {
				return true
			}
		}
	case map[string]any:
		for name, item := range value {
			if strings.Contains(name, key) || holds(item, key) {
				return true
			}
		}
	}
	return false
}

// c3Keys reads the keys anew each time: `setup` and a renewal change them while the broker runs. A file that can't be
// read is passed over, as then nobody could tell what not to say.
func c3Keys() (keys []string) {
	read := func(path string, shape *regexp.Regexp) {
		data, err := os.ReadFile(path)
		if err != nil {
			return
		}
		for _, match := range shape.FindAllSubmatch(data, -1) {
			key := string(bytes.Join(match[1:], nil)) // one of them
			if id, secret, isBots := strings.Cut(key, ":"); isBots && strings.Trim(id, "0123456789") == "" && len(secret) >= 16 {
				key = secret // the bot's id before it is public
			}
			keys = append(keys, key)
		}
	}
	if config, err := mappings.DefaultPath(); err == nil {
		read(config, tokenInJSON)
	}
	if folder, err := t3.StateFolder(); err == nil {
		read(filepath.Join(folder, "token.json"), tokenInJSON)
	}
	files, err := channel.SecretFiles()
	if err != nil {
		log.Printf("secrets: some of C3's keys can't be found: %v", err)
	}
	for _, path := range files {
		read(path, keyInEnv)
		if strings.Contains(filepath.Base(path), ".key") {
			read(path, keyInPEM)
			if data, err := os.ReadFile(path); err == nil && len(data) >= 16 && !bytes.HasPrefix(data, []byte("-----BEGIN")) {
				keys = append(keys, string(data)) // the boards' key has no form
			}
		}
	}
	return keys
}
