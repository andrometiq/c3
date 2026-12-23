// migrate-legacy ports a legacy Python-prototype config (.env with a bot
// token plus a JSON file with chat ids) into a fresh
// ~/.config/c3/mappings.json. Idempotent — refuses to overwrite an
// existing output file.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/Andrometiq/c3/internal/channel/telegram"
	"github.com/Andrometiq/c3/internal/mappings"
)

func main() {
	defaultOut, err := mappings.DefaultPath()
	if err != nil {
		fmt.Fprintf(os.Stderr, "migrate-legacy: cannot resolve default mappings path: %v\n", err)
		os.Exit(1)
	}
	envPath := flag.String("env", telegram.LegacyEnvPath(), "path to legacy .env")
	cfgPath := flag.String("config", "legacy-config.json", "path to legacy JSON config (with group_chat_id, dm_chat_id)")
	outPath := flag.String("out", defaultOut, "path to write new mappings.json")
	flag.Parse()

	if err := migrate(*envPath, *cfgPath, *outPath); err != nil {
		fmt.Fprintf(os.Stderr, "migrate-legacy: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("migrate-legacy: wrote %s (mode 0600). Verify, then you can delete the old config files.\n", *outPath)
}

func migrate(envPath, cfgPath, outPath string) error {
	if _, err := os.Stat(outPath); err == nil {
		return fmt.Errorf("refusing to overwrite existing %s", outPath)
	}

	token, err := readEnvKey(envPath, "TELEGRAM_BOT_TOKEN")
	if err != nil {
		return fmt.Errorf("read env: %w", err)
	}
	if token == "" {
		return fmt.Errorf("TELEGRAM_BOT_TOKEN missing from %s", envPath)
	}

	cfg, err := readLegacyConfig(cfgPath)
	if err != nil {
		return fmt.Errorf("read legacy config: %w", err)
	}
	if cfg.DMChatID <= 0 {
		return fmt.Errorf("dm_chat_id missing or invalid in %s (must be a positive Telegram user id)", cfgPath)
	}
	if cfg.GroupChatID > 0 {
		return fmt.Errorf("group_chat_id invalid in %s (got %d; Telegram group ids are negative)", cfgPath, cfg.GroupChatID)
	}

	tg := mappings.ChannelConfig{
		BotToken:     token,
		DMChatID:     cfg.DMChatID,
		MasterUserID: cfg.DMChatID,
	}
	if cfg.GroupChatID < 0 {
		tg.DefaultGroup = "main"
		tg.Groups = map[string]mappings.GroupConfig{
			"main": {ChatID: cfg.GroupChatID, Title: "(migrated)"},
		}
	}

	mf := &mappings.MappingsFile{
		SchemaVersion: 1,
		Channels: map[string]mappings.ChannelConfig{
			"telegram": tg,
		},
		Mappings: map[string]mappings.Mapping{},
	}
	mf.AddAllowedUser(cfg.DMChatID)
	if cfg.GroupChatID < 0 {
		mf.AddAllowedGroup(cfg.GroupChatID)
	}
	if err := mf.Validate(); err != nil {
		return fmt.Errorf("validate mappings: %w", err)
	}

	if err := os.MkdirAll(filepath.Dir(outPath), 0700); err != nil {
		return fmt.Errorf("mkdir parent: %w", err)
	}
	return mappings.Write(outPath, mf)
}

func readEnvKey(path, key string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	prefix := key + "="
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if strings.HasPrefix(line, prefix) {
			val := strings.TrimSpace(line[len(prefix):])
			if len(val) >= 2 && ((val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'')) {
				val = val[1 : len(val)-1]
			}
			return val, nil
		}
	}
	return "", sc.Err()
}

type legacyConfig struct {
	GroupChatID int64 `json:"group_chat_id"`
	DMChatID    int64 `json:"dm_chat_id"`
}

func readLegacyConfig(path string) (*legacyConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cfg legacyConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}
