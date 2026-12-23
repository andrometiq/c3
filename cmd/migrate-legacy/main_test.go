package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/Andrometiq/c3/internal/mappings"
)

func TestMigrate_FreshConfig(t *testing.T) {
	dir := t.TempDir()
	envFile := filepath.Join(dir, "telegram.env")
	cfgFile := filepath.Join(dir, "config.json")
	outFile := filepath.Join(dir, "out.json")

	if err := os.WriteFile(envFile, []byte("TELEGRAM_BOT_TOKEN=tok123\nOTHER=xx\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgFile, []byte(`{"group_chat_id": -100, "dm_chat_id": 42}`), 0600); err != nil {
		t.Fatal(err)
	}

	if err := migrate(envFile, cfgFile, outFile); err != nil {
		t.Fatalf("migrate failed: %v", err)
	}

	data, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatal(err)
	}
	var mf mappings.MappingsFile
	if err := json.Unmarshal(data, &mf); err != nil {
		t.Fatal(err)
	}
	if mf.SchemaVersion != 1 {
		t.Errorf("SchemaVersion = %d, want 1", mf.SchemaVersion)
	}
	tg := mf.Channels["telegram"]
	if tg.BotToken != "tok123" {
		t.Errorf("BotToken = %q, want tok123", tg.BotToken)
	}
	if tg.DMChatID != 42 {
		t.Errorf("DMChatID = %d, want 42", tg.DMChatID)
	}
	if tg.MasterUserID != 42 {
		t.Errorf("MasterUserID = %d, want 42", tg.MasterUserID)
	}
	if tg.DefaultGroup != "main" {
		t.Errorf("DefaultGroup = %q, want main", tg.DefaultGroup)
	}
	if tg.Groups["main"].ChatID != -100 {
		t.Errorf("Groups[main].ChatID = %d, want -100", tg.Groups["main"].ChatID)
	}
	if !mf.IsUserAllowed(42) {
		t.Error("owner 42 not in allowlist.users")
	}
	if len(mf.AllowlistOrEmpty().Users) != 1 {
		t.Errorf("allowlist.users = %v, want only [42]", mf.AllowlistOrEmpty().Users)
	}
	if !mf.IsGroupAllowed(-100) {
		t.Error("group -100 not in allowlist.groups")
	}
	if err := mf.Validate(); err != nil {
		t.Errorf("migrated mappings invalid: %v", err)
	}

	info, _ := os.Stat(outFile)
	if info.Mode().Perm() != 0600 {
		t.Errorf("mode = %o, want 0600", info.Mode().Perm())
	}
}

func TestMigrate_StripsQuotesFromTokenAndAllowsDMOnly(t *testing.T) {
	for _, envLine := range []string{
		`TELEGRAM_BOT_TOKEN="tok-double"`,
		`TELEGRAM_BOT_TOKEN='tok-single'`,
	} {
		t.Run(envLine, func(t *testing.T) {
			dir := t.TempDir()
			envFile := filepath.Join(dir, "telegram.env")
			cfgFile := filepath.Join(dir, "config.json")
			outFile := filepath.Join(dir, "out.json")
			if err := os.WriteFile(envFile, []byte(envLine+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(cfgFile, []byte(`{"dm_chat_id": 42}`), 0600); err != nil {
				t.Fatal(err)
			}
			if err := migrate(envFile, cfgFile, outFile); err != nil {
				t.Fatalf("migrate failed: %v", err)
			}
			mf, err := mappings.Read(outFile)
			if err != nil {
				t.Fatal(err)
			}
			if err := mf.Validate(); err != nil {
				t.Fatalf("Validate: %v", err)
			}
			tg := mf.Channels["telegram"]
			if tg.BotToken != "tok-double" && tg.BotToken != "tok-single" {
				t.Fatalf("BotToken = %q, quotes were not stripped", tg.BotToken)
			}
			if tg.MasterUserID != 42 || !mf.IsUserAllowed(42) || len(mf.AllowlistOrEmpty().Users) != 1 {
				t.Fatalf("unexpected owner/allowlist: master=%d users=%v", tg.MasterUserID, mf.AllowlistOrEmpty().Users)
			}
			if tg.DefaultGroup != "" || len(tg.Groups) != 0 || len(mf.AllowlistOrEmpty().Groups) != 0 {
				t.Fatalf("DM-only config should have no group: default=%q groups=%v allow=%v",
					tg.DefaultGroup, tg.Groups, mf.AllowlistOrEmpty().Groups)
			}
		})
	}
}

func TestMigrate_RefusesMissingOrInvalidDMChatID(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  string
	}{
		{"missing_dm_chat_id", `{"group_chat_id": -100}`},
		{"zero_dm_chat_id", `{"group_chat_id": -100, "dm_chat_id": 0}`},
		{"negative_dm_chat_id", `{"group_chat_id": -100, "dm_chat_id": -5}`},
		{"positive_group_chat_id", `{"group_chat_id": 100, "dm_chat_id": 42}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			envFile := filepath.Join(dir, "e.env")
			cfgFile := filepath.Join(dir, "c.json")
			outFile := filepath.Join(dir, "out.json")
			if err := os.WriteFile(envFile, []byte("TELEGRAM_BOT_TOKEN=tok\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(cfgFile, []byte(tc.cfg), 0600); err != nil {
				t.Fatal(err)
			}
			if err := migrate(envFile, cfgFile, outFile); err == nil {
				t.Fatalf("%s: expected error, got nil", tc.name)
			}
			if _, err := os.Stat(outFile); !os.IsNotExist(err) {
				t.Fatalf("%s: output file should not have been created", tc.name)
			}
		})
	}
}

func TestMigrate_RefusesIfOutputExists(t *testing.T) {
	dir := t.TempDir()
	envFile := filepath.Join(dir, "e.env")
	cfgFile := filepath.Join(dir, "c.json")
	outFile := filepath.Join(dir, "out.json")

	os.WriteFile(envFile, []byte("TELEGRAM_BOT_TOKEN=t"), 0600)
	os.WriteFile(cfgFile, []byte(`{"group_chat_id": -1, "dm_chat_id": 1}`), 0600)
	os.WriteFile(outFile, []byte("{}"), 0600)

	err := migrate(envFile, cfgFile, outFile)
	if err == nil {
		t.Error("expected refusal when output already exists, got nil")
	}
}

func TestMigrate_MissingEnv(t *testing.T) {
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "c.json")
	outFile := filepath.Join(dir, "out.json")
	os.WriteFile(cfgFile, []byte(`{"group_chat_id": -1, "dm_chat_id": 1}`), 0600)

	err := migrate(filepath.Join(dir, "missing.env"), cfgFile, outFile)
	if err == nil {
		t.Error("expected error for missing env file, got nil")
	}
}
