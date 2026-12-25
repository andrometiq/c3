package mappings

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestRead_ValidFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "mappings.json")
	contents := `{
		"schema_version": 1,
		"channels": {
			"telegram": {
				"bot_token": "abc",
				"default_group": "main",
				"groups": {"main": {"chat_id": -100, "title": "G"}},
				"dm_chat_id": 42,
				"topics": [{"chat_id": -100, "topic_id": 281, "name": "c3", "group": "main"}]
			}
		},
		"mappings": {
			"/home/u/proj": {
				"channel": "telegram",
				"chat_id": -100,
				"topic_id": 281,
				"name": "c3",
				"group": "main",
				"created_at": "2026-04-21T22:00:00Z"
			}
		}
	}`
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}

	mf, err := Read(path)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if mf.SchemaVersion != 1 {
		t.Errorf("SchemaVersion = %d, want 1", mf.SchemaVersion)
	}
	tg, ok := mf.Channels["telegram"]
	if !ok {
		t.Fatal("missing telegram channel")
	}
	if tg.BotToken != "abc" {
		t.Errorf("BotToken = %q, want %q", tg.BotToken, "abc")
	}
	if len(tg.Topics) != 1 || tg.Topics[0].TopicID != 281 {
		t.Errorf("topics = %+v, want one entry with TopicID=281", tg.Topics)
	}
	m, ok := mf.Mappings["/home/u/proj"]
	if !ok {
		t.Fatal("missing /home/u/proj mapping")
	}
	if m.TopicID != 281 {
		t.Errorf("Mappings[/home/u/proj].TopicID = %d, want 281", m.TopicID)
	}
}

func TestRead_FileNotFound(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nope.json")

	_, err := Read(path)
	if !os.IsNotExist(err) {
		t.Errorf("expected fs.ErrNotExist, got %v", err)
	}
}

func TestRead_MalformedJSON(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(path, []byte("{not json"), 0600); err != nil {
		t.Fatal(err)
	}

	_, err := Read(path)
	if err == nil {
		t.Error("expected error for malformed JSON, got nil")
	}
}

func TestWrite_RoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "mappings.json")
	mf := &MappingsFile{
		SchemaVersion: 1,
		Channels: map[string]ChannelConfig{
			"telegram": {BotToken: "tok", DefaultGroup: "main"},
		},
		Mappings: map[string]Mapping{},
	}

	if err := Write(path, mf); err != nil {
		t.Fatalf("Write failed: %v", err)
	}

	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read after Write failed: %v", err)
	}
	if got.Channels["telegram"].BotToken != "tok" {
		t.Errorf("round-trip lost bot token; got %+v", got)
	}
}

func TestWrite_FileMode600(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "mappings.json")
	mf := &MappingsFile{SchemaVersion: 1}

	if err := Write(path, mf); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Errorf("mode = %o, want 0600", info.Mode().Perm())
	}
}

func TestWrite_BackupOnRewrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "mappings.json")
	bak := path + ".bak"

	mf1 := &MappingsFile{SchemaVersion: 1, Channels: map[string]ChannelConfig{"telegram": {BotToken: "first"}}}
	if err := Write(path, mf1); err != nil {
		t.Fatal(err)
	}
	// First write — no .bak yet (nothing to back up).
	if _, err := os.Stat(bak); !os.IsNotExist(err) {
		t.Errorf(".bak should not exist after first write, got: %v", err)
	}

	mf2 := &MappingsFile{SchemaVersion: 1, Channels: map[string]ChannelConfig{"telegram": {BotToken: "second"}}}
	if err := Write(path, mf2); err != nil {
		t.Fatal(err)
	}
	// Second write — .bak should now contain mf1's contents.
	bakBody, err := os.ReadFile(bak)
	if err != nil {
		t.Fatalf("expected .bak to exist, got: %v", err)
	}
	if !contains(string(bakBody), `"first"`) {
		t.Errorf(".bak should contain previous bot_token; got: %s", bakBody)
	}
	// .bak mode is 0600.
	info, _ := os.Stat(bak)
	if info.Mode().Perm() != 0600 {
		t.Errorf(".bak mode = %o, want 0600", info.Mode().Perm())
	}
}

func TestWrite_PreservesGoodBakWhenPrimaryCorruptOrInvalid(t *testing.T) {
	for _, tc := range []struct {
		name    string
		primary string
	}{
		{"malformed_json", `{"schema_version": 1`},
		{"invalid_schema", `{"schema_version": 2}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "mappings.json")
			bak := path + ".bak"
			goodBak := `{"schema_version":1,"channels":{"telegram":{"bot_token":"last-good"}}}`
			if err := os.WriteFile(path, []byte(tc.primary), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(bak, []byte(goodBak), 0600); err != nil {
				t.Fatal(err)
			}

			mf := &MappingsFile{SchemaVersion: 1, Channels: map[string]ChannelConfig{"telegram": {BotToken: "recovered"}}}
			if err := Write(path, mf); err != nil {
				t.Fatalf("Write: %v", err)
			}
			bakBody, err := os.ReadFile(bak)
			if err != nil {
				t.Fatalf("read .bak: %v", err)
			}
			if string(bakBody) != goodBak {
				t.Fatalf(".bak was overwritten with bad primary: got %q, want %q", bakBody, goodBak)
			}
			if kept, err := os.ReadFile(path + ".invalid"); err != nil || string(kept) != tc.primary {
				t.Fatalf("bad primary not kept: got %q, %v", kept, err)
			}
		})
	}
}

func TestWrite_RefusesToReplaceAFileItCannotRead(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs file modes")
	}
	path := filepath.Join(t.TempDir(), "mappings.json")
	if err := os.WriteFile(path, []byte(`{"schema_version":1}`), 0); err != nil {
		t.Fatal(err)
	}
	if err := Write(path, &MappingsFile{SchemaVersion: 1}); err == nil {
		t.Fatal("an unreadable config was replaced")
	}
}

func TestWrite_KeepsALink(t *testing.T) {
	target := filepath.Join(t.TempDir(), "dotfile.json")
	if err := os.WriteFile(target, []byte(`{"schema_version":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "mappings.json")
	if err := os.Symlink(target, path); err != nil {
		t.Skip(err)
	}
	if err := Write(path, &MappingsFile{SchemaVersion: 1, Channels: map[string]ChannelConfig{"telegram": {BotToken: "new"}}}); err != nil {
		t.Fatal(err)
	}
	if got, err := Read(target); err != nil || got.Channels["telegram"].BotToken != "new" {
		t.Fatalf("the linked file was not written: %+v, %v", got, err)
	}
}

func TestWrite_BakTightensPermissionsAndIsAtomic(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "mappings.json")
	bak := path + ".bak"

	mf1 := &MappingsFile{SchemaVersion: 1, Channels: map[string]ChannelConfig{"telegram": {BotToken: "first"}}}
	if err := Write(path, mf1); err != nil {
		t.Fatal(err)
	}
	// Pre-existing .bak with loose permissions must be replaced at 0600.
	if err := os.WriteFile(bak, []byte(`{"schema_version":1}`), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(bak, 0644); err != nil {
		t.Fatal(err)
	}

	mf2 := &MappingsFile{SchemaVersion: 1, Channels: map[string]ChannelConfig{"telegram": {BotToken: "second"}}}
	if err := Write(path, mf2); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(bak)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf(".bak mode = %o, want 0600", info.Mode().Perm())
	}

	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		return
	}
	// If a temp file cannot be created in dir, Write must fail without
	// truncating or overwriting the existing .bak in place.
	beforeBak, err := os.ReadFile(bak)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0700) })

	mf3 := &MappingsFile{SchemaVersion: 1, Channels: map[string]ChannelConfig{"telegram": {BotToken: "third"}}}
	if err := Write(path, mf3); err == nil {
		t.Fatal("Write in read-only directory unexpectedly succeeded")
	}
	afterBak, err := os.ReadFile(bak)
	if err != nil {
		t.Fatal(err)
	}
	if string(afterBak) != string(beforeBak) {
		t.Fatalf(".bak was modified in place when Write failed: got %q, want %q", afterBak, beforeBak)
	}
}

func TestReadWrite_IgnoresRemovedBoardMirrorKey(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "mappings.json")
	contents := `{"schema_version":1,"channels":{"telegram":{"bot_token":"tok"}},"mappings":{},"board":{"telegram_mirror":true}}`
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}

	mf, usedBak, err := ReadWithBak(path)
	if err != nil || usedBak {
		t.Fatalf("ReadWithBak = %v, usedBak=%v, want valid primary", err, usedBak)
	}
	if mf.Channels["telegram"].BotToken != "tok" {
		t.Fatalf("BotToken = %q, want tok", mf.Channels["telegram"].BotToken)
	}

	if err := Write(path, mf); err != nil {
		t.Fatalf("Write after Read: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if contains(string(raw), `"board"`) {
		t.Errorf("rewritten file kept unknown board key: %s", raw)
	}
	if _, err := os.Stat(path + ".bak"); err != nil {
		t.Errorf("expected previous valid file backed up to .bak: %v", err)
	}
	if got, err := Read(path); err != nil || got.Validate() != nil || got.Channels["telegram"].BotToken != "tok" {
		t.Fatalf("re-reading rewritten file: mf=%+v err=%v", got, err)
	}
}

func contains(haystack, needle string) bool {
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if haystack[i:i+len(needle)] == needle {
			return true
		}
	}
	return false
}
