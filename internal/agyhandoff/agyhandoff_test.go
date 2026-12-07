package agyhandoff

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

const testOwnerKey = "agy_abcdef12_4321_98765"

func validEndpoint() LiveEndpoint {
	return LiveEndpoint{
		ConversationID: "conv-1234-abcd",
		LSAddress:      "127.0.0.1:41234",
		CSRFToken:      "tok-super-secret-value",
		AgentAPIExe:    "/usr/local/bin/agy",
		UnixNano:       1700000000000,
	}
}

func setupTestDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "agy-live")
	restore := SetDirForTesting(dir)
	t.Cleanup(restore)
	return dir
}

func TestWriteReadRoundTripAndPerms(t *testing.T) {
	dir := setupTestDir(t)
	want := validEndpoint()

	if err := Write(testOwnerKey, want); err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	got, ok := Read(testOwnerKey)
	if !ok {
		t.Fatal("Read returned ok=false")
	}
	if got != want {
		t.Fatalf("Read = %+v, want %+v", got, want)
	}
	if runtime.GOOS != "windows" {
		dst, err := os.Lstat(dir)
		if err != nil {
			t.Fatal(err)
		}
		if dst.Mode().Perm() != 0700 {
			t.Fatalf("dir mode = %04o, want 0700", dst.Mode().Perm())
		}
		fst, err := os.Lstat(filepath.Join(dir, testOwnerKey+".json"))
		if err != nil {
			t.Fatal(err)
		}
		if fst.Mode().Perm() != 0600 {
			t.Fatalf("file mode = %04o, want 0600", fst.Mode().Perm())
		}
	}
}

func TestParseOwnerKey(t *testing.T) {
	valid := []string{
		"agy_abcdef12_4321_98765",
		"agy_00000000_2_0",
	}
	for _, k := range valid {
		if _, _, _, ok := ParseOwnerKey(k); !ok {
			t.Errorf("ParseOwnerKey(%q) = false, want true", k)
		}
	}
	invalid := []string{
		"",
		".",
		"..",
		"../agy_abcdef12_4321_98765",
		"agy_abcdef12_4321_98765/x",
		"host_abcdef12_4321_98765",
		"agy_ABCDEF12_4321_98765", // uppercase
		"agy_abcdef1_4321_98765",  // 7 hex
		"agy_abcdef123_4321_98765",
		"agy_abcdef1g_4321_98765",
		"agy_abcdef12_1_98765",   // pid <= 1
		"agy_abcdef12_010_98765", // leading zero
		"agy_abcdef12_4321_-1",
		"agy_abcdef12_4321_98765_extra",
	}
	for _, k := range invalid {
		if _, _, _, ok := ParseOwnerKey(k); ok {
			t.Errorf("ParseOwnerKey(%q) = true, want false", k)
		}
	}
}

func TestValidation(t *testing.T) {
	setupTestDir(t)

	// Valid loopback variants.
	for _, addr := range []string{"127.0.0.1:8080", "localhost:443", "LOCALHOST:1", "[::1]:65535", "127.0.1.1:9999"} {
		ep := validEndpoint()
		ep.LSAddress = addr
		if err := Validate(ep); err != nil {
			t.Errorf("Validate(%q) failed: %v", addr, err)
		}
	}

	// Optional AgentAPIExe may be empty.
	epEmptyExe := validEndpoint()
	epEmptyExe.AgentAPIExe = ""
	if err := Validate(epEmptyExe); err != nil {
		t.Errorf("empty AgentAPIExe rejected: %v", err)
	}

	badCases := []struct {
		name   string
		mutate func(*LiveEndpoint)
	}{
		{"empty conversation id", func(e *LiveEndpoint) { e.ConversationID = "" }},
		{"leading dash conversation id", func(e *LiveEndpoint) { e.ConversationID = "--as-user" }},
		{"whitespace conversation id", func(e *LiveEndpoint) { e.ConversationID = "conv 123" }},
		{"slash conversation id", func(e *LiveEndpoint) { e.ConversationID = "a/b" }},
		{"dotdot conversation id", func(e *LiveEndpoint) { e.ConversationID = ".." }},
		{"control char conversation id", func(e *LiveEndpoint) { e.ConversationID = "conv\n123" }},
		{"0.0.0.0 address", func(e *LiveEndpoint) { e.LSAddress = "0.0.0.0:1234" }},
		{"ipv6 wildcard", func(e *LiveEndpoint) { e.LSAddress = "[::]:1234" }},
		{"remote ip", func(e *LiveEndpoint) { e.LSAddress = "10.0.0.5:1234" }},
		{"remote hostname", func(e *LiveEndpoint) { e.LSAddress = "evil.example.com:1234" }},
		{"port zero", func(e *LiveEndpoint) { e.LSAddress = "127.0.0.1:0" }},
		{"port overflow", func(e *LiveEndpoint) { e.LSAddress = "127.0.0.1:65536" }},
		{"missing port", func(e *LiveEndpoint) { e.LSAddress = "127.0.0.1" }},
		{"empty csrf", func(e *LiveEndpoint) { e.CSRFToken = "" }},
		{"newline csrf", func(e *LiveEndpoint) { e.CSRFToken = "tok-secret\ninjected" }},
		{"relative exe", func(e *LiveEndpoint) { e.AgentAPIExe = "relative/agy" }},
		{"newline exe", func(e *LiveEndpoint) { e.AgentAPIExe = "/usr/bin/agy\n" }},
	}

	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			ep := validEndpoint()
			tc.mutate(&ep)
			err := Write(testOwnerKey, ep)
			if err == nil {
				t.Fatalf("Write accepted invalid endpoint (%s)", tc.name)
			}
			if ep.CSRFToken != "" && strings.Contains(err.Error(), ep.CSRFToken) {
				t.Fatalf("error leaked CSRF token: %v", err)
			}
		})
	}
}

func TestReadRejectsTamperedContent(t *testing.T) {
	dir := setupTestDir(t)
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}

	tampered := validEndpoint()
	tampered.LSAddress = "192.168.1.50:9999"
	raw, _ := json.Marshal(tampered)
	if err := os.WriteFile(filepath.Join(dir, testOwnerKey+".json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, ok := Read(testOwnerKey); ok {
		t.Fatal("Read accepted tampered non-loopback ls_address")
	}

	tampered = validEndpoint()
	tampered.ConversationID = "-flag"
	raw, _ = json.Marshal(tampered)
	if err := os.WriteFile(filepath.Join(dir, testOwnerKey+".json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, ok := Read(testOwnerKey); ok {
		t.Fatal("Read accepted tampered leading-dash conversation_id")
	}
}

func TestRejectsSymlinkAndPermissiveModes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix permissions/symlinks")
	}

	t.Run("symlinked store dir", func(t *testing.T) {
		parent := t.TempDir()
		realDir := filepath.Join(parent, "real")
		if err := os.Mkdir(realDir, 0700); err != nil {
			t.Fatal(err)
		}
		linkDir := filepath.Join(parent, "link")
		if err := os.Symlink(realDir, linkDir); err != nil {
			t.Fatal(err)
		}
		restore := SetDirForTesting(linkDir)
		defer restore()

		if err := Write(testOwnerKey, validEndpoint()); err == nil {
			t.Fatal("Write accepted symlinked store directory")
		}
		if _, ok := Read(testOwnerKey); ok {
			t.Fatal("Read accepted symlinked store directory")
		}
	})

	t.Run("world-readable store dir", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "wide")
		if err := os.Mkdir(dir, 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0755); err != nil {
			t.Fatal(err)
		}
		restore := SetDirForTesting(dir)
		defer restore()

		if err := Write(testOwnerKey, validEndpoint()); err == nil {
			t.Fatal("Write accepted 0755 store directory")
		}
	})

	t.Run("symlinked file and wide file perms", func(t *testing.T) {
		dir := setupTestDir(t)
		if err := Write(testOwnerKey, validEndpoint()); err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(dir, testOwnerKey+".json")
		if err := os.Chmod(p, 0644); err != nil {
			t.Fatal(err)
		}
		if _, ok := Read(testOwnerKey); ok {
			t.Fatal("Read accepted 0644 file")
		}
		other := filepath.Join(t.TempDir(), "other.json")
		raw, _ := json.Marshal(validEndpoint())
		if err := os.WriteFile(other, raw, 0600); err != nil {
			t.Fatal(err)
		}
		_ = os.Remove(p)
		if err := os.Symlink(other, p); err != nil {
			t.Fatal(err)
		}
		if _, ok := Read(testOwnerKey); ok {
			t.Fatal("Read accepted symlinked file")
		}
	})
}

func TestPruneDeadInDir(t *testing.T) {
	dir := setupTestDir(t)
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	files := []string{
		"agy_aaaaaaaa_100_5000.json", // alive, same boot, same starttime -> KEEP
		"agy_bbbbbbbb_100_5000.json", // wrong boot -> DELETE
		"agy_aaaaaaaa_200_6000.json", // dead pid -> DELETE
		"agy_aaaaaaaa_300_7000.json", // pid reused (different starttime) -> DELETE
		"unrelated.json",             // ignored -> KEEP
	}
	for _, f := range files {
		if err := os.WriteFile(filepath.Join(dir, f), []byte(`{}`), 0600); err != nil {
			t.Fatal(err)
		}
	}

	deleted := pruneDeadInDir(dir, "aaaaaaaa", func(pid int) (int64, bool) {
		switch pid {
		case 100:
			return 5000, true
		case 200:
			return 0, false
		case 300:
			return 9999, true // reused PID with new start time
		default:
			return 0, false
		}
	})
	if deleted != 3 {
		t.Fatalf("deleted = %d, want 3", deleted)
	}
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, e := range ents {
		got[e.Name()] = true
	}
	if len(got) != 2 || !got["agy_aaaaaaaa_100_5000.json"] || !got["unrelated.json"] {
		t.Fatalf("remaining files = %v, want alive + unrelated only", got)
	}
}
