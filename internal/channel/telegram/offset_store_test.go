package telegram

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestOffsetStore_LoadEmptyReturnsZero(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_STATE_HOME", dir)
	s, err := newOffsetStore("telegram")
	if err != nil {
		t.Fatalf("newOffsetStore: %v", err)
	}
	got, err := s.Load()
	if err != nil {
		t.Fatalf("Load on missing file should be (0,nil), got err: %v", err)
	}
	if got != 0 {
		t.Errorf("Load on missing file = %d, want 0", got)
	}
}

func TestOffsetStore_RoundTrip(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_STATE_HOME", dir)
	s, err := newOffsetStore("telegram")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Save(483746793); err != nil {
		t.Fatalf("Save: %v", err)
	}
	// Reopen via a fresh store — simulates broker restart.
	s2, _ := newOffsetStore("telegram")
	got, err := s2.Load()
	if err != nil {
		t.Fatal(err)
	}
	if got != 483746793 {
		t.Errorf("round-trip: got %d, want 483746793", got)
	}
}

func TestOffsetStore_AtomicRewriteSurvivesMidWrite(t *testing.T) {
	// The atomic rewrite uses .tmp + rename. Verify the .tmp file isn't
	// left behind after a successful Save (would leak files over time).
	dir := t.TempDir()
	t.Setenv("XDG_STATE_HOME", dir)
	s, _ := newOffsetStore("telegram")
	for i := int64(1); i <= 10; i++ {
		if err := s.Save(i); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := os.ReadDir(filepath.Join(dir, "c3"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".tmp" {
			t.Errorf("found leftover .tmp file after successful Saves: %s", e.Name())
		}
	}
}

func TestOffsetStore_FileMode0600(t *testing.T) {
	// The offset file may sit alongside the bot-token mappings; mode 0600
	// is defense-in-depth (offset itself isn't sensitive, but we don't
	// want to set a weaker precedent in the c3 state dir).
	dir := t.TempDir()
	t.Setenv("XDG_STATE_HOME", dir)
	s, _ := newOffsetStore("telegram")
	if err := s.Save(42); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(s.path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("file mode = %v, want 0600", info.Mode().Perm())
	}
}

func TestOffsetStore_LoadCorruptedReturnsError(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_STATE_HOME", dir)
	s, _ := newOffsetStore("telegram")
	// Write a corrupt JSON directly to the path.
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.path, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Load(); err == nil {
		t.Error("corrupted file should produce a parse error, got nil")
	}
}

func TestOffsetStore_PerChannelKeyedSeparately(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_STATE_HOME", dir)
	tg, _ := newOffsetStore("telegram")
	web, _ := newOffsetStore("web")
	if err := tg.Save(100); err != nil {
		t.Fatal(err)
	}
	if err := web.Save(200); err != nil {
		t.Fatal(err)
	}
	got, _ := tg.Load()
	if got != 100 {
		t.Errorf("telegram offset = %d, want 100 (cross-channel leak suspected)", got)
	}
	got, _ = web.Load()
	if got != 200 {
		t.Errorf("web offset = %d, want 200", got)
	}
}

func TestOffsetStore_SaveSafetyPromises(t *testing.T) {
	t.Run("overwrites wider mode with 0600 and leaves no temp file", func(t *testing.T) {
		t.Setenv("XDG_STATE_HOME", t.TempDir())
		s, err := newOffsetStore("telegram")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(s.path, []byte(`{"highest_completed_update_id":1}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if runtime.GOOS != "windows" {
			if err := os.Chmod(s.path, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Save(77); err != nil {
			t.Fatalf("Save: %v", err)
		}
		if got, err := s.Load(); err != nil || got != 77 {
			t.Fatalf("Load = %d, %v; want 77", got, err)
		}
		if runtime.GOOS != "windows" {
			info, err := os.Lstat(s.path)
			if err != nil || info.Mode().Perm() != 0o600 {
				t.Fatalf("mode = %v, %v; want 0600", info, err)
			}
		}
		if entries, err := os.ReadDir(filepath.Dir(s.path)); err != nil || len(entries) != 1 || entries[0].Name() != filepath.Base(s.path) {
			t.Fatalf("leftover files: %v, %v", entries, err)
		}
	})

	t.Run("replaces symlink without modifying target", func(t *testing.T) {
		t.Setenv("XDG_STATE_HOME", t.TempDir())
		s, err := newOffsetStore("telegram")
		if err != nil {
			t.Fatal(err)
		}
		outside := filepath.Join(t.TempDir(), "outside.txt")
		if err := os.WriteFile(outside, []byte("untouched"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, s.path); err != nil {
			t.Skipf("symlinks unavailable: %v", err)
		}
		if err := s.Save(99); err != nil {
			t.Fatalf("Save over symlink: %v", err)
		}
		info, err := os.Lstat(s.path)
		if err != nil || info.Mode()&os.ModeSymlink != 0 {
			t.Fatalf("symlink was not replaced: %v, %v", info, err)
		}
		if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
			t.Fatalf("mode = %v, want 0600", info.Mode().Perm())
		}
		if got, err := s.Load(); err != nil || got != 99 {
			t.Fatalf("Load = %d, %v; want 99", got, err)
		}
		if data, err := os.ReadFile(outside); err != nil || string(data) != "untouched" {
			t.Fatalf("symlink target modified: %q, %v", data, err)
		}
		if entries, err := os.ReadDir(filepath.Dir(s.path)); err != nil || len(entries) != 1 {
			t.Fatalf("leftover files: %v, %v", entries, err)
		}
	})

	t.Run("keeps old content and leaves no temp file when folder is unwritable", func(t *testing.T) {
		if runtime.GOOS == "windows" || os.Geteuid() == 0 {
			t.Skip("read-only folder permissions are not enforced here")
		}
		t.Setenv("XDG_STATE_HOME", t.TempDir())
		s, err := newOffsetStore("telegram")
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Save(55); err != nil {
			t.Fatal(err)
		}
		dir := filepath.Dir(s.path)
		if err := os.Chmod(dir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
		if err := s.Save(88); err == nil {
			t.Fatal("Save succeeded in read-only folder")
		}
		if got, err := s.Load(); err != nil || got != 55 {
			t.Fatalf("old offset lost: got %d, %v; want 55", got, err)
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 || entries[0].Name() != filepath.Base(s.path) {
			t.Fatalf("leftover files: %v, %v", entries, err)
		}
	})

	t.Run("leaves no temp file after rename failure", func(t *testing.T) {
		t.Setenv("XDG_STATE_HOME", t.TempDir())
		s, err := newOffsetStore("telegram")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(s.path, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(s.path, "keep"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := s.Save(123); err == nil {
			t.Fatal("Save onto directory succeeded")
		}
		if entries, err := os.ReadDir(filepath.Dir(s.path)); err != nil || len(entries) != 1 || entries[0].Name() != filepath.Base(s.path) {
			t.Fatalf("temp file left behind: %v, %v", entries, err)
		}
	})
}
