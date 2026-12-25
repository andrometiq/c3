package osutil

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestWriteFileAtomic(t *testing.T) {
	t.Run("new file contents permissions and cleanup", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "state.json")
		if err := WriteFileAtomic(path, []byte("hello"), 0o600); err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(path)
		if err != nil || string(got) != "hello" {
			t.Fatalf("read = %q, %v; want hello", got, err)
		}
		if runtime.GOOS != "windows" {
			info, err := os.Stat(path)
			if err != nil || info.Mode().Perm() != 0o600 {
				t.Fatalf("mode = %v, %v; want 0600", info, err)
			}
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 || entries[0].Name() != "state.json" {
			t.Fatalf("leftover files in %s: %v, %v", dir, entries, err)
		}
	})

	t.Run("existing file overwritten with requested permissions", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "state.json")
		if err := os.WriteFile(path, []byte("longer-previous-content"), 0o644); err != nil {
			t.Fatal(err)
		}
		if runtime.GOOS != "windows" {
			if err := os.Chmod(path, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if err := WriteFileAtomic(path, []byte("new"), 0o600); err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(path)
		if err != nil || string(got) != "new" {
			t.Fatalf("read = %q, %v; want new", got, err)
		}
		if runtime.GOOS != "windows" {
			info, err := os.Stat(path)
			if err != nil || info.Mode().Perm() != 0o600 {
				t.Fatalf("mode = %v, %v; want 0600", info, err)
			}
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 {
			t.Fatalf("leftover files: %v, %v", entries, err)
		}
	})

	t.Run("symlink target replaced and link kept", func(t *testing.T) {
		root := t.TempDir()
		realDir := filepath.Join(root, "real")
		linkDir := filepath.Join(root, "link")
		if err := os.MkdirAll(realDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(linkDir, 0o700); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(realDir, "target.json")
		if err := os.WriteFile(target, []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(linkDir, "state.json")
		if err := os.Symlink(target, link); err != nil {
			t.Skipf("symlinks unavailable: %v", err)
		}
		if err := WriteFileAtomic(link, []byte("updated"), 0o600); err != nil {
			t.Fatal(err)
		}
		info, err := os.Lstat(link)
		if err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("link was replaced: %v, %v", info, err)
		}
		if got, err := os.ReadFile(target); err != nil || string(got) != "updated" {
			t.Fatalf("target = %q, %v; want updated", got, err)
		}
		if entries, err := os.ReadDir(realDir); err != nil || len(entries) != 1 {
			t.Fatalf("leftover files in target dir: %v, %v", entries, err)
		}
		if entries, err := os.ReadDir(linkDir); err != nil || len(entries) != 1 {
			t.Fatalf("leftover files in link dir: %v, %v", entries, err)
		}
	})

	t.Run("no temp file left after rename failure", func(t *testing.T) {
		dir := t.TempDir()
		// A directory at path lets CreateTemp succeed and forces Rename to fail.
		targetDir := filepath.Join(dir, "occupied")
		if err := os.Mkdir(targetDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(targetDir, "keep"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := WriteFileAtomic(targetDir, []byte("data"), 0o600); err == nil {
			t.Fatal("WriteFileAtomic onto a directory succeeded")
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 1 || entries[0].Name() != "occupied" {
			t.Fatalf("temp file left behind after failure: %v, %v", entries, err)
		}
	})

	t.Run("unwritable folder fails", func(t *testing.T) {
		if runtime.GOOS == "windows" || os.Geteuid() == 0 {
			t.Skip("read-only folder permissions are not enforced here")
		}
		dir := filepath.Join(t.TempDir(), "ro")
		if err := os.Mkdir(dir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
		if err := WriteFileAtomic(filepath.Join(dir, "state.json"), []byte("x"), 0o600); err == nil {
			t.Fatal("WriteFileAtomic succeeded in a read-only folder")
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Fatalf("unexpected files in read-only folder: %v, %v", entries, err)
		}
	})
}

func TestWriteFileAtomicNoFollow(t *testing.T) {
	t.Run("new and overwritten file get requested mode and leave no temp file", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "state.json")
		if err := WriteFileAtomicNoFollow(path, []byte("first"), 0o600); err != nil {
			t.Fatal(err)
		}
		if runtime.GOOS != "windows" {
			if err := os.Chmod(path, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if err := WriteFileAtomicNoFollow(path, []byte("second"), 0o600); err != nil {
			t.Fatal(err)
		}
		if got, err := os.ReadFile(path); err != nil || string(got) != "second" {
			t.Fatalf("read = %q, %v; want second", got, err)
		}
		if runtime.GOOS != "windows" {
			info, err := os.Lstat(path)
			if err != nil || info.Mode().Perm() != 0o600 {
				t.Fatalf("mode = %v, %v; want 0600", info, err)
			}
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 || entries[0].Name() != "state.json" {
			t.Fatalf("leftover files in %s: %v, %v", dir, entries, err)
		}
	})

	t.Run("symlink replaced and target untouched", func(t *testing.T) {
		root := t.TempDir()
		realDir := filepath.Join(root, "real")
		linkDir := filepath.Join(root, "link")
		if err := os.MkdirAll(realDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(linkDir, 0o700); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(realDir, "target.json")
		if err := os.WriteFile(target, []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(linkDir, "state.json")
		if err := os.Symlink(target, link); err != nil {
			t.Skipf("symlinks unavailable: %v", err)
		}
		if err := WriteFileAtomicNoFollow(link, []byte("updated"), 0o600); err != nil {
			t.Fatal(err)
		}
		info, err := os.Lstat(link)
		if err != nil || info.Mode()&os.ModeSymlink != 0 {
			t.Fatalf("link was not replaced: %v, %v", info, err)
		}
		if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
			t.Fatalf("mode = %v; want 0600", info.Mode().Perm())
		}
		if got, err := os.ReadFile(link); err != nil || string(got) != "updated" {
			t.Fatalf("link file = %q, %v; want updated", got, err)
		}
		if got, err := os.ReadFile(target); err != nil || string(got) != "old" {
			t.Fatalf("target modified: %q, %v; want old", got, err)
		}
		if entries, err := os.ReadDir(realDir); err != nil || len(entries) != 1 {
			t.Fatalf("leftover files in target dir: %v, %v", entries, err)
		}
		if entries, err := os.ReadDir(linkDir); err != nil || len(entries) != 1 {
			t.Fatalf("leftover files in link dir: %v, %v", entries, err)
		}
	})

	t.Run("target is a folder fails and leaves nothing behind", func(t *testing.T) {
		dir := t.TempDir()
		targetDir := filepath.Join(dir, "occupied")
		if err := os.Mkdir(targetDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(targetDir, "keep"), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := WriteFileAtomicNoFollow(targetDir, []byte("data"), 0o600); err == nil {
			t.Fatal("WriteFileAtomicNoFollow onto a directory succeeded")
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 1 || entries[0].Name() != "occupied" {
			t.Fatalf("temp file left behind after failure: %v, %v", entries, err)
		}
	})

	t.Run("unwritable folder fails and keeps existing file", func(t *testing.T) {
		if runtime.GOOS == "windows" || os.Geteuid() == 0 {
			t.Skip("read-only folder permissions are not enforced here")
		}
		dir := filepath.Join(t.TempDir(), "ro")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "state.json")
		if err := os.WriteFile(path, []byte("keep"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
		if err := WriteFileAtomicNoFollow(path, []byte("new"), 0o600); err == nil {
			t.Fatal("WriteFileAtomicNoFollow succeeded in a read-only folder")
		}
		if got, err := os.ReadFile(path); err != nil || string(got) != "keep" {
			t.Fatalf("existing file = %q, %v; want keep", got, err)
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 || entries[0].Name() != "state.json" {
			t.Fatalf("unexpected files in read-only folder: %v, %v", entries, err)
		}
	})
}

func TestSyncDir(t *testing.T) {
	if err := SyncDir(t.TempDir()); err != nil {
		t.Fatalf("SyncDir(tempdir): %v", err)
	}
	if runtime.GOOS != "windows" {
		if err := SyncDir(filepath.Join(t.TempDir(), "missing")); err == nil {
			t.Fatal("SyncDir on missing directory succeeded")
		}
	}
}
