package updater

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"testing/fstest"
)

var expectedTTSRuntimeAssets = []string{
	"tts-handler.py",
	filepath.Join("tts-pkg", "tts.py"),
	filepath.Join("tts-pkg", "providers", "__init__.py"),
	filepath.Join("tts-pkg", "providers", "openrouter-gemini-tts.py"),
	filepath.Join("tts-pkg", "providers", "sarvam-bulbul-v3.py"),
	filepath.Join("tts-pkg", "providers", "elevenlabs-flash-v25.py"),
}

func TestValidateTTSBundleRequiresEveryRuntimeAsset(t *testing.T) {
	for _, missing := range expectedTTSRuntimeAssets {
		t.Run(filepath.ToSlash(missing), func(t *testing.T) {
			source := writeTTSBundle(t, t.TempDir(), "complete")
			if err := os.Remove(filepath.Join(source, missing)); err != nil {
				t.Fatal(err)
			}
			if err := ValidateTTSBundle(source); err == nil {
				t.Fatalf("bundle without %s passed validation", missing)
			}
		})
	}
}

func TestInstallTTSBundleFSPreservesCustomProviders(t *testing.T) {
	source := fstest.MapFS{}
	for _, name := range expectedTTSRuntimeAssets {
		source[filepath.ToSlash(name)] = &fstest.MapFile{Data: []byte("embedded-" + filepath.Base(name)), Mode: 0o644}
	}
	dest := t.TempDir()
	old := writeTTSBundle(t, dest, "old")
	custom := filepath.Join(old, "tts-pkg", "providers", "custom.py")
	if err := os.WriteFile(custom, []byte("custom"), 0o644); err != nil {
		t.Fatal(err)
	}
	previous, err := InstallTTSBundleFS(dest, source)
	if err != nil {
		t.Fatalf("InstallTTSBundleFS: %v", err)
	}
	if got, err := os.ReadFile(filepath.Join(previous, "tts-handler.py")); err != nil || string(got) != "old-tts-handler.py" {
		t.Fatalf("replaced handler in %q=%q err=%v", previous, got, err)
	}
	if got, err := os.ReadFile(filepath.Join(dest, ttsBundleRelativePath, "tts-handler.py")); err != nil || string(got) != "embedded-tts-handler.py" {
		t.Fatalf("installed handler=%q err=%v", got, err)
	}
	if got, err := os.ReadFile(custom); err != nil || string(got) != "custom" {
		t.Fatalf("custom provider=%q err=%v", got, err)
	}
}

// The new files can't be moved in and the old ones can't be moved back.
func TestInstallBundleKeepsTheOldFilesWhenRollbackFails(t *testing.T) {
	src, dest := writeSTTBundle(t, t.TempDir(), "new"), t.TempDir()
	custom := filepath.Join("stt-pkg", "providers", "custom.py")
	if err := os.WriteFile(filepath.Join(writeSTTBundle(t, dest, "old"), custom), []byte("custom"), 0o644); err != nil {
		t.Fatal(err)
	}
	calls := 0
	renameFn = func(from, to string) error {
		if calls++; calls > 1 {
			return os.ErrPermission
		}
		return os.Rename(from, to)
	}
	err := InstallSTTBundle(dest, src)
	renameFn = os.Rename
	backup := filepath.Join(dest, "plugins", "c3", ".c3-stt-backup")
	if err == nil || !strings.Contains(err.Error(), backup) {
		t.Fatalf("error doesn't say where the old files are: %v", err)
	}
	if _, err := os.Stat(filepath.Join(backup, custom)); err != nil {
		t.Fatalf("old files lost: %v", err)
	}
	if err := InstallSTTBundle(dest, src); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dest, sttBundleRelativePath, custom)); err != nil {
		t.Fatalf("the next install lost the user's provider: %v", err)
	}
}

// A read-only folder stands in for one that `sudo c3-broker update` left to root.
func TestInstallBundleGoesOnWhenTheOldFolderCannotBeRemoved(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs file modes")
	}
	for _, b := range []bundle{sttBundle, ttsBundle} {
		write := writeSTTBundle
		if b.name == "TTS" {
			write = writeTTSBundle
		}
		src, dest := os.DirFS(write(t, t.TempDir(), "new")), t.TempDir()
		if err := os.Chmod(write(t, dest, "old"), 0o555); err != nil {
			t.Fatal(err)
		}
		leftovers := func() []string {
			found, _ := filepath.Glob(filepath.Join(dest, "plugins", "c3", ".c3-stage-*"))
			return found
		}
		for i := 1; i <= 4; i++ {
			if _, err := b.install(dest, src); err != nil {
				t.Fatalf("%s update %d: %v", b.name, i, err)
			}
		}
		left := leftovers()
		if len(left) != 1 {
			t.Fatalf("%s: want the one folder that can't be removed, got %v", b.name, left)
		}
		if err := os.Chmod(left[0], 0o755); err != nil {
			t.Fatal(err)
		}
		if _, err := b.install(dest, src); err != nil || len(leftovers()) != 0 {
			t.Fatalf("%s: %v not cleaned up: %v", b.name, leftovers(), err)
		}
	}
}

func TestInstallTTSBundleRefusesSymlinkDestinationRoot(t *testing.T) {
	source := writeTTSBundle(t, t.TempDir(), "new")
	parent := t.TempDir()
	outside := t.TempDir()
	dest := filepath.Join(parent, "c3")
	if err := os.Symlink(outside, dest); err != nil {
		if runtime.GOOS == "windows" {
			t.Skipf("symlinks unavailable on Windows: %v", err)
		}
		t.Fatal(err)
	}
	if _, err := InstallTTSBundleFS(dest, os.DirFS(source)); err == nil {
		t.Fatal("symlink destination root must be refused")
	}
}

func writeTTSBundle(t *testing.T, root, label string) string {
	t.Helper()
	dir := filepath.Join(root, ttsBundleRelativePath)
	for _, name := range expectedTTSRuntimeAssets {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(label+"-"+filepath.Base(name)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}
