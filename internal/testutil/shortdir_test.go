package testutil

import (
	"os"
	"path/filepath"
	"testing"
)

func TestShortTempDirRemovedOnCleanup(t *testing.T) {
	var dir string
	t.Run("create", func(t *testing.T) {
		dir = ShortTempDir(t)
		if info, err := os.Stat(dir); err != nil || !info.IsDir() {
			t.Fatalf("ShortTempDir(%q): %v", dir, err)
		}
		if len(filepath.Base(dir)) > 20 {
			t.Errorf("base name %q is unexpectedly long", filepath.Base(dir))
		}
	})
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("ShortTempDir %q was not removed on cleanup: %v", dir, err)
	}
}
