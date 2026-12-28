// Package testutil holds small helpers shared by tests.
package testutil

import (
	"os"
	"testing"
)

// ShortTempDir returns a temporary directory with a short path, removed when t
// finishes. Unix domain sockets have a short path limit (~104 bytes on macOS,
// ~108 on Linux and Windows) that t.TempDir exceeds for long test names.
func ShortTempDir(t testing.TB) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "c3")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}
