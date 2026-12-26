package osutil

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
)

// fullLog writes a log that is due to be renamed, and returns its path and text.
func fullLog(t *testing.T) (path, text string) {
	t.Helper()
	path, text = filepath.Join(t.TempDir(), "adapter.log"), strings.Repeat("old\n", maxLogBytes/4+1)
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path, text
}

// openAndLog opens the log and writes line, as a process that starts does.
func openAndLog(t *testing.T, path, line string) *os.File {
	t.Helper()
	log, err := OpenLog(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { log.Close() })
	if _, err := log.WriteString(line); err != nil {
		t.Fatal(err)
	}
	return log
}

func requireLog(t *testing.T, path, want string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != want {
		t.Fatalf("%s holds %d bytes ending in %q, want %d", filepath.Base(path), len(got), got[max(0, len(got)-40):], len(want))
	}
}

func TestOpenLogKeepsTheOldLogBesideANewOne(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("an open log can't be renamed here")
	}
	path, old := fullLog(t)
	if err := os.WriteFile(path+".1", []byte("older"), 0o600); err != nil {
		t.Fatal(err)
	}
	running, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer running.Close()

	openAndLog(t, path, "new\n")
	if _, err := running.WriteString("still running\n"); err != nil {
		t.Fatal(err)
	}
	openAndLog(t, path, "newer\n")
	requireLog(t, path+".1", old+"still running\n")
	requireLog(t, path, "new\nnewer\n")
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("the new log is %v, %v; want 0600", info, err)
	}
}

// Many starting at once rename one time: a second would lose the old log.
func TestOpenLogRenamesOnceForAllThatStart(t *testing.T) {
	for range 20 {
		path, old := fullLog(t)
		start, done := make(chan struct{}), sync.WaitGroup{}
		for range 16 {
			done.Go(func() {
				<-start
				if log, err := OpenLog(path); err != nil {
					t.Error(err)
				} else {
					log.Close()
				}
			})
		}
		close(start)
		done.Wait()
		requireLog(t, path+".1", old)
	}
}

func TestOpenLogGoesOnInALogItCantRename(t *testing.T) {
	path, old := fullLog(t)
	if err := os.MkdirAll(filepath.Join(path+".1", "in the way"), 0o700); err != nil {
		t.Fatal(err)
	}
	openAndLog(t, path, "new\n")
	requireLog(t, path, old+"new\n")
}
