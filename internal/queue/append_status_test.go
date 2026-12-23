package queue

import (
	"bytes"
	"math/rand/v2"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
)

// statusOnDisk is the status a store that remembers nothing reads from the files.
func statusOnDisk(t *testing.T, rk RouteKey) Status {
	t.Helper()
	fresh, err := NewStore(QueueDir())
	if err != nil {
		t.Fatal(err)
	}
	fresh.refreshIndex(rk)
	return fresh.StatusFor(rk)
}

func mustAppend(t *testing.T, s *Store, rk RouteKey, in *c3types.Inbound) {
	t.Helper()
	if err := s.Append(rk, in); err != nil {
		t.Fatal(err)
	}
}

func modTime(t *testing.T, path string) time.Time {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.ModTime()
}

func setModTime(t *testing.T, path string, at time.Time) {
	t.Helper()
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatal(err)
	}
}

// spoilFirstLine makes the first line unparseable without changing the file's
// size. Given the old modification time too, only reading the file can tell.
func spoilFirstLine(t *testing.T, path string, at time.Time) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("x"), 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	setModTime(t, path, at)
}

// replaceWithSpoiledCopy puts another file of the same size and modification
// time at path, with its first line unparseable.
func replaceWithSpoiledCopy(t *testing.T, path string) {
	t.Helper()
	at := modTime(t, path)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+".copy", data, 0600); err != nil {
		t.Fatal(err)
	}
	spoilFirstLine(t, path+".copy", at)
	if err := os.Rename(path+".copy", path); err != nil {
		t.Fatal(err)
	}
}

func TestAppend_CountsWithoutReadingEarlierLines(t *testing.T) {
	s := newStore(t)
	rk := freshKey()
	path := s.jsonlPath(rk)
	mustAppend(t, s, rk, msg(1, "one"))
	mustAppend(t, s, rk, msg(2, "two"))
	spoilFirstLine(t, path, modTime(t, path))

	mustAppend(t, s, rk, msg(3, "three"))

	if got := s.StatusFor(rk).Pending; got != 3 {
		t.Fatalf("Pending = %d, want 3: the append read the lines before it", got)
	}
}

// Each change is one the append can't add its line to, so it must read the file.
func TestAppend_RecountsAfterAChangeItDidNotMake(t *testing.T) {
	cases := map[string]func(t *testing.T, s *Store, rk RouteKey, path string){
		"another file of the same size and time": func(t *testing.T, s *Store, rk RouteKey, path string) {
			replaceWithSpoiledCopy(t, path)
		},
		"another size at the same time": func(t *testing.T, s *Store, rk RouteKey, path string) {
			at := modTime(t, path)
			if err := appendRawLine(t, QueueDir(), rk, `{"channel":"telegram"}`); err != nil {
				t.Fatal(err)
			}
			setModTime(t, path, at)
		},
		"the same size at another time": func(t *testing.T, s *Store, rk RouteKey, path string) {
			spoilFirstLine(t, path, modTime(t, path).Add(time.Second))
		},
		"a moved cursor": func(t *testing.T, s *Store, rk RouteKey, path string) {
			if err := s.writeCursor(rk, 1); err != nil {
				t.Fatal(err)
			}
		},
		"a line left by an append that failed": func(t *testing.T, s *Store, rk RouteKey, path string) {
			s.SyncDirTestHook = func() error { return os.ErrPermission }
			if err := s.Append(rk, msg(9, "not acknowledged")); err == nil {
				t.Fatal("append succeeded without a directory sync")
			}
			s.SyncDirTestHook = nil
		},
		"an end in mid-line, already counted": func(t *testing.T, s *Store, rk RouteKey, path string) {
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Truncate(path, info.Size()-1); err != nil {
				t.Fatal(err)
			}
			s.refreshIndex(rk)
			spoilFirstLine(t, path, modTime(t, path))
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			s := newStore(t)
			rk := freshKey()
			mustAppend(t, s, rk, msg(1, "one"))
			mustAppend(t, s, rk, msg(2, "two"))
			change(t, s, rk, s.jsonlPath(rk))

			mustAppend(t, s, rk, msg(3, "three"))

			want := statusOnDisk(t, rk)
			if want.Pending == 3 {
				t.Fatal("the change left the count at 3, so this case proves nothing")
			}
			if got := s.StatusFor(rk); got != want {
				t.Fatalf("status = %+v, file says %+v", got, want)
			}
		})
	}
}

func TestAppend_RecountsAfterAChangeBeforeItReturns(t *testing.T) {
	cases := map[string]func(t *testing.T, other *Store, rk RouteKey){
		"another file at the path": func(t *testing.T, other *Store, rk RouteKey) {
			replaceWithSpoiledCopy(t, other.jsonlPath(rk))
		},
		"another writer's line": func(t *testing.T, other *Store, rk RouteKey) {
			mustAppend(t, other, rk, msg(9, "from elsewhere"))
		},
		"a moved cursor": func(t *testing.T, other *Store, rk RouteKey) {
			if err := other.writeCursor(rk, 1); err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			s := newStore(t)
			other, err := NewStore(QueueDir())
			if err != nil {
				t.Fatal(err)
			}
			rk := freshKey()
			mustAppend(t, s, rk, msg(1, "one"))
			mustAppend(t, s, rk, msg(2, "two"))
			s.SyncDirTestHook = func() error {
				change(t, other, rk)
				return nil
			}

			mustAppend(t, s, rk, msg(3, "three"))

			want := statusOnDisk(t, rk)
			if want.Pending == 3 {
				t.Fatal("the change left the count at 3, so this case proves nothing")
			}
			if got := s.StatusFor(rk); got != want {
				t.Fatalf("status = %+v, file says %+v", got, want)
			}
		})
	}
}

// Nothing can be injected between Append's look at the file and its write, so
// this hands countAppended what Append would see if another writer got in there.
func TestCountAppended_RefusesALineMoreThanItsOwn(t *testing.T) {
	s := newStore(t)
	rk := freshKey()
	mustAppend(t, s, rk, msg(1, "one"))
	stat := func() os.FileInfo {
		info, err := os.Stat(s.jsonlPath(rk))
		if err != nil {
			t.Fatal(err)
		}
		return info
	}
	other, err := NewStore(QueueDir())
	if err != nil {
		t.Fatal(err)
	}
	before := stat()
	mustAppend(t, other, rk, msg(2, "from elsewhere"))
	between := stat()
	mustAppend(t, other, rk, msg(3, "own"))
	after := stat()

	if s.countAppended(rk, before, after, int(after.Size()-between.Size()), time.Now()) {
		t.Fatalf("counted one line where two arrived: %+v", s.StatusFor(rk))
	}
}

func TestAppend_LinesBeforeTheCursorAreNotPending(t *testing.T) {
	s := newStore(t)
	rk := freshKey()
	if err := s.writeCursor(rk, 3); err != nil {
		t.Fatal(err)
	}
	for i, want := range []int{0, 0, 0, 1, 2} {
		mustAppend(t, s, rk, msg(int64(i+1), "x"))
		if got := s.StatusFor(rk).Pending; got != want {
			t.Fatalf("after line %d with the cursor at 3: Pending = %d, want %d", i+1, got, want)
		}
	}
}

func TestAppend_UnreadableRouteKeepsItsAgesUnknown(t *testing.T) {
	s := newStore(t)
	rk := freshKey()
	mustAppend(t, s, rk, msg(1, "one"))
	if err := appendRawLine(t, QueueDir(), rk, strings.Repeat("x", 9<<20)); err != nil {
		t.Fatal(err)
	}
	captureLog(t)
	for i := int64(2); i < 4; i++ {
		mustAppend(t, s, rk, msg(i, "x"))
		if got, want := s.StatusFor(rk), statusOnDisk(t, rk); got != want || got.Pending != int(i)+1 {
			t.Fatalf("status = %+v, file says %+v", got, want)
		}
	}
}

// Appends mixed at random with everything else that touches a route's files.
// After each append the status is the file's, and the file gained that one line.
func TestAppend_StatusMatchesTheFileWhateverHappensBetween(t *testing.T) {
	for seed := uint64(0); seed < 10; seed++ {
		random := rand.New(rand.NewPCG(seed, 1))
		s := newStore(t)
		captureLog(t)
		rk := freshKey()
		path := s.jsonlPath(rk)
		lastID := int64(0)
		appendNext := func(to *Store) {
			lastID++
			in := msg(lastID, "x")
			in.Timestamp = time.Unix(1_800_000_000+random.Int64N(100_000), 0)
			if random.IntN(8) == 0 {
				in.Timestamp = time.Time{}
			}
			mustAppend(t, to, rk, in)
		}
		for step := 0; step < 120; step++ {
			other, err := NewStore(QueueDir())
			if err != nil {
				t.Fatal(err)
			}
			// A change may fail (nothing to consume, no file yet): only its effect matters.
			switch random.IntN(20) {
			case 0:
				_, _ = s.Consume(rk, 1+random.IntN(3))
			case 1:
				_, _ = s.RemoveIDs(rk, map[int64][]int{lastID: nil})
			case 2:
				_, _ = other.RemoveIDs(rk, map[int64][]int{lastID: nil})
			case 3:
				appendNext(other)
			case 4: // torn tail
				if f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600); err == nil {
					_, _ = f.WriteString(`{"channel":"tele`)
					_ = f.Close()
				}
			case 5:
				if info, err := os.Stat(path); err == nil && info.Size() > 0 {
					_ = os.Truncate(path, random.Int64N(info.Size()))
				}
			case 6:
				_ = s.writeCursor(rk, random.IntN(12))
			case 7:
				_ = os.Remove(path)
			case 8: // the line stays although the append fails
				s.SyncDirTestHook = func() error { return os.ErrPermission }
				_ = s.Append(rk, msg(9999, "y"))
				s.SyncDirTestHook = nil
			default:
				before, _ := os.ReadFile(path)
				appendNext(s)
				after, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if len(before) > 0 && before[len(before)-1] != '\n' {
					before = append(before, '\n')
				}
				added, kept := bytes.CutPrefix(after, before)
				if !kept || bytes.Count(added, []byte{'\n'}) != 1 || added[len(added)-1] != '\n' {
					t.Fatalf("seed %d step %d: the append did not add exactly one line: %q", seed, step, added)
				}
				if got, want := s.StatusFor(rk), statusOnDisk(t, rk); got != want {
					t.Fatalf("seed %d step %d: status = %+v, file says %+v", seed, step, got, want)
				}
			}
		}
	}
}
