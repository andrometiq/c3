package queue

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/intake"
)

func TestAppendArrived_ReturnsTheRowAsItIsReadBack(t *testing.T) {
	topicID := int64(7)
	source := &intake.Source{Channel: "telegram", ChatID: -100, TopicID: &topicID, UpdateID: 5, MessageID: 3,
		Attachments: []intake.SourceAttachment{{Kind: "voice", FileID: "note"}}}
	voice := msg(3, "[voice]")
	voice.Attachments = []c3types.Attachment{{Kind: "voice", FileID: "note"}}
	cases := map[string]struct {
		in      *c3types.Inbound
		source  *intake.Source
		pending []string
	}{
		"text":              {in: msg(1, "one")},
		"voice, pending":    {in: voice, source: source, pending: []string{"note"}},
		"cut to size":       {in: msg(4, strings.Repeat("x", MaxRecordBytes+100))},
		"merged for a push": {in: &c3types.Inbound{Channel: "telegram", MessageID: 5, Merged: []c3types.MergedSource{{MessageID: 4}}}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			s := newStore(t)
			rk := freshKey()
			captureLog(t)
			c.in.Timestamp = time.Now()
			mustAppend(t, s, rk, msg(99, "before it"))

			got, err := s.AppendArrived(rk, c.in, c.source, nil, c.pending...)
			if err != nil {
				t.Fatal(err)
			}

			rows, err := s.PeekTracked(rk, -1)
			if err != nil || len(rows) != 2 {
				t.Fatalf("rows=%d err=%v", len(rows), err)
			}
			if !reflect.DeepEqual(got, rows[1]) {
				t.Fatalf("returned %+v\nread     %+v", got, rows[1])
			}
			if got.RecordID == "" || len(got.VoicePending) != len(c.pending) {
				t.Fatalf("row = %+v", got)
			}
		})
	}
}

func TestAppendArrived_ReturnsNoRowWhenTheAppendFails(t *testing.T) {
	s := newStore(t)
	s.SyncDirTestHook = func() error { return os.ErrPermission }
	if row, err := s.AppendArrived(freshKey(), msg(1, "one"), nil, nil); !errors.Is(err, os.ErrPermission) || row.RecordID != "" {
		t.Fatalf("row=%+v err=%v", row, err)
	}
}

// An arriving message must not read the lines before it, however many wait: here
// reading them would show that the first is spoiled.
func TestAppendArrived_AndTheCapReadNoFile(t *testing.T) {
	s := newStore(t)
	rk := freshKey()
	path := s.jsonlPath(rk)
	young := func(id int64) *c3types.Inbound {
		in := msg(id, "x")
		in.Timestamp = time.Now()
		return in
	}
	mustAppend(t, s, rk, young(1))
	mustAppend(t, s, rk, young(2))
	spoilFirstLine(t, path, modTime(t, path))

	row, err := s.AppendArrived(rk, young(3), nil, nil)
	if err != nil || row.Inbound.MessageID != 3 {
		t.Fatalf("row=%+v err=%v", row, err)
	}

	if got := s.StatusFor(rk).Pending; got != 3 {
		t.Fatalf("Pending = %d, want 3: the append read the file", got)
	}
	if err := os.Rename(path, filepath.Join(t.TempDir(), "gone")); err != nil {
		t.Fatal(err)
	}
	if !s.IsUnderCap(rk) {
		t.Fatal("three young lines are under the cap, and no file is needed to say so")
	}
}

func TestIsUnderCap_IsFalseWheneverEvictionHasWork(t *testing.T) {
	line := func(id int64, age time.Duration) storedInbound {
		return storedInbound{Inbound: c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: id, Timestamp: time.Now().Add(-age)}}
	}
	many := func(n int) []storedInbound {
		lines := make([]storedInbound, n)
		for i := range lines {
			lines[i] = line(int64(i+1), time.Hour)
		}
		return lines
	}
	cases := map[string]struct {
		lines       []storedInbound
		cursor      int
		isUnder     bool
		wantDropped int
	}{
		"at the cap":                          {lines: many(MaxMessages), isUnder: true},
		"one over the cap":                    {lines: many(MaxMessages + 1), wantDropped: 1},
		"one over, half of them fetched":      {lines: many(MaxMessages + 1), cursor: MaxMessages / 2, wantDropped: 1},
		"a day before the age limit":          {lines: []storedInbound{line(1, MaxAge-24*time.Hour), line(2, 0)}, isUnder: true},
		"past the age limit":                  {lines: []storedInbound{line(1, MaxAge+time.Minute), line(2, 0)}, wantDropped: 1},
		"a fetched line past the age limit":   {lines: []storedInbound{line(1, MaxAge+time.Minute), line(2, 0)}, cursor: 1, wantDropped: 1},
		"a route that nothing is known about": {},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			s := newStore(t)
			rk := freshKey()
			if len(c.lines) > 0 {
				if err := s.rewrite(rk, c.lines); err != nil {
					t.Fatal(err)
				}
				if err := s.writeCursor(rk, c.cursor); err != nil {
					t.Fatal(err)
				}
				s.refreshIndex(rk)
			}

			if got := s.IsUnderCap(rk); got != c.isUnder {
				t.Fatalf("IsUnderCap = %v, want %v", got, c.isUnder)
			}
			aged, overCount, err := s.EvictOverCap(rk)
			if err != nil || aged+overCount != c.wantDropped {
				t.Fatalf("evicted %d+%d err=%v, want %d", aged, overCount, err, c.wantDropped)
			}
		})
	}
}
