package queue

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/intake"
)

// Status is a per-route snapshot for /status and /queue. Pending is lines after
// the cursor; OldestUnix and NewestUnix are the MIN and MAX timestamps over the
// PENDING lines (0 when empty). They are NOT head/tail positional (B5): a
// drained-in line carries its original timestamp and lands at the tail, so a
// positional "oldest = head" would misreport — MIN/MAX read correctly regardless
// of file position.
type Status struct {
	Pending    int
	OldestUnix int64
	NewestUnix int64
}

// Store owns the queue directory. It is single-owner per route (the broker
// funnels every route's file ops through that route's RouteWorker goroutine), so
// the file ops hold no per-file locks. Only the cheap cross-route status index
// is mutex-guarded — it touches no files.
type Store struct {
	dir          string
	sourceMu     sync.Mutex // guards routeSources and serializes source-bearing appends across routes
	routeSources map[string]map[sourceKey]*intake.Source

	mu sync.Mutex // guards idx ONLY (the cross-route status counters)
	// idx is keyed by the canonical RouteKey.File() string, NOT by RouteKey:
	// RouteKey.TopicID is a *int64 and queueRouteKey mints a FRESH pointer per
	// call, so two RouteKeys for the same logical route are DISTINCT Go map keys.
	// Keying by File() collapses that per-call pointer churn into exactly one
	// canonical entry per route — so the count is deterministic, drain clears it,
	// and StatusFor/StatusAll stay file-free / race-free (I7).
	idx map[string]indexEntry

	// lastTrashGC is the UnixNano of the last gcTrash sweep. It throttles the
	// GC piggybacked on retirePair/snapshotDropped to once per trashGCInterval
	// via a lock-free CAS — no goroutine, ticker, or shutdown lifecycle. The
	// startup sweep bypasses it.
	lastTrashGC atomic.Int64

	// retentionDisabled is set when the .trash/ retention dir could not be
	// created at construction (item G). Retention is defense-in-depth on TOP of
	// the primary durable queue, so its subdir failing must NOT take down the
	// whole queue: the store runs with retirePair hard-deleting (deletePair) and
	// snapshotDropped / gcTrash no-op'ing. Read-only after NewStore, so no lock.
	retentionDisabled bool

	// rewriteTestHook injects a failure immediately before rewrite mutates the
	// JSONL. Tests use it to pin cursor-first crash semantics.
	rewriteTestHook func() error

	// SyncDirTestHook injects a failure after file bytes land, before directory fsync.
	// Tests set it only while the route owner is idle.
	SyncDirTestHook func() error
}

// indexEntry is a route's Status and what it was counted from: the file as it was
// then, and the cursor. While both still hold, an append can add its own line to
// the Status instead of reading the file again.
type indexEntry struct {
	Status
	file   os.FileInfo
	cursor int
}

// storedInbound is the queue's private on-disk envelope. Embedding keeps every
// frozen Inbound key at the top level. The _c3_* keys are additive, ignored by
// old readers, and never appear on the public IPC Inbound:
//
//   - RecordID is this queue line's immutable identity.
//   - SourceRecordID is the immutable identity of the source line copied by a
//     drain. It lets a retry distinguish later edits that reuse MessageID.
//   - VoicePending is the only authority for which voice attachments still need
//     enrichment. Agent-visible placeholder text is deliberately not state.
//   - Source preserves the original provider occurrence independently of Inbound.
//   - AttachmentsState holds raw STT outcomes by source attachment index.
type storedInbound struct {
	c3types.Inbound
	Origin           string                  `json:"origin,omitempty"`
	RecordID         string                  `json:"_c3_queue_id,omitempty"`
	SourceRecordID   string                  `json:"_c3_drained_record_id,omitempty"`
	VoicePending     []string                `json:"_c3_voice_pending,omitempty"`
	Source           *intake.Source          `json:"_c3_source,omitempty"`
	AttachmentsState intake.AttachmentsState `json:"_c3_attachments_state,omitempty"`
}

// TrackedInbound exposes queue-private identity only to broker internals. The
// public Inbound remains unchanged, so private fields cannot leak over IPC.
// Empty IDs identify legacy lines written before the private envelope existed.
type TrackedInbound struct {
	Origin           string
	Inbound          c3types.Inbound
	RecordID         string
	SourceRecordID   string
	VoicePending     []string
	Source           *intake.Source
	AttachmentsState intake.AttachmentsState
}

// NewStore creates the queue dir (0700) and returns a Store. Call
// RecoverOnStartup once after construction to rebuild the index from disk.
func NewStore(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, fmt.Errorf("queue: mkdir %s: %w", dir, err)
	}
	s := &Store{
		dir:          dir,
		idx:          map[string]indexEntry{},
		routeSources: map[string]map[sourceKey]*intake.Source{},
	}
	if err := os.MkdirAll(filepath.Join(dir, trashDirName), 0700); err != nil {
		// Item G: the .trash/ retention window is defense-in-depth on top of the
		// primary durable queue. Its subdir failing to create (e.g. a stray FILE
		// named .trash occupies the path) must NOT disable the whole queue — that
		// would drop the PRIMARY loss protection because a secondary subfeature
		// failed. Fail toward keeping the queue: run with retention DISABLED
		// (retirePair hard-deletes, snapshotDropped + gcTrash no-op). Loud log so
		// the degraded mode is visible in broker.log.
		log.Printf("queue: WARNING could not create retention dir %s: %v — running with .trash retention DISABLED; drains hard-delete instead of retaining for TrashTTL", filepath.Join(dir, trashDirName), err)
		s.retentionDisabled = true
	}
	return s, nil
}

func (s *Store) jsonlPath(rk RouteKey) string { return filepath.Join(s.dir, rk.File()+".jsonl") }
func (s *Store) curPath(rk RouteKey) string   { return filepath.Join(s.dir, rk.File()+".cur") }

// Append writes one JSON line and fsyncs it (data + parent dir), then updates
// the status index. The caller (worker) only treats the source update_id as
// offset-eligible AFTER this returns nil.
func (s *Store) Append(rk RouteKey, in *c3types.Inbound, sources ...*intake.Source) error {
	_, err := s.AppendTrackedSource(rk, in, intake.Optional(sources))
	return err
}

// AppendTracked is Append plus the durable identity of the exact line written.
// The identity survives queue rewrites and lets a live-delivery ack remove that
// line even when another pending edit has the same channel MessageID.
func (s *Store) AppendTracked(rk RouteKey, in *c3types.Inbound, voicePending ...string) (string, error) {
	return s.AppendTrackedSource(rk, in, nil, voicePending...)
}

// AppendDrainedTracked appends a drain copy and privately records the immutable
// source-line identity it represents. An empty sourceRecordID is accepted for a
// legacy untracked source: retries then fail toward another copy, never toward
// mistaking an unrelated same-MessageID line for the landed record.
func (s *Store) AppendDrainedTracked(rk RouteKey, in *c3types.Inbound, sourceRecordID string, sources ...*intake.Source) (string, error) {
	return s.appendTracked(rk, in, sourceRecordID, nil, intake.Optional(sources), nil, "drain")
}

func (s *Store) appendTracked(rk RouteKey, in *c3types.Inbound, sourceRecordID string, voicePending []string, source *intake.Source, states intake.AttachmentsState, origin ...string) (string, error) {
	row, err := s.appendTrackedPrepared(rk, in, sourceRecordID, voicePending, source, states, nil, origin...)
	return row.RecordID, err
}

// appendTrackedPrepared returns the row as a later read gives it.
func (s *Store) appendTrackedPrepared(rk RouteKey, in *c3types.Inbound, sourceRecordID string, voicePending []string, source *intake.Source, states intake.AttachmentsState, prepare func(*storedInbound) error, origin ...string) (row TrackedInbound, err error) {
	if source != nil {
		s.sourceMu.Lock()
		defer s.sourceMu.Unlock()
		source = s.firstSourceLocked(source)
	}
	if states == nil {
		states = intake.NewAttachmentsState(attachmentSource(source, in), voicePending)
	}
	if err := states.Validate(attachmentSource(source, in)); err != nil {
		return row, err
	}
	// Stamp the record format version on the way to disk. Append is the ONLY
	// place a record enters the queue, so it is the only place that has to do
	// this — rewrite() and snapshotDropped() re-serialize records that were
	// already written, and must preserve whatever V those records carried (0,
	// meaning version 1, for everything queued before this field existed).
	//
	// The stamp goes on a COPY, never on the caller's struct: Append takes a
	// pointer the broker still holds and delivers over IPC after this returns,
	// and mutating it here would be a side effect on the caller's value rather
	// than a change to what the queue stores. Apart from the presentation-field
	// normalization below, the copy marshals byte-identically to the original
	// (shared slices/pointers are only read during marshal). A nil `in` keeps its
	// existing behaviour — marshals to "null" — instead of panicking on the
	// dereference.
	var rec *storedInbound
	if in != nil {
		cp := *in
		// A merged burst is a live-delivery presentation assembled only after its
		// source messages were persisted as discrete rows. appendTracked is the
		// single entrance to durable queue storage, so enforce that presentation
		// never persists here even if a recovery/fallback caller hands us a poisoned
		// Inbound. Clear Merged on the copy, and copy Attachments before clearing
		// SourceMessageID so the caller's live presentation remains untouched.
		cp.Merged = nil
		for _, attachment := range cp.Attachments {
			if attachment.SourceMessageID == 0 {
				continue
			}
			cp.Attachments = append([]c3types.Attachment(nil), cp.Attachments...)
			for i := range cp.Attachments {
				cp.Attachments[i].SourceMessageID = 0
			}
			break
		}
		if cp.V == 0 {
			cp.V = c3types.InboundRecordVersion
		}
		rec = &storedInbound{
			Inbound: cp,
			Origin: func() string {
				if len(origin) > 0 {
					return origin[0]
				}
				return ""
			}(),
			RecordID:         rand.Text(),
			SourceRecordID:   sourceRecordID,
			VoicePending:     append([]string(nil), voicePending...),
			Source:           source.Clone(),
			AttachmentsState: states.Clone(),
		}
	}
	if prepare != nil {
		if err := prepare(rec); err != nil {
			return row, err
		}
	}
	data, err := json.Marshal(rec)
	if err != nil {
		return row, fmt.Errorf("queue: marshal: %w", err)
	}
	if len(data) > MaxRecordBytes {
		if data, err = s.boundRecord(rk, rec, data); err != nil {
			return row, err
		}
	}
	// Parsed from the bytes that get written, and before that: a line that can't
	// be read back must not count as stored.
	var written storedInbound
	if err := json.Unmarshal(data, &written); err != nil {
		return row, fmt.Errorf("queue: read back: %w", err)
	}
	f, err := os.OpenFile(s.jsonlPath(rk), os.O_APPEND|os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return row, fmt.Errorf("queue: open append: %w", err)
	}
	// Self-heal a torn tail before appending. A previous Append can leave a
	// PARTIAL line with no trailing newline: Go's poll.FD.Write loops over short
	// writes, so an ENOSPC/EFBIG write persists the bytes it managed to write and
	// still returns an error (Append then reports failure and the broker holds the
	// Telegram offset — worker.go's disk-full path). Power loss can leave the same
	// tail. Appending straight onto that fragment CONCATENATES this record onto it,
	// and the joined line no longer parses — so THIS message is destroyed even
	// though Append returns nil and the caller then lets the offset advance past
	// it. Emitting the missing separator in the SAME write keeps the fragment on a
	// line of its own (quarantined + logged on the next read) and lands this record
	// intact. Never truncate the fragment: a duplicate is recoverable, a destroyed
	// message is not.
	before, statErr := f.Stat()
	endsWithNewline := false
	if statErr == nil && before.Size() > 0 {
		var last [1]byte
		_, rerr := f.ReadAt(last[:], before.Size()-1)
		endsWithNewline = rerr == nil && last[0] == '\n'
		if rerr == nil && !endsWithNewline {
			log.Printf("queue: %s: torn tail detected (file ends mid-line at %d bytes) — inserting the missing separator so the incoming record is not concatenated onto the fragment", rk.File(), before.Size())
			data = append([]byte{'\n'}, data...)
		}
	}
	data = append(data, '\n')
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return row, fmt.Errorf("queue: write: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return row, fmt.Errorf("queue: fsync: %w", err)
	}
	after, statErr := f.Stat()
	if err := f.Close(); err != nil {
		return row, fmt.Errorf("queue: close: %w", err)
	}
	// fsync the parent dir so a freshly O_CREATE'd .jsonl's directory entry is
	// durable across a power-loss crash — otherwise a crash right after Append
	// returns nil could lose the message the broker already treated as persisted
	// (and whose update_id it has since let the Telegram offset advance past).
	if err := s.syncDir(); err != nil {
		return row, err
	}
	if rec != nil && rec.Source != nil {
		s.recordRouteSourceLocked(rk.File(), rec.Source)
	}
	if rec == nil {
		s.refreshIndex(rk)
		return row, nil
	}
	if !endsWithNewline || statErr != nil || !s.countAppended(rk, before, after, len(data), rec.Timestamp) {
		s.refreshIndex(rk)
	}
	return pendingTrackedFrom([]storedInbound{written}, 0)[0], nil
}

// truncationMarker is appended to a record whose Text boundRecord had to cut. It
// is deliberately in-band and human-readable: the agent reads Text, and a cut-off
// message that does not SAY it was cut off reads as a complete message.
const truncationMarker = "\n\n⚠️ [C3] This message was truncated: the record was %d bytes, past the %d-byte per-record queue bound. The full original is retained under %s for %d days."

// truncationMarkerNoRetention is the same notice for a store whose .trash/
// retention could not be created (item G) — the cut bytes are gone, and saying so
// is the whole point of the marker.
const truncationMarkerNoRetention = "\n\n⚠️ [C3] This message was truncated: the record was %d bytes, past the %d-byte per-record queue bound, and queue retention is DISABLED — the removed text was not kept."

// boundRecord brings an over-bound record under MaxRecordBytes, retaining the
// FULL original under .trash/ first and marking the stored copy as truncated.
//
// Why truncate rather than reject: Append's error contract is "not persisted",
// and the caller (the route worker) then holds the channel offset so the source
// redelivers. For the producers that actually make oversize records — the
// debounce-merge re-queue, a plugin that replaces the merged text, an STT
// transcript off a subprocess's stdout — redelivery reproduces the SAME oversize
// record, forever, and the offset never advances: one bad record would stop the
// route from receiving anything ever again. Truncating keeps the route alive,
// keeps the message's identity and its first megabyte, keeps the removed bytes
// recoverable for TrashTTL, and says out loud that it happened. Rejecting trades
// one damaged message for a dead route.
//
// Why not leave it alone: a record past MaxRecordBytes is not merely large, it is
// undeliverable and contagious — past 4 MiB no fetch_queue response can ever
// carry it, and past 8 MiB it makes the whole route unparseable (see
// pendingStats). The bound is the one place every producer passes through.
func (s *Store) boundRecord(rk RouteKey, rec *storedInbound, data []byte) ([]byte, error) {
	if rec == nil {
		return data, nil // a nil record marshals to "null"; it is never over-bound
	}
	if err := s.retainOversize(rk, data); err != nil {
		return nil, err
	}
	marker := fmt.Sprintf(truncationMarker, len(data), MaxRecordBytes, s.trashDir(), int(TrashTTL/(24*time.Hour)))
	if s.retentionDisabled {
		marker = fmt.Sprintf(truncationMarkerNoRetention, len(data), MaxRecordBytes)
	}
	// One pass is enough, and that is arithmetic rather than optimism: JSON never
	// encodes a byte to LESS than one byte, so dropping k bytes from Text drops at
	// least k bytes from the encoding. Cut the overflow plus the marker's own
	// worst-case cost (6x covers \u00XX escaping of every byte it contains), then
	// PROVE it with the re-marshal below rather than trusting the estimate — an
	// estimate that drifts from the encoder is exactly the class of bug this file
	// is being hardened against.
	cut := len(rec.Text) - (len(data) - MaxRecordBytes) - 6*len(marker)
	if cut < 0 {
		cut = 0
	}
	cp := *rec
	cp.Text = strings.ToValidUTF8(rec.Text[:cut], "") + marker
	out, err := json.Marshal(&cp)
	if err != nil {
		return nil, fmt.Errorf("queue: marshal truncated record: %w", err)
	}
	if len(out) > MaxRecordBytes {
		// The bloat is not in Text (a rogue plugin stuffing Attachments/Event).
		// Drop the text entirely and try once more.
		cp.Text = marker
		if out, err = json.Marshal(&cp); err != nil {
			return nil, fmt.Errorf("queue: marshal truncated record: %w", err)
		}
		if len(out) > MaxRecordBytes {
			return nil, fmt.Errorf("queue: record is %d bytes with an empty Text (bound %d) — the oversize content is outside Text and cannot be trimmed here", len(out), MaxRecordBytes)
		}
	}
	log.Printf("queue: %s: msg=%d record was %d bytes (bound %d) — stored TRUNCATED at %d bytes; the queued copy says so in its own text",
		rk.File(), rec.MessageID, len(data), MaxRecordBytes, len(out))
	return out, nil
}

// retainOversize copies the FULL original record into
// .trash/<base>.<stamp>.oversize.jsonl before boundRecord truncates it, using the
// same crash-safe writer as snapshotDropped/quarantineCorrupt. A failure returns
// BEFORE the truncation, so nothing is cut that was not first kept
// (fail-toward-keeping) — the queue's standing rule for every destructive path.
func (s *Store) retainOversize(rk RouteKey, data []byte) error {
	base := rk.File()
	if s.retentionDisabled {
		log.Printf("queue: %s: record is %d bytes (bound %d) and .trash retention is DISABLED — the truncated bytes are NOT recoverable", base, len(data), MaxRecordBytes)
		return nil
	}
	stamp := firstFreeStamp(time.Now().UnixNano(), func(st int64) bool {
		return pathExists(s.trashOversize(base, st))
	})
	final := s.trashOversize(base, stamp)
	if err := s.writeTrashLines(final, [][]byte{data}); err != nil {
		return err
	}
	log.Printf("queue: %s: full %d-byte original retained at %s for TrashTTL before truncation", base, len(data), final)
	s.gcTrash(time.Now())
	return nil
}

// syncDir fsyncs the queue directory so newly-created or renamed entries (new
// .jsonl on first Append, renamed .cur/.jsonl on writeCursor/rewrite) are
// durable across a crash. Mirrors offset_store.go's dir-fsync.
func (s *Store) syncDir() error {
	if s.SyncDirTestHook != nil {
		if err := s.SyncDirTestHook(); err != nil {
			return err
		}
	}
	// Windows disallows fsync on a directory handle (FlushFileBuffers returns
	// ERROR_ACCESS_DENIED). Skipping it here is REQUIRED for correctness, not
	// just durability polish: Append() propagates this error, the poll loop
	// treats it as "not persisted" and never advances the Telegram offset —
	// Telegram then redelivers the same updates forever (infinite re-queue +
	// re-notify loop, the Windows spam). Do not "optimize" this guard away.
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(s.dir)
	if err != nil {
		return fmt.Errorf("queue: open dir for fsync: %w", err)
	}
	if err := d.Sync(); err != nil {
		_ = d.Close()
		return fmt.Errorf("queue: fsync dir: %w", err)
	}
	if err := d.Close(); err != nil {
		return fmt.Errorf("queue: close dir: %w", err)
	}
	return nil
}

// readLines returns the parsed inbound lines and the cursor. A line that does not
// parse becomes a sentinel-tagged placeholder carrying its RAW bytes, so the
// cursor's line numbering stays aligned with the file AND the bytes survive long
// enough to be quarantined into .trash/ before a rewrite strips them.
//
// Nothing is logged here, deliberately: readLines runs on every Peek/Pending/status
// refresh, so a log at this point would repeat on every poll. The never-silent
// lines fire once each, where the loss actually happens — Consume (the cursor steps
// past the bytes, making them permanently undeliverable) and quarantineCorrupt (the
// bytes leave the live file).
func (s *Store) readLines(rk RouteKey) (lines []storedInbound, cursor int, err error) {
	f, err := os.Open(s.jsonlPath(rk))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, 0, nil
		}
		return nil, 0, fmt.Errorf("queue: open read: %w", err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			lines = append(lines, storedInbound{}) // keep line-number alignment
			continue
		}
		var in storedInbound
		if jerr := json.Unmarshal([]byte(line), &in); jerr != nil {
			// Corrupt line: keep a placeholder so the cursor's line-number stays
			// aligned with the file, but mark it skippable via a zero MessageID
			// caller filters. We tag it with a sentinel channel so Peek/Consume
			// can drop it.
			//
			// Text here is NOT a message body — it is the line's RAW bytes, kept
			// so quarantineCorrupt can copy them into .trash/ before a rewrite
			// discards them. Never read .Text off a raw lines[] element without
			// checking the sentinel first; every current reader does.
			lines = append(lines, storedInbound{Inbound: c3types.Inbound{Channel: corruptSentinel, Text: line}})
			continue
		}
		lines = append(lines, in)
	}
	if serr := sc.Err(); serr != nil {
		return nil, 0, fmt.Errorf("queue: scan: %w", serr)
	}
	cursor = s.readCursor(rk)
	return lines, cursor, nil
}

const corruptSentinel = "\x00corrupt"

// countPendingLines counts the record lines after the cursor WITHOUT parsing
// them. One record is one line, so this count survives the two things that break
// readLines — a line that does not parse, and a line too long for its scanner
// buffer — which is exactly when an honest count matters most. A file ending
// mid-line (a torn tail Append has not healed yet) still holds that fragment's
// record, so it counts as a line.
func (s *Store) countPendingLines(rk RouteKey) (int, error) {
	f, err := os.Open(s.jsonlPath(rk))
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("queue: open count: %w", err)
	}
	defer f.Close()
	buf := make([]byte, 64*1024)
	total := 0
	torn := false
	for {
		k, rerr := f.Read(buf)
		if k > 0 {
			total += bytes.Count(buf[:k], []byte{'\n'})
			torn = buf[k-1] != '\n'
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			return 0, fmt.Errorf("queue: count read: %w", rerr)
		}
	}
	if torn {
		total++
	}
	pending := total - s.readCursor(rk)
	if pending < 0 {
		pending = 0
	}
	return pending, nil
}

// pendingFrom returns the non-corrupt lines after the cursor.
func pendingFrom(lines []storedInbound, cursor int) []c3types.Inbound {
	tracked := pendingTrackedFrom(lines, cursor)
	out := make([]c3types.Inbound, 0, len(tracked))
	for _, in := range tracked {
		out = append(out, in.Inbound)
	}
	return out
}

func pendingTrackedFrom(lines []storedInbound, cursor int) []TrackedInbound {
	if cursor < 0 {
		cursor = 0
	}
	if cursor > len(lines) {
		cursor = len(lines)
	}
	out := make([]TrackedInbound, 0, len(lines)-cursor)
	for _, in := range lines[cursor:] {
		if in.Channel == corruptSentinel {
			continue
		}
		out = append(out, TrackedInbound{
			Inbound:          in.Inbound,
			Origin:           in.Origin,
			RecordID:         in.RecordID,
			SourceRecordID:   in.SourceRecordID,
			VoicePending:     append([]string(nil), in.VoicePending...),
			Source:           in.Source.Clone(),
			AttachmentsState: storedAttachmentsState(in),
		})
	}
	return out
}

// PendingVoiceRows returns the still-pending records whose private voice state
// says at least one attachment has not reached a terminal outcome. Text is never
// inspected: a user can legitimately send content that resembles a C3 voice
// placeholder, while legacy rows have no VoicePending field and are already final.
func (s *Store) PendingVoiceRows(rk RouteKey) []TrackedInbound {
	lines, cursor, err := s.readLines(rk)
	if err != nil {
		log.Printf("queue: %s: cannot scan pending voice rows: %v", rk.File(), err)
		return nil
	}
	tracked := pendingTrackedFrom(lines, cursor)
	out := make([]TrackedInbound, 0)
	for _, in := range tracked {
		if len(in.VoicePending) > 0 {
			out = append(out, in)
		}
	}
	return out
}

// PendingVoiceRowsAll scans every indexed pending route once. It is intended for
// broker startup, after RecoverOnStartup has rebuilt the status index and before
// route workers can mutate queue files.
func (s *Store) PendingVoiceRowsAll() map[RouteKey][]TrackedInbound {
	out := make(map[RouteKey][]TrackedInbound)
	for rk := range s.StatusAll() {
		if rows := s.PendingVoiceRows(rk); len(rows) > 0 {
			out[rk] = rows
		}
	}
	return out
}

// Peek returns up to n oldest pending messages without advancing the cursor.
func (s *Store) Peek(rk RouteKey, n int) ([]c3types.Inbound, error) {
	lines, cursor, err := s.readLines(rk)
	if err != nil {
		return nil, err
	}
	pending := pendingFrom(lines, cursor)
	if n >= 0 && n < len(pending) {
		pending = pending[:n]
	}
	return pending, nil
}

// PeekTracked is Peek plus each pending line's queue-private durable identity
// and drain provenance. It is for broker mutation bookkeeping only; callers
// must send only TrackedInbound.Inbound over public IPC.
func (s *Store) PeekTracked(rk RouteKey, n int) ([]TrackedInbound, error) {
	lines, cursor, err := s.readLines(rk)
	if err != nil {
		return nil, err
	}
	pending := pendingTrackedFrom(lines, cursor)
	if n >= 0 && n < len(pending) {
		pending = pending[:n]
	}
	return pending, nil
}

// Consume returns up to n oldest pending messages AND advances the cursor past
// them (corrupt placeholder lines are stepped over too). Retires the pair into
// .trash/ (recoverable for TrashTTL) when the cursor reaches EOF.
func (s *Store) Consume(rk RouteKey, n int) ([]c3types.Inbound, error) {
	lines, cursor, err := s.readLines(rk)
	if err != nil {
		return nil, err
	}
	// n < 0 is the "consume all" sentinel; clamp the capacity hint so a negative
	// n never reaches make() as a cap (which would panic "makeslice: cap out of
	// range"). For "all", size the hint to the worst-case pending count.
	cap0 := n
	if cap0 < 0 {
		cap0 = len(lines) - cursor
	}
	if cap0 < 0 {
		cap0 = 0
	}
	out := make([]c3types.Inbound, 0, cap0)
	pos := cursor
	stepped := 0
	for pos < len(lines) && (n < 0 || len(out) < n) {
		in := lines[pos]
		pos++
		if in.Channel == corruptSentinel {
			stepped++
			continue // step over corrupt lines, don't return them
		}
		out = append(out, in.Inbound)
	}
	// Stepping the cursor over an unparseable line is the moment that line becomes
	// permanently undeliverable, so it must never be silent. The cursor only moves
	// forward, so each corrupt line is walked here exactly once.
	if stepped > 0 {
		log.Printf("queue: %s: cursor stepped over %d unparseable line(s) — those bytes will never be delivered as messages (raw bytes retained in .trash/ when the line is removed or the pair retires)", rk.File(), stepped)
	}
	// Advance the cursor to pos (after the last consumed/skipped line).
	if pos >= len(lines) {
		if err := s.retirePair(rk); err != nil {
			return nil, err
		}
	} else if err := s.writeCursor(rk, pos); err != nil {
		return nil, err
	}
	s.refreshIndex(rk)
	return out, nil
}

// Pending returns the count of pending messages and the oldest (MIN) pending
// timestamp (zero time when empty).
func (s *Store) Pending(rk RouteKey) (int, time.Time) {
	n, oldest, _, _ := s.pendingStats(rk)
	return n, oldest
}

// pendingStats returns the pending count plus the MIN and MAX pending timestamps
// (both zero time when empty) from ONE readLines scan — the shared source for
// Pending (MIN) and refreshIndex (MIN + MAX). Ages are MIN/MAX over the pending
// set, NOT head/tail positional (B5), so a drained-in line whose original
// timestamp lands at the tail is still reflected. Zero-timestamp lines (synthetic
// / unset) are ignored so a stray one never drags MIN to the epoch — mirroring
// oldestSuffix's Unix<=0 guard. cursor is the one counted from, -1 when the
// lines could not be read.
func (s *Store) pendingStats(rk RouteKey) (n int, oldest, newest time.Time, cursor int) {
	lines, cursor, err := s.readLines(rk)
	if err != nil {
		// An unreadable queue is NOT an empty queue. Returning 0 here reported a
		// route holding real messages as empty to /status, to the attach backlog
		// summary and to the held-notice count — silently, and permanently: the
		// usual cause is a record past readLines' scanner cap, which never clears
		// itself, while Peek fails with "token too long" the whole time.
		//
		// The COUNT does not depend on the parse — one record is one line — so
		// count the separators instead of guessing. That is a real number, and it
		// is the number every "how much is waiting" consumer actually wants. The
		// timestamps genuinely are unknown, so they stay zero; callers already
		// guard Unix <= 0.
		counted, cerr := s.countPendingLines(rk)
		log.Printf("queue: %s: UNREADABLE (%v) — reporting %d pending line(s) counted WITHOUT parsing (count error: %v). "+
			"Peek/Consume will keep failing on this route until the offending line is removed; the retained copies are under %s",
			rk.File(), err, counted, cerr, s.trashDir())
		return counted, time.Time{}, time.Time{}, -1
	}
	pending := pendingFrom(lines, cursor)
	for _, in := range pending {
		if in.Timestamp.IsZero() {
			continue
		}
		if oldest.IsZero() || in.Timestamp.Before(oldest) {
			oldest = in.Timestamp
		}
		if newest.IsZero() || in.Timestamp.After(newest) {
			newest = in.Timestamp
		}
	}
	return len(pending), oldest, newest, cursor
}

// StatusFor returns the single-route snapshot from the in-memory status index
// (Pending + OldestUnix). Cheap; touches NO files — so a per-topic /status read
// is race-free against the route worker's concurrent Append/Consume/rewrite (it
// reads the same mutex-guarded counters StatusAll uses, not the .jsonl/.cur off
// the worker goroutine). A route with nothing queued returns the zero Status
// (Pending 0). See I7.
//
// RouteKey's TopicID is a *int64, so two RouteKeys for the same route can carry
// distinct pointers and would NOT be equal as Go map keys. The index is therefore
// keyed by the canonical File() basename (what the rest of the store and the
// on-disk layout key on), so a single keyed lookup matches by VALUE identity
// regardless of which pointer the caller's RouteKey carries.
func (s *Store) StatusFor(rk RouteKey) Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.idx[rk.File()].Status
}

// StatusAll returns a snapshot of the in-memory status index (all known routes
// with pending > 0). Cheap; touches no files.
func (s *Store) StatusAll() map[RouteKey]Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[RouteKey]Status, len(s.idx))
	for fileBase, v := range s.idx {
		if v.Pending > 0 {
			if rk, ok := parseRouteFile(fileBase); ok {
				out[rk] = v.Status
			}
		}
	}
	return out
}

// IsUnderCap reports, without reading a file, that EvictOverCap has nothing to do.
// It says false when it can't tell, as while fetched lines still stand before the
// cursor: they count for the cap, but the index doesn't know their age.
func (s *Store) IsUnderCap(rk RouteKey) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.idx[rk.File()]
	return entry.file != nil && entry.cursor == 0 && entry.Pending <= MaxMessages &&
		entry.OldestUnix > time.Now().Add(-MaxAge).Unix()
}

// EvictOverCap drops the oldest lines exceeding MaxMessages OR older than MaxAge
// (a cap-only rewrite), adjusting the cursor by the number dropped. Returns the
// age-dropped and count-dropped totals (both zero when under cap). Never silent — the broker logs + sends a
// Telegram notice when dropped > 0.
func (s *Store) EvictOverCap(rk RouteKey) (aged, overCount int, err error) {
	lines, cursor, err := s.readLines(rk)
	if err != nil || len(lines) == 0 {
		return 0, 0, err
	}
	// rewrite() strips corrupt placeholders from the file, so the cap/age/cursor
	// math must run on the corrupt-free real-line view — otherwise corrupt lines
	// inflate the count (over-evicting) and desync the rewritten file's length
	// from newCursor (risking double-serve or skip). Project lines→real and map
	// the cursor into the same corrupt-free coordinate space.
	real := make([]storedInbound, 0, len(lines))
	cursorReal := 0 // cursor mapped into the corrupt-free index space
	var corrupt []string
	for i, in := range lines {
		if i < cursor && in.Channel != corruptSentinel {
			cursorReal++
		}
		if in.Channel == corruptSentinel {
			corrupt = append(corrupt, in.Text)
			continue
		}
		real = append(real, in)
	}
	if len(real) == 0 {
		// Only corrupt lines remained; rewrite drops them all. The resulting
		// zero-byte .jsonl carries nothing recoverable, so retirePair plain-removes
		// it rather than cluttering .trash/ with an empty snapshot.
		if err := s.quarantineCorrupt(rk, corrupt); err != nil {
			return 0, 0, err
		}
		if err := s.rewrite(rk, real); err != nil {
			return 0, 0, err
		}
		if err := s.retirePair(rk); err != nil {
			return 0, 0, err
		}
		s.refreshIndex(rk)
		return 0, 0, nil
	}
	cutoff := time.Now().Add(-MaxAge)
	// Find how many leading real lines to drop: by age first, then by count.
	drop := 0
	for _, in := range real {
		if !in.Timestamp.IsZero() && in.Timestamp.Before(cutoff) {
			drop++
			continue
		}
		break
	}
	aged = drop
	if len(real)-drop > MaxMessages {
		drop += (len(real) - drop) - MaxMessages
	}
	if drop == 0 {
		return 0, 0, nil
	}
	if drop > len(real) {
		drop = len(real)
	}
	overCount = drop - aged
	kept := real[drop:]
	// Snapshot the dropped lines into .trash/ BEFORE the live rewrite discards
	// them, so a cap/age eviction stays recoverable for TrashTTL — UNLESS retention
	// is disabled (the .trash/ dir couldn't be created at NewStore), in which case
	// snapshotDropped no-ops and the dropped lines are hard-deleted by the rewrite.
	// A crash between the snapshot and the rewrite leaves the lines in both places —
	// a harmless duplicate GC'd later; a snapshot failure returns before the
	// rewrite, so the live queue is untouched (fail-toward-keeping).
	if err := s.snapshotDropped(rk, real[:drop]); err != nil {
		return 0, 0, err
	}
	if err := s.quarantineCorrupt(rk, corrupt); err != nil {
		return 0, 0, err
	}
	newCursor := cursorReal - drop
	if newCursor < 0 {
		newCursor = 0
	}
	retire := newCursor >= len(kept)
	// Commit a lowered cursor before shortening the file. If the rewrite then
	// fails or the process dies, the old file may replay a consumed line; the
	// inverse order leaves an old, larger cursor on the short file and silently
	// hides a pending line.
	if !retire {
		if err := s.writeCursor(rk, newCursor); err != nil {
			return 0, 0, err
		}
	}
	if err := s.rewrite(rk, kept); err != nil {
		s.refreshIndex(rk)
		return 0, 0, err
	}
	if retire {
		if err := s.retirePair(rk); err != nil {
			return 0, 0, err
		}
	}
	s.refreshIndex(rk)
	return aged, overCount, nil
}

// ResolveVoiceText atomically records one attachment's terminal text and removes
// its file ID from the row's private pending set. A duplicate resolve, a legacy
// row, or a row already consumed/evicted is a clean no-op; callers can then use
// the revision-line path without ever inferring state from agent-visible text.
func (s *Store) ResolveVoiceText(rk RouteKey, recordID, fileID, newText string) (resolved, allDone bool, err error) {
	resolved, allDone, _, err = s.ResolveVoiceOutcome(rk, recordID, fileID, newText, newText, intake.STTOutcome{STT: intake.STTFailed, Error: "metadata_unavailable"}, nil)
	return
}

// ResolveVoiceOutcome budgets the complete mutated row before its atomic rewrite.
// Both text variants are broker presentations of the same voice segment.
func (s *Store) ResolveVoiceOutcome(rk RouteKey, recordID, fileID, newText, oversizeText string, outcome intake.STTOutcome, snapshot intake.AttachmentsState) (resolved, allDone bool, final intake.STTOutcome, err error) {
	if err := outcome.Validate(); err != nil {
		return false, false, final, err
	}
	if err := snapshot.Validate(nil); err != nil {
		return false, false, final, err
	}
	if recordID == "" || fileID == "" {
		return false, false, final, nil
	}
	var candidate storedInbound
	var stateErr error
	resolved, err = s.rewritePending(rk, func(in storedInbound) bool {
		if in.RecordID != recordID || in.DrainedFrom != "" {
			return false
		}
		stateSource := attachmentSource(in.Source, &in.Inbound)
		states := storedAttachmentsState(in)
		if stateErr = states.Validate(stateSource); stateErr != nil {
			return false
		}
		if snapshot != nil {
			if stateErr = snapshot.Validate(stateSource); stateErr != nil {
				return false
			}
		}
		pending := false
		for _, id := range in.VoicePending {
			pending = pending || id == fileID
		}
		if !pending {
			return false
		}
		candidate = in
		candidate.VoicePending = nil
		for _, id := range in.VoicePending {
			if id != fileID {
				candidate.VoicePending = append(candidate.VoicePending, id)
			}
		}
		// Pending siblings are budgeted by their own completion, not a scheduler snapshot.
		candidate.AttachmentsState = states
		final, stateErr = completeVoiceRecord(&candidate, fileID, newText, oversizeText, outcome)
		return stateErr == nil
	}, func(in *storedInbound) {
		*in = candidate
		allDone = len(in.VoicePending) == 0
	})
	if err != nil {
		return false, false, intake.STTOutcome{}, err
	}
	if stateErr != nil {
		return false, false, intake.STTOutcome{}, stateErr
	}
	return resolved, allDone, final, nil
}

// rewritePending is the crash-safe voice-row mutation composite: readLines,
// cursor projection, quarantine, cursor-first remap, atomic JSONL rewrite, then
// status refresh.
func (s *Store) rewritePending(rk RouteKey, match func(storedInbound) bool, mutate func(*storedInbound)) (bool, error) {
	return s.rewritePendingMatches(rk, match, mutate, false)
}

// all is reserved for explicit identity backfill; voice resolution keeps its
// original first-match behavior and skips frozen drain copies.
func (s *Store) rewritePendingMatches(rk RouteKey, match func(storedInbound) bool, mutate func(*storedInbound), all bool) (bool, error) {
	lines, cursor, err := s.readLines(rk)
	if err != nil || len(lines) == 0 {
		return false, err
	}
	// Project lines→real (corrupt-free) and map the cursor into that index space,
	// mirroring EvictOverCap so a rewrite that drops corrupt lines doesn't desync
	// the cursor from the rewritten file.
	real := make([]storedInbound, 0, len(lines))
	cursorReal := 0
	var corrupt []string
	for i, in := range lines {
		if in.Channel == corruptSentinel {
			corrupt = append(corrupt, in.Text)
			continue
		}
		if i < cursor {
			cursorReal++
		}
		real = append(real, in)
	}
	// Find the matching message among the still-pending (cursor-onward) real lines.
	found := false
	for idx := cursorReal; idx < len(real); idx++ {
		// B7: drained-in copies keep frozen text; organic STT refresh (matched by
		// per-chat MessageID) must never hit a moved line that collides on id.
		if !all && real[idx].DrainedFrom != "" {
			continue
		}
		if match(real[idx]) {
			mutate(&real[idx])
			found = true
			if !all {
				break
			}
		}
	}
	if !found {
		return false, nil
	}
	if err := s.quarantineCorrupt(rk, corrupt); err != nil {
		return false, err
	}
	// rewrite strips corrupt lines, so this remapped cursor can only be lower.
	// Persist it first: interruption then replays consumed data from the old
	// file instead of hiding pending data in the shortened file.
	if cursorReal != cursor {
		if err := s.writeCursor(rk, cursorReal); err != nil {
			return false, err
		}
	}
	if err := s.rewrite(rk, real); err != nil {
		s.refreshIndex(rk)
		return false, err
	}
	s.refreshIndex(rk)
	return true, nil
}

// RemoveIDs removes, from the PENDING region of the route's file, the lines
// selected by sel — for each MessageID, the set of 1-based OCCURRENCE ORDINALS
// (that id's position among its OWN pending occurrences, oldest→newest in file
// order) to remove — and returns the removed records in file order. It is the
// non-prefix companion to Consume (which can only advance the single cursor
// past an oldest prefix, store.go Consume): a drain of "6-10 leaving 1-5" is a
// mid-range removal Consume cannot express.
//
// Selection is by OCCURRENCE POSITION, not a per-id count (amendment A2,
// hardened): a queue can legitimately hold two lines with one MessageID — an
// edited message re-dispatches with the SAME id — and the caller selects
// LINES, so sel[5]={2} removes ONLY the 2nd id-5 line and keeps the 1st (a
// per-id count budget would always take the FIRST occurrence — a silent
// wrong-line removal when the operator named the later one). Ids absent from
// pending, and ordinals no longer present (a concurrent consume shifted that
// id's occurrences down), match nothing and are simply not in the returned
// slice, so a crash-retry re-issue converges on the surviving intersection
// (idempotent).
//
// It reuses the proven composite (same internals as EvictOverCap/ResolveVoiceText):
// readLines + cursor projection → walk pending counting per-id occurrences and
// partition selected vs kept → snapshotDropped the removed lines to .trash/
// (recoverable for TrashTTL, INV-4) BEFORE the atomic rewrite (tmp → fsync →
// rename → dir-fsync) → cursor remap → retirePair when the pending region
// empties → refreshIndex. Only lines AT/AFTER the cursor are eligible; the
// consumed (pre-cursor) region is preserved. Corrupt placeholder lines are
// stepped over — never removed, never counted in the walk. A call that
// matches nothing mutates no file (idempotent no-op).
func (s *Store) RemoveIDs(rk RouteKey, sel map[int64][]int) (removed []c3types.Inbound, err error) {
	if len(sel) == 0 {
		return nil, nil // nothing requested — clean no-op, no file I/O
	}
	// Project the caller's ordinal lists into per-id ordinal SETS. The caller's
	// frozen selection is never mutated (phase 2 reuses it across a re-issue).
	want := make(map[int64]map[int]bool, len(sel))
	for id, ords := range sel {
		set := make(map[int]bool, len(ords))
		for _, o := range ords {
			set[o] = true
		}
		want[id] = set
	}
	seen := make(map[int64]int)
	return s.removeRecords(rk, func(in storedInbound) bool {
		seen[in.MessageID]++
		return want[in.MessageID][seen[in.MessageID]]
	})
}

// RemoveRecordIDs removes exactly the pending queue lines named by their
// broker-private durable identities. Missing, already-consumed, and legacy
// untracked records are clean no-ops: uncertainty must leave a duplicate, never
// delete a different line.
func (s *Store) RemoveRecordIDs(rk RouteKey, ids []string) ([]c3types.Inbound, error) {
	want := make(map[string]bool, len(ids))
	for _, id := range ids {
		if id != "" {
			want[id] = true
		}
	}
	if len(want) == 0 {
		return nil, nil
	}
	return s.removeRecords(rk, func(in storedInbound) bool {
		return in.RecordID != "" && want[in.RecordID]
	})
}

func (s *Store) removeRecords(rk RouteKey, match func(storedInbound) bool) (removed []c3types.Inbound, err error) {
	lines, cursor, err := s.readLines(rk)
	if err != nil || len(lines) == 0 {
		return nil, err
	}
	real := make([]storedInbound, 0, len(lines))
	cursorReal := 0
	var corrupt []string
	for i, in := range lines {
		if in.Channel == corruptSentinel {
			corrupt = append(corrupt, in.Text)
			continue
		}
		if i < cursor {
			cursorReal++
		}
		real = append(real, in)
	}
	kept := make([]storedInbound, 0, len(real))
	kept = append(kept, real[:cursorReal]...)
	removedStored := make([]storedInbound, 0)
	for idx := cursorReal; idx < len(real); idx++ {
		in := real[idx]
		if match(in) {
			removedStored = append(removedStored, in)
			removed = append(removed, in.Inbound)
			continue
		}
		kept = append(kept, in)
	}
	if len(removedStored) == 0 {
		return nil, nil // no pending line matched — mutate nothing (idempotent)
	}
	// Snapshot the removed lines into .trash/ BEFORE the live rewrite discards them,
	// so a wrong-source/wrong-range drain stays recoverable for TrashTTL (INV-4). A
	// snapshot failure returns before the rewrite, so the live queue is untouched
	// (fail-toward-keeping); a crash between snapshot and rewrite leaves the lines in
	// both places — a harmless duplicate GC'd later.
	if err := s.snapshotDropped(rk, removedStored); err != nil {
		return nil, err
	}
	if err := s.quarantineCorrupt(rk, corrupt); err != nil {
		return nil, err
	}
	retire := cursorReal >= len(kept)
	// Removing pending lines leaves the consumed region unchanged, while
	// stripping corrupt lines can lower its coordinate. Commit that lower
	// cursor before shortening JSONL so interruption can only replay.
	if !retire {
		if err := s.writeCursor(rk, cursorReal); err != nil {
			return nil, err
		}
	}
	if err := s.rewrite(rk, kept); err != nil {
		s.refreshIndex(rk)
		return nil, err
	}
	if retire {
		if err := s.retirePair(rk); err != nil {
			return nil, err
		}
	}
	s.refreshIndex(rk)
	return removed, nil
}

// RecoverOnStartup scans the queue dir and rebuilds the status index. A route
// whose cursor is at/after its line count has its pair retired into .trash/;
// otherwise the index records the derived pending count. It finishes with one
// unthrottled GC sweep of .trash/ (safe: this runs before the worker pool exists,
// so startup has zero concurrency). The .jsonl-suffix filter skips the .trash
// directory entry, so retained files are never rescanned as routes.
func (s *Store) RecoverOnStartup() error {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("queue: readdir: %w", err)
	}
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".jsonl") {
			continue
		}
		base := strings.TrimSuffix(name, ".jsonl")
		rk, ok := parseRouteFile(base)
		if !ok {
			continue
		}
		lines, cursor, rerr := s.readLines(rk)
		if rerr != nil {
			// An unreadable route must not come back from a restart INVISIBLE.
			// Skipping the index entry outright is how a route holding real
			// messages reported Pending 0 to /status forever after a restart;
			// refreshIndex now counts what it cannot parse and says so.
			s.refreshIndex(rk)
			continue
		}
		if cursor >= len(lines) {
			_ = s.retirePair(rk)
			continue
		}
		s.refreshIndex(rk)
	}
	s.loadSourcesFromDisk()
	now := time.Now()
	s.lastTrashGC.Store(now.UnixNano())
	s.sweepTrash(now)
	return nil
}

// --- cursor + file helpers ---

func (s *Store) readCursor(rk RouteKey) int {
	data, err := os.ReadFile(s.curPath(rk))
	if err != nil {
		return 0
	}
	n, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil || n < 0 {
		return 0
	}
	return n
}

func (s *Store) writeCursor(rk RouteKey, n int) error {
	tmp := s.curPath(rk) + ".tmp"
	if err := os.WriteFile(tmp, []byte(strconv.Itoa(n)), 0600); err != nil {
		return fmt.Errorf("queue: write cursor: %w", err)
	}
	if err := os.Rename(tmp, s.curPath(rk)); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("queue: rename cursor: %w", err)
	}
	if err := s.syncDir(); err != nil {
		return err
	}
	return nil
}

func (s *Store) deletePair(rk RouteKey) error {
	_ = os.Remove(s.curPath(rk))
	if err := os.Remove(s.jsonlPath(rk)); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("queue: remove jsonl: %w", err)
	}
	s.clearRouteSources(rk.File())
	return nil
}

// --- retention window (.trash/) ---

// trashDir is the retention subdirectory under the queue dir.
func (s *Store) trashDir() string { return filepath.Join(s.dir, trashDirName) }

// Retained-file path builders. A retired pair shares one stamp; evict snapshots
// insert ".evicted". The stamp is a UnixNano, parsed back positionally from the
// end by trashStamp (the base is config-supplied and may contain dots).
func (s *Store) trashJSONL(base string, stamp int64) string {
	return filepath.Join(s.trashDir(), fmt.Sprintf("%s.%d.jsonl", base, stamp))
}
func (s *Store) trashCur(base string, stamp int64) string {
	return filepath.Join(s.trashDir(), fmt.Sprintf("%s.%d.cur", base, stamp))
}
func (s *Store) trashEvicted(base string, stamp int64) string {
	return filepath.Join(s.trashDir(), fmt.Sprintf("%s.%d.evicted.jsonl", base, stamp))
}
func (s *Store) trashCorrupt(base string, stamp int64) string {
	return filepath.Join(s.trashDir(), fmt.Sprintf("%s.%d.corrupt.jsonl", base, stamp))
}
func (s *Store) trashOversize(base string, stamp int64) string {
	return filepath.Join(s.trashDir(), fmt.Sprintf("%s.%d.oversize.jsonl", base, stamp))
}

// RetentionDir is where records removed from the live queue are retained, or ""
// when retention is disabled (item G) and removals hard-delete. Exported so a
// caller that moves a record aside can tell the operator WHERE it went — or
// honestly that it went nowhere.
func (s *Store) RetentionDir() string {
	if s.retentionDisabled {
		return ""
	}
	return s.trashDir()
}

func pathExists(p string) bool {
	_, err := os.Lstat(p)
	return err == nil
}

// firstFreeStamp returns the first stamp >= start for which taken(stamp) is
// false. Retirement/snapshot use it to resolve the rare clock-step collision by
// bumping stamp++ (per-route ops are serialized on one worker goroutine, so the
// walk is short and bounded).
func firstFreeStamp(start int64, taken func(int64) bool) int64 {
	stamp := start
	for taken(stamp) {
		stamp++
	}
	return stamp
}

// retirePair moves a route's queue pair into .trash/ instead of hard-deleting it,
// so any drain (right topic, wrong topic, rogue skill, orphaned consume) stays
// recoverable for TrashTTL. Same directory subtree ⇒ same filesystem ⇒ rename(2)
// is atomic (EXDEV impossible).
//
// A zero-byte .jsonl (the all-corrupt rewrite, or an evict that dropped every
// line — already snapshotted) carries nothing recoverable, so it is plain-removed
// like deletePair rather than trashed.
//
// Ordering is load-bearing: the .cur is renamed FIRST. The only non-loss-free
// intermediate is "live .cur, no .jsonl" — a later Append would recreate a fresh
// .jsonl whose lines sit behind the stale cursor and go invisible — so the cursor
// must leave before the history (deletePair removed .cur before .jsonl for the
// same reason). ENOENT is tolerated on BOTH renames: a never-partially-consumed
// route has no .cur, and an empty-queue drain (no .jsonl at all) must stay a
// no-op. Only a NON-ENOENT rename failure is an error, and it returns before
// touching .jsonl — so Consume fails exactly like today's deletePair-error path
// (batch not returned, live queue intact, fail-toward-replay).
//
// The post-rename dir fsyncs (step 3) are durability polish only, and by the time
// they run BOTH renames already succeeded — the pair is in .trash/ and the live
// queue is gone. Returning their error would make Consume report failure with the
// live queue already empty, violating the live-queue-intact-on-error contract, so
// they LOG-and-continue (item F). Only the PRE-rename errors keep the strict
// fail-toward-replay semantics above.
//
// When retention is disabled (the .trash/ dir couldn't be created — item G), the
// whole path degrades to a hard delete (deletePair), same fail-toward-replay
// error semantics as today's delete-on-empty.
func (s *Store) retirePair(rk RouteKey) error {
	if s.retentionDisabled {
		return s.deletePair(rk) // retention off: hard-delete, no .trash/ to retire into.
	}
	if fi, err := os.Stat(s.jsonlPath(rk)); err == nil && fi.Size() == 0 {
		return s.deletePair(rk)
	}
	base := rk.File()
	stamp := firstFreeStamp(time.Now().UnixNano(), func(st int64) bool {
		return pathExists(s.trashJSONL(base, st)) || pathExists(s.trashCur(base, st))
	})
	// (1) .cur first (ENOENT tolerated).
	if err := os.Rename(s.curPath(rk), s.trashCur(base, stamp)); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("queue: retire cur: %w", err)
	}
	// (2) then .jsonl (ENOENT tolerated).
	if err := os.Rename(s.jsonlPath(rk), s.trashJSONL(base, stamp)); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("queue: retire jsonl: %w", err)
	}
	s.clearRouteSources(base)
	// (3) durability polish: fsync the queue dir (entries removed) and .trash/
	// (entries added). Correctness holds without these (either rename state is
	// loss-free); they harden against power loss. Both renames already succeeded,
	// so a failure here must NOT be returned — the live queue is already gone and
	// returning would make Consume claim failure with an empty live queue,
	// breaking the fail-toward-replay contract. Log and continue (item F).
	if err := s.syncDir(); err != nil {
		log.Printf("queue: retire %s: post-rename dir fsync failed (durability polish, ignored): %v", base, err)
	}
	if err := fsyncDir(s.trashDir()); err != nil {
		log.Printf("queue: retire %s: post-rename .trash fsync failed (durability polish, ignored): %v", base, err)
	}
	s.gcTrash(time.Now())
	return nil
}

// snapshotDropped atomically writes the lines EvictOverCap is about to drop to
// .trash/<base>.<stamp>.evicted.jsonl (tmp → fsync → rename inside .trash/, the
// same crash-safe pattern as rewrite) BEFORE the live rewrite discards them.
// Corrupt placeholder lines carry no recoverable content and are skipped; an
// empty (or all-corrupt) dropped set is a no-op.
func (s *Store) snapshotDropped(rk RouteKey, dropped []storedInbound) error {
	if s.retentionDisabled {
		return nil // retention off (item G): no .trash/ to snapshot into; EvictOverCap drops the lines.
	}
	real := make([]storedInbound, 0, len(dropped))
	for _, in := range dropped {
		if in.Channel == corruptSentinel {
			continue
		}
		real = append(real, in)
	}
	if len(real) == 0 {
		return nil
	}
	base := rk.File()
	stamp := firstFreeStamp(time.Now().UnixNano(), func(st int64) bool {
		return pathExists(s.trashEvicted(base, st))
	})
	payload := make([][]byte, 0, len(real))
	for _, in := range real {
		data, merr := json.Marshal(in)
		if merr != nil {
			return fmt.Errorf("queue: marshal evict snapshot: %w", merr)
		}
		payload = append(payload, data)
	}
	if err := s.writeTrashLines(s.trashEvicted(base, stamp), payload); err != nil {
		return err
	}
	s.gcTrash(time.Now())
	return nil
}

// quarantineCorrupt copies the RAW bytes of unparseable lines into
// .trash/<base>.<stamp>.corrupt.jsonl and logs the loss, BEFORE the rewrite that
// strips them from the live file. Every other destructive path in this package
// already retains (retirePair) or snapshots (snapshotDropped) what it removes;
// the corrupt-line discard was the one that was both total and invisible. A
// corrupt line is usually a torn write that swallowed a real message, so the
// bytes are exactly what a human needs to recover it by hand. Snapshot failure
// returns BEFORE the rewrite, so the live queue is untouched (fail-toward-keeping).
func (s *Store) quarantineCorrupt(rk RouteKey, raws []string) error {
	if len(raws) == 0 {
		return nil
	}
	base := rk.File()
	if s.retentionDisabled {
		// Retention off (item G) means no .trash/ to retain into — but "never
		// silent" is not part of the degradation: still log the destruction.
		log.Printf("queue: %s: pending rewrite is DESTROYING %d unparseable line(s) if it commits; .trash retention is disabled, so no recovery copy can be kept", base, len(raws))
		return nil
	}
	stamp := firstFreeStamp(time.Now().UnixNano(), func(st int64) bool {
		return pathExists(s.trashCorrupt(base, st))
	})
	payload := make([][]byte, 0, len(raws))
	for _, r := range raws {
		payload = append(payload, []byte(r))
	}
	final := s.trashCorrupt(base, stamp)
	if err := s.writeTrashLines(final, payload); err != nil {
		return err
	}
	log.Printf("queue: %s: quarantined %d unparseable line(s) at %s for TrashTTL; the pending live rewrite will omit them — a torn/partial write may have swallowed a real message", base, len(raws), final)
	s.gcTrash(time.Now())
	return nil
}

// writeTrashLines atomically writes payload (one entry per line) to a file in
// .trash/ using the crash-safe tmp -> fsync -> rename -> dir-fsync pattern shared
// by snapshotDropped and quarantineCorrupt.
func (s *Store) writeTrashLines(final string, payload [][]byte) error {
	tmp := final + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return fmt.Errorf("queue: open trash snapshot: %w", err)
	}
	w := bufio.NewWriter(f)
	for _, line := range payload {
		_, _ = w.Write(append(line, '\n'))
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("queue: flush trash snapshot: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("queue: fsync trash snapshot: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("queue: close trash snapshot: %w", err)
	}
	if err := os.Rename(tmp, final); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("queue: rename trash snapshot: %w", err)
	}
	return fsyncDir(s.trashDir())
}

// fsyncDir fsyncs a directory so newly-created or renamed entries in it are
// durable across a crash. Mirrors syncDir (which fsyncs the queue dir).
func fsyncDir(path string) error {
	// Windows disallows fsync on a directory handle; skip it there (see syncDir).
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("queue: open dir for fsync: %w", err)
	}
	if err := d.Sync(); err != nil {
		_ = d.Close()
		return fmt.Errorf("queue: fsync dir: %w", err)
	}
	if err := d.Close(); err != nil {
		return fmt.Errorf("queue: close dir: %w", err)
	}
	return nil
}

// trashStamp extracts the UnixNano stamp encoded in a .trash/ filename, or
// (0, false) when it doesn't parse — the caller then falls back to ModTime, so
// foreign junk (including a crashed .tmp) still ages out of the window.
func trashStamp(name string) (int64, bool) {
	s := name
	switch {
	case strings.HasSuffix(s, ".evicted.jsonl"):
		s = strings.TrimSuffix(s, ".evicted.jsonl")
	case strings.HasSuffix(s, ".corrupt.jsonl"):
		s = strings.TrimSuffix(s, ".corrupt.jsonl")
	case strings.HasSuffix(s, ".oversize.jsonl"):
		s = strings.TrimSuffix(s, ".oversize.jsonl")
	case strings.HasSuffix(s, ".jsonl"):
		s = strings.TrimSuffix(s, ".jsonl")
	case strings.HasSuffix(s, ".cur"):
		s = strings.TrimSuffix(s, ".cur")
	default:
		return 0, false
	}
	dot := strings.LastIndexByte(s, '.')
	if dot < 0 {
		return 0, false
	}
	n, err := strconv.ParseInt(s[dot+1:], 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

// gcTrash runs the .trash/ sweep, throttled to once per trashGCInterval via a
// lock-free CAS on lastTrashGC. Piggybacked on retirePair/snapshotDropped — the
// only points where trash grows — so no goroutine/ticker exists. A fresh store
// (lastTrashGC == 0) runs immediately.
func (s *Store) gcTrash(now time.Time) {
	if s.retentionDisabled {
		return // retention off (item G): nothing ever lands in .trash/, nothing to GC.
	}
	last := s.lastTrashGC.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < trashGCInterval {
		return
	}
	if !s.lastTrashGC.CompareAndSwap(last, now.UnixNano()) {
		return // another goroutine just claimed the sweep — let it run
	}
	s.sweepTrash(now)
}

// sweepTrash is the unthrottled GC body against the production caps.
func (s *Store) sweepTrash(now time.Time) {
	s.sweepTrashCaps(now, TrashTTL, TrashMaxBytes, TrashMaxFiles)
}

// sweepTrashCaps TTL-expires then cap-enforces .trash/, evicting oldest-first.
// It ONLY ever ReadDirs and Removes inside .trash/ — live queue files are never
// candidates. Retained files are written exactly once (atomic rename-in) and
// never modified, so concurrent sweeps from two route workers are safe: an
// already-removed file yields a tolerated ENOENT. A fresh retire can't be
// TTL-selected (fresh stamp) and cap-eviction is oldest-first, so the newest
// snapshots (the likeliest recovery targets) survive. The caps are parameterized
// so tests can exercise eviction without materializing 256 MiB; production always
// passes the consts via sweepTrash.
func (s *Store) sweepTrashCaps(now time.Time, ttl time.Duration, maxBytes int64, maxFiles int) {
	entries, err := os.ReadDir(s.trashDir())
	if err != nil {
		return // trash dir missing/unreadable — nothing to GC
	}
	type tf struct {
		name   string
		ageRef int64 // UnixNano age reference (filename stamp, else ModTime)
		size   int64
	}
	files := make([]tf, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		info, ierr := e.Info()
		if ierr != nil {
			continue
		}
		ageRef, ok := trashStamp(e.Name())
		if !ok {
			ageRef = info.ModTime().UnixNano()
		}
		files = append(files, tf{name: e.Name(), ageRef: ageRef, size: info.Size()})
	}
	// 1) TTL expiry.
	cutoff := now.Add(-ttl).UnixNano()
	kept := files[:0]
	for _, f := range files {
		if f.ageRef < cutoff {
			_ = os.Remove(filepath.Join(s.trashDir(), f.name))
			continue
		}
		kept = append(kept, f)
	}
	files = kept
	// 2) Cap enforcement — oldest-first (ascending age reference).
	var total int64
	for _, f := range files {
		total += f.size
	}
	if len(files) <= maxFiles && total <= maxBytes {
		return
	}
	sort.Slice(files, func(i, j int) bool { return files[i].ageRef < files[j].ageRef })
	evicted := 0
	i := 0
	for i < len(files) && (len(files)-i > maxFiles || total > maxBytes) {
		f := files[i]
		if err := os.Remove(filepath.Join(s.trashDir(), f.name)); err == nil || os.IsNotExist(err) {
			total -= f.size
			evicted++
		}
		i++
	}
	if evicted > 0 {
		// Deliberately logged: cap eviction shortens the promised retention window
		// for the oldest retained pairs (they were still within TTL), so it must be
		// visible in broker.log. (The retire/NewStore degradation logs in items F/G
		// are the other deliberate broker.log lines in this package.)
		log.Printf("queue: trash GC evicted %d sub-TTL retained file(s) to stay within caps (limits: %d files / %d bytes)", evicted, maxFiles, maxBytes)
	}
}

// rewrite atomically replaces the jsonl with the given lines (the cap valve
// EvictOverCap, ResolveVoiceText, and the drain primitive RemoveIDs).
func (s *Store) rewrite(rk RouteKey, lines []storedInbound) error {
	if s.rewriteTestHook != nil {
		if err := s.rewriteTestHook(); err != nil {
			return err
		}
	}
	tmp := s.jsonlPath(rk) + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return fmt.Errorf("queue: open rewrite: %w", err)
	}
	w := bufio.NewWriter(f)
	for _, in := range lines {
		if in.Channel == corruptSentinel {
			continue
		}
		data, merr := json.Marshal(in)
		if merr != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return fmt.Errorf("queue: marshal rewrite: %w", merr)
		}
		_, _ = w.Write(append(data, '\n'))
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("queue: flush rewrite: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("queue: fsync rewrite: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("queue: close rewrite: %w", err)
	}
	if err := os.Rename(tmp, s.jsonlPath(rk)); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("queue: rename rewrite: %w", err)
	}
	s.setRouteSources(rk.File(), lines)
	if err := s.syncDir(); err != nil {
		return err
	}
	return nil
}

// refreshIndex recomputes the cheap status counters for one route (Pending +
// MIN/MAX pending ages) from its files. Every mutation path funnels through here
// (Consume, EvictOverCap, ResolveVoiceText, RemoveIDs, RecoverOnStartup), and so
// does Append when countAppended can't vouch for its count. A full MIN/MAX
// recompute here keeps NewestUnix correct everywhere with no extra rescan.
func (s *Store) refreshIndex(rk RouteKey) {
	file, _ := os.Stat(s.jsonlPath(rk))
	n, oldest, newest, cursor := s.pendingStats(rk)
	// A file that changed around the read may not be the one counted: forget it, so
	// the next append reads again.
	if now, _ := os.Stat(s.jsonlPath(rk)); !sameFileState(file, now) {
		file = nil
	}
	key := rk.File()
	s.mu.Lock()
	defer s.mu.Unlock()
	if n == 0 {
		delete(s.idx, key)
		return
	}
	s.idx[key] = indexEntry{
		Status: Status{Pending: n, OldestUnix: oldest.Unix(), NewestUnix: newest.Unix()},
		file:   file,
		cursor: cursor,
	}
}

// countAppended adds the line Append just wrote to the route's index entry, which
// spares a read of the whole file. before and after are the file around that write
// of size bytes. It reports false, leaving the entry alone, unless the entry was
// counted from exactly before, the write is all that happened since, and the
// cursor has not moved. A route with nothing pending has no entry, so the new line
// is never counted while the cursor is past it.
func (s *Store) countAppended(rk RouteKey, before, after os.FileInfo, size int, at time.Time) bool {
	key := rk.File()
	s.mu.Lock()
	entry := s.idx[key]
	s.mu.Unlock()
	if !sameFileState(entry.file, before) || after.Size() != before.Size()+int64(size) {
		return false
	}
	current, _ := os.Stat(s.jsonlPath(rk))
	if !sameFileState(current, after) || s.readCursor(rk) != entry.cursor {
		return false
	}
	entry.file = after
	entry.Pending++
	if !at.IsZero() { // ignored, as in pendingStats
		if entry.OldestUnix == (time.Time{}).Unix() || at.Unix() < entry.OldestUnix {
			entry.OldestUnix = at.Unix()
		}
		entry.NewestUnix = max(entry.NewestUnix, at.Unix())
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.idx[key] = entry
	return true
}

// sameFileState reports whether a and b are one file with nothing written to it in
// between. A nil (a failed stat) matches nothing.
func sameFileState(a, b os.FileInfo) bool {
	return os.SameFile(a, b) && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}

// parseRouteFile reverses RouteKey.File(): "<channel>__<chat>__<topic|none>".
func parseRouteFile(base string) (RouteKey, bool) {
	parts := strings.Split(base, "__")
	if len(parts) != 3 {
		return RouteKey{}, false
	}
	chat, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return RouteKey{}, false
	}
	rk := RouteKey{Channel: parts[0], ChatID: chat}
	if parts[2] != "none" {
		tid, terr := strconv.ParseInt(parts[2], 10, 64)
		if terr != nil {
			return RouteKey{}, false
		}
		rk.TopicID = &tid
	}
	return rk, true
}
