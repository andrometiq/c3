package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
)

const (
	quotaWatchMaxReadBytes   = 256 * 1024
	quotaWatchMaxCarryBytes  = 16 * 1024
	quotaWatchHeaderScanSize = 4 * 1024
	quotaWatchMaxHeaderFiles = 25
)

var (
	quotaWatchPollInterval     = 1500 * time.Millisecond
	quotaWatchRediscoverPeriod = 5 * time.Second
	quotaAlertCooldown         = 10 * time.Minute
	quotaAlertInboundFloor     = 15 * time.Second
)

// quotaAlertTracker deduplicates quota alerts across burst retries while
// permitting an immediate reminder if the user sends a fresh inbound message
// after an earlier alert and hits quota again.
type quotaAlertTracker struct {
	mu                    sync.Mutex
	lastAlert             time.Time
	userInboundSinceAlert bool
}

func (q *quotaAlertTracker) shouldAlert(now time.Time) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.lastAlert.IsZero() {
		return true
	}
	elapsed := now.Sub(q.lastAlert)
	if elapsed >= quotaAlertCooldown {
		return true
	}
	if q.userInboundSinceAlert && elapsed >= quotaAlertInboundFloor {
		return true
	}
	return false
}

func (q *quotaAlertTracker) recordSent(now time.Time) {
	q.mu.Lock()
	q.lastAlert = now
	q.userInboundSinceAlert = false
	q.mu.Unlock()
}

func (q *quotaAlertTracker) noteUserInbound() {
	q.mu.Lock()
	if !q.lastAlert.IsZero() {
		q.userInboundSinceAlert = true
	}
	q.mu.Unlock()
}

func (a *adapter) noteUserInboundForQuotaAlert() {
	a.quotaAlerts.noteUserInbound()
}

// sessionAlertConn atomically fetches the ready broker connection only when it
// negotiated "session_alert:1", preventing mixed-version TOCTOU across reconnects.
func (a *adapter) sessionAlertConn() (*ipc.Conn, bool) {
	a.ConnMu.Lock()
	defer a.ConnMu.Unlock()
	if a.Conn == nil || a.Conn == a.HelloPending || !slices.Contains(a.HelloAck.AcceptedCapabilities, "session_alert:1") {
		return nil, false
	}
	return a.Conn, true
}

type quotaAlert struct {
	Message  string
	HasReset bool
}

var (
	reGlogAny         = regexp.MustCompile(`^[IWEF]\d{4} \d{2}:\d{2}:\d{2}`)
	reGlogErrorOrWarn = regexp.MustCompile(`^[EW]\d{4} \d{2}:\d{2}:\d{2}`)
	reGlogInfo        = regexp.MustCompile(`^I\d{4} \d{2}:\d{2}:\d{2}`)
	reHTTP429         = regexp.MustCompile(`(?i)(?:\bhttp(?:/[0-9.]+)?[\s:=]+429\b|\b(?:status_?code|code|status)(?:\\?")?\s*[:=]\s*429\b|\bcode\s+429\b|\b429\s+too\s+many\s+requests\b)`)
	reQuotaPhrase     = regexp.MustCompile(`(?i)(?:\bquota\b.{0,40}\b(?:reached|exceeded|exhausted|limit|depleted|ran out|hit)\b|\b(?:exceeded|exhausted|out of|hit|reached)\b.{0,40}\bquota\b)`)
	reRateLimitPhrase = regexp.MustCompile(`(?i)\b(?:rate[\s_-]?limit(?:ed)?|usage[\s_-]?limit|too many requests)\b`)
	reCapacityPhrase  = regexp.MustCompile(`(?i)\bcapacity\b.{0,30}\b(?:exhausted|reached|exceeded|limit)\b`)
	reResetIn         = regexp.MustCompile(`(?i)\b(?:resets?\s+in|retry\s+(?:after|in)|try\s+again\s+in|available\s+in)\s+([0-9]+(?:\.[0-9]+)?\s*(?:milliseconds?|msecs?|ms|days?|d|hours?|hrs?|h|minutes?|mins?|m|seconds?|secs?|s)(?:\s*[0-9]+(?:\.[0-9]+)?\s*(?:milliseconds?|msecs?|ms|hours?|hrs?|h|minutes?|mins?|m|seconds?|secs?|s))*)\b`)
	reResetAt         = regexp.MustCompile(`(?i)\bresets?\s+at\s+([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}(?::[0-9]{2}(?:\.[0-9]+)?)?(?:Z|[+-][0-9]{2}:?[0-9]{2})|[0-9]{1,2}:[0-9]{2}(?::[0-9]{2})?(?:\s*(?i:AM|PM)\b)?(?:\s*(?-i:[A-Z]{2,5})\b)?)`)
)

var ignoredQuotaLogTerms = []string{
	"handleuserinput",
	"writetrajectoryacls",
	"recordtrajectoryanalytics",
	"fetchavailablemodels",
	"retrieveuserquotasummary",
	"play.googleapis.com",
	"telemetry.go",
	"quota_manager.go",
}

func lineContainsIgnoredTerm(low string) bool {
	for _, ignore := range ignoredQuotaLogTerms {
		if strings.Contains(low, ignore) {
			return true
		}
	}
	return false
}

func isIgnoredGlogHeader(line, low string) bool {
	if lineContainsIgnoredTerm(low) {
		return true
	}
	if reGlogInfo.MatchString(line) && !strings.Contains(low, "agent executor error") {
		return true
	}
	return false
}

// classifyAgyQuotaError detects user-blocking Antigravity model quota / rate
// limit errors from a CLI log line without relying on a single prose template.
// Protocol-level signals (ResourceExhausted / HTTP 429) match regardless of
// human-facing wording changes, while non-blocking info/prompt/telemetry lines
// are excluded to prevent false alerts.
func classifyAgyQuotaError(line string) (quotaAlert, bool) {
	return classifyAgyQuotaErrorWithContext(line, false)
}

func classifyAgyQuotaErrorWithContext(line string, inheritedErrCtx bool) (quotaAlert, bool) {
	line = strings.TrimSpace(strings.TrimRight(line, "\r"))
	if line == "" {
		return quotaAlert{}, false
	}
	low := strings.ToLower(line)
	if lineContainsIgnoredTerm(low) {
		return quotaAlert{}, false
	}
	if !inheritedErrCtx && !hasErrorLogContext(line, low) {
		return quotaAlert{}, false
	}

	matched := strings.Contains(low, "resourceexhausted") ||
		strings.Contains(low, "resource_exhausted") ||
		reHTTP429.MatchString(line)

	if !matched && hasGenerationContext(low) {
		matched = reQuotaPhrase.MatchString(line) ||
			reRateLimitPhrase.MatchString(line) ||
			reCapacityPhrase.MatchString(line)
	}
	if !matched {
		return quotaAlert{}, false
	}

	if m := reResetIn.FindStringSubmatch(line); len(m) >= 2 {
		dur := strings.TrimSpace(m[1])
		if dur != "" {
			return quotaAlert{
				Message:  fmt.Sprintf("⚠️ Antigravity quota/rate limit reached — resets in %s.", dur),
				HasReset: true,
			}, true
		}
	}
	if m := reResetAt.FindStringSubmatch(line); len(m) >= 2 {
		when := strings.TrimSpace(m[1])
		if when != "" {
			return quotaAlert{
				Message:  fmt.Sprintf("⚠️ Antigravity quota/rate limit reached — resets at %s.", when),
				HasReset: true,
			}, true
		}
	}
	return quotaAlert{
		Message: "⚠️ Antigravity quota/rate limit reached — session paused until limits reset.",
	}, true
}

func hasErrorLogContext(line, low string) bool {
	if reGlogInfo.MatchString(line) {
		return strings.Contains(low, "agent executor error")
	}
	if reGlogErrorOrWarn.MatchString(line) {
		return true
	}
	for _, marker := range []string{
		`"level":"error"`,
		`"level": "error"`,
		"level=error",
		"[error]",
		"error:",
		"agent executor error",
		"execution error:",
		"transport error",
		"failed to generate",
	} {
		if strings.Contains(low, marker) {
			return true
		}
	}
	return false
}

// hasGenerationContext requires genuine model/executor/subscription context so
// wording-only fallbacks do not fire on unrelated subsystem or third-party API
// rate-limit messages.
func hasGenerationContext(low string) bool {
	for _, ctxWord := range []string{
		"errorreport",
		"executor",
		"generating",
		"transport",
		"streamgeneratecontent",
		"generatecontent",
		"model",
		"subscription",
		"upgrade",
		"antigravity",
	} {
		if strings.Contains(low, ctxWord) {
			return true
		}
	}
	return false
}

func selectPreferredQuotaAlert(alerts []quotaAlert) quotaAlert {
	for i := len(alerts) - 1; i >= 0; i-- {
		if alerts[i].HasReset {
			return alerts[i]
		}
	}
	return alerts[len(alerts)-1]
}

// quotaLogTailer incrementally tails a single log file from EOF so historical
// entries from before adapter startup or self-exec are never replayed.
type quotaLogTailer struct {
	path            string
	fileInfo        os.FileInfo
	offset          int64
	carry           string
	discardingLine  bool
	inIgnoredRecord bool
	inErrorRecord   bool
	ready           bool
}

func (t *quotaLogTailer) attach(path string) bool {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return false
	}
	t.path = path
	t.fileInfo = info
	t.offset = info.Size()
	t.carry = ""
	t.discardingLine = false
	t.inIgnoredRecord = false
	t.inErrorRecord = false
	t.ready = true
	return true
}

func (t *quotaLogTailer) reset() {
	t.path = ""
	t.fileInfo = nil
	t.offset = 0
	t.carry = ""
	t.discardingLine = false
	t.inIgnoredRecord = false
	t.inErrorRecord = false
	t.ready = false
}

func (t *quotaLogTailer) poll() ([]quotaAlert, bool) {
	if !t.ready || t.path == "" {
		return nil, false
	}
	info, err := os.Stat(t.path)
	if err != nil || !info.Mode().IsRegular() {
		t.reset()
		return nil, false
	}
	// Detect same-path replacement (new inode) as well as truncation.
	if t.fileInfo != nil && !os.SameFile(t.fileInfo, info) {
		t.fileInfo = info
		t.offset = 0
		t.carry = ""
		t.discardingLine = false
		t.inIgnoredRecord = false
		t.inErrorRecord = false
	}
	size := info.Size()
	if size < t.offset {
		t.offset = 0
		t.carry = ""
		t.discardingLine = false
		t.inIgnoredRecord = false
		t.inErrorRecord = false
	}
	if size == t.offset {
		return nil, true
	}
	if size-t.offset > quotaWatchMaxReadBytes {
		t.offset = size - quotaWatchMaxReadBytes
		t.carry = ""
		t.discardingLine = true
		t.inIgnoredRecord = false
		t.inErrorRecord = false
	}
	f, err := os.Open(t.path)
	if err != nil {
		return nil, true
	}
	defer f.Close()
	if _, err := f.Seek(t.offset, io.SeekStart); err != nil {
		return nil, true
	}
	buf, err := io.ReadAll(io.LimitReader(f, quotaWatchMaxReadBytes))
	if err != nil || len(buf) == 0 {
		return nil, true
	}
	t.offset += int64(len(buf))

	chunk := t.carry + string(buf)
	t.carry = ""

	var alerts []quotaAlert
	for {
		if t.discardingLine {
			nl := strings.IndexByte(chunk, '\n')
			if nl < 0 {
				// Still inside an oversized/skipped line; keep discarding until '\n'.
				return alerts, true
			}
			chunk = chunk[nl+1:]
			t.discardingLine = false
		}
		nl := strings.IndexByte(chunk, '\n')
		if nl < 0 {
			if len(chunk) > quotaWatchMaxCarryBytes {
				// Do not truncate the head (which holds glog/ignore prefixes);
				// preserve ignored-record tracking from the head, then discard
				// the remainder of this oversized line cleanly.
				head := strings.TrimSpace(strings.TrimRight(chunk[:quotaWatchMaxCarryBytes], "\r"))
				if reGlogAny.MatchString(head) {
					headLow := strings.ToLower(head)
					t.inIgnoredRecord = isIgnoredGlogHeader(head, headLow)
					t.inErrorRecord = !t.inIgnoredRecord && hasErrorLogContext(head, headLow)
				}
				t.carry = ""
				t.discardingLine = true
			} else {
				t.carry = chunk
			}
			break
		}
		line := chunk[:nl]
		chunk = chunk[nl+1:]
		trimmed := strings.TrimSpace(strings.TrimRight(line, "\r"))
		if trimmed == "" {
			continue
		}
		low := strings.ToLower(trimmed)
		inheritedErrCtx := false
		if reGlogAny.MatchString(trimmed) {
			t.inIgnoredRecord = isIgnoredGlogHeader(trimmed, low)
			t.inErrorRecord = !t.inIgnoredRecord && hasErrorLogContext(trimmed, low)
			if t.inIgnoredRecord {
				continue
			}
		} else if t.inIgnoredRecord {
			// Skip multi-line continuations belonging to an ignored/info glog record.
			continue
		} else {
			inheritedErrCtx = t.inErrorRecord
		}
		if alert, ok := classifyAgyQuotaErrorWithContext(trimmed, inheritedErrCtx); ok {
			alerts = append(alerts, alert)
		}
	}
	return alerts, true
}

func defaultAgyLogDir() string {
	for _, envKey := range []string{"ANTIGRAVITY_APP_DATA_DIR", "ANTIGRAVITY_CLI_DATA_DIR"} {
		if dir := strings.TrimSpace(os.Getenv(envKey)); dir != "" {
			return filepath.Join(dir, "log")
		}
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}
	return filepath.Join(home, ".gemini", "antigravity-cli", "log")
}

func isAgyCLILogPath(path string) bool {
	base := filepath.Base(path)
	if !strings.HasPrefix(base, "cli-") || !strings.HasSuffix(base, ".log") {
		return false
	}
	return filepath.Base(filepath.Dir(path)) == "log"
}

func discoverAgyLogFileFromProc(root string, ownerPID int) string {
	if !isAgyProcess(root, ownerPID) {
		return ""
	}
	fdDir := filepath.Join(root, strconv.Itoa(ownerPID), "fd")
	checkFD := func(name string) string {
		target, err := os.Readlink(filepath.Join(fdDir, name))
		if err != nil || !filepath.IsAbs(target) || strings.HasSuffix(target, " (deleted)") {
			return ""
		}
		if !isAgyCLILogPath(target) {
			return ""
		}
		fi, err := os.Stat(target)
		if err != nil || !fi.Mode().IsRegular() {
			return ""
		}
		return target
	}
	// Antigravity CLI redirects stdout/stderr (fd 1 and 2) to its cli-*.log file.
	for _, fd := range []string{"1", "2"} {
		if p := checkFD(fd); p != "" {
			return p
		}
	}
	entries, err := os.ReadDir(fdDir)
	if err != nil {
		return ""
	}
	for _, e := range entries {
		name := e.Name()
		if name == "1" || name == "2" {
			continue
		}
		if p := checkFD(name); p != "" {
			return p
		}
	}
	return ""
}

func headerContainsPID(header string, pid int) bool {
	needle := "Starting language server process with pid " + strconv.Itoa(pid)
	idx := strings.Index(header, needle)
	if idx < 0 {
		return false
	}
	after := idx + len(needle)
	if after < len(header) && header[after] >= '0' && header[after] <= '9' {
		return false
	}
	return true
}

// discoverAgyLogFileByHeader locates the cli-*.log file owned by ownerPID by
// inspecting the first 4 KiB of the newest cli-*.log files in logDir.
func discoverAgyLogFileByHeader(ownerPID int, logDir string) string {
	if ownerPID <= 1 || logDir == "" {
		return ""
	}
	entries, err := os.ReadDir(logDir)
	if err != nil {
		return ""
	}
	type candidate struct {
		path    string
		modTime time.Time
	}
	var cands []candidate
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasPrefix(name, "cli-") || !strings.HasSuffix(name, ".log") {
			continue
		}
		info, err := e.Info()
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		cands = append(cands, candidate{
			path:    filepath.Join(logDir, name),
			modTime: info.ModTime(),
		})
	}
	sort.Slice(cands, func(i, j int) bool {
		return cands[i].modTime.After(cands[j].modTime)
	})
	if len(cands) > quotaWatchMaxHeaderFiles {
		cands = cands[:quotaWatchMaxHeaderFiles]
	}
	buf := make([]byte, quotaWatchHeaderScanSize)
	for _, c := range cands {
		f, err := os.Open(c.path)
		if err != nil {
			continue
		}
		n, readErr := io.ReadFull(f, buf)
		_ = f.Close()
		if n > 0 && (readErr == nil || errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF)) {
			if headerContainsPID(string(buf[:n]), ownerPID) {
				return c.path
			}
		}
	}
	return ""
}

func (a *adapter) emitQuotaAlert(now time.Time, alert quotaAlert) bool {
	if alert.Message == "" {
		return false
	}
	conn, ok := a.sessionAlertConn()
	if !ok {
		return false
	}
	if !a.quotaAlerts.shouldAlert(now) {
		return false
	}
	if err := writeDeliveryFrame(conn, ipc.SessionAlertMsg{
		Op:      ipc.OpSessionAlert,
		Kind:    "quota_reached",
		Message: alert.Message,
	}); err != nil {
		log.Printf("agy: quota alert write failed: %v", err)
		return false
	}
	a.quotaAlerts.recordSent(now)
	log.Printf("agy: relayed quota alert to broker: %s", alert.Message)
	return true
}

// quotaWatchLoop monitors the parent Antigravity CLI process's own cli-*.log
// file from EOF and relays model quota/rate-limit errors to the broker via
// OpSessionAlert so the user is notified on Telegram/web even when 0% quota
// remains for model tool calls.
func (a *adapter) quotaWatchLoop(ctx context.Context) {
	if startupParentPID <= 1 {
		return
	}
	if headless, _ := headlessAgyRun(); headless {
		return
	}
	var tailer quotaLogTailer
	var lastDiscover time.Time

	tryDiscover := func(now time.Time) {
		if !lastDiscover.IsZero() && now.Sub(lastDiscover) < quotaWatchRediscoverPeriod {
			return
		}
		lastDiscover = now
		if p := discoverAgyLogFile(startupParentPID); p != "" && tailer.attach(p) {
			log.Printf("agy: quota watcher attached to %s", filepath.Base(p))
		}
	}

	tryDiscover(time.Now())
	t := time.NewTicker(quotaWatchPollInterval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			if currentParentPID() != startupParentPID {
				return
			}
			if !tailer.ready {
				tryDiscover(now)
				continue
			}
			alerts, ok := tailer.poll()
			if !ok {
				tryDiscover(now)
				continue
			}
			if len(alerts) > 0 {
				a.emitQuotaAlert(now, selectPreferredQuotaAlert(alerts))
			}
		}
	}
}
