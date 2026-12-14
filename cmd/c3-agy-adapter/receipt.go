package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/sessionhandoff"
)

// transcriptPathFor returns the Antigravity CLI transcript.jsonl path for a
// conversation under appDataDir (defaulting to ~/.gemini/antigravity-cli).
func transcriptPathFor(appDataDir, convID string) string {
	if !isSafeConversationID(convID) {
		return ""
	}
	base := strings.TrimSpace(appDataDir)
	if base == "" {
		home, err := os.UserHomeDir()
		if err != nil || home == "" {
			return ""
		}
		base = filepath.Join(home, ".gemini", "antigravity-cli")
	}
	return filepath.Join(base, "brain", convID, ".system_generated", "logs", "transcript.jsonl")
}

// transcriptFileSize returns the current byte size of a readable regular
// transcript file, or (0, false) if unavailable.
func transcriptFileSize(path string) (int64, bool) {
	if path == "" {
		return 0, false
	}
	fi, err := os.Stat(path)
	if err != nil || !fi.Mode().IsRegular() {
		return 0, false
	}
	f, err := os.Open(path)
	if err != nil {
		return 0, false
	}
	defer f.Close()
	fi, err = f.Stat()
	if err != nil || !fi.Mode().IsRegular() {
		return 0, false
	}
	return fi.Size(), true
}

// agyTranscriptLine is the minimal subset of Antigravity's transcript.jsonl
// entry needed to confirm that a pushed message landed in the conversation.
type agyTranscriptLine struct {
	Source  string `json:"source"`
	Type    string `json:"type"`
	Status  string `json:"status"`
	Content string `json:"content"`
}

// matchTranscriptReceipt is the strict receipt predicate for pushed messages:
// valid JSON with type SYSTEM_MESSAGE or USER_INPUT whose content carries
// marker. Returns the matched record type only after the predicate succeeds.
func matchTranscriptReceipt(line []byte, marker string) (string, bool) {
	var rec agyTranscriptLine
	if json.Unmarshal(line, &rec) != nil {
		return "", false
	}
	if rec.Type != "SYSTEM_MESSAGE" && rec.Type != "USER_INPUT" {
		return "", false
	}
	if !containsMarker(rec.Content, marker) {
		return "", false
	}
	return rec.Type, true
}

// checkTranscriptReceipt scans path starting at offset for a SYSTEM_MESSAGE or
// USER_INPUT step whose content contains marker.
func checkTranscriptReceipt(path string, offset int64, marker string) bool {
	if path == "" || marker == "" {
		return false
	}
	var obs receiptObservation
	var discarding bool
	obs.scan(path, offset, marker, &discarding)
	return obs.record != ""
}

// containsMarker reports whether content contains marker; a message_id
// marker must end there, so message_id=2 is not found in message_id=20.
func containsMarker(content, marker string) bool {
	if !strings.HasPrefix(marker, "message_id=") {
		return strings.Contains(content, marker)
	}
	for from := 0; ; {
		i := strings.Index(content[from:], marker)
		if i < 0 {
			return false
		}
		end := from + i + len(marker)
		if end == len(content) || content[end] < '0' || content[end] > '9' {
			return true
		}
		from += i + 1
	}
}

// waitTranscriptReceipt polls path from offset for up to budget looking for
// marker. Returns true when confirmed in transcript.jsonl.
func waitTranscriptReceipt(ctx context.Context, path string, offset int64, marker string, budget time.Duration) bool {
	if path == "" || marker == "" {
		return false
	}
	obs := receiptObservation{size: offset}
	discarding := false
	offset = obs.scan(path, offset, marker, &discarding)
	if obs.record != "" {
		return true
	}
	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(40 * time.Millisecond):
		}
		offset = obs.scan(path, offset, marker, &discarding)
		if obs.record != "" {
			return true
		}
	}
	return false
}

// receiptMarker returns a stable substring present in rendered pushed inbound
// messages so transcript.jsonl verification can confirm landing.
func receiptMarker(msg *ipc.InboundMsg, rendered string) string {
	if msg != nil && msg.Inbound.MessageID != 0 {
		return fmt.Sprintf("message_id=%d", msg.Inbound.MessageID)
	}
	if line, _, _ := strings.Cut(strings.TrimSpace(rendered), "\n"); line != "" {
		if len(line) > 80 {
			line = line[:80]
		}
		return line
	}
	return ""
}

// agyOwnerHandoffKey returns the sessionhandoff key written by `c3-broker
// session-hook` for the Antigravity process ownerPID (this adapter's parent).
// The key names that one process (boot id, pid, start time), so a later agy
// reusing the pid never reads a dead process's conversation. Supported on
// Linux, macOS, and Windows; elsewhere there is no key and the handoff is not used.
func agyOwnerHandoffKey(ownerPID int) (string, bool) {
	k, ok := hostid.ProcessKey(ownerPID)
	if !ok {
		return "", false
	}
	return "agy-owner-" + k, true
}

// readOwnerHandoffConversationID reads a recent conversation ID published by
// Antigravity's SessionStart hook for this adapter's parent agy process.
func readOwnerHandoffConversationID(ownerPID int) (convID, transcriptPath string) {
	if ownerPID <= 1 {
		return "", ""
	}
	key, ok := agyOwnerHandoffKey(ownerPID)
	if !ok {
		return "", ""
	}
	entry, ok := sessionhandoff.Read(key)
	if !ok {
		return "", ""
	}
	// Reject stale entries from an earlier PID reuse (> 12h old).
	if entry.UnixNano > 0 && time.Since(time.Unix(0, entry.UnixNano)) > 12*time.Hour {
		return "", ""
	}
	if !isSafeConversationID(entry.StableSessionID) {
		return "", ""
	}
	return entry.StableSessionID, entry.TranscriptPath
}

// renderRecoverNotice builds the one-shot auto-attach notice surfaced when a
// resumed Antigravity session re-claims its prior topic (parity with Claude).
func renderRecoverNotice(resp ipc.RecoverSessionResp) string {
	name := resp.Name
	if name == "" {
		return ""
	}
	if resp.QueuedCount > 0 {
		noun := "message"
		if resp.QueuedCount > 1 {
			noun = "messages"
		}
		var sb strings.Builder
		fmt.Fprintf(&sb, "[C3] Auto-attached to %q (resumed session). %d %s held at resume — process them now, then call `fetch_queue` (limit:\"all\") to drain any remainder:",
			name, resp.QueuedCount, noun)
		for _, it := range resp.QueuedSummary {
			preview := it.Preview
			if preview == "" {
				preview = "(" + it.Kind + ")"
			}
			fmt.Fprintf(&sb, "\n  • [%d] %s %s: %s", it.MessageID, it.Sender, it.Kind, preview)
		}
		if resp.QueuedCount > len(resp.QueuedSummary) {
			fmt.Fprintf(&sb, "\n  …and %d more", resp.QueuedCount-len(resp.QueuedSummary))
		}
		return sb.String()
	}
	return fmt.Sprintf("[C3] Auto-attached to %q (resumed session). Live push active.", name)
}

func (a *adapter) pushRecoverNotice(resp ipc.RecoverSessionResp) {
	// The broker re-attached this session on its own; if live push is not
	// armed, the next turn tells the agent to arm it (handlePopUI).
	if !a.pushArmed() {
		a.registerNudgePending.Store(true)
	}
	text := renderRecoverNotice(resp)
	if text == "" {
		return
	}
	ep, ok := a.pushSnapshot()
	if !ok {
		return
	}
	go func() {
		if err := a.deliverText(context.Background(), ep, text); err != nil {
			log.Printf("recover-session: push notice failed: %v", err)
		}
	}()
}
