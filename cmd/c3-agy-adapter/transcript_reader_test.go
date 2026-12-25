package main

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
)

func TestTranscriptScanner_Over4MiBLineSkippedWithoutError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transcript_full.jsonl")
	// 5 MiB tool-output line (exceeds old 4 MiB bufio.Scanner cap, under 16 MiB cap).
	bigLine, err := json.Marshal(agyTranscriptLine{
		Type:    "GENERIC",
		Status:  "DONE",
		Content: strings.Repeat("x", 5<<20),
	})
	if err != nil {
		t.Fatal(err)
	}
	receiptLine, err := json.Marshal(agyTranscriptLine{
		Type:    "USER_INPUT",
		Status:  "DONE",
		Content: "[C3 Telegram] after huge output\nmessage_id=4201",
	})
	if err != nil {
		t.Fatal(err)
	}

	raw := append(bigLine, '\n')
	raw = append(raw, receiptLine...)
	raw = append(raw, '\n')
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	if status, shown, _, _ := observeReceiptOutcome(context.Background(), viaPreInvocation, path, 0, true, "message_id=4201", 0, nil); !shown || status != "transcript" {
		t.Fatalf("observeReceiptOutcome (single scan) failed to match record after >4 MiB line: (%q, %v)", status, shown)
	}
	if status, shown, _, _ := observeReceiptOutcome(context.Background(), viaPreInvocation, path, 0, true, "message_id=4201", 200*time.Millisecond, nil); !shown || status != "transcript" {
		t.Fatalf("observeReceiptOutcome (poll) failed to match record after >4 MiB line: (%q, %v)", status, shown)
	}
}

func TestTranscriptScanner_32MiBPollBoundOversizeDiscardAndShrinkClamp(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transcript_full.jsonl")
	const rev = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	members := []ipc.FetchReceiptMember{{RecordID: "rec-1", Revision: rev}}
	trailer := ipc.FetchReceiptStart + "\ngroup lease-big-1\nmember rec-1 " + rev + "\n" + ipc.FetchReceiptEnd
	validLine, err := json.Marshal(agyTranscriptLine{
		Type:    "GENERIC",
		Status:  "DONE",
		Content: "fetched payload\n\n" + trailer,
	})
	if err != nil {
		t.Fatal(err)
	}
	validRecord := append(validLine, '\n')

	// Build a single >64 MiB oversized line (exceeding both 16 MiB line cap and
	// 32 MiB per-poll LimitReader cap) containing the valid record bytes inline
	// before its newline, followed by an incomplete valid record (no newline yet).
	raw := make([]byte, 0, (65<<20)+2*len(validRecord))
	raw = append(raw, []byte(strings.Repeat(" ", 65<<20))...)
	raw = append(raw, validRecord...)
	raw = append(raw, validRecord[:len(validRecord)-1]...)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	offset, discarding := int64(0), false
	for i := range 3 {
		prevOffset := offset
		var found bool
		offset, found = scanAgyFetchReceipt(path, offset, &discarding, "lease-big-1", members)
		if found {
			t.Fatalf("poll %d matched an oversized or incomplete fragment", i)
		}
		if offset-prevOffset > maxReceiptPollBytes {
			t.Fatalf("poll %d advanced %d bytes, exceeding %d byte poll bound", i, offset-prevOffset, maxReceiptPollBytes)
		}
		if i < 2 && !discarding {
			t.Fatalf("poll %d lost persistent discarding state mid-oversized line", i)
		}
	}
	if discarding {
		t.Fatal("discarding should clear once oversized line's newline is consumed")
	}

	// Completing the partial trailing line allows the next poll to match it.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("\n"); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	nextOffset, found := scanAgyFetchReceipt(path, offset, &discarding, "lease-big-1", members)
	if !found || discarding {
		t.Fatalf("complete trailing record not confirmed: found=%v discarding=%v next=%d", found, discarding, nextOffset)
	}

	// File shrink/truncation must clamp offset back to 0 and clear discarding.
	if err := os.WriteFile(path, validRecord, 0o600); err != nil {
		t.Fatal(err)
	}
	discarding = true
	shrunkOffset, found := scanAgyFetchReceipt(path, nextOffset, &discarding, "lease-big-1", members)
	if !found || discarding || shrunkOffset != int64(len(validRecord)) {
		t.Fatalf("file shrink did not clamp offset and reset discarding: offset=%d found=%v discarding=%v", shrunkOffset, found, discarding)
	}
}

func TestPollFetchReceipts_ShrinkClampsObserverOffset(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transcript_full.jsonl")
	const rev = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	members := []ipc.FetchReceiptMember{{RecordID: "rec-shrink", Revision: rev}}
	trailer := ipc.FetchReceiptStart + "\ngroup lease-shrink\nmember rec-shrink " + rev + "\n" + ipc.FetchReceiptEnd
	validLine, _ := json.Marshal(agyTranscriptLine{
		Type:    "GENERIC",
		Status:  "DONE",
		Content: "payload\n\n" + trailer,
	})

	// Start with a file larger than the later truncated file.
	if err := os.WriteFile(path, []byte(strings.Repeat(`{"type":"NOOP"}`+"\n", 50)), 0o600); err != nil {
		t.Fatal(err)
	}
	initialOffset, ok := transcriptFileSize(path)
	if !ok || initialOffset == 0 {
		t.Fatal("expected non-empty initial transcript")
	}

	aSide, bSide := net.Pipe()
	defer aSide.Close()
	defer bSide.Close()
	aConn := ipc.NewConn(aSide)
	bConn := ipc.NewConn(bSide)
	confirmed := make(chan ipc.AttemptResultMsg, 1)
	go func() {
		raw, err := bConn.ReadFrame()
		if err != nil {
			return
		}
		var res ipc.AttemptResultMsg
		if json.Unmarshal(raw, &res) == nil {
			confirmed <- res
		}
	}()

	a := newAdapter()
	a.PublishConn(aConn)
	commitHello(a, aConn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
	obs := &agyFetchObserver{
		conn:       aConn,
		path:       path,
		token:      "lease-shrink",
		members:    members,
		offset:     initialOffset,
		discarding: true,
		deadline:   time.Now().Add(time.Minute),
	}
	a.deliveryMu.Lock()
	a.deliveryFetchObservers = map[string]*agyFetchObserver{"lease-shrink": obs}
	a.deliveryMu.Unlock()

	// Truncate the file to a smaller partial line first: pollFetchReceipts must
	// unconditionally clamp o.offset to 0 and clear o.discarding.
	half := len(validLine) / 2
	if err := os.WriteFile(path, validLine[:half], 0o600); err != nil {
		t.Fatal(err)
	}
	a.pollFetchReceipts()
	a.deliveryMu.Lock()
	gotOff, gotDisc := obs.offset, obs.discarding
	a.deliveryMu.Unlock()
	if gotOff != 0 || gotDisc {
		t.Fatalf("shrink did not update observer state: offset=%d discarding=%v, want 0 false", gotOff, gotDisc)
	}

	// Complete the line and poll again -> confirms!
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write(append(validLine[half:], '\n'))
	_ = f.Close()

	a.pollFetchReceipts()
	select {
	case res := <-confirmed:
		if res.Op != ipc.OpAttemptResult || res.Token != "lease-shrink" || res.Outcome != "confirmed" {
			t.Fatalf("unexpected attempt result after shrink clamp: %+v", res)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for confirmation after shrink clamp")
	}
}

func TestTranscriptScanner_RejectsNonRegularFile(t *testing.T) {
	dir := t.TempDir()
	discarding := false
	next, found := scanReceiptRecords(dir, 10, &discarding, func([]byte) bool { return true })
	if found || next != 10 {
		t.Fatalf("directory should be ignored: next=%d found=%v", next, found)
	}
	if _, ok := transcriptFileSize(dir); ok {
		t.Fatal("transcriptFileSize accepted a directory")
	}
}
