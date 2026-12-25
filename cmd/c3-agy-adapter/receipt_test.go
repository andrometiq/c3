package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/sessionhandoff"
)

func TestCheckTranscriptReceipt_MatchesSystemAndUserStepsAfterOffset(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "transcript.jsonl")

	initial := `{"step_index":0,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"message_id=20103"}` + "\n"
	if err := os.WriteFile(path, []byte(initial), 0600); err != nil {
		t.Fatal(err)
	}
	off, ok := transcriptFileSize(path)
	if !ok || off != int64(len(initial)) {
		t.Fatalf("transcriptFileSize = (%d, %v), want (%d, true)", off, ok, len(initial))
	}

	// Marker in earlier PLANNER_RESPONSE before offset must NOT match.
	if _, shown, _, _ := observeReceiptOutcome(context.Background(), viaPreInvocation, path, off, true, "message_id=20103", 0, nil); shown {
		t.Fatal("should not match content before offset")
	}

	// Append a real Antigravity SYSTEM_MESSAGE step matching live format.
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	line := `{"step_index":1,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","content":"<SYSTEM_MESSAGE>\n[Message] content=[C3 Telegram] Hi\nfrom=@alice message_id=20103\n</SYSTEM_MESSAGE>"}` + "\n"
	if _, err := f.WriteString(line); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	if status, shown, _, _ := observeReceiptOutcome(context.Background(), viaPreInvocation, path, off, true, "message_id=20103", 200*time.Millisecond, nil); !shown || status != "transcript" {
		t.Fatalf("expected SYSTEM_MESSAGE receipt after offset to match, got (%q, %v)", status, shown)
	}

	// Also confirm USER_INPUT step (from PreInvocation userMessage) matches.
	off2, _ := transcriptFileSize(path)
	f2, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	userLine := `{"step_index":2,"source":"SYSTEM_SDK","type":"USER_INPUT","status":"DONE","content":"<USER_REQUEST>\n[C3 Telegram] Voice note\nfrom=@alice message_id=20104\n</USER_REQUEST>"}` + "\n"
	if _, err := f2.WriteString(userLine); err != nil {
		t.Fatal(err)
	}
	_ = f2.Close()

	if status, shown, _, _ := observeReceiptOutcome(context.Background(), viaPreInvocation, path, off2, true, "message_id=20104", 0, nil); !shown || status != "transcript" {
		t.Fatalf("expected USER_INPUT receipt after offset to match, got (%q, %v)", status, shown)
	}
}

func TestReceiptMarker(t *testing.T) {
	msg := &ipc.InboundMsg{Inbound: c3types.Inbound{MessageID: 9876}}
	if got := receiptMarker(msg, "[C3 Telegram] hello"); got != "message_id=9876" {
		t.Fatalf("got %q, want message_id=9876", got)
	}
	if got := receiptMarker(&ipc.InboundMsg{}, "[C3 Telegram] line1\nline2"); got != "[C3 Telegram] line1" {
		t.Fatalf("got %q, want first line", got)
	}
}

func TestReadOwnerHandoffConversationID(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the owner handoff is keyed by Linux process identity")
	}
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	// A live process (this test) stands in for the agy owner.
	pid := os.Getpid()
	key, ok := agyOwnerHandoffKey(pid)
	if !ok {
		t.Fatal("no process key for a live process")
	}
	if err := sessionhandoff.Write(key, sessionhandoff.Entry{
		StableSessionID: "conv-resumed-123",
		TranscriptPath:  "/tmp/brain/conv-resumed-123/transcript.jsonl",
		UnixNano:        time.Now().UnixNano(),
	}); err != nil {
		t.Fatal(err)
	}
	cid, tp := readOwnerHandoffConversationID(pid)
	if cid != "conv-resumed-123" || tp != "/tmp/brain/conv-resumed-123/transcript.jsonl" {
		t.Fatalf("got (%q, %q)", cid, tp)
	}
}

// An alias left by an earlier agy whose pid this one reuses (after a reboot,
// in a fixed-pid container, or on wraparound) must not be adopted: it names
// that dead process's conversation.
func TestStaleOwnerAliasForReusedPIDIsNotAdopted(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the owner handoff is keyed by Linux process identity")
	}
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	pid := os.Getpid()
	for _, stale := range []string{
		fmt.Sprintf("agy-owner-%d", pid),            // the old pid-only key
		fmt.Sprintf("agy-owner-00000000_%d_1", pid), // same pid, another boot and start
	} {
		if err := sessionhandoff.Write(stale, sessionhandoff.Entry{
			StableSessionID: "stale-conv",
			UnixNano:        time.Now().Add(-time.Hour).UnixNano(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if cid, _ := readOwnerHandoffConversationID(pid); cid != "" {
		t.Fatalf("adopted a dead process's conversation %q", cid)
	}
}

func TestRenderRecoverNotice(t *testing.T) {
	got := renderRecoverNotice(ipc.RecoverSessionResp{
		Recovered:   true,
		Name:        "agy-C3",
		QueuedCount: 2,
		QueuedSummary: []ipc.QueuedItem{
			{MessageID: 1, Sender: "@alice", Kind: "text", Preview: "hello"},
		},
	})
	for _, want := range []string{"agy-C3", "2 messages", "fetch_queue", "hello", "1 more"} {
		if !strings.Contains(got, want) {
			t.Fatalf("recover notice missing %q: %q", want, got)
		}
	}
}

// A hook delivery whose claim spent the whole budget still counts as shown when
// agy's record of it is already in the transcript: one read, no wait.
func TestReceiptOutcomeWithNoTimeLeftStillReadsTheRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transcript.jsonl")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if status, shown, _, _ := observeReceiptOutcome(context.Background(), viaPreInvocation, path, 0, true, "message_id=777", 0, nil); shown || status != "hook" {
		t.Fatalf("no record, no time: (%q, %v), want (hook, false)", status, shown)
	}
	line := `{"step_index":0,"source":"SYSTEM_SDK","type":"USER_INPUT","status":"DONE","content":"<USER_REQUEST>\n[C3 Telegram] Hi\nfrom=@alice message_id=777\n</USER_REQUEST>"}` + "\n"
	if err := os.WriteFile(path, []byte(line), 0600); err != nil {
		t.Fatal(err)
	}
	if status, shown, _, _ := observeReceiptOutcome(context.Background(), viaPreInvocation, path, 0, true, "message_id=777", 0, nil); !shown || status != "transcript" {
		t.Fatalf("record there, no time: (%q, %v), want (transcript, true)", status, shown)
	}
}
