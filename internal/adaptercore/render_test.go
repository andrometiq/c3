package adaptercore

import (
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

func noOrigin(*c3types.Inbound) string { return "" }

func requireText(t *testing.T, got string, want ...string) {
	t.Helper()
	for _, part := range want {
		if !strings.Contains(got, part) {
			t.Errorf("text lacks %q; got %q", part, got)
		}
	}
}

func TestRenderBacklogSummary(t *testing.T) {
	got := RenderBacklogSummary(2, []ipc.QueuedItem{
		{MessageID: 5, Sender: "@k", Kind: "text", Preview: "hello"},
		{MessageID: 6, Sender: "@k", Kind: "voice", Preview: ""},
	}, "myproject")
	requireText(t, got, "fetch_queue", "[5]", "hello", "[6]", "(voice)", "myproject")
	if strings.Contains(got, "more") {
		t.Errorf("summary of every message still says more follow: %q", got)
	}
}

func TestRenderBacklogSummary_AndMore(t *testing.T) {
	got := RenderBacklogSummary(5, []ipc.QueuedItem{
		{MessageID: 1, Sender: "@k", Kind: "text", Preview: "a"},
		{MessageID: 2, Sender: "@k", Kind: "text", Preview: "b"},
		{MessageID: 3, Sender: "@k", Kind: "text", Preview: "c"},
	}, "myproject")
	requireText(t, got, "and 2 more")
}

// The broker sends the count alone when it could not peek; without the hint the
// agent would never drain its backlog.
func TestRenderBacklogSummary_CountOnly(t *testing.T) {
	requireText(t, RenderBacklogSummary(3, nil, "myproject"), "3", "fetch_queue", "myproject")
}

func TestRenderBacklogSummary_Empty(t *testing.T) {
	if got := RenderBacklogSummary(0, nil, "myproject"); got != "" {
		t.Errorf("empty backlog summary = %q, want empty string", got)
	}
}

func TestPendingNudge(t *testing.T) {
	requireText(t, PendingNudge(3, "myproject"), "3 pending", "fetch_queue", "myproject")
	if got := PendingNudge(3, ""); !strings.Contains(got, "3 pending") || strings.Contains(got, "topic") {
		t.Errorf("nudge without a topic = %q, want the name left out", got)
	}
	if got := PendingNudge(0, "myproject"); got != "" {
		t.Errorf("nudge for nothing = %q, want empty", got)
	}
}

func TestRenderFetchedMessages(t *testing.T) {
	got := RenderFetchedMessages([]c3types.Inbound{
		{Channel: "web", MessageID: 1, Text: "hi"},
		{Channel: "web", MessageID: 2, Text: "again"},
	}, 4, "myproject", func(in *c3types.Inbound) string { return "[" + in.Channel + "] " })
	requireText(t, got, "[web] hi", "[web] again", "4 pending", "fetch_queue", "myproject")
}

func TestRenderFetchedMessages_Empty(t *testing.T) {
	if got := RenderFetchedMessages(nil, 0, "myproject", noOrigin); !strings.Contains(got, "empty") {
		t.Errorf("empty fetch render = %q, want an 'empty' line", got)
	}
}

// The agent needs an attachment's kind and file_id to open it, and the note on
// how to do that once; mime, size and name only cost it reading.
func TestRenderFetchedMessages_ExposesAttachmentFileID(t *testing.T) {
	got := RenderFetchedMessages([]c3types.Inbound{{
		Channel: "telegram", ChatID: -100, MessageID: 7,
		Attachments: []c3types.Attachment{{Kind: "voice", FileID: "VOICE123", MIME: "audio/ogg", Size: 2048, Name: "note.ogg"}},
	}}, 0, "myproject", noOrigin)
	requireText(t, got, "VOICE123", "attachment=voice", "message_id=7", "download_attachment")
	for _, gone := range []string{"audio/ogg", "note.ogg", "size=2048"} {
		if strings.Contains(got, gone) {
			t.Errorf("fetched message carries %q; got %q", gone, got)
		}
	}
	if n := strings.Count(got, "call download_attachment"); n != 1 {
		t.Errorf("fetch hint appears %d times in %q, want once", n, got)
	}
}

// A message that could not be shown must be readable in the log.
func TestInboundContentSummary_CapturesContent(t *testing.T) {
	got := InboundContentSummary(&c3types.Inbound{
		Channel: "telegram", ChatID: -100, MessageID: 7, Text: "must not be lost",
		Sender:      c3types.Sender{Username: "alice", UserID: 42},
		ReplyTo:     &c3types.ReplyContext{MessageID: 6},
		Attachments: []c3types.Attachment{{Kind: "document", Size: 1234}},
	})
	requireText(t, got, "from=@alice", `text="must not be lost"`, "reply_to=6", "attach=document/1234")
	if got := InboundContentSummary(&c3types.Inbound{}); got != "(no content)" {
		t.Errorf("empty inbound summary = %q, want (no content)", got)
	}
}

func TestInboundContentSummary_CapsText(t *testing.T) {
	got := InboundContentSummary(&c3types.Inbound{Text: strings.Repeat("அ", 5000)})
	if n := strings.Count(got, "அ"); n != 200 || !strings.Contains(got, "…") {
		t.Errorf("summary keeps %d of 5000 characters, want 200 and an ellipsis", n)
	}
}
