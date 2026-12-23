package adaptercore

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"strings"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

// RenderBacklogSummary renders the on-attach backlog notification text, naming
// the topic when route isn't empty. Empty string when nothing is queued.
//
// The broker may report count>0 with an EMPTY items slice (it degrades to
// count-only when Peek fails): the count line and the fetch_queue hint still
// render, just without per-item previews.
func RenderBacklogSummary(count int, items []ipc.QueuedItem, route string) string {
	if count <= 0 {
		return ""
	}
	var sb strings.Builder
	if route != "" {
		fmt.Fprintf(&sb, "📨 %d message(s) for topic %q were held while no session was attached. Call `fetch_queue` (limit:3 or \"all\") to retrieve them.", count, route)
	} else {
		fmt.Fprintf(&sb, "📨 %d message(s) were held while no session was attached. Call `fetch_queue` (limit:3 or \"all\") to retrieve them.", count)
	}
	for _, it := range items {
		preview := it.Preview
		if preview == "" {
			preview = "(" + it.Kind + ")"
		}
		fmt.Fprintf(&sb, "\n  • [%d] %s %s: %s", it.MessageID, it.Sender, it.Kind, preview)
	}
	if count > len(items) {
		fmt.Fprintf(&sb, "\n  …and %d more", count-len(items))
	}
	return sb.String()
}

// PendingNudge returns a "(N pending for topic "X" — call `fetch_queue`)" suffix,
// or "" when nothing is pending. Naming the topic makes a stale or wrong
// advertisement distinguishable; route=="" leaves the name out.
func PendingNudge(n int, route string) string {
	if n <= 0 {
		return ""
	}
	if route != "" {
		return fmt.Sprintf("(%d pending for topic %q — call `fetch_queue`)", n, route)
	}
	return fmt.Sprintf("(%d pending — call `fetch_queue`)", n)
}

// RenderFetchedMessages turns fetched messages into agent-readable text, one
// block per message, each led by originTag's answer for it. The note on how to
// open an attachment is shown once per batch, not on every line.
func RenderFetchedMessages(msgs []c3types.Inbound, remaining int, route string, originTag func(*c3types.Inbound) string) string {
	if len(msgs) == 0 {
		return "c3 queue is empty"
	}
	blocks := make([]string, 0, len(msgs))
	for i := range msgs {
		blocks = append(blocks, originTag(&msgs[i])+c3types.RenderQueuedInbound(&msgs[i]))
	}
	out := strings.Join(blocks, "\n\n")
	if c3types.InboundsHaveAttachment(msgs) {
		out = c3types.AttachmentFetchHint + "\n\n" + out
	}
	if remaining > 0 {
		out += "\n\n" + PendingNudge(remaining, route)
	}
	return out
}

// RenderEventContent renders an event's payload (poll result, reaction, button
// press, system advisory) as the text a session reads.
func RenderEventContent(in *c3types.Inbound) string {
	ev := in.Event
	switch {
	case ev != nil && ev.PollResult != nil:
		pr := ev.PollResult
		var b strings.Builder
		fmt.Fprintf(&b, "Poll results: %q — %d vote", pr.Question, pr.TotalVoters)
		if pr.TotalVoters != 1 {
			b.WriteString("s")
		}
		parts := make([]string, 0, len(pr.Options))
		for _, o := range pr.Options {
			parts = append(parts, fmt.Sprintf("%s:%d", o.Text, o.VoterCount))
		}
		if len(parts) > 0 {
			b.WriteString(" — ")
			b.WriteString(strings.Join(parts, " "))
		}
		if pr.IsClosed {
			b.WriteString(" (closed)")
		}
		return b.String()

	case ev != nil && ev.Reaction != nil:
		r := ev.Reaction
		var b strings.Builder
		fmt.Fprintf(&b, "%s reacted on message %d", SenderLabel(r.Actor), r.MessageID)
		if len(r.Added) > 0 {
			fmt.Fprintf(&b, " — added %s", strings.Join(r.Added, " "))
		}
		if len(r.Removed) > 0 {
			fmt.Fprintf(&b, " — removed %s", strings.Join(r.Removed, " "))
		}
		return b.String()

	case ev != nil && ev.Callback != nil:
		cb := ev.Callback
		return fmt.Sprintf("%s pressed a button (data=%q) on message %d", SenderLabel(cb.Actor), cb.Data, cb.MessageID)

	case ev != nil && ev.System != nil:
		// Broker-originated system advisory (e.g. a channel-health alert
		// broadcast to every CLI session). NOT user content — purely operational.
		return "⚠️ SYSTEM: " + ev.System.Message

	default:
		return fmt.Sprintf("(%s event)", in.Kind)
	}
}

// EventMetaLine renders the sender, message id and event kind of an event.
func EventMetaLine(in *c3types.Inbound) string {
	var meta []string
	switch {
	case in.Sender.Username != "":
		meta = append(meta, "from=@"+in.Sender.Username)
	case in.Sender.UserID != 0:
		meta = append(meta, fmt.Sprintf("from=uid=%d", in.Sender.UserID))
	}
	if in.MessageID != 0 {
		meta = append(meta, fmt.Sprintf("message_id=%d", in.MessageID))
	}
	meta = append(meta, "event="+string(in.Kind))
	return strings.Join(meta, " ")
}

// SenderLabel renders a Sender into a short display label for event content.
func SenderLabel(s c3types.Sender) string {
	if s.Username != "" {
		return "@" + s.Username
	}
	if s.UserID != 0 {
		return "user " + strconv.FormatInt(s.UserID, 10)
	}
	return "someone"
}

// InboundContentSummary renders a one-line, content-bearing summary of a message
// for the log, so one that could not be shown can still be read there. The text
// is capped as in the broker's log: a large paste must not land in it in full.
func InboundContentSummary(in *c3types.Inbound) string {
	var parts []string
	switch {
	case in.Sender.Username != "":
		parts = append(parts, "from=@"+in.Sender.Username)
	case in.Sender.UserID != 0:
		parts = append(parts, fmt.Sprintf("from=uid=%d", in.Sender.UserID))
	}
	if in.Text != "" {
		parts = append(parts, fmt.Sprintf("text=%q", capRunes(in.Text, 200)))
	}
	if in.ReplyTo != nil {
		parts = append(parts, fmt.Sprintf("reply_to=%d", in.ReplyTo.MessageID))
	}
	for _, att := range in.Attachments {
		parts = append(parts, fmt.Sprintf("attach=%s/%d", att.Kind, att.Size))
	}
	if in.IsEvent() {
		parts = append(parts, fmt.Sprintf("event=%s", in.Kind))
	}
	if len(parts) == 0 {
		return "(no content)"
	}
	return strings.Join(parts, " ")
}

// capRunes cuts s to at most n runes, marking the cut with an ellipsis.
func capRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}

// ShowNotice has the host show a notice of our own as a log line. Our log only gets
// the kind of one that can't be shown: a recovery's text quotes waiting messages.
func ShowNotice(send func(ctx context.Context, method string, params any) error, kind, level, text string) {
	if text == "" {
		return
	}
	if err := send(context.Background(), "notifications/message", map[string]any{
		"level":  level,
		"logger": "c3",
		"data":   text,
	}); err != nil {
		log.Printf("%s notice could not be shown: %v", kind, err)
	}
}
