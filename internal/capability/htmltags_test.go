package capability

import (
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/c3types"
)

func TestHTMLTagsNote(t *testing.T) {
	for _, in := range []string{
		"<b>Hi</b>", "<B>Hi", "a<br/>b", `<a href="https://x.example">x</a>`, "<h2>T</h2>", "ok\n- <li>x", "```\nx\n```\n<i>y</i>",
	} {
		if note := HTMLTagsNote(in); !strings.Contains(note, "raw text") {
			t.Errorf("HTMLTagsNote(%q) = %q; want a note", in, note)
		}
	}
	for _, in := range []string{
		"", "**Hi**", "a < b > c", "use `<b>` and `</b>`", "```html\n<b>x</b>\n```", "~~~\n<b>x</b>\n~~~", "Map<string>", "<user@x.example>",
	} {
		if note := HTMLTagsNote(in); note != "" {
			t.Errorf("HTMLTagsNote(%q) = %q; want none", in, note)
		}
	}
}

func TestGateNotesHTMLTagsAndKeepsTheText(t *testing.T) {
	for name, out := range map[string]c3types.Outbound{
		"text":    {Text: "<b>Hi</b>"},
		"caption": {Media: []c3types.MediaItem{{Kind: c3types.MediaFile, Path: "/x", Caption: "<b>Hi</b>"}}},
	} {
		out.Markup = c3types.MarkupMarkdown
		parts, notes, _, err := Gate(telegramLikeCaps(), out)
		if err != nil || len(notes) != 1 || !strings.Contains(notes[0], "<b>") {
			t.Errorf("%s: notes = %q, err %v; want one HTML note", name, notes, err)
		}
		if got := parts[0].Text; name == "text" && got != "<b>Hi</b>" {
			t.Errorf("text = %q; want it as typed", got)
		}
	}
}
