package broker

import (
	"fmt"
	"strings"
	"testing"
)

// C3 sends an agent's HTML tags as typed and tells it that users see them raw.
func TestReplyAndEditNoteHTMLTags(t *testing.T) {
	ch := &hardeningChannel{}
	key := RouteKey{Channel: "telegram", ChatID: 1}
	for _, tool := range []string{"reply", "edit_message"} {
		result, err := dispatchTool(ch, key, tool, map[string]any{"text": "<b>Hi</b> `<b>`", "message_id": float64(7)})
		if err != nil {
			t.Fatalf("%s: %v", tool, err)
		}
		if !strings.Contains(fmt.Sprint(result), "as raw text") {
			t.Errorf("%s result = %v; want the HTML note", tool, result)
		}
	}
	const want = "<b>Hi</b> `<b>`"
	if len(ch.sent) != 1 || ch.sent[0].Text != want {
		t.Errorf("sent %+v; want text %q", ch.sent, want)
	}
	if len(ch.edits) != 1 || ch.edits[0].Text != want {
		t.Errorf("edited %+v; want text %q", ch.edits, want)
	}
}
