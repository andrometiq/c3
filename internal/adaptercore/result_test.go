package adaptercore

import (
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func resultTexts(t *testing.T, result *mcp.CallToolResult) []string {
	t.Helper()
	var texts []string
	for _, block := range result.Content {
		text, ok := block.(*mcp.TextContent)
		if !ok {
			t.Fatalf("content block is %T, want *mcp.TextContent", block)
		}
		texts = append(texts, text.Text)
	}
	return texts
}

// The broker always answers with {"content":[{"type":"text","text":…}]}; the
// JSON dump is only for a result without usable content.
func TestResultFromMap(t *testing.T) {
	text := func(s string) map[string]any { return map[string]any{"type": "text", "text": s} }
	for _, test := range []struct {
		name   string
		result map[string]any
		want   []string
	}{
		{"one text block", map[string]any{"content": []any{text("done")}}, []string{"done"}},
		{"several text blocks", map[string]any{"content": []any{text("first"), text("second")}}, []string{"first", "second"}},
		{"no content", map[string]any{"foo": "bar"}, []string{`{"foo":"bar"}`}},
		{"content that is no list", map[string]any{"content": "not-an-array"}, []string{`{"content":"not-an-array"}`}},
		{"no result", nil, []string{""}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := resultTexts(t, ResultFromMap(test.result)); strings.Join(got, "|") != strings.Join(test.want, "|") {
				t.Fatalf("texts=%q, want %q", got, test.want)
			}
		})
	}
}
