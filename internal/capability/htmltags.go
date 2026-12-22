package capability

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

var (
	formattingTag = regexp.MustCompile(`(?i)</?(?:b|strong|i|em|u|ins|s|strike|del|code|pre|a|blockquote|tg-spoiler|span|div|p|br|hr|h[1-6]|sup|sub|mark|font|details|summary|ul|ol|li|table|tr|td|th)(?:\s[^<>]*)?/?>`)
	inlineCode    = regexp.MustCompile("`[^`\n]*`")
)

// HTMLTagsNote returns a note for the agent when text holds an HTML formatting
// tag outside code, else "". C3 never rewrites the text: it can't tell a tag
// meant as formatting from one the message is about.
func HTMLTagsNote(text string) string {
	lines := strings.Split(text, "\n")
	for i := 0; i < len(lines); i++ {
		if fence, ok := fenceToken(lines[i]); ok {
			length := slices.IndexFunc(lines[i+1:], func(line string) bool { return isFenceClose(line, fence) })
			if length >= 0 { // an unclosed fence is ordinary text
				i += length + 1
				continue
			}
		}
		if tag := formattingTag.FindString(inlineCode.ReplaceAllString(lines[i], "")); tag != "" {
			return fmt.Sprintf("users see the HTML tags in this message (%s) as raw text — if they were meant as formatting, fix it now in markdown: edit_message for a single text message without buttons, else send it again", tag)
		}
	}
	return ""
}

// hasTable reports whether text holds a GFM table.
func hasTable(text string) bool {
	lines := strings.Split(text, "\n")
	for i := range lines {
		if _, ok := tableRunEnd(lines, i); ok {
			return true
		}
	}
	return false
}
