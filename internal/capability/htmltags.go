package capability

import (
	"fmt"
	"regexp"
	"strings"
)

var (
	formattingTag = regexp.MustCompile(`(?i)</?(?:b|strong|i|em|u|ins|s|strike|del|code|pre|a|blockquote|tg-spoiler|span|p|br|h[1-6]|ul|ol|li|table|tr|td|th)(?:\s[^<>]*)?/?>`)
	inlineCode    = regexp.MustCompile("`[^`\n]*`")
)

// HTMLTagsNote returns a note for the agent when text holds an HTML formatting
// tag outside code, else "". C3 never rewrites the text: it can't tell a tag
// meant as formatting from one the message is about.
func HTMLTagsNote(text string) string {
	lines := strings.Split(text, "\n")
	for i := 0; i < len(lines); i++ {
		if fence, ok := fenceToken(lines[i]); ok {
			for i++; i < len(lines) && !isFenceClose(lines[i], fence); i++ {
			}
			continue
		}
		if tag := formattingTag.FindString(inlineCode.ReplaceAllString(lines[i], "")); tag != "" {
			return fmt.Sprintf("users see the HTML tags in this message (%s) as raw text — if they were meant as formatting, fix it now in markdown (edit_message, or resend a caption)", tag)
		}
	}
	return ""
}
