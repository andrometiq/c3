package capability

import (
	"strings"
	"unicode/utf8"

	"github.com/Andrometiq/c3/internal/c3types"
)

// FitsRich reports whether a message goes out whole as one rich message with
// native tables. The gate and the channel both ask it, so that the gate splits
// only what the channel can't send whole. A rich message has no buttons and
// can't turn its link preview off.
func FitsRich(c c3types.Capabilities, out c3types.Outbound) bool {
	if !c.RichTables || (out.Markup != c3types.MarkupMarkdown && out.Markup != "") || len(out.Buttons) > 0 || out.DisableLinkPreview {
		return false
	}
	if utf8.RuneCountInString(out.Text) > c.MaxRichChars {
		return false
	}
	lines := strings.Split(out.Text, "\n")
	blocks, hasTable, tableEnd := 0, false, 0
	for i, line := range lines {
		if strings.TrimSpace(line) != "" {
			blocks++
		}
		if end, ok := tableRunEnd(lines, i); ok {
			hasTable, tableEnd = true, end
		}
		if i < tableEnd && tableRowCellCount(line) > c.MaxRichColumns {
			return false
		}
	}
	return hasTable && blocks <= c.MaxRichBlocks
}

// splitTable splits a table between its rows and gives each piece the header.
// Only a row that is too long by itself is cut.
func splitTable(lines []string, limit int) (pieces []string) {
	header := lines[0] + "\n" + lines[1]
	piece := header
	flush := func() {
		if piece != header {
			pieces = append(pieces, piece)
		}
		piece = header
	}
	for _, row := range lines[2:] {
		if utf16Len(header)+1+utf16Len(row) > limit {
			if len(pieces) == 0 && piece == header {
				pieces = append(pieces, header)
			}
			flush()
			cut, _ := hardSplit(row, limit)
			pieces = append(pieces, cut...)
			continue
		}
		if utf16Len(piece)+1+utf16Len(row) > limit {
			flush()
		}
		piece += "\n" + row
	}
	flush()
	return pieces
}
