package capability

import (
	"cmp"
	"strings"
	"unicode/utf8"

	"github.com/Andrometiq/c3/internal/c3types"
)

// FitsRich reports whether a message goes out as one rich message: it has a
// table or a part that folds, or is too long for an ordinary one. The gate and
// the channel both ask it, so that the gate splits only what the channel can't
// send whole. A rich message can't turn its link preview off.
func FitsRich(c c3types.Capabilities, out c3types.Outbound) bool {
	if !c.RichTables || (out.Markup != c3types.MarkupMarkdown && out.Markup != "") || out.DisableLinkPreview {
		return false
	}
	if utf8.RuneCountInString(out.Text) > c.MaxRichChars {
		return false
	}
	lines := strings.Split(out.Text, "\n")
	blocks, hasTable, hasFold, tableEnd := 0, false, false, 0
	for i, line := range lines {
		if strings.TrimSpace(line) != "" {
			blocks++
		}
		hasFold = hasFold || strings.HasPrefix(line, "<details><summary>") && FoldsClose(out.Text)
		if end, ok := tableRunEnd(lines, i); ok {
			hasTable, tableEnd = true, end
		}
		if i < tableEnd && tableRowCellCount(line) > c.MaxRichColumns {
			return false
		}
	}
	isLong := utf16Len(out.Text) > cmp.Or(c.MaxMessageRunesSource, c.MaxMessageRunes)
	return (hasTable || hasFold || isLong) && blocks <= c.MaxRichBlocks
}

// FoldsClose reports whether every fold of text is closed. If not, the text is
// sent without folds.
func FoldsClose(text string) bool {
	return strings.Count(text, "<details") == strings.Count(text, "</details>")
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
