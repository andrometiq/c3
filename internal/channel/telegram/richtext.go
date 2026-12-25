package telegram

import (
	"fmt"
	"regexp"
	"strings"
	"unicode/utf16"

	"github.com/Andrometiq/c3/internal/capability"
)

const foldRows = 10 // a table with more rows is folded in a long reply, unless it is the first

var (
	// richToken matches what a line is cut at: code, a harmless tag, an address.
	richToken = regexp.MustCompile("(?i)```[^`\n]+```|``[^\n]+?``|`[^`\n]+`" +
		`|<(/?)(u|ins|sub|sup|b|strong|i|em|s|strike|del|code|tg-spoiler|summary|details)( open)?>` +
		"|https?://[^\\s<>|`\\\\!\\[\\]\\x00)$/]+(?:/[^\\s<>|`\\\\!\\[\\]\\x00)]*)?")
	entity  = regexp.MustCompile(`&(#?\w+;)`)
	picture = regexp.MustCompile(`!+\[`)
	fence   = regexp.MustCompile("^ *(`{3,}|~{3,}) *([\\w+#.-]*)[^`]*$")
	ticks   = regexp.MustCompile("`+")
	heading = regexp.MustCompile(`^#{1,6}\s+(.*?)\s*#*\s*$`)
	// underline matches what makes a heading of the line above it, also in a quote.
	underline = regexp.MustCompile(`^([\s>]*)(-+|=+)\s*$`)
	// source matches the start of a link's or a footnote's address, which would not show.
	source    = regexp.MustCompile(`^((?:[\s>]|[-*+]\s|\d+[.)]\s)*)(\[[^\]]+\]:)`)
	inAddress = strings.NewReplacer("$", "%24", "==", "%3D%3D", "~~~", "%7E%7E%7E")
	escapes   = strings.NewReplacer(`\`, `\\`, "`", "\\`", "$", `\$`, "~~~", `\~\~\~`, "==", `\=\=`, "<", "&#60;")
)

// toRichMarkdown turns a reply into Telegram's rich Markdown, so that it reads
// there as the agent typed it: a single line break stays one, "$" starts no
// formula, a picture's address stays a link, and only harmless HTML tags count.
// Every other "<" goes as an entity, in code too, or a text could make a button
// or a picture. In a long reply the long tables after the first are folded
// under their heading.
func toRichMarkdown(text string) string {
	isLong := len(utf16.Encode([]rune(text))) > maxMessageRunesSource
	if !capability.FoldsClose(text) {
		text = unfolded(text) // or its tags would show
	}
	lines := strings.Split(strings.NewReplacer("\r\n", "\n", "\r", "\n", "\x00", "").Replace(text), "\n")
	var out []string
	block := func(lines ...string) { // with an empty line before and after, so that nothing around it takes a part in it
		if len(out) > 0 && out[len(out)-1] != "" {
			out = append(out, "")
		}
		out = append(append(out, lines...), "")
	}
	hasDetails := capability.FoldsClose(text)
	inline := func(line string) string { return richInline(line, hasDetails) }
	tables, title, titleAt := 0, "", 0 // the heading that is the last thing in out, if any
	isMoved := false                   // a code block of a list went to the margin, which ends the list
	for i := 0; i < len(lines); i++ {
		text := strings.TrimLeft(lines[i], " \t")
		isMoved = isMoved && (text == "" || text != lines[i])
		if end, code := codeBlock(lines, i); end > i {
			isMoved = isMoved || lines[i][0] == ' '
			block(code...)
			i, title = end, ""
			continue
		}
		if rows, end, ok := detectTable(lines, i); ok {
			tables++
			table := make([]string, 0, end-i)
			for _, line := range lines[i:end] {
				if isMoved {
					line = strings.TrimLeft(line, " \t")
				}
				table = append(table, richRow(line, inline))
			}
			if count := len(rows) - 1; isLong && tables > 1 && count > foldRows {
				if title == "" {
					title = fmt.Sprintf("Table (%d rows)", count)
				} else {
					title, out = fmt.Sprintf("%s (%d)", title, count), out[:titleAt]
				}
				block("<details><summary>" + entities(title) + "</summary>")
				out = append(append(out, table...), "", "</details>", "")
			} else {
				block(table...)
			}
			i, title = end-1, ""
			continue
		}
		line := strings.TrimRight(lines[i], " \t")
		if line == "" {
			if len(out) == 0 || out[len(out)-1] != "" {
				out = append(out, "")
			}
			continue
		}
		text = strings.TrimLeft(line, " \t")
		if indent := line[:len(line)-len(text)]; isMoved && len(strings.ReplaceAll(indent, "\t", "    ")) > 3 {
			line = "   " + text // more would make it code
		}
		title, titleAt = "", len(out)
		if found := heading.FindStringSubmatch(line); found != nil {
			title = strings.NewReplacer("*", "", "`", "").Replace(found[1])
		}
		isQuote := strings.HasPrefix(strings.TrimSpace(line), ">")
		if isBlockquote(line) && (i+1 == len(lines) || !isBlockquote(lines[i+1])) && isExpandableBlockquoteEnd(line) {
			line = strings.TrimSuffix(line, "||") // C3's sign for a quote that folds, which only ordinary messages have
		}
		if found := underline.FindStringSubmatch(line); found != nil {
			if len(found[2]) >= 3 && found[2][0] == '-' { // a line across
				out = append(out, strings.TrimRight(found[1], " "), line)
			} else {
				out = append(out, found[1]+`\`+found[2]+"  ")
			}
		} else {
			out = append(out, source.ReplaceAllString(inline(line), `$1\$2`)+"  ")
		}
		if isQuote && i+1 < len(lines) && !strings.HasPrefix(strings.TrimSpace(lines[i+1]), ">") {
			out = append(out, "") // or the next line belongs to the quote
		}
	}
	for i := range out { // a break counts only between two lines
		if i+1 == len(out) || out[i+1] == "" {
			out[i] = strings.TrimRight(out[i], " ")
		}
	}
	return strings.Trim(strings.Join(out, "\n"), "\n")
}

// codeBlock returns the code block that starts at lines[i], as one that stands
// by itself, and its last line. Without one end is i.
func codeBlock(lines []string, i int) (end int, block []string) {
	opened := fence.FindStringSubmatch(lines[i])
	if opened == nil {
		return i, nil
	}
	indent := len(lines[i]) - len(strings.TrimLeft(lines[i], " "))
	longest := 2
	for end = i + 1; end < len(lines); end++ {
		line := strings.TrimSpace(lines[end])
		if len(line) >= len(opened[1]) && strings.Trim(line, opened[1][:1]) == "" {
			marks := strings.Repeat("`", longest+1)
			language := opened[2]
			if strings.EqualFold(language, "math") { // Telegram would draw a formula
				language = ""
			}
			return end, append(append([]string{marks + language}, block...), marks)
		}
		for _, run := range ticks.FindAllString(line, -1) {
			longest = max(longest, len(run))
		}
		line = lines[end]
		block = append(block, line[min(indent, len(line)-len(strings.TrimLeft(line, " "))):])
	}
	return i, nil // nothing closes it
}

// richRow does richInline for each cell, as Telegram looks for the cells first.
func richRow(line string, inline func(string) string) string {
	cells := strings.Split(strings.ReplaceAll(line, `\|`, "\x00"), "|")
	for i, cell := range cells {
		cells[i] = strings.ReplaceAll(inline(cell), "\x00", `\|`)
	}
	return strings.Join(cells, "|")
}

// richInline takes away the meaning of what an agent doesn't know to have one.
// A harmless tag counts only with its other half in the same line: "Vec<U>" is
// no underlining.
func richInline(line string, hasDetails bool) string {
	tokens := richToken.FindAllStringSubmatchIndex(line, -1)
	isTag, open := map[int]bool{}, []int{}
	name := func(at []int) string { return strings.ToLower(line[at[4]:at[5]]) }
	for i, at := range tokens {
		switch {
		case at[4] < 0:
		case name(at) == "details":
			isTag[i] = hasDetails
		case at[6] >= 0: // "open" is only for details
		case at[2] == at[3]:
			open = append(open, i)
		default:
			for n := len(open) - 1; n >= 0; n-- {
				if name(tokens[open[n]]) == name(at) {
					isTag[i], isTag[open[n]] = true, true
					open = open[:n]
					break
				}
			}
		}
	}
	var b strings.Builder
	last := 0
	plain := func(end int) { // whatever comes next makes no picture with a "!" at the end
		text := picture.ReplaceAllString(entity.ReplaceAllString(line[last:end], "&#38;$1"), "[")
		before, isCut := strings.CutSuffix(text, "!")
		b.WriteString(escapes.Replace(before))
		if isCut {
			b.WriteString("&#33;")
		}
	}
	for i, at := range tokens {
		raw := line[at[0]:at[1]]
		if at[4] >= 0 && !isTag[i] {
			continue
		}
		plain(at[0])
		last = at[1]
		span := strings.Trim(raw, "`")
		switch {
		case isTag[i]:
			b.WriteString(raw)
		case raw[0] != '`':
			b.WriteString(inAddress.Replace(entity.ReplaceAllString(raw, "&#38;$1")))
		case span == "":
			b.WriteString(escapes.Replace(raw)) // left out, it would join what stands around it
		case strings.ContainsAny(span, "<!&`"):
			b.WriteString("<code>" + entities(span) + "</code>")
		default:
			b.WriteString("`" + span + "`")
		}
	}
	plain(len(line))
	return b.String()
}

// entities writes a text so that no sign in it means anything.
func entities(text string) string {
	var b strings.Builder
	for _, r := range text {
		if r > ' ' && r < 0x7f && !('0' <= r && r <= '9' || 'a' <= r && r <= 'z' || 'A' <= r && r <= 'Z') {
			fmt.Fprintf(&b, "&#%d;", r)
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

var (
	foldSummary = regexp.MustCompile(`^(?:<details\b[^>]*>\s*)?<summary\b[^>]*>(.*)</summary>\s*$`)
	foldTag     = regexp.MustCompile(`^</?details\b[^>]*>\s*`)
)

// unfolded is the text without parts that fold: for an ordinary message, or when a fold is not closed.
func unfolded(text string) string {
	lines := strings.Split(text, "\n")
	var out []string
	for i := 0; i < len(lines); i++ {
		if end, _ := codeBlock(lines, i); end > i {
			out = append(out, lines[i:end+1]...)
			i = end
			continue
		}
		line := foldTag.ReplaceAllString(foldSummary.ReplaceAllString(lines[i], "**$1**"), "")
		if line != "" || lines[i] == "" {
			out = append(out, line)
		}
	}
	return strings.Join(out, "\n")
}
