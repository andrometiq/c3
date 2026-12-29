package broker

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io/fs"
	"log"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
)

// The card of a prompt with the whole input of its call (ipc.PermissionReq.Input). It shows every field by its name. A
// text stands on lines of its own, and any other value as JSON behind the name: so the text "true" and the value true look
// different. Both begin with "│ ", which no text can write, so nothing in the input can pass for C3's own words.

const (
	permCardLimit  = 3800 // UTF-16 units as it is sent; the rest of Telegram's 4096 is for how it ends
	permPathLimit  = 300  // characters of a path, a name or an address where the file has it whole
	permIndent     = 40   // columns of spaces and tabs that may stand at the start of a line
	permTab        = 4    // columns
	permMarks      = 3    // on one letter; no script needs more
	mostPermFiles  = 100
	permSendWithin = time.Minute

	permFileText = "%s: all of what its card asks." // the names tell apart the files of two cards
	permReadFile = "All of it is in the file above, %s. Read it before you allow."
)

var plainName = regexp.MustCompile(`^[\w.-]+$`)

// writePermInput turns a prompt's input into the text of its card, between lead and Preview, and into a file as well if
// the whole message, with tail, gets too long.
func writePermInput(req *ipc.PermissionReq, lead, tail string) (file []byte, err error) {
	fields, isObject, err := inputFields(req.Input)
	if err != nil {
		return nil, err
	}
	if !isObject {
		fields = []inputField{{"input", bytes.TrimSpace(req.Input)}}
	} else if !req.AllowSession {
		fields = slices.DeleteFunc(fields, func(f inputField) bool {
			return f.key == "session-allow" || f.key == "session-warning"
		})
	}
	tool := permLine(req.ToolName)
	reason := strings.TrimSpace(req.Preview)
	if reason != "" {
		reason = "\n\n" + reason
	}
	fits := func(card string) bool {
		req.ToolName, req.Preview = tool, lead+card+reason
		return utf16Len(permPromptText(req.ToolName, req.Preview)+tail) <= permCardLimit
	}
	real := realPlaces(fields, req.Folder)
	where, input := permWhere(req, real, func(text string) string { return text }), permFields(fields, math.MaxInt)
	lines, characters := strings.Count(input, "\n"), len([]rune(input))
	card := strings.TrimSuffix(where+input, "\n")
	if lines > 10 || characters > 400 {
		card += fmt.Sprintf("\n\n⚠️ All of the above is ONE request: %d lines, %d characters. Scroll up and read it from its start.", lines, characters)
	}
	if fits(card) {
		return nil, nil
	}
	var all strings.Builder
	fmt.Fprintf(&all, "C3: all of one request for permission\nTool: %s\n%s\n", tool, where)
	fmt.Fprintf(&all, "Each line of a text begins with %q; a long one goes on with %q. ⟦U+XXXX⟧ is a character that can't be seen, or that passes for another.\n\n", autoValueLinePrefix, autoWrapLinePrefix)
	all.WriteString(permFields(fields, autoWrapRunes))

	tool = permCut(tool)
	card = permWhere(req, real, permCut)
	for _, field := range fields {
		var text string
		if slices.Contains([]string{"file_path", "notebook_path", "path", "url", "tool", "files", "warning", "session-allow", "session-warning"}, field.key) && json.Unmarshal(field.value, &text) == nil {
			card += field.key + ":\n" + autoValueLinePrefix + permCut(permLine(text)) + "\n"
		}
	}
	card += fmt.Sprintf("Size: %d lines, %d characters\n\n%s", lines, characters, fmt.Sprintf(permReadFile, permFileName(all.String())))
	if !fits(card) {
		return nil, errors.New("what stands beside the input is too long for a card")
	}
	return []byte(all.String()), nil
}

// permFileName has a part of the content's hash in it. The card says the name too.
func permFileName(content string) string {
	return fmt.Sprintf("c3-permission-%.8x.txt", sha256.Sum256([]byte(content)))
}

// realPlaces are the files and folders that the call's own names lead to through links: a harmless name can stand for
// any other file. One that can't be told is "". Some tools take "link/.." for the folder that holds the link, others for
// the one above the link's target, so it can be two.
func realPlaces(fields []inputField, folder string) (places []string) {
	for _, field := range fields {
		var path string
		var paths []string
		switch field.key {
		case "file_path", "notebook_path", "path", "source", "destination":
			_ = json.Unmarshal(field.value, &path)
			paths = []string{path}
		case "paths":
			_ = json.Unmarshal(field.value, &paths)
		case "files": // T3's, each on a line with what happens to it
			_ = json.Unmarshal(field.value, &path)
			for _, line := range strings.Split(path, "\n") {
				_, names, _ := strings.Cut(line, " ")
				paths = append(paths, strings.Split(names, " -> ")...)
			}
		}
		for _, path := range paths {
			if field.key == "files" && strings.HasPrefix(path, `"`) { // T3's card has a name in quotes that could pass for two
				places = append(places, "")
				continue
			}
			if rest, isHome := strings.CutPrefix(path, "~/"); isHome {
				home, _ := os.UserHomeDir()
				path = home + "/" + rest
			}
			if path != "" && !filepath.IsAbs(path) && folder != "" { // else nobody said where the call runs
				path = folder + string(filepath.Separator) + path
			}
			if !filepath.IsAbs(path) {
				continue
			}
			for _, way := range []string{filepath.Clean(path), path} {
				if place := realPlace(way); place != filepath.Clean(path) && !slices.Contains(places, place) {
					places = append(places, place)
				}
			}
		}
	}
	return places
}

// realPlace follows the links in a path, or is "" if it can't tell. The end of the path need not exist yet, nor what a
// link leads to. It isn't filepath.EvalSymlinks, as /proc/self is this process and not the one that asks.
func realPlace(path string) string { return walkPlace(path, func(string) {}) }

// walkPlace is realPlace, and tells visit each folder that it looks into.
func walkPlace(path string, visit func(folder string)) string {
	split := func(path string) (root string, names []string) {
		volume := filepath.VolumeName(path)
		return volume + string(filepath.Separator), strings.FieldsFunc(path[len(volume):], func(r rune) bool { return r < utf8.RuneSelf && os.IsPathSeparator(uint8(r)) })
	}
	at, names := split(path)
	for links := 0; len(names) > 0; {
		name := names[0]
		names = names[1:]
		if name == "." || name == ".." {
			at = filepath.Join(at, name)
			continue
		}
		if at == "/proc" || at == "/dev/fd" {
			return ""
		}
		visit(at)
		next := filepath.Join(at, name)
		info, err := os.Lstat(next)
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) || err == nil && info.Mode()&(fs.ModeSymlink|fs.ModeIrregular) == 0 {
			at = next
			continue
		}
		if err != nil { // there can be a link that can't be seen, as when its full name is too long
			return ""
		}
		target, err := os.Readlink(next)
		if links++; err != nil || links > 40 { // two links can lead to each other; Linux follows as many
			return ""
		}
		root, more := split(target)
		if filepath.IsAbs(target) {
			at = root
		}
		names = append(more, names...)
	}
	return at
}

// permWhere says whose tool it is, where it runs, and to what its file really leads.
func permWhere(req *ipc.PermissionReq, real []string, cut func(string) string) (where string) {
	if server := req.MCPServer; server != nil {
		source := cmp.Or(permLine(server.Source), "source unknown")
		switch server.Source {
		case "project":
			source = "set by this project"
		case "agent":
			source = "set by an agent's file"
		case "dynamic":
			source = "from T3 Code"
		}
		where = "Server: " + cut(permName(server.Name)) + ", " + cut(source) + "\n"
	}
	if req.Folder != "" {
		where += "In: " + cut(permLine(req.Folder)) + "\n"
	}
	for _, place := range real {
		if place == "" {
			where += "The path may be a link. Where it leads is unknown.\n"
			continue
		}
		where += "The path is a link. Real place: " + cut(permLine(place)) + "\n"
	}
	return where
}

// permCut takes out the middle of what the file has whole. No text can write the mark.
func permCut(text string) string {
	runes := []rune(text)
	if len(runes) <= permPathLimit {
		return text
	}
	return string(runes[:permPathLimit/2]) + "⟦…⟧" + string(runes[len(runes)-permPathLimit/2:])
}

// permName is a name as it is, or in quotes if it could be read as something else.
func permName(name string) string {
	if plainName.MatchString(name) {
		return name
	}
	return permLine(strconv.Quote(name))
}

func permFields(fields []inputField, width int) string {
	var out strings.Builder
	for _, field := range fields {
		name := permName(field.key)
		var text string
		if bytes.HasPrefix(field.value, []byte(`"`)) && json.Unmarshal(field.value, &text) == nil {
			out.WriteString(name + ":\n")
			for _, line := range strings.Split(text, "\n") {
				writeWrappedLine(&out, autoValueLinePrefix, permLine(line), width)
			}
			continue
		}
		var compact bytes.Buffer
		_ = json.Compact(&compact, field.value) // inputFields has seen that it is JSON
		writeWrappedLine(&out, name+": "+autoValueLinePrefix, permLine(compact.String()), width)
	}
	return out.String()
}

// permLine is displayEscape for one line, with two differences, as people read code and letters here. Tabs stay, and so
// does the indentation up to permIndent columns; only a space at the end, which nobody sees, is written out. And a mark
// stays on a letter of its own script, since Tamil can't be read without. What passes for another character is written
// out: "сopy" can begin with a Cyrillic letter, and all of "сору" can be Cyrillic, but "привет" shows what it is.
func permLine(line string) string {
	var out strings.Builder
	runes := []rune(line)
	var letter, last rune
	marks, wordEnd, isLatin := 0, 0, false
	for at := 0; at < len(runes); at++ {
		r := runes[at]
		if r == ' ' || r == '\t' {
			end, columns := at, 0
			for ; end < len(runes) && (runes[end] == ' ' || runes[end] == '\t'); end++ {
				if columns++; runes[end] == '\t' {
					columns += permTab - 1
				}
			}
			isShown := columns < autoSpaceRunMin || at == 0 && columns <= permIndent
			writeSpaces(&out, runes[at:end], isShown && end < len(runes))
			at, letter = end-1, 0
			continue
		}
		if at >= wordEnd {
			hasLatin, isOther := false, false
			for wordEnd = at; wordEnd < len(runes) && isOfWord(runes[wordEnd]); wordEnd++ {
				w := runes[wordEnd]
				hasLatin = hasLatin || w < unicode.MaxASCII && unicode.IsLetter(w)
				isOther = isOther || w > unicode.MaxASCII && unicode.IsLetter(w) && !isLikeLatin(w)
			}
			isLatin = hasLatin || !isOther
		}
		isAlike := isTwin(r) || at < wordEnd && isLatin && unicode.In(r, unicode.Cyrillic, unicode.Greek, unicode.Armenian, unicode.Cherokee, unicode.Coptic, unicode.Lisu)
		isMark := unicode.Is(unicode.Mn, r)
		if marks++; !isMark && !unicode.Is(unicode.Mc, r) {
			letter, marks = r, 0
		}
		isOnItsLetter := isMark && r != last && marks <= permMarks && isSameScript(letter, r)
		if last = r; (isDisplayVisible(r) || isOnItsLetter) && !isAlike && !c3types.IsUnseen(r) {
			out.WriteRune(r)
			continue
		}
		fmt.Fprintf(&out, "⟦U+%04X⟧", r)
		if !isMark {
			letter = 0
		}
	}
	return out.String()
}

// isLikeLatin says whether a letter of another script has the shape of a Latin one.
func isLikeLatin(r rune) bool {
	return unicode.In(r, unicode.Cherokee, unicode.Coptic, unicode.Lisu) ||
		strings.ContainsRune("АВЕКМНОРСТУХЅІЈҮҺԌԚԜӀЬаеокрсухѕіјүһԁԛԝӏѵ"+"ΑΒΕΖΗΙΚΜΝΟΡΤΥΧϹϺͿανικορυχωγηϲϳϱ"+"ՕՍՏԼօոսհցզքյգ", r)
}

// isTwin says whether a character passes for one of ASCII's wherever it stands. A shell takes curly quotes for letters,
// so what stands between them only looks quoted. These are the common ones; there is no end to them.
func isTwin(r rune) bool {
	for _, span := range [][2]rune{
		{0x0180, 0x019f}, {0x01a2, 0x01ae}, {0x01b1, 0x01cc}, {0x01dd, 0x01dd}, {0x021c, 0x02ff}, // Latin's own rare letters
		{0x1d00, 0x1dbf}, {0xa720, 0xa7ff}, {0xab30, 0xab6f},
		{0x2100, 0x214f}, {0xfe50, 0xfe6f}, {0xff01, 0xff5e}, {0x1d400, 0x1d7ff}, // ASCII in other sizes and styles
	} {
		if r >= span[0] && r <= span[1] {
			return true
		}
	}
	return strings.ContainsRune("ıĸ"+"‐‑‒–⁃−"+"‘’‚‛“”‟‹›′‵″´"+"⁄∕╱⟋⧸∖╲⟍⧵⧹〳ノ丿"+"∣❘丨ㅣ"+"∶\u037e․٪٫،∼∗⁎٭", r)
}

func isOfWord(r rune) bool {
	return r == '_' || unicode.In(r, unicode.Letter, unicode.Mark, unicode.Digit)
}

func writeSpaces(out *strings.Builder, spaces []rune, isShown bool) {
	if isShown {
		out.WriteString(string(spaces))
		return
	}
	for len(spaces) > 0 {
		count := 1
		for count < len(spaces) && spaces[count] == spaces[0] {
			count++
		}
		fmt.Fprintf(out, "⟦U+%04X×%d⟧", spaces[0], count)
		spaces = spaces[count:]
	}
}

func isSameScript(letter, mark rune) bool {
	if !unicode.IsLetter(letter) {
		return false
	}
	for _, script := range unicode.Scripts {
		if unicode.Is(script, mark) {
			return unicode.Is(script, letter)
		}
	}
	return false
}

// refusePermKeys refuses a prompt that would show one of C3's own keys, on the card or in its file. JSON can write a key
// in another way, so it looks at the input both as it came and decoded.
func refusePermKeys(req ipc.PermissionReq) error {
	var input any
	_ = json.Unmarshal(req.Input, &input)
	decoded, _ := json.Marshal(input) // with the names in it
	server := ipc.MCPServer{}
	if req.MCPServer != nil {
		server = *req.MCPServer
	}
	fields, _, _ := inputFields(req.Input)
	places := strings.Join(realPlaces(fields, req.Folder), "\n")
	return refuseKeys(req.ToolName, req.Preview, req.Folder, places, server.Name, server.Source, string(req.Input), string(decoded), input)
}

// permFiles are the files that are in a chat while their card isn't: a card that failed is asked for again, and its file
// must not come with each try. In memory only, the oldest first.
type permFiles struct {
	mu   sync.Mutex
	sent []permFile
}

type permFile struct {
	requestID string
	chat      RouteKey
	content   [sha256.Size]byte // nobody may make the card of one call reply to the file of another
	messageID int64
}

func (f *permFiles) find(file permFile) (messageID int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, sent := range f.sent {
		if file.messageID = sent.messageID; file == sent {
			return sent.messageID
		}
	}
	return 0
}

func (f *permFiles) add(file permFile) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sent = append(f.sent, file)
	f.sent = f.sent[max(0, len(f.sent)-mostPermFiles):]
}

func (f *permFiles) forget(file permFile) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sent = slices.DeleteFunc(f.sent, func(sent permFile) bool { return sent == file })
}

// sendPermWithFile sends the file, unless it is there from an earlier try, and the card as a reply to it. Without the
// file there is no card.
func (b *Broker) sendPermWithFile(ch channel.Channel, card c3types.ReplyArgs, requestID string, content []byte) (int64, error) {
	sender, ok := ch.(autoCardSender)
	if !ok {
		return 0, errors.New("the channel can't send a file with an approval")
	}
	ctx, cancel := context.WithTimeout(b.ctx, permSendWithin)
	defer cancel()
	file := permFile{requestID: requestID, chat: MakeRouteKey(card.Channel, card.ChatID, card.TopicID), content: sha256.Sum256(content)}
	if file.messageID = b.permFiles.find(file); file.messageID == 0 {
		document := card
		name := permFileName(string(content))
		document.Text, document.Buttons = fmt.Sprintf(permFileText, name), nil
		id, err := sender.SendApprovalDocument(ctx, document, name, content)
		if err != nil {
			return 0, fmt.Errorf("its file: %w", err)
		}
		file.messageID = id
		b.permFiles.add(file)
		log.Printf("perm FILE id=%s chat=%d msg=%d bytes=%d", requestID, card.ChatID, id, len(content))
	}
	card.ReplyTo, card.Text = &file.messageID, html.EscapeString(card.Text)
	id, err := sender.SendApprovalCard(ctx, card)
	if err == nil || strings.Contains(err.Error(), "message to be replied not found") { // somebody deleted the file
		b.permFiles.forget(file)
	}
	return id, err
}
