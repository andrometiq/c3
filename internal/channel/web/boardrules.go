package web

import (
	"cmp"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

const (
	boardClientIDBytes = 128
	boardEmojiMaxBytes = 32
	// A long recording comes as numbered parts of a few minutes each.
	boardVoiceMaxSegment = 999
	// Why a part of a recording never reached C3 (X-Voice-Unsent), also its
	// stand-in act's log status: the owner cancelled the recording, or C3
	// refused the part's upload.
	voiceUnsentCancelled = "cancelled"
	voiceUnsentRefused   = "refused"
	boardFileNameRunes   = 120
	boardFileMIMEBytes   = 127 // a media type's longest name (RFC 6838)
	// A caption travels as a header, which a fronting proxy refuses when large.
	boardFileCaptionBytes = 6 << 10
	// The session's line for a reply quotes this much of the message it answers,
	// and a row of the history this much of what its page answers.
	boardReplySnippetRunes = 80
)

// boardFields are the fields an op needs and the ones it may add.
type boardFields struct{ required, optional []string }

// boardOpFields are the JSON ops'; a file comes only as its own request.
var boardOpFields = map[string]boardFields{
	"comment": {required: []string{"part", "text"}, optional: []string{"quote", "ref"}},
	"approve": {required: []string{"ref"}, optional: []string{"part", "note"}},
	"tap":     {required: []string{"part", "value"}, optional: []string{"ref"}},
	"react":   {required: []string{"ref", "emoji"}},
	"pencil":  {required: []string{"part", "selection"}},
}

var boardFileFields = boardFields{required: []string{"part"}, optional: []string{"text", "ref"}}

// boardReplyOps' ref is the message they answer: any on the board.
var boardReplyOps = map[string]bool{"comment": true, "voice": true, "file": true}

// fileAct reads a file act's headers: X-Client-Id, X-Board-Part, X-File-Name,
// X-Caption (both percent-encoded UTF-8; the caption checked as a comment's
// text), X-Reply-To and the browser's Content-Type, kept only when valid.
func fileAct(header http.Header) (boardAct, int, string) {
	name, nameErr := url.PathUnescape(header.Get("X-File-Name"))
	caption, captionErr := url.PathUnescape(header.Get("X-Caption"))
	ref, isRefValid := replyRef(header)
	mediaType, _, err := mime.ParseMediaType(header.Get("Content-Type"))
	if err != nil || len(mediaType) > boardFileMIMEBytes {
		mediaType = "application/octet-stream"
	}
	act := boardAct{Op: "file", ClientID: strings.TrimSpace(header.Get("X-Client-Id")), Part: header.Get("X-Board-Part"),
		Text: caption, Ref: ref, Name: safeFileName(name), MIME: mediaType, Extension: ownFileExtension(name)}
	if len(header.Get("X-Caption")) > boardFileCaptionBytes {
		return boardAct{}, http.StatusRequestEntityTooLarge, "too_big"
	}
	if nameErr != nil || captionErr != nil || !isRefValid || act.Name == "" {
		return boardAct{}, http.StatusBadRequest, "invalid"
	}
	status, rule := act.checkFields(boardFileFields)
	return act, status, rule
}

// safeFileName is the browser's name for a file, shown as text: non-graphic
// runes and path separators replaced, clipped to boardFileNameRunes.
func safeFileName(name string) string {
	safe := []rune(strings.Map(func(r rune) rune {
		if !unicode.IsGraphic(r) || r == '/' || r == '\\' {
			return '_'
		}
		return r
	}, strings.ToValidUTF8(name, "\uFFFD")))
	return strings.TrimSpace(string(safe[:min(len(safe), boardFileNameRunes)]))
}

// attachmentID is the file id the session gets: the stored id, followed by the
// owner's extension when the file's bytes wouldn't show it (a .docx is a zip),
// so a download keeps it, also after a restart.
func (act boardAct) attachmentID() string {
	if act.Extension == boardFileExtensions[act.SniffedMIME] {
		return act.FileID
	}
	return act.FileID + act.Extension
}

// fileFields are what a file act's client id retry must repeat.
func (act boardAct) fileFields() string {
	return fmt.Sprintf("file part=%s ref=%d name=%q mime=%q caption=%q id=%s", act.Part, act.Ref, act.Name, act.MIME, act.Text, act.FileID)
}

// isClientIDReused reports a client id the dedup window holds for other
// content, which acceptInbound would refuse, so nothing of it is kept.
func (c *Channel) isClientIDReused(key clientMessageKey, content string) bool {
	c.clientMu.Lock()
	record := c.boardClientMessages[key]
	c.clientMu.Unlock()
	if record == nil || c.now().Sub(record.created) >= clientMessageTTL {
		return false
	}
	record.mu.Lock()
	defer record.mu.Unlock()
	return record.kind != "" || record.textHash != textHash(content)
}

// replyRef reads X-Reply-To, the message an upload answers: none or an id.
func replyRef(header http.Header) (int64, bool) {
	value := header.Get("X-Reply-To")
	if value == "" {
		return 0, true
	}
	ref, err := strconv.ParseInt(value, 10, 64)
	return ref, err == nil && ref > 0 && strconv.FormatInt(ref, 10) == value
}

// parseVoiceAct reads a voice act's fields from its headers: X-Client-Id,
// X-Board-Part (the part the shell recorded for) and, for a part of a longer
// recording, X-Voice-Segment (1, 2, …) with X-Voice-More: 1 on all but the
// last, the optional X-Voice-Recording (one id on all of a recording's
// parts), X-Voice-Unsent (cancelled: the last part; refused: any) for a
// part whose audio never reached C3, and the optional X-Reply-To.
func parseVoiceAct(header http.Header) (boardAct, string) {
	ref, isRefValid := replyRef(header)
	if !isRefValid {
		return boardAct{}, "bad_ref"
	}
	act := boardAct{Op: "voice", ClientID: strings.TrimSpace(header.Get("X-Client-Id")), Part: header.Get("X-Board-Part"),
		Recording: strings.TrimSpace(header.Get("X-Voice-Recording")), Ref: ref}
	if act.ClientID == "" || len(act.ClientID) > boardClientIDBytes {
		return boardAct{}, "bad_client_id"
	}
	if !channel.IsValidBoardPart(act.Part) {
		return boardAct{}, "bad_part"
	}
	if len(act.Recording) > boardClientIDBytes || strings.ContainsFunc(act.Recording, func(r rune) bool { return r < '!' || r > '~' }) {
		return boardAct{}, "bad_recording"
	}
	part, badReason := readVoicePart(header)
	if badReason != "" {
		return boardAct{}, badReason
	}
	act.Segment, act.HasMore, act.Unsent = part.segment, part.hasMore, part.unsent
	return act, ""
}

// voiceFields are a voice act's own fields, which a retry of its client id
// must repeat along with the audio.
func (act boardAct) voiceFields() string {
	return fmt.Sprintf("voice part=%s segment=%d more=%t unsent=%s recording=%s ref=%d", act.Part, act.Segment, act.HasMore, act.Unsent, act.Recording, act.Ref)
}

// check validates a decoded JSON act by its op's fields. Only the owner draws
// with the pencil: the page never sends a pencil act.
func (act *boardAct) check() (int, string) {
	fields, known := boardOpFields[act.Op]
	if !known || act.FromPage && (boardReplyOps[act.Op] && act.Ref != 0 || act.Op == "pencil") { // the page never answers a message
		return http.StatusBadRequest, "invalid"
	}
	if act.Selection != nil {
		selection, ok := act.Selection.check()
		if !ok {
			return http.StatusBadRequest, "invalid"
		}
		act.Selection = &selection
	}
	return act.checkFields(fields)
}

// checkFields validates an act: its op's fields and only those, each in its
// rule and size, and no line the session would read as C3's own.
func (act boardAct) checkFields(fields boardFields) (int, string) {
	if act.ClientID == "" || len(act.ClientID) > boardClientIDBytes {
		return http.StatusBadRequest, "invalid"
	}
	present := map[string]bool{
		"part": act.Part != "", "text": act.Text != "", "quote": act.Quote != "", "ref": act.Ref != 0,
		"note": act.Note != "", "value": act.Value != "", "emoji": act.Emoji != "", "selection": act.Selection != nil,
	}
	for _, field := range fields.required {
		if !present[field] {
			return http.StatusBadRequest, "invalid"
		}
		delete(present, field)
	}
	for _, field := range fields.optional {
		delete(present, field)
	}
	for _, isPresent := range present {
		if isPresent {
			return http.StatusBadRequest, "invalid"
		}
	}
	if act.Part != "" && !channel.IsValidBoardPart(act.Part) || act.Ref < 0 || act.Emoji != "" && !isBoardEmoji(act.Emoji) ||
		act.Text != "" && strings.TrimSpace(act.Text) == "" || !utf8.ValidString(act.Text+act.Quote+act.Note+act.Value) {
		return http.StatusBadRequest, "invalid"
	}
	if utf8.RuneCountInString(act.Text) > channel.BoardTextMaxRunes || utf8.RuneCountInString(act.Note) > channel.BoardTextMaxRunes ||
		utf8.RuneCountInString(act.Quote) > channel.BoardQuoteMaxRunes || len(act.Value) > channel.BoardTapValueMaxBytes {
		return http.StatusRequestEntityTooLarge, "too_big"
	}
	if couldForgeBoardLine(act.Text) || couldForgeBoardLine(act.Quote) || couldForgeBoardLine(act.Note) {
		return http.StatusBadRequest, "invalid"
	}
	return 0, ""
}

// admit applies the board's own rules to an act: open, a ref naming one of
// the session's messages (whose part a missing part takes; a reply may answer
// any message on the board, and the session's line quotes its start), and the
// rate, which charges a client_id once: its retries and replays are free. The
// page's script has a rate of its own, so it never spends the owner's.
func (b *boardChannel) admit(name string, act boardAct, isNewClientID bool) (boardAct, int64, int, error) {
	var number int64
	retryAfter := 0
	err := b.withBoardNamed(name, func(board *boardState) error {
		answersPencil := false
		number = board.record.Number
		if board.record.Closed {
			return errBoardClosed
		}
		if act.Ref > 0 {
			answered, ok := board.entry(act.Ref)
			if !ok || answered.Dir != "out" && !boardReplyOps[act.Op] {
				return errBoardRef
			}
			if act.Part == "" {
				act.Part = answered.Part
			}
			if boardReplyOps[act.Op] {
				act.RefText, act.IsRefFromPage = board.replySnippet(answered), answered.FromPage
			}
			if boardReplyOps[act.Op] && answered.Op == "pencil" {
				answersPencil = true
				act.RefSelection = answered.Selection
				if ref, hasCrop := board.media[act.Ref]; hasCrop {
					cropCopy := ref
					act.RefCrop = &cropCopy
				}
			}
		}
		if isNewClientID {
			uses, limit := &board.acts, channel.BoardActsPerMinute
			if act.FromPage {
				uses, limit = &board.pageActs, channel.BoardPageActsPerMinute
			}
			if retryAfter = chargeMinute(uses, b.web.now(), limit); retryAfter > 0 {
				return errBoardRate
			}
		}
		if answersPencil {
			board.markPencilAnswered(act.Ref) // its crop can't change now: this act carries it or none
		}
		return nil
	})
	return act, number, retryAfter, err
}

// replySnippet is the start of message answered as it now reads, on one line.
func (board *boardState) replySnippet(answered boardLogEntry) string {
	return boardSnippet(boardSnippetBrackets.Replace(board.latestText(answered)))
}

// latestText is a message as it now reads: its latest edit or transcript; a
// file's name when it has no caption.
func (board *boardState) latestText(message boardLogEntry) string {
	text := cmp.Or(message.Text, message.Name)
	for _, entry := range board.log {
		if entry.ID == message.ID && entry.Op == "edit" && (entry.Status == "" || entry.Status == c3types.VoiceStatusHeard) {
			text = entry.Text
		}
	}
	return text
}

// boardSnippet is the start of text, on one line.
func boardSnippet(text string) string {
	snippet := []rune(strings.Join(strings.Fields(text), " "))
	if len(snippet) > boardReplySnippetRunes {
		return string(snippet[:boardReplySnippetRunes]) + "…"
	}
	return string(snippet)
}

// boardSnippetBrackets keep a quoted message from reading as a C3 header.
var boardSnippetBrackets = strings.NewReplacer("[", "(", "]", ")")

// chargeMinute counts one use at now in uses, which keeps the last minute's,
// unless limit are there already: then it counts nothing and returns the
// seconds until the oldest leaves the minute.
func chargeMinute(uses *[]time.Time, now time.Time, limit int) int {
	recent := (*uses)[:0]
	for _, at := range *uses {
		if now.Sub(at) < time.Minute {
			recent = append(recent, at)
		}
	}
	*uses = recent
	if len(recent) >= limit {
		return int((time.Minute - now.Sub(recent[0]) + time.Second - 1) / time.Second)
	}
	*uses = append(recent, now)
	return 0
}

// couldForgeBoardLine reports a line the session would read as C3's own
// "[board " line (c3types.TextCouldForgeBoardHeader: invisible runes, blank
// lookalikes and a space after "[" cannot hide it).
func couldForgeBoardLine(text string) bool {
	return c3types.TextCouldForgeBoardHeader(text)
}

func isBoardEmoji(emoji string) bool {
	return emoji != "" && len(emoji) <= boardEmojiMaxBytes && utf8.ValidString(emoji) &&
		!strings.ContainsFunc(emoji, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) })
}
