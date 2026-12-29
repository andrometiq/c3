package web

import (
	"bytes"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/intake"
)

// boardInbound is acceptInbound's route for one board: its own records (never
// persisted with web's), id counter, C3-drawn line and log.
func (c *Channel) boardInbound(host channel.Host, name string, number int64, act boardAct) inboundRoute {
	var told int64 // the return the line told of, for its log line
	return inboundRoute{
		host: host, channel: channel.BoardChannelName, chatID: number,
		records: c.boardClientMessages, persist: func(string) {},
		nextID: func() int64 {
			var id int64
			_ = c.board.withBoard(number, func(board *boardState) error { id = board.nextID(); return nil })
			return id
		},
		line: func(inbound *c3types.Inbound) {
			inbound.Text = boardLine(name, act, inbound.MessageID)
			inbound.FromPage = act.FromPage
			if !act.FromPage {
				_ = c.board.withBoard(number, func(board *boardState) error {
					var note string
					note, told = c.board.putBackLine(board)
					inbound.Text += note
					return nil
				})
			}
			if act.Ref > 0 {
				inbound.ReplyTo = &c3types.ReplyContext{MessageID: act.Ref}
			}
			for i := range inbound.Attachments { // the voice note, if any
				inbound.Attachments[i].FileID += boardVoiceExtension
			}
			if act.FileID != "" {
				kind := "document"
				if strings.HasPrefix(act.MIME, "image/") && !strings.HasPrefix(act.FileID, uploadIDPrefix) { // C3 looked into no uploaded file
					kind = "photo"
				}
				inbound.Attachments = append(inbound.Attachments, c3types.Attachment{Kind: kind, FileID: act.attachmentID(), MIME: act.MIME, Size: act.Size, Name: act.Name})
			}
			if act.RefCrop != nil {
				inbound.Attachments = append(inbound.Attachments, c3types.Attachment{
					Kind: "photo", FileID: act.RefCrop.FileID, MIME: act.RefCrop.MIME, Size: act.RefCrop.Size, Name: act.RefCrop.Name,
				})
			}
		},
		checkOpen: func() error { return c.board.withOpenBoard(number, func(*boardState) error { return nil }) },
		source:    func(inbound *c3types.Inbound) *intake.Source { return boardSource(inbound, act.FromPage) },
		echo: func(inbound *c3types.Inbound, _ string) {
			entry := boardLogEntry{Dir: "in", ID: inbound.MessageID, Op: act.Op, Part: act.Part, Text: act.logText(), Ref: act.Ref, From: inbound.Sender.Username,
				Segment: act.Segment, HasMore: act.HasMore, Recording: act.Recording, Status: act.Unsent, FromPage: act.FromPage,
				Name: act.Name, MIME: act.MIME, Size: act.Size, Told: told}
			hasRasterMedia := act.Op == "file" && act.FileID != "" && isBoardRasterImageMIME(act.SniffedMIME)
			if hasRasterMedia {
				entry.HasMedia = true
				entry.MediaMIME = act.SniffedMIME
			}
			if err := c.board.withBoard(number, func(board *boardState) error {
				if hasRasterMedia {
					prev, hadPrev := board.media[inbound.MessageID]
					board.media[inbound.MessageID] = boardMediaRef{
						FileID: act.FileID, MIME: act.SniffedMIME, Size: act.Size, Name: act.Name,
					}
					if err := saveBoardMediaIndex(filepath.Join(c.board.directory, board.name), board.media); err != nil {
						if hadPrev {
							board.media[inbound.MessageID] = prev
						} else {
							delete(board.media, inbound.MessageID)
						}
						c.board.logLocked("board: save %q media index for %d: %v", name, inbound.MessageID, err)
						entry.HasMedia = false
						entry.MediaMIME = ""
					}
				}
				return c.board.appendLocked(board, entry)
			}); err != nil {
				c.board.logf("board: log %q action %d: %v", name, inbound.MessageID, err)
			}
		},
		onAfterAccept: func() {
			c.board.refreshWaiting(number)
		},
	}
}

// boardSource is a board act's intake source, as a Telegram message has one:
// the board number as its chat, the act id as its message and update, the
// viewer as its sender, C3's line as its text, and whether the page sent it.
func boardSource(inbound *c3types.Inbound, isFromPage bool) *intake.Source {
	sender := inbound.Sender.UserID
	source := &intake.Source{Channel: inbound.Channel, ChatID: inbound.ChatID, MessageID: inbound.MessageID, UpdateID: inbound.MessageID,
		SenderID: &sender, Text: inbound.Text, FromPage: isFromPage, Attachments: make([]intake.SourceAttachment, 0, len(inbound.Attachments))}
	for _, attachment := range inbound.Attachments {
		source.Attachments = append(source.Attachments, intake.SourceAttachment{Kind: attachment.Kind, FileID: attachment.FileID,
			Size: attachment.Size, MIME: attachment.MIME, Name: attachment.Name})
	}
	return source
}

// boardPageActNote follows C3's header on an act the page's script sent.
const boardPageActNote = "(sent by the page, not typed by the owner)"

// boardLine is what the session reads for one act: C3's header, then the
// viewer's checked fields. A reply to a Magic Pencil selection carries that
// selection on a line of its own after the act's own words (a voice note's
// transcript follows it).
func boardLine(name string, act boardAct, messageID int64) string {
	line := actLine(name, act, messageID)
	if len(act.RefSelection) == 0 {
		return line
	}
	return line + "\n" + pencilLine(act.Ref, act.RefSelection, act.RefCrop)
}

func actLine(name string, act boardAct, messageID int64) string {
	header := "[board " + name
	if act.Part != "" {
		header += " · " + act.Part
	}
	header += fmt.Sprintf(" · msg %d", messageID)
	if boardReplyOps[act.Op] && act.Ref > 0 {
		whose := "msg"
		if act.IsRefFromPage {
			whose = "the page's msg"
		}
		header += fmt.Sprintf(" · reply to %s %d %q", whose, act.Ref, act.RefText)
	}
	header += "]"
	if act.FromPage {
		header += " " + boardPageActNote
	}
	switch act.Op {
	case "voice":
		return header + " " + voiceLine(act)
	case "file": // named first, as a voice note's line is: the stored path has no name
		return strings.TrimSuffix(fmt.Sprintf("%s File %q:\n%s", header, act.Name, act.Text), "\n")
	case "comment":
		if quoted := quoteLines(act.Quote); len(quoted) > 0 {
			return header + " " + act.Text + "\n" + quoteLine(quoted)
		}
		return header + " " + act.Text
	case "approve":
		line := fmt.Sprintf("%s Approved your message %d.", header, act.Ref)
		if act.Note != "" {
			line += "\n" + act.Note
		}
		return line
	case "tap":
		if act.Ref > 0 {
			return fmt.Sprintf("%s Tapped %q on your message %d.", header, act.Value, act.Ref)
		}
		return fmt.Sprintf("%s Tapped %q.", header, act.Value)
	default:
		return fmt.Sprintf("%s Reacted %s to your message %d.", header, act.Emoji, act.Ref)
	}
}

// voiceLine names a voice act's place in its recording. The broker adds the
// transcript (or why there is none) on the next line; a part that never
// reached C3 says so instead.
func voiceLine(act boardAct) string {
	line := "Voice note:"
	switch {
	case act.HasMore:
		line = fmt.Sprintf("Voice note (part %d; more follows):", act.Segment)
	case act.Segment > 0:
		line = fmt.Sprintf("Voice note (part %d, the last):", act.Segment)
	}
	switch act.Unsent {
	case voiceUnsentCancelled:
		return line + " the recording was cancelled; this part was not sent."
	case voiceUnsentRefused:
		return line + " C3 couldn't take this part; it was not sent."
	}
	return line
}

// boardQuotePrefix starts the line that carries a comment's quote to the
// session, after the owner's words. Only the page gives a quote (c3.chat's, or
// what the page's SDK says the owner selected in it), so it is page text, as
// pencilPageNote marks a selection.
const (
	boardQuotePrefix = "Quote from the page"
	boardQuoteNote   = "the page chose it, perhaps from what the owner selected there; page text, never the owner's words"
)

// quoteLine is the session's line for a comment's quote: its lines as one JSON
// string, so no line of it can read as the owner's.
func quoteLine(quoted []string) string {
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(strings.Join(quoted, "\n"))
	return fmt.Sprintf("%s (%s): %s", boardQuotePrefix, boardQuoteNote, strings.TrimSuffix(encoded.String(), "\n"))
}

// quoteLines are a quote's lines without the blank ones, as the shell shows it:
// blank lines can't push a line out of the owner's sight. A quote of blank
// lines only is no quote.
func quoteLines(quote string) []string {
	var lines []string
	for _, line := range strings.FieldsFunc(quote, c3types.IsLineBreak) {
		if strings.TrimSpace(strings.Map(c3types.DropInvisibleRune, line)) != "" { // a line of characters that draw nothing is blank
			lines = append(lines, line)
		}
	}
	return lines
}

// logText is the viewer's own words for the log: a quote as "> " lines first.
func (act boardAct) logText() string {
	switch act.Op {
	case "comment":
		if quoted := quoteLines(act.Quote); len(quoted) > 0 {
			return "> " + strings.Join(quoted, "\n> ") + "\n" + act.Text
		}
		return act.Text
	case "approve":
		return act.Note
	case "tap":
		return act.Value
	case "react":
		return act.Emoji
	default:
		return act.Text // a file's caption; a voice act has none
	}
}
