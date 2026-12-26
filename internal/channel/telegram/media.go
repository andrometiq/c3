package telegram

import (
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"unicode/utf16"

	"github.com/PaulSonOfLars/gotgbot/v2"

	"github.com/Andrometiq/c3/internal/c3types"
)

// errSlowUpload replaces the bare deadline error of a local file's upload.
var errSlowUpload = errors.New("the upload was not finished within the time limit — it is not known whether the file arrived (it may be too big for this connection); look in the chat before sending it again")

var sniffedMediaExtensions = map[string]string{
	"image/png":       ".png",
	"image/jpeg":      ".jpg",
	"image/webp":      ".webp",
	"image/gif":       ".gif",
	"application/pdf": ".pdf",
	"video/mp4":       ".mp4",
	"application/ogg": ".ogg",
	"audio/ogg":       ".ogg",
	"audio/mpeg":      ".mp3",
	"audio/wave":      ".wav",
	"audio/wav":       ".wav",
	"audio/x-wav":     ".wav",
}

// mediaUploadName chooses the multipart filename for a local file upload:
// prefers a sanitized explicit MediaItem.Name (so extensionless storage paths
// like board file_ids keep their real name/extension and never expose internal
// ids), falling back to filepath.Base(localPath) and appending a sniffed
// extension when none is present.
func mediaUploadName(itemName, localPath string, fh *os.File) (string, error) {
	name := ""
	if cleaned := strings.TrimSpace(itemName); cleaned != "" {
		base := filepath.Base(cleaned)
		hasControl := strings.IndexFunc(base, func(r rune) bool { return r < 0x20 || r == 0x7f }) >= 0
		if base != "" && base != "." && base != ".." && base != string(filepath.Separator) && !strings.ContainsAny(base, `/\`) && !hasControl {
			name = base
		}
	}
	if name == "" {
		name = filepath.Base(localPath)
	}
	if filepath.Ext(name) != "" || fh == nil {
		return name, nil
	}
	var head [512]byte
	n, _ := fh.Read(head[:])
	if _, err := fh.Seek(0, io.SeekStart); err != nil {
		return "", fmt.Errorf("telegram: rewind media file %s: %w", localPath, err)
	}
	if n > 0 {
		if ext := sniffedMediaExtensions[http.DetectContentType(head[:n])]; ext != "" {
			return name + ext, nil
		}
	}
	return name, nil
}

var htmlTag = regexp.MustCompile(`<[^>]*>`)

// captionUTF16Len counts a caption's length in UTF-16 code units — the unit
// Telegram measures caption length in (an astral rune is a surrogate pair = 2
// units). The caption-length policy is the gate's job; this is the in-channel
// last-resort guard.
func captionUTF16Len(s string) int {
	return len(utf16.Encode([]rune(s)))
}

// sendMedia sends ONE media item (one part = one item; album grouping is
// descoped in v1 — the gate emits one part per item). It dispatches by Kind to
// the matching Bot API send method, honoring the caption (markdown→HTML via the
// same converter as text), message_thread_id (TopicID), reply_parameters
// (ReplyTo), and spoiler where the kind supports it. Returns the sent
// message_id.
//
// Source resolution (single-host invariant): a non-empty Path is a local file
// on the shared host (opened + uploaded as multipart); otherwise a non-empty URL
// is passed to Telegram for server-side fetch. Path takes precedence when both
// are set.
//
// Validation (impure — correct in the channel, not the pure gate): for a Path
// item we os.Stat the file (clear error if missing) and reject if it exceeds
// MaxSendBytes (50 MiB). A URL's size is unknowable pre-send, so we rely on
// Telegram's own rejection surfaced as the send error.
func (c *Channel) sendMedia(args c3types.ReplyArgs, item c3types.MediaItem) (int64, error) {
	if item.Path == "" && item.URL == "" {
		return 0, errors.New("telegram: media item has neither path nor url")
	}

	// Resolve the file source + validate a local Path (existence + size).
	var src gotgbot.InputFileOrString
	var fh *os.File
	if item.Path != "" {
		stat := func() (os.FileInfo, error) { return os.Stat(item.Path) }
		if item.File() != nil {
			stat = item.File().Stat
		}
		info, err := stat()
		if err != nil {
			if os.IsNotExist(err) {
				return 0, fmt.Errorf("telegram: media file not found: %s", item.Path)
			}
			return 0, fmt.Errorf("telegram: stat media file %s: %w", item.Path, err)
		}
		if info.IsDir() {
			return 0, fmt.Errorf("telegram: media path is a directory, not a file: %s", item.Path)
		}
		if info.Size() > maxSendBytes {
			return 0, fmt.Errorf("telegram: media file too large: %s is %d bytes, over the %d-byte (50 MiB) send limit",
				item.Path, info.Size(), int64(maxSendBytes))
		}
		if fh = item.File(); fh == nil {
			if fh, err = os.Open(item.Path); err != nil {
				return 0, fmt.Errorf("telegram: open media file %s: %w", item.Path, err)
			}
			defer fh.Close()
		}
		uploadName, err := mediaUploadName(item.Name, item.Path, fh)
		if err != nil {
			return 0, err
		}
		src = gotgbot.InputFileByReader(uploadName, io.LimitReader(fh, maxSendBytes)) // it can have grown since
	} else {
		src = gotgbot.InputFileByURL(item.URL)
	}

	// Caption: convert markdown→HTML the same way text replies do. Telegram's
	// limit is on what the reader sees: it counts after reading the tags. (v1: no
	// gate trim+follow-up; a clear actionable rejection is the behavior.)
	caption := item.Caption
	captionText := caption
	visible := caption
	parseMode := ""
	if caption != "" {
		convertMd := args.Markup == c3types.MarkupMarkdown || args.Markup == ""
		useHTML := convertMd || args.Markup == c3types.MarkupNative
		if convertMd {
			captionText = mdToTelegramHTML(caption)
		}
		if useHTML {
			parseMode = "HTML"
			visible = html.UnescapeString(htmlTag.ReplaceAllString(captionText, ""))
		}
	}
	if n := captionUTF16Len(visible); n > maxCaptionRunes {
		return 0, fmt.Errorf("telegram: caption is %d chars, over the %d-char caption limit — shorten it or send the text as a separate message",
			n, maxCaptionRunes)
	}

	// Inline keyboard (P7). The gate rides any kept Buttons on the FIRST emitted
	// part, which may be this media part (e.g. a media reply with no text). Build
	// the Telegram markup here too so buttons on a media reply aren't silently
	// dropped; a limit breach is a clear error (no send), matching the text path.
	var markup *gotgbot.InlineKeyboardMarkup
	if len(args.Buttons) > 0 {
		m, err := buildInlineKeyboard(args.Buttons)
		if err != nil {
			return 0, err
		}
		markup = m
	}

	var send func() (*gotgbot.Message, error)
	switch item.Kind {
	case c3types.MediaPhoto:
		opts := &gotgbot.SendPhotoOpts{
			Caption:         captionText,
			ParseMode:       parseMode,
			HasSpoiler:      item.Spoiler,
			RequestOpts:     c.requestOptsFor("sendPhoto"),
			MessageThreadId: threadID(args.TopicID),
			ReplyParameters: replyParams(args.ReplyTo),
		}
		if markup != nil {
			opts.ReplyMarkup = markup
		}
		send = func() (*gotgbot.Message, error) { return c.bot.SendPhoto(args.ChatID, src, opts) }
	case c3types.MediaFile:
		opts := &gotgbot.SendDocumentOpts{
			Caption:         captionText,
			ParseMode:       parseMode,
			RequestOpts:     c.requestOptsFor("sendDocument"),
			MessageThreadId: threadID(args.TopicID),
			ReplyParameters: replyParams(args.ReplyTo),
		}
		if markup != nil {
			opts.ReplyMarkup = markup
		}
		send = func() (*gotgbot.Message, error) { return c.bot.SendDocument(args.ChatID, src, opts) }
	case c3types.MediaVideo:
		opts := &gotgbot.SendVideoOpts{
			Caption:    captionText,
			ParseMode:  parseMode,
			HasSpoiler: item.Spoiler,
			// Hint that the upload is progressive-playback friendly so clients
			// can start playing before the full file downloads. Duration/size
			// metadata is not plumbed through MediaItem yet (deferred).
			SupportsStreaming: true,
			RequestOpts:       c.requestOptsFor("sendVideo"),
			MessageThreadId:   threadID(args.TopicID),
			ReplyParameters:   replyParams(args.ReplyTo),
		}
		if markup != nil {
			opts.ReplyMarkup = markup
		}
		send = func() (*gotgbot.Message, error) { return c.bot.SendVideo(args.ChatID, src, opts) }
	case c3types.MediaAudio:
		opts := &gotgbot.SendAudioOpts{
			Caption:         captionText,
			ParseMode:       parseMode,
			RequestOpts:     c.requestOptsFor("sendAudio"),
			MessageThreadId: threadID(args.TopicID),
			ReplyParameters: replyParams(args.ReplyTo),
		}
		if markup != nil {
			opts.ReplyMarkup = markup
		}
		send = func() (*gotgbot.Message, error) { return c.bot.SendAudio(args.ChatID, src, opts) }
	case c3types.MediaVoice:
		opts := &gotgbot.SendVoiceOpts{
			Caption:         captionText,
			ParseMode:       parseMode,
			RequestOpts:     c.requestOptsFor("sendVoice"),
			MessageThreadId: threadID(args.TopicID),
			ReplyParameters: replyParams(args.ReplyTo),
		}
		if markup != nil {
			opts.ReplyMarkup = markup
		}
		send = func() (*gotgbot.Message, error) { return c.bot.SendVoice(args.ChatID, src, opts) }
	case c3types.MediaAnimation:
		opts := &gotgbot.SendAnimationOpts{
			Caption:         captionText,
			ParseMode:       parseMode,
			HasSpoiler:      item.Spoiler,
			RequestOpts:     c.requestOptsFor("sendAnimation"),
			MessageThreadId: threadID(args.TopicID),
			ReplyParameters: replyParams(args.ReplyTo),
		}
		if markup != nil {
			opts.ReplyMarkup = markup
		}
		send = func() (*gotgbot.Message, error) { return c.bot.SendAnimation(args.ChatID, src, opts) }
	default:
		return 0, fmt.Errorf("telegram: unsupported media kind %q", string(item.Kind))
	}

	upload := send
	send = func() (*gotgbot.Message, error) {
		msg, err := upload()
		if isNoAnswerInTime(c.ctx, err) {
			if fh != nil {
				err = errSlowUpload
			} else {
				err = uncertainSendErr(c.ctx, "message", err)
			}
		}
		return msg, err
	}
	return c.post(c.ctx, args, "send "+string(item.Kind), send)
}

// threadID maps a *int64 TopicID into the int64 the gotgbot opts expect (0 = no
// thread, the same zero-value gotgbot treats as "omit").
func threadID(topicID *int64) int64 {
	if topicID == nil {
		return 0
	}
	return *topicID
}

// replyParams builds gotgbot ReplyParameters from a *int64 ReplyTo, or nil.
func replyParams(replyTo *int64) *gotgbot.ReplyParameters {
	if replyTo == nil {
		return nil
	}
	return &gotgbot.ReplyParameters{
		MessageId:                *replyTo,
		AllowSendingWithoutReply: true,
	}
}
