package telegram

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/PaulSonOfLars/gotgbot/v2"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/capability"
	"github.com/Andrometiq/c3/internal/channel"
)

// SendReply sends ONE Telegram part and returns its message_id. A part carries
// AT MOST ONE of {text, a single media item, a poll} — the pure capability.Gate
// splits a logical reply into such parts and dispatch sends one part per call.
// Honors message_thread_id when args.TopicID is non-nil and reply_parameters
// when args.ReplyTo is non-nil.
//
// Part-by-content dispatch (P3):
//   - args.Poll != nil → send a poll (sendPoll).
//   - len(args.Media) == 1 → send that one media item by Kind (sendMedia).
//   - else → send args.Text as a single text message (the path below).
//
// Chunking is NOT done here. The gate splits a long logical reply into parts
// that each fit Telegram's limit — SendReply sends one. This removes, by
// construction, the prior silent-success-on-chunk-k>0 bug where a failed Nth
// chunk logged, broke the loop, and returned success.
//
// Markup mapping (channel-neutral intent → Telegram wire):
//   - MarkupMarkdown OR "" (empty/zero value = the MARKDOWN DEFAULT): run
//     mdToTelegramHTML, send parse_mode=HTML. Broker-internal callers (welcome,
//     fallback, ping) construct ReplyArgs WITHOUT setting Markup and rely on the
//     empty value meaning auto-convert; without this their markdown would render
//     as literal characters.
//   - MarkupNative: send the text as-is (pre-formed HTML), parse_mode=HTML.
//   - MarkupNone: plain text, no parse_mode.
func (c *Channel) SendReply(args c3types.ReplyArgs) (int64, error) {
	if c.bot == nil {
		return 0, errors.New("telegram: channel not started")
	}
	// A part carries at most one of {poll, single media item, text}.
	if args.Poll != nil {
		return c.sendPoll(args)
	}
	if len(args.Media) == 1 {
		return c.sendMedia(args, args.Media[0])
	}
	if len(args.Media) > 1 {
		// The gate emits one media item per part; >1 here means a caller bypassed
		// the gate. Fail loudly rather than silently send only the first.
		return 0, fmt.Errorf("telegram: SendReply got %d media items in one part — the gate emits one item per part", len(args.Media))
	}

	// Native rich-message table route (Bot API 10.1 sendRichMessage), gated on the
	// richTablesEnabled switch (now ENABLED). When the reply is rich-eligible (a
	// detected GFM table within caps on a markdown reply), send the WHOLE reply as
	// native markdown so Telegram renders real tables. Fall through to the
	// monospace/plaintext path only on a typed rejection that proves nothing was
	// sent: 400 (format) or 404 (a self-hosted Bot API server without the
	// method). Any other failure may have posted the message, so it is returned,
	// not resent.
	// A long reply takes the same way without a table, to stay one message.
	// sendRichMessage has no link_preview_options, so replies with disabled
	// previews use sendMessage.
	markup, err := buildInlineKeyboard(args.Buttons)
	if err != nil {
		return 0, err
	}
	if capability.FitsRich(c.Capabilities(), args) {
		id, err := c.sendRich(args)
		if err == nil {
			return id, nil
		}
		var tg *gotgbot.TelegramError
		if !errors.As(err, &tg) || (tg.Code != 400 && tg.Code != 404) {
			c.feedOutboundFailure(err, "SendReply rich send error")
			return 0, c.scrubToken(uncertainSendErr(c.ctx, "message", err))
		}
		c.logf("telegram: sendRichMessage rejected, sending it another way: %v", err)
		args.Text = unfolded(args.Text)
		if len(utf16.Encode([]rune(args.Text))) > maxMessageRunesSource {
			return c.sendInParts(args)
		}
	}

	// Empty/zero-value Markup is the MARKDOWN DEFAULT (see doc comment).
	convertMd := args.Markup == c3types.MarkupMarkdown || args.Markup == ""
	useHTML := convertMd || args.Markup == c3types.MarkupNative

	text := args.Text
	opts := &gotgbot.SendMessageOpts{}
	if args.DisableLinkPreview {
		opts.LinkPreviewOptions = &gotgbot.LinkPreviewOptions{IsDisabled: true}
	}
	if args.TopicID != nil {
		opts.MessageThreadId = *args.TopicID
	}
	if convertMd {
		text = mdToTelegramHTML(text)
	}
	if useHTML {
		opts.ParseMode = "HTML"
	}
	if args.ReplyTo != nil {
		opts.ReplyParameters = &gotgbot.ReplyParameters{
			MessageId:                *args.ReplyTo,
			AllowSendingWithoutReply: true,
		}
	}
	// Inline keyboard (P7). The gate has already dropped buttons on a channel
	// that does not advertise InlineKeyboards, so reaching here means the
	// keyboard is intended; build the Telegram markup and enforce the Telegram-
	// specific limits (callback_data 1-64 bytes, max rows/buttons-per-row). A
	// limit breach is a clear error (no send), not a silent drop.
	if len(args.Buttons) > 0 {
		opts.ReplyMarkup = markup
	}
	opts.RequestOpts = c.requestOptsFor("sendMessage")
	return c.post(c.ctx, args, "SendMessage", func() (*gotgbot.Message, error) {
		msg, err := c.bot.SendMessage(args.ChatID, text, opts)
		if err != nil && convertMd && (isParseEntityError(err) || isTooLong(err)) {
			// Plaintext fallback (per the predecessor bot's bot/delivery.send.ts pattern). Our
			// markdown converter occasionally produces malformed HTML for
			// pathological input; re-send the ORIGINAL text as plain text rather
			// than dropping the message.
			// And a table drawn with spaces can be longer than its source.
			c.logf("telegram: HTML refused, retrying as plaintext: %v", err)
			plainOpts := *opts
			plainOpts.ParseMode = ""
			msg, err = c.bot.SendMessage(args.ChatID, args.Text, &plainOpts)
		}
		return msg, uncertainSendErr(c.ctx, "message", err)
	})
}

// call makes one Bot API call to a chat. Every send goes through here: it waits
// for the chat's turn and hands Telegram's answer to the token breaker, the
// pause and the health signal. Its error is raw, for a caller that must see what
// kind it is; scrubToken it before it leaves the package.
func (c *Channel) call(ctx context.Context, chatID int64, what string, do func() error) error {
	if err := c.rate.Wait(ctx, chatID); err != nil {
		return fmt.Errorf("telegram: rate-wait: %w", err)
	}
	if err := do(); err != nil {
		c.recordOutboundErr(chatID, err)
		return fmt.Errorf("telegram: %s: %w", what, err)
	}
	c.recordOutboundSuccess()
	return nil
}

// send is call for whatever is not tried again: a failure counts as one sign
// that Telegram can't be reached. Not when ctx ended meanwhile, which is the
// caller's doing, nor for a slow upload, which says nothing about Telegram.
func (c *Channel) send(ctx context.Context, chatID int64, what string, do func() error) error {
	return c.scrubToken(c.call(ctx, chatID, what, func() error {
		err := do()
		if err != nil && ctx.Err() == nil && err != errSlowUpload {
			c.feedOutboundFailure(err, what+" failed")
		}
		return err
	}))
}

// post is send for a new message, and remembers its topic.
func (c *Channel) post(ctx context.Context, args c3types.ReplyArgs, what string, do func() (*gotgbot.Message, error)) (int64, error) {
	var msg *gotgbot.Message
	if err := c.send(ctx, args.ChatID, what, func() (err error) { msg, err = do(); return err }); err != nil {
		return 0, markRefused(err)
	}
	c.topics.record(args.ChatID, msg.MessageId, args.TopicID)
	return msg.MessageId, nil
}

// sendInParts sends a text that Telegram refused as one rich message as the gate
// would have split it without that. The id is the first part's, also with an
// error when that part has arrived.
func (c *Channel) sendInParts(args c3types.ReplyArgs) (first int64, err error) {
	caps := c.Capabilities()
	caps.MaxRichChars = 0
	parts, _, _, err := capability.Gate(caps, args)
	if err != nil {
		return 0, err
	}
	for i, part := range parts {
		id, err := c.SendReply(part)
		if err != nil {
			return first, fmt.Errorf("sent %d of %d parts: %w", i, len(parts), err)
		}
		if i == 0 {
			first = id
		}
	}
	return first, nil
}

// isParseEntityError returns whether a SendMessage error indicates Telegram
// rejected the entities we sent (malformed HTML or MarkdownV2). On these we
// retry plain-text rather than drop the message — pattern from a prior
// TypeScript Telegram bot's extensions/telegram/src/bot/delivery.send.ts
// (sub-agent research 2026-05-09). Only a typed 400 qualifies: the matching
// text on a 5xx or an untyped error proves nothing about whether it was sent.
func isParseEntityError(err error) bool {
	var tg *gotgbot.TelegramError
	if !errors.As(err, &tg) || tg.Code != 400 {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "can't parse entities") ||
		strings.Contains(s, "parse entities") ||
		strings.Contains(s, "find end of the entity") ||
		strings.Contains(s, "Bad Request: can't parse")
}

// isTooLong reports that Telegram refused a message for its length.
func isTooLong(err error) bool {
	var tg *gotgbot.TelegramError
	if !errors.As(err, &tg) || tg.Code != 400 {
		return false
	}
	said := strings.ToLower(tg.Description)
	return strings.Contains(said, "message is too long") || strings.Contains(said, "message_too_long") // the second for edits
}

// buildInlineKeyboard converts the channel-neutral [][]c3types.Button (rows of
// buttons) into a gotgbot.InlineKeyboardMarkup and enforces the Telegram-
// specific limits that belong in this package (the no-leak rule): each button
// needs a non-empty Text and EXACTLY ONE of Data (a callback button) or URL (a
// link button); callback_data must be 1-64 BYTES; and the keyboard shape stays
// within the conservative row / per-row caps. Any breach returns a clear,
// actionable error so the agent learns precisely what was wrong instead of
// getting an opaque Telegram 400. Returns a *InlineKeyboardMarkup (the gotgbot
// ReplyMarkup) on success.
func buildInlineKeyboard(rows [][]c3types.Button) (*gotgbot.InlineKeyboardMarkup, error) {
	if len(rows) > maxKeyboardRows {
		return nil, fmt.Errorf("telegram: too many keyboard rows (%d > %d)", len(rows), maxKeyboardRows)
	}
	kb := make([][]gotgbot.InlineKeyboardButton, 0, len(rows))
	for ri, row := range rows {
		// An empty row (`[]`) is rejected, not silently dropped: Telegram 400s on
		// an empty keyboard row. A clear error tells the agent precisely which row.
		if len(row) == 0 {
			return nil, fmt.Errorf("telegram: buttons row %d is empty", ri+1)
		}
		if len(row) > maxButtonsPerRow {
			return nil, fmt.Errorf("telegram: too many buttons in row %d (%d > %d)", ri+1, len(row), maxButtonsPerRow)
		}
		outRow := make([]gotgbot.InlineKeyboardButton, 0, len(row))
		for bi, b := range row {
			if b.Text == "" {
				return nil, fmt.Errorf("telegram: button at row %d position %d has no text", ri+1, bi+1)
			}
			hasData := b.Data != ""
			hasURL := b.URL != ""
			if hasData == hasURL {
				return nil, fmt.Errorf("telegram: button %q must set EXACTLY ONE of data (callback) or url (link)", b.Text)
			}
			btn := gotgbot.InlineKeyboardButton{Text: b.Text}
			if hasData {
				if n := len(b.Data); n > maxCallbackDataBytes {
					return nil, fmt.Errorf("telegram: button %q callback data is %d bytes, over the %d-byte limit — keep it short",
						b.Text, n, maxCallbackDataBytes)
				}
				btn.CallbackData = b.Data
			} else {
				btn.Url = b.URL
			}
			outRow = append(outRow, btn)
		}
		kb = append(kb, outRow)
	}
	return &gotgbot.InlineKeyboardMarkup{InlineKeyboard: kb}, nil
}

// SendTyping shows the typing indicator (spec §7.1), unless the chat's messages
// may need the slot: several agents at work would soon use up all of them.
func (c *Channel) SendTyping(chatID int64, threadID *int64) error {
	if c.rate.isShort(chatID) {
		return nil
	}
	return c.sendTyping(chatID, threadID)
}

// sendTyping is also the validate_topic primitive (spec §6 — sending a typing
// action with a thread_id implicitly validates the thread exists).
func (c *Channel) sendTyping(chatID int64, threadID *int64) error {
	if c.bot == nil {
		return errors.New("telegram: channel not started")
	}
	opts := &gotgbot.SendChatActionOpts{
		RequestOpts: c.requestOptsFor("sendChatAction"),
	}
	if threadID != nil {
		opts.MessageThreadId = *threadID
	}
	// A typing signal that comes late says nothing, and the topic's worker would
	// be stuck behind it.
	if left := c.rate.pauseLeft(chatID); left > 0 {
		return fmt.Errorf("telegram: rate-wait: %w", pausedError{left})
	}
	// call and not send: the signal comes again every few seconds, so one short
	// hiccup would count twice and read as "Telegram is down".
	return c.scrubToken(c.call(c.ctx, chatID, "SendChatAction", func() error {
		_, err := c.bot.SendChatAction(chatID, "typing", opts)
		return err
	}))
}

const (
	defaultCardEditRetryDelay = 5 * time.Second
	maxPendingCardEditRetries = 32
)

type cardRetry struct {
	cancel context.CancelFunc
}

// isNoAnswerInTime reports whether a Bot API call timed out after request bytes
// may have reached Telegram (excluding connection-setup, dial, and DNS errors,
// typed Telegram responses, and cancelled contexts).
func isNoAnswerInTime(ctx context.Context, err error) bool {
	if err == nil || (ctx != nil && ctx.Err() != nil) || isSetupError(err) {
		return false
	}
	var tg *gotgbot.TelegramError
	var dnsErr *net.DNSError
	var opErr *net.OpError
	if errors.As(err, &tg) || errors.As(err, &dnsErr) || (errors.As(err, &opErr) && opErr.Op == "dial") {
		return false
	}
	var timeout interface{ Timeout() bool }
	return errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &timeout) && timeout.Timeout())
}

// uncertainSendErr wraps a no-answer-in-time error on replies, edits, and files
// so the caller knows arrival is uncertain and should check the chat instead of
// resending a duplicate.
func uncertainSendErr(ctx context.Context, what string, err error) error {
	if !isNoAnswerInTime(ctx, err) {
		return err
	}
	return fmt.Errorf("no answer from Telegram in time — it is not known whether the %s arrived; look in the chat before sending again: %w", what, err)
}

func isMessageNotModified(err error) bool {
	var tg *gotgbot.TelegramError
	return errors.As(err, &tg) && tg.Code == 400 && strings.Contains(tg.Description, "not modified")
}

func (c *Channel) cardEditRetryWait(err error) (time.Duration, bool) {
	if err == nil || c.ctx == nil || c.ctx.Err() != nil {
		return 0, false
	}
	delay := c.cardEditRetryDelay
	if delay <= 0 {
		delay = defaultCardEditRetryDelay
	}
	class, retryAfter := classifyError(err)
	switch class {
	case errClassTransient:
		return delay, true
	case errClassRateLimited:
		wait := delay
		if retryAfter > 0 {
			if ra := time.Duration(retryAfter) * time.Second; ra > wait {
				wait = ra
			}
		}
		if wait > time.Minute {
			wait = time.Minute
		}
		return wait, true
	default:
		return 0, false
	}
}

func (c *Channel) cancelCardEditRetry(chatID, messageID int64) {
	key := seamKey{chatID: chatID, msgID: messageID}
	c.cardRetryMu.Lock()
	if entry, ok := c.cardRetries[key]; ok {
		entry.cancel()
		delete(c.cardRetries, key)
	}
	c.cardRetryMu.Unlock()
}

func (c *Channel) scheduleCardEditRetry(args c3types.EditArgs, wait time.Duration) {
	if c.ctx == nil || c.ctx.Err() != nil {
		return
	}
	key := seamKey{chatID: args.ChatID, msgID: args.MessageID}
	c.cardRetryMu.Lock()
	if c.cardRetryStopped {
		c.cardRetryMu.Unlock()
		return
	}
	if c.cardRetries == nil {
		c.cardRetries = map[seamKey]*cardRetry{}
	}
	if prev, ok := c.cardRetries[key]; ok {
		prev.cancel()
		delete(c.cardRetries, key)
	}
	if len(c.cardRetries) >= maxPendingCardEditRetries {
		c.cardRetryMu.Unlock()
		return
	}
	retryCtx, cancel := context.WithCancel(c.ctx)
	entry := &cardRetry{cancel: cancel}
	c.cardRetries[key] = entry
	c.cardRetryWG.Add(1)
	c.cardRetryMu.Unlock()

	retryArgs := args
	go func() {
		defer c.cardRetryWG.Done()
		defer func() {
			cancel()
			c.cardRetryMu.Lock()
			if c.cardRetries[key] == entry {
				delete(c.cardRetries, key)
			}
			c.cardRetryMu.Unlock()
		}()
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-retryCtx.Done():
			return
		case <-timer.C:
		}
		if _, err := c.editMessageOnce(retryCtx, retryArgs); err != nil && retryCtx.Err() == nil && !isMessageNotModified(err) {
			if c.host != nil {
				c.logf("telegram: card edit retry failed chat=%d msg=%d: %v", retryArgs.ChatID, retryArgs.MessageID, err)
			}
		}
	}()
}

func (c *Channel) stopCardEditRetries() {
	c.cardRetryMu.Lock()
	c.cardRetryStopped = true
	for key, entry := range c.cardRetries {
		entry.cancel()
		delete(c.cardRetries, key)
	}
	c.cardRetryMu.Unlock()
	c.cardRetryWG.Wait()
}

// EditMessage edits a previously-sent message's text. Used by the
// edit_progress tool (spec §7.2) and by the broker's placeholder lifecycle.
//
// Markup mapping (P2b — the converter is now wired into edits, so an edited
// message renders rich just like a reply; today EditMessage did not convert at
// all). Same rule as SendReply:
//   - MarkupMarkdown OR "" (empty/zero value = the MARKDOWN DEFAULT): run
//     mdToTelegramHTML, send parse_mode=HTML. Broker-internal callers that build
//     EditArgs WITHOUT setting Markup rely on the empty value meaning
//     auto-convert; without this their markdown would render as literal chars.
//   - MarkupNative: send the text as-is (pre-formed HTML), parse_mode=HTML.
//   - MarkupNone: plain text, no parse_mode.
//
// Plaintext fallback on a parse error mirrors SendReply: a malformed-HTML edit
// is retried as the original plain text rather than dropped.
func (c *Channel) EditMessage(args c3types.EditArgs) (*c3types.EditResult, error) {
	if c.bot == nil {
		return nil, errors.New("telegram: channel not started")
	}
	c.cancelCardEditRetry(args.ChatID, args.MessageID)
	ctx := c.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	res, err := c.editMessageOnce(ctx, args)
	if err != nil && args.Buttons != nil && len(args.Buttons) == 0 {
		// Approval and question cards clear their buttons with a non-nil empty slice.
		// Keep returning err so the caller logs the failure, and try once more later.
		if wait, ok := c.cardEditRetryWait(err); ok {
			c.scheduleCardEditRetry(args, wait)
		}
	}
	return res, err
}

func (c *Channel) editMessageOnce(ctx context.Context, args c3types.EditArgs) (*c3types.EditResult, error) {
	// What SendReply would send as a rich message stays one when it is edited.
	if capability.FitsRich(c.Capabilities(), c3types.Outbound{Text: args.Text, Markup: args.Markup, DisableLinkPreview: args.DisableLinkPreview}) {
		err := c.editRich(ctx, args)
		if err == nil {
			return &c3types.EditResult{MessageID: args.MessageID}, nil
		}
		var tg *gotgbot.TelegramError
		if !errors.As(err, &tg) || (tg.Code != 400 && tg.Code != 404) || strings.Contains(tg.Description, "not modified") {
			if ctx.Err() == nil {
				c.feedOutboundFailure(err, "rich edit failed")
			}
			return nil, c.scrubToken(uncertainSendErr(ctx, "message edit", err))
		}
		c.logf("telegram: rich edit rejected, sending it another way: %v", err)
		args.Text = unfolded(args.Text)
	}

	convertMd := args.Markup == c3types.MarkupMarkdown || args.Markup == ""
	useHTML := convertMd || args.Markup == c3types.MarkupNative

	text := args.Text
	opts := &gotgbot.EditMessageTextOpts{
		ChatId:      args.ChatID,
		MessageId:   args.MessageID,
		RequestOpts: c.requestOptsFor("editMessageText"),
	}
	if args.DisableLinkPreview {
		opts.LinkPreviewOptions = &gotgbot.LinkPreviewOptions{IsDisabled: true}
	}
	if convertMd {
		text = mdToTelegramHTML(text)
	}
	if useHTML {
		opts.ParseMode = "HTML"
	}
	// Inline keyboard (Phase 1 ask round-trip). A non-nil args.Buttons sets the
	// message's reply markup; a non-nil EMPTY keyboard CLEARS it (Telegram removes
	// the keyboard when sent an empty inline_keyboard). A nil args.Buttons leaves
	// the existing keyboard untouched, so pre-existing edit callers (edit_progress
	// / placeholder lifecycle) keep their byte-identical behavior. Reuses
	// buildInlineKeyboard so the same callback_data/shape limits apply.
	if args.Buttons != nil {
		markup, err := buildInlineKeyboard(args.Buttons)
		if err != nil {
			return nil, err
		}
		// EditMessageTextOpts.ReplyMarkup is a concrete InlineKeyboardMarkup value
		// (unlike SendMessageOpts' ReplyMarkup interface), so dereference. An empty
		// InlineKeyboard slice serializes as `{"inline_keyboard":[]}`, which Telegram
		// treats as "remove the keyboard".
		opts.ReplyMarkup = *markup
	}
	if err := c.send(ctx, args.ChatID, "EditMessageText", func() error {
		_, _, err := c.bot.EditMessageTextWithContext(ctx, text, opts)
		if err != nil && convertMd && (isParseEntityError(err) || isTooLong(err)) {
			c.logf("telegram: HTML parse error on edit, retrying as plaintext: %v", err)
			plainOpts := *opts
			plainOpts.ParseMode = ""
			_, _, err = c.bot.EditMessageTextWithContext(ctx, args.Text, &plainOpts)
		}
		if err != nil && args.Buttons != nil && len(args.Buttons) == 0 && (isTooLong(err) || isParseEntityError(err)) {
			// Text edit was refused for length or markup; still clear the card's buttons.
			if _, _, clearErr := c.bot.EditMessageReplyMarkupWithContext(ctx, &gotgbot.EditMessageReplyMarkupOpts{
				ChatId:      args.ChatID,
				MessageId:   args.MessageID,
				ReplyMarkup: gotgbot.InlineKeyboardMarkup{InlineKeyboard: [][]gotgbot.InlineKeyboardButton{}},
				RequestOpts: c.requestOptsFor("editMessageReplyMarkup"),
			}); clearErr != nil && !isMessageNotModified(clearErr) {
				c.logf("telegram: clear card buttons failed chat=%d msg=%d: %v", args.ChatID, args.MessageID, clearErr)
			}
		}
		return uncertainSendErr(ctx, "message edit", err)
	}); err != nil {
		return nil, err
	}
	return &c3types.EditResult{MessageID: args.MessageID}, nil
}

// allowedReactionEmoji is Telegram's fixed set of standard reaction emoji
// accepted by setMessageReaction (ReactionTypeEmoji). Anything outside this set
// is rejected by the API with a raw 400; we pre-validate so the agent gets a
// clear, actionable error instead. Sourced verbatim from the documented list on
// ReactionTypeEmoji.Emoji (gotgbot gen_types.go; https://core.telegram.org/bots/api#reactiontypeemoji).
// This is a Telegram-specific fact and intentionally lives in this package only.
var allowedReactionEmoji = map[string]struct{}{
	"👍": {}, "👎": {}, "❤": {}, "🔥": {}, "🥰": {}, "👏": {}, "😁": {}, "🤔": {},
	"🤯": {}, "😱": {}, "🤬": {}, "😢": {}, "🎉": {}, "🤩": {}, "🤮": {}, "💩": {},
	"🙏": {}, "👌": {}, "🕊": {}, "🤡": {}, "🥱": {}, "🥴": {}, "😍": {}, "🐳": {},
	"❤‍🔥": {}, "🌚": {}, "🌭": {}, "💯": {}, "🤣": {}, "⚡": {}, "🍌": {}, "🏆": {},
	"💔": {}, "🤨": {}, "😐": {}, "🍓": {}, "🍾": {}, "💋": {}, "🖕": {}, "😈": {},
	"😴": {}, "😭": {}, "🤓": {}, "👻": {}, "👨‍💻": {}, "👀": {}, "🎃": {}, "🙈": {},
	"😇": {}, "😨": {}, "🤝": {}, "✍": {}, "🤗": {}, "🫡": {}, "🎅": {}, "🎄": {},
	"☃": {}, "💅": {}, "🤪": {}, "🗿": {}, "🆒": {}, "💘": {}, "🙉": {}, "🦄": {},
	"😘": {}, "💊": {}, "🙊": {}, "😎": {}, "👾": {}, "🤷‍♂": {}, "🤷": {}, "🤷‍♀": {},
	"😡": {},
}

// React sets a single-emoji reaction on a message.
func (c *Channel) React(args c3types.ReactArgs) error {
	if c.bot == nil {
		return errors.New("telegram: channel not started")
	}
	if _, ok := allowedReactionEmoji[args.Emoji]; !ok {
		return fmt.Errorf("telegram: unsupported reaction emoji %q; Telegram allows only its fixed standard set (👍 👎 ❤ 🔥 🥰 👏 😁 🤔 … 😡 — see https://core.telegram.org/bots/api#reactiontypeemoji)", args.Emoji)
	}
	opts := &gotgbot.SetMessageReactionOpts{
		Reaction: []gotgbot.ReactionType{
			gotgbot.ReactionTypeEmoji{Emoji: args.Emoji},
		},
		RequestOpts: c.requestOptsFor("setMessageReaction"),
	}
	return c.send(c.ctx, args.ChatID, "SetMessageReaction", func() error {
		// Self-arm BEFORE the call (2026-07-27 incident, Issue B). C3's own reaction
		// is the most common trigger for the phantom edited_message this suppressor
		// exists for, and it is the one case where C3 knows the (chat, message_id)
		// in advance — so it says so instead of waiting to recognize the echo from a
		// baseline it may not have. Arming after the call would race the update.
		var armGen uint64
		if c.editSupp != nil {
			armGen = c.editSupp.armReact(args.ChatID, args.MessageID)
		}
		_, err := c.bot.SetMessageReaction(args.ChatID, args.MessageID, opts)
		if err != nil && c.editSupp != nil {
			// Telegram never applied the reaction, so no echo is coming. Withdraw
			// the arm — left standing it would be spent on the next genuine edit
			// within the window, dropping a real correction to pay for a reaction
			// that never happened.
			c.editSupp.disarmReact(args.ChatID, args.MessageID, armGen)
		}
		return err
	})
}

// getFileTooBigDesc is the description Telegram returns from getFile for a file
// above the bot download ceiling: {"ok":false,"error_code":400,"description":
// "Bad Request: file is too big"}. Observed live 2026-07-27 on a 21,226,288-byte
// voice note, and documented at https://core.telegram.org/bots/api#getfile —
// "For the moment, bots can download files of up to 20MB in size."
const getFileTooBigDesc = "file is too big"

// getFileErr classifies a getFile failure. The SIZE case gets its own sentinel
// (channel.ErrAttachmentTooLarge) because it is categorically different from
// every other fetch failure: it is permanent, no C3 path can retry around it,
// and the only fix is on the sender's side. Callers above this package read the
// sentinel, not the wording.
//
// It states NO limit of its own. The bot server is the only authority on what it
// will hand over — api.telegram.org's number is not the Bot API's, a self-hosted
// server has none, and either can change — so the server's own refusal is quoted
// and nothing is invented around it. The description is token-redacted before it
// is quoted, and the sentinel is wrapped in rather than scrubbed through
// (scrubToken deliberately does not wrap, which would destroy errors.Is).
func (c *Channel) getFileErr(err error) error {
	desc := redactToken(err.Error(), c.cfg.BotToken)
	if strings.Contains(desc, getFileTooBigDesc) {
		return fmt.Errorf("telegram: the bot server refused to download this file — %s: %w",
			desc, channel.ErrAttachmentTooLarge)
	}
	return c.scrubTokenf("telegram: GetFile: %w", err)
}

// voiceFetchBudget bounds one voice fetch, getFile and body together. It is a
// transfer policy, not a size limit: it carries 20 MB at about 115 KB/s, and a
// slower transfer fails as transient and is retried later. A var only so tests
// can shorten it.
var voiceFetchBudget = 180 * time.Second

// copyCachedVoice copies a retained inbox file into an attempt file. A var only
// so a test can remove the source between lookup and copy.
var copyCachedVoice = channel.CopyToTemp

// voiceTempPattern names a voice attempt file. The .oga suffix keeps the name
// and audio type STT providers have always seen.
const voiceTempPattern = "voice-*.oga"

// FetchVoice is the broker's single voice input path. It returns a fresh
// attempt-owned file holding fileID's audio, which the caller must remove. A
// copy of the STT inbox's retained file is used when one exists (never a link,
// and the retained file is not touched); otherwise the audio is fetched over the
// channel's own transport within voiceFetchBudget, bounded also by ctx.
//
// Errors are classified on the raw error, then token-redacted: a size refusal
// carries channel.ErrAttachmentTooLarge; network and deadline failures, server
// 5xx and 429 are *channel.AttachmentTransientError (429 with its retry_after);
// any other refusal is a plain, permanent error.
func (c *Channel) FetchVoice(ctx context.Context, fileID string) (string, int64, error) {
	if c.bot == nil {
		return "", 0, errors.New("telegram: channel not started")
	}
	dir, err := attachmentsDir()
	if err != nil {
		return "", 0, err
	}
	if cached := inboxCachedVoicePath(fileID); cached != "" {
		if path, size, err := copyCachedVoice(cached, dir, voiceTempPattern); err == nil {
			return path, size, nil
		}
	}
	ctx, cancel := context.WithTimeout(ctx, voiceFetchBudget)
	defer cancel()
	f, err := c.bot.GetFileWithContext(ctx, fileID, &gotgbot.GetFileOpts{
		RequestOpts: c.requestOptsFor("getFile"),
	})
	if err != nil {
		c.recordOutboundErr(0, err)
		return "", 0, c.voiceGetFileErr(err)
	}
	if f.FilePath == "" {
		return "", 0, errors.New("telegram: GetFile returned empty file_path (file may be too large or expired)")
	}
	out, err := channel.CreateTemp(dir, voiceTempPattern)
	if err != nil {
		return "", 0, fmt.Errorf("telegram: %w", err)
	}
	// Same transport, but no 60 s client timeout: voiceFetchBudget bounds it.
	size, err := c.fetchBody(ctx, &http.Client{Transport: c.httpClient.Transport}, f.FilePath, out)
	if closeErr := out.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(out.Name())
		return "", 0, err
	}
	return out.Name(), size, nil
}

// voiceGetFileErr classifies a getFile failure for FetchVoice: Telegram 4xx
// other than 429 is permanent (getFileErr keeps the size sentinel); 429, 5xx
// and every non-Telegram failure (network, deadline, setup, decode) is
// transient.
func (c *Channel) voiceGetFileErr(err error) error {
	var tg *gotgbot.TelegramError
	if !errors.As(err, &tg) {
		return &channel.AttachmentTransientError{Err: c.scrubTokenf("telegram: GetFile: %w", err)}
	}
	if tg.Code >= 400 && tg.Code < 500 && tg.Code != http.StatusTooManyRequests {
		return c.getFileErr(err)
	}
	var after time.Duration
	if tg.ResponseParams != nil {
		after = time.Duration(tg.ResponseParams.RetryAfter) * time.Second
	}
	return &channel.AttachmentTransientError{After: after, Err: c.scrubTokenf("telegram: GetFile: %w", err)}
}

// fetchBody downloads the Bot API file at filePath into out and returns the
// byte count. The download URL carries the bot token, so every error is
// scrubbed. A failed request, a cut body, HTTP 5xx and HTTP 429 (honouring its
// Retry-After) are transient; any other status is permanent.
func (c *Channel) fetchBody(ctx context.Context, client *http.Client, filePath string, out io.Writer) (int64, error) {
	// fileDownloadURL builds it against the ACTIVE endpoint (P2), so downloads
	// follow the same reverse proxy as every other call.
	filePath = strings.TrimPrefix(filePath, "/")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.fileDownloadURL(filePath), nil)
	if err != nil {
		// net/url errors quote the offending URL, which carries the token.
		return 0, c.scrubTokenf("telegram: build download request for %q: %w", filePath, err)
	}
	downloader := *client
	downloader.CheckRedirect = dropRefererOnRedirect
	resp, err := downloader.Do(req)
	if err != nil {
		// *url.Error prints the FULL request URL, token and all.
		return 0, &channel.AttachmentTransientError{Err: c.scrubTokenf("telegram: download %q: %w", filePath, err)}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		err := fmt.Errorf("telegram: download %q: HTTP %d", filePath, resp.StatusCode)
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			return 0, &channel.AttachmentTransientError{After: retryAfter(resp.Header.Get("Retry-After"), time.Now()), Err: err}
		}
		return 0, err
	}
	n, err := io.Copy(out, resp.Body)
	if err != nil {
		return 0, &channel.AttachmentTransientError{Err: c.scrubTokenf("telegram: download %q: %w", filePath, err)}
	}
	return n, nil
}

// dropRefererOnRedirect keeps net/http's 10-redirect limit but removes the
// Referer it sets on a redirect: the previous URL is /file/bot<token>/..., and a
// redirect target (a CDN in front of a self-hosted Bot API server) must never
// receive the token.
func dropRefererOnRedirect(req *http.Request, via []*http.Request) error {
	req.Header.Del("Referer")
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}
	return nil
}

// retryAfter reads a Retry-After header in either form RFC 9110 allows: delay
// seconds or an HTTP-date. A date already past, or an unreadable value, is zero.
func retryAfter(header string, now time.Time) time.Duration {
	if seconds, err := strconv.Atoi(header); err == nil {
		return max(time.Duration(seconds)*time.Second, 0)
	}
	if at, err := http.ParseTime(header); err == nil {
		return max(at.Sub(now), 0)
	}
	return 0
}

// DownloadAttachment fetches a Telegram file by file_id and saves it to a local
// cache dir and returns the local path. It applies no size ceiling of its own —
// getFile is the size check, and whatever the bot server agreed to serve is
// fetched (see getFileErr).
//
// Local cache layout (attachmentsDir):
//
//	$XDG_CACHE_HOME/c3/telegram/attachments/<file_unique_id>_<original name>
//	~/.cache/c3/telegram/attachments/<...>  (fallback)
func (c *Channel) DownloadAttachment(fileID string) (string, error) {
	if c.bot == nil {
		return "", errors.New("telegram: channel not started")
	}
	cacheDir, err := attachmentsDir()
	if err != nil {
		return "", err
	}
	// Cache-first: a voice note the STT handler already downloaded lives in its
	// inbox as "<millis>-<file_id>.oga". Serving it skips a re-fetch that, over a
	// degraded network, cannot fit the worker's 30s deadline — the exact failure
	// where the bytes were already on disk (2026-08-08 incident, P1-4). It must
	// come BEFORE GetFile: getFile itself needs the network, so the file_unique_id
	// cache below is unreachable when the network is flaky; the inbox is the only
	// cache reachable then. The handler writes atomically, so a present file is
	// complete.
	if p := inboxCachedVoicePath(fileID); p != "" {
		return p, nil
	}
	f, err := c.bot.GetFile(fileID, &gotgbot.GetFileOpts{
		RequestOpts: c.requestOptsFor("getFile"),
	})
	if err != nil {
		c.recordOutboundErr(0, err)
		return "", c.getFileErr(err)
	}
	if f.FilePath == "" {
		return "", errors.New("telegram: GetFile returned empty file_path (file may be too large or expired)")
	}

	// No local size pre-check. GetFile above IS the size check: the bot server
	// refuses an over-limit file there (getFileErr tags it), and a file_path in
	// hand means the server has already agreed to serve it. Re-judging that
	// answer against a number of our own could only ever refuse a file that was
	// about to work.

	// Local filename: the file_unique_id keeps it stable across redownloads, and
	// the original name keeps it readable and typed by extension.
	name := attachmentFileName(c.attachmentRecords.lookup(fileID), f.FilePath)
	localPath := filepath.Join(cacheDir, f.FileUniqueId+"_"+name)
	if cached := cachedAttachment(cacheDir, f.FileUniqueId, localPath, f.FileSize); cached != "" {
		return cached, nil
	}

	// Download into a reserved-prefix temporary and rename, so a cut transfer
	// never leaves a truncated file that would later be served as cached.
	out, err := channel.CreateTemp(cacheDir, "*.part")
	if err != nil {
		return "", fmt.Errorf("telegram: %w", err)
	}
	size, err := c.fetchBody(c.ctx, c.httpClient, f.FilePath, out)
	if closeErr := out.Close(); err == nil {
		err = closeErr
	}
	if err == nil && attachmentExtension(name) == "" {
		name = sanitiseAttachmentName(name + sniffExtension(out.Name()))
	}
	if err == nil {
		localPath, err = placeDownload(out.Name(), cacheDir, f.FileUniqueId, name, size)
	}
	if err != nil {
		_ = os.Remove(out.Name())
		return "", err
	}
	return localPath, nil
}

// CachedVoicePath reports the local path of a voice note already downloaded into
// the STT inbox, or "" if none is present. Exposed for the broker's failure-notice
// enrichment (P2-5): when STT fails AFTER a successful download, the notice can name
// the cached file so recovery (download_attachment / retranscribe, both cache-first)
// is a no-brainer. Best-effort and authoritative — it only reports a file that
// actually exists.
func (c *Channel) CachedVoicePath(fileID string) string {
	return inboxCachedVoicePath(fileID)
}

// inboxCachedVoicePath returns the path to a voice note the STT handler already
// downloaded into its inbox ("<millis>-<file_id>.oga"), or "" if none is present.
// The inbox dir mirrors the handler's STT_INBOX_DIR / default (stt.go keeps the
// same default). Best-effort: any error (dir missing/unreadable) yields "" and the
// caller falls back to the network. The full "-<file_id>.oga" suffix is matched
// (a file_id can itself contain '-'), and the file must be non-empty; the handler
// writes atomically, so a present, non-empty file is complete.
func inboxCachedVoicePath(fileID string) string {
	if fileID == "" {
		return ""
	}
	dir := os.Getenv("STT_INBOX_DIR")
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil || home == "" {
			return ""
		}
		dir = filepath.Join(home, ".claude", "channels", "telegram", "inbox")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return ""
	}
	// Exact match, NOT a suffix: the name is "<millis>-<file_id>.oga" and the millis
	// prefix is digits only, so the FIRST '-' is the millis/file_id boundary and the
	// rest must equal exactly "<file_id>.oga". A suffix check ("-<id>.oga") would let
	// a different note whose own file_id ends in "-<id>" be served — wrong audio,
	// since a file_id can itself contain '-' (base64url). (Codex review 1, F1.)
	want := fileID + ".oga"
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		dash := strings.IndexByte(name, '-')
		if dash <= 0 || !isAllDigits(name[:dash]) || name[dash+1:] != want {
			continue
		}
		p := filepath.Join(dir, name)
		if fi, err := os.Stat(p); err == nil && !fi.IsDir() && fi.Size() > 0 {
			return p
		}
	}
	return ""
}

// isAllDigits reports whether s is non-empty and all ASCII digits (the inbox
// filename's millis prefix). Keeps the cache match anchored to the real convention.
func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// fileDownloadURL builds the /file/bot<token>/<path> download URL against the
// ACTIVE Bot-API endpoint (P2). This MUST use the configured base — not a
// hardcoded api.telegram.org — or media downloads silently stay on the
// IP-blocked host after a proxy swap. An empty active endpoint (default config)
// falls back to gotgbot.DefaultAPIURL, preserving today's exact behavior. The
// returned URL contains the bot token; NEVER log it.
func (c *Channel) fileDownloadURL(filePath string) string {
	apiBase := strings.TrimSuffix(c.activeEndpointURL(), "/")
	if apiBase == "" {
		apiBase = gotgbot.DefaultAPIURL
	}
	return fmt.Sprintf("%s/file/bot%s/%s", apiBase, c.cfg.BotToken, url.PathEscape(filePath))
}

// CreateTopic creates a new forum topic. Spec §6: rate-limit handling honors
// parameters.retry_after but does NOT silently retry on 429 — instead it
// surfaces the error so the agent can tell the user. Bulk topic creation is
// not a supported flow.
func (c *Channel) CreateTopic(chatID int64, name string) (int64, error) {
	if c.bot == nil {
		return 0, errors.New("telegram: channel not started")
	}
	var t *gotgbot.ForumTopic
	if err := c.send(c.ctx, chatID, fmt.Sprintf("CreateForumTopic %q", name), func() (err error) {
		t, err = c.bot.CreateForumTopic(chatID, name, &gotgbot.CreateForumTopicOpts{
			RequestOpts: c.requestOptsFor("createForumTopic"),
		})
		return err
	}); err != nil {
		return 0, err
	}
	return t.MessageThreadId, nil
}

// ValidateTopic confirms a topic exists by sending a transient typing action.
// On a real topic this fires a brief typing indicator; on an invalid one
// Telegram returns 400.
func (c *Channel) ValidateTopic(chatID int64, threadID int64) error {
	return markRefused(c.sendTyping(chatID, &threadID))
}

// attachmentsDir resolves the attachment cache dir and sweeps the stale
// temporaries a dead process left there. Every download operation starts here,
// before any cache or network early return.
func attachmentsDir() (string, error) {
	dir, err := channel.AttachmentCacheDir(Name)
	if err != nil {
		return "", fmt.Errorf("telegram: %w", err)
	}
	channel.SweepStaleTemps(dir)
	return dir, nil
}
