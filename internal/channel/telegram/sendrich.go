package telegram

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Andrometiq/c3/internal/c3types"
)

// sendrich.go — outbound native rich-message tables (Bot API 10.1
// sendRichMessage). All Bot-API-10.1 rich-message wire knowledge lives in this
// file (the no-leak rule R7): the method name, the rich_message payload shape,
// and the rich-table caps never escape the telegram package.
//
// WHY raw, not a generated gotgbot method: no released gotgbot supports Bot API
// 10.1 (latest rc.35 = 10.0; C3 pins rc.34). So we ride gotgbot's PUBLIC raw
// request method — *gotgbot.Bot.RequestWithContext(ctx, method, params, opts) —
// the exact machinery every generated method uses: it reuses C3's token, the
// hardened BaseBotClient transport, the per-method timeout, and the rate limiter
// just like SendReply (outbound.go). This is a forward-compatible bridge: when
// gotgbot ships 10.1 (rc.36+), this swaps to the generated method with NO change
// to C3's callers.
//
// HOW a GFM table becomes a native table: you do NOT build any RichBlock JSON.
// You send the ORIGINAL GFM pipe-table markdown in rich_message.markdown and
// Telegram parses GFM → RichBlockTable itself — header row, `:---`/`:--:`/`---:`
// alignment, and inline **bold** / `code` / ||spoiler|| inside cells all
// survive. The RichBlock* tree is only the RECEIVED representation (inbound, a
// later phase); the send path never constructs it.
//
// ENABLED: the route is gated behind richTablesEnabled (capabilities.go), which
// is true (live-verified 2026-06-17), so detected GFM tables send as native rich
// tables. See SendReply for the routing branch and the monospace fallback (used
// for over-cap tables, a typed 400 rejection, and servers without the method).

// buildRichParams builds the sendRichMessage request params for the markdown
// dialect. It is PURE (no network) so the param shape is unit-testable. The
// payload is exactly:
//
//	{
//	  "chat_id": <id>,
//	  "message_thread_id": <topic>,        // only when topicID != nil
//	  "rich_message": {"markdown": <md>},  // GFM markdown — Telegram parses it
//	  "reply_parameters": {...},           // only when replyTo != nil
//	}
//
// Markdown dialect only; the html dialect (borders/spans/caption) is a later
// phase.
func buildRichParams(chatID int64, md string, topicID, replyTo *int64) map[string]any {
	params := map[string]any{
		"chat_id":      chatID,
		"rich_message": map[string]any{"markdown": md},
	}
	if topicID != nil {
		params["message_thread_id"] = *topicID
	}
	if replyTo != nil {
		params["reply_parameters"] = map[string]any{
			"message_id":                  *replyTo,
			"allow_sending_without_reply": true,
		}
	}
	return params
}

// sendRich sends ONE reply as a native rich message via sendRichMessage and
// returns the new message_id. It reuses the SAME rate-limit + record-outbound
// pattern as SendReply (outbound.go): rate.Wait → RequestWithContext →
// recordOutboundErr/recordOutboundSuccess, with the per-method timeout from
// requestOptsFor.
//
// The reply text goes as GFM markdown (rich_message.markdown, see
// toRichMarkdown); Telegram converts the pipe table(s) into native
// RichBlockTable(s). On a typed 400 or 404 the caller (SendReply) falls back to the existing monospace path;
// any other error may have posted the message, so it is returned.
func (c *Channel) sendRich(args c3types.ReplyArgs) (int64, error) {
	if c.bot == nil {
		return 0, errors.New("telegram: channel not started")
	}
	params := buildRichParams(args.ChatID, toRichMarkdown(args.Text), args.TopicID, args.ReplyTo)
	if len(args.Buttons) > 0 {
		markup, err := buildInlineKeyboard(args.Buttons)
		if err != nil {
			return 0, err
		}
		params["reply_markup"] = markup
	}
	raw, err := c.requestRich("sendRichMessage", args.ChatID, params)
	if err != nil {
		return 0, err
	}
	var res struct {
		MessageId int64 `json:"message_id"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		// A success response we can't decode is still an error for the caller's
		// fallback — record it so the breaker doesn't see a false success.
		c.recordOutboundErr(args.ChatID, err)
		return 0, fmt.Errorf("telegram: sendRichMessage: decode result: %w", err)
	}
	c.recordOutboundSuccess()
	return res.MessageId, nil
}

// editRich changes a message to a rich one, as sendRich would send it.
func (c *Channel) editRich(args c3types.EditArgs) error {
	params := buildRichParams(args.ChatID, toRichMarkdown(args.Text), nil, nil)
	params["message_id"] = args.MessageID
	if len(args.Buttons) > 0 {
		markup, err := buildInlineKeyboard(args.Buttons)
		if err != nil {
			return err
		}
		params["reply_markup"] = markup
	}
	_, err := c.requestRich("editMessageText", args.ChatID, params)
	if err == nil {
		c.recordOutboundSuccess()
	}
	return err
}

func (c *Channel) requestRich(method string, chatID int64, params map[string]any) (json.RawMessage, error) {
	if err := c.rate.Wait(c.ctx, chatID); err != nil {
		return nil, fmt.Errorf("telegram: rate-wait: %w", err)
	}
	raw, err := c.bot.RequestWithContext(c.ctx, method, params, c.requestOptsFor(method))
	if err != nil {
		c.recordOutboundErr(chatID, err)
		return nil, fmt.Errorf("telegram: %s: %w", method, err)
	}
	return raw, nil
}

// buildRichHTMLParams builds the sendRichMessage request params for the HTML
// dialect (the voice-readback LONG band, readback.go). It mirrors
// buildRichParams but carries rich_message.html instead of .markdown:
//
//	{
//	  "chat_id": <id>,
//	  "message_thread_id": <topic>,    // only when topicID != nil
//	  "rich_message": {"html": <html>},
//	  "reply_parameters": {...},       // only when replyTo != nil
//	}
//
// PURE (no network) so the param shape is unit-testable.
func buildRichHTMLParams(chatID int64, html string, topicID, replyTo *int64) map[string]any {
	params := map[string]any{
		"chat_id":      chatID,
		"rich_message": map[string]any{"html": html},
	}
	if topicID != nil {
		params["message_thread_id"] = *topicID
	}
	if replyTo != nil {
		params["reply_parameters"] = map[string]any{
			"message_id":                  *replyTo,
			"allow_sending_without_reply": true,
		}
	}
	return params
}

// sendRichHTML sends ONE rich message in the HTML dialect (rich_message.html)
// and returns the new message_id. It is the SIBLING of sendRich used by the
// voice-readback LONG band (readback.go): IDENTICAL rate.Wait →
// RequestWithContext("sendRichMessage") → recordOutboundErr/Success machinery,
// only the dialect differs (html vs markdown).
func (c *Channel) sendRichHTML(chatID int64, html string, topicID, replyTo *int64) (int64, error) {
	if c.bot == nil {
		return 0, errors.New("telegram: channel not started")
	}
	params := buildRichHTMLParams(chatID, html, topicID, replyTo)
	if err := c.rate.Wait(c.ctx, chatID); err != nil {
		return 0, fmt.Errorf("telegram: rate-wait: %w", err)
	}
	raw, err := c.bot.RequestWithContext(
		c.ctx,
		"sendRichMessage",
		params,
		c.requestOptsFor("sendRichMessage"),
	)
	if err != nil {
		c.recordOutboundErr(chatID, err)
		return 0, fmt.Errorf("telegram: sendRichMessage(html): %w", err)
	}
	var res struct {
		MessageId int64 `json:"message_id"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		c.recordOutboundErr(chatID, err)
		return 0, fmt.Errorf("telegram: sendRichMessage(html): decode result: %w", err)
	}
	c.recordOutboundSuccess()
	return res.MessageId, nil
}
