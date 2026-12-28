package telegram

import (
	"cmp"
	"context"
	"errors"
	"time"

	"github.com/PaulSonOfLars/gotgbot/v2"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

// transcribingText renders the live "Transcribing…" message: the animated star
// (or plain fallback) and "Transcribing…", with the service and model (or a
// status note) in italics on the second line.
func transcribingText(args c3types.TranscribingArgs, sign string) string {
	line1 := sign + " Transcribing…"
	line2 := ""
	switch {
	case args.Note != "":
		line2 = args.Note
	case args.Service != "" && args.Model != "":
		line2 = args.Service + " · " + args.Model
	case args.Service != "":
		line2 = args.Service
	case args.Model != "":
		line2 = args.Model
	}
	if line2 == "" {
		return line1
	}
	return line1 + "\n<i>" + htmlEscape(line2) + "</i>"
}

// ShowTranscribing sends (args.Message == 0) or edits a silent "Transcribing…"
// message in Telegram. It runs only when at least half of the chat's rate slots
// are free and no rate-limit pause is active, returning channel.ErrNotNow
// otherwise. Shares the moving star and refusal memory with ShowWork.
func (c *Channel) ShowTranscribing(args c3types.TranscribingArgs) (int64, error) {
	if c.bot == nil {
		return 0, errors.New("telegram: channel not started")
	}
	if c.rate != nil && (c.rate.pauseLeft(args.ChatID) > 0 || c.rate.isShort(args.ChatID)) {
		return 0, channel.ErrNotNow
	}
	baseCtx := c.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	ctx, cancel := context.WithTimeout(baseCtx, 10*time.Second)
	defer cancel()

	id, err := c.withMovingSign(func(sign string) (int64, error) {
		text := transcribingText(args, sign)
		if args.Message == 0 {
			var replyTo *int64
			if args.ReplyTo != 0 {
				id := args.ReplyTo
				replyTo = &id
			}
			opts := &gotgbot.SendMessageOpts{
				ParseMode:           "HTML",
				DisableNotification: true,
				MessageThreadId:     threadID(args.TopicID),
				ReplyParameters:     replyParams(replyTo),
				RequestOpts:         c.requestOptsFor("sendMessage"),
			}
			var msg *gotgbot.Message
			err := c.call(ctx, args.ChatID, "sendMessage", func() (err error) {
				msg, err = c.bot.SendMessageWithContext(ctx, args.ChatID, text, opts)
				return err
			})
			if err != nil {
				return 0, markRefused(c.scrubToken(err))
			}
			return msg.MessageId, nil
		}
		opts := &gotgbot.EditMessageTextOpts{
			ChatId:      args.ChatID,
			MessageId:   args.Message,
			ParseMode:   "HTML",
			RequestOpts: c.requestOptsFor("editMessageText"),
		}
		err := c.call(ctx, args.ChatID, "editMessageText", func() error {
			_, _, err := c.bot.EditMessageTextWithContext(ctx, text, opts)
			if isMessageNotModified(err) {
				return nil
			}
			return err
		})
		return args.Message, markRefused(c.scrubToken(err))
	})
	if err != nil {
		return 0, err
	}
	if args.Message == 0 && id != 0 {
		c.topics.record(args.ChatID, id, args.TopicID)
	}
	return cmp.Or(args.Message, id), nil
}
