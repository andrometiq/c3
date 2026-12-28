package telegram

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"html"
	"strings"
	"time"

	"github.com/PaulSonOfLars/gotgbot/v2"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

var workSigns = map[string]string{
	c3types.StepThought: "💭 ",
	c3types.StepPlan:    "📋 ",
	c3types.StepRead:    "📖 ",
	c3types.StepSearch:  "🔎 ",
	c3types.StepOpen:    "🌐 ",
	c3types.StepEdit:    "✏️ ",
	c3types.StepRun:     "🖥 ",
	c3types.StepAgent:   "🤖 ",
	c3types.StepTool:    "🔧 ",
}

// movingSign is a star that twinkles, from Telegram's set AIActions. It needs a bot whose owner has Premium.
const (
	movingSign = `<tg-emoji emoji-id="5573473356579078196">⏳</tg-emoji>`
	plainSign  = "⏳"
)

// workText is the whole look of a list, in Telegram's rich HTML. A line that runs begins with the sign, the others with the
// sign of their kind.
func workText(lines []channel.WorkLine, minutes int, model, sign string) string {
	text, isRunning := "", false
	for _, line := range lines {
		tag, words := "footer", workSigns[line.Kind]+html.EscapeString(line.Text)
		if line.Status == c3types.StepFailed {
			words = "❌ " + words
		}
		if line.Status == c3types.StepRunning {
			tag, words, isRunning = "p", sign+" "+html.EscapeString(line.Text), true
		}
		text += "<" + tag + ">" + words + "</" + tag + ">"
	}
	if !isRunning { // between two steps the agent decides on the next
		text += "<p>" + sign + " Thinking</p>"
	}
	var foot []string
	if minutes > 0 {
		foot = append(foot, fmt.Sprintf("%d min", minutes))
	}
	if model != "" {
		foot = append(foot, html.EscapeString(model))
	}
	if len(foot) > 0 {
		text += "<footer>" + strings.Join(foot, " · ") + "</footer>"
	}
	return text
}

// withList makes a call for a list, if the chat has room for it now.
func (c *Channel) withList(chatID int64, isEnd bool, do func(context.Context) error) error {
	if c.bot == nil {
		return errors.New("telegram: channel not started")
	}
	done := c.rate.takeList(chatID, isEnd)
	if done == nil {
		return channel.ErrNotNow
	}
	defer done()
	ctx, cancel := context.WithTimeout(c.ctx, 10*time.Second)
	defer cancel()
	return do(ctx)
}

// withMovingSign tries show with the animated star first and falls back to
// plainSign when Telegram refuses it, remembering that refusal on the channel
// so later lists and transcribing messages skip the custom emoji.
func (c *Channel) withMovingSign(show func(sign string) (int64, error)) (int64, error) {
	isMoving := !c.hasNoMoving.Load()
	id, err := show(map[bool]string{true: movingSign, false: plainSign}[isMoving])
	if isMoving && errors.Is(err, channel.ErrRefused) { // it may be the sign
		if id, err = show(plainSign); err == nil {
			c.hasNoMoving.Store(true)
		}
	}
	return id, err
}

// ShowWork shows a list as one silent message that changes. A draft (sendRichMessageDraft) won't do: while one is open, Telegram's
// app has no Send button in the whole private chat, whatever the topic.
func (c *Channel) ShowWork(chatID int64, topicID *int64, message int64, lines []channel.WorkLine, minutes int, model string) (id int64, err error) {
	err = c.withList(chatID, false, func(ctx context.Context) error {
		id, err = c.withMovingSign(func(sign string) (int64, error) {
			params := buildRichHTMLParams(chatID, workText(lines, minutes, model, sign), topicID, nil)
			params["disable_notification"] = true
			method := "sendRichMessage"
			if message != 0 {
				method, params["message_id"] = "editMessageText", message
			}
			id, err := c.requestRichWithContext(ctx, method, chatID, params)
			if isMessageNotModified(err) {
				err = nil
			}
			return id, markRefused(c.scrubToken(err))
		})
		return err
	})
	if err != nil {
		return 0, err
	}
	if id != 0 {
		c.topics.record(chatID, id, topicID)
	}
	return cmp.Or(message, id), nil
}

// RemoveWork deletes a list's message. A message that is gone already counts as deleted.
func (c *Channel) RemoveWork(chatID, message int64) error {
	return c.withList(chatID, true, func(ctx context.Context) error {
		err := c.call(ctx, chatID, "deleteMessage", func() error {
			_, err := c.bot.DeleteMessageWithContext(ctx, chatID, message, &gotgbot.DeleteMessageOpts{RequestOpts: c.requestOptsFor("deleteMessage")})
			return err
		})
		if err = markRefused(c.scrubToken(err)); errors.Is(err, channel.ErrRefused) && strings.Contains(strings.ToLower(err.Error()), "message to delete not found") {
			return nil
		}
		return err
	})
}

func (c *Channel) LastMessage(chatID int64, topicID *int64) int64 {
	c.topics.mu.Lock()
	defer c.topics.mu.Unlock()
	return c.topics.newest[seamKey{chatID, threadID(topicID)}]
}
