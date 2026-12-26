package telegram

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"html"
	"slices"
	"strings"
	"time"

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

// movingSign is an hourglass that turns, from Telegram's set AIActions. It needs a bot whose owner has Premium.
const (
	movingSign = `<tg-emoji emoji-id="5573473356579078196">⏳</tg-emoji>`
	plainSign  = "⏳"
)

// workText is the whole look of a list, in Telegram's rich HTML. In a private chat the newest line shimmers, which a group can't
// show: there each line that runs begins with the sign, and the others are grey. At the end all fold under the title.
func workText(lines []channel.WorkLine, end string, isPrivate bool, sign string) string {
	text := ""
	for i, line := range lines {
		tag, words := "footer", workSigns[line.Kind]+html.EscapeString(line.Text)
		if line.Status == c3types.StepFailed {
			words = "❌ " + words
		}
		switch {
		case isPrivate && end == "" && i == len(lines)-1:
			tag = "tg-thinking"
		case line.Status == c3types.StepRunning && end == "":
			tag, words = "p", sign+" <i>"+html.EscapeString(strings.TrimSuffix(line.Text, "…"))+"…</i>"
		case isPrivate:
			tag = "p"
		}
		if line.Minutes > 0 && end == "" {
			words += fmt.Sprintf(" %d min", line.Minutes)
		}
		text += "<" + tag + ">" + words + "</" + tag + ">"
	}
	if end != "" {
		return "<details><summary>" + html.EscapeString(end) + "</summary>" + text + "</details>"
	}
	return text
}

// ShowWork shows a list as one silent message that changes. In a private chat it is a draft, which Telegram takes away after 30
// seconds or as the bot writes; only the folded list at the end is a message there.
func (c *Channel) ShowWork(chatID int64, topicID *int64, message int64, lines []channel.WorkLine, end string) (int64, error) {
	if c.bot == nil {
		return 0, errors.New("telegram: channel not started")
	}
	isPrivate := chatID > 0
	done := c.rate.takeList(chatID, end != "")
	if done == nil {
		if isPrivate && end != "" {
			return 0, nil // the draft goes by itself
		}
		return 0, channel.ErrNotNow
	}
	defer done()
	wait := 10 * time.Second
	if isPrivate && end != "" {
		wait = 3 * time.Second // then the answer comes, and this would stand below it
	}
	ctx, cancel := context.WithTimeout(c.ctx, wait)
	defer cancel()
	show := func(sign string) (int64, error) {
		params := buildRichHTMLParams(chatID, workText(lines, end, isPrivate, sign), topicID, nil)
		params["disable_notification"] = true
		method := "sendRichMessage"
		if message != 0 {
			method, params["message_id"] = "editMessageText", message
		} else if isPrivate && end == "" {
			method, params["draft_id"] = "sendRichMessageDraft", threadID(topicID)+1
		}
		id, err := c.requestRichWithContext(ctx, method, chatID, params)
		if isMessageNotModified(err) {
			err = nil
		}
		return id, markRefused(c.scrubToken(err))
	}
	isMoving := !isPrivate && end == "" && !c.hasNoMoving.Load() &&
		slices.ContainsFunc(lines, func(line channel.WorkLine) bool { return line.Status == c3types.StepRunning })
	id, err := show(map[bool]string{true: movingSign, false: plainSign}[isMoving])
	if isMoving && errors.Is(err, channel.ErrRefused) { // it may be the sign
		if id, err = show(plainSign); err == nil {
			c.hasNoMoving.Store(true)
		}
	}
	if err != nil {
		return 0, err
	}
	if id != 0 {
		c.topics.record(chatID, id, topicID)
	}
	return cmp.Or(message, id), nil
}

func (c *Channel) LastMessage(chatID int64, topicID *int64) int64 {
	c.topics.mu.Lock()
	defer c.topics.mu.Unlock()
	return c.topics.newest[seamKey{chatID, threadID(topicID)}]
}
