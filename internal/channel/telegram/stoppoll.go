package telegram

import (
	"errors"

	"github.com/PaulSonOfLars/gotgbot/v2"

	"github.com/Andrometiq/c3/internal/c3types"
)

// StopPoll force-closes a bot-sent poll and returns its final aggregate tally.
// This is the DETERMINISTIC read path for poll results: the passive `poll`
// update only arrives on close, so an agent that wants the current standing
// without waiting calls stop_poll. Telegram's stopPoll(chat_id, message_id)
// returns the stopped Poll with final per-option counts.
//
// The returned PollResult is also the value surfaced directly to the agent as
// the stop_poll tool's MCP result (no gate — it is a synchronous tool return,
// not a pushed inbound event). The passive on-close `poll` update for the same
// poll will additionally arrive and be routed via dispatchPollUpdate; that is
// harmless (the same count twice).
func (c *Channel) StopPoll(chatID, messageID int64) (*c3types.PollResult, error) {
	if c.bot == nil {
		return nil, errors.New("telegram: channel not started")
	}
	var poll *gotgbot.Poll
	if err := c.send(c.ctx, chatID, "StopPoll", func() (err error) {
		poll, err = c.bot.StopPoll(chatID, messageID, &gotgbot.StopPollOpts{
			RequestOpts: c.requestOptsFor("stopPoll"),
		})
		return err
	}); err != nil {
		return nil, err
	}
	if poll == nil {
		return nil, errors.New("telegram: StopPoll returned a nil poll")
	}

	return pollResult(poll), nil
}
