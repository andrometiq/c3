package telegram

import (
	"errors"
	"fmt"
	"strings"

	"github.com/PaulSonOfLars/gotgbot/v2"
)

var errPrivateTopicsOff = errors.New("Topics are off for this bot. In Telegram, open @BotFather, pick this bot, and switch on its topics (Threaded Mode) in the settings.")

// PrivateTopics is in channel.PrivateTopics. C3 only reads the switch: it belongs to the bot's owner, in @BotFather.
func (c *Channel) PrivateTopics() (link func(chatID, topicID int64) string, err error) {
	me, err := c.bot.GetMe(&gotgbot.GetMeOpts{RequestOpts: c.requestOptsFor("getMe")})
	if err != nil {
		return nil, c.scrubTokenf("Telegram didn't say whether this bot has topics: %w", err)
	}
	if !me.HasTopicsEnabled {
		return nil, errPrivateTopicsOff
	}
	return func(chatID, topicID int64) string {
		if group, isGroup := strings.CutPrefix(fmt.Sprint(chatID), "-100"); isGroup {
			return fmt.Sprintf("https://t.me/c/%s/%d", group, topicID)
		}
		return fmt.Sprintf("https://t.me/%s/%d", me.Username, topicID)
	}, nil
}

// topicOfCard is where C3 sent the message of a tap: in a private chat the tap may not say it.
func (c *Channel) topicOfCard(msg *gotgbot.Message) *int64 {
	if topicID, isKnown := c.topics.lookup(msg.Chat.Id, msg.MessageId); isKnown && msg.Chat.Type == "private" {
		return topicID
	}
	return topicOf(msg)
}

// passTopicName tells the broker the name that somebody gave a topic.
func (c *Channel) passTopicName(msg *gotgbot.Message) {
	var name string
	if msg.ForumTopicCreated != nil {
		name = msg.ForumTopicCreated.Name
	} else if msg.ForumTopicEdited != nil {
		name = msg.ForumTopicEdited.Name // "" if only the icon is new
	}
	if host, ok := c.host.(interface {
		NameTopic(chatID, topicID int64, name string, by int64)
	}); ok && name != "" && msg.MessageThreadId != 0 {
		host.NameTopic(msg.Chat.Id, msg.MessageThreadId, name, convertSender(msg.From).UserID)
	}
}
