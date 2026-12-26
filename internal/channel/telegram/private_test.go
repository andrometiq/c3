package telegram

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/channel"
	"github.com/PaulSonOfLars/gotgbot/v2"
)

var _ channel.PrivateTopics = (*Channel)(nil)

// topicsServer is a Telegram that only knows whether the bot has topics.
func topicsServer(t *testing.T, c *Channel, isOn *bool) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/getMe") {
			t.Errorf("Telegram got %s", r.URL.Path) // above all no setting may be changed
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": map[string]any{"id": 1, "is_bot": true, "first_name": "b", "username": "test_bot", "has_topics_enabled": *isOn}})
	}))
	t.Cleanup(server.Close)
	c.bot = &gotgbot.Bot{Token: "1:a", BotClient: &gotgbot.BaseBotClient{Client: http.Client{}}}
	c.endpoints = []string{server.URL}
}

func TestPrivateTopicsAreOnlyLookedAt(t *testing.T) {
	c, isOn := makeChannel(&fakeHost{}), false
	topicsServer(t, c, &isOn)
	if _, err := c.PrivateTopics(); !errors.Is(err, errPrivateTopicsOff) {
		t.Errorf("off: %v", err)
	}
	isOn = true
	link, err := c.PrivateTopics()
	if err != nil {
		t.Fatal(err)
	}
	if got := link(42, 9) + " " + link(-1001234, 9); got != "https://t.me/test_bot/9 https://t.me/c/1234/9" {
		t.Errorf("links: %s", got)
	}
}

func TestATapInAPrivateChatCountsWhereTheCardWasSent(t *testing.T) {
	h := &fakeHost{decision: channel.GateInboundAllow}
	c := makeChannel(h)
	topic := int64(9)
	c.topics.record(42, 200, &topic)
	c.topics.record(42, 201, nil)
	c.topics.record(-100, 200, &topic)
	private, group := gotgbot.Chat{Id: 42, Type: "private"}, gotgbot.Chat{Id: -100, Type: "supergroup", IsForum: true}
	for i, tap := range []struct {
		message gotgbot.Message
		want    int64
	}{
		{gotgbot.Message{MessageId: 200, Chat: private}, 9},
		{gotgbot.Message{MessageId: 201, Chat: private, MessageThreadId: 5, IsTopicMessage: true}, 0},
		{gotgbot.Message{MessageId: 202, Chat: private, MessageThreadId: 5, IsTopicMessage: true}, 5}, // from before a restart
		{gotgbot.Message{MessageId: 200, Chat: group, MessageThreadId: 5, IsTopicMessage: true}, 5},
	} {
		tap.message.Date = 1
		c.dispatchCallback(int64(i), &gotgbot.CallbackQuery{Id: "cb", Data: "x", Message: tap.message, From: gotgbot.User{Id: 42}})
		if len(h.emitted) != i+1 || threadID(h.emitted[i].TopicID) != tap.want {
			t.Fatalf("tap %d went to %+v, want topic %d", i, h.emitted[len(h.emitted)-1], tap.want)
		}
	}
}

func TestAReactionInAPrivateChatWithTopicsNeedsAKnownOne(t *testing.T) {
	h, isOn := &fakeHost{decision: channel.GateInboundAllow}, true
	c := makeChannel(h)
	topicsServer(t, c, &isOn)
	react := func() {
		c.dispatchReaction(1, &gotgbot.MessageReactionUpdated{Chat: gotgbot.Chat{Id: 42, Type: "private"}, MessageId: 11, User: &gotgbot.User{Id: 42},
			NewReaction: []gotgbot.ReactionType{gotgbot.ReactionTypeEmoji{Emoji: "🔥"}}})
	}
	if react(); len(h.emitted) != 0 {
		t.Errorf("passed on to %+v", h.emitted[0])
	}
	isOn = false
	if react(); len(h.emitted) != 1 {
		t.Error("lost although the chat has no topics")
	}
	c.endpoints = []string{"http://127.0.0.1:1"}
	if react(); len(h.emitted) != 1 {
		t.Error("passed on although Telegram didn't say whether the chat has topics")
	}
}

// namingHost keeps the names that topics got.
type namingHost struct {
	fakeHost
	names []string
}

func (h *namingHost) NameTopic(chatID, topicID int64, name string, by int64) {
	h.names = append(h.names, fmt.Sprint(chatID, " ", topicID, " ", name, " ", by))
}

func TestATopicsNameIsPassedOn(t *testing.T) {
	h := &namingHost{}
	c := makeChannel(&h.fakeHost)
	c.host = h
	for _, message := range []gotgbot.Message{
		{ForumTopicCreated: &gotgbot.ForumTopicCreated{Name: "Taxes"}},
		{ForumTopicEdited: &gotgbot.ForumTopicEdited{Name: "Tax"}},
		{ForumTopicEdited: &gotgbot.ForumTopicEdited{IconCustomEmojiId: "5"}},
		{ForumTopicClosed: &gotgbot.ForumTopicClosed{}},
	} {
		message.MessageId, message.Chat, message.MessageThreadId, message.From = 1, gotgbot.Chat{Id: 42, Type: "private"}, 9, &gotgbot.User{Id: 42}
		c.dispatchMessage(1, &message, false, nil)
	}
	if got := strings.Join(h.names, "|"); got != "42 9 Taxes 42|42 9 Tax 42" || len(h.emitted) != 0 {
		t.Errorf("names %q, passed on %d messages", got, len(h.emitted))
	}
}
