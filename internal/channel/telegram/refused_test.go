package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/PaulSonOfLars/gotgbot/v2"
)

func TestOnlyAnAnswerAboutTheChatIsARefusal(t *testing.T) {
	for code, want := range map[int]bool{400: true, 403: true, 404: true, 401: false, 409: false, 429: false, 500: false} {
		err := fmt.Errorf("telegram: %w", &gotgbot.TelegramError{Code: code, Description: "Bad Request: message thread not found"})
		marked := markRefused(err)
		if typed := (*gotgbot.TelegramError)(nil); errors.Is(marked, channel.ErrRefused) != want || marked.Error() != err.Error() || !errors.As(marked, &typed) {
			t.Errorf("%d: %v", code, marked)
		}
	}
	for _, err := range []error{nil, context.Canceled, uncertainSendErr(context.Background(), "message", context.DeadlineExceeded)} {
		if errors.Is(markRefused(err), channel.ErrRefused) {
			t.Errorf("%v counts as refused, and the message can have arrived", err)
		}
	}
}

func TestSendReplySaysThatTheChatRefused(t *testing.T) {
	client := &richRefuser{}
	c := &Channel{host: &fakeHost{}, bot: &gotgbot.Bot{Token: "test", BotClient: client}, ctx: t.Context(), rate: newRateLimiter(), endpoints: []string{""}, reach: newReachability()}
	if _, err := c.SendReply(c3types.ReplyArgs{ChatID: 42, Text: strings.Repeat("x", 5000), Markup: c3types.MarkupNone}); !errors.Is(err, channel.ErrRefused) {
		t.Errorf("err = %v", err)
	}
}

type noThread struct{ gotgbot.BotClient }

func (noThread) RequestWithContext(context.Context, string, string, map[string]any, *gotgbot.RequestOpts) (json.RawMessage, error) {
	return nil, &gotgbot.TelegramError{Code: 400, Description: "Bad Request: message thread not found"}
}

func TestADeletedTopicIsARefusal(t *testing.T) {
	c := &Channel{host: &fakeHost{}, bot: &gotgbot.Bot{Token: "test", BotClient: noThread{}}, ctx: t.Context(), rate: newRateLimiter(), endpoints: []string{""}, reach: newReachability()}
	if err := c.ValidateTopic(42, 7); !errors.Is(err, channel.ErrRefused) {
		t.Errorf("err = %v", err)
	}
}
