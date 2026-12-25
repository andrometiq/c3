package telegram

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	"github.com/PaulSonOfLars/gotgbot/v2"

	"github.com/Andrometiq/c3/internal/c3types"
)

func TestSendReply_429PausesPerChatRateLimiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls []struct {
			chatID int64
			at     time.Time
		}
		bc := &funcBotClient{
			fn: func(call int) (json.RawMessage, error) {
				if call == 1 {
					return nil, &gotgbot.TelegramError{
						Code:           429,
						Description:    "Too Many Requests: retry after 9",
						ResponseParams: &gotgbot.ResponseParameters{RetryAfter: 9},
					}
				}
				return json.RawMessage(`{"message_id":1,"date":0,"chat":{"id":-100,"type":"supergroup"}}`), nil
			},
		}
		recordClient := &recordingTimeBotClient{inner: bc, onCall: func(chatID int64) {
			calls = append(calls, struct {
				chatID int64
				at     time.Time
			}{chatID: chatID, at: time.Now()})
		}}
		c := &Channel{
			bot:       &gotgbot.Bot{Token: "test", BotClient: recordClient},
			host:      &fakeHost{},
			authBrk:   newAuthBreaker(auth401Threshold),
			rate:      newRateLimiter(),
			endpoints: []string{""},
			ctx:       context.Background(),
		}

		start := time.Now()
		if _, err := c.SendReply(c3types.ReplyArgs{ChatID: -100, Text: "first"}); err == nil {
			t.Fatal("first SendReply expected 429 error")
		}
		// Another chat must not be blocked by -100's 429.
		if _, err := c.SendReply(c3types.ReplyArgs{ChatID: -200, Text: "other"}); err != nil {
			t.Fatalf("other chat SendReply: %v", err)
		}
		if got := calls[1].at.Sub(start); got != 0 {
			t.Errorf("other chat waited %v; want 0", got)
		}

		// A typing signal is dropped, not kept back.
		if err := c.SendTyping(-100, nil); err == nil || len(calls) != 2 || time.Since(start) != 0 {
			t.Errorf("typing during the pause: err=%v, %d calls, after %v", err, len(calls), time.Since(start))
		}

		// Same chat must pause for retry_after (9s).
		if _, err := c.SendReply(c3types.ReplyArgs{ChatID: -100, Text: "second"}); err != nil {
			t.Fatalf("second SendReply: %v", err)
		}
		if got := calls[2].at.Sub(start); got < 9*time.Second {
			t.Fatalf("second SendReply to -100 ran after %v; want >= 9s retry_after pause", got)
		}
	})
}

// A tool call, an ask and a command's reply (sent on the polling goroutine) can't
// wait for a long pause: they fail at once, and are not sent later.
func TestSendReply_LongPauseFailsAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sent := 0
		bc := &funcBotClient{fn: func(call int) (json.RawMessage, error) {
			if call == 1 {
				return nil, &gotgbot.TelegramError{Code: 429, Description: "Too Many Requests", ResponseParams: &gotgbot.ResponseParameters{RetryAfter: 45}}
			}
			sent++
			return json.RawMessage(`{"message_id":1,"date":0,"chat":{"id":-100,"type":"supergroup"}}`), nil
		}}
		c := &Channel{bot: &gotgbot.Bot{Token: "test", BotClient: bc}, host: &fakeHost{}, authBrk: newAuthBreaker(auth401Threshold),
			rate: newRateLimiter(), endpoints: []string{""}, ctx: context.Background()}
		reply := c3types.ReplyArgs{ChatID: -100, Text: "answer"}
		if _, err := c.SendReply(reply); err == nil {
			t.Fatal("the first reply must fail with the 429")
		}
		start := time.Now()
		_, err := c.SendReply(reply)
		// Seen as Telegram's 429, or it would count as a network failure.
		if class, retryAfter := classifyError(err); class != errClassRateLimited || retryAfter != 45 || !definitelyNotSent(err) {
			t.Errorf("err=%v, class %v, retry after %d", err, class, retryAfter)
		}
		if time.Since(start) != 0 || sent != 0 {
			t.Errorf("after %v, %d sent; want an error at once", time.Since(start), sent)
		}
		time.Sleep(45 * time.Second)
		if _, err := c.SendReply(reply); err != nil || sent != 1 {
			t.Errorf("after the pause: err=%v, %d sent", err, sent)
		}
	})
}

// Several agents at work in one group must not use up the slots that their answers need.
func TestSendTyping_LeavesSlotsForMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := map[string]int{}
		bc := &funcBotClient{fn: func(int) (json.RawMessage, error) { return json.RawMessage(`true`), nil }}
		c := &Channel{bot: &gotgbot.Bot{Token: "test", BotClient: methodCounter{bc, calls}}, host: &fakeHost{}, authBrk: newAuthBreaker(auth401Threshold),
			rate: newRateLimiter(), endpoints: []string{""}, ctx: context.Background()}
		start := time.Now()
		for range 15 * 60 / 4 {
			for topic := range int64(6) {
				if err := c.SendTyping(-100, &topic); err != nil {
					t.Fatal(err)
				}
			}
			time.Sleep(4 * time.Second)
		}
		if waited := time.Since(start) - 15*time.Minute; waited != 0 || calls["sendChatAction"] < 15*18 || calls["sendChatAction"] > 15*20+20 {
			t.Errorf("%d signals in 15 minutes, which waited %v", calls["sendChatAction"], waited)
		}
		start = time.Now()
		for range 9 {
			if err := c.rate.Wait(c.ctx, -100); err != nil {
				t.Fatal(err)
			}
		}
		if waited := time.Since(start); waited != 0 {
			t.Errorf("messages waited %v", waited)
		}
		before := calls["sendChatAction"]
		if err := c.ValidateTopic(-100, 5); err != nil || calls["sendChatAction"] != before+1 {
			t.Errorf("a look at a topic was left out: %v", err)
		}
	})
}

type methodCounter struct {
	gotgbot.BotClient
	calls map[string]int
}

func (m methodCounter) RequestWithContext(ctx context.Context, token, method string, params map[string]any, opts *gotgbot.RequestOpts) (json.RawMessage, error) {
	m.calls[method]++
	return m.BotClient.RequestWithContext(ctx, token, method, params, opts)
}

func TestRateWait_BoundsAPauseThatGrows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newRateLimiter()
		l.pause(-100, 8*time.Second)
		time.AfterFunc(5*time.Second, func() { l.pause(-100, 8*time.Second) })
		start := time.Now()
		if err := l.Wait(context.Background(), -100); err == nil || time.Since(start) > maxPauseWait {
			t.Errorf("err=%v after %v", err, time.Since(start))
		}
	})
}

func TestFileFetch_429PausesNoChat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bc := &funcBotClient{fn: func(call int) (json.RawMessage, error) {
			if call == 1 {
				return nil, &gotgbot.TelegramError{Code: 429, Description: "Too Many Requests", ResponseParams: &gotgbot.ResponseParameters{RetryAfter: 9}}
			}
			return json.RawMessage(`{"message_id":1,"date":0,"chat":{"id":-100,"type":"supergroup"}}`), nil
		}}
		c := &Channel{bot: &gotgbot.Bot{Token: "test", BotClient: bc}, host: &fakeHost{}, authBrk: newAuthBreaker(auth401Threshold),
			rate: newRateLimiter(), endpoints: []string{""}, ctx: context.Background()}
		if _, err := c.DownloadAttachment("file"); err == nil {
			t.Fatal("the fetch must fail with the 429")
		}
		start := time.Now()
		if _, err := c.SendReply(c3types.ReplyArgs{ChatID: -100, Text: "answer"}); err != nil || time.Since(start) != 0 {
			t.Errorf("reply after a refused fetch: err=%v after %v", err, time.Since(start))
		}
	})
}

type recordingTimeBotClient struct {
	inner  gotgbot.BotClient
	onCall func(chatID int64)
}

func (r *recordingTimeBotClient) RequestWithContext(ctx context.Context, token, method string, params map[string]any, opts *gotgbot.RequestOpts) (json.RawMessage, error) {
	if id, ok := params["chat_id"].(int64); ok && r.onCall != nil {
		r.onCall(id)
	}
	return r.inner.RequestWithContext(ctx, token, method, params, opts)
}
func (*recordingTimeBotClient) GetAPIURL(*gotgbot.RequestOpts) string               { return "" }
func (*recordingTimeBotClient) FileURL(string, string, *gotgbot.RequestOpts) string { return "" }
