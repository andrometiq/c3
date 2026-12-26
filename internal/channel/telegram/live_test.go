package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/PaulSonOfLars/gotgbot/v2"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

// workClient answers with a message's number, or with what refuse says.
type workClient struct {
	captureBotClient
	refuse func(html string) error
}

func (c *workClient) RequestWithContext(ctx context.Context, token, method string, params map[string]any, opts *gotgbot.RequestOpts) (json.RawMessage, error) {
	raw, err := c.captureBotClient.RequestWithContext(ctx, token, method, params, opts)
	if c.refuse != nil {
		err = c.refuse(c.html())
	}
	if method == "sendRichMessageDraft" {
		raw = json.RawMessage("true")
	}
	return raw, err
}

func (c *workClient) html() string { return c.params["rich_message"].(map[string]any)["html"].(string) }

func workChannel(t *testing.T) (*Channel, *workClient) {
	client := &workClient{}
	return &Channel{host: &fakeHost{}, bot: &gotgbot.Bot{Token: "test", BotClient: client}, ctx: t.Context(), rate: newRateLimiter(), endpoints: []string{""}}, client
}

var workLines = []channel.WorkLine{
	{Kind: c3types.StepSaid, Status: c3types.StepCompleted, Text: "a < b"},
	{Kind: c3types.StepRead, Status: c3types.StepFailed, Text: "Read a.go"},
	{Kind: c3types.StepAgent, Status: c3types.StepRunning, Text: "Subagent: look", Minutes: 2},
	{Kind: c3types.StepRun, Status: c3types.StepRunning, Text: "Run the tests"},
}

func TestHowAListLooks(t *testing.T) {
	const folded = "a &lt; b|❌ 📖 Read a.go|🤖 Subagent: look|🖥 Run the tests"
	for name, test := range map[string]struct {
		chat   int64
		end    string
		want   string
		method string
	}{
		"group": {-100, "", "<footer>a &lt; b</footer><footer>❌ 📖 Read a.go</footer><p>" + movingSign + " <i>Subagent: look…</i> 2 min</p><p>" + movingSign + " <i>Run the tests…</i></p>", "editMessageText"},
		"group, over": {-100, "Worked for 2 minutes", "<details><summary>Worked for 2 minutes</summary><footer>" + strings.ReplaceAll(folded, "|", "</footer><footer>") + "</footer></details>",
			"editMessageText"},
		"private": {42, "", "<p>a &lt; b</p><p>❌ 📖 Read a.go</p><p>⏳ <i>Subagent: look…</i> 2 min</p><tg-thinking>🖥 Run the tests</tg-thinking>", "sendRichMessageDraft"},
		"private, over": {42, "Worked for 2 minutes", "<details><summary>Worked for 2 minutes</summary><p>" + strings.ReplaceAll(folded, "|", "</p><p>") + "</p></details>",
			"sendRichMessage"},
	} {
		t.Run(name, func(t *testing.T) {
			c, client := workChannel(t)
			topic, message, want := int64(5), int64(0), int64(0)
			if test.chat < 0 {
				message, want = 7, 7
			} else if test.end != "" {
				want = 123
			}
			id, err := c.ShowWork(test.chat, &topic, message, workLines, test.end)
			if err != nil || id != want || client.method != test.method || client.html() != test.want {
				t.Errorf("%s: %d, %v\n%s\nwant\n%s", client.method, id, err, client.html(), test.want)
			}
			if client.params["message_thread_id"] != topic || client.params["disable_notification"] != true || (client.params["draft_id"] != nil) != (test.method == "sendRichMessageDraft") {
				t.Errorf("%v", client.params)
			}
		})
	}
}

func TestAListLeavesRoomForMessages(t *testing.T) {
	c, _ := workChannel(t)
	show := func(end string) (shown int) {
		for range 30 { // more than there are
			if _, err := c.ShowWork(-100, nil, 7, workLines, end); err == nil {
				shown++
			} else if !errors.Is(err, channel.ErrNotNow) {
				t.Fatal(err)
			}
		}
		return shown
	}
	if lines, ends := show(""), show("over"); lines != 4 || ends != 1 { // and ten more in the minute
		t.Errorf("of the 20 slots %d are for lines, and then %d for ends", lines, ends)
	}
	c.rate = newRateLimiter()
	for range 11 { // messages take more than half
		_ = c.rate.Wait(t.Context(), -100)
	}
	if lines, ends := show(""), show("over"); lines != 0 || ends != 5 {
		t.Errorf("messages took half, and %d lines and %d ends the rest", lines, ends)
	}
	c.rate = newRateLimiter()
	for range 18 {
		_ = c.rate.Wait(t.Context(), -100)
	}
	if ends, left := show("over"), c.rate.perChatLimiter(-100).Tokens(); ends != 1 || left < 1 {
		t.Errorf("%d ends left %f slots for an answer", ends, left)
	}
}

func TestAfterTooManyMessagesNoListComesForAWhile(t *testing.T) {
	c, client := workChannel(t)
	client.refuse = func(string) error {
		return &gotgbot.TelegramError{Code: 429, Description: "Too Many Requests", ResponseParams: &gotgbot.ResponseParameters{RetryAfter: 60}}
	}
	if _, err := c.ShowWork(-200, nil, 7, workLines, ""); err == nil || errors.Is(err, channel.ErrRefused) || errors.Is(err, channel.ErrNotNow) {
		t.Errorf("too many: %v", err)
	}
	client.refuse, client.method = nil, ""
	for _, chat := range []int64{-200, -100, 42} {
		if _, err := c.ShowWork(chat, nil, 0, workLines, ""); !errors.Is(err, channel.ErrNotNow) || client.method != "" {
			t.Errorf("%d: it sent %q: %v", chat, client.method, err)
		}
	}
	if id, err := c.ShowWork(42, nil, 0, workLines, "over"); id != 0 || err != nil || client.method != "" {
		t.Errorf("a list that has no message sent %q: %d, %v", client.method, id, err)
	}
	if _, err := c.ShowWork(-200, nil, 7, workLines, "over"); !errors.Is(err, channel.ErrNotNow) || client.method != "" {
		t.Errorf("Telegram asked this chat for a pause, and it sent %q: %v", client.method, err)
	}
	if _, err := c.ShowWork(-100, nil, 7, workLines, "over"); err != nil {
		t.Errorf("a message in another chat goes on saying that something runs: %v", err)
	}
	if left := time.Until(c.rate.noListsTo); left < listPause-time.Minute || left > listPause {
		t.Errorf("no lists for %v", left)
	}
	c.rate.noListsTo = time.Now()
	if _, err := c.ShowWork(-100, nil, 7, workLines, ""); err != nil {
		t.Errorf("then: %v", err)
	}
}

// The topics of a chat draw at once.
func TestListsAtOnceTakeNoMoreThanOneByOne(t *testing.T) {
	limiter, calls := newRateLimiter(), []func(){}
	for range 5 { // none has gone out yet
		if done := limiter.takeList(42, false); done != nil {
			calls = append(calls, done)
		}
	}
	if len(calls) != 2 {
		t.Errorf("%d of the five slots", len(calls))
	}
	for _, done := range calls {
		done()
	}
	if limiter.takeList(42, false) == nil {
		t.Error("they still count after they are over")
	}
}

// All of the owner's projects can be topics of one private chat, which takes one message a second.
func TestFiveListsInOneChatSlowNoAnswer(t *testing.T) {
	c, _ := workChannel(t)
	for _, end := range []string{"", "over"} {
		shown := 0
		for topic := range int64(5) {
			id, err := c.ShowWork(42, &topic, 0, workLines, end)
			if err != nil && !errors.Is(err, channel.ErrNotNow) || end != "" && err != nil {
				t.Fatalf("topic %d, %q: %d, %v", topic, end, id, err)
			} else if err == nil && (end == "" || id != 0) {
				shown++
			}
		}
		if want := map[string]int{"": 2, "over": 1}[end]; shown != want {
			t.Errorf("%d of five took a slot with the end %q, want %d", shown, end, want)
		}
		begun := time.Now()
		if _, err := c.SendReply(c3types.ReplyArgs{ChatID: 42, Text: "the answer"}); err != nil || time.Since(begun) > 200*time.Millisecond {
			t.Errorf("after the lists with the end %q, the answer took %v: %v", end, time.Since(begun), err)
		}
	}
}

// Five threads work for two minutes, in turns of 20 seconds, and each answers after its list.
func TestFiveThreadsInOneChatKeepTheirLists(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := workChannel(t)
		kept, slowest := 0, time.Duration(0)
		for second := 1; second <= 120; second++ {
			time.Sleep(time.Second)
			for topic := range int64(5) {
				if at := second + 4*int(topic); at%20 == 0 {
					id, err := c.ShowWork(42, &topic, 0, workLines, "over")
					if err != nil {
						t.Fatal(err)
					} else if id != 0 {
						kept++
					}
					begun := time.Now()
					if _, err := c.SendReply(c3types.ReplyArgs{ChatID: 42, TopicID: &topic, Text: "the answer"}); err != nil {
						t.Fatal(err)
					}
					slowest = max(slowest, time.Since(begun))
				} else if at%3 == 0 {
					_, _ = c.ShowWork(42, &topic, 0, workLines, "")
				}
			}
		}
		if kept != 30 || slowest > time.Second {
			t.Errorf("%d of 30 lists are kept, and an answer waited %v", kept, slowest)
		}
	})
}

func TestAListWithoutTheMovingSign(t *testing.T) {
	refused := &gotgbot.TelegramError{Code: 400, Description: "Bad Request"}
	c, client := workChannel(t)
	client.refuse = func(string) error { return refused } // for another reason
	if _, err := c.ShowWork(-100, nil, 7, workLines, ""); !errors.Is(err, channel.ErrRefused) || c.hasNoMoving.Load() {
		t.Fatalf("a message that somebody deleted: %v, and none has the sign now: %v", err, c.hasNoMoving.Load())
	}
	client.refuse = func(html string) error {
		if strings.Contains(html, "tg-emoji") {
			return refused
		}
		return nil
	}
	if id, err := c.ShowWork(-100, nil, 0, workLines, ""); err != nil || id != 123 || !strings.Contains(client.html(), "<p>⏳ <i>Run the tests") || !c.hasNoMoving.Load() {
		t.Errorf("%d, %v, %s", id, err, client.html())
	}
}

func TestALongListFits(t *testing.T) {
	c, client := workChannel(t)
	lines := []channel.WorkLine{}
	for range 30 { // all that the broker puts in one, in the letter that takes the most room
		lines = append(lines, channel.WorkLine{Kind: c3types.StepRun, Status: c3types.StepRunning, Text: strings.Repeat(`"`, 120), Minutes: 1000})
	}
	if _, err := c.ShowWork(-100, nil, 0, lines, ""); err != nil || len(client.html()) > maxRichChars {
		t.Errorf("%d characters, %v", len(client.html()), err)
	}
}

func TestTheLastMessageOfAPlace(t *testing.T) {
	c, client := workChannel(t)
	topic, other := int64(5), int64(6)
	if id, err := c.ShowWork(-100, &topic, 0, workLines, ""); err != nil || c.LastMessage(-100, &topic) != id {
		t.Errorf("its own is %d, the last %d, %v", id, c.LastMessage(-100, &topic), err)
	}
	client.refuse = func(string) error {
		return &gotgbot.TelegramError{Code: 400, Description: "Bad Request: message is not modified"}
	}
	if id, err := c.ShowWork(-100, &topic, 123, workLines, ""); id != 123 || err != nil {
		t.Errorf("the same text again: %d, %v", id, err)
	}
	c.topics.record(-100, 200, &other)
	c.topics.record(-100, 150, &topic)
	c.topics.record(-100, 140, &topic) // an edit of an older one
	if got := []int64{c.LastMessage(-100, &topic), c.LastMessage(-100, &other), c.LastMessage(-100, nil)}; got[0] != 150 || got[1] != 200 || got[2] != 0 {
		t.Errorf("the last are %v", got)
	}
}
