package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PaulSonOfLars/gotgbot/v2"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

type tgCall struct {
	method string
	params map[string]any
}

type transcribingMockClient struct {
	mu      sync.Mutex
	nextID  int64
	calls   []tgCall
	handler func(method string, params map[string]any, callIndex int) (json.RawMessage, error)
}

func (m *transcribingMockClient) RequestWithContext(ctx context.Context, _ string, method string, params map[string]any, _ *gotgbot.RequestOpts) (json.RawMessage, error) {
	return m.record(method, params)
}

func (m *transcribingMockClient) GetAPIURL(*gotgbot.RequestOpts) string {
	return gotgbot.DefaultAPIURL
}

func (m *transcribingMockClient) FileURL(string, string, *gotgbot.RequestOpts) string {
	return ""
}

func (m *transcribingMockClient) record(method string, params map[string]any) (json.RawMessage, error) {
	copied := make(map[string]any, len(params))
	for k, v := range params {
		copied[k] = v
	}
	m.mu.Lock()
	idx := len(m.calls)
	m.calls = append(m.calls, tgCall{method: method, params: copied})
	handler := m.handler
	m.mu.Unlock()

	if handler != nil {
		return handler(method, copied, idx)
	}
	if method == "deleteMessage" {
		return json.RawMessage("true"), nil
	}
	m.mu.Lock()
	m.nextID++
	id := m.nextID
	m.mu.Unlock()
	if mid, ok := params["message_id"].(int64); ok && mid != 0 {
		id = mid
	}
	return json.Marshal(map[string]any{"message_id": id})
}

func (m *transcribingMockClient) snapshot() []tgCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]tgCall, len(m.calls))
	copy(out, m.calls)
	return out
}

func newTranscribingTestChannel(t *testing.T) (*Channel, *transcribingMockClient) {
	t.Helper()
	client := &transcribingMockClient{nextID: 100}
	c := &Channel{
		host:      &fakeHost{},
		bot:       &gotgbot.Bot{Token: "test", BotClient: client},
		ctx:       t.Context(),
		rate:      newRateLimiter(),
		endpoints: []string{""},
	}
	t.Cleanup(c.stopCardEditRetries)
	return c, client
}

func TestTranscribingTextFormatting(t *testing.T) {
	got := transcribingText(c3types.TranscribingArgs{
		Service: "OpenRouter",
		Model:   "google/gemini-3.7-flash",
	}, movingSign)
	want := movingSign + " Transcribing…\n<i>OpenRouter · google/gemini-3.7-flash</i>"
	if got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
	if strings.Contains(got, "🎤") || strings.Contains(got, "via ") {
		t.Fatalf("unexpected microphone or 'via ' prefix: %q", got)
	}

	if got := transcribingText(c3types.TranscribingArgs{Note: "starting…"}, plainSign); got != "⏳ Transcribing…\n<i>starting…</i>" {
		t.Fatalf("note format = %q", got)
	}
	if got := transcribingText(c3types.TranscribingArgs{Service: "whisper"}, plainSign); got != "⏳ Transcribing…\n<i>whisper</i>" {
		t.Fatalf("service-only format = %q", got)
	}
	if got := transcribingText(c3types.TranscribingArgs{}, plainSign); got != "⏳ Transcribing…" {
		t.Fatalf("empty second line = %q", got)
	}
	if got := transcribingText(c3types.TranscribingArgs{Service: "A<B>", Model: "m&1"}, plainSign); got != "⏳ Transcribing…\n<i>A&lt;B&gt; · m&amp;1</i>" {
		t.Fatalf("escaped format = %q", got)
	}
}

func TestShowTranscribingSendEditAndSharedSignFallback(t *testing.T) {
	c, client := newTranscribingTestChannel(t)
	topic := int64(55)

	id, err := c.ShowTranscribing(c3types.TranscribingArgs{
		ChatID:  42,
		TopicID: &topic,
		ReplyTo: 90,
		Service: "OpenRouter",
		Model:   "google/gemini-3.7-flash",
	})
	if err != nil || id != 101 {
		t.Fatalf("initial ShowTranscribing = (%d, %v), want (101, nil)", id, err)
	}
	calls := client.snapshot()
	if len(calls) != 1 || calls[0].method != "sendMessage" {
		t.Fatalf("calls = %+v", calls)
	}
	if calls[0].params["disable_notification"] != true || calls[0].params["parse_mode"] != "HTML" || calls[0].params["message_thread_id"] != topic {
		t.Fatalf("unexpected send params: %+v", calls[0].params)
	}
	if c.LastMessage(42, &topic) != 101 {
		t.Fatalf("topics.record not updated: LastMessage=%d", c.LastMessage(42, &topic))
	}

	// Edit the same message; "message is not modified" counts as success.
	client.handler = func(method string, _ map[string]any, _ int) (json.RawMessage, error) {
		return nil, &gotgbot.TelegramError{Code: 400, Description: "Bad Request: message is not modified"}
	}
	id, err = c.ShowTranscribing(c3types.TranscribingArgs{
		ChatID:  42,
		TopicID: &topic,
		Message: 101,
		Service: "OpenRouter",
		Model:   "google/gemini-3.7-flash",
	})
	if err != nil || id != 101 {
		t.Fatalf("not-modified edit = (%d, %v), want (101, nil)", id, err)
	}

	// Moving sign refused -> falls back to plainSign and shares c.hasNoMoving with ShowWork.
	client.handler = func(method string, params map[string]any, _ int) (json.RawMessage, error) {
		if text, ok := params["text"].(string); ok && strings.Contains(text, "tg-emoji") {
			return nil, &gotgbot.TelegramError{Code: 400, Description: "Bad Request: custom emoji not allowed"}
		}
		if rich, ok := params["rich_message"].(map[string]any); ok {
			if h, ok := rich["html"].(string); ok && strings.Contains(h, "tg-emoji") {
				return nil, &gotgbot.TelegramError{Code: 400, Description: "Bad Request: custom emoji not allowed"}
			}
		}
		return json.Marshal(map[string]any{"message_id": 202})
	}
	id, err = c.ShowTranscribing(c3types.TranscribingArgs{
		ChatID:  -100,
		ReplyTo: 12,
		Service: "Soniox",
		Model:   "stt-async-v5",
	})
	if err != nil || id != 202 || !c.hasNoMoving.Load() {
		t.Fatalf("sign fallback: id=%d err=%v hasNoMoving=%v", id, err, c.hasNoMoving.Load())
	}
	// ShowWork must now use plainSign directly (single call, no tg-emoji retry).
	beforeWork := len(client.snapshot())
	if _, err := c.ShowWork(-100, nil, 0, workLines, 1, ""); err != nil {
		t.Fatalf("ShowWork after shared fallback: %v", err)
	}
	afterWork := client.snapshot()[beforeWork:]
	if len(afterWork) != 1 {
		t.Fatalf("ShowWork made %d calls after hasNoMoving was already remembered, want 1", len(afterWork))
	}
}

func TestShowTranscribingBusyChatReturnsErrNotNow(t *testing.T) {
	c, client := newTranscribingTestChannel(t)
	// Drain more than half of private chat burst (5).
	for range 3 {
		_ = c.rate.Wait(t.Context(), 42)
	}
	if _, err := c.ShowTranscribing(c3types.TranscribingArgs{ChatID: 42, ReplyTo: 1}); !errors.Is(err, channel.ErrNotNow) {
		t.Fatalf("short chat: err = %v, want ErrNotNow", err)
	}
	if len(client.snapshot()) != 0 {
		t.Fatalf("busy chat must not call Telegram, got %+v", client.snapshot())
	}

	// Paused chat also returns ErrNotNow.
	c.rate.pause(-100, time.Minute)
	if _, err := c.ShowTranscribing(c3types.TranscribingArgs{ChatID: -100, ReplyTo: 1}); !errors.Is(err, channel.ErrNotNow) {
		t.Fatalf("paused chat: err = %v, want ErrNotNow", err)
	}
	if len(client.snapshot()) != 0 {
		t.Fatalf("paused chat must not call Telegram, got %+v", client.snapshot())
	}
}

func TestReadbackEditEachBand(t *testing.T) {
	replyTo := int64(10)
	tinyText := "Hello world."
	shortText, _ := rbSentenceDoc(1800, 100)
	deadzoneText, _ := rbSentenceDoc(6000, 120)
	longText, _ := rbSentenceDoc(11000, 120)
	hugeText, _ := rbSentenceDoc(40000, 120)

	cases := []struct {
		name        string
		transcript  string
		wantBand    readbackBand
		wantMethods []string
		wantRich    bool
	}{
		{"tiny", tinyText, bandTiny, []string{"editMessageText"}, false},
		{"short", shortText, bandShort, []string{"editMessageText"}, false},
		{"deadzone", deadzoneText, bandDeadzone, []string{"editMessageText"}, true},
		{"long", longText, bandLong, []string{"editMessageText"}, true},
		{"huge", hugeText, bandHuge, []string{"sendDocument", "deleteMessage"}, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, gotBand := renderReadbackWithSuffix(tc.transcript, "")
			if gotBand != tc.wantBand {
				t.Fatalf("fixture band = %s, want %s", gotBand, tc.wantBand)
			}
			c, client := newTranscribingTestChannel(t)
			id, err := c.SendReadbackWithHeld(c3types.ReadbackArgs{
				ChatID:     -100,
				ReplyTo:    &replyTo,
				Transcript: tc.transcript,
				Message:    77,
			}, 2)
			if err != nil {
				t.Fatalf("SendReadbackWithHeld: %v", err)
			}
			calls := client.snapshot()
			if len(calls) != len(tc.wantMethods) {
				t.Fatalf("calls = %+v, want methods %v", calls, tc.wantMethods)
			}
			for i, wantMethod := range tc.wantMethods {
				if calls[i].method != wantMethod {
					t.Fatalf("call[%d].method = %q, want %q", i, calls[i].method, wantMethod)
				}
			}
			if tc.wantBand == bandHuge {
				if calls[1].params["message_id"] != int64(77) {
					t.Fatalf("huge band did not delete old message 77: %+v", calls[1].params)
				}
				return
			}
			if id != 77 || calls[0].params["message_id"] != int64(77) {
				t.Fatalf("expected edit of message 77, got id=%d params=%+v", id, calls[0].params)
			}
			if tc.wantRich {
				rich, ok := calls[0].params["rich_message"].(map[string]any)
				if !ok || !strings.Contains(rich["html"].(string), "2 held in queue.") {
					t.Fatalf("expected rich_message.html with held count, got %+v", calls[0].params)
				}
			} else {
				text, _ := calls[0].params["text"].(string)
				if !strings.Contains(text, "Voice transcript") || !strings.Contains(text, "2 held in queue.") {
					t.Fatalf("expected HTML transcript with held count, got %q", text)
				}
			}
		})
	}
}

func TestReadbackEditFailuresEndInOneTranscript(t *testing.T) {
	replyTo := int64(10)

	t.Run("refused_falls_back_and_deletes_old", func(t *testing.T) {
		c, client := newTranscribingTestChannel(t)
		client.handler = func(method string, params map[string]any, _ int) (json.RawMessage, error) {
			if method == "editMessageText" {
				return nil, &gotgbot.TelegramError{Code: 400, Description: "Bad Request: message can't be edited"}
			}
			if method == "deleteMessage" {
				return json.RawMessage("true"), nil
			}
			return json.Marshal(map[string]any{"message_id": 250})
		}
		id, err := c.SendReadback(c3types.ReadbackArgs{
			ChatID: -100, ReplyTo: &replyTo, Transcript: "hello", Message: 77,
		})
		if err != nil || id != 250 {
			t.Fatalf("got (%d, %v), want (250, nil)", id, err)
		}
		calls := client.snapshot()
		want := []string{"editMessageText", "sendMessage", "deleteMessage"}
		if len(calls) != len(want) {
			t.Fatalf("calls = %+v, want %v", calls, want)
		}
		for i, m := range want {
			if calls[i].method != m {
				t.Fatalf("call[%d] = %q, want %q", i, calls[i].method, m)
			}
		}
		if calls[2].params["message_id"] != int64(77) {
			t.Fatalf("deleted %v, want 77", calls[2].params["message_id"])
		}
	})

	t.Run("unknown_outcome_retries_edit_once_and_accepts_not_modified", func(t *testing.T) {
		c, client := newTranscribingTestChannel(t)
		edits := 0
		client.handler = func(method string, _ map[string]any, _ int) (json.RawMessage, error) {
			if method == "editMessageText" {
				edits++
				if edits == 1 {
					return nil, errors.New("unexpected EOF")
				}
				return nil, &gotgbot.TelegramError{Code: 400, Description: "Bad Request: message is not modified"}
			}
			t.Fatalf("unexpected fallback call %s", method)
			return nil, nil
		}
		id, err := c.SendReadback(c3types.ReadbackArgs{
			ChatID: -100, ReplyTo: &replyTo, Transcript: "hello", Message: 77,
		})
		if err != nil || id != 77 || edits != 2 {
			t.Fatalf("got id=%d err=%v edits=%d; want id=77 err=nil edits=2", id, err, edits)
		}
	})

	t.Run("429_on_edit_falls_back_to_new_message_and_deletes_old", func(t *testing.T) {
		c, client := newTranscribingTestChannel(t)
		client.handler = func(method string, _ map[string]any, _ int) (json.RawMessage, error) {
			if method == "editMessageText" {
				return nil, &gotgbot.TelegramError{Code: 429, Description: "Too Many Requests"}
			}
			if method == "deleteMessage" {
				return json.RawMessage("true"), nil
			}
			return json.Marshal(map[string]any{"message_id": 300})
		}
		id, err := c.SendReadback(c3types.ReadbackArgs{
			ChatID: -100, ReplyTo: &replyTo, Transcript: "hello", Message: 77,
		})
		if err != nil || id != 300 {
			t.Fatalf("got (%d, %v), want (300, nil)", id, err)
		}
		calls := client.snapshot()
		if len(calls) != 3 || calls[0].method != "editMessageText" || calls[1].method != "sendMessage" || calls[2].method != "deleteMessage" {
			t.Fatalf("calls = %+v", calls)
		}
	})

	t.Run("all_429_schedules_late_fallback_edit", func(t *testing.T) {
		c, client := newTranscribingTestChannel(t)
		c.cardEditRetryDelay = 20 * time.Millisecond
		lateEditDone := make(chan string, 1)
		var mu sync.Mutex
		allowLate := false
		client.handler = func(method string, params map[string]any, _ int) (json.RawMessage, error) {
			mu.Lock()
			ok := allowLate
			mu.Unlock()
			if ok && method == "editMessageText" {
				text, _ := params["text"].(string)
				select {
				case lateEditDone <- text:
				default:
				}
				return json.Marshal(map[string]any{"message_id": 77})
			}
			return nil, &gotgbot.TelegramError{Code: 429, Description: "Too Many Requests"}
		}
		_, err := c.SendReadback(c3types.ReadbackArgs{
			ChatID: -100, ReplyTo: &replyTo, Transcript: "hello", Message: 77,
		})
		if err == nil {
			t.Fatal("expected error when edit and all fallback sends 429")
		}
		mu.Lock()
		allowLate = true
		mu.Unlock()
		select {
		case got := <-lateEditDone:
			if got != readbackFallbackEditNotice {
				t.Fatalf("late edit text = %q, want %q", got, readbackFallbackEditNotice)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("late fallback edit did not run")
		}
	})
}
