package telegram

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/PaulSonOfLars/gotgbot/v2"

	"github.com/Andrometiq/c3/internal/c3types"
)

type stubTimeoutErr struct{}

func (stubTimeoutErr) Error() string   { return "timeout awaiting response headers" }
func (stubTimeoutErr) Timeout() bool   { return true }
func (stubTimeoutErr) Temporary() bool { return true }

type scriptedBotClient struct {
	mu      sync.Mutex
	calls   []string
	params  []map[string]any
	handler func(ctx context.Context, method string, params map[string]any, n int) (json.RawMessage, error)
}

func (s *scriptedBotClient) RequestWithContext(ctx context.Context, _ string, method string, params map[string]any, _ *gotgbot.RequestOpts) (json.RawMessage, error) {
	s.mu.Lock()
	n := len(s.calls)
	s.calls = append(s.calls, method)
	cp := make(map[string]any, len(params))
	for k, v := range params {
		cp[k] = v
	}
	s.params = append(s.params, cp)
	fn := s.handler
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, method, cp, n)
	}
	return json.RawMessage(`{"message_id":7,"date":0,"chat":{"id":42,"type":"private"}}`), nil
}

func (s *scriptedBotClient) GetAPIURL(*gotgbot.RequestOpts) string { return gotgbot.DefaultAPIURL }
func (s *scriptedBotClient) FileURL(string, string, *gotgbot.RequestOpts) string {
	return ""
}

func (s *scriptedBotClient) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

func TestTimeoutErrorSaysArrivalIsUnknownForRepliesEditsAndFiles(t *testing.T) {
	localFile := filepath.Join(t.TempDir(), "report.txt")
	if err := os.WriteFile(localFile, []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}

	timeoutErrs := map[string]error{
		"deadline exceeded": context.DeadlineExceeded,
		"http timeout":      stubTimeoutErr{},
	}

	for errName, sendErr := range timeoutErrs {
		for name, call := range map[string]func(*Channel) error{
			"plain reply": func(c *Channel) error {
				_, err := c.SendReply(c3types.ReplyArgs{ChatID: 42, Text: "hello"})
				return err
			},
			"rich reply": func(c *Channel) error {
				_, err := c.SendReply(c3types.ReplyArgs{ChatID: 42, Text: richTableText})
				return err
			},
			"plain edit": func(c *Channel) error {
				_, err := c.EditMessage(c3types.EditArgs{ChatID: 42, MessageID: 7, Text: "updated"})
				return err
			},
			"rich edit": func(c *Channel) error {
				_, err := c.EditMessage(c3types.EditArgs{ChatID: 42, MessageID: 7, Text: richTableText})
				return err
			},
			"local file": func(c *Channel) error {
				_, err := c.SendReply(c3types.ReplyArgs{ChatID: 42, Media: []c3types.MediaItem{{Kind: c3types.MediaFile, Path: localFile}}})
				return err
			},
			"url file": func(c *Channel) error {
				_, err := c.SendReply(c3types.ReplyArgs{ChatID: 42, Media: []c3types.MediaItem{{Kind: c3types.MediaFile, URL: "https://example.com/a.pdf"}}})
				return err
			},
		} {
			t.Run(errName+"/"+name, func(t *testing.T) {
				client := &scriptedBotClient{
					handler: func(context.Context, string, map[string]any, int) (json.RawMessage, error) {
						return nil, sendErr
					},
				}
				c := &Channel{
					host:      &fakeHost{},
					bot:       &gotgbot.Bot{Token: "123:secret", BotClient: client},
					ctx:       context.Background(),
					rate:      newRateLimiter(),
					reach:     newReachability(),
					endpoints: []string{""},
				}
				err := call(c)
				if err == nil {
					t.Fatal("expected timeout error")
				}
				got := err.Error()
				if !strings.Contains(got, "not known whether") || !strings.Contains(got, "look in the chat before sending") {
					t.Fatalf("error = %q; want uncertain-arrival and check-chat guidance", got)
				}
				if client.count() != 1 {
					t.Fatalf("requests = %d, want 1 (no retries)", client.count())
				}
			})
		}
	}
}

func TestUncertainTimeoutWordingScopedToTimeoutsAndRepliesEditsFiles(t *testing.T) {
	nonTimeoutErrs := map[string]error{
		"setup error":   &setupError{msg: "connection setup failed"},
		"dial timeout":  &net.OpError{Op: "dial", Net: "tcp", Err: stubTimeoutErr{}},
		"dns timeout":   &net.DNSError{Err: "i/o timeout", Name: "api.telegram.org", IsTimeout: true},
		"eof":           io.EOF,
		"telegram 400":  &gotgbot.TelegramError{Code: 400, Description: "Bad Request: chat not found"},
		"telegram 502":  &gotgbot.TelegramError{Code: 502, Description: "Bad Gateway"},
		"ctx cancelled": context.Canceled,
	}
	for name, sendErr := range nonTimeoutErrs {
		t.Run("reply/"+name, func(t *testing.T) {
			client := &scriptedBotClient{
				handler: func(context.Context, string, map[string]any, int) (json.RawMessage, error) {
					return nil, sendErr
				},
			}
			c := &Channel{
				host:      &fakeHost{},
				bot:       &gotgbot.Bot{Token: "123:secret", BotClient: client},
				ctx:       context.Background(),
				rate:      newRateLimiter(),
				reach:     newReachability(),
				endpoints: []string{""},
			}
			_, err := c.SendReply(c3types.ReplyArgs{ChatID: 42, Text: "hello"})
			if err == nil {
				t.Fatal("expected error")
			}
			if strings.Contains(err.Error(), "not known whether") {
				t.Fatalf("%s must not report uncertain arrival: %q", name, err)
			}
		})
	}

	t.Run("react timeout stays plain", func(t *testing.T) {
		client := &scriptedBotClient{
			handler: func(context.Context, string, map[string]any, int) (json.RawMessage, error) {
				return nil, context.DeadlineExceeded
			},
		}
		c := &Channel{
			host:      &fakeHost{},
			bot:       &gotgbot.Bot{Token: "123:secret", BotClient: client},
			ctx:       context.Background(),
			rate:      newRateLimiter(),
			reach:     newReachability(),
			endpoints: []string{""},
		}
		err := c.React(c3types.ReactArgs{ChatID: 42, MessageID: 7, Emoji: "👍"})
		if err == nil || strings.Contains(err.Error(), "not known whether") {
			t.Fatalf("React timeout err = %v; must not add reply/edit/file uncertain wording", err)
		}
	})

	t.Run("typing timeout stays plain", func(t *testing.T) {
		client := &scriptedBotClient{
			handler: func(context.Context, string, map[string]any, int) (json.RawMessage, error) {
				return nil, context.DeadlineExceeded
			},
		}
		c := &Channel{
			host:      &fakeHost{},
			bot:       &gotgbot.Bot{Token: "123:secret", BotClient: client},
			ctx:       context.Background(),
			rate:      newRateLimiter(),
			reach:     newReachability(),
			endpoints: []string{""},
		}
		err := c.SendTyping(42, nil)
		if err == nil || strings.Contains(err.Error(), "not known whether") {
			t.Fatalf("SendTyping timeout err = %v; must not add reply/edit/file uncertain wording", err)
		}
	})
}

func TestCardFinalEditRetriesOnceAndRespectsStop(t *testing.T) {
	t.Run("retries once and clears buttons", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			retried := make(chan struct{}, 1)
			client := &scriptedBotClient{
				handler: func(_ context.Context, _ string, _ map[string]any, n int) (json.RawMessage, error) {
					if n == 0 {
						return nil, &gotgbot.TelegramError{Code: 502, Description: "Bad Gateway"}
					}
					select {
					case retried <- struct{}{}:
					default:
					}
					return json.RawMessage(`{"message_id":7,"date":0,"chat":{"id":42,"type":"private"}}`), nil
				},
			}
			ctx, cancel := context.WithCancel(context.Background())
			c := &Channel{
				host:               &fakeHost{},
				bot:                &gotgbot.Bot{Token: "123:secret", BotClient: client},
				ctx:                ctx,
				cancel:             cancel,
				rate:               newRateLimiter(),
				reach:              newReachability(),
				endpoints:          []string{""},
				cardEditRetryDelay: 10 * time.Millisecond,
			}
			defer c.Stop()

			_, err := c.EditMessage(c3types.EditArgs{
				ChatID: 42, MessageID: 7, Text: "Approved", Markup: c3types.MarkupNone,
				Buttons: [][]c3types.Button{},
			})
			if err == nil {
				t.Fatal("first attempt must still return its error so the caller logs it")
			}
			time.Sleep(10 * time.Millisecond)
			synctest.Wait()
			select {
			case <-retried:
			default:
				t.Fatal("expected one retry of the failed card final edit")
			}
			time.Sleep(30 * time.Millisecond)
			synctest.Wait()
			if got := client.count(); got != 2 {
				t.Fatalf("total edit attempts = %d, want 2 (initial + 1 retry)", got)
			}
		})
	})

	t.Run("fails only once more and logs", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			host := &recordingHost{}
			client := &scriptedBotClient{
				handler: func(_ context.Context, _ string, _ map[string]any, _ int) (json.RawMessage, error) {
					return nil, &gotgbot.TelegramError{Code: 502, Description: "Bad Gateway"}
				},
			}
			ctx, cancel := context.WithCancel(context.Background())
			c := &Channel{
				host:               host,
				bot:                &gotgbot.Bot{Token: "123:secret", BotClient: client},
				ctx:                ctx,
				cancel:             cancel,
				rate:               newRateLimiter(),
				reach:              newReachability(),
				endpoints:          []string{""},
				cardEditRetryDelay: 10 * time.Millisecond,
			}
			_, err := c.EditMessage(c3types.EditArgs{
				ChatID: 42, MessageID: 8, Text: "Denied", Markup: c3types.MarkupNone,
				Buttons: [][]c3types.Button{},
			})
			if err == nil {
				t.Fatal("expected initial failure")
			}
			// Let the single retry finish and log before Stop cancels retryCtx.
			time.Sleep(10 * time.Millisecond)
			synctest.Wait()
			c.Stop()
			if got := client.count(); got != 2 {
				t.Fatalf("attempts = %d, want 2 (no infinite retries)", got)
			}
			if !host.hasLog("card edit retry failed") {
				t.Fatalf("expected retry failure log line, got %v", host.logsSnapshot())
			}
		})
	})

	t.Run("non-card and permanent 4xx edits do not retry", func(t *testing.T) {
		cases := []struct {
			name    string
			buttons [][]c3types.Button
			err     error
		}{
			{"nil buttons", nil, &gotgbot.TelegramError{Code: 502, Description: "Bad Gateway"}},
			{"non-empty buttons", [][]c3types.Button{{{Text: "A", Data: "a"}}}, &gotgbot.TelegramError{Code: 502, Description: "Bad Gateway"}},
			{"permanent 400", [][]c3types.Button{}, &gotgbot.TelegramError{Code: 400, Description: "Bad Request: message to edit not found"}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					client := &scriptedBotClient{
						handler: func(context.Context, string, map[string]any, int) (json.RawMessage, error) {
							return nil, tc.err
						},
					}
					ctx, cancel := context.WithCancel(context.Background())
					c := &Channel{
						host:               &fakeHost{},
						bot:                &gotgbot.Bot{Token: "123:secret", BotClient: client},
						ctx:                ctx,
						cancel:             cancel,
						rate:               newRateLimiter(),
						reach:              newReachability(),
						endpoints:          []string{""},
						cardEditRetryDelay: 5 * time.Millisecond,
					}
					defer c.Stop()
					_, _ = c.EditMessage(c3types.EditArgs{ChatID: 42, MessageID: 9, Text: "x", Markup: c3types.MarkupNone, Buttons: tc.buttons})
					time.Sleep(30 * time.Millisecond)
					synctest.Wait()
					if got := client.count(); got != 1 {
						t.Fatalf("%s: attempts = %d, want 1 (no retry)", tc.name, got)
					}
				})
			})
		}
	})

	t.Run("newer edit cancels stale pending retry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var texts []string
			var mu sync.Mutex
			client := &scriptedBotClient{
				handler: func(_ context.Context, _ string, params map[string]any, n int) (json.RawMessage, error) {
					mu.Lock()
					texts = append(texts, params["text"].(string))
					mu.Unlock()
					if n == 0 {
						return nil, &gotgbot.TelegramError{Code: 502, Description: "Bad Gateway"}
					}
					return json.RawMessage(`{"message_id":7,"date":0,"chat":{"id":42,"type":"private"}}`), nil
				},
			}
			ctx, cancel := context.WithCancel(context.Background())
			c := &Channel{
				host:               &fakeHost{},
				bot:                &gotgbot.Bot{Token: "123:secret", BotClient: client},
				ctx:                ctx,
				cancel:             cancel,
				rate:               newRateLimiter(),
				reach:              newReachability(),
				endpoints:          []string{""},
				cardEditRetryDelay: 50 * time.Millisecond,
			}
			defer c.Stop()

			_, _ = c.EditMessage(c3types.EditArgs{ChatID: 42, MessageID: 7, Text: "older", Markup: c3types.MarkupNone, Buttons: [][]c3types.Button{}})
			if _, err := c.EditMessage(c3types.EditArgs{ChatID: 42, MessageID: 7, Text: "newer", Markup: c3types.MarkupNone, Buttons: [][]c3types.Button{}}); err != nil {
				t.Fatalf("second edit: %v", err)
			}
			time.Sleep(90 * time.Millisecond)
			synctest.Wait()
			mu.Lock()
			defer mu.Unlock()
			if len(texts) != 2 || texts[0] != "older" || texts[1] != "newer" {
				t.Fatalf("sent texts = %v, want [older newer] (stale retry must be cancelled)", texts)
			}
		})
	})

	t.Run("Stop cancels pending and in-flight retry and waits for exit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			inFlight := make(chan struct{}, 1)
			var retryExited atomic.Bool
			client := &scriptedBotClient{
				handler: func(ctx context.Context, _ string, _ map[string]any, n int) (json.RawMessage, error) {
					if n == 0 {
						return nil, &gotgbot.TelegramError{Code: 502, Description: "Bad Gateway"}
					}
					inFlight <- struct{}{}
					<-ctx.Done()
					retryExited.Store(true)
					return nil, ctx.Err()
				},
			}
			ctx, cancel := context.WithCancel(context.Background())
			c := &Channel{
				host:               &fakeHost{},
				bot:                &gotgbot.Bot{Token: "123:secret", BotClient: client},
				ctx:                ctx,
				cancel:             cancel,
				rate:               newRateLimiter(),
				reach:              newReachability(),
				endpoints:          []string{""},
				cardEditRetryDelay: 5 * time.Millisecond,
			}
			_, _ = c.EditMessage(c3types.EditArgs{ChatID: 42, MessageID: 10, Text: "Done", Markup: c3types.MarkupNone, Buttons: [][]c3types.Button{}})
			time.Sleep(5 * time.Millisecond)
			synctest.Wait()
			select {
			case <-inFlight:
			default:
				t.Fatal("retry never entered in-flight request")
			}
			if err := c.Stop(); err != nil {
				t.Fatalf("Stop: %v", err)
			}
			if !retryExited.Load() {
				t.Fatal("Stop returned before the retry goroutine exited")
			}
			// After Stop, no new retry is scheduled.
			_, _ = c.EditMessage(c3types.EditArgs{ChatID: 42, MessageID: 11, Text: "After", Markup: c3types.MarkupNone, Buttons: [][]c3types.Button{}})
			c.cardRetryMu.Lock()
			pending := len(c.cardRetries)
			c.cardRetryMu.Unlock()
			if pending != 0 {
				t.Fatalf("pending retries after Stop = %d, want 0", pending)
			}
		})
	})

	t.Run("too-long final edit still clears buttons", func(t *testing.T) {
		var methods []string
		var clearMarkup any
		client := &scriptedBotClient{
			handler: func(_ context.Context, method string, params map[string]any, _ int) (json.RawMessage, error) {
				methods = append(methods, method)
				if method == "editMessageText" {
					return nil, &gotgbot.TelegramError{Code: 400, Description: "Bad Request: MESSAGE_TOO_LONG"}
				}
				if method == "editMessageReplyMarkup" {
					clearMarkup = params["reply_markup"]
					return json.RawMessage(`{"message_id":7,"date":0,"chat":{"id":42,"type":"private"}}`), nil
				}
				return json.RawMessage(`true`), nil
			},
		}
		ctx, cancel := context.WithCancel(context.Background())
		c := &Channel{
			host:      &fakeHost{},
			bot:       &gotgbot.Bot{Token: "123:secret", BotClient: client},
			ctx:       ctx,
			cancel:    cancel,
			rate:      newRateLimiter(),
			reach:     newReachability(),
			endpoints: []string{""},
		}
		defer c.Stop()

		_, err := c.EditMessage(c3types.EditArgs{
			ChatID: 42, MessageID: 7, Text: "question\n\n✅ answer", Markup: c3types.MarkupMarkdown,
			Buttons: [][]c3types.Button{},
		})
		if err == nil {
			t.Fatal("expected MESSAGE_TOO_LONG error to still be returned")
		}
		if len(methods) != 3 || methods[0] != "editMessageText" || methods[1] != "editMessageText" || methods[2] != "editMessageReplyMarkup" {
			t.Fatalf("methods = %v, want [editMessageText editMessageText editMessageReplyMarkup]", methods)
		}
		kb, ok := clearMarkup.(gotgbot.InlineKeyboardMarkup)
		if !ok || kb.InlineKeyboard == nil || len(kb.InlineKeyboard) != 0 {
			t.Fatalf("clear reply_markup = %#v, want non-nil empty InlineKeyboardMarkup", clearMarkup)
		}
	})

	t.Run("rich final edit explicitly clears buttons", func(t *testing.T) {
		client := &captureBotClient{}
		c := &Channel{
			host:      &fakeHost{},
			bot:       &gotgbot.Bot{Token: "123:secret", BotClient: client},
			ctx:       context.Background(),
			rate:      newRateLimiter(),
			reach:     newReachability(),
			endpoints: []string{""},
		}
		if _, err := c.EditMessage(c3types.EditArgs{
			ChatID: 42, MessageID: 7, Text: richTableText, Markup: c3types.MarkupMarkdown,
			Buttons: [][]c3types.Button{},
		}); err != nil {
			t.Fatalf("EditMessage: %v", err)
		}
		kb, ok := client.params["reply_markup"].(*gotgbot.InlineKeyboardMarkup)
		if !ok || kb == nil || kb.InlineKeyboard == nil || len(kb.InlineKeyboard) != 0 {
			t.Fatalf("rich reply_markup = %#v, want non-nil empty InlineKeyboardMarkup", client.params["reply_markup"])
		}
	})
}

type recordingHost struct {
	fakeHost
	mu   sync.Mutex
	logs []string
}

func (h *recordingHost) Logf(format string, args ...any) {
	h.mu.Lock()
	h.logs = append(h.logs, strings.TrimSpace(format))
	h.mu.Unlock()
}

func (h *recordingHost) hasLog(sub string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, l := range h.logs {
		if strings.Contains(l, sub) {
			return true
		}
	}
	return false
}

func (h *recordingHost) logsSnapshot() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.logs...)
}
