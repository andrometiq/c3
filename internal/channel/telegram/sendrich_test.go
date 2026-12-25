package telegram

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"regexp"
	"strings"
	"testing"
	"unicode/utf16"

	"github.com/PaulSonOfLars/gotgbot/v2"
	"golang.org/x/time/rate"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/capability"
)

// A normal 3-column GFM table with an alignment delimiter row and inline styling
// in a cell — the canonical rich-eligible reply.
const sampleTable = "| Name | Role | Notes |\n" +
	"|:-----|:----:|------:|\n" +
	"| Ada  | **Lead** | `wip` |\n" +
	"| Bob  | Eng  | done |"

// wideTable has 21 header columns — one over the maxRichColumns (20) cap.
func wideTable() string {
	hdr := make([]string, 21)
	del := make([]string, 21)
	row := make([]string, 21)
	for i := range hdr {
		hdr[i] = "c"
		del[i] = "---"
		row[i] = "x"
	}
	return "| " + strings.Join(hdr, " | ") + " |\n" +
		"| " + strings.Join(del, " | ") + " |\n" +
		"| " + strings.Join(row, " | ") + " |"
}

func TestWhatGoesOutAsOneRichMessage(t *testing.T) {
	rows := func(n int) string { return "| a | b |\n| --- | --- |" + strings.Repeat("\n| x | y |", n) }
	cases := []struct {
		name   string
		markup c3types.Markup
		text   string
		want   bool
	}{
		{"table", c3types.MarkupMarkdown, sampleTable, true},
		{"table, default markup", "", sampleTable, true},
		{"no table", c3types.MarkupMarkdown, "just some prose, no table", false},
		{"too many columns", c3types.MarkupMarkdown, wideTable(), false},
		{"long, without a table", "", strings.Repeat("some words\n\n", 400), true},
		{"long, as plain text", c3types.MarkupNone, strings.Repeat("some words\n\n", 400), false},
		{"native markup", c3types.MarkupNative, sampleTable, false},
		{"plain text", c3types.MarkupNone, sampleTable, false},
		{"a part that folds", "", "Working\n\n<details><summary>More</summary>\n\n- a\n\n</details>", true},
		{"a fold that doesn't close", "", "<details><summary>More</summary>\ntext", false},
		{"the tag within a line", "", "It writes <details><summary> first.", false},
		{"a part that folds, as plain text", c3types.MarkupNone, "<details><summary>More</summary>\n\n- a\n\n</details>", false},
		{"a pipe in prose", c3types.MarkupMarkdown, "a | b is not a table", false},
		{"a table after a one-line code block", c3types.MarkupMarkdown, "```go test```\n\n" + sampleTable, true},
		{"as many rows as fit", "", rows(maxRichBlocks - 2), true},
		{"one row too many", "", rows(maxRichBlocks - 1), false},
		{"too many rows in several tables", "", rows(200) + "\n\n" + rows(200) + "\n\n" + rows(200), false},
		{"too long", "", sampleTable + "\n" + strings.Repeat("x", maxRichChars), false},
		{"long in another script", "", sampleTable + "\n" + strings.Repeat("த", maxRichChars/2), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := capability.FitsRich(New().Capabilities(), c3types.Outbound{Markup: tc.markup, Text: tc.text}); got != tc.want {
				t.Errorf("one rich message = %v, want %v", got, tc.want)
			}
		})
	}
}

// richRefuser answers sendRichMessage with an error when the text is longer
// than takes, and keeps what was sent.
type richRefuser struct {
	captureBotClient
	err   error
	takes int
	sent  []string // method + " " + text

	breaksAfter int // so many messages, if not 0
}

var tags = regexp.MustCompile("<[^>]*>")

func (r *richRefuser) RequestWithContext(ctx context.Context, token, method string, params map[string]any, opts *gotgbot.RequestOpts) (json.RawMessage, error) {
	text, _ := params["text"].(string)
	if rich, ok := params["rich_message"].(map[string]any); ok {
		text = rich["markdown"].(string)
		if r.err != nil && len(text) > r.takes {
			return nil, r.err
		}
	}
	if method == "sendMessage" {
		shown := html.UnescapeString(tags.ReplaceAllString(text, ""))
		if len(utf16.Encode([]rune(shown))) > maxMessageRunes {
			return nil, &gotgbot.TelegramError{Code: 400, Description: "Bad Request: message is too long"}
		}
		if r.breaksAfter > 0 && len(r.sent) == r.breaksAfter {
			return nil, &gotgbot.TelegramError{Code: 429, Description: "Too Many Requests"}
		}
	}
	r.sent = append(r.sent, method+" "+text)
	return r.captureBotClient.RequestWithContext(ctx, token, method, params, opts)
}

func TestAnEditKeepsARichMessageRich(t *testing.T) {
	long := strings.Repeat("some words\n\n", 400)
	for name, test := range map[string]struct {
		text   string
		refuse error
		isRich bool
		isErr  bool
	}{
		"table":        {text: sampleTable, isRich: true},
		"long":         {text: long, isRich: true},
		"short":        {text: "words"},
		"refused":      {text: sampleTable, refuse: &gotgbot.TelegramError{Code: 400, Description: "Bad Request: can't parse"}},
		"not modified": {text: sampleTable, refuse: &gotgbot.TelegramError{Code: 400, Description: "Bad Request: message is not modified"}, isErr: true},
		"maybe done":   {text: sampleTable, refuse: context.DeadlineExceeded, isErr: true},
	} {
		t.Run(name, func(t *testing.T) {
			client := &richRefuser{err: test.refuse}
			c := &Channel{host: &fakeHost{}, bot: &gotgbot.Bot{Token: "test", BotClient: client}, ctx: t.Context(), rate: newRateLimiter(), endpoints: []string{""}}
			_, err := c.EditMessage(c3types.EditArgs{ChatID: 42, MessageID: 7, Text: test.text, Buttons: [][]c3types.Button{{{Text: "Yes", Data: "yes"}}}})
			if test.isErr {
				if err == nil || len(client.sent) != 0 {
					t.Fatalf("err %v, sent %q", err, client.sent)
				}
				return
			}
			_, isRich := client.params["rich_message"]
			if err != nil || client.method != "editMessageText" || isRich != test.isRich || client.params["message_id"] != int64(7) || client.params["reply_markup"] == nil {
				t.Errorf("err %v, %s with %v", err, client.method, client.params)
			}
		})
	}
}

func TestABadKeyboardIsNoFailureOfTelegram(t *testing.T) {
	client := &richRefuser{}
	c := &Channel{host: &fakeHost{}, bot: &gotgbot.Bot{Token: "test", BotClient: client}, ctx: t.Context(), rate: newRateLimiter(), endpoints: []string{""}, reach: newReachability()}
	for range 6 {
		if _, err := c.SendReply(c3types.ReplyArgs{ChatID: 42, Text: sampleTable, Buttons: [][]c3types.Button{{{Text: "Yes", Data: strings.Repeat("x", 65)}}}}); err == nil {
			t.Fatal("no error")
		}
	}
	if len(client.sent) != 0 || c.reach.isDown() {
		t.Errorf("sent %q, down %v", client.sent, c.reach.isDown())
	}
}

func TestALongReplyWithTablesIsOneMessage(t *testing.T) {
	var b strings.Builder
	for table := range 3 {
		fmt.Fprintf(&b, "## Part %d\n\n| Name | Size |\n|---|---|\n", table)
		for row := range 100 {
			fmt.Fprintf(&b, "| tool_%d_%03d_%s | %d |\n", table, row, strings.Repeat("name", row%30), row)
		}
		b.WriteString("\n")
	}
	text := strings.TrimSpace(b.String())
	refused := func(code int) error { return &gotgbot.TelegramError{Code: code, Description: "no"} }
	for _, tc := range []struct {
		name    string
		err     error
		takes   int
		buttons bool
		want    string // "one", "several" or "error"
	}{
		{name: "taken", want: "one"},
		{name: "refused for its length", err: refused(400), takes: maxMessageRunesSource, want: "several"},
		{name: "refused always", err: refused(400), want: "several"},
		{name: "server without rich messages", err: refused(404), want: "several"},
		{name: "server error", err: refused(502), want: "error"},
		{name: "timeout", err: context.DeadlineExceeded, want: "error"},
		{name: "with buttons", buttons: true, want: "one"},
		{name: "refused with buttons", err: refused(400), buttons: true, want: "several"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &richRefuser{err: tc.err, takes: tc.takes}
			c := &Channel{host: &fakeHost{}, bot: &gotgbot.Bot{Token: "test", BotClient: client}, ctx: t.Context(), rate: newRateLimiter(), endpoints: []string{""}}
			c.rate.perChat[42] = rate.NewLimiter(rate.Inf, 1)
			out := c3types.Outbound{ChatID: 42, Text: text, Markup: c3types.MarkupMarkdown}
			if tc.buttons {
				out.Buttons = [][]c3types.Button{{{Text: "Yes", Data: "yes"}}}
			}
			parts, _, _, err := capability.Gate(c.Capabilities(), out)
			if err != nil || len(parts) != 1 {
				t.Fatalf("the gate made %d parts, err %v", len(parts), err)
			}
			for _, part := range parts {
				if _, err = c.SendReply(part); err != nil {
					break
				}
			}
			switch all := strings.Join(client.sent, "\n"); tc.want {
			case "one":
				if err != nil || len(client.sent) != 1 || client.sent[0] != "sendRichMessage "+toRichMarkdown(text) || strings.Count(client.sent[0], "tool_") != 300 {
					t.Errorf("err %v, %d messages", err, len(client.sent))
				}
			case "error":
				if err == nil || len(client.sent) != 0 {
					t.Errorf("err %v, %d messages: it may have been posted already, so nothing is sent again", err, len(client.sent))
				}
			case "several":
				if err != nil || len(client.sent) < 2 {
					t.Fatalf("err %v, %d messages", err, len(client.sent))
				}
				for table := range 3 {
					for row := range 100 {
						if n := strings.Count(all, fmt.Sprintf("tool_%d_%03d_", table, row)); n != 1 {
							t.Errorf("row %d of table %d was sent %d times", row, table, n)
						}
					}
				}
				for _, sent := range client.sent {
					if first := strings.Index(sent, "tool_"); first >= 0 && !strings.Contains(sent[:first], "Name") {
						t.Errorf("a piece of a table has no header: %.80q", sent)
					}
				}
			}
		})
	}
}

func TestAFallbackThatBreaksOffHasTheFirstPartsID(t *testing.T) {
	client := &richRefuser{err: &gotgbot.TelegramError{Code: 400, Description: "no"}, breaksAfter: 1}
	c := &Channel{host: &fakeHost{}, bot: &gotgbot.Bot{Token: "test", BotClient: client}, ctx: t.Context(), rate: newRateLimiter(), endpoints: []string{""}}
	c.rate.perChat[42] = rate.NewLimiter(rate.Inf, 1)
	id, err := c.SendReply(c3types.Outbound{ChatID: 42, Text: sampleTable + "\n\n" + strings.Repeat("word ", 2000)})
	if err == nil || id == 0 {
		t.Errorf("id %d, err %v: the broker must see that something has arrived", id, err)
	}
}

// TestBuildRichParams_Shape pins the sendRichMessage param-builder shape:
// chat_id, rich_message.markdown, the optional message_thread_id (topic), and
// the optional reply_parameters (reply).
func TestBuildRichParams_Shape(t *testing.T) {
	t.Run("minimal (no topic, no reply)", func(t *testing.T) {
		p := buildRichParams(-100, sampleTable, nil, nil)
		if got, ok := p["chat_id"].(int64); !ok || got != -100 {
			t.Errorf("chat_id = %v; want int64(-100)", p["chat_id"])
		}
		rm, ok := p["rich_message"].(map[string]any)
		if !ok {
			t.Fatalf("rich_message missing or wrong type: %T", p["rich_message"])
		}
		if md, ok := rm["markdown"].(string); !ok || md != sampleTable {
			t.Errorf("rich_message.markdown = %q; want the original markdown", rm["markdown"])
		}
		// No html dialect key (markdown-only in this phase).
		if _, exists := rm["html"]; exists {
			t.Error("rich_message must NOT carry an html key (markdown dialect only)")
		}
		if _, exists := p["message_thread_id"]; exists {
			t.Error("message_thread_id must be ABSENT when no topic is set")
		}
		if _, exists := p["reply_parameters"]; exists {
			t.Error("reply_parameters must be ABSENT when not replying")
		}
	})

	t.Run("with topic and reply", func(t *testing.T) {
		topic := int64(42)
		replyTo := int64(777)
		p := buildRichParams(-100, sampleTable, &topic, &replyTo)
		if got, ok := p["message_thread_id"].(int64); !ok || got != 42 {
			t.Errorf("message_thread_id = %v; want int64(42)", p["message_thread_id"])
		}
		rp, ok := p["reply_parameters"].(map[string]any)
		if !ok {
			t.Fatalf("reply_parameters missing or wrong type: %T", p["reply_parameters"])
		}
		if got, ok := rp["message_id"].(int64); !ok || got != 777 {
			t.Errorf("reply_parameters.message_id = %v; want int64(777)", rp["message_id"])
		}
		if got, ok := rp["allow_sending_without_reply"].(bool); !ok || !got {
			t.Errorf("reply_parameters.allow_sending_without_reply = %v; want true", rp["allow_sending_without_reply"])
		}
	})
}

// TestRichTablesEnabled_On guards the ON reality: rich-tables was intentionally
// enabled (commit 0c13abf flipped richTablesEnabled=true) after the GFM-table →
// native RichBlockTable render was live-verified on Android 2026-06-17. The
// switch must stay ON and Capabilities().RichTables must reflect it. If this
// fails, the switch was flipped back OFF by accident — do NOT "fix" by disabling
// rich-tables; it is correctly ON.
func TestRichTablesEnabled_On(t *testing.T) {
	if !richTablesEnabled {
		t.Error("richTablesEnabled must be true (intentionally ON; live-verified on Android 2026-06-17)")
	}
	if caps := New().Capabilities(); !caps.RichTables {
		t.Error("Capabilities().RichTables must reflect the ON switch (true)")
	}
}

func TestSendReply_TableWithButtonsOrNoPreview(t *testing.T) {
	newChan := func(client *captureBotClient) *Channel {
		return &Channel{
			bot:       &gotgbot.Bot{Token: "test", BotClient: client},
			ctx:       context.Background(),
			rate:      newRateLimiter(),
			endpoints: []string{""},
		}
	}

	t.Run("buttons go under the rich message", func(t *testing.T) {
		client := &captureBotClient{}
		c := newChan(client)
		_, err := c.SendReply(c3types.ReplyArgs{
			ChatID:  42,
			Text:    sampleTable,
			Buttons: [][]c3types.Button{{{Text: "Approve", Data: "ask:1:0"}}},
		})
		if err != nil {
			t.Fatalf("SendReply: %v", err)
		}
		if client.method != "sendRichMessage" || client.params["reply_markup"] == nil {
			t.Fatalf("%s with the keyboard %v", client.method, client.params["reply_markup"])
		}
	})

	t.Run("disable_link_preview falls back to sendMessage", func(t *testing.T) {
		client := &captureBotClient{}
		c := newChan(client)
		_, err := c.SendReply(c3types.ReplyArgs{
			ChatID:             42,
			Text:               sampleTable,
			Markup:             c3types.MarkupMarkdown,
			DisableLinkPreview: true,
		})
		if err != nil {
			t.Fatalf("SendReply: %v", err)
		}
		if client.method != "sendMessage" {
			t.Fatalf("method = %q; want sendMessage so link preview stays disabled", client.method)
		}
		opts, ok := client.params["link_preview_options"].(*gotgbot.LinkPreviewOptions)
		if !ok || opts == nil || !opts.IsDisabled {
			t.Fatalf("link_preview_options = %#v; want is_disabled=true", client.params["link_preview_options"])
		}
	})

	t.Run("plain table still uses sendRichMessage", func(t *testing.T) {
		client := &captureBotClient{}
		c := newChan(client)
		if _, err := c.SendReply(c3types.ReplyArgs{ChatID: 42, Text: sampleTable}); err != nil {
			t.Fatalf("SendReply: %v", err)
		}
		if client.method != "sendRichMessage" {
			t.Fatalf("method = %q; want sendRichMessage", client.method)
		}
	})
}

// Telegram names an edit that is too long in another way than a new message.
func TestAnEditThatIsTooLongAsHTMLGoesOutAsText(t *testing.T) {
	for _, said := range []string{"Bad Request: message is too long", "Bad Request: MESSAGE_TOO_LONG"} {
		client := &htmlRefuser{err: &gotgbot.TelegramError{Code: 400, Description: said}}
		c := &Channel{host: &fakeHost{}, bot: &gotgbot.Bot{Token: "test", BotClient: client}, ctx: t.Context(), rate: newRateLimiter(), endpoints: []string{""}}
		c.rate.perChat[42] = rate.NewLimiter(rate.Inf, 1)
		if _, err := c.EditMessage(c3types.EditArgs{ChatID: 42, MessageID: 7, Text: "**done**", Markup: c3types.MarkupMarkdown}); err != nil || client.text != "**done**" {
			t.Errorf("%s: %q arrived, %v", said, client.text, err)
		}
	}
}

// htmlRefuser takes a message only as plain text.
type htmlRefuser struct {
	captureBotClient
	err  error
	text string
}

func (r *htmlRefuser) RequestWithContext(ctx context.Context, token, method string, params map[string]any, opts *gotgbot.RequestOpts) (json.RawMessage, error) {
	if params["parse_mode"] == "HTML" {
		return nil, r.err
	}
	r.text, _ = params["text"].(string)
	return r.captureBotClient.RequestWithContext(ctx, token, method, params, opts)
}

// An ordinary message has no parts that fold, and shows their tags as they are.
func TestARefusedMessageShowsNoFoldTags(t *testing.T) {
	const text = "Done.\n\n<details><summary>All the checks</summary>\n\nfine\n\n</details>\n\n<details>\n<summary>More</summary>\n\nalso fine\n</details>\n\n<details open>\n<summary>Open</summary>\nseen\n</details>\n\n```html\n<details>\n<summary>Code</summary>\n</details>\n```\n\n" + sampleTable
	client := &richRefuser{err: &gotgbot.TelegramError{Code: 400, Description: "Bad Request: can't parse"}}
	c := &Channel{host: &fakeHost{}, bot: &gotgbot.Bot{Token: "test", BotClient: client}, ctx: t.Context(), rate: newRateLimiter(), endpoints: []string{""}}
	if _, err := c.SendReply(c3types.ReplyArgs{ChatID: 42, Text: text}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.EditMessage(c3types.EditArgs{ChatID: 42, MessageID: 7, Text: text}); err != nil {
		t.Fatal(err)
	}
	if len(client.sent) != 2 {
		t.Fatalf("sent %q", client.sent)
	}
	for _, sent := range client.sent {
		if strings.Count(sent, "details") != 2 || strings.Count(sent, "summary") != 2 || !strings.Contains(sent, "&lt;details&gt;\n&lt;summary&gt;Code&lt;/summary&gt;\n&lt;/details&gt;") ||
			!strings.Contains(sent, "<b>All the checks</b>") || !strings.Contains(sent, "<b>More</b>") || !strings.Contains(sent, "<b>Open</b>") {
			t.Errorf("sent %q", sent)
		}
	}
}
