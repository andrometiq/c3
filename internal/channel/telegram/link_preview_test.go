package telegram

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/PaulSonOfLars/gotgbot/v2"

	"github.com/Andrometiq/c3/internal/c3types"
)

type captureBotClient struct {
	method string
	params map[string]any
}

func (c *captureBotClient) RequestWithContext(_ context.Context, _ string, method string, params map[string]any, _ *gotgbot.RequestOpts) (json.RawMessage, error) {
	c.method = method
	c.params = params
	return json.RawMessage(`{"message_id":123,"date":0,"chat":{"id":42,"type":"private"}}`), nil
}

func (*captureBotClient) GetAPIURL(*gotgbot.RequestOpts) string { return gotgbot.DefaultAPIURL }
func (*captureBotClient) FileURL(string, string, *gotgbot.RequestOpts) string {
	return ""
}

func TestSendReplyHonorsDisableLinkPreview(t *testing.T) {
	client := &captureBotClient{}
	channel := &Channel{
		bot:       &gotgbot.Bot{Token: "test", BotClient: client},
		ctx:       context.Background(),
		rate:      newRateLimiter(),
		endpoints: []string{""},
	}
	if _, err := channel.SendReply(c3types.ReplyArgs{
		ChatID: 42, Text: "https://device.example/auth#token",
		Markup: c3types.MarkupNone, DisableLinkPreview: true,
	}); err != nil {
		t.Fatalf("SendReply: %v", err)
	}
	if client.method != "sendMessage" {
		t.Fatalf("method=%q, want sendMessage", client.method)
	}
	options, ok := client.params["link_preview_options"].(*gotgbot.LinkPreviewOptions)
	if !ok || options == nil || !options.IsDisabled {
		t.Fatalf("link_preview_options=%#v, want is_disabled=true", client.params["link_preview_options"])
	}
}

// An edit without the option would bring the preview back.
func TestPromptsAndTheirEditsHaveNoLinkPreview(t *testing.T) {
	const table = "| a | b |\n|---|---|\n| https://example.com | 1 |"
	for name, send := range map[string]func(*Channel) error{
		"edit": func(c *Channel) error {
			_, err := c.EditMessage(c3types.EditArgs{ChatID: 42, MessageID: 7, Text: "https://example.com", Markup: c3types.MarkupNone, DisableLinkPreview: true})
			return err
		},
		"edit of a table": func(c *Channel) error {
			_, err := c.EditMessage(c3types.EditArgs{ChatID: 42, MessageID: 7, Text: table, DisableLinkPreview: true})
			return err
		},
		"approval card": func(c *Channel) error {
			_, err := c.SendApprovalCard(t.Context(), c3types.ReplyArgs{ChatID: 42, Text: "https://example.com"})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			client := &captureBotClient{}
			c := &Channel{bot: &gotgbot.Bot{Token: "test", BotClient: client}, ctx: t.Context(), rate: newRateLimiter(), endpoints: []string{""}}
			if err := send(c); err != nil {
				t.Fatal(err)
			}
			_, isRich := client.params["rich_message"]
			options, _ := client.params["link_preview_options"].(*gotgbot.LinkPreviewOptions)
			if isRich || options == nil || !options.IsDisabled {
				t.Errorf("%s with %v", client.method, client.params)
			}
		})
	}
}
