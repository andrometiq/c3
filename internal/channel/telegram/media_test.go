package telegram

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PaulSonOfLars/gotgbot/v2"

	"github.com/Andrometiq/c3/internal/c3types"
)

// Telegram counts a caption after reading its formatting, so tags, link
// addresses and escapes cost nothing.
func TestSendMedia_CaptionCountsWhatTheReaderSees(t *testing.T) {
	full := strings.Repeat("x", maxCaptionRunes)
	for _, tc := range []struct {
		name, caption string
		markup        c3types.Markup
		isTooLong     bool
	}{
		{name: "long link", caption: "[report](https://example.com/?q=" + full + ")"},
		{name: "bold at the limit", caption: "**" + full + "**"},
		{name: "escapes at the limit", caption: strings.Repeat("&", maxCaptionRunes)},
		{name: "own HTML at the limit", caption: `<a href="https://example.com">` + full + "</a>", markup: c3types.MarkupNative},
		{name: "one too many", caption: "**" + full + "x**", isTooLong: true},
		{name: "surrogate pairs count twice", caption: strings.Repeat("🙂", maxCaptionRunes/2+1), isTooLong: true},
		{name: "plain text keeps its signs", caption: "**" + full + "**", markup: c3types.MarkupNone, isTooLong: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &captureBotClient{}
			c := &Channel{bot: &gotgbot.Bot{Token: "test", BotClient: client}, ctx: context.Background(), rate: newRateLimiter(), endpoints: []string{""}}
			_, err := c.sendMedia(c3types.ReplyArgs{ChatID: -100, Markup: tc.markup},
				c3types.MediaItem{Kind: c3types.MediaPhoto, URL: "https://example.com/pic.png", Caption: tc.caption})
			if tc.isTooLong {
				if err == nil || !strings.Contains(err.Error(), "caption limit") || client.method != "" {
					t.Fatalf("err = %v after %q, want a refusal before the send", err, client.method)
				}
			} else if err != nil {
				t.Fatalf("refused: %v", err)
			}
		})
	}
}

// What the broker opened goes out, whatever stands at the path by now.
func TestSendMedia_SendsTheOpenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "report.pdf")
	if err := os.WriteFile(path, []byte("checked"), 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	client := &captureBotClient{}
	c := &Channel{bot: &gotgbot.Bot{Token: "test", BotClient: client}, ctx: context.Background(), rate: newRateLimiter(), endpoints: []string{""}}
	item := c3types.MediaItem{Kind: c3types.MediaFile, Path: path}
	item.SetFile(file)
	if _, err := c.sendMedia(c3types.ReplyArgs{ChatID: -100}, item); err != nil {
		t.Fatal(err)
	}
	upload, isFile := client.params["document"].(*gotgbot.FileReader)
	if !isFile {
		t.Fatalf("sent %#v", client.params["document"])
	}
	if sent, err := io.ReadAll(upload.Data); err != nil || string(sent) != "checked" || upload.Name != "report.pdf" {
		t.Errorf("sent %q as %q, %v", sent, upload.Name, err)
	}
}

// All of it is held in memory on its way.
func TestSendMedia_ReadsNoMoreThanTheLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "growing.log")
	if err := os.WriteFile(path, []byte("small"), 0o600); err != nil {
		t.Fatal(err)
	}
	client := &captureUploadBotClient{onReq: func(_ string, params map[string]any) {
		if err := os.Truncate(path, maxSendBytes+4096); err != nil {
			t.Error(err)
		}
		if n, err := io.Copy(io.Discard, params["document"].(*gotgbot.FileReader).Data); n != maxSendBytes || err != nil {
			t.Errorf("read %d bytes, %v", n, err)
		}
	}}
	c := &Channel{bot: &gotgbot.Bot{Token: "test", BotClient: client}, ctx: context.Background(), rate: newRateLimiter(), endpoints: []string{""}}
	if _, err := c.sendMedia(c3types.ReplyArgs{ChatID: -100}, c3types.MediaItem{Kind: c3types.MediaFile, Path: path}); err != nil {
		t.Fatal(err)
	}
}

// TestSendMedia_HonorsButtons is the M1 regression: the gate rides a kept inline
// keyboard on the FIRST emitted part, which may be a media part (a media reply
// with no text). sendMedia previously ignored args.Buttons, silently dropping
// the keyboard. It must now build the markup — proven here because an INVALID
// keyboard (an empty row) returns the build error before any bot call. Were the
// buttons still ignored, sendMedia would proceed past the build with no error.
// (A URL item with a short caption reaches the button build without a live bot or
// local file.)
func TestSendMedia_HonorsButtons(t *testing.T) {
	c := &Channel{}
	item := c3types.MediaItem{
		Kind:    c3types.MediaPhoto,
		URL:     "https://example.com/pic.png",
		Caption: "look",
	}
	args := c3types.ReplyArgs{ChatID: -100, Buttons: [][]c3types.Button{{}}} // empty row
	_, err := c.sendMedia(args, item)
	if err == nil || !strings.Contains(err.Error(), "row 1 is empty") {
		t.Fatalf("sendMedia must honor (build) args.Buttons; got %v", err)
	}
}

func TestSendMedia_MarkupNoneSendsPlainCaption(t *testing.T) {
	// Near-limit caption with markdown syntax that would expand past 1024 if converted
	// to HTML must succeed as raw plain text with empty parse_mode when MarkupNone is set.
	inner := strings.Repeat("a", maxCaptionRunes-4)
	raw := "**" + inner + "**"

	for _, tc := range []struct {
		name       string
		kind       c3types.MediaKind
		wantMethod string
		caption    string
	}{
		{name: "photo raw markdown", kind: c3types.MediaPhoto, wantMethod: "sendPhoto", caption: "**bold** _ital_ <tag> & raw"},
		{name: "file near-limit raw markdown", kind: c3types.MediaFile, wantMethod: "sendDocument", caption: raw},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &captureBotClient{}
			ch := &Channel{
				bot:       &gotgbot.Bot{Token: "test", BotClient: client},
				ctx:       context.Background(),
				rate:      newRateLimiter(),
				endpoints: []string{""},
			}
			_, err := ch.sendMedia(c3types.ReplyArgs{
				ChatID: 42,
				Markup: c3types.MarkupNone,
			}, c3types.MediaItem{
				Kind:    tc.kind,
				URL:     "https://example.com/pic.png",
				Caption: tc.caption,
			})
			if err != nil {
				t.Fatalf("sendMedia(%s): %v", tc.kind, err)
			}
			if client.method != tc.wantMethod {
				t.Fatalf("method = %q, want %q", client.method, tc.wantMethod)
			}
			if got, _ := client.params["caption"].(string); got != tc.caption {
				t.Fatalf("caption = %q, want raw %q", got, tc.caption)
			}
			if pm, _ := client.params["parse_mode"].(string); pm != "" {
				t.Fatalf("parse_mode = %q, want empty for MarkupNone", pm)
			}
		})
	}
}

func TestSendMedia_MarkupNativeKeepsHTMLUnescaped(t *testing.T) {
	client := &captureBotClient{}
	ch := &Channel{
		bot:       &gotgbot.Bot{Token: "test", BotClient: client},
		ctx:       context.Background(),
		rate:      newRateLimiter(),
		endpoints: []string{""},
	}
	const htmlCaption = "<b>Hello</b> &amp; <i>world</i>"
	_, err := ch.sendMedia(c3types.ReplyArgs{
		ChatID: 42,
		Markup: c3types.MarkupNative,
	}, c3types.MediaItem{
		Kind:    c3types.MediaPhoto,
		URL:     "https://example.com/pic.png",
		Caption: htmlCaption,
	})
	if err != nil {
		t.Fatalf("sendMedia MarkupNative: %v", err)
	}
	if got, _ := client.params["caption"].(string); got != htmlCaption {
		t.Fatalf("caption = %q, want unescaped %q", got, htmlCaption)
	}
	if pm, _ := client.params["parse_mode"].(string); pm != "HTML" {
		t.Fatalf("parse_mode = %q, want HTML", pm)
	}
}

func TestSendMedia_UploadNameAndExtensionSniffing(t *testing.T) {
	pngBytes, err := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8DwHwAFBQIAX8jx0gAAAABJRU5ErkJggg==")
	if err != nil {
		t.Fatal(err)
	}
	extlessPath := filepath.Join(t.TempDir(), "0123456789abcdef0123456789abcdef")
	if err := os.WriteFile(extlessPath, pngBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name     string
		itemName string
		wantName string
	}{
		{name: "explicit name hides storage file_id", itemName: "magic-pencil-crop.png", wantName: "magic-pencil-crop.png"},
		{name: "explicit path-traversal name sanitized", itemName: "../../evil/crop.webp", wantName: "crop.webp"},
		{name: "extensionless explicit name gets sniffed ext", itemName: "board-image", wantName: "board-image.png"},
		{name: "empty name sniffs ext onto path base", itemName: "", wantName: "0123456789abcdef0123456789abcdef.png"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var gotName string
			var gotBytes []byte
			client := &captureUploadBotClient{
				onReq: func(method string, params map[string]any) {
					switch fr := params["document"].(type) {
					case gotgbot.FileReader:
						gotName = fr.Name
						gotBytes, _ = io.ReadAll(fr.Data)
					case *gotgbot.FileReader:
						if fr != nil {
							gotName = fr.Name
							gotBytes, _ = io.ReadAll(fr.Data)
						}
					}
				},
			}
			ch := &Channel{
				bot:       &gotgbot.Bot{Token: "test", BotClient: client},
				ctx:       context.Background(),
				rate:      newRateLimiter(),
				endpoints: []string{""},
			}
			if _, err := ch.sendMedia(c3types.ReplyArgs{
				ChatID: 42,
				Markup: c3types.MarkupNone,
			}, c3types.MediaItem{
				Kind:    c3types.MediaFile,
				Path:    extlessPath,
				Name:    tc.itemName,
				Caption: "[demo] check crop",
			}); err != nil {
				t.Fatalf("sendMedia: %v", err)
			}
			if gotName != tc.wantName {
				t.Fatalf("upload filename = %q, want %q", gotName, tc.wantName)
			}
			if !bytes.Equal(gotBytes, pngBytes) {
				t.Fatalf("uploaded bytes len=%d, want exact %d-byte PNG from offset 0", len(gotBytes), len(pngBytes))
			}
		})
	}
}

type captureUploadBotClient struct {
	captureBotClient
	onReq func(method string, params map[string]any)
}

func (c *captureUploadBotClient) RequestWithContext(ctx context.Context, token, method string, params map[string]any, opts *gotgbot.RequestOpts) (json.RawMessage, error) {
	if c.onReq != nil {
		c.onReq(method, params)
	}
	return c.captureBotClient.RequestWithContext(ctx, token, method, params, opts)
}
