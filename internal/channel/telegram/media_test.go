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

// TestSendMedia_RejectsCaptionOverLimitAfterConversion is the regression test
// for the 2026-06-15 triple-review finding: the caption-length guard measured
// the RAW caption but SENT the markdown→HTML-converted caption. A near-limit
// formatted caption (e.g. **…**) balloons past 1024 once converted, so Telegram
// would 400 with no fallback. The guard must measure the CONVERTED caption and
// reject pre-send.
//
// Constructs a caption that is exactly maxCaptionRunes RAW but over the limit
// once `**…**` becomes `<b>…</b>` (+5 UTF-16 units). A URL media item is used so
// sendMedia reaches the caption check without a live bot or local file (the
// check returns before any bot/rate call).
func TestSendMedia_RejectsCaptionOverLimitAfterConversion(t *testing.T) {
	inner := strings.Repeat("x", maxCaptionRunes-4) // **xxxx…** = maxCaptionRunes raw
	raw := "**" + inner + "**"
	if captionUTF16Len(raw) != maxCaptionRunes {
		t.Fatalf("test setup: raw caption is %d units, want exactly %d", captionUTF16Len(raw), maxCaptionRunes)
	}
	converted := mdToTelegramHTML(raw) // <b>…</b> = maxCaptionRunes + 5
	if captionUTF16Len(converted) <= maxCaptionRunes {
		t.Fatalf("test setup: converted caption is %d units, expected over %d", captionUTF16Len(converted), maxCaptionRunes)
	}

	c := &Channel{}
	item := c3types.MediaItem{
		Kind:    c3types.MediaPhoto,
		URL:     "https://example.com/pic.png",
		Caption: raw,
	}
	_, err := c.sendMedia(c3types.ReplyArgs{ChatID: -100}, item)
	if err == nil {
		t.Fatal("expected a pre-send rejection for a converted-over-limit caption, got nil")
	}
	if !strings.Contains(err.Error(), "formatted caption") {
		t.Errorf("error should explain the FORMATTED caption is over limit; got %q", err.Error())
	}
}

// TestSendMedia_CaptionGuardKeysOffConvertedLength confirms the guard's
// measurement semantics: it must key off the CONVERTED length, not the raw.
// A caption whose CONVERTED form is exactly at the limit must NOT be over,
// while the converted-over case from the regression above must be. (We assert
// the measurement directly to avoid the rate/bot path that begins after the
// caption check.)
func TestSendMedia_CaptionGuardKeysOffConvertedLength(t *testing.T) {
	// Plain text exactly at the limit: conversion is a no-op, converted == limit.
	atLimitRaw := strings.Repeat("y", maxCaptionRunes)
	if got := captionUTF16Len(mdToTelegramHTML(atLimitRaw)); got > maxCaptionRunes {
		t.Errorf("an at-limit plain caption must not be over the limit once converted; got %d > %d", got, maxCaptionRunes)
	}
	// A short raw caption whose markdown expands but still fits must not be over.
	link := "[docs](https://example.com)"
	if got := captionUTF16Len(mdToTelegramHTML(link)); got > maxCaptionRunes {
		t.Errorf("a short link caption should fit after conversion; got %d", got)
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
