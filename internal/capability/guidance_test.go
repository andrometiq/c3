package capability

import (
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel/telegram"
	"github.com/Andrometiq/c3/internal/channel/web"
)

// telegramLikeCaps is a full-featured manifest mirroring the Telegram literal,
// used to anti-drift-check the POSITIVE guidance lines.
func telegramLikeCaps() c3types.Capabilities {
	return c3types.Capabilities{
		Channel:         "telegram",
		RichText:        true,
		Formats:         []string{"**bold**", "> quote"},
		MaxMessageRunes: 4096,
		MaxCaptionRunes: 1024,
		AutoChunks:      true,
		MediaKinds: []c3types.MediaKind{
			c3types.MediaPhoto, c3types.MediaFile, c3types.MediaVideo,
			c3types.MediaAudio, c3types.MediaVoice, c3types.MediaAnimation,
		},
		CompressedPhoto:  true,
		OriginalFile:     true,
		Albums:           false,
		MaxSendBytes:     50 * 1024 * 1024,
		Polls:            true,
		Reactions:        true,
		ReactionsSingle:  true,
		EditMessages:     true,
		Threads:          true,
		Typing:           true,
		ExpandableQuotes: true,
		InlineKeyboards:  true,
		Inbound: c3types.InboundCaps{
			DeliversPollResults: true,
			DeliversReactions:   true,
			DeliversCallbacks:   true,
		},
		Stream: c3types.StreamCaps{StreamViaEdit: false},
	}
}

func assertContainsAll(t *testing.T, s string, subs []string) {
	t.Helper()
	for _, sub := range subs {
		if !strings.Contains(s, sub) {
			t.Errorf("guidance missing expected substring:\n  want: %q\n  got:\n%s", sub, s)
		}
	}
}

func assertContainsNone(t *testing.T, s string, subs []string) {
	t.Helper()
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			t.Errorf("guidance unexpectedly contains substring %q\n  got:\n%s", sub, s)
		}
	}
}

func TestGuidanceFor_PositiveLines(t *testing.T) {
	g := GuidanceFor(telegramLikeCaps())
	assertContainsAll(t, g, []string{
		"CHANNEL CAPABILITIES (telegram):",
		"Formatting, all that shows here, written exactly so: **bold**   > quote.",
		"splits into several messages",
		// Media: the load-bearing file-vs-photo distinction.
		`kind="file" sends the ORIGINAL bytes`,
		`kind="photo" a COMPRESSED preview`,
		"Typing: shown automatically",
		"Polls: the `poll` tool",
		"Totals arrive as a `<channel>` event",
		"`stop_poll`",
		"the user's arrive as `<channel>` events",
		"Buttons: the `buttons` arg; a tap comes back",
		"the `ask` tool if you have it, NOT AskUserQuestion",
		// The answer is not locked to one user, and authorizes nothing.
		"Anyone allowlisted in the\n  topic can tap",
		"a tap never authorizes an action your harness blocks",
		"Editing: the `edit_message` tool",
	})
	assertContainsNone(t, g, []string{"NOT supported", "NONE"})
}

func TestAttachGuidanceOnlyForAnotherChannel(t *testing.T) {
	caps := telegramLikeCaps()
	if got := AttachGuidance("telegram", &caps); got != "" {
		t.Errorf("same channel got %q; want nothing", got)
	}
	for _, known := range []string{"", "web"} {
		if got := AttachGuidance(known, &caps); !strings.Contains(got, "CHANNEL CAPABILITIES (telegram)") {
			t.Errorf("instructions for %q: attach guidance = %q; want Telegram's", known, got)
		}
	}
	if got := AttachGuidance("web", nil); got != "" {
		t.Errorf("no manifest got %q", got)
	}
}

func TestGuidanceFor_NegativeLines(t *testing.T) {
	g := GuidanceFor(c3types.Capabilities{Channel: "plain"})
	assertContainsAll(t, g, []string{
		"Formatting: NONE", "Media: NOT supported", "Polls: NOT supported",
		"Reactions: NOT supported", "Editing: NOT supported", "Typing: not shown",
	})
	// A channel without a capability must not advertise it.
	assertContainsNone(t, g, []string{"Show more", "`stop_poll`", "events", "`buttons`", "`ask`", "Streaming"})
}

func TestGuidanceFor_SpokenRepliesGolden(t *testing.T) {
	caps := telegramLikeCaps()
	caps.Channel = "web"
	withoutSpokenReplies := GuidanceFor(caps)
	if strings.Contains(withoutSpokenReplies, "Spoken replies:") {
		t.Fatalf("SpokenReplies=false emitted spoken-reply guidance:\n%s", withoutSpokenReplies)
	}

	caps.SpokenReplies = true
	withSpokenReplies := GuidanceFor(caps)
	want := "- Spoken replies: POSSIBLE — a notice \"Spoken replies ON/OFF\" gives the state. WHILE VOICE IS ON: answer first, in short plain sentences; no headers, bullets, tables, backticks or emoji; say lists as \"first… second…\"; summarise code, commands, paths and IDs instead of reading them out; say when something is only in the chat.\n"
	if got := strings.TrimPrefix(withSpokenReplies, withoutSpokenReplies); got != want {
		t.Fatalf("SpokenReplies=true guidance delta:\n got: %q\nwant: %q", got, want)
	}
}

func TestManifestAdvertisesFile(t *testing.T) {
	caps := web.New().Capabilities()
	guidance := GuidanceFor(caps)
	for _, want := range []string{
		"Media: the `media` arg. kind=\"file\" sends the ORIGINAL bytes",
		"Max ~5MB per item.",
	} {
		if !strings.Contains(guidance, want) {
			t.Errorf("web guidance missing %q:\n%s", want, guidance)
		}
	}
}

func TestSpokenRepliesManifests(t *testing.T) {
	if !web.New().Capabilities().SpokenReplies {
		t.Error("web manifest SpokenReplies=false; want true")
	}
	if telegram.New().Capabilities().SpokenReplies {
		t.Error("telegram manifest SpokenReplies=true; want false")
	}
}
