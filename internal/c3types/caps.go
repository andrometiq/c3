package c3types

import "os"

// Capabilities is the flat, JSON-serializable per-channel capability
// manifest returned by channel.Channel.Capabilities(). Spec
// (2026-06-14-channel-capability-architecture) §"Key interfaces (sketch)".
//
// It describes feature-level capabilities only (booleans + numeric limits +
// supported media kinds) plus an Inbound sub-section.
// It carries NO Telegram-specific identifiers — core code and the agent
// surface read this manifest; the channel implementation owns the concrete
// rendering/limits behind it.
//
// These types are additive in P0 and may be unused until later phases wire
// them into the Outbound path, the gate, and the IPC payloads.
type Capabilities struct {
	// Channel is the canonical channel name this manifest describes
	// (e.g. "telegram").
	Channel string `json:"Channel"`

	// RichText reports whether the channel renders markdown markup.
	RichText bool `json:"RichText"`

	// SpokenReplies reports whether the channel can read replies aloud when the
	// operator turns voice on; the agent is told by a system notice when that happens.
	SpokenReplies bool `json:"SpokenReplies"`

	// MaxMessageRunes is the maximum length of a single text message,
	// measured in the units the channel counts (Telegram counts UTF-16
	// code units).
	MaxMessageRunes int `json:"MaxMessageRunes"`
	// MaxMessageRunesSource is the SOURCE-markdown budget the chunker should
	// split at, which is intentionally LESS than the hard MaxMessageRunes wire
	// limit to leave headroom for the expansion that channel-side rendering
	// applies to the source before sending (e.g. a channel that converts
	// markdown to HTML escapes `< > &` and wraps `**x**` in tags, all of which
	// lengthen the text). The gate measures the SOURCE length against this
	// budget so a converted message stays under the hard limit. Channel-neutral:
	// no rendering detail leaks here, only the int budget. When 0 (a channel
	// that sets no headroom, or whose rendering does not expand the source) the
	// gate falls back to splitting at MaxMessageRunes — byte-identical to the
	// pre-headroom behavior.
	MaxMessageRunesSource int `json:"MaxMessageRunesSource"`

	// MediaKinds lists the media kinds the channel can send. CompressedPhoto
	// reports whether a compressed in-chat photo preview is supported;
	// OriginalFile reports whether byte-for-byte original-file delivery is
	// supported.
	MediaKinds      []MediaKind `json:"MediaKinds"`
	CompressedPhoto bool        `json:"CompressedPhoto"`
	OriginalFile    bool        `json:"OriginalFile"`

	// MaxSendBytes is the per-item upload size ceiling.
	MaxSendBytes int64 `json:"MaxSendBytes"`

	// Feature flags.
	Polls           bool `json:"Polls"`
	Reactions       bool `json:"Reactions"`
	ReactionsSingle bool `json:"ReactionsSingle"`
	EditMessages    bool `json:"EditMessages"`
	Threads         bool `json:"Threads"`
	Typing          bool `json:"Typing"`

	// Formats is the channel's format sheet: everything its renderer shows,
	// each entry as an agent writes it. The channel owns the list, beside the
	// renderer, and its tests hold the two together.
	Formats []string `json:"Formats,omitempty"`

	// InlineKeyboards reports whether the channel can attach an inline keyboard
	// (rows of Buttons) to an outbound message — {text + data} callback buttons
	// (a tap comes back as an InboundCallback event) and {text + url} link
	// buttons. When false the capability gate DROPS any Outbound.Buttons and
	// records a degradation note, so a leaner channel fails gracefully rather
	// than erroring. Channel-neutral: the wire markup + any byte/row limits live
	// in the channel implementation.
	InlineKeyboards bool `json:"InlineKeyboards"`

	// RichTables reports whether the channel renders a GFM pipe table as a REAL
	// native table (not a monospace approximation). When true the agent may write
	// ordinary GFM pipe tables without keeping them narrow; when false the channel
	// falls back to a monospace block and the guidance says to keep tables narrow.
	// Channel-neutral: how a table is detected, capped, and sent lives in the
	// channel implementation.
	RichTables bool `json:"RichTables"`
	// MaxRichChars, MaxRichBlocks and MaxRichColumns are what one rich message
	// holds: characters, blocks (each line of text or table row counts as one)
	// and columns of a table. 0 characters: a message with a table is split like
	// any other.
	MaxRichChars   int `json:"MaxRichChars"`
	MaxRichBlocks  int `json:"MaxRichBlocks"`
	MaxRichColumns int `json:"MaxRichColumns"`

	// Inbound describes inbound-direction capabilities.
	Inbound InboundCaps `json:"Inbound"`
}

// InboundCaps describes the inbound-direction capabilities of a channel.
type InboundCaps struct {
	// DeliversPollResults reports whether the channel surfaces aggregate poll
	// tallies (counts per option, total voters, is_closed) to the agent as
	// inbound events. Q-RESULT-1: aggregate-only, final-on-close + stop_poll.
	DeliversPollResults bool `json:"DeliversPollResults"`
	// DeliversReactions reports whether the channel surfaces inbound reaction
	// changes (added/removed emoji) to the agent as inbound events.
	DeliversReactions bool `json:"DeliversReactions"`
}

// Markup is the channel-neutral markup intent for an Outbound message:
//   - "none"     — plain text, no markup.
//   - "markdown" — agent-authored standard markdown; the channel converts.
//   - "native"   — restricted opaque pass-through in the channel's own dialect
//     (the gate flags its use).
type Markup string

const (
	MarkupNone     Markup = "none"
	MarkupMarkdown Markup = "markdown"
	MarkupNative   Markup = "native"
)

// MediaKind is the channel-neutral kind of a media item.
//   - "photo"     — compressed in-chat preview (loses original bytes/EXIF).
//   - "file"      — byte-for-byte original document.
//   - "video" / "audio" / "voice" / "animation" — their respective media.
type MediaKind string

const (
	MediaPhoto     MediaKind = "photo"
	MediaFile      MediaKind = "file"
	MediaVideo     MediaKind = "video"
	MediaAudio     MediaKind = "audio"
	MediaVoice     MediaKind = "voice"
	MediaAnimation MediaKind = "animation"
)

// MediaItem is one piece of outbound media. Exactly one of Path (a local
// file on the shared single host) or URL (fetched server-side by the channel)
// is set. Caption is an optional caption; Spoiler hides the item behind a
// spoiler overlay where supported.
type MediaItem struct {
	Kind    MediaKind `json:"Kind"`
	Path    string    `json:"Path"`
	URL     string    `json:"URL"`
	Name    string    `json:"Name,omitempty"`
	Caption string    `json:"Caption"`
	Spoiler bool      `json:"Spoiler"`

	Inside string `json:"Inside,omitempty"` // a folder that Path has to be in, wherever links lead
	file   *os.File
}

// File is what was checked of an item with Inside: open, to be sent in place of Path.
func (m MediaItem) File() *os.File         { return m.file }
func (m *MediaItem) SetFile(file *os.File) { m.file = file }

// PollKind is the channel-neutral kind of a poll. The zero value ("") behaves
// exactly as a regular poll, so existing callers that never set Kind are
// unaffected.
type PollKind string

const (
	// PollRegular is an ordinary multiple-choice poll (the default).
	PollRegular PollKind = "regular"
	// PollQuiz is a quiz poll: one option is the correct answer and an optional
	// explanation is shown on a wrong answer.
	PollQuiz PollKind = "quiz"
)

// PollSpec describes an outbound poll. Options is the ordered list of answer
// strings; Anonymous and MultipleAnswers tune the poll behavior. The Kind /
// CorrectOption / Explanation / OpenPeriodSec / CloseDateUnix fields extend the
// regular poll to the full send surface (quiz mode, explanation, timed polls).
// A zero-value Kind ("") is treated as a regular poll, so existing callers that
// set only the first four fields produce byte-identical behavior.
type PollSpec struct {
	Question        string   `json:"Question"`
	Options         []string `json:"Options"`
	Anonymous       bool     `json:"Anonymous"`
	MultipleAnswers bool     `json:"MultipleAnswers"`

	// Kind selects regular vs quiz. "" => regular (back-compat with existing
	// callers).
	Kind PollKind `json:"Kind"`
	// CorrectOption is the 0-based index of the correct answer. Required when
	// Kind==quiz; ignored otherwise. A pointer so 0 (a valid index) is
	// distinguishable from unset.
	CorrectOption *int `json:"CorrectOption"`
	// Explanation is shown when a quiz answer is wrong (0-200 chars). Ignored
	// for a regular poll.
	Explanation string `json:"Explanation"`
	// OpenPeriodSec is the number of seconds the poll stays open before it
	// auto-closes; 0 means unset. Mutually exclusive with CloseDateUnix.
	OpenPeriodSec int `json:"OpenPeriodSec"`
	// CloseDateUnix is the Unix timestamp at which the poll auto-closes; 0 means
	// unset. Mutually exclusive with OpenPeriodSec.
	CloseDateUnix int64 `json:"CloseDateUnix"`
}

// Alteration is one structured record of a change the capability gate made to
// an Outbound while degrading it to fit a channel's manifest (e.g. demoting a
// photo to a document, splitting over-limit text). Kind is a stable machine
// tag; Detail is a human-readable explanation. The pure gate returns these;
// the impure broker dispatch writes the durable log line from them.
type Alteration struct {
	Kind   string `json:"Kind"`
	Detail string `json:"Detail"`
}
