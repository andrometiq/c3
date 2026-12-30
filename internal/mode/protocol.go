// Package mode is the single source of truth for the per-session protocol
// text that c3 surfaces to any agent driving the adapter.
//
// the maintainer's standing principle (2026-05-18): anything duplicated
// between Claude and Codex adapters / install paths (protocol text, install
// instructions, restart commands, tool descriptions, setup-time effects)
// must have ONE source of truth. Implementation surface can differ
// (e.g. Claude reads this from the MCP `instructions` field; Codex reads
// it from a delimited block in `~/.codex/AGENTS.md`) but the underlying
// string must be defined once.
//
// First concrete extraction: ModeProtocol (CLI vs Telegram mode contract)
// and MultipartProtocol (the "start multi-part reply" voice-dictation
// convention) — both previously duplicated as Go constants in each adapter.
//
// Three consumers as of 2026-05-19 (NIT n5):
//  1. Claude adapter — splices Combined() onto its MCP-initialize
//     `instructions` field; see cmd/c3-claude-adapter/main.go.
//  2. Codex adapter — splices Combined() onto its MCP-initialize
//     `instructions` field as well (best-effort: Codex's MCP host
//     does not currently surface this field — see (3)); see
//     cmd/c3-codex-adapter/main.go.
//  3. c3-broker setup's AGENTS.md installer — writes Combined() into
//     a delimited block in `~/.codex/AGENTS.md`, which Codex DOES
//     concatenate into developer_instructions. Lives at
//     cmd/c3-broker/cli_host.go::ensureCodexAgentsMd (+
//     codexAgentsMdBlock).
//
// T3 Code's agents get their own version of it (t3.go).
//
// If you extend the protocol, add the piece to the table in modetest: it says
// which surfaces must carry it, and the surfaces' own tests are checked
// against it.
package mode

import (
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/capability"
)

// MaxInstructionsRunes bounds what an adapter returns as MCP instructions.
// Claude Code cuts a server's instructions at about 4,100 characters and drops
// the rest without telling the agent, so a rule past the cut doesn't exist.
// Details that only matter while using one tool belong in that tool's
// description (internal/mcptools), not here.
const MaxInstructionsRunes = 4000

// FormatRule opens every instructions text, ahead of the head line, so no cut
// can drop it. An agent that loses it guesses HTML, which users see as raw tags.
const FormatRule = "Reply text is MARKDOWN (**bold**). Never write HTML tags such as <b>: users see them as raw text."

// ModeProtocol is the per-session output-mode contract every agent using
// c3 must honor. Appended to every adapter MCP-initialize instructions
// variant (and written into host rules files for hosts that do not surface
// MCP initialize instructions, such as Codex and Antigravity CLI) so the rule
// travels with the plugin without per-user setup.
const ModeProtocol = "OUTPUT MODE PROTOCOL (you track the mode):\n" +
	"• Telegram mode (DEFAULT once attached to Telegram): answer with the `reply` tool; the CLI gets one status line. Before an attach, in the CLI.\n" +
	"• CLI mode: answer in the terminal; do NOT call `reply` unless asked.\n" +
	"• Drive mode (default if attached only to web): `reply` goes to the held `web` route.\n" +
	"• Switch ONLY when the user EXPLICITLY asks (\"switch to Telegram\", \"switch to CLI\"). NEVER auto-switch: where a message came from is not a request.\n" +
	"• With several routes held, `reply` goes to your OUTPUT route; `channel=<that route>` sends one message elsewhere. Move the output (`output` tool) only when asked.\n" +
	"• After attach, say the mode (\"currently in Telegram mode (crisp)\", \"currently in CLI mode\", or Drive)."

// CrispProtocol defines the reply-conciseness contract for C3 sessions.
// Enabled by default once attached to a C3 route so phone/chat replies stay
// short, actionable, and free of walls of text unless the user opts into
// normal/detailed mode.
const CrispProtocol = "CRISP MODE PROTOCOL: Crisp mode (DEFAULT when attached) means short, direct replies: no walls of text or unasked background, one topic at a time, what needs the user first. \"normal mode\" / \"detailed mode\" turns it off, \"crisp mode\" on."

// WebPageRule is about files for the web chat, for every host.
const WebPageRule = "An HTML file sent to web opens in a sandboxed viewer: self-contained, never put secrets in it."

// OnTheGoProtocol defines the web-chat trigger phrases as explicit output-mode
// requests while retaining the Telegram topic as a held input route.
const OnTheGoProtocol = "ON-THE-GO MODE (phone, web chat): only when the user says \"start on-the-go mode\" / \"switch to the web chat\", call attach with expr \"+web\": it KEEPS the Telegram topic for input and makes web the output (Drive mode). On \"end on-the-go mode\" / \"back to Telegram\", call detach with target \"web\"; there is nothing to re-attach. After a \"Spoken replies ON\" notice, write speakable prose. Prompts and `ask` are answered at the laptop. " + WebPageRule

// MultipartProtocol is the voice-dictation convention: the user announces
// "start multi-part reply", fires a series of short voice bursts that each
// individually look like complete prompts, and the agent must wait for
// "end of multi-part reply" before reasoning over the collected set.
//
// Without this protocol, agents respond to each voice burst as a standalone
// prompt and the user can't dictate a complex thought across multiple short
// utterances. Surfaced to every c3-driven agent via the same path as
// ModeProtocol (MCP `instructions` for Claude, AGENTS.md block for Codex).
const MultipartProtocol = "MULTI-PART REPLY PROTOCOL: after \"start multi-part reply\" / \"multi-part reply\", answer each message only with \"Waiting.\"; at \"end of multi-part reply\", answer all at once."

// Combined returns the concatenation that adapters splice onto the tail
// of their MCP-initialize `instructions` string. Leading "\n\n" preserves
// the historical wire shape — every adapter previously hard-coded its
// modeProtocol const with that exact prefix, so existing tests / live
// behaviour stay byte-identical for the ModeProtocol section. Between
// the protocols we use a single "\n\n" for separation. An adapter puts
// FormatRule before its own head text and keeps the whole within
// MaxInstructionsRunes.
//
// The capability.GuidanceFor(c) section is the channel-capability surface (CMG
// spec §L5) — folded in so the agent learns, in the SAME init/setup delivery as
// the mode/multipart protocols, what the channel can render (rich text, media,
// polls, typing, streaming). c is the resolvable channel's manifest; callers
// source it from the hello_ack / attached payload (live adapters) or from the
// static channel literal (broker setup, which has no live connection). A zero
// Capabilities value renders honest all-NO guidance, so a nil-caps fallback
// never panics.
//
// Ordering (2026-06-20): ModeProtocol stays FIRST — it is the safety-critical
// no-auto-reply / no-auto-switch contract and must not be demoted. The capability
// guidance moves to the MIDDLE (right after the mode contract, read while the
// rules are fresh) so the formatting guidance is no longer the forgotten tail;
// the on-the-go trigger protocol follows it, and the narrow MultipartProtocol
// voice-burst convention moves LAST. The leading "\n\n" + ModeProtocol
// byte-shape is preserved for the existing wire tests.
func Combined(c c3types.Capabilities) string {
	return "\n\n" + ModeProtocol + "\n\n" + CrispProtocol + "\n\n" + capability.GuidanceFor(c) + "\n\n" + OnTheGoProtocol + "\n\n" + MultipartProtocol
}
