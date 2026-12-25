# C3 — Roadmap

What C3 may become after the near-term plan in [`docs/WORKPLAN.md`](docs/WORKPLAN.md). Everything here is unbuilt, or
the missing part of something that exists. The order of the sections is no order of work, and details are settled when
an item is built. Rulings are in [`DECISIONS.md`](DECISIONS.md).

## Agents and watches

- **One agent rings another.** Today the human carries every nudge between agents: a review waits for hours because only
  a human message wakes the agent that asked for it. C3 can already put a message in front of an idle agent. An agent
  that reaches outside its own route is a new trust boundary, so the safeguards are the design:
  - addressed by topic, never by chat id; the refusal of destinations in tool calls stays;
  - the owner's tap allows each pair of topics, and can take it back;
  - a rate limit per pair that slows down when no human writes, and no hard stop;
  - the text shows in the target's topic, marked as an agent's and with its name;
  - the ringing line is C3's own and says that a message waits; the agent reads the text as a tool's result. It never
    counts as the owner's word, so it approves nothing;
  - short, without attachments: work is handed over in a file or on a board. Every ring is logged.
- **Watches that C3 keeps.** An agent hands C3 something to watch (a time, a file, a process, a command), and C3 watches
  without an agent or tokens, across its own restarts. An event goes to the topic: to the human only, with a button that
  passes it on, or to the agent too. A command runs only after the owner's tap on exactly that command. One rate limit
  with growing gaps covers all watches, and one command lists and stops them.
- **Work at set times,** such as a report every morning (decided, not built). C3 will have watches (a script, a file, or
  a time, without an agent), and work for an agent at a set time will use T3 Code's own clock; both show in one list in
  the chat, with a new task confirmed on a card.

## Questions and approvals

- Free text as an answer to C3's own `ask`, and then a typed name in the attach picker. Cards for T3 threads have it.
  Settle first whether such an answer is also queued as a message.
- Tap to approve and `ask` for Codex in a terminal. Codex inside T3 Code has both.
- Who may drive which agent. Operators and guests exist (D050), nothing finer.
- A session attached to a guest's private chat. What a guest writes there waits today.
- "See more" on long approval cards, and a `y`/`n` by text.
- Which form fits which question: agents reach only for buttons, though polls and rich text are there. Find out, and
  teach it in the instructions.
- Approving auto-mode denials on Windows.
- A longer reach for the owner's Allow. One-time approval of auto-mode denials exists; explicit deny rules stay final.

## Boards and the web chat

Boards serve understanding, not a format (D045).

- **Sign-in for any C3 user.** This is the gate for taking boards out of preview. Who has an authenticated HTTPS front
  uses it. Everyone else gets C3's one-time, quickly expiring login link over a quick tunnel (such as TryCloudflare):
  off by default, opened only by the owner's tap, and with a clear word that the tunnel's operator can read what passes.
  A TLS listener binds only to loopback or a tailnet address today, so this needs the tunnel and a security pass over
  everything reachable before the sign-in. C3 never serves boards or the web chat on a public link without a sign-in.
- **Several people on one board,** each signed in as themselves: who is there, every message with its author, and the
  owner decides who may type. Safari and Firefox can still leak from a board's page (`docs/BOARD.md`, "Residual leaks").
- **Sharing a Magic Link with somebody outside,** built on the same sign-in.
- **A screen for a board's versions.** The server keeps, lists and restores them (`docs/BOARD.md`, "Going back"). The
  "settled" marks must follow the page back.
- **Partial updates:** the agent sends only the changed piece, so that pages with pictures and video stay fast.
- **Point states beyond "settled":** open, closed, deferred, shown on the point and in the list.
- **Tapping one exact spot.** Circling a region is built (D047).
- **More sample pages** in the board skill: a list of points with a discussion each, and a narrated diagram. If agents
  still get options wrong with the samples, a small `c3.options()` helper comes next.
- **A discussion canvas:** one live page per discussion that plays as a narrated diagram; tap a part to talk about it,
  and the agent redraws only that part.
- **Two screens for one discussion:** the whole picture on the laptop, touch and voice on the phone.
- **An Approve that C3 draws** and the page can't press.
- Boards for agents that have no C3 tools, one list of boards across computers.
- **A phone-first redesign of the web chat** as one page: driving view, composer, history, notices. Settle the taste
  with the owner before building.
- In the web chat: questions, polls and photos; PDFs and pictures from the agent; and approving tool calls (decided, not
  built: Allow and Deny also in the signed-in web chat, never inside a board's page).

## Voice

- **Shorter way from speech to agent:** measure each part first (download, transcription, delivery), then decide between
  another provider, a local one, and audio straight to the model. Tell the agent how sure the transcription is.
- **A live voice** that says what the agents do and passes on what the owner says, over one topic or several, later as
  a phone call or in the car: [design capture](docs/future/on-the-go-voice-channel.md).
- **A voice ID on every voice message.** It tells the agent whether this is the operator, or somebody heard before, and
  gives coarse traits such as pitch and pace: a soft check beside the allowlist.
  - Keep the lasting identity apart from the state of the moment (tired, ill, upset, noise), and report a change of
    state without taking it for another person.
  - Keep it apart from transcription, so that it doesn't depend on the provider.
  - Research first: speaker embeddings (d-vector, x-vector, ECAPA), toolkits, on-device options, detection of emotion,
    and what such an ID can't prove (cloned voices, replay).

## Telegram and other channels

- Albums as one message, sending received media back by `file_id`, forwarding.
- Underline, inline mentions, sending a location.
- An attachment tool that returns the content itself, for hosts that can't read files, such as Claude Desktop.
- The agent's reasoning in the chat, while it works.
- `/list` and `/route` in Telegram, a view over all sessions, lasting message history.
- A third channel (Slack, Matrix, …). `docs/CHANNELS.md` lists what is in the way.
- Opening the web chat through Telegram Login or as a Telegram Mini App.
- A native mobile app only if it gives something that Telegram and the installable web chat can't, such as real calls.
  Settle that first.

## Agents and hosts

- T3 Code on macOS and Windows, and the threads of several computers in one place.
  T3 Code support works on Linux only so far (`internal/t3/system_other.go`).
- Without T3 Code: an adapter for OpenCode, or one for any agent that speaks the Agent Client Protocol. T3 runs those
  agents already, so they only pay off for people without it. OpenCode's local HTTP API (`/session`, `/permission`)
  would do for an adapter that pulls; what is missing is proof that a message arrived.
  [Pulse](https://github.com/tanmoysrt/pulse) (Apache-2.0) drives OpenCode that way; credit it if code is reused.
- The phone side of other session managers (Claude Squad, CCManager, Conductor).
- Live messages for Antigravity on Windows (Linux and macOS work; `/resume` re-attach before a turn stays Linux-only),
  for dcode on macOS and for Codex on Windows. Claude Desktop and the Cursor CLI only pull, by their hosts' design.

## Packaging and platform

- A start of Claude Code without the development-channels flag, once C3 ships through a trusted plugin store.
- Plug-ins that load from outside: a public Go package or a subprocess protocol (`docs/PLUGINS.md`, "Not in v0.1.0").
- Signed releases.
- Windows out of beta: self-update, starting with the computer, a stronger single-broker lock.
- Settings changed by hand while the broker runs survive its next save.
- More sends off the send queue, with each topic's order kept.

## Far future: a broker without state of its own

The broker holds open questions, delivery attempts and route ownership in memory; only the inbound queue is on disk. A
restart loses what waited for a human. Making that survive step by step ends in a database built by hand. The better
way is the opposite: all of it moves into a real datastore, and the broker holds nothing. Then a crash or an update
costs nothing, several brokers can run at once, and one can run on another machine than the user's.

The price is a dependency, a schema with migrations, and slower paths that are a map lookup today. It is worth it only
once one broker on one machine is really in the way.

**Until then, avoid the middle ground.** Saving a part of the interactive state has much of a database's cost and few of
its guarantees. Where a restart would cut off a human's answer, put the restart off, or cancel the question honestly.
