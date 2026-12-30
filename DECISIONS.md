# Decisions

Entries are newest first. This is the public architecture record: it records
rulings and rationale, never private operational details.

## D069: Unanswered T3 approval cards time out on Auto, and the agent goes on

**Date:** 2026-12-30

**Decision:** `auto_mode_approval.wait_seconds` with `on_timeout: "deny"` (the
default) now also covers approval cards of T3 Code threads. The broker offers
`t3_config:1` and pushes `OpT3Config` (`approval_timeout_sec`) to each T3 thread
connection right after its hello ack and after every reload of the settings; `0`
(feature off, or `on_timeout: "ask"`), or no push at all, keeps the timeout off.

`c3-t3-adapter` declines an open `approval_request` once its card has been in
Telegram for that long (counted anew if C3 posts it again), only while the
stream is live, `runtimeMode` is `auto`, the card is posted and neither tapped,
closed nor being answered. Until then the request stays open in both T3's window
and Telegram. Questions, the cards for commands that Claude's own check blocked,
and C3's own offers never time out. The decline goes through the same command id
as a tap, so whichever reaches T3 first counts. The card then ends as
`timed_out`: "Timed out — Denied automatically (owner unavailable)".

- **Drivers that take feedback** (`supportsFeedback`) get the reason with the
  decline and go on in their own turn. C3 sends nothing else.
- **Drivers that don't** (Antigravity over ACP) learn only that the answer was
  no, and usually end the turn. C3 keeps one pending continuation per thread
  and, once that run is over, sends one message that names the step and tells
  the agent to leave it and do the rest. It is dropped if the agent already went
  on by itself (a word, or a call begun after the no that worked; a call beside
  the step that the no cut off, which T3 shows as failed, is no such sign), or if
  anything newer exists: a run, a queued or unconfirmed message, a word typed in
  T3, `/stop` or a stop in T3's window that wasn't taken back, `/new`, a
  restart by the operator, or somebody's own answer to the request after all. A
  scheduled run in a conversation of its own gets none, as the message would go
  to the thread's main one; nor does a run that T3 shows as cancelled, which is
  also what its own restart looks like. The chat that had the card gets the
  closing answer, also of work begun in T3.
- **Trust:** the message would count as the owner's word, so it is sent only
  when no chat of the thread may have guests, no guest's or board page's words
  are behind the run, and none are waiting or on their way. A run that the owner
  didn't begin (one that a background task or a subagent woke, one that T3
  resumed after a usage limit, or a schedule's) qualifies only if the thread has
  no message known to be a guest's or a page's. If it has one of another agent's,
  who may pass on a guest's words, C3 must also be able to trace the run back to
  the owner by what T3 itself names, with no such message on the way; a guess of
  C3's at what woke the agent isn't enough. The run it begins has the
  rights of the run it goes on with, never more: owner checks, `OpT3Policy`,
  session allows and tap-free files all look through it to the origin, an
  unknown origin counts as not the owner's, files denied before stay denied,
  files of work that wasn't asked for in the chat still need a tap, and it never
  brings back full access.
- **Bounds:** the message id is derived from the request id and what was sent is
  kept on disk, so a retry or restart repeats nothing. After three in a row
  without a sign of the owner, the next timeout brings one notice instead. Any
  message of the owner's, in the chat or in T3, or a tap on Allow starts the
  count again.
- **What was asked** is named in the message by the tool, the program with its
  subcommand ("git push …") or the name of the file, never by an argument: a key
  can be anywhere in a command, and rules that look for one miss too many. Only
  programs on a list of C3's, scripts, and the files of a file tool are named.
  The agent chose the names of scripts, files and `make` targets, so the message
  has them short and in quotes.
- **Whose no it was:** if T3's answer to C3's decline gets lost, C3 gives the same
  one again before the card ends. T3 takes a repeat of its own command and
  refuses one after somebody else's, so the card and the count go by that.

**Why:** on an unattended run, one approval nobody saw stopped all other work
until morning. A plain decline isn't enough for drivers without feedback: the
agent isn't told why, and the run just ends. Doing this in the adapter, on T3's
own request, keeps one card live in both places; a timeout in the `PreToolUse`
hook would have needed a second, standalone card (against D068). It is limited
to `auto` because in a supervised mode the user has asked to be waited for.

**Rejected:** allowing on timeout, or retrying the same step later. A
continuation without a limit. Sending one in guest or board threads, where words
that aren't the owner's could steer a turn that carries the owner's rights.

## D068: Hooks-only Antigravity PreToolUse plugin and broker policy for T3 Code

**Date:** 2026-12-29

**Decision:** `c3-broker t3 on` installs a hooks-only Antigravity plugin
(`config/plugins/c3-t3/{plugin.json, hooks.json}`, no `mcp_config.json`,
timeout 5 s) into every safe Antigravity profile under
`<T3CODE_HOME>/userdata/providers/antigravity/*/` (skipping individual
symlinked profiles or foreign `c3-t3` plugins with warnings instead of blocking
other T3 agents; `c3-broker t3 off` removes C3's files idempotently even after
partial installs or extra user files, and `c3-broker t3 status` reports
installed/missing/outdated profiles and warnings). The hook invokes
`c3-broker agy-pretooluse-hook --t3` on `read_file`, `run_command`,
`mcp_c3_t3_.*`, and `call_mcp_tool`.

With `--t3` (or when both `T3CODE_THREAD_ID` is non-empty and either
`ANTIGRAVITY_APP_DATA_DIR` ends in `antigravity-acp` or stdin's
`artifactDirectoryPath` lies under `antigravity-acp/brain/`), keeping
standalone `antigravity-cli` sessions strictly separate even inside a T3
terminal, the hook NEVER opens standalone Telegram approval cards and NEVER
denies calls; it returns `{"decision":"auto_approve"}` only on an explicit
broker match and otherwise passes through `{"decision":"allow"}` to T3's own
approval flow:
- **Attachment reads:** `read_file` of a regular file in C3's attachment cache
  that this live T3 thread downloaded (`fetchedBy(t3Threads, T3Thread, path)`).
- **C3's own non-media T3 tools (`c3_t3.*`):** exact closed non-routing tool
  set (`mcptools.AgyT3Tools`: `reply`, `ask`, `react`, `edit_message`, `poll`,
  `stop_poll`, `download_attachment`, `retranscribe`, `upload_link`, `watch`;
  never `attach`, `detach`, or `output`, never any case-insensitive
  `asked_to_send` key, and never `reply` carrying non-empty `media`, which
  stays governed by D058's `[📎 ...]` project-folder path or normal approval).
  Guarded against shadowing of `c3_t3` across workspace roots
  (`.agents`/`.agent`/`_agents`/`_agent`, refusing symlinks) and profile config
  roots (`GEMINI_HOME/config`, `ANTIGRAVITY_APP_DATA_DIR/../config`,
  `artifactDirectoryPath/../../config`, `PLUGIN_ROOT/../..`, following T3's
  symlink for `mcp_config.json`/`mcp.json` and parsing JSONC/empty files) for
  both `mcp_config.json` and `mcp.json`, rejecting any server whose sanitized
  name (lower-cased with every character outside `[a-z0-9]` mapped to `_`,
  deliberately stricter than Antigravity's `sanitizeMcpNameComponent`,
  including `<plugin>_<server>`) is `c3_t3` or a prefix of `c3_t3_<tool>`
  (such as `c3`, `c3.t3`, `c3 t3`, or `c3_t3_upload`). Non-media calls auto-approve for any
  live attached T3 thread with a confirmed route regardless of permission mode.
  When the hook auto-approves `c3_t3.reply`, the broker notifies the thread
  (`OpT3HookReply`) so `c3-t3-adapter` suppresses duplicate closing text when
  no further tool or work item ran after that reply (while still forwarding
  real closing answers produced after later work and trailing `[📎 ...]`
  files).
- **Owner-configured allowlists (`agy_allow_commands`, `agy_allow_read_roots`):**
  evaluated on T3 Antigravity threads whenever `auto_mode_approval.enabled` is
  `true` (without requiring `agy_relay: true`, since no standalone cards are
  opened), strictly gated on a live confirmed non-guest T3 stub AND a
  fail-closed adapter signal `OpT3Policy` (`t3_policy:1`) acknowledged via
  `OpT3PolicyAck` that is `true` ONLY when the T3 stream is live (`isCurrent`),
  `runtimeMode == "auto"`, the thread is not archived/deleted, at least one
  non-leaving chat is attached and none may have guests, no non-owner
  (guest/board-page) message is being dispatched, unseen, in-doubt (`Trying`),
  queued, or pending, no active run is bound to a guest or board page, AND an
  owner-started run (`isOwners(working)`) is actively running (excluding idle,
  scheduled, agent-started, continuation, unknown-message, guest, and
  board-page turns). Before dispatching any
  non-owner turn, `c3-t3-adapter` waits for `OpT3PolicyAck{false}` (failing
  closed on timeout) so a queued tool call on the broker connection cannot
  leave policy open during the turn.

**Why:** T3 launches Antigravity with an isolated `--gemini-dir` profile whose
`config/plugins/` is empty (while symlinking `config/mcp_config.json` to
`~/.gemini/config/mcp_config.json`), so `~/.gemini/config/plugins/c3/hooks.json`
never loads in T3. As a result, Antigravity on T3 `Auto` prompted on every
`BypassSandbox` command, every C3 MCP tool call, and every downloaded
attachment read. Installing a minimal hooks-only `c3-t3` plugin per T3 profile
with explicit `--t3` mode and evaluating C3's existing fail-closed policy
against the live T3 thread stub brings T3 Antigravity `Auto` ergonomics to
parity without requiring `Full access`, widening D058 file exfiltration, or
risking duplicate approval cards or duplicate chat replies.

**Amended 2026-12-30:** the plugin is no longer hooks-only. It also has
`rules/AGENTS.md` and skills (`c3-board` with both sample pages, `c3-attach`,
`c3-status` and others), still without `mcp_config.json`.
- **Why:** a chat's rules come once, with its first message, and are lost when
  Antigravity compacts its context; it hardly ever opens the MCP server's
  instructions, and had none of C3's commands in T3. The rules stay in its
  system prompt. They hold only for threads with a chat, and leave the way to
  answer (last message or `reply`) to the chat's own rules.
- **One file list** (`t3AgyPluginFiles`) serves install, check and removal. A
  file that a later version drops must stay known to the removal.
- **Refresh:** `c3-broker refresh-hosts` (each update) and each start of the
  broker write what is missing or outdated while T3 support is on, also in
  profiles made since. A failure there is only a warning.
- **The user's files:** the refresh runs unasked, so every rule and skill has a
  mark of C3's. A file without it in the same place is never replaced or
  removed; the profile is skipped with a warning. Links are not followed.
- `attach`, `detach` and `output` stay out of `AgyT3Tools`; the skills that name
  them add no permission. `topics` is in it: it only reads the list. The
  adapter gives that only to a run that the user began, as `attach` does, because
  it names the user's other projects: a guest, a page, a schedule or another agent
  doesn't get it. As with the rest of the set, only a live thread with a confirmed
  route has it without a card; in one that has no chat, T3 asks.

## D067: Owner-only "Allow for session" on T3 approval cards

**Date:** 2026-12-29

**Decision:** when a T3 Code `approval_request` explicitly includes both
`"accept"` and `"acceptForSession"` in its `options` list, and the broker
advertises `perm_session:1`, C3 renders an owner-only **🔁 Allow for session**
button on a second row beneath **✅ Allow** / **❌ Deny** (`perm:session:<id>`),
and surfaces T3's `session-allow` label and any distinct `session-warning` on
the card (including inline above the file link on long cards). Tapping it sends
`decision: "acceptForSession"` to T3's `runtime-request.respond` (using C3's
existing `orchestration:operate` key; `"acceptAlways"` stays out of scope as it
requires `settings:write`).

Session-wide approval is strictly fail-closed:
- Never offered when `acceptForSession` is absent or `options` is omitted, or
  when `accept` is absent (once-only remains required).
- Never offered unless the run is an operator's own turn (`isOwners(run)` —
  excluding scheduled tasks, agent-started runs, continuations, unknown runs,
  guests, and board pages), no chat on the thread may have guests, no unseen,
  in-doubt, queued, or pending non-owner work exists on the thread, and an
  owner (`master_user_id`) is configured and able to tap on that route (never a
  non-owner's private DM).
- When the broker suppresses `allowSession` (for example, no owner configured
  or a non-owner private DM), it also strips `session-allow` and
  `session-warning` from the card text so the once-only Allow button cannot be
  misread as session-wide.
- Broker-side `resolvePerm` enforces the owner (`master_user_id`) gate,
  `p.allowSession`, and that neither `p.held` nor any route held by the
  requesting session is a guest chat before consuming the prompt; any refused
  tap alerts and leaves the card live for once-only **Allow** or **Deny**.
- Adapter-side `decide` re-verifies `c.allowSession`, `!hasNonOwnerWork()`,
  and no guest chats before sending `acceptForSession`, and `cardID` binds
  `allowSession` and the session scope fields so a card with session approval
  never collides with a once-only card.
- Because T3 keeps a session grant across later turns of the provider session
  (for example, Antigravity labels it "Allow for this thread"), C3 persists
  grants by provider conversation ID (`SessionGrants`, mapping each granted
  `providerThreadId` to the non-guest chat routes held when granted, plus
  `SessionGrantFallback` when T3 has not yet reported a `providerThreadId`,
  preserved across detach/reattach and snapshots) when C3 sends
  `acceptForSession` or observes a live (non-snapshot) `acceptForSession`
  resolution in T3. C3 identifies the active provider conversation from the
  latest started run whose conversation is not a skipped `freshContext`
  scheduled conversation (excluding queued runs, rolled-back runs, queued runs
  cancelled before starting, `freshContext` scheduled conversations including
  notification wakes, and an ordinal-1 sole-run scheduled conversation when
  the same task has a started `freshContext` run — falling back to the latest
  started run overall when every conversation is skipped, then
  `thread.ActiveProviderThreadID` and a sole known provider thread, matching
  T3's `conversationProviderThread`). Historical `acceptForSession` entries in T3 snapshots are
  never imported, so first-attaching, reattaching the same chat, or receiving
  a snapshot after `/new` never wipes the owner's conversation. Follow-up
  operator turns in the same non-guest chat(s) keep the grant (like
  D052/D061); before any later guest message, guest-chat turn, board-page
  script turn, or turn from a newly attached chat on a granted provider
  conversation, C3 forces `freshContext: true` (opening a fresh provider
  conversation and notifying the owner) on every such message until a
  non-scheduled turn actually begins on a new provider conversation — so
  queueing and cancelling one reset message cannot leave a second queued
  non-owner message in the granted session, and a scheduled task running on a
  separate fresh session cannot clear the earlier conversation's grant before
  T3 returns to it. Keyed grants are never erased by failed agent switches
  (`ErrDown`) or concurrent refusal rollbacks when another session approval
  arrived meanwhile.

This amends D060 ("it is never a yes for more than T3's 'once'").

**Why:** agents such as Antigravity on T3's `Auto` mode run shell commands in a
strict sandbox and prompt on every `BypassSandbox` command (such as `git push`,
`gh`, or local deploys). With only once-only Allow, the same command re-prompts
and stalls the agent on every invocation even when the owner intentionally
avoids `Full access`. Surfacing T3's own `acceptForSession` choice as an
owner-only, non-guest, second-row button eliminates repeat prompts across
follow-up turns in the thread's current non-guest chat(s), while keeping
non-owner taps once-only and forcing a fresh context before any guest,
guest-chat, board-page, or switched-chat turn.

## D066: T3 mid-turn messages queue by default, with /now barge-in and an in-memory waiting card

**Date:** 2026-12-29

**Decision:** in T3 Code, an ordinary mid-turn chat message omits
`deliveryIntent` under `queue_after_active` so T3 queues it behind the active
turn instead of steering or restarting the agent, and leaves open approvals
untouched. When the thread is idle, it starts immediately as before.

An operator who wants to barge into the running turn prefixes the message with
`/now <message>` (or `/now` with attachments/album). `/now` sets
`deliveryIntent: "auto"`, keeps all parts of a merged burst or photo album
together in one handover (while staying separate from unrelated messages queued
across `/sleep`), and declines open approvals on that turn only when the `/now`
message was written after the approval appeared in chat (`CameAt`). `/now`
starts immediately when idle, waits in the sleep queue like any other message
while `/sleep` is on, and is ignored for guests, board page scripts (owner
board comments still count as the owner's), and forwards.

When an owner's non-event Telegram message queues behind an active turn in a
non-guest chat, `c3-t3-adapter` signals the broker (`OpT3Queued`) with the
oldest (next-in-FIFO) queued run, a short one-line preview, the queued count,
and whether the active driver restarts on steer. The broker posts one
in-memory waiting card per route showing the preview and count, with
driver-aware promote (**⚡ Steer now** for Claude Code and Codex;
**⚡ Interrupt & send** for Antigravity, ACP, and other restart-on-steer
drivers) and **🗑 Cancel**, reusing `/t3 waiting`'s `T3SendNow` and
`T3TakeOut` actions. A refused tap keeps the card live and clickable with an
alert; only success or the run leaving T3's queue retires it, after which any
next remaining queued run gets a fresh card. Active waiting cards have no
10-minute expiry: they stay live until the run leaves the queue, the route
disconnects or changes holder, or the broker performs an ordered stop (which
deletes open cards, falling back to `"⏳ Still waiting — use /t3 waiting."` if
deletion fails). The card's message id is kept in memory only — the third
owner-approved exception to `AGENTS.md`'s chat-notices rule.

This amends D051 ("A message goes into the turn at work") and D055 ("An
approval that is open at waking is declined by what goes in, as by any
message").

**Why:** steering a running turn by default interrupts or restarts agents like
Antigravity and ACP mid-work and surprises operators who only wanted to queue
a follow-up thought, while also auto-declining open approvals. Queueing by
default makes mid-turn messages safe across every T3 driver, `/now` keeps
deliberate barge-in one prefix away, and the in-memory waiting card makes
promoting or cancelling the next queued message one tap without introducing a
durable sent-message store.

**Amended 2026-12-30:** one tap sends everything the card counts, and each
button has a row of its own.

- With two or more messages waiting, promote reads **⚡ Interrupt & send all
  (N)** or **⚡ Steer all now (N)** and asks the adapter for `T3SendAll`. Cancel
  reads **🗑 Cancel oldest** and still takes out only the message that the card
  shows. With one message the labels and `T3SendNow` stay as they were, and so do
  the buttons of `/t3 waiting`, which are about one message each.
- T3 has no command that sends several queued messages, and promoting them one
  by one restarts Antigravity and ACP agents each time. So the adapter makes one
  message of them, in the first: `queued-run.edit` gives it everybody's words in
  order under their `[msg N]` numbers, one C3 note about all of them, and all
  files. Only when T3 has that does `queued-run.cancel` take out the others, and
  `queued-message.promote-to-steer` sends the first (`queued-run.start` if the
  turn ended meanwhile). Whatever fails between, each message is still in T3's
  queue or in the first one; a second tap goes on from there and puts nothing in
  twice.
- What the card doesn't count is never taken along: a guest's or a page's
  message, one from another chat or typed in T3, one T3 holds back, a tap or a
  reaction. All preconditions of a single promote are checked for all of them
  before anything changes, and again before the promote.
- A message that would lose something in another ends the group: a slash command
  or a fresh start, one with another model, one whose C3 note was removed in T3's
  window, or one that would go past a limit of T3's (120,000 characters, 100
  files, 80 MiB of images, a note of 64,000). Those before it go in, the answer
  says how many, and the rest get a new card.
- While this runs, the adapter leaves the card alone, so its steps don't post
  cards of their own.

**Why:** three queued follow-ups took three taps and three restarts of the
agent, each cutting off work on the one before. Two buttons in one row were cut
off on phones.

## D065: Pragmatic minor vs. patch release versioning

**Date:** 2026-12-28

**Decision:** while C3 is pre-1.0 (`v0.X.Y`), patch releases (`v0.X.Y`) carry
bugfixes, reliability/CI improvements, and small UX or quality-of-life tweaks
on existing surfaces; minor releases (`v0.X.0`) are reserved for major
milestones or new headline surfaces (such as T3 Code integration, a voice
overhaul, or a new channel/board milestone).

**Why:** keeping minor bumps meaningful makes the release list easy to scan for
users while allowing fast, frequent patch releases for fixes and day-to-day
workflow polish without inflating minor numbers every week.

## D064: A voice note's message turns from "Transcribing…" into its words

**Date:** 2026-12-27

**Decision:** when a runner starts on a voice note in a non-guest Telegram chat
(or any channel implementing `channel.TranscribingShower`), the broker sends one
silent "Transcribing…" reply in its own goroutine before download and edits that
same message into the transcript (or failure notice) once the words are stored.
The message uses the same animated star and plain-emoji fallback memory as
`ShowWork`, with no microphone prefix, and shows the active STT service and
model in italics on the second line (such as `OpenRouter · google/gemini-3.7-flash`).

The Python STT chain (`stt.py`) prints one `[stt-engine] <service> | <model>`
line on each provider or model change (including Gemini's safety-fallback model)
to an inherited copy of `stt-handler.py`'s stderr (`C3_STT_STATUS_FD`, POSIX
only; Windows omits the second line). The Go STT plugin validates every line
against a strict allow-list (dropping URLs, long key-like runs and anything
else, unlogged). The broker remembers the previous note's first service and
model in memory to show immediately; the script confirms it with no extra call
or corrects it with one edit.

Because a live message fixes the note's place in chat, its final edit does not
wait behind earlier notes' readbacks, while still holding the readback FIFO
chain so a later note without a message cannot overtake. If the edit fails (one
retry on an uncertain outcome; "not modified" counts as success), or for huge
`.txt` transcripts, Telegram sends a new message as before and deletes the old
one; if a long 429 blocks all attempts, one late edit replaces it with a short
note. The message id stays in memory only — the second exception to `AGENTS.md`'s
chat-notices rule. An ordered stop edits any open message with a stop notice;
after a crash it may stay while the restarted broker posts the words as a new
message. Guests' chats, transcript-only `retranscribe`, the web chat and boards
are unchanged.

**Why:** voice transcription takes seconds, and previously the sender saw
nothing until the transcript arrived (after an additional 1.5 s merge window).
Showing "Transcribing…" with the exact provider and model right away gives
immediate feedback without adding a second message to the chat, and never holds
up intake, transcription or delivery to the agent.

## D063: The owner's projects can live in their private chat

**Date:** 2026-12-26

**Decision:** topics of the owner's private chat with the bot can be a group in
`mappings.json`, and the chat's id must be the owner's. The route of such a topic
is the chat and the topic, as in any group, so nothing else in C3 is new for it.
No session may hold a topic of anybody else's private chat, whatever the file
says and however the session asks. The owner turns it on with `/private` and a
tap on a card. That makes the chat the default group and ends the leave for full
access that was given to it as one conversation; every topic asks anew.

Telegram has the switch for such topics in @BotFather. C3 reads it and never sets
it, and only Telegram's channel knows of it.

A topic moves from a group by getting a second one in the private chat. First the
T3 thread is connected to it, with its web chat and boards, then the waiting
messages are copied and removed from the first, and last C3's records change.
Whatever stops a move leaves the first topic on the list, and moving it again
goes on from there. `mappings.json` keeps which topic a private one was made for,
and it is used for no other: two projects of one name never share a topic. A
running turn, an open question, a live terminal and a message or an answer on its
way make C3 leave the topic alone and say why. C3 deletes no topic and moves no
history.

Commands and lists in any other chat, another operator's included, treat the
owner's private chat and its topics as if they weren't there. Agents' tools see
them, because agents work for the owner.

C3 takes over the name that an operator gives a topic in Telegram. The first
message in a topic of the owner's private chat that no session has is answered
with the card of `/t3` in place of the line that it is held.

**Why:** the owner wants no group. A group with one member needs an admin bot, a
privacy setting and a list of who may write; in the private chat all three fall
away. Another person's private chat has the same shape, though, and what is
written there is a guest's at best, so the rule goes by whose chat it is and not
by a list that somebody could extend.

The thread goes before its messages because a message that is copied to a topic
without a holder could be taken by another session. Once the thread has both, the
copies have one reader, and the rows' ids keep a second try from copying twice.

## D062: A list shows what a T3 agent does, while it does it

**Date:** 2026-12-26

**Decision:** while a turn from the chat runs in T3 Code, the chat shows one
silent list of what the agent does. It grows line by line and is deleted as the
turn ends. It takes the place of the typing indicator while it is there.

Each layer knows only its own part. The adapter tells the broker the whole picture
of the turn in C3's own words (`work_update`), at most once a second. The broker
makes lines of it, and decides when a message begins and ends. The channel decides
how it looks, and how often the chat can take a change. Another agent's adapter or
another channel needs nothing from the other two.

All of it is in memory only. This is the one exception to the rule on chat notices
in `AGENTS.md`: an ordered stop deletes the open message, and after a crash it stays
as it is.

A list is deleted before an answer comes below it, also in the middle of a turn. That
holds up the answer by three seconds at the most, and nothing else waits for a list:
each chat has its own. It also ends as soon as its session goes or another takes the
chat. A message has at most 30 lines, 3,500 characters and 24 hours (Telegram lets a
bot delete only messages younger than 48 hours; after a longer sleep one can stay). What comes after that begins the next
one, but if most of the lines still run, it is only counted.

Half of a chat's slots stay free for messages, and all lists of a group have at most
15 of its 20 calls a minute. Only the end of a list may use more of that half, never
the last slot. After Telegram refused a call for its rate, no list changes for ten
minutes; an open one can still be deleted. A list that fails or comes too late is
dropped without a word. A chat that may have guests never gets one, because the lines
name files, commands and what the agent thinks. A line with one of C3's own keys is
replaced.

Telegram could also show it as a draft in a private chat. But while one is open,
its app has no Send button in the whole chat, whatever the topic, so C3 edits one
message there too.

**Why:** typing says that something runs, not what. The owner of a long turn had to
open T3 to see whether the agent was on the right way. One message that changes
tells it without a sound and without filling the chat. Once it is over, the message
is deleted, because a finished list is of no use in the middle of a chat (for what
ran, there is `/t3 steps`). The whole picture each time costs a few kilobytes on a
local socket, and no lost or doubled update can make the list wrong.

## D061: The owner can give a thread full access from the chat

**Date:** 2026-12-26

**Decision:** the page "This thread" of `/t3` sets a thread's permission mode.
Supervised, Auto-accept edits and Auto are open to any operator. Full access is
an action of its own, for the owner's tap alone, in a chat without guests. This
adds to D052 and changes nothing in it: the tap records the same yes as the
button under C3's question, C3 raises the mode right before the next message
that finds the thread idle, and a guest's message or a page's act never brings
it.

Every yes, this one and D052's, ends when the thread's agent changes, also while
C3 was away, or when T3 no longer has the events that would tell. The next
message is then settled as in a thread that never had a yes. In a chat on the
owner's list, full access that the thread has stays with a new agent too, but one
that was only promised gives that agent nothing.

This yes can come for a thread that never had full access. Once it has ended, C3
sets the mode that the thread had at the tap, if that is stricter than the one C3
would set. It does so before the next message from a chat goes in, as in D052.
Until then T3 keeps full access, also for what is typed in T3, and also after the
thread let go of its chat. C3 remembers that mode only while full access is on or
promised.

**Why:** a mode chosen in T3's window stays in that window until a message is
sent there, so somebody who writes from the phone never gets it, and the agent
asks for every step. Full access isn't one value of the action that sets a mode,
so no wrong value can turn into it. Both sides check: the broker who tapped and
whether the chat has guests, the adapter that chat, that agent, and once more the
broker's word when it raises the mode.

## D060: Allow in the chat is as good as T3's own window

**Date:** 2026-12-26

**Decision:** in T3 Code every approval of every agent gets a card with Allow
and Deny. The card has all that T3 says of the request, unaltered, and where T3
leaves something out it says that. What makes a card is what T3 tells, never
which agent asked. There is no card where a yes would mean something else than
in T3's window or nobody could say what it means: the request is of a kind that
C3 doesn't know, T3 offers no yes for one time, T3 has lost the agent, or the
text is too long to send. What Claude's own hooks report adds details to the
card, and no longer decides whether there is one. If a guest's message or a
board's page is behind the turn, the card says so.

This amends D051, which had Allow only for a shell command that T3 shows in full
twice, and D053, which had it only where C3 could show the whole request.

**Why:** the owner asked for it. T3's window lets the same person allow the same
request with the same words, so a stricter rule in the chat guarded nothing and
sent him to the computer for most agents. Each new agent would have needed a way
of its own to be trusted, and T3 can't tell all of a call for any of them.

What the owner accepts with it: a card can be as blind as that window. T3 can
show a tool of another server as a shell command and drop arguments of any tool;
its name for a tool is what the agent says; some requests have only a title; and
with agents of T3's ACP registry one allowed command opens T3's terminal for the
rest of the turn. The card can't know these cases, so `docs/USAGE.md` tells
them. What stays from D051 and D053: only an operator's tap counts, a yes counts
only for the text on the card that was tapped, and it is never a yes for more
than T3's "once". C3 answers a request once: if T3 still waits then, or asks for
something new under the same id, the chat is sent to T3, because nothing tells a
new question from the old one for certain.

**Amended 2026-12-29:** When T3 explicitly lists `"acceptForSession"` alongside
`"accept"`, non-guest, non-bound chats add an owner-only **🔁 Allow for
session** button on a second row (D067).

## D059: A tap waits until Claude Code's turn is over

**Date:** 2026-12-26

**Decision:** a tap on a button of the agent's own message doesn't go into a
running Claude Code turn. The broker stores it as a message in the queue file,
and it goes in when the turn is over, alone, as a turn of its own. Taps keep
their order. What people type or say still goes in at once, to steer the turn,
so it can overtake a waiting tap. Allow/Deny cards, answers to `ask` and what
comes from boards and the web chat don't wait.

With no session in the chat, the tap waits for one. Every stored tap says that it
is only for the session that sent the message: another one may take it. At a
normal stop, C3 stores the taps that it has taken. In a crash, or if a worker
doesn't end in time, a tap that was answered "Received" can still be lost. If C3
stops while Telegram has an older message to send again, a tap can come twice. A
tap that C3 can't take is answered "Not taken. Tap again.", and the buttons stay.

The adapter reads from Claude Code's own record whether a turn is on, and tells
the broker (`turns:1`). There is no limit while a tool runs. Without one, a turn
counts as over when nothing was written for 15 minutes. If the record is missing
or has a form that C3 doesn't know, the tap goes in at once.

**Why:** Claude Code labels what comes during a turn as not from the user. The
agent then can't take a tap as a yes, and asks the same question again. Between
turns the same tap has no such label. The broker holds the tap because its queue
outlives a restart of either side, and because only one of them may repeat a
delivery. The adapter looks once more just before it writes, and gives the tap
back if a turn has begun.

Not promised is that a tap never meets a turn: one can begin in the moment
between that look and Claude Code taking the message. Esc before Claude Code has
written anything leaves no trace in the record, so a tap can then wait for the
15 minutes, or until the next turn is over.

## D058: An agent in T3 Code sends a file without asking

**Date:** 2026-12-26

**Decision:** with Claude Code and C3's plugin, a reply that carries a file
brings no question on Supervised and on Auto-accept edits, as one without a file
never did. Taking or leaving a chat still asks, and so does writing to the chat
because the user asked for that in T3's own window. Other agents ask as before.

**Why:** the owner chose it, knowing what the question was for: a guest could
talk an agent into sending a file that the computer's user can read. The answer
to that is whom you invite. A question at each picture or report that an agent
sends costs more than it guards, and on Auto and with full access there was none
anyway. C3 reads the file itself, so Claude Code's rules for reading files don't
cover this way. C3 still refuses its own keys, as a file or as text.

**Amended 2026-12-26:** every other agent in T3 can send files from its thread's
project folder without a question too, on every setting. It ends its last message
with one line for each, a link with a paperclip, so this needs none of C3's
tools and is the same for all agents. Only the last lines count: then C3 needn't
follow what is a block of code or a quote in the text above. At most ten go at a
time, under their real names. The owner agreed to files of that folder only. So
C3 asks T3 for the thread's folder when the answer goes, as that can change,
opens each file through it and sends what it opened. That guards against
accidents, as an agent with a shell can copy any file into the folder. The same
holds for images now. The turn has to be the owner's alone: an operator's message
began it, nobody else's is in it, and it goes on with no other turn or work. What
C3 can't tell counts as not. No file goes this way to a chat that may have
guests, in anybody's turn: what a guest wrote before is still in the agent's mind
when the owner writes next, and the guests read what comes. Otherwise the agent
needs the tool, and so a question, except in Claude Code, where the decision
above holds.
What C3 refuses is the same as above: its own keys, and no other file that looks
secret, such as a `.env`. If the thread's folder holds C3's own state with the
messages of all chats, as the home folder does, or lies in it, nothing goes out
this way. A file from elsewhere still needs the tool, and so a question.

## D057: A message is stored when it comes, and delivered when its window ends

**Date:** 2026-12-26

**Decision:** a route's worker writes each message to the queue file as soon as
it takes it, and only then may Telegram's offset pass it. A voice note is stored
at once too, with a placeholder for its words. The window (`debounce_ms`) no
longer decides when something is stored. It still decides what reaches the
session as one push; a lone voice note is released at once so transcription
begins immediately, while a voice note in a text burst waits out the window so
the texts stay merged (D064). Until it ends, its rows
look as if they were still on their way: no fetch, notice or delivery sees them. Events, such as a tap or a reaction, have no part in this.

**Why:** a burst used to be only in memory until its window ended. Telegram
sends such messages again after a crash, but nobody does that for the web chat
and the boards. Showing the rows before the window ends would split a burst, and
the push would bring again what a fetch had just taken. Which rows a window has
collected is only in memory: a worker that ends leaves them to the next one, and
after a restart there is no window, so every row is there to be delivered.

Not promised is that a message comes only once. If C3 crashes after the row is
written and before the offset has moved, Telegram sends the message again, and
it gets a second row. The other order could lose it. If the disk refuses the
row, Telegram sends the message again later. Nobody does that for the web chat
and the boards: their text goes to the live session if there is one, and a
warning tells the sender.

## D056: A watch runs a command only as the owner's tap allowed it

**Date:** 2026-12-26

**Decision:** C3's broker runs one program for a watch, on Linux and Mac, after
the owner (`master_user_id`) tapped **Run it** on its card. C3 parts the command
at blanks and starts the program directly, by its full path. Any sign that a
shell would read is refused, and so are a line for a shell (`sh -c`) and the
common programs that start another one (`env`, `timeout`, `xargs`). The card
shows the command, the program, its folder and the files that it names and that
the user could change, found as the system finds them. The tap is for exactly
that: C3 compares these files before and after each run, and any difference
takes the tap back and brings a new card. A named file that is neither
executable nor a script with `#!` is refused, with what to do instead. An
allowed command goes on after a restart of the computer. The card comes to the
watch's own chat, or to the owner's private chat if the agent talks with guests
elsewhere; never to a board or the web chat. No command runs for a chat where
guests can write.

**Why:** the command runs with all the user's rights and outside every agent's
sandbox, long after the agent that asked for it has ended, so an operator's
ordinary tap is too little. "Run `./check.sh`" says nothing if the agent can
rewrite the script afterwards. Twice C3 guessed from a line for a shell which
files it meant, and `cd`, links, quotes and `PATH` each made it show one file and
run another. So there is no such line, and C3 gives no word a meaning. The program still can: `make -C` takes a name from another folder than the card shows, and the card says so. The price is
that anything with a pipe, a variable or a changing file has to stand inside a
script. Limits stay, and the card names the first: C3 doesn't see what a script
or a program reads or starts by itself (make, npm, git, `python -m`, `perl -e`),
and a script around them doesn't help; no list of programs that start others is
complete. A change between the last look and the end of a run is only noticed
afterwards, also if it is put back, but the changed file can have run. Running a
copy instead would close that and take the script away from what lies beside it.
A program that leaves its process group survives a stop; C3 sees it on Linux by a
mark in its environment, unless it clears that. None of this is a wall against a
hostile program of the same user, as in D051.

## D055: A thread sleeps by command or after an hour, and the broker keeps what comes

**Date:** 2026-12-26

**Decision:** `/sleep` holds back everything that comes for a T3 thread, in all
of its chats, until `/wake`, the button, or a new pick on `/t3`. The broker does
it, at the one place where a push goes out and at the look into the queue. The
rows stay in the queue file as for a thread that isn't there. What was pushed
before the sleep still goes in, with what is older. The sleep is kept by thread
in `sleep.json`; if that can't be read, all are awake. The broker tells the
adapter of a waking before any push, and the adapter then looks at the queue
first. Taps on approvals and questions pass, and `/stop` too.

A thread also falls asleep an hour after its last work, or after its last waking.
Its adapter reports when that work ended, and the broker looks at the clock only
when something would have to wait: as a message comes, or as the thread looks at
its queue and finds one. So there is no timer, no sleep that nobody was told of,
and whoever writes gets the line with the button. What went to the thread counts
as work for an hour, as T3 shows its turn only later. Without a report it stays
awake. A thread with a guest chat has no clock, as guests can't wake it, and
neither has one without a Telegram chat, as the web chat and boards have no
commands. If messages waited at a waking, the hour begins as the first of them goes
in, so one that is woken while T3 is closed gets it whole.

**Why:** an agent's provider keeps its context in a cache for a while. Once that
is cold, the first message pays for reading all of it again, and so does each
one that comes alone after another pause. Messages that collect pay once. The
broker keeps them because it already stores each one, in order, for sessions
that are away. The adapter would need a second store for that, and could lose a
message between the two. After an hour the cache is usually cold.

Not promised: that nothing is lost in a very long sleep, as the queue's limits
hold (1,000 messages or 90 days). C3 doesn't end the agent or its background
work, and a turn that T3 or the agent begins by itself runs. An approval that is
open at waking is declined by what goes in, as by any message.

**Amended 2026-12-29:** Ordinary messages queue behind an active turn and leave
open approvals intact; only `/now` declines an open approval (D066).

## D054: A terminal session goes on in T3 as one thread, and in one place at a time

**Date:** 2026-12-26

**Decision:** an operator can take the terminal session of a topic, of Claude
Code, Codex or Antigravity, into T3 as one thread. The broker takes the session from its own
records only. The adapter first finds the agent's record in the home that T3's
own agent uses, and the folder that this record belongs to; without both it does
nothing. It goes by what T3 says of that home and never by its own variables,
which come from whichever terminal started C3. A variable that T3's server
itself was started with stays unseen, and its agent then lacks the conversation;
USAGE says so. The thread's id is made of the session's,
so a second tap finds the same thread. After T3 made it, C3 reads it again, and
connects it only if T3 says that it goes on with that session. A thread starts
on Auto, never higher.

C3 refuses while a terminal that it knows has the session open, and asks once
more if the record changed in the last two minutes. The terminal's own record
stays as it is. If a session of another agent has the chat, the card says so,
and the operator's pick takes the chat from it, as for any thread.

When a terminal opens a conversation, the broker asks the adapter once to let go
of it, if any thread has a chat. The adapter finds the threads that go on with
it, by the agent and the agent's own id for the conversation as T3 tells them. A
thread's name proves nothing: after `/new` it has another conversation, and one
that began in T3 never had such a name. The adapter lets go only if nothing in
the thread is at work, waits its turn or waits for an answer, and its last
answer is in the chat; work is what `/status` counts, and what C3 can't read
counts too. T3's news come a little later than its answers, so the adapter waits
until it has heard of each run that T3 names, and until the broker knows which
messages T3 has. The broker names the threads that have a chat, since a thread
hears of its own a moment later. If no answer comes in time, each of those chats
hears that both may be in the conversation. It ends the agent's sessions in T3, then gives the chat up.
Otherwise the thread keeps the chat and C3 says there why; the terminal then
gets the chat only if its user takes it over. Doing that by name doesn't end an
idle agent of T3's: only the opening asks for it, and `/t3`. A thread
whose adapter has ended counts as none. This holds whether or not the terminal
gets the chat back by itself. When a thread claims its chat, the broker names
the sessions that are open in terminals, and the adapter warns once if one is
the thread's: after a restart a terminal can be there first. If that terminal
has the thread's chat too, the broker asks for the same release before it tells
the thread that the chat is gone, because the thread then drops what it still
had for it.

An import uses the thread that has the conversation, if that thread is connected
or had it when a terminal opened it; the adapter keeps the last 200 of those
(not one that lost its chat while T3 was off, if T3 stays off for an hour more).
Before such a thread gets a chat again, by an import or by "Continue a thread",
T3 ends its agent: one that was alive before the terminal went on would answer
without what was said there. If something is at work in the thread, C3 refuses
instead. An import also drops a `/new` that no message followed, since the
session is wanted with its memory. Of T3's other threads C3 can't tell cheaply:
T3's list doesn't name the agent's conversation. So a thread that T3 itself
began and that had no chat then stays unseen, and the session can get a second
one.

`/t3` offers of each agent the session whose record of the chat is the newest,
and the operator picks if there are several (amended 2026-12-26; before, it was
only the newest of all, and none while another agent had the chat). A session
that lost the chat to another agent, or let go of it, counts too: that only
keeps it from getting the chat back by itself. So a recovery
that gets a session all of its Telegram chats back dates its record if another
session's is newer, or if its own is older than an hour, which keeps it from
being forgotten. The usual reconnect writes nothing. The web chat doesn't count:
there is one per owner, and it moves about.

Antigravity (amended 2026-12-26): T3 gives its Antigravity a home of its own, so
C3 copies the conversation there before it makes the thread, and only reads the
terminal's: its database and its folder, nothing else of that home. It copies
nothing that is open or not written down completely. The copy is put together
aside and moved into place at the end; if that or the thread fails, it goes
again. One that is there already is never replaced, since it has T3's part. The
two then go separate ways, so nothing above about a conversation open in two
places holds for it: a terminal takes nothing back, and C3 says that it is a
copy, and at the next `/t3` if the terminal went on since. A link to the
terminal's would keep one conversation, but T3 refuses links in that home when
it looks for errors and subagents.

In every connected thread C3 notes which conversation of the agent's each of
T3's records stands for. If T3 puts another in its place, the chat hears that
the agent begins anew. That catches also what C3 can't see before, such as a
folder that Antigravity doesn't count to the conversation. It doesn't catch an
agent that begins an empty conversation under the old one's id.

**Why:** T3 takes any session id, and its agent begins an empty conversation
without a word if it doesn't know it. An older T3 leaves the field out just as
silently. Both would look like success. Two programs in one conversation split
it, and neither the agents nor T3 stop that. T3's own import takes in a whole
project, up to 100 sessions with full access, where one was meant. T3 never
gives out the id of a deleted thread again, so C3 has three ids for a session.

## D053: Allow is offered where the whole request can be shown

**Date:** 2026-12-25

**Decision:** in T3 Code the chat gets Allow where C3 can show the whole of what
will run: for shell commands by T3's own record, as in D051, and for the rest of
Claude Code's tools by Claude's own hooks, tied to T3's request by the call's
id. T3's request stays the one door through which an answer goes. The hooks only
report: they never answer, and no report means no Allow. A card shows every
field of the call, or a text file does and the card is a reply to it. A yes is
for that one call; there is no "always".

**Why:** T3 leaves out what it doesn't need for its own window: of a file change
it keeps the name, of a long input the beginning. Claude's `PreToolUse` hook
knows the call's id, and its `PermissionRequest` hook the input as it will run,
so C3 pairs the two by what the call is given. If another hook changes the call
in between, there is no pair, and nobody can say which call it was: no report
counts then for any open call of the same session, agent, folder and tool. A
shell command that isn't the one in T3's request gets no Allow either. If two
equal calls are open, the reports can't tell them apart, so both wait until as
many have come as there are calls. Two reports that say different things about
one call count for nothing. The reports hold the contents of files, so they stay
in memory and out of the log, and an update of C3 forgets them; what is open
then is answered in T3. This is no wall against a program of the same user, any
more than D051 is: such a program could answer T3 itself. Three limits stay. A
hook of the user's that gives one call the exact input of another can't be seen
by comparing. A link in a path can change after the card was written. And the
list of characters that pass for others holds the common ones only.

**Amended 2026-12-26:** The hooks add to the card what T3 leaves out, and no
report no longer means no Allow (D060).

## D052: A thread keeps full access only on the owner's tap

**Date:** 2026-12-25

**Decision:** C3 still sets a T3 thread with full access to Auto before a
message from the chat goes in, unless the owner (`master_user_id`) has said
otherwise. For one thread in one chat that is a button under the line that says
so. The tap only records the yes: the adapter raises the mode itself, right
before the next message that finds the thread idle. For a whole chat it is a
switch on `/t3`'s card, kept in `t3.trusted_chats`. That list only stops C3 from
lowering a mode; it never raises one. A guest's message always lowers it, ends
the yes, and takes the chat off the list. No raise comes while a guest's message
still waits in T3. Since D061 the yes also ends when the thread's agent changes.

**Why:** a tap that raised the mode at once would meet T3's refusal during
Claude's turn, or a guest's message on its way in, and T3 gives a turn the mode
that the thread has as the turn starts. An agent can attach itself to any of the
owner's chats, so being in one must not give it more than it had. The broker
checks who tapped, on which card, and no tool, command or socket message changes
the list, since any local agent could use those. A broker that is older or
doesn't answer counts as a no, and then the line has no button: an older one
would take the tap from any operator. A refused raise holds no message back,
because the work matters more than the mode. When it isn't clear whether T3 did
raise the mode, C3 lowers it before anything else goes in, and starts over. T3
may refuse that too, so a message that T3 took after the raise also settles it,
once T3 shows it: what T3 shows by then has the raise in it, if there was one.

## D051: T3 Code gets one adapter for all its agents, and T3's own word decides

**Date:** 2026-12-24

**Decision:** one process, `c3-t3-adapter`, speaks for every thread of a T3 Code
that is connected to a topic. It follows the thread through T3's own API, puts
chat messages into it and brings the final answers back, whatever agent runs
there. Most of its work is the same for every agent, with small branches where
T3's drivers differ: the safe mode for ACP and unlisted drivers, which drivers
receive the thread's id on C3's tool calls, Claude Code's approval hooks,
Antigravity's tool-approval rules and session copies, and importing terminal
sessions; what works with which agent is in `docs/USAGE.md`. C3's own adapters come up without tools inside T3. For what an
agent waits for, what T3 lists as open decides which cards the chat has, and T3
says how each ended. It is off until the owner runs `c3-broker t3 on`, and works
only with the versions of T3 whose records it knows: a missing field turns off
what needs it, and the chat is told.

C3's tools inside a thread act only for that thread. T3 names it to some agents;
for the others a call counts if T3 shows it running in the thread. Where neither
is certain the tools refuse, and the final answer still comes.

**Why:** the agents that T3 starts have no terminal and no session that C3's
other adapters could hold, and T3 changes how it starts them. Its API is the one
place where all threads look alike. An approval is only as good as what the card
shows, so Allow is offered only for a shell command that is there in full and
that the agent's own turn names too. The proof of the thread stops mistakes and
easy tricks; it is no wall, because any program of the same user can reach the
broker's socket itself.

A message goes into the turn at work, as it does when typed into T3, but a
guest's waits for a turn of its own: it must not steer the owner's work or
receive its answer. For the same reason nothing that began in one chat follows a
thread to the next, except an approval or question that is still open, and what
somebody types in T3 is not answered to guests.

A yes counts only for the text on the card that was tapped, and nothing written
before a question is its answer: both would be a word that nobody gave.

**Amended 2026-12-26:** Every approval of every agent gets a card (D060).

**Amended 2026-12-29:** Mid-turn messages queue by default under
`queue_after_active`; `/now` barges into the turn at work (D066).

**Amended 2026-12-30:** T3's agents get the whole protocol of `internal/mode`,
in the words that hold in T3 (`internal/mode/t3.go`), from one text: the MCP
server's instructions, the rules with a chat's message and the Antigravity
plugin's rules file.
- **Why:** each place had its own selection, so agents in T3 didn't know the
  multi-part reply or on-the-go mode, and nothing showed it. The table in
  `internal/mode/modetest` now says which surface has which piece; a piece that
  is missing without a reason there fails the tests of that surface.
- **The rules go again** with the chat's next message once they differ from the
  ones that the agent has (an update, a guest), and after a compaction that T3
  reports. Claude Code and Codex tell T3 of theirs; Antigravity doesn't, and has
  its plugin's rules file for that (D068). C3 keeps a digest for each chat, and
  the last compaction by T3's number for it, so that a restart or a snapshot
  doesn't repeat them. Whether the agent has C3's tools stays out of the digest,
  because a restart forgets it.
- **Boards** keep only their own rules (`channel.BoardRules`): they show plain
  text.

## D050: Everybody but the operators is a guest, and guests can only write

**Date:** 2026-12-23

**Decision:** in a paired group only the ids on `allowlist.users` are operators.
Anyone else there, and anyone named under `guests`, is a guest: their plain
messages reach the session, each alone and opening with a line that says who
wrote it. Everything else is closed to them, new kinds of event and command
included. The role is read from the live config at each step. The mark goes on
the copy that leaves the broker; the queued row stays as it came.

**Why:** a paired group used to give every member the owner's voice: their text
was merged with the owner's, and their taps answered asks. The mark sits in the
text because every adapter shows text and only some show fields. The row stays
untouched because delivery receipts carry its hash. A mark cannot make an agent
obey, so what must hold (commands, taps, approvals) is refused by the broker.
Under the mark every line of theirs opens with `> ` and `<` is written `&lt;`:
a raw text could hold the end of its message and a next one from the owner.
C3's own prompts and notices carry commands, folders and other projects, so a
group paired with `--guests` gets none: they go to the owner's private chat. A
guest is added only by the owner's tap (`master_user_id`, not just any operator), since any local
agent can run the command, and a guest's code can never make an operator. For
the same reason `pair dm`, whose code makes a full operator, asks the owner
first, and `setup pair dm` takes nobody new. Only while there is no operator at
all is a code given without a tap, and its sender becomes the owner. A group's
code needs no tap, because it counts only from an operator's own hand in that
group; an anonymous admin can't be recognised, and without an operator no group
is paired. (`setup pair group --id` takes a chat id without a code, like an
edit of `mappings.json`; C3 doesn't suggest it when a code stays away.) An owner
who lost their account edits `mappings.json`; there is no other way in, because
one would be open to every local agent too.
The board page's empty connection allowlist belongs to the same work: a page
that shows a guest's words must have no way to send others out.

## D049: Options and canvases are the page's, taught by samples

**Date:** 2026-12-23

**Decision:** C3 gets no feature for options to choose between or for a zoomable
canvas of screens. The board skill has a short section and two tested sample
pages that agents write theirs from, and the attach result says that a choice is
taken through `c3.chat`'s quick answers.

**Why:** tried in the real shell at phone size, a page can already do all of it
in a few dozen lines: pan and pinch in the sandboxed frame, tell a drag from a
tap, keep the view while one screen changes, and take the choice as the owner's
own tap. A C3 feature would fix a form, against D045, and the shell would have
to learn what an option is.

## D048: Every version of a board's page is kept, whole, and the owner can go back

**Date:** 2026-12-23

**Decision:** C3 keeps every page version as its own file and deletes none; this
replaces D043's last five, and its diff history. The version list is read from
the board's log, so it says what each version answered. Going back to a version
copies it on top as a new one, and only the owner can. What was said and
approved never goes back. Each line of the owner's tells the session until a page
replaces the return, and a page that answers none of those lines is refused once.

**Why:** what a diff history was wanted for is that nothing is lost and any
version can be seen. Whole files give that at about 100 KB a page, survive a
damaged neighbour, and the agent can copy one. A diff chain adds code and a way
to lose every later version after one bad link. Rewriting history would make a
wrong undo final. A line to the session at once would cost a turn with nothing to
do (as D047 has it for selections), and without the refusal its next page would
silently bring back what the owner just undid. A limit for boards that programs
update by themselves is an open question.

## D047: Magic Link: a board as a live page the owner changes by pointing

**Date:** 2026-11-24

**Decision:** C3 sends the owner a live board link in place of a static HTML
file, and the board shell carries a Magic Pencil: the owner draws a freeform or
rectangle selection over the page and types or speaks a command; the agent
changes the page, which updates live, and its reply shows as narration over the
page. The shell draws the shape on its own layer; the page's SDK, the only code
that can read the frame, names the elements under it (selectors, text, boxes);
C3 checks the selection and sends it to the session only with the command that
answers it, on a line of its own. Nothing in the page is wrapped or marked for
selection. A change outside parts is patched into the live page (three-way,
against the previous stored text); only a changed script reloads it. The link
is the front's origin when one is configured, else the listener's address.

**Why:** pointing is faster and more exact than describing where on a page a
change goes, and a live page shows the change at once. Wrapping sections of
the page in marker elements was rejected: the page the owner sees would no
longer be the page the agent wrote, and changes to it become hard to follow.
Building on boards reuses their sign-in, front, voice, threads and storage
instead of adding a second live-page path. A selection without a command would
cost the agent a turn with nothing to do, so it waits for its command.

## D046: A T3 Code adapter lives in C3; T3 Code becomes the main path

**Date:** 2026-11-21 (ruled 2026-11-14, recorded at the handover)

**Decision:** C3 gets a first-class adapter for T3 Code sessions, in this public
repository (C3 only talks to T3, so nothing private is needed on C3's side).
Once it works, T3 is the main way sessions run, and the direct CLI path (a CLI
started with the C3 plugin) stays working as the fallback.

**Why:** the maintainer runs Claude threads through T3; without an adapter
those threads load C3's plugin but get no live messages, and boards can't
reach them. Keeping the direct path means nothing breaks while the adapter is
young. Built since: D051.

## D045: Boards serve understanding, not a format

**Date:** 2026-11-19

**Decision:** A board exists so the owner grasps the work and decides without a
wall of text and without losing track when many points are open at once. It
succeeds only if the owner understands and can work things out with the least
effort; if the owner is lost or frustrated, it failed, whatever it looks like.
So C3 never fixes a page format: the agent picks the representation the owner
will digest most easily for each piece of work (a scroll-through list of points
discussed one by one, playable screens and flows for non-technical readers, a
narrated diagram for architecture and workflows, a comparison, a timeline), and
the board skill teaches the choice. C3's part is the layer every form needs:
per-part threads, voice notes, approvals, and redrawing only what changed. Next
in that layer (ROADMAP): sending only the changed piece instead of the whole
page, a zoomable canvas and slideshow for screens, and pointing at an exact spot
or region to talk about it.

## D044: One sign-in through the front covers the web chat and boards

**Date:** 2026-11-19

**Decision:** The authenticated HTTPS front (`channels.web.front`), which until
now opened only boards, also opens the web chat when its `from` is on another
host, under the same check: a request on the front's `Host` is the operator only
when its TCP peer is the front's address and the identity header holds exactly
the configured operator. Signing in at the front is the whole sign-in, with no
second step. Off the front nothing changes: C3's Telegram link and cookie are the
only sign-in there, and the header never counts.

A local `from` (loopback, or one of this host's own addresses, which the web
channel reads from the host's interfaces on every front request, since an
address can come up after start; an unreadable list counts as local) keeps the rule from before: the front's `Host` reaches board
routes only, every other path 404. Such a `from` can't tell the front from any
process on this host, and a port fence can't separate the front from the owner's
own browser there, so opening the chat would let any local process drive the
session. The cost: a front on C3's own host serves boards only.

On a front that serves the chat anyone else gets one uniform 403 on every path,
so an unvouched caller learns nothing about which routes exist. C3's own login
pages send the operator to the chat, and the token exchange, fresh link, logout
and health check are 404 there, so the front can neither mint, spend nor end a
C3 login.

The front viewer's per-browser chat state is keyed by `front:<operator>`, which
no cookie hashes to, and lives in memory only: no C3 session is made for it, so
nothing it creates can sign in off the front, and C3's cookie never signs in on
it. Rejected: minting a C3 cookie session behind the front, which would put a
front-made credential in the store that the direct path trusts. The cost: all
browsers through the front share one spoken-replies setting, it resets on a
broker restart, and a send retried across a restart is delivered again, as a
board act already is.

When the running web channel serves the chat on the front, `attach web` sends
no Telegram login link (the front already signs the owner in) and its result
names the front's origin, read from the channel, not from reloaded mappings. The
Telegram link from `c3-broker web link` or the login page's fresh link still
opens the direct path.

## D043: Boards are kept for good

**Date:** 2026-11-18

**Decision:** C3 never deletes a board, open or closed. Its whole action log
(every comment, answer and approval) is kept, and so are the last five page
revisions. A later step keeps every revision as a diff history, the way a git
history does, instead of dropping older pages. Closing a board makes it read-only;
it does not remove it.

## D042: Live boards belong to the session that made them

**Date:** 2026-11-15

**Decision:** A board is one agent session's live HTML page that the owner can
comment on and approve part by part from any browser. Each board is its own
route (board, number, no topic) on a separate in-tree `board` channel served by
the web listener, claimed only with the attach expr `+board:<name>`. Only the
session that made it (same CLI, stable session id and cwd) can hold it; steal
never evicts its owner, and recovery restores it after a resume or a broker
restart. One agent answering every board was rejected: each board is bound to
the exact session that produced it.

**Amended 2026-12-25:** The owner may give a board to another session, by his own
tap on a card in his private chat and in no other way: not by name, folder or
steal, and not by a session id that another program kept when it imported the
session, because every program of the user can write such a file. The card names
both sessions from the broker's records. At the tap the broker looks again: same
owner, open, held by no live session, and no guests in the new session's chats that the
card did not name.

The agent's whole HTML file is resent as the single truth for every change. C3
inlines its SDK into the page, which runs in a sandboxed frame inside C3's
shell; the SDK swaps only the parts whose content changed and reloads the frame
for anything else. The shell is the only writer of agent strings to its own
document (as text), the only one that reloads the frame, and loads the frame
with an HMAC capability bound to the board and the viewer; COOP cuts any opener
and the shell's CSP pins the frame to that board's page.

An authenticated HTTPS front (`channels.web.front`) may stand in for C3's own
login on board routes only: a request is the operator only when its TCP peer is
the front's address and the front's identity header names the configured
operator. Front requests reach only `/board` routes, and a capability minted on
one path never opens the page on the other.

Wire additions accepted during the build: an SSE `notice` event for strip-only
texts (never forwarded to the frame) and `holder` in `status`. Claude's attach
tool description does not mention boards, so running Claude sessions keep their
in-place upgrade; the plugin skill teaches `+board:<name>`. Board text is plain:
the threads show it as typed. The line budget was about 2,130 non-test lines of
code; the slice added about 3,100 (155 deleted), mostly because boards are a
second full channel in the web package. Board act dedup lives in memory and does
not survive a broker restart.

## D041: Health only reports; outbound evidence has two kinds

**Date:** 2026-10-01

**Decision:** Health is observation-only; no health state gates work. Outbound
failure evidence is setup (the dialer's typed error proves no HTTP request bytes
were sent) or send. A fresh-connection probe clears setup evidence; only a real
outbound success clears send evidence; inbound health never clears outbound; a
timer clears nothing.

A health gate on voice work could latch: work that needed the network waited for
UP, while UP waited for an outbound success that only that work would produce.
Without the gate, retries keep running on their own backoff, and an UP edge only
pulls them forward. While DOWN, the heartbeat probes every 60 seconds over a
connection that is never reused; the first probe starts within about 70 seconds
of the DOWN edge, so a setup-only DOWN on a working network clears within about
80 seconds. A warm poll proves nothing about fresh connections or sends,
so it no longer resets outbound.

A voice note held this way is visible instead of silent: `health.json` carries
the oldest waiting note for the status line. On Telegram, a note still waiting
2 minutes after arrival shows the slow-retry sentence on the second line of its
open "Transcribing…" message (D064), or gets one short reply on its next retry
when no live message is open, saying the
transcription is taking longer and C3 is retrying. That reply is a deliberate
exception to D038's silent-chat rule: it is sent at most once per note, never
retried, and only after a real failure parked the note.

## D040: Controlled restart drains and cancels interactive requests

**Date:** 2026-09-11

**Decision:** C3-controlled restarts close prompt and push admission, wait up to
60 seconds for live prompts and admitted operations, then cancel remaining C3
requests. A shared five-second notification budget precedes ordinary teardown;
the controlled watchdog is armed at first intent, independently of startup and
event dispatch, for 90 seconds. SIGTERM/SIGINT preempt any controlled drain,
abandon it without cancelling pending prompts, and select ordinary teardown
with its 15-second watchdog. Ready signals take priority over restart intent. IPC and channels
remain available during the grace period. OS termination retains the 15-second
master shutdown path, and SIGHUP remains reload-only.

This supersedes the abandoned persist-and-resume approach. There are no request
checkpoints, incarnation identities, probes, acceptance receipts, negotiated
interactive capabilities or successor recovery. Obsolete `.request.json` files
remain ignored and untouched. The only wire addition is the administrative
`broker_restart` / `broker_restart_reply` exchange. An unsupported old daemon
fails visibly and is not signalled as a fallback.

Sixty seconds gives a person time to read and tap. The 90-second watchdog covers
60 seconds of grace, five for notices, five for IPC shutdown, eight for voice and
eight for workers, leaving four seconds for remaining teardown. Channel calls
can still wedge, so the watchdog is necessary. The client handshake/request has
a two-second total deadline and old-process exit waits until 91 seconds from
initiation. The two clocks start at different moments — the client's at its own
request, the broker's at the intent it records afterwards — so the client normally
outlives the watchdog but is not guaranteed to; failure prevents successor
startup and propagates through `setup finish` without reporting completion.

Cancellation removes local authority before notification. Notices use the stored
original route, clear buttons, preserve prompt context and render plain text.
Failed edits get one reply attempt; deadline failures get no persistence or retry.
C3 closes only its permission relay, not the host's underlying request. An already
issued result is not described as cancelled, and socket success is not evidence
of host acceptance. Post-cap permission feedback uses only the bounded in-memory
set of relays actually cancelled, so a previously issued verdict is never called
cancelled. Refusal says a host request “may still be waiting”, since its current
state is not established. Ordinary stale-button and native-ID-reuse gaps remain.

Inbound durability, attachment recovery and adapter self-exec are separate
contracts. See the [roadmap](ROADMAP.md) for wider work and
[Updating C3](docs/USAGE.md#updating-c3) for the operational contract.

## D039: Inbound delivery lifecycle (redesign 2026-09-08/09) — supersedes the delivery parts of D031 and D033

**Date:** 2026-09-09

**Decision:** One broker-owned attempt per durable row, with exact identities and
content revisions. Adapters execute the selected channel/inbox/fetch transport
and report evidence; the broker owns deadlines, fallback, rearm and retirement.
The model declares three live milestones: transcript intake, host acceptance
(not proven display), and none (pull-only). Fetch declares receipt or consume
separately. Current negotiated live modes require transcript evidence; accept
hosts retain the legacy projection. Capability negotiation is bilateral and
requires adapter confirmation of the broker's accepted subset before cutover.
Protocol-v1 hellos without delivery retain their legacy behavior, including ack
and fetch semantics; fetch_confirm remains a negotiated receipt-group alias.

Notices derive from queued rows and per-route display state: Held excludes open
attempts, and semantic route changes wait 60 seconds. Host record shapes are
versioned captured fixtures with strict framing, never inferred receipt types.
The first receipt logs its record type; three consecutive live expiries with
transcript growth but no recognized matching records log a one-time drift hint,
also visible in broker status. This diagnostic never changes delivery authority.
Seamless compatible Claude updates use self-exec with MCP resume after a broker
bounce; older adapters receive a one-time reconnect notice. Controlled broker draining is specified in D040. Broker in-flight
ask/permission handoff remains a separate follow-up, not a lossless-update claim.

The implementation phases are [D034](#d034-negotiated-channel-delivery-phase-2),
[D035](#d035-inbox-as-a-broker-owned-transport-phase-3),
[D036](#d036-fetch-as-an-attempt-transport-phase-4),
[D037](#d037-seamless-adapter-upgrade-by-self-exec-with-mcp-resume) and
[D038](#d038-notices-derive-from-delivery-state-phase-5). The authoritative contract
is [Inbound delivery](docs/ADAPTERS.md#inbound-delivery); the
[release acceptance checklist](docs/TESTING-LIVE-MATRIX.md#acceptance-for-a-release)
is documented for the maintainer and was not executed by this coding lane.

**Why:** One delivery owner prevents competing ledgers and weak acknowledgements
from losing rows. Failure retains surviving revisions; expiry/restart can
duplicate delivery. The later 90-day queue-age ruling and D020's complete-record
reader, endpoint/peer validation, drain safety and permission settlement remain.

## D036: Fetch as an attempt transport (phase 4)

**Date:** 2026-09-09

**Decision:** This supersedes the fetch parts of D033–D035 and D035's
one-sided negotiation wording. `hello_ack` offers modes; the adapter immediately
confirms its supported accepted subset with `delivery_report{accepted:[...]}`.
Until confirmation the connection remains legacy. Unaccepted modes cause a
protocol error and legacy behavior. Eligibility reports cannot expand the set.

`fetch_receipt` is accepted for `fetch:"receipt"` declarations, including ready
pull-only Claude sessions with readable transcripts. Fetch reservations use the
existing attempt table: one group token and one attempt per selected route, with
exact durable ids and content revisions, a 60-second deadline, and independent
confirmed-holder/claim-generation checks. Fetch does not take live admission.
Peek remains read-only; identity backfill runs only inside authorized mutation.
Consume declarations retain removal on return, not proof of display, and refuse
leases. Without accepted fetch receipt mode the baseline wire and semantics stay
unchanged.

A fixed broker-authored trailer binds the group token and complete member set to
the successful matching host tool result. Message formatting is unrestricted;
truncation, wrong correlation, missing members, errors and trailing text never
confirm. `attempt_result` confirms the group; `fetch_confirm` remains its
original-connection alias during the protocol-v1 migration window. Every route
retires only surviving unchanged revisions. Fetch releases on reconnect; deadline
expiry permits duplicates and never recreates removed rows. Nonempty group success
rearms once and preserves live proof and age.

Live, inbox, fetch and permission readback share the visitor transcript reader.
Receipt scans preserve bounded oversized-record discard across polls and reset
on truncation. Drain snapshots exclude attempting rows before new reservations;
partial drain, eviction and enrichment reconcile only affected memberships.
Oversize originals retire only after their replacement notice is confirmed.
The store returns separate age and count eviction totals; notice wording remains
phase 5. Held/backlog exclude attempting rows and attach states the fetchable count.

**Why:** Fetch is another way to deliver a durable row. Reusing worker-owned
attempt authority prevents a tool return, copied token, stale voice revision or
partial group result from silently consuming messages. The live-matrix collector
now checks the trailer contract; fresh host fetch fixtures still require a
maintainer-run collection, not inferred transcript evidence.

**Verification scope after upgrade integration:** Test broker constructors inject
installed-adapter discovery and isolate PATH. Private fixture sockets and
synthetic transcripts exercise in-process delivery and reconnect behavior; they
do not establish installed-binary or live-host acceptance. The versioned corpus
checks receipt predicates directly; bounded visitor polling has separate tests.

## D035: Inbox as a broker-owned transport (phase 3)

**Date:** 2026-09-09

**Decision:** This supersedes the delivery parts of D031 for negotiated
connections. D031's owning-session endpoint validation, peer credentials,
framing and transcript provenance remain unchanged. Legacy connections retain
their adapter-owned fallback and retry behavior.

Claude offers delivery when channel or inbox is eligible. Inbox requires a
readable transcript and the validated owning-session socket, including peer
PID/UID verification without disclosing credentials. The broker accepts
`["channel","inbox"]`. It schedules channel then inbox over one selected batch;
fallback keeps the unproven admission slot and reserves a new token and a fresh
15-second deadline. Each transport is tried once per batch. New arrivals and
changed revisions wait for a later batch. Late evidence never retires another
attempt's members or rearms a route. Exhaustion retains confirmation history
and uses the existing rearm events.

The adapter executes exactly the requested transport through a bounded writer
and shared observation loop, with no goroutine per attempt. Inbox writes keep
the 2-second bound and validate the connected peer before authentication.
Receipts carry `c3_attempt="inbox:N"` and the new token. VERIFIED real transcripts
show prefixed peer user turns on 2.1.263 and bare `enqueue.content` /
`queued_command.prompt` blocks on 2.1.266 (versioned peer fixtures); user turns
retain the exact host prefix and peer provenance, while attachments require
nested `isMeta:true` and `origin.kind:peer/from:c3`. Enqueue has no origin fields;
its host intake envelope and exact C3 source/token/attempt bind the receipt.
Prefixed intake variants were inferred and are rejected; all shapes retain
strict tag framing. Capability reports
include socket availability changes. Per-route display names channel or inbox;
fetch cannot change that history.

**Maintainer ruling:** The phase-2 binary was never released or run by user
sessions, so it carries no compatibility obligation. Acceptance requires an
intersection with an offered mode and ignores unknown modes. If initial facts
are ineligible, newly eligible facts trigger a fresh hello on a new connection,
at most once per fact change and once per 10 seconds, after any legacy push's
ack or expiry. This preserves frozen modes without stranding fresh sessions
whose transcript did not exist at startup.

**Host readiness (item G):** Both live transports remain ineligible until
`notifications/initialized` has arrived and the notify transport exists. The
startup hello cannot offer delivery; the bounded re-hello offers after readiness.
A missing notify transport or failed write reports a failed attempt immediately,
independently of receipt polling, so startup backlog cannot silently spend an
attempt deadline before the host is listening.

**Why:** The broker owns durable row delivery, including fallback identity,
admission and deadlines. Keeping transport execution and receipt parsing in the
adapter preserves host-specific validation without creating a second scheduler.

## D034: Negotiated channel delivery (phase 2)

**Date:** 2026-09-09

**Decision:** Protocol v1 gains an optional bilateral delivery negotiation. A
valid hello offers channel eligibility and transcript receipts; `hello_ack`
accepts only channel, frozen per connection. Degraded brokers and ineligible
Claude hosts stay legacy. Legacy wire semantics, recovery ledgers and adapter
fallback policy remain unchanged.

For accepted connections the broker owns reservation, deadlines, cycles,
admission, retirement and per-route display. `deliver`, `attempt_result` and
`delivery_report` are Provisional-negotiated. The attempt table supplies exact
row identities and content revisions; confirmed-holder, connection and claim
generation checks bound receipt authority. The 15-second monotonic deadline
includes write admission. A cycle tries channel once, then waits for a specified
rearm event; ordinary inbound before 60 seconds cannot retry or reset exhaustion.
Unproven sessions admit one live attempt, handing the slot to the longest-waiting
eligible route. Active attempts keep their worker alive; bounded writes run
outside receipt processing, with no goroutine per attempt.

Only surviving revisions return to queued. Enrichment, eviction, drain and
set-aside reconcile individual members; empty attempts close without proof.
Drain snapshots precede reservation and imports persist nudge-only provenance.
Storage failures retain confirmation evidence for three removal attempts before
release. Socket reconnects of the same living process adopt unexpired attempts
under the uninterrupted claim; death or changed negotiation releases them.

Fetch keeps its baseline consume/peek semantics. No fetch receipt mode or lease
is accepted yet. Open live-attempt rows are invisible to fetch, backlog and Held.
The broker renders waiting, confirmed channel, or pull-only per route, preserving
confirmation history on exhaustion. Scheduling precedes Held evaluation, and
notices recount at send time. The general flap timer remains deferred.

The Claude adapter executes channel notification and observes the existing
strict transcript receipt predicate, including the three known host intake
shapes. It reports evidence or definitive transport failure and eligibility
changes. Its retry, fallback and route-policy machine is bypassed on accepted
connections; observation bookkeeping survives same-process socket reconnects.

**Why:** Delivery must have one owner. A transport write cannot establish host
receipt, and a copied token cannot establish ownership. Atomic negotiated
cutover preserves older sessions while moving these decisions together.
Duplicates after expiry, restart or a failed retirement are possible; durable
rows are never silently discarded by failed attempts.

## D033: Inbound delivery contract pins

**Delivery lifecycle superseded by D039; this entry remains the historical ruling.**

Phase 1 lands a shadow attempt table; no behaviour change.

**Date:** 2026-09-08

**Decision:** Pin three receipt milestones, declared by the adapter at hello,
never inferred: `transcript` means the host transcript records the attempt token;
`accept` means the host positively accepted the submission, not proven displayed;
`none` means pull-only. Nothing weaker than the session's declared milestone
retires a durable row.

Rows survive until confirmed or the documented limits (1,000 messages / 90 days).

**2026-09-09 operator ruling:** Queue age limit raised to 90 days so held messages survive a long absence; age is a safety valve, not a feature.

A queue-disabled broker never advances Telegram offsets: inbound stays at
Telegram for replay after restart with a working queue. Holding the earliest
unpersisted update holds the global frontier across topics. Live delivery remains
best-effort; anything delivered live in the meantime will arrive again. The hold
is bounded by the provider: Telegram retains an update for about 24 hours, and
about 100 waiting updates block newer ones until restart.
Duplicates after expiry, restart, or degraded mode are allowed and documented;
silent loss is not.

Capability negotiation will use an explicit optional hello field. A hello without
it runs the existing protocol-v1 path unchanged. Later phases implement negotiation
and receipt enforcement; this phase implements only the queue-disabled offset hold.

**Why:** A live handoff is not durable storage. Explicit receipt milestones keep
retirement tied to the evidence each host can provide, while compatibility stays
opt-in.

## D032: Codex queues busy-session input and keeps the user's TUI

**Date:** 2026-09-08

**Decision:** Use `thread/queue/add` by default, including while Codex is busy.
Never automatically steer or interrupt. App-servers without the queue method
are pull-only with an explicit recovery notice; do not resubmit via `turn/start`.
Keep bridging the user's own TUI. C3-owned session runtime work is separate.

**Why:** Queued delivery preserves deliberate scheduling without an uncertain
response licensing a second submission. A clear compatibility floor is easier
to verify than several automatic transport contracts. This increment acknowledges
queue acceptance, not transcript receipt, and makes no exactly-once guarantee.
Broker record identities and confirmed per-route fetch boundaries coordinate
manual recovery with live submission; later exact-token acknowledgements do not
consume earlier failed messages.

## D031: Cross-session messaging is a receipt-gated fallback only

**Delivery lifecycle superseded by D039; this entry remains the historical ruling.**

**Date:** 2026-09-08

**Decision:** Prefer the native channel route, then transcript-confirmed delivery
through the owning session's inherited messaging inbox, then durable queue-only
delivery. Never use the inbox while the channel is capable. Every inbox push
carries the same channel block and broker delivery token, plus its own
`c3_attempt="<route>:<n>"` marker (`channel` or `cross-session`, with an increasing
adapter-lifetime counter). Both a clean socket exchange and a receipt for that
exact attempt are required before acknowledgement; receipts cannot cross routes. Failed
confirmation retains the row, disables further fallback pushes until explicit
attach/reconnect, and reports a coalesced held notice. Re-probe starts with channel
eligibility. Credentials are captured once from this adapter's environment; the
endpoint must resolve to `<runtime>/cc-socks/<hostpid>.sock` inside the user's
0700 runtime directory. Existing argv/parent readers select the nearest Claude
ancestor, or only the immediate parent if no Claude ancestor is identified;
unreadable or uncertain ancestry fails closed. Before any auth bytes, `fstat`
validates the connected socket's type/owner and kernel peer credentials must
match that PID and our UID (`SO_PEERCRED` on Linux; `LOCAL_PEERPID` plus
`LOCAL_PEERCRED` on macOS). Path substitution cannot redirect the authenticated
connection; platforms without a peer PID facility have no fallback. A known
stable SessionStart/registered session UUID is included as `session_id` so the
host can reject a mismatch. Each complete outbound JSON frame is capped at the
existing 4 MiB inbound IPC limit before auth; oversize leaves the row queued.

The peer record shape is **VERIFIED on Claude Code 2.1.263**, captured in
`cmd/c3-claude-adapter/testdata/claude-2.1.263-peer.jsonl`. Cross-session user receipts
require `type:user`, `message.role:user`, `isMeta:true`, `origin.kind:peer`, and
`origin.from:c3`. The verified record also carries `verifiedPeerPid` and
`verifiedPeerProcStart` inside `origin`, plus `promptSource:system` and
`userType:external`; these fields are not receipt requirements.
Content starts with the exact host line `Another Claude session sent a message:\n`,
immediately followed by our complete `<channel source="plugin:c3:c3" …>` block.
Both delivery and attempt markers must match. The host appends two newlines and
a fixed paragraph beginning `This came from another Claude session —` after
`</channel>`; trailing host text is allowed. Bare blocks and guessed prefixes
are rejected, as are quoted text, comments, attributes, and later content blocks.
`C3_DEBUG=1` enables a debug preview of rejected candidates' first 120 characters
with words/values/tokens/attempts masked, exposing only framing.

Mid-turn channel intake is **VERIFIED on Claude Code 2.1.266** from a real
transcript: `queue-operation` / `enqueue` stores the block in string `content`
immediately, and `attachment` / `queued_command` later stores it in string
`attachment.prompt` with `attachment.origin.kind:channel`. Both are receipts
through the existing strict opening-tag parser, exact delivery/attempt markers,
and closing `</channel>`; queue `remove` records never confirm. This recognizes
host acceptance during long tool calls before the unchanged 15-second window
expires, preventing unnecessary fallback and a leftover fetchable row. Peer
variants of these new types are inferred, not verified, and fail closed unless
the designated field starts with `Another Claude session sent a message:\n`
followed immediately by the C3 channel block with `source="plugin:c3:c3"`.
The verified user peer provenance rule, fetch receipts, fallback order, and
route state machine are unchanged.

**Why:** A flagless host can accept peer user turns even when it drops channel
notifications. This recovers an inbound route without confusing transport success
with delivery or silently replacing the richer native channel. The active route
and its reason must remain visible in attach, MCP instructions, status and Telegram.
Peer input cannot grant permission approval: Telegram Allow/Deny relay and native
`AskUserQuestion` answering are unavailable, and slash commands arrive as text.
C3's own `ask` and `reply` tools remain usable. The socket protocol and peer
transcript shape were live-verified. A delivered peer turn initially went
unrecognised because the receipt prefix was wrong;
format drift still fails toward held messages and possible duplicates rather
than loss.

## D030: Drive feedback is centralized and deliberate cancellation preserves long audio

**Date:** 2026-08-30

**Decision:** Every driver-invisible state cue is defined in one local notice
table and dispatched through one sound, vibration, and fixed-speech sink. A
local Haptics preference gates only vibration. Unlocked recording cancellation
requires a down-dominant 96 px drag followed by release inside the visible
cancel zone; locked recording can be cancelled only by holding its separate
target for 700 ms. A committed cancel keeps audio of at least five seconds in a
single IndexedDB draft slot. The same slot is used when page hiding interrupts
an unreleased push-to-talk capture, and the next load offers resend or discard
without auto-sending. One unsent-work predicate drives the browser leave prompt
and logout confirmation.

**Why:** Push-to-talk otherwise has no audible progress in Drive, and a small
sideways or downward wobble could discard the only copy of a recording during
movement. A learned set of short multimodal cues keeps state legible without a
glance; release-to-commit and a dedicated locked-cancel target make destructive
intent explicit. IndexedDB is the native browser store suitable for a binary
blob that may exceed local-storage limits, while a single replaceable slot
keeps recovery bounded. The page-hide save remains best effort because mobile
browsers may terminate recorder or database work before completion.

## D029: Multi-channel attach — route set + output route

**Date:** 2026-08-30

**Decision:** A session holds a set of channel routes and exactly one output
route. A bare explicit attach keeps switch semantics; `+X` or `add=true` adds X
to the held set and makes it output. The `output` tool moves the output role
without changing the held set. Message tools may name a held route with the
symbolic `channel` selector; the broker resolves it against that session's held
set, refuses unheld names, and continues to reject raw destination ids. When a
session holds more than one route, inbound is tagged with its channel and, for
Telegram, its held topic name.

**Why:** The operator needs to drive a session from a phone without releasing
the live Telegram topic that still supplies context and input. Separating
membership from the outbound default makes that state explicit, while a
broker-enforced held-route selector fails closed under ambiguous or injected
destinations and still permits deliberate one-message cross-route replies.

## D028: Agent HTML opens in a sandboxed in-page viewer

**Date:** 2026-08-30

**Decision:** The web channel accepts one path-based `.html` or `.htm` file per
outbound part, copies at most 5 MiB into a private newest-200 store, and
publishes a document attachment on the ordinary persisted message event. The
authenticated page renders a DOM-built card and opens its random-token
`/files/` response in a full-screen iframe with exactly `allow-scripts`. The
response independently applies the same CSP sandbox plus a default-deny content
policy, and the viewer treats a pruned file as expired.

**Why:** A self-contained document is a useful high-bandwidth agent reply, but
its author is an untrusted, potentially prompt-injected model. A download was
rejected because it loses the contained in-page reading flow and does not
preserve response policy after the file leaves C3. `srcdoc` was rejected because
it would move untrusted bytes into the trusted parent page and complicate
authentication, replay, and range serving. `allow-same-origin` was rejected
because it would remove the opaque-origin boundary that keeps document script
away from the session cookie, parent DOM, same-origin endpoints, and persistent
origin storage. A cookie-gated response with both iframe and response sandboxing
keeps in-page viewing fail closed. Opening in a new tab was rejected because a
top-level document is outside the parent page's CSP box, while its response
sandbox does not stop it from navigating itself to an attacker page.

## D027: Web presence follows broker route ownership

**Date:** 2026-08-30

**Decision:** The broker publishes every route claim, transfer, and release to
an optional channel presence interface after updating its route table, and
replays current holders when a channel registers. Notification runs outside the
claim path and contains channel panics. Web keeps its operator-route holder only
in memory, sends it as a live-only SSE event on changes and stream open, and
makes the CLI plus shortened working directory the primary Drive and Chat
connection label. Full holder details remain available in a tap-open sheet.

**Why:** The broker is the authority for which CLI session can receive and act
on a route. Showing generic transport connectivity can look healthy while the
page is unclaimed or driven by a different session; presenting broker ownership
directly makes the agent-driving boundary visible without creating a second
source of truth.

## D026: Drive is the web landing screen; its circle only talks

**Date:** 2026-08-30

**Decision:** The signed-in web page lands on a full-screen Drive lamp, with the
complete Chat surface behind an explicit corner target, remembered panel choice,
edge-only swipe, or arrow key. The Drive circle has one operation: talk; it has
no idle tap or multi-tap command. Sliding a held push-to-talk upward locks it,
after which one tap finishes that same recording. Live remains a deliberate
long-press target.
Mute cuts local playback and its queue immediately and disables server-side
synthesis for the session; speaking-state circle press is Stop through barge-in,
not resumable pause. Drive is only a presentation and gesture layer over the
existing recorder, VAD, upload, playback, MediaSession, wake-lock, and earcon
state.

**Why:** A driver must be able to identify and operate the current audio turn
with one glance and one large, unambiguous target. Keeping rich conversation
controls intact but behind a deliberate transition avoids accidental Chat
interaction, while reusing the audio state machine prevents Drive and Chat from
disagreeing about recording, synthesis, interruption, or Live state. Turning
synthesis off at Mute avoids both surprise playback and needless provider work.

## D025: Headless Cursor runs cannot claim routes by default

**Date:** 2026-08-30

**Decision:** Background Cursor review and tool runs must not be able to claim
an operator's topic. The Cursor adapter refuses explicit attach and session
recovery auto-attach when a `cursor-agent` or `cursor` ancestor has a headless
output flag, unless `C3_ALLOW_HEADLESS_ATTACH=1` explicitly opts the run in.

**Why:** Cursor loads every configured MCP server for non-interactive runs, so a
background agent can discover and call `attach` even though it cannot render
channel pushes. The guard belongs in the adapter because the broker sees only a
Cursor connection and cannot distinguish the interactive TUI from a headless
process.


## D024: Hands-free uses local energy VAD; the web app caches nothing

**Date:** 2026-08-30

**Decision:** The foreground hands-free web mode uses the browser's Web Audio
analyser for adaptive, speech-band energy VAD instead of a WASM voice model.
Spoken replies use the media element's direct output; they are not captured
through the analyser's AudioContext, so playback-floor calibration observes
only loudspeaker sound returned through the microphone and is best-effort.
The installable web app's service worker performs install and activation only;
it has no fetch handler and caches no responses.

**Why:** The page CSP forbids external and WASM code, while the v1 environment
is explicitly a screen-on phone in a cradle or on loudspeaker, where a tuned
energy detector and echo-aware barge-in are sufficient. Authentication pages,
session-bound responses, synthesized audio, and the live SSE stream must always
reach the broker; service-worker interception would add stale-auth and broken-
stream failure modes without supplying background audio on iOS. Some WebKit/iOS
versions silence a media element after `createMediaElementSource`, so direct
playback is more important than tighter analyzer/playback coupling.

## D023: Web voice transcodes at the edge; synthesized audio stays transient

**Date:** 2026-08-30

**Decision:** Browser voice notes are converted on receipt from the recorder's
WebM/Opus or MP4/AAC shape into 48 kHz mono OGG/Opus. The STT shim resolves the
web channel's retained local file and the Python handler copies it into its
existing OGG inbox, so providers keep one audio contract. Spoken-reply MP3 is
held only in a bounded 15-minute memory cache; audio SSE events are live-only
and are never added to replay or session persistence.

**Why:** Browser recorder formats vary by platform while every shipped STT
provider already assumes OGG, and duplicating format handling throughout that
chain would multiply failure modes. Synthesized speech is a paid, ephemeral
rendering of text already stored in history; persisting or replaying it would
add stale URLs, disk retention, and unexpected playback after reconnect.

## D022: On-the-go mode uses attach plus shared protocol text

**Date:** 2026-08-30

**Decision:** On-the-go mode has no activation tool or new IPC operation. Only
the unambiguous imperatives “start on-the-go mode” and “switch to the web chat,”
plus the slash command, call the existing attach tool for the web route and
switch the agent's output mode. The generic English fragment “on-the-go” is not
a trigger. The end phrases later re-attach the topic the agent held before.
Spoken-reply guidance is rendered only from the channel's `SpokenReplies`
manifest flag, and the same shared protocol text is delivered to Claude, Codex,
and Codex's managed `AGENTS.md` block.

**Why:** `attach web` already claims the route and delivers the login link, so a
second activation mechanism would duplicate state transitions. Treating the
trigger phrase as the explicit output-mode request preserves the no-inference
mode contract, while manifest-driven guidance cannot drift from whether a
channel can actually read replies aloud.

## D021: Web channel phase 1 and TTS phase 3a contracts

**Date:** 2026-08-30

**Decision:** Freeze the first web-chat phase around these rulings:

1. Web is a real `Channel`; its route is `(web, operator user id, no topic)`.
2. A session still owns one route at a time; switching channels releases the old claim.
3. `Emit=true` means worker-queue acceptance, not durability; web retries only `false` responses. *(Updated: web and boards now discover `channel.DurableEmitter.SubmitDurable` and wait for durable queue storage before returning `202`, returning `500` on storage error and `503` with `Retry-After: 2` on busy/timeout while deduplicating retries of already-enqueued jobs.)*
4. Persisted and persist-failed callbacks are per channel, never broker-global.
5. Web config is typed (`enabled`, `listen`, `public_url`) and operator identity stays in Telegram config.
6. Channels register Telegram-first in a log-and-continue loop; web depends on live Telegram for login-link delivery.
7. Attach parses selectors before request-aware resolution; Telegram remains primary for topic-oriented surfaces.
8. Authentication is a short-lived, single-use magic link delivered through the allowlisted operator's bot DM; private reach is the default.
9. Phase 1 is drive-only: keyboard-less routes show a laptop-permission notice and create no remote verdict path.
10. Browser transport is SSE out and POST in, with no external page resources or HTML injection.
11. Web advertises bounded rich text and native GFM tables, rendered client-side with safe DOM construction; it still advertises no keyboards, media, reactions, or polls.

**Why:** These rulings close the cross-channel loss, ambiguity, startup, and
trust-boundary holes before the HTTP transport lands. The accepted windows are
explicit: worker-queue acceptance can be lost in a crash before append, browser
sessions and reply replay are in memory for phase 1, and tool permissions/`ask`
remain laptop-only.

**Phase-2 reach ruling:** C3 terminates HTTPS on its tailnet listener with a
broker-managed private CA, installed once on each operator phone. The CA is
stable and fail-closed; leaf certificates are short-lived and reissued when
their derived SAN set changes. WireGuard/Tailscale remains the private reach
layer and no listener is public by default.

Tailscale Serve, `tailscale cert`, and tsnet were preferred when the tailnet
control server issues certificates, but cannot establish HTTPS on tailnets
without that issuance. A self-signed leaf plus a browser interstitial does not
produce the trusted secure context required by media capture, Wake Lock, and
service workers. Public tunnels violate the private-first boundary (a tunnel
that is off by default and opened by the owner's tap is planned since:
`ROADMAP.md`), while ACME
DNS-01 introduces DNS credentials and renewal machinery. A stable local CA won
because it keeps reach private, needs one explicit trust installation per
phone, and lets the broker reissue address-correct leaves without changing the
trusted root.

**TTS phase 3a:** Live provider probes on 2026-08-30 made Sarvam Bulbul v3 and
ElevenLabs Flash v2.5 the first two defaults: both round-tripped mixed Tamil and
English through the STT chain word-for-word. Three Gemini preview probes instead
returned 1.2–2.1-second clips containing only “Hello”, while a plain-English
probe repeated its first sentence three times and omitted the second; OpenRouter
also accepted only 24 kHz mono PCM, requiring local MP3 transcoding. Gemini stays
as the last fallback, and `C3_TTS_CHAIN` remains the explicit order override.

**Phase 2 addendum:** Persist browser sessions by the SHA-256 hash of the cookie,
never the credential itself, and persist the sequenced 200-event replay ring so
cookies, history, and reply ids survive broker restarts. Web now advertises rich
text and rich tables because its self-contained page renders the supported
Markdown client-side with safe DOM construction, a scrollable table wrapper,
and a link-scheme allowlist. The Telegram
`mdToTelegramHTML` converter was not reused: it is package-private, emits
Telegram-specific markup, and deliberately does not validate browser URL
schemes.

## D020: Observe Claude transcripts to settle locally-resolved permission prompts

**Date:** 2026-08-30

**Decision:** While a Claude permission relay is pending, observe complete
`tool_result` records appended to the session or subagent transcript and send
the additive `permission_settled` op. The broker accepts it only from the
requesting session (including the same logical session after reconnect), clears
the keyboard, and records “Allowed in the CLI” or “Settled in the CLI”. A settle
never produces a permission verdict. This adds no protocol-version bump.

**Why:** Claude emits no channel notification when the terminal resolves a
prompt, while every allow, deny, cancel, and allowed-tool failure eventually
lands in the transcript. Hooks were rejected: pre-tool hooks run before the
decision, post-tool hooks cover only allowed tools after completion, and no
hook uniformly covers local denial or cancellation. Transcript observation is
idle while no prompt is pending and fails back to the existing reaper when the
path or process-local pending set is unavailable.

**Residuals (accepted):** Candidate matching inherits the host's five-letter
id space, so an unrelated `tool_result` written during a pending window can
derive to a live prompt's id (roughly 1 in 1,000,000 per result per prompt,
across eleven candidates). That can wrongly clear a keyboard and make a later
tap be refused; it is the same class as the host's own residual. The subagent
transcript layout is undocumented, so layout drift degrades to the reaper and
is surfaced by the adapter's expiry log. Finally, between a local allow and the
tool finishing, a Telegram tap can still render as effective even though the
host drops it; only an upstream `permission_resolved` notification can close
that window.

**2026-09-08 inbound extension:** Reuse the complete-record reader and session
transcript resolver to confirm Claude channel injection before acknowledging
live inbound. Match a per-push `c3_delivery_id` in a user message's channel tag,
not merely a `queue-operation` enqueue record. A 15-second unconfirmed push
keeps its durable copy and changes the route to queue-only until attach or
reconnect. Additive render-state hello fields and updates keep protocol v1.
Messages are held durably until delivered or fetched, within the queue's documented limits (1,000 messages / 90 days).
Transcript format drift may cause duplicate recovery; it must never authorize
consumption on a successful stdout write alone.

## D019: dcode adapter — live push via the external-event socket; slash commands as user skills

**Date:** 2026-08-16

**Decision:** Ship `c3-dcode-adapter` with live inbound over dcode's
external-event Unix socket (`{"kind":"prompt"}` events; the `{"ok":true}` ack
is the landing confirmation, and the broker ack follows only after it), plus
`c3-broker install-dcode` merging `~/.deepagents/.mcp.json`. dcode's plugin
system has no `commands` component, but its user skills ARE slash commands
(`/skill:<name> [args]` with autocomplete), so `install-dcode` also installs
`c3-attach`, `c3-fetch`, and `c3-topics` skills into
`~/.deepagents/agent/skills/` — the three highest-value verbs for a host whose
MCP tools are otherwise agent-invoked only. `recover_session` is skipped:
dcode exposes no stable session id to MCP children; fail closed rather than
guess.

**Why:** dcode (deepagents-code) is a TUI-first agent harness whose only
out-of-band ingress is the experimental event socket, gated behind
`DEEPAGENTS_CODE_EXTERNAL_EVENT_SOCKET=1`. Prompt-kind events enter the
conversation as literal user text (never parsed as a slash command), which
matches C3's injection-safety requirement. Without the flag the adapter is
honest about being pull-only (`cannot_render_channels: true`), like Cursor and
Antigravity.

## D018: Cursor Agent CLI is poll-only (stock TUI over ACP inject)

**Date:** 2026-07-31

**Decision:** Ship `c3-cursor-adapter` as a poll-only MCP adapter (agy-shaped:
`CannotRenderChannels: true`, `fetch_queue` for inbound) plus
`c3-broker install-cursor` merging `~/.cursor/mcp.json`. Do **not** drive Cursor
via ACP for C3 inbound, and do **not** reuse `c3-claude-adapter` under Cursor.

**Why:** Cursor's interactive `agent` TUI has no idle-wake / inject API and no
Claude-style channel renderer. ACP `session/prompt` can start turns but replaces
the stock terminal client. The maintainer required zero TUI degradation, so
poll-only + durable queue is the honest contract. Pointing Cursor at
`c3-claude-adapter` is unsafe: render detection defaults capable and can
black-hole Telegram inbound.

## D017: Final release discipline — independent review, then a direct v0.1.0 release

**Date:** 2026-07-29

**Decision:** Code authors and reviewers must be from different model families;
a finding remains open until a review explicitly passes it. After the remaining
release blockers and final audits, v0.1.0 is released directly rather than via a
second release candidate.

**Why:** Independent review found real release blockers that the implementing
lane had missed. A further candidate is not a substitute for closing those
findings and running the final release checks on the exact tree.

## D016: Ask the bot server; do not hardcode a voice-download limit

**Date:** 2026-07-29

**Decision:** C3 asks the configured Bot API server whether it will serve an
attachment and reports that answer. It does not impose a baked-in size ceiling;
server refusals are shown transparently and notices do not suggest re-recording.

**Why:** A deployment's server is authoritative and may have different limits.
A local threshold can reject a file the configured server would serve, while a
generic transcription failure hides the actual, actionable cause.

## D015: Degraded durability uses posture B — continue loudly

**Date:** 2026-07-27

**Decision:** If the durable queue cannot start, keep the broker running but
make the loss mode explicit through startup, status, hold-notice, and log
surfaces. A fail-fast alternative was considered; the loud-degrade ruling
stands.

**Why:** Refusing to advance an unpersisted source update can wedge all inbound.
Continuing has a real loss cost, so it is acceptable only when every affected
surface makes that cost impossible to mistake for normal durable delivery.

## D014: Frozen describes wire shape, not an implementation requirement

**Date:** 2026-07-27

**Decision:** A frozen operation promises stable fields and meanings; it does
not automatically require every adapter to implement that operation. Incomplete
session identity is accepted for a live connection but must never match another
connection or receive persistence privileges.

**Why:** Optional frozen conveniences remain useful without becoming a false
compatibility burden. Likewise, rejecting an incomplete hello would not make an
identity safe; accepting it while refusing cross-connection matching preserves
ordinary use without guessing ownership.

## D013: Preserve oversize records before making the live queue usable

**Date:** 2026-07-27

**Decision:** When trash retention is available, a record that cannot fit in a
response frame is retained outside the live queue and represented to the
session by an identity-preserving notice. At append time, an over-bound record
is retained first when possible, then truncated with an in-band marker rather
than rejected. Without retention, the marker or notice says no copy was kept.

**Why:** Leaving an impossible head record blocks every later message; silently
truncating misrepresents user content; rejecting it causes the source to replay
the same unwriteable record forever. Retain-first plus an explicit marker keeps
the route moving without concealing the loss boundary.

## D012: A Codex launcher never adopts another app-server

**Date:** 2026-07-26

**Decision:** A launcher starts its own app-server rather than adopting a
reachable existing one. A busy or lost port costs a retry, not a session merge.

**Why:** Launch context is a description, not a unique session identity. Sharing
an app-server based on matching launch attributes can cross-deliver two
independent conversations.

## D011: Codex bridge implemented in Go

**Date:** 2026-05-09

**Decision:** The Codex bridge is implemented in Go. The active path is the
`codex` launcher, `c3-codex-adapter` MCP adapter, and the broker's installation
support for that launcher.

**Why:** It keeps the single-broker architecture while supporting Codex as an
adapter front-end.

## D010: Superseded by D011

**Date:** 2026-05-09

**Decision:** Retired.

**Why:** D011 is the active Codex-bridge decision.

## D009: Go implementation landed

**Date:** 2026-05-09

**Decision:** The full v3 Go rearchitecture is the active C3 codebase. It
honors D006 and D008, reactivates D007, and formalizes the plugin extension
system.

**Structural choices baked in:**

- One Go module and eleven release binaries: `c3-broker`, seven CLI adapters,
  `codex`, `claude-shim`, and `migrate-legacy`.
- Telegram channel implementation in Go; typed IPC structs and operations; and
  a value-typed route key.
- One serial executor per route for inbound, outbound, and presentation work.
- One atomic, user-scoped mappings file with a recovery copy.
- Multi-group attach proposals, cooldown-aware routing, and manual JSON-RPC
  framing for CLI notifications.
- Four declared plugin hook callbacks, two invoked in v0.1.0; STT is the
  shipped built-in plugin.

## D008: Use Official Go MCP SDK

**Date:** 2026-04-15

**Decision:** Use `github.com/modelcontextprotocol/go-sdk` for MCP stub
implementation.

**Why:** It supports stdio transport, tool registration, and the custom
notifications C3 needs while retaining broad compatibility.

## D007: Pluggable transport layer

**Date:** 2026-04-15

**Decision:** Design the daemon with a pluggable transport interface from the
start. Telegram is first; other transports remain future work.

**Why:** A transport boundary avoids rewriting the broker when other chat
surfaces are added.

## D006: Go for daemon and MCP stubs

**Date:** 2026-04-15

**Decision:** Write the C3 system in Go.

**Why:** It keeps the long-running broker efficient, deployable as a single
binary, and suitable for the concurrency model.

## D005: Project name — C3

**Date:** 2026-04-15

**Decision:** The project is C3, pronounced “C-cubed”: Command, Control,
Communications.

**Why:** The name describes the multiplexer’s three responsibilities.

## D004: Use the predecessor bot's message tool as a reference

**Date:** 2026-04-15

**Decision:** Use a predecessor bot's messaging features as a reference spec,
not as source code.

**Why:** Reuse proven concepts while keeping C3's Telegram-centric model and
implementation independent.

## D003: STT built into the daemon

**Date:** 2026-04-15

**Decision:** Speech-to-text runs in the daemon rather than being patched into
each MCP stub.

**Why:** It centralizes transcription and gives every adapter text-first inbound
messages.

## D002: Telegram topics as primary routing

**Date:** 2026-04-15

**Decision:** Use Telegram group topics as the primary routing mechanism: one
topic per CLI instance.

**Why:** Topics give people a visible, lightweight separation between sessions.

## D001: Architecture — daemon plus MCP stubs

**Date:** 2026-04-15

**Decision:** Use one daemon that owns the bot connection and thin per-CLI MCP
stubs that connect to it over a local socket.

**Why:** The daemon centralizes channel polling while the stubs distribute
messages to concurrent CLI sessions.

## D037: Seamless adapter upgrade by self-exec with MCP resume

Claude Code does not automatically restart an exited stdio MCP server and does
not initialize again after an in-place exec. Replacing a binary at an unchanged
plugin command also does not force `/reload-plugins` to reconnect it.

Use broker hello upgrade hints based on embedded build identity. On supported
platforms, drain adapter requests and delivery observations, then exec the
installed adapter with locally restored Go SDK session state. Keep stdin framing
and stdout completion inside the exec gate. Pin the cached tool contract and
require reconnect on incompatible releases. Preserve PID, descriptors, claims,
and the existing readiness/re-hello path. Legacy receipt bookkeeping runs after
releasing the route ownership lock, preventing a nested-read-lock deadlock when
claim transfer starts immediately after ack. Updates end with a broker bounce to
trigger discovery; older adapters get an explicit system notice.

This is provisional: broker shutdown still cancels broker-side calls and loses
in-memory ask/permission state. A full lossless update requires a separately
specified broker drain/handoff protocol; the adapter exec gate alone cannot
provide that guarantee. D040 subsequently adds bounded draining and cancellation
for C3-controlled restarts only; arbitrary shutdown still loses prompt state.

## D038: Notices derive from delivery state (phase 5)

Held runs after scheduling at enqueue, attempt termination, ownership/capability
change, enrichment and drain import. Counts exclude open attempts, fetch groups
and observed receipt evidence, including when retirement needs retries.
Persistence, eviction, oversize, legacy recovery and drain warnings remain independent.

One broker-owned sender per route serializes ordinary notices. Telegram sends
one Held reply per backlog episode, quoting a local source row, never a drained
row. Pending voice work uses the transcript or failure readback with a short held
count instead. Episode state is in memory; restart may produce one extra notice.
Web retains its status-event flow and cooldown. No sent-message IDs are retained.
Automatic route diagnostics are silent in chat. Chat `/status` describes delivery
availability and recovery; local status and the MCP preamble keep their detailed
route wording. Delivery authority, adapter bytes, retention and drain policy are unchanged.
Operator delivery, receipt and retirement logs retain correlation tokens; notices
and status never reveal them.

Phase-5 review corrections: legacy observations hide rows only while their
captured holder still owns the route. Held retry state survives send and snapshot
failures; only successful sends acknowledge it. Operator status reads use a
read-only worker job, with asynchronous Telegram replies to preserve polling;
oldest remains the minimum timestamp. Receipt identity/revision markers live
independently of bounded attempt history for each surviving recorded row. They
survive worker exits, and are removed on retirement, removal or revision change;
restart replay remains covered by the existing contract.
