# Debugging C3

> Companion to [`docs/COMMANDS.md`](docs/COMMANDS.md), the cross-CLI
> source of truth for verb behavior. If you're adding/changing a
> command, read that first.


When something looks wrong (message didn't arrive, attach is rejected, the
broker won't start), this is where to look first. **Read this before adding
print statements or `pkill`-ing the broker.**

## TL;DR — first thing to do

```bash
c3-broker status              # broker pid, socket, mappings, log path
tail -F ~/.local/state/c3/broker.log
```

Then reproduce the bug. The broker emits one log line per inbound delivery
(success or failure). If nothing appears in the log when you send a
Telegram message, the bug is upstream of the broker (polling, network, or
Telegram API).

## Logs

| Source | Path | Notes |
|---|---|---|
| Broker | `$XDG_STATE_HOME/c3/broker.log` (default `~/.local/state/c3/broker.log`) | Also written to stderr. Persistent. Override with `C3_LOG_FILE=...`. |
| Adapters (`c3-claude-adapter`, `c3-codex-adapter`, `c3-agy-adapter`, `c3-cursor-adapter`, `c3-desktop-adapter`, `c3-grok-adapter`) | `$XDG_STATE_HOME/c3/adapter.log` (default `~/.local/state/c3/adapter.log`) | Persistent (`c3-dcode-adapter` writes `dcode-adapter.log` in the same folder; `c3-t3-adapter` writes to stderr). |

A log over 10 MB is renamed to `<name>.1` when a process that writes it starts, in place of the last
one. Adapters that run already go on writing in there, so look in both.

The broker log is **always read first.** Adapter stderr is opportunistic.

## Log line shape

All lines use stdlib `log` format: `2026/05/09 06:45:01.123456 ` prefix.
Field order is stable so you can grep / awk.

```
telegram: inbound update=12345 msg=914 chat=-1001234567890 thread=914 kind=text edited=false
telegram: GATE drop update=12346 msg=915 chat=-1001... thread=- sender=999 kind=text
telegram: suppress phantom edit update=12347 msg=914 chat=-1001... thread=914 kind=voice — deliverable content unchanged since the last dispatch; not re-dispatched
emit SATURATED chan=telegram chat=-1001... topic=914 msg=914: worker queue full after 2s — HOLDING the offset so Telegram redelivers (not dropped)
delivered chan=telegram topic=914 msg=914 to cli=claude conn=2 transport=channel token=TOKEN
delivered chan=telegram chat=-1001... topic=914 msg=914 to cli=claude pid=1234 conn=2
queued chan=telegram chat=-1001... topic=914 msg=914: no session holds this topic
deliver FAIL chan=telegram chat=-1001... topic=914 msg=914 to cli=claude pid=1234: write: broken pipe — kind=text len=12
hold chan=telegram chat=-1001... topic=- msg=916: HELD AT TELEGRAM — durable queue disabled, nothing stored — kind=text len=12
drop chan=telegram chat=-1001... topic=- msg=917: no claim, event not bounced as fallback (kind=reaction)
```

Field meanings:

- `chan` — channel name (`telegram`, `web`, `board`, or `test-inject` in scratch mode).
- `chat` — `chat_id` (negative for groups, positive for DMs).
- `topic` / `thread` — `message_thread_id`. `-` means no topic (DM or
  non-forum group).
- `msg` — `message_id`.
- `cli` / `pid` / `conn` — which adapter received the inbound. `conn` is
  the broker's monotonic adapter conn id (bumped on each (re)connect).
- `transport` / `token` — negotiated delivery fields (see [`docs/DEBUGGING.md`](docs/DEBUGGING.md#delivery-notices-and-operator-logs)). Legacy connections log `chat=…` and `pid=…` instead.

## Content policy

The rule: **the log never holds a message's words**, on a failure either. A line
names the message (chan, chat, topic, msg), what it holds and how long it is.

| Path | What the log says of the message |
|---|---|
| `delivered chan=… to cli=…` | Nothing more: it reached a CLI. |
| `queued … : <why>` | Nothing more: it waits in the durable queue, and the line says for what. |
| `deliver HELD …`, `deliver BOUNCE …`, `deliver FAIL …`, `queue append FAIL …`, `hold … nothing stored` | `kind=text len=12`, or the kinds of its attachments (`kind=voice len=0`). |
| `telegram: skip update=… (unsupported service)` | Nothing: these are forum_topic_created / new_chat_members type events with no useful content. |
| `perm settled …` / `perm settled DEFERRED …` / `perm settled REFUSED …` | Nothing: a CLI-local resolution cleared the keyboard, is waiting for the in-flight message id, or was rejected as a non-owner. These lines carry ids and session metadata, never the prompt preview. |
| `auto-approval …` (auto-mode approval lifecycle, refusals and `no-card`) | These lines carry the request id, route, tool name, input hash, tapping user id and cause. See [`docs/DEBUGGING.md`](docs/DEBUGGING.md#auto-mode-approval). |

When a message was lost and only its log line is left, that line says which one to
ask for again.

## Common diagnostic flows

### "I sent a message in Telegram and the CLI never saw it"

```bash
tail -F ~/.local/state/c3/broker.log &
# now send the message in Telegram
```

What to look for, in order:

1. **No `telegram: inbound …` line.** First check for an earlier Telegram line for the same `msg=…`:
   - `telegram: GATE drop …` — sender or chat is not allowed by `allowlist` / `guests`.
   - `telegram: skip … (unsupported service)` — service event (such as `forum_topic_created`) with no user content.
   - `telegram: suppress phantom edit …` — unchanged edit or reaction-triggered edit.
   - `telegram: command reply sent …` or `telegram: command handled silently …` — handled as a broker command (`/status`, `/queue`, `/drain`, or a guest's `/…`) rather than routed to a session.
   If none appear, polling didn't see the message or `convertInbound` returned nil. Check `pgrep -af c3-broker`, look for `telegram: auth breaker TRIPPED` (401 / revoked bot token) or `HEALTH chan=telegram state=DOWN`, verify the bot is in the chat, and check `ss -tnp | grep c3-broker` for the TLS connection.
2. **`emit SATURATED …` or `queue append FAIL …`.** The route worker queue was full after 2s, or writing to the durable queue failed. C3 holds the Telegram offset so Telegram redelivers rather than dropping the message. That isn't so for events, though the `SATURATED` line says it of them too: a tap on the agent's button that didn't fit is answered "Not taken. Tap again.", a reaction or a poll result is dropped.
3. **`telegram: inbound …` but no `delivered` / `queued` / `deliver …` / `hold` / `drop` line within ~2 seconds.** Worker pool is wedged, debounce hasn't flushed (`defaultDebounceWindow` is 1.5s), or a voice note is waiting for transcription (stored in the queue until STT finishes). The message is in the queue file from its arrival; until the window ends, a fetch and the notices leave it out.
4. **`queued …: no session holds this topic` (or `deliver STALE …`, `deliver HELD …`, `deliver BOUNCE …`, `deliver FAIL …`).**
   - No live holder can receive a push right now (no claim, holder PID dead, holder cannot render pushes, holder disconnected, or socket write failed). With a healthy queue, the message stays on disk and Telegram gets one quoted `📨 Held — nothing lost. …` notice per backlog episode. Run `c3-broker status` and compare `chat_id`/`topic_id` from the log against `mappings.json` (`topics` and `dm_chat_id`), then attach and drain with `fetch_queue`.
   - **`hold …: HELD AT TELEGRAM — durable queue disabled, nothing stored`.** The local queue failed to open at startup; fix the queue directory and restart the broker (Telegram retains updates up to ~24 hours / ~100 waiting).
   - **`drop …: no claim, event not bounced as fallback`.** A reaction arrived with no attached session and was dropped. A tap on one of the agent's own buttons and a poll result wait in the queue as messages instead, with the same held notice; a tap on an old card of C3's own is dropped.
5. **`delivered chan=… to cli=…`.** Broker wrote the frame to the adapter. On negotiated routes, look next for `attempt confirmed …` and `attempt retired …` (see [`docs/DEBUGGING.md`](docs/DEBUGGING.md#delivery-notices-and-operator-logs)). If Claude Code didn't show the message, move to the next section.

### "Broker says delivered but Claude Code doesn't show the message"

Read the **Live route** line in `attach`, `c3-broker status` / `/c3:status`,
or Telegram `/status`.

Negotiated connections (current Claude Code and Antigravity adapters) report
`waiting`, `live: channel, confirmed <age>`, `live: inbox, confirmed <age>`, or
`pull-only (<reason>)`. See [`docs/DEBUGGING.md`](docs/DEBUGGING.md#inbound-delivery)
for those states, attempt logs (`attempt reserved`, `attempt confirmed`,
`attempt retired`, `attempt exhausted`), and host receipt shape drift.

Older or unnegotiated Claude connections report the legacy states instead:
`channel`, `probing (channels flag present, awaiting confirmation)`,
`probing (cross-session awaiting confirmation; …)`,
`cross-session (reason; permission relay unavailable)`, or `queue-only (reason)`.
On `inbox` / `cross-session`, Telegram Allow/Deny and native `AskUserQuestion`
answers are unavailable and slash commands arrive as text; C3's own `ask` and
`reply` tools still work. The MCP preamble reports `Permission relay: available/unavailable`
separately.

Common Claude-side reasons:

- `no Claude Code host identified in the process tree` — host detection walked the
  process tree without finding `claude`, `@anthropic-ai/claude-code/cli.js`, or a
  native binary directly under `claude/versions/`. Detection fails closed and
  checks only the nearest Claude host (an outer flagged session cannot qualify a
  nested one).
- `process tree truncated` / `process tree unreadable` — ancestry could not be read.
- `no dev-channels flag on host` — nearest Claude host lacks `--dangerously-load-development-channels` / `--channels` for `c3`.
- `session transcript unavailable` — SessionStart handoff did not resolve a readable regular transcript.
- `live push not confirmed` / `cross-session push not confirmed` — legacy delivery
  received no matching transcript receipt within 15 seconds; the durable copy stays queued.
- `cross-session outbound frame exceeds IPC cap` — peer inbox frame exceeded the 4 MiB cap before auth and stayed queued.

See [`docs/ADAPTERS.md`](docs/ADAPTERS.md#claude-host-transports-and-versioned-fixtures)
for owning-session inbox validation (`SO_PEERCRED` / `LOCAL_PEERPID`), verified
Claude 2.1.263/2.1.266 receipt record shapes, and complete-record observation.

To inspect rejected cross-session receipt candidates, set `C3_DEBUG=1` in the
adapter's startup environment (restart the session to apply). Look for
`cross-session receipt candidate rejected` and `prefix_redacted` in
`$XDG_STATE_HOME/c3/adapter.log` (default `~/.local/state/c3/adapter.log`).
The preview is capped at 120 characters with words, values, delivery tokens, and
attempts masked so only framing punctuation and spacing appear; tokens and raw
transcript prose are never logged.

Messages are held durably until delivered or fetched, within the queue's documented per-route limits (1,000 messages / 90 days); retention cleanup may permanently remove evicted records.

### "Broker won't start"

```bash
c3-broker 2>&1 | head -20      # run in foreground
```

Common causes: stale pid file with a live foreign process at that pid
(unlikely but possible after reboots reusing pid numbers); mappings.json
parse error (`c3-broker validate`); socket dir not writable.

### "Two brokers fighting" (409 Conflict)

Telegram gives `409 Conflict` when two `getUpdates` calls hit the same bot
token. **The poll loop now self-heals from this** — it no longer exits. On a
409 it logs `telegram: 409 CONFLICT (consec=N) … backing off … retrying`, backs off with
an escalating delay (5s → 60s), and keeps retrying; the first successful poll
recovers automatically with no kill/restart.

Most 409s are transient: after a client-side long-poll timeout (flaky network/
proxy, e.g. a laptop waking up) the next `getUpdates` races Telegram's still-open
prior poll. These clear within seconds on their own — `consec` stays low and no
`HEALTH chan=telegram state=DOWN` alert fires.

A *persistent* 409 (rising `consec`, a `HEALTH chan=telegram state=DOWN` alert) means a genuine
second poller is really holding the token — another machine, or a leftover
Python POC broker. The Go broker keeps retrying + alerting until it goes away.
To end it now, find and kill the other poller:

```bash
pgrep -af 'c3-broker|broker.py'
```

If the Python POC broker is still running, kill it. The Go broker will resume
on its next poll automatically — you do NOT need to restart `c3-broker`.
(The broker singleton flock prevents a second *local*
`c3-broker`, so a persistent conflict is almost always an off-box poller.)

## Conventions for future log lines

- One line per **delivery outcome**, not per stage. Stages are debug noise.
- Lead with the verb: `delivered`, `queued`, `deliver FAIL`, `deliver HELD`,
  `deliver BOUNCE`, `deliver STALE`, `drop`, `hold`, `emit SATURATED`. Greppable.
- Always include `chan=… chat=… topic=… msg=…` in that order.
- Failures get a trailing `: <reason>`. Successes don't.
- Never log message content. Never log usernames. See content policy above.

## Things that should be logged but aren't yet

- Plugin-pipeline drops — when an `OnInbound` hook returns `drop=true` and the
  message is intentionally dropped (`internal/broker/plugin_host.go`), nothing
  is logged yet (intentional drops look identical to bugs).

Outbound tool calls (`outbound-dispatch chan=… chat=… topic=… tool=… ok=…` in
`internal/broker/dispatch.go`) and adapter connect/reconnect/disconnect events
(`hello: NEW …`, `hello: RECONNECT … old-conn=… new-conn=…`, `conn-drop: …` in
`internal/broker/handler.go`) are now logged.

## Telegram resilience parity (prior-art reference)

A prior TypeScript Telegram bot (grammy-based, `extensions/telegram/`) had
more production hardening than C3 at first. C3 has the same now — explicit
429 `retry_after` honoring, 401 circuit-breaker, error classification
(transient vs permanent), persisted update-id watermark for crash safety,
per-method timeouts: `poll.go` and `resilience.go` in
`internal/channel/telegram/`.

## The channel-allowlist gate (THE 2026-05-09 silent-drop bug)

Even when the broker delivers, the adapter writes the correct frame to
stdout, AND the wire bytes match the official telegram + fakechat plugins,
**Claude Code will silently drop `notifications/claude/channel` from any
plugin not on the user's allowlist.**

The allowlist lives in `~/.claude/settings.json`:

```json
"channelsEnabled": true,
"allowedChannelPlugins": [
  { "marketplace": "c3", "plugin": "c3" }
]
```

`channelsEnabled` is the global on/off. `allowedChannelPlugins` is a
per-plugin opt-in keyed by `(marketplace, plugin)` names exactly as
declared in the plugin's marketplace.json + plugin.json.

If our plugin emits `notifications/claude/channel` but isn't listed,
Claude Code drops the frame with no log surfaced to the user. The broker
log will say `delivered`, the adapter will say `notified`, and the CLI
will see nothing.

**How to verify** (search the Claude Code binary):

```bash
strings ~/.local/share/claude/versions/*/  | grep -E 'allowedChannelPlugins|--channels|channel_enable'
```

You'll see strings like
"Managed-org allowlist of channel plugins. When set, …" and
"is not plugin-sourced; channel_enable requires a marketplace plugin".

**How to fix** (one of):

1. Edit `~/.claude/settings.json` to include
   `{ "marketplace": "c3", "plugin": "c3" }` in `allowedChannelPlugins`.
2. Or invoke Claude Code with `--channels c3` per session (per-run flag).
3. Or rely on Claude Code's interactive elicitation — when a new
   channel-capable plugin loads, CC may prompt the user to opt in.

Naming gotcha: the entry uses **plugin name from plugin.json**, not the
.mcp.json server key. They happen to be the same in our case (`c3`), but
in general they're different concepts.

## STT failure modes

The STT plugin shells out to a Python handler that runs the
gemini-3-flash-openrouter → soniox-stt-async-v5 → elevenlabs-scribe-v2 →
sarvam-saaras-v3 chain (providers without configured API keys skip at runtime).
The broker logs explicit failure lines now (no more silent empty transcripts).

| Log line shape                                                 | Meaning                                                                                |
|-----------------------------------------------------------------|----------------------------------------------------------------------------------------|
| `stt: msg=N transcribed in 22s (chars=730)`                    | Success.                                                                               |
| `stt: msg=N timeout after 5m0s (timeout=5m0s, file_size=...)`  | Hit the broker's file-size-scaled subprocess deadline: base 300s, scaling up to a 720s cap. Long voice notes + slow downloads are the usual culprit. |
| `stt: msg=N error after Ns (...): exit status 1 \| stderr-tail=...` | Python handler errored. stderr-tail (last 240 chars) shows the cause.                 |
| `stt: msg=N empty transcript after Ns (no provider returned text)` | All providers returned empty. Token expired? Provider down?                        |
| `stt: local audio unavailable for channel=… msg=N …`            | Channel had no readable local audio file for this note. Marker = `local_audio_unavailable`. |
| `stt: msg=N handler missing at "<path>"`                        | Handler script went missing between the broker's readiness check and this call. Marker = `handler_missing`. |
| `stt: handler "<path>" missing at startup (...); voice notes wait and retry until a handler is available` | Startup-time notice that the script is absent. The plugin still registers. While no handler is found, the broker downloads nothing and parks each voice note (`voice scheduler: parked ...`); restoring or installing the script makes the NEXT retry transcribe — no broker restart needed. An unconfigured `handler_path` is re-discovered on each retry. |

When transcription fails, the inbound text becomes `[STT FAILED: <reason>]`
(with recovery instructions to call `download_attachment` or `retranscribe`)
instead of the silent `(voice message)` placeholder — the receiver
knows to retry or ask the user to resend. Two safety nets layer here:

1. **Plugin-level marker** — STT plugin returns `[STT FAILED: <reason> — see <log path>]` on
   any failure mode it can name (`handler_missing`, `local_audio_unavailable`,
   `timeout`, `killed`, `error`, `empty`).
2. **Broker-side defense-in-depth** — if the `OnVoiceReceived` chain produces
   no transcript at all (e.g. STT plugin disabled or no plugin registered), the
   worker substitutes `[STT FAILED: no_transcript]` with recovery instructions
   before forwarding to the adapter. The silent `(voice message)` placeholder is
   no longer reachable for voice attachments going through the broker pipeline.

Tunables in mappings.json:
- `plugins.stt.timeout_seconds` — broker's base hard deadline (default 300s), scaling with file size up to a 720s cap.
- `plugins.stt.handler_path` — override the Python script path.
- `plugins.stt.enabled` — set false to disable transcription entirely.

## DM disambiguation

If a topic literally named `dm` (case-insensitive) exists in a channel,
`attach target="dm"` is ambiguous — the user could mean the actual
Telegram DM or that topic. The broker returns
`needs_confirmation` with proposal_action=`disambiguate_dm`; the LLM
asks the user which they meant. To bypass disambiguation (e.g. after
the user explicitly confirmed the actual DM), pass `steal=true` along
with `target="dm"`.

Topic creation with name "dm" is **not** refused. The design choice:
don't refuse creating DM or anything; whenever there's an attach and
there's an ambiguity, just show it as a question. The disambiguation
happens at attach time, not creation time.

## Multi-session: alive-but-abandoned tabs

**The case.** A `claude --resume <id>` session left open in another
terminal still holds the route claim on a topic. A new session in a
third tab tries `/c3:attach <same topic>` and the broker rejects with
a `force_steal` proposal because the prior holder's PID is still
alive. The user is confused — they thought they'd closed it.

**Why the broker doesn't auto-detect.** The broker doesn't
periodically ping each adapter asking "is a human still driving
you?" — intentional (out of scope).
Adding heartbeats for an edge case adds plumbing and false-positive
risk that outweighs the papercut. The PID-liveness check
(`stubs.go::IsAlive` / `pidalive_*.go::isPIDAlive`) only releases when the OS process is
actually gone; an idle-but-alive tab keeps its claim by design.

**Workaround.**

1. In the new session, run `/c3:attach <topic>`; when the broker
   surfaces the `force_steal` proposal naming the prior holder, accept
   it. The broker calls `ForceReleaseKey` on the abandoned route
   before granting the new claim — see
   `internal/broker/attach.go::tryClaim` (`steal=true` branch).
2. Alternatively kill the abandoned `claude` PID from another shell.
   The next inbound to that route releases the stale claim (`deliver STALE`)
   and queues the message (`queued …` + Held notice) after
   the broker's PID-liveness defense-in-depth check
   (`internal/broker/handler.go` conn-drop defer + worker dispatch
   check).
3. To identify which terminal currently owns the topic **before
   evicting**, run `/c3:ping` in each candidate tab. The session that
   actually holds the claim posts a one-shot identification message
   (cwd / cli / pid / timestamp) to the Telegram topic; tabs that
   aren't holders get `not attached` and stay silent. See
   `plugins/c3/commands/ping.md` for the slash command and
   `internal/broker/handler.go::handlePingThisSession` for wire
   semantics.

**Related verifications** (covered as tests so the behaviour can't
regress silently):

- `internal/broker/handler_test.go::TestConnDrop_ReleasesClaimWhenPIDDead`
  — closing a conn whose stub's PID is already dead releases the
  claim.
- `cmd/c3-claude-adapter/lifecycle_test.go::TestReplayLastAttach_ResendsLastAttachWithReplayFlag`
  — `--resume` re-attach replays the last `AttachReq` with
  `Replay=true` so the broker re-grants the claim silently (no spam
  welcome).

## Things we've found and fixed (history)

- **2026-05-09 — getUpdates always timing out.** gotgbot's
  `DefaultTimeout` is 5s; our long-poll asked Telegram to hold 25s.
  Client cancelled every cycle with `context deadline exceeded`. Zero
  inbounds reached the broker. Fixed in `internal/channel/telegram/poll.go`
  by passing `RequestOpts.Timeout` per call.

- **2026-05-09 — 10s margin still too tight for long-poll.** Even with
  `25s + 10s = 35s`, occasional `context deadline exceeded` showed up
  under transit-latency spikes. Generalized into `timeoutFor(method, longPollSeconds)` in
  `internal/channel/telegram/resilience.go`: getUpdates gets `25s + 30s`,
  control calls (`getMe`, `setMyCommands`) get 10s, sends/edits get 20s.

- **2026-05-09 — adapter dies permanently on broker restart.** The old
  reconnect-once policy meant any broker bounce killed every connected
  CLI session. Replaced with `recoverBroker` (exponential backoff, no
  give-up) plus `replayLastAttach` so the route claim is restored
  automatically. See `cmd/c3-claude-adapter/main.go`.

## Codex policy layer rejected attach

**Failure mode (from an install pilot).** Codex was
configured with `approvals_reviewer = "auto_review"` (or
`"guardian_subagent"`) in `~/.codex/config.toml`. A fresh `attach`
tool call from a Codex session was silently classified as an
"unacceptable risk" (data-export class — bot tokens, chat ids in the
response) and rejected by Codex's policy layer **before reaching the
spawned `c3-codex-adapter`**. The agent observed the rejection in the
Codex UI but didn't relay an actionable next-step to the user. Manual
retry succeeded only after the tenant admin approved the Telegram
destination tenant-side.

Note: `C3_CODEX_REMOTE_BRIDGE` and `C3_CODEX_ALLOW_MANUAL_FORWARD`
are **not** involved. Those env vars gate the WebSocket forwarder to
the codex-app-server; the policy layer sits well upstream of any C3
wire.

**How c3 surfaces it (2026-05-19).** The `attach` MCP tool accepts an
explicit `policy_rejected=true` argument. When the agent observes
the host's rejection (e.g. tool call comes back with "unacceptable
risk" / "tool call rejected" in the Codex UI), the agent re-invokes
`attach(policy_rejected=true, …)`. The broker short-circuits with
`AttachedMsg.Status = "policy_rejected"` and the adapter formats:

> "Attach rejected by your CLI host's policy layer. The Telegram
> destination needs tenant-admin approval before this CLI can
> attach. Ask the tenant admin to approve the destination, then
> retry attach."

This replaces the prior silent-fail / generic-error mode where the
user couldn't distinguish "broker isn't configured" from "tenant
policy blocked the call" from "broker succeeded but delivery
dropped."

**Why the adapter can't detect it itself.**
`approvals_reviewer` and `mcp_servers.<name>.tools.<tool>.approval_mode`
live in `~/.codex/config.toml` — host-owned, not exposed via env or
the MCP initialize handshake to spawned MCP servers. Any per-request
decision happens upstream of the spawned MCP server; when Codex
rejects, our adapter never receives the tool call. Only the agent
(LLM) sees the rejection in its turn output, so the agent is the
right vector to surface the structured hint.

**How the user resolves:**

1. Tenant admin reviews the request and approves the Telegram
   destination (chat id + bot token) for the specific Codex tenant /
   project.
2. After approval, the agent retries `attach` (this time **without**
   the `policy_rejected` hint — that hint is only for surfacing the
   prior failure, not for the retry itself).
3. If retry still rejects: confirm `approvals_reviewer` in
   `~/.codex/config.toml` and the per-tool `approval_mode` for
   `mcp_servers.c3_codex.tools.attach` aren't set to a stricter
   policy than the approved destination warrants.

**Distinguishing from "no topics configured".** That's a separate
state (`AttachedMsg.Status = "no_topics_configured"`) — the broker
has zero channels or destinations registered yet. Fix is
`c3-broker setup`, not tenant approval. The adapter formatter
renders both cases with distinguishable user-facing prose so the
agent can give the user the right next-step.

## Persistent state files

Everything C3 reads or writes lives in one of these paths, plus the bundled STT handler's default inbox/log under `~/.claude/channels/telegram/` (`inbox/` and `stt-handler.log`). Any other files under `~/.claude/channels/telegram/` are leftovers from the Python POC and not used by the Go broker.

| File | Purpose | Owner |
|---|---|---|
| `~/.config/c3/mappings.json` | Bot token, channel config, cwd→topic mappings, plugin config | broker (config) |
| `~/.config/c3/mappings.json.bak` | One-generation backup, written before each rewrite | broker |
| `~/.config/c3/mappings.json.invalid` | A `mappings.json` that did not parse or validate, kept when the broker saved over it | broker |
| `~/.claude/stt.env` | API keys for STT providers (`OPENROUTER_API_KEY`, `SONIOX_API_KEY`, `ELEVENLABS_API_KEY`, `SARVAM_API_KEY`); read by the bundled handler. Optional — skip if STT is disabled or you've pointed `plugins.stt.handler_path` at a custom script that loads keys differently. | user (manual, one-time setup) |
| `$XDG_RUNTIME_DIR/c3-broker.pid` | Singleton flock + pid | broker |
| `$XDG_RUNTIME_DIR/c3.sock` | Adapter ↔ broker socket | broker |
| `$XDG_STATE_HOME/c3/broker.log` | Broker log (this file) | broker |
| `$XDG_STATE_HOME/c3/telegram-offset.json` | Persisted highest update_id | broker (telegram channel) |
| `$XDG_STATE_HOME/c3/telegram-polls.json` | Where C3's newest 1,000 polls went, so that their results find the way back | broker (telegram channel) |
| `$XDG_CACHE_HOME/c3/telegram/attachments/` | Downloaded media | broker (telegram channel) |

`$XDG_RUNTIME_DIR` defaults to `/run/user/$UID`; `$XDG_STATE_HOME` defaults to `~/.local/state`; `$XDG_CACHE_HOME` defaults to `~/.cache`.

## STT handler path resolution

Resolution order and fallbacks:

1. If `mappings.json:plugins.stt.handler_path` is set → use that. (User override.)
2. Else if `$CLAUDE_PLUGIN_ROOT` is in the broker's env → use `$CLAUDE_PLUGIN_ROOT/stt/stt-handler.py`. Claude Code sets this env when it launches the c3 adapter; the adapter inherits it when spawning the broker.
3. Else if `$C3_SRC_DIR` is set → use `$C3_SRC_DIR/plugins/c3/stt/stt-handler.py`.
4. Else use `plugins/c3/stt/stt-handler.py` beside the resolved broker executable, if the release bundle is valid.
5. Else use `~/.local/share/c3/plugins/c3/stt/stt-handler.py`, if the release bundle is valid.
6. Else use `~/src/c3/plugins/c3/stt/stt-handler.py`, if it exists. If no candidate resolves, voice notes wait and retry; the order is re-run on each retry, so a handler installed later is found.

If you run `c3-broker` outside Claude Code (manual daemon, systemd unit, debugging), `$CLAUDE_PLUGIN_ROOT` won't be set; the remaining automatic fallbacks still apply, and `plugins.stt.handler_path` remains the explicit user override.
