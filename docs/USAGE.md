# Using C3

This is the day-to-day guide for someone who has C3 installed and wants to actually work with it. For first-time install, see `INSTALL.md`. For developing extensions, see `PLUGINS.md` / `CHANNELS.md` / `ADAPTERS.md`.

## What C3 does for you

C3 is a Telegram (today; more channels later) multiplexer for Claude Code, Codex, and any other CLI you have a C3 adapter for. One Telegram bot, many CLI sessions, each one bound to its own forum topic. From any CLI session you can:

- Send replies to your phone (Telegram).
- Receive messages from your phone, including voice notes (transcribed automatically) and quote-replies (with the quoted text in context).
- Have multiple terminals running simultaneously, each on a different topic, all going through the same bot.
- Switch between Claude Code and Codex on the same project — they coordinate via the broker so you don't accidentally end up with two CLIs answering the same Telegram message.

## The mental model

Three things to internalize:

- **One broker per machine.** It's a long-lived background daemon that owns the bot token, polls Telegram, and routes messages. By default your first CLI session of the day starts it; to start C3 automatically when you log in after a restart (Linux systemd or macOS launchd), run `c3-broker service on` ([Step 5C](INSTALL.md#step-5c-optional-start-c3-together-with-the-computer)).
- **A session remembers its own topic — it never guesses.** The first time you `attach` in a session you pick a topic (or create one); C3 records that choice against the session. When that session is resumed later, a bare `attach` silently re-attaches its **own** last topic. A brand-new session with no prior choice gets a friendly picker — it never binds a topic you didn't choose. Your cwd only *seeds* the picker's suggestions (the current project's topic ranks first); it is never a silent claim.
- **One claim per topic.** Two sessions can't hold the same topic at once. The second session sees who's holding it and stays unattached. Useful: you can park Claude Code on the topic and open Codex elsewhere; one project, one Telegram chat, no double-replies.

## The one command you'll use most

```
attach
```

Type it (or have your CLI agent type it) when you want to bind this session to a Telegram topic. A bare `attach` resolves in a fixed order and **never guesses a topic you didn't choose**:

1. **Already attached** — idempotent. The session confirms its current claim. If it had more chats before and lacks one now, C3 tries to get that one back first; nothing else happens.
2. **This session has attached before** — silent resume of its **own** last topic. You see an auto-attach notice naming your topic and inbound Telegram messages start flowing. (The choice is remembered against the session, not the directory, so it only ever re-claims your own route.)
3. **First-time session (no prior choice)** — a friendly picker. C3 shows a short ranked list — the current project's topic first (seeded from cwd), then recently-used topics, plus "create new" and "see the full list" — and asks you to choose. It **never** auto-picks. Your pick is an explicit `attach(topic_id=<n>)` (or `attach(name="<name>", create=true)` to create), which is then remembered so future resumes are silent.

If the topic you target is already claimed by another live session, the broker tells you who's holding it; wait for it to detach or attach to a different topic.

Variations:

```
attach <name>           # attach by topic name. Searches default group first,
                        # then all groups, with disambiguation if found
                        # in multiple. Otherwise proposes creation.
attach <topic-id>       # claim an existing topic by Telegram thread id
                        # (a bare integer).
attach dm               # route to your personal DM with the bot. Works
                        # anywhere, no mapping persistence (DM is universal).
attach create <name>    # create + claim a new topic named <name>.
attach -y <name>        # same as `create <name>`.
```

Structured args (`name=`, `topic_id=`, `target=`, `create=`) and the group override are passed by the CLI agent via the `attach` MCP tool, not typed as flags — see `docs/COMMANDS.md` for the full parser table.

## The other commands

```
topics                  # list known topics + who's currently holding each
```

That's basically it for daily use. Once a session has attached to its topic, resuming that session re-attaches automatically and your messages flow.

## Telegram-side workflow

You created a bot with `@BotFather` and got a token. You added the bot as an **admin** with `Manage Topics` permission to a supergroup. Setup's pairing step discovered your user id (`dm_chat_id`) and the group's chat id for you — you sent a short code to the bot in DM and another in the group.

From there:

- **Sending a message into a topic** — your CLI's reply tool sends a message into the right thread. From your phone you see them in the topic.
- **Replying from your phone** — type into the topic's chat. The CLI sees your message as an inbound block.
- **Voice notes** — record on your phone, send to the topic. C3 persists a pending row immediately and, for a lone voice note, starts the bounded STT scheduler right away without waiting out the text merge window. In non-guest Telegram chats it posts a silent "Transcribing…" reply naming the active service and model, then edits that same message into the transcript (or failure notice); the CLI sees `[Transcribed voice]: <text>` plus the original voice attachment available for re-download if the transcript is wrong.
- **Photos and files** — the CLI sees the attachment's `file_id`, calls `download_attachment`, and gets a path under `~/.cache/c3/telegram/attachments/` (`$XDG_CACHE_HOME/c3/telegram/attachments/`) named `<file_unique_id>_<original name>`, extension kept, made into one shell-safe word for bash, zsh and PowerShell: spaces become `_`, ASCII other than letters, digits and `._-+@=` is removed, curly quotes are removed and dash-like characters become `-` (the sender chooses the name, and the agent may paste the path into a shell command). The original name is known for attachments that arrived since the broker last started; older ones keep Telegram's name with a typed extension. In Claude Code it then `Read`s that path (images render). The c3 plugin's `PreToolUse` hook asks the broker, which allows a `Read` of the exact path `download_attachment` returned to that same session (its sub-agents included), so you aren't asked to approve each attachment. Other sessions, other files in the folder, a link to the file and other tools on it (a `cat`, a script) go through the normal permission flow, your own `permissions.deny` rules still win, and nothing is written to your Claude Code settings. The broker keeps this list in memory per adapter connection: after a broker restart, an adapter reconnect or a `/clear`, calling `download_attachment` again (served from the cache) allows the file again.
- **Files over 20 MB, many files, a folder** — a Telegram bot can't fetch a big file. Ask the session for an upload link (or send the file: the session is told to offer one), open it in your browser, and choose the files. The page shows the speed and carries on by itself when the network drops; the files reach the session as one message. It needs the web channel ([WEB.md](WEB.md#upload-links)).
- **Quote-replying** — long-press a CLI message, hit Reply, type. The CLI sees the inbound with `reply_to_message_id`, `reply_to_user`, and `reply_to_text` so it knows which prior message you're answering.
- **Tapping a button** — a tap on a button under one of the agent's messages is the agent's next turn. If Claude Code is still working, the tap waits until that turn is over (the button shows `✓` at once); a message you type meanwhile goes in at once, so it can arrive before the tap. With no session connected, the tap waits for one, as a message does.
- **Multi-message bursts** — multiple **text** messages in quick succession are collapsed by the debounce window (default 1500ms). Saves your CLI from getting confused by interleaved partial thoughts. Photo/file **albums** are not assembled as a unit in v1 — album siblings arrive as separate inbounds merged only by the debounce window; reliable album handling is a known gap (see [`ROADMAP.md`](../ROADMAP.md)). A board's acts (its comments, approvals and Magic Pencil commands) are never merged: each goes to the session alone, with no debounce wait.

A live merged burst still wakes the CLI once, but now carries each source message's id, sender, text, forward provenance, and attachment pairing so captions and standalone text remain distinguishable. The durable queue is unchanged: `fetch_queue` returns those messages as the original discrete rows rather than the live presentation merge.

## Durable inbound queue & backlog

While the durable queue is healthy, once C3 has *received* a Telegram message it is written to disk before anything else consumes it, and it stays there until a session takes it — even if no CLI is attached, or the broker was down when it later caught up. If the queue cannot start, C3 continues in the loud degraded mode described below instead of pretending this promise still holds.

How it works:

- **Held on disk before the read offset moves.** A message that arrives while no session is attached to its topic is appended to a durable per-route queue under `$XDG_STATE_HOME/c3/queue/` (fallback `~/.local/state/c3/queue/`) and `fsync`'d to disk. The broker advances the Telegram read offset only *after* the message is durably persisted — so a broker crash mid-flight leaves the message with Telegram, which redelivers it on the next poll.
- **Voice is enrichment, not an intake gate.** A voice message is persisted with an explicit transcription-in-progress placeholder before STT starts, and the read offset may advance at that point. A lone voice note skips the text merge window and enters STT at once; a voice note arriving in a text burst still waits out the window so the surrounding texts stay merged. STT has two bounded runners and never occupies the route worker. On Telegram (non-guest chats), each note gets a silent "Transcribing…" reply showing the active STT service and model, which turns into the transcript or failure notice (and carries the 2-minute slow-retry line in place instead of a second message). A pending row can be inspected or consumed with `fetch_queue`; if it was consumed before STT finishes, the result arrives as a separate transcript-update row instead of rewriting history. The broker downloads the audio itself and hands the transcriber a private local copy. Transient download failures (network, timeouts, server errors, rate limits) park with exponential backoff (30 seconds to 5 minutes, or longer when Telegram asks for a longer wait), retry at once when channel health recovers, and become a terminal failure after 24 hours by default. A note also waits, without downloading, while the transcriber script is missing, and transcribes once it is installed. Channel health never holds voice work: a DOWN status line only reports, so automatic attempts and manual retranscribes keep running. Set `plugins.stt.voice_retry_expiry` to a Go duration string such as `"12h"`, or a number of seconds, to change that expiry; a SIGHUP config reload applies the new value to parked work.
- **Queue-disabled intake holds at Telegram.** If the queue cannot open at startup, the broker logs `durable inbound hold DISABLED for this run` and continues best-effort live delivery without advancing Telegram offsets. Inbound is replayed when the broker restarts with a working queue; anything delivered live in the meantime will arrive again. The earliest unpersisted update holds the global frontier across all topics, so later inbound can wait too. Two provider limits bound this: Telegram keeps an undelivered update for about 24 hours, and once roughly 100 updates are waiting, newer messages (bot commands included) stop reaching C3 until the broker restarts with a working queue.
- **Held-count auto-reply.** After scheduling, rows still waiting get `📨 Held — nothing lost. 1 message queued. Send /status to check.` (or `2 messages queued`). Telegram sends one reply per backlog episode, quoting a real local inbound; drained rows are never quoted. The episode ends when the durable backlog empties; restarting the broker can produce one extra notice. Pending voice work suppresses the ordinary Held notice: its transcript or failure readback (whether edited in place from "Transcribing…" or sent as a reply) carries a short count such as `📨 1 held in queue.` when backlog remains. Counts exclude open live attempts, open fetch groups and observed receipts and are recomputed at send time. Failed sends and unreadable snapshots remain retryable. Web keeps its status-event flow and 10-second cooldown.
- **Delivery status.** Automatic route diagnostics are not sent to chat. `/status` describes delivery availability and queue recovery; local broker status and the MCP preamble retain detailed route diagnostics.
- **Backlog on attach.** When you `attach` to a topic with held messages, the session is told how many are queued (with a short per-message preview) and instructed to call `fetch_queue` to retrieve them. The agent decides whether to drain all at once or work through them in batches.
- **Live delivery also uses the queue.** The broker reserves one attempt per row and selects channel, then eligible inbox fallback with a new token. Rows retire only at the declared receipt milestone. Eligible backlog schedules automatically after attach/reconnect. Fetch is explicit; it never proves a live route. Status shows `waiting`, `live: channel, confirmed <age>`, `live: inbox, confirmed <age>` or `pull-only (<reason>)`. Legacy adapters retain their previous acknowledgement contract. See [Inbound delivery](ADAPTERS.md#inbound-delivery).

### Degraded mode — when the durable queue is disabled

Without a local queue, inbound is held at Telegram for replay when the broker restarts with a working queue; anything delivered live in the meantime will arrive again. C3 reports this on each operator surface:

- **At startup** — a warning to your Telegram DM, plus a system advisory to any live CLI session.
- **On `/status`** — a `⚠️ ... durable queue is DISABLED` line in a topic and in the global summary, so a reassuring `0 queued` can never stand alone.
- **In `c3-broker status`** — the same persistent `durable queue: DISABLED` warning appears in the one-shot shell summary for as long as this broker is running without its queue.
- **On every hold** — the auto-reply becomes *"⚠️ Held at Telegram — local queue unavailable."* instead of *"📨 Held — nothing lost."* It is deliberately on the slower 5-minute-per-topic cooldown independently of the ordinary Held episode: the warning is the same sentence every time, and repeating it through a burst is how an alert gets ignored.
- **In `broker.log`** — the `durable inbound hold DISABLED for this run` line at startup, then a `HELD AT TELEGRAM — durable queue disabled` line for each message without a live handoff, carrying what kind of message it is and its length, never its words.

The fix is to make the queue directory (`$XDG_STATE_HOME/c3/queue/`, fallback `~/.local/state/c3/queue/`) writable and restart the broker, within Telegram's 24-hour update retention. Live delivery continues best-effort; replay after restart includes messages already delivered live.

### Pulling the backlog — the `fetch_queue` tool

Your CLI agent retrieves held messages with the `fetch_queue` MCP tool (both Claude Code and Codex have it):

- `limit` — how many oldest messages to pull. Default **3**, max **50**, or the string `"all"` to drain everything. Small batches let the agent process carefully one group at a time. Every response, including a finite limit, is frame-budgeted and may return only a prefix (for example, three records) with `remaining > 0`; call again until `remaining` is zero.
- `ack` — default **true**. With negotiated Claude fetch receipts, the adapter reserves rows and the broker retires them only after a complete successful host tool result with the receipt trailer; unconfirmed reservations expire after 60 seconds. Other adapters and unnegotiated connections consume on return, which does not prove display. Pass `ack=false` to peek without reserving or consuming.

Each returned record normally carries sender, kind, timestamp, text or voice transcript, quote-reply context, and attachments (each with `file_id`), plus `remaining`, the count still queued. Two bounded exceptions are deliberate: a record above the 1 MiB queue-record cap has truncated text with an in-band marker; a legacy record that cannot fit in any 4 MiB IPC response is moved aside and replaced in position by a broker-authored notice carrying the original identity but **no original content**. The full original is retained only when `.trash/` retention is available; otherwise the marker or notice says no copy was kept. Treat the notice as an operational warning, not as what the sender said. Adapter authors: the response correlation id is also capped at 1 KiB because it shares this frame.

### Fixing a failed transcription — the `retranscribe` tool

STT failures are usually a transient or down provider, not lost audio. When transcription fails, the *agent* sees a self-documenting recovery message (not a dead end): it states the audio is saved, that you don't need to resend, and exactly how to recover it — `download_attachment` to fetch the audio, or `retranscribe` to re-run STT once the provider is healthy.

`retranscribe(file_id)` joins the same bounded, durable scheduler as automatic transcription and still returns the fresh transcript synchronously. Pass the optional `message_id`: if that message has a pending voice row, the scheduler resolves it in place; if the row was already consumed, is already final, or is absent, C3 appends an explicit `[transcript update for voice message …]` row. A caller timeout or disconnect does not cancel the durable resolve or its delivery. Both tools go to the held route whose channel gave out the `file_id`, whichever route is the output. A note that was sent on a board is transcribed for the agent only: no transcript-update row or readback. Both tools refuse a file or note from a board or web chat the session no longer holds, and say how to attach it again. The original attachment remains available, so a failed transcription does not require re-recording.

### What is going on — `/status` in Telegram

Type `/status` directly into a Telegram chat (it autocompletes in the `/` menu). This is a *Telegram bot command*, distinct from the `/c3:status` CLI slash command: the broker answers it directly and never routes it to an agent. It costs no turn and no tokens, and it answers within about two seconds while the agent works.

- **In a topic with an agent** → whether it works, is idle or waits for you, and for how long (a T3 thread also says that it failed or ran into a usage limit, in the words of `/t3`'s list); its folder, git branch and number of changed files; how full the context, the usage limits, the disk, the memory and the processor are, each as a bar ("!" from 90%), with the space left on the disk and in memory and the load over 1, 5 and 15 minutes; what waits for you; whether a T3 agent has older tools of C3's; and what runs beside it, folded: each subagent with its agent and model, and each script. The last line shows the versions of C3, T3 and the agent, and opens to the rest: model and mode, queue and delivery, the project, the computer.
- **In a topic without one** → that topic's status, e.g. `📊 general · 0 queued · nothing attached · broker up`, and the computer.
- **In DM or General** → a global summary across all routes (empty queues omitted), and the computer. With no queued messages or sessions the summary is:
  ```
  📊 Broker up (pid 12345).
  0 attached · 0 idle
  ```

Whatever can't be read, or not in time, is left out. It is never shown as zero. What each agent can tell:

| | T3 thread | Claude Code | Codex | Antigravity |
|---|---|---|---|---|
| Works, since when | yes | yes, on Linux | yes, on Linux | yes, on Linux |
| Idle, since when | yes | yes | yes | yes |
| Waits for you | yes | when C3 asked you | when C3 asked you | when C3 asked you |
| Title | yes | yes | no | no |
| Model | yes | yes | yes | yes |
| Effort and mode | yes | yes | yes | no |
| Context used | if the agent tells T3 | yes | yes | yes |
| Size of the context window | yes, for Claude only if T3 has it | no | yes | no |
| Usage limits | if T3 has them | no | yes | no |
| Running | yes | yes, on Linux | no | commands, on Linux |
| The agent's version | yes | yes | sometimes | no |

A session without T3 isn't asked anything: C3 reads the end of the record that the agent keeps of its conversation. For
Claude Code the size of the window is shown only when it is certain, because T3 knows the model's largest window and
Claude Code may work with a smaller one. Any other agent shows its folder, the git branch and the computer. Memory,
processor, load and battery need Linux; the disk also shows on macOS.

Titles and descriptions are shortened, and what looks like a key or a password is hidden. In a guest chat the answer
goes to you in private. Changed files are counted without the filters that a repository names, such as Git LFS, because
`/status` starts no program for them, and without its submodules.

Both `/status` and `c3-broker status` show the attached session's C3 build and each
route's state. Queued counts use the same exclusions as Held, including in the
global summary. Telegram status reads wait up to a second for the route worker to finish any queue rewrite;
the reply arrives asynchronously so polling can continue. “Oldest” is the minimum
timestamp among waiting rows, including older drain imports at the tail.
Negotiated route history says `was inbox, confirmed <age>` after
exhaustion; an `accept` milestone says `accepted by <host>`, never displayed.

Two sibling bot commands manage the **pooled queues** (messages accumulating
on unattached topics): `/queue` lists every non-empty queue (`[serial] name ·
pending · oldest · newest` — metadata only), and
`/queue <name>` / `/drain <src> <sel> [to <t>]` peek and move queued messages
between topics. Only operators get an answer to any of these. Full grammar:
[`COMMANDS.md`](COMMANDS.md) "Telegram bot commands".

### Limits

- Per-route cap: **1000 messages OR 90 days**, whichever comes first. Age expiry says `⚠️ 1 message(s) expired after 90 days (recoverable from trash for 90 days); 1 message(s) remain held.` Count overflow says `⚠️ queue full — dropped 1 oldest; 1000 message(s) remain held.` Both causes are listed when both apply. If trash retention is unavailable, the notice says so; no recovery is promised.
- Per-record cap: **1 MiB encoded JSON**. The queue retains the full original in `.trash/` first, then stores a truncated record with an in-band marker so the route can continue rather than redelivering the same unwriteable record forever. If retention is disabled, the marker says that the removed text was not kept.
- **24-hour Telegram bound (outside C3's control).** Telegram itself keeps undelivered updates for at most 24 hours. C3 can only queue what it has actually received, so a gap longer than 24 hours with **no broker polling anywhere** loses messages at Telegram's level before C3 ever sees them. Keeping a broker polling (`c3-broker service on` helps) is the only guard against that window.

### Safe draining — named nudges and the confirmed-route guard

Two belts keep a drain from ever taking the *wrong* topic's messages:

- **Nudges name the topic.** Every "N held — call `fetch_queue`" advertisement (backlog summary, pending nudge, held notice) now names the route it refers to. A stale or mis-addressed advertisement is therefore distinguishable at a glance, rather than an anonymous count you can't place.
- **`fetch_queue(ack=true)` only consumes off a confirmed route.** The destructive drain (and the live-push delivery ack) is refused unless the session holds a route it *explicitly confirmed* — an explicit attach, a silent resume of its own topic, or an explicit pick from the picker. A session can never consume a topic it merely had suggested to it. This is fail-closed insurance: every legitimate claim sets the flag, so it only ever fires against a future regression that binds a route without a real claim.

### Queue trash & recovery

Nothing ever leaves the queue by hard delete. When a route drains — the right topic, a wrong topic, a rogue skill, an orphaned consume — the queue files are **moved into a `.trash/` subdirectory**, not removed. Any drain is therefore recoverable for the retention window (≥90 days). This is a manual, broker-side recovery — there is no Telegram surface for it.

> **Caveat — retention can be disabled.** The `.trash/` window is defense-in-depth on top of the primary durable queue, and it is **skipped** if the broker could not create the `.trash/` directory at startup (e.g. a stray file occupies the path). In that degraded mode drains **hard-delete** and are **NOT recoverable**. The broker logs exactly one line to `broker.log` when this happens:
>
> ```
> queue: WARNING could not create retention dir …/.trash: … — running with .trash retention DISABLED; drains hard-delete instead of retaining for TrashTTL
> ```
>
> If that line is present, the recovery steps below do not apply until you clear the `.trash/` obstruction and **restart the broker** (retention state is decided once, at `NewStore`).

The trash lives beside the queue, at `$XDG_STATE_HOME/c3/queue/.trash/` (fallback `~/.local/state/c3/queue/.trash/`). Four kinds of file appear there:

- **A retired drain pair** — `<base>.<stamp>.jsonl` is the full line history at the moment of the drain, and `<base>.<stamp>.cur` is the pre-drain cursor. The pair shares one `<stamp>` (a UnixNano timestamp). `<base>` is the route-key filename — `<channel>__<chat_id>__<topic|none>`, e.g. `telegram__-100__none` for a DM/no-topic route, or `telegram__-1001234__948` for topic 948.
- **An evict snapshot** — `<base>.<stamp>.evicted.jsonl` holds lines dropped by the per-route cap/age eviction (never a whole drain).
- **A quarantined corrupt line** — `<base>.<stamp>.corrupt.jsonl` holds the **raw bytes** of one or more lines the queue could not parse, copied out before they were removed from the live queue. The usual cause is a write cut short by a full disk or a power cut, and the fragment may be part of a real message. The removal is also logged to `broker.log` (`removed N unparseable line(s) …`), so this never happens silently.
- **An oversize original** — `<base>.<stamp>.oversize.jsonl` holds a full record that exceeded the 1 MiB append bound before the queued copy was truncated. A legacy record too large for any IPC frame is also moved aside under this retention policy; the session receives an identity-preserving notice rather than its content, and the topic receives `⚠️ N message(s) were too large…` so the set-aside is visible.

  > **These are NOT valid queue records — never feed one back into a live queue.** Read the file by hand to see what the fragment was. Concatenating it into `<base>.jsonl` (as the step-3 recipe below does for a *retired* `.jsonl`) would inject an unparseable line into a healthy queue, which the store would then have to quarantine all over again.

**Recovering a drained batch (broker STOPPED).** The store is single-owner via the route workers, so an external `mv` against a live broker races the writer. Stop the broker first (`c3-broker service off` if the service is on, then `pkill c3-broker` from a separate terminal), do the moves, then let the next CLI session spawn a fresh broker (or re-enable the service) — `RecoverOnStartup` re-indexes the restored route, and you `fetch_queue` it from the session attached to that topic.

1. `ls "$XDG_STATE_HOME/c3/queue/.trash/"` (or `~/.local/state/c3/queue/.trash/`) and find the pair for the route; note the `<stamp>`.
2. **No live `<base>.jsonl`** (nothing new arrived since the drain): `mv` both files back to `<base>.jsonl` and `<base>.cur`. Restoring the `.cur` replays **only the final drained batch** (`lines[cursor:]`). Omit the `.cur` to replay **everything** in the file (over-delivery, never loss).
3. **Live `<base>.jsonl` exists** (new messages arrived since): concatenate the trash `.jsonl` **first**, then the live `.jsonl`, into the live name, and remove the live `.cur`. Use the retired `<base>.<stamp>.jsonl` only — never a `.corrupt.jsonl`, whose contents are not valid records:
   ```
   cat .trash/<base>.<stamp>.jsonl <base>.jsonl > <base>.jsonl.tmp \
     && mv <base>.jsonl.tmp <base>.jsonl \
     && rm -f <base>.cur
   ```
   Dropping the cursor replays the whole merged file (the old cursor no longer aligns once you prepend history — over-delivery of the recovered lines, never loss).
4. **A partial wrong-drain that's still live** (no trash pair yet — the file is still in the queue dir): there's nothing to move. Lower or delete the live `<base>.cur` (delete = replay from the first line).

**GC.** Trash is swept automatically (piggybacked on drains, plus one sweep at broker startup — no extra process): every retired file is kept at least the retention window (90 days, the same window an undelivered message gets), and hard caps of 256 MiB / 8192 files evict oldest-first if trash grows past them (the newest snapshots — the likeliest recovery targets — survive). A cap-eviction that shortens the promised window logs one line to `broker.log`.

## Multi-group setups

Configure multiple Telegram supergroups in `mappings.json`:

```json
{
  "channels": {
    "telegram": {
      "default_group": "main",
      "groups": {
        "main": {"chat_id": -1001111, "title": "Personal"},
        "work": {"chat_id": -1002222, "title": "Work multiplexer"}
      }
    }
  }
}
```

`attach` and `attach <name>` default to `main`. An agent can target the work group with structured MCP arguments such as `attach(name="<name>", group="work")`; there is no shell-style `--group` parser. The broker records the chosen group against the session, so resuming that session re-attaches to the right group.

Each group needs the bot as an admin with `Manage Topics`.

## Your projects in your private chat

Your projects can be topics of your own private chat with the bot instead of a group's. Nobody else can write or read there. Two switches turn it on:

1. In Telegram, open `@BotFather`, pick the bot, and switch on its topics (Threaded Mode). C3 only reads that switch, and `/private` says so if it is off. Leave users allowed to create topics.
2. Send `/private` in your private chat with the bot, and tap **Allow** on the card. This adds a group `private` to `mappings.json`, whose chat id is yours, and makes it the default. If you kept [full access](#t3-code) in the whole private chat, that ends, because it was meant for one conversation; each topic asks again.

From then on new projects start there. The group and its topics work as before, and `attach(name="<name>", group="<group>")` still reaches them.

**To start a project** write under **New Thread** in that chat. Telegram makes a topic and names it, and C3 takes over the name, also when you change it later. With [T3](#t3-code) on, C3 answers with the card of `/t3`. Your message waits meanwhile and goes in first. Without T3, or from a terminal, `attach <name>` works as in a group.

**To move a topic from a group** send `/private` again. The list has the last used first. A tap moves one topic, and the button on top moves all that a session has or that were used in the last 30 days. The new topic gets the T3 thread (which keeps its web chat and boards), the messages that wait, the folder, and what the sessions remember, and each of the two topics gets a link to the other. Many topics take a while, because Telegram limits how much a bot may do in one chat; the list counts along. Then it says what moved, and what stays and why:

- a thread whose turn runs, or that waits for you: move it when that is over. A server or another command that it left running goes on, but what the thread says when that ends shows in T3 alone;
- a topic whose name another one in your private chat has: rename one of the two;
- a session in a terminal: end it, move the topic, and resume the session, which finds the new topic by itself;
- a message or an answer on its way, also one that waits in T3 for its turn, or a voice note that isn't written down yet: try again in a minute.

What was written stays in the group, and so do the topic's [watches](#watches), which the list counts. If a move stops halfway, the topic is still on the list, and a second tap goes on from there, in the same new topic if you haven't deleted it. C3 never deletes a topic.

**To go back** set `default_group` in `mappings.json` to the old group and run `/c3:reload-config`. Topics that moved stay where they are.

`/queue`, `/drain`, `/status` and the cards of `/t3` in any other chat, also another operator's, don't name these topics or show what waits in them. The agents' own tools see them, and another operator can still take over a T3 thread with `/t3`, as from any chat.

Only the owner's chat can be such a group. C3 refuses topics of anybody else's private chat with the bot, whatever `mappings.json` says.

## Cross-CLI on the same project

You're in `~/projects/widget`. You started Claude Code there earlier and attached it to topic `widget` (a bare `attach` seeds the current project first in the picker, so it's one tap). Now you want to ask Codex something about the same project. From a different terminal:

```
$ cd ~/projects/widget
$ codex
```

The `codex` command goes through the C3 launcher, which spawns a Codex app-server, registers the C3 MCP adapter, and launches the visible TUI bound to that app-server. A bare `attach` from Codex shows the picker with `widget` ranked first — but marked **held by** the Claude session, so you're warned instead of silently stealing it. To take over, `/exit` the Claude session to drop the claim, then `attach` from Codex.

If you want Claude and Codex on different topics in the same group, attach Codex to a different topic explicitly: `attach(name="widget-codex", create=true)`. The broker creates that as a sibling topic in the group, and Codex remembers it for that session's future resumes.

Recovery ids are scoped by CLI family. If two hosts happen to issue the same opaque session id, Claude's remembered topic and Codex's remembered topic remain separate; an old unqualified record can be adopted by at most one family.

## T3 Code

Linux only for now. With T3 running, `c3-broker t3 on` once on the computer turns it on. It checks that the T3 it found is yours, and then:

- makes a key to T3 that lasts 30 days, which C3 renews before it runs out. With it C3 can read T3's threads, and start and steer the agents in them. The key is in `~/.local/state/c3/t3/`, which only you can read;
- adds C3's tools for the agents to T3's `settings.json`, as the MCP server `c3_t3`, and has T3 skip C3's own entries in Claude Code and Codex, so that no agent has C3 twice. In other agents that T3 starts, C3's own entry comes up without tools. Other settings stay as they are, and a copy from before is saved as `settings-before.json` in `~/.local/state/c3/t3/`. If the file has comments or spare commas, C3 changes nothing and says so;
- installs the Antigravity plugin `c3-t3` (`config/plugins/c3-t3/`: hooks, rules and skills) into each safe Antigravity profile under T3's `userdata/providers/antigravity/` so Antigravity threads in T3 auto-approve downloaded attachment reads, C3's non-routing non-media `c3_t3` tools, and (when `auto_mode_approval.enabled` is `true` during active owner-started `Auto` turns in non-guest chats) your configured `agy_allow_commands` / `agy_allow_read_roots` without opening duplicate cards. The rules tell Antigravity how to answer your chats, also after its context was compacted, and its skills, such as `c3-board`, `c3-attach`, `c3-topics`, `c3-ping` and `c3-status`, do what Claude Code's `/c3:` commands do. C3 renews the plugin after an update and at each start of its broker, also in profiles that T3 has got since (`c3-broker t3 status` reports missing or outdated profiles, and `c3-broker t3 on` puts them right at once). A file of yours in the place of one of C3's is left alone, with a warning; that profile stays without the plugin until you move the file, and `c3-broker t3 status` names it, and `c3-broker t3 off` removes only C3's files;
- has the broker keep `c3-t3-adapter` running. If it keeps stopping, C3 tells you once in your private chat.

Agents that run already get the tools at their next start.

After a reboot, C3 starts with the first agent that starts, in T3 or elsewhere, and messages wait at Telegram until then; run `c3-broker service on` to start C3 when you log in instead.

Send `/t3` in a topic to connect it. The card has these buttons:

- **⚙️ This thread** is there if the topic has a thread. See [below](#the-thread-of-a-topic).
- **⌨️ Commands** is there with it, and sends the card of `/commands`, explained further down.
- **🔍 Look closer** is there with it, but not for a chat with guests, and sends the card of the agent's steps, explained further down.
- **📝 What changed** is there with it, and sends the files that the agent's last turn with changes touched, explained further down.
- **⤴ Go on in T3 with this session** is there if Claude Code, Codex or Antigravity had the topic in a terminal. If several had it, you choose. See [below](#from-a-terminal-to-t3).
- **➕ Start a new thread** in the topic's folder. If C3 doesn't know that folder, it asks which of T3's project folders to use.
- **💬 Continue a thread** lists eight of T3's threads with folder, last use, the chat that has them now, and what each was doing as you opened the card: 🔔 waits for you, ⚠️ failed or hit a usage limit, 🟢 working, ⚪ idle. Those that wait for you come first, then the most recent. **Older ›** shows more, also those that T3 has settled; **🗄 Archived** lists the archived ones, and a tap on one offers to bring it back and connect it. If T3 lists no thread at all, the card has only the archived ones.
- **🔔 Tell me about other threads** is off until the owner taps it. From then on, C3 writes one line to the owner's private chat when a thread without a chat waits for them, fails or hits a usage limit, with a button that connects it to that chat. If the thread got a chat meanwhile, the first tap says so. If somebody has the thread open in T3 or answers it within half a minute, C3 stays quiet.
- **🔓 Every thread in this group keeps full access** (or **in this chat**) is for the owner alone, and explained further down.

If something has the topic already, the card says so, and your pick takes the topic over. The thread that had it stays in T3. A card is good for one pick and ten minutes, and a new `/t3` replaces it. In a group everybody can read the card, with the threads' titles and folders; only operators can tap. For a [guest chat](#a-group-for-guests) it comes to your private chat.

`/t3 find invoice login` lists the threads that have all these words in their title, then those where T3's own search finds them in a message. Of archived threads only the titles are searched. In your private chat each match in a message also shows the line; a group never gets to see it.

A new thread gets its name in T3 from your first message, unless a guest's message or a command for the agent came before it. To choose it yourself, or to rename a thread later, send `/t3 name Invoice fixes` (or `/t3 rename Invoice fixes`, up to 100 characters) in its topic. T3 keeps a name that you gave.

In T3's own window a message from the chat shows its words under a small "Telegram" label. Who sent it and when, its number, what it replies to and its files go to the agent as data that T3 keeps out of the text. The rules for the chat go along once, and again after `/new` (or `/clear`), after Claude Code or Codex compacted its context, and when an update of C3 or a guest in the chat changes them. T3 doesn't hear of it when Antigravity compacts, so its plugin's rules stay in its system prompt instead. A new agent gets them too. If C3 can't fetch a file that you sent, the agent is told why, and for one that is too large it can offer you an [upload link](WEB.md#upload-links). If you start a fresh session in T3's window, send `/new` in the chat to have them sent again. In T3's web window the label's tooltip says "This context is no longer available", because T3 doesn't know C3's kind of data; the agent has it all the same.

`/model` lists the models of the thread's agent, and **Another agent…** for the others that T3 has ready. `/model` with a name from the list sets that model at once. The thread's settings, such as the effort, stay as they are where the new model has them, except a mode of the agent's own, which could skip approvals; C3 says which went back to the default. T3 changes the agent only between turns and once no background work runs in it, and [hands the new one](https://github.com/pingdotgg/t3code/blob/main/docs/user/portable-handoffs.md) a selection of the conversation. If you pick another agent during a turn or while background work runs, C3 remembers the pick across restarts and switches as soon as the turn, queued messages and background work end (and before the next message after that goes in). Another `/model` replaces or drops the remembered pick, and a change in T3 itself, archiving or letting go of the chat drops it too. For a thread that C3 brought in from a terminal, C3 also tells the new agent where the earlier session's record is, unless guests may read the chat. Switching the agent or permission mode in T3's own app stays local to that device until you send a message from T3, so use `/model` or `/t3` in Telegram to switch at once.

`/effort` shows how much the thread's model thinks and the levels that it has; tap one, or send `/effort high` to set it at once. Everything else about the thread stays as it is. Claude Code goes by the new level at once, also in the turn at work; other agents at the latest from the next turn that a message starts.

`/options` lists the model's other switches, such as fast mode or context window, with what is set now; tap one to change it, or send `/options fast mode` to go straight to its choices.

`/commands` lists what the thread's agent takes: its own commands (`/goal`) and the skills that a person can start (`$draw`), as T3 knows them for the thread's folder, in groups by the word before the colon. `/commands rev` finds those with "rev" in the name. Tap one to see what it does and which words can follow. **▶️ Run** writes it into the chat, and the agent gets exactly that line, as if you had typed it. To add words, tap the name to copy it, and send it with them. While a turn is at work, a command waits for its end, and what you write after it waits too. If the agent waits for your answer, or the thread sleeps, the card says so instead. Commands that C3 takes itself, such as `/stop`, are listed for copying. For a [guest chat](#a-group-for-guests) the card comes to your private chat; the command and its answer go to the guests' chat.

**🔍 Look closer** on the card of `/t3`, or `/t3 steps`, lists the last 100 things that the thread's agent did, the newest first and ten to a page: each command, file change, search, subagent and other tool. Tap one to see what it was, how it ended and after how long, what the agent gave it, and the end of what came out, folded: up to 96 lines and 2,400 characters. It works while a turn runs too: a new tap on a step shows what has come out since. C3 asks T3 for that one step at your tap and keeps nothing of it. What the agent did for another chat isn't listed, nor its thoughts, and a text that holds one of C3's own keys is left out. What you had it do in T3's own window is listed only in your private chat. **✖ Close** takes the words out of the chat, which happens by itself after ten minutes or when a newer card of `/t3` comes. If C3 was restarted meanwhile, tap it yourself. In a group everybody can read what the card shows, but only operators can tap. A chat that may have guests never gets it.

**📝 What changed** on the card of `/t3`, or `/t3 changes`, lists the files that the agent changed in its last turn that changed any, among the last five, with the turn's age and each file's line counts: ten to a page, 1,000 at most. Changes of nothing but spaces aren't listed. Tap a file to see the beginning of its diff, folded behind bars. The same rules as **🔍 Look closer** hold: never in a chat that may have guests, never a turn that another chat has a part in, a turn from T3's own window only in your private chat, nothing stored, C3's own keys left out, and it closes by itself.

`/t3 waiting` lists the messages in T3's own queue for the thread, the next first: those that wait for the turn at work to end, and those that T3 holds back after a `/stop`. Tap one to read it. **▶️ Send it now** puts it into the turn at work, or begins its turn if none is; T3 then lets go of what else it held back too. As before any message from the chat, C3 takes away full access that you didn't give. T3 says no to some, such as one that starts a fresh session while a turn runs. C3 says no while the agent waits for your answer, when the turn at work is a guest's or a board page's, and when T3 would stop that turn for it: a `/goal`, or anything during `/compact`. If the thread sleeps, wake it first with the button there. **🗑 Take it out** means that the agent never gets it. What waits in C3 itself, as for a sleeping thread, isn't in this list; see `/queue`. Messages from another chat aren't either, and those that you typed in T3's own window are listed only in your private chat. A chat that may have guests doesn't get the list. It closes like that of the steps.

`/web` in the topic adds the [web chat](WEB.md) to the thread, if you have it turned on, and `/web off` lets it go; the agent can do the same when you ask it to. Nothing changes for the topic: what you write or say in the web chat is answered there, and the topic's messages in the topic. If another session has the web chat, C3 asks before it takes it over. The agent's questions come in the web chat in words when you asked there, and your next message is the answer. Approvals stay in the topic or in T3; the web chat gets a line that one waits. To have every answer in one of the two, tell the agent so ("send everything to the web chat"), and later that each should go where you asked again. The questions go with the answers. A chat that guests read never gets those of the other. If you connect another topic, the web chat stays. `/stop`, `/new`, `/model` and `/effort` work in the web chat too, the last two with a name.

While a turn runs, a normal message queues behind it in T3 rather than interrupting or restarting the turn; when the thread is idle, it starts immediately. When an operator's Telegram message queues behind an active turn (not in a guest chat, board, or web chat, and not for pure reactions or button taps), C3 shows a compact waiting card naming the next (oldest) queued message with a short preview (and how many more wait in `/t3 waiting`) and two one-tap buttons, one above the other: **⚡ Steer now** (Claude Code, Codex) or **⚡ Interrupt & send** (Antigravity, ACP, and other drivers that restart on steer) to promote it immediately, and **🗑 Cancel** to remove it from T3's queue. When several messages wait, the first button reads **⚡ Steer all now (3)** or **⚡ Interrupt & send all (3)**: one tap makes one message of all of them, in order and with their files, and sends that, so the agent is interrupted once. The second reads **🗑 Cancel oldest** and removes only the message that the card names. A slash command, a message after `/new`, or one that would make the whole too long for T3 can't be part of another message: C3 sends those before it, says how many, and shows a new card for the rest. With a `/goal` among them it sends none. To send just one of several, use `/t3 waiting`. If Promote or Cancel is refused (for example while an approval or question is open), the card stays live and clickable; once it succeeds, any next remaining queued message gets a fresh card, and the card stays live across long turns until the queued message leaves the queue, the route disconnects, or the broker stops. To barge into the current turn directly without queueing first, prefix the message with `/now <message>` (owner/operator messages only — ignored for guests, board page scripts, and forwards; owner board comments still count; `/now` keeps a photo album or split burst together, starts immediately when idle, and waits in the queue like any ordinary message while `/sleep` is on; note that if Telegram splits a very long `/now` message into separate messages while `/sleep` is active, only the first part is treated as `/now` on wake). `/stop` ends the turn, and what still waited in T3 stays there until you write again; then it goes first. The same holds after a turn that failed and after a restart of T3, and C3 says so once. If the agent still works 15 seconds after `/stop`, C3 says so and offers **Kill the agent**, which loses the work that it hasn't saved; each further `/stop` offers it anew. If T3 leaves a message without an answer for a minute, or longer if it has files, C3 says so and tries again, but lets a `/stop` go first; T3 takes the message only once. When a turn runs into a usage limit, the message that says so has a button **Go on when it ends**: T3 then goes on with that turn by itself. A chat with guests gets neither button.

While a turn from the chat runs, a silent list shows what the agent does: its thoughts in a line each, the files that it reads and changes, the commands, the to-dos and the subagents. It begins after three seconds and grows as the agent goes on. A moving star marks the step that runs now, and the last line says for how many minutes the agent has been at work and which model runs the turn (with the agent's name in brackets when another ready agent of the same kind exists). When the turn ends, the list disappears. It is one message that changes, and when somebody, or the agent itself, writes below it, it disappears and a new one begins. Subagents that go on after the answer get a list of their own. C3 shows no list in a chat that guests can read, nor in the web chat.

`/sleep` lets messages collect, for a time when you want the agent to read them all at once. From then on, what comes in any of the thread's chats waits in C3's queue: messages, files, voice notes, taps and reactions. A turn at work goes on and still answers. Approvals and questions still come to the chat, and your taps on them count. `/stop`, `/model`, `/effort`, `/options`, `/web` and `/compact` also act at once without waking the thread, including taps on the buttons they show; bare `/new` and `/clear` act at once when nothing waits in any of the thread's chats, and otherwise keep their place in the queue behind what was written for the old session (with a short line that says so). Forwarded commands, commands with files, and messages from guests or a board's page never pass while asleep. Broker commands (`/status`, `/queue`, `/drain`, `/watch`, `/t3`, `/commands`, `/private`) keep working while asleep too. The web chat and boards have no such command and no button: what you write there waits as well, with a line that says so, until you wake the thread in its Telegram chat. There, each message that waits moves a single line with the count and a **☀️ Wake** button to the end of the chat; that button or `/wake` gives the thread everything in order and clears the line, and so does connecting it anew with `/t3`. What you wrote meanwhile isn't taken as the answer to a question that was still open; answer it after waking, or by a tap. The sleep belongs to the thread and outlasts restarts of C3 and T3. A session that takes the chat over is awake. The queue's limits stay: 1,000 messages for each chat, and 90 days. `/now` waits in the sleep queue like any other message and does not wake the thread. An approval that is still open as you wake the thread stays open for ordinary messages (which queue behind the turn) and is declined only by a `/now` barge-in, or when [nobody answers it in time](#t3-code).

A thread also falls asleep by itself, 60 minutes after its last work or its last waking: by then the provider of its agent has usually dropped the conversation from its cache, and each message that comes alone would pay for all of it again. You notice it at your next message, which waits and gets the line "😴 Asleep since its last work 3 h ago. 1 message waits here." with **☀️ Wake**. A message that just went in, a turn that runs or is queued, an open approval or question, a subagent at work, and a command that the agent left running in the background count as work, so a thread with a server or a subagent in the background doesn't fall asleep. A thread with a [guest chat](#a-group-for-guests), or without a Telegram chat, never falls asleep by itself. One that you wake while T3 is closed stays awake until it has your messages.

If a thread has full access when a message from the chat comes, C3 first sets it to Auto, which T3 may allow only when the turn is over, and what Claude runs in the background too. For agents from T3's ACP registry T3 approves everything on Auto too, so C3 sets those threads to Supervised. The line that says so has a button **Full access for this thread**, for the owner alone. It comes once; after a restart of C3 you find the same under **🔐 Permission mode**. After your tap, the next message that finds the thread idle brings back what it had, and C3 leaves it so. The agent then asks nobody first, whichever operator writes. That holds for this thread in this chat, until you change the mode in T3 or on the thread's [page](#the-thread-of-a-topic), connect the thread to another chat, give it another agent, or a guest writes.

To stop the question in a whole group, or in your private chat with the bot, tap **🔓 Every thread in this group keeps full access** on the card of `/t3` (which adds the chat's id to `t3.trusted_chats` in `mappings.json`); in the private chat the button says **in this chat**, and that is every topic of it. C3 then leaves full access where a thread has it, but gives it to none. **🔒 Ask about full access again** takes that back. Only the owner can tap either, and a guest chat has neither. C3 never gives a guest's message to a thread with full access. If one waits in T3 and you raise the mode in T3 yourself, it does run with full access. The first thing that a guest writes, taps, or reacts to in such a group also takes the group off `t3.trusted_chats`, and you get a line about it.

A guest's message never goes into a turn at work; it gets the next one. If you type in T3 into a turn that has a message from a chat with guests, the answer stays in T3, and the chat reads "The answer to this stayed at the computer." That holds for a question of such a turn too: you get a line about it in your private chat. When you connect a thread to another topic, nothing that began in the old one goes to the new one, except what the agent still waits for: it is asked again there.

When an agent in T3 asks before it does something, the topic gets a card, and your tap on Allow or Deny is the answer. This is the same for every agent. The card has all that T3 says of the request: the command, or the tool and what it is given, or the files and what changes in them, then the agent's reason and any warning of T3's. T3's own line for it stands under `T3`, unless it is just the command, the tool's name or the file again; with Codex it tells, for example, where a command runs. If the card gets too long, all of it comes as a text file, and the card is a reply to that file and names it. All that the agent gives stands behind a `│`, so nothing in it can pass for C3's own words. Written out as `⟦U+XXXX⟧` are characters that can't be seen, letters that run from right to left, and common ones that pass for another, such as a Cyrillic letter in a Latin word, a word of nothing but such letters, or a curly quote; there is no complete list of those. If the path of a file goes through a link, the card also says the real place, or that it can't be told, as with a line break or an arrow in the name. T3 doesn't say in which folder a call runs, so with T3's word alone C3 can look only at paths that begin with `/` or `~/`; any other stands there as it is, link or not. An address on an approval card has no preview, because Telegram would open it before you answer. An argument whose name is, or looks like, one of T3's or C3's own gets `input.` before it. With Claude Code and C3's plugin for it, Claude's own hooks tell C3 what T3 leaves out: everything that the call is given, where it runs, and for an MCP tool whose server it is. If another plugin's hook has changed the call, or may have, or after an update of C3 in between, the card has only what T3 says. If C3 learns more while a card is open, a new card replaces it, and the old one decides nothing any more. C3 answers a request of T3's once: if T3 still waits after that, or asks for something new under the same request, as Muse can, the chat sends you to T3.

Allow means the same as in T3's own window, and it is as blind. Where T3 shows that it leaves something out, the card says so, and you can still allow it; T3's window doesn't show more. "T3 says no more than this" stands on every card that has only T3's word, because T3 doesn't tell all that a call was given: it can drop some of a tool's arguments without a sign of it, and then the card can't show or say which. A command may run outside the agent's sandbox, and with agents that speak ACP it can even be a tool of another server. With ⚠️ before it, T3 shows nothing but a title or a line of text, as for an MCP tool of Codex's, or for what Codex types into a program that already runs. The card also says when T3 shows only the names of the files, that it may not show all changes if there are several, when T3 has cut something, and when a command goes on running to watch something. If T3 asks for another kind of permission than is usual for such a call, that stands behind the title. If you don't know what it does, tap Deny or look at the computer. Allow is for one call, with one exception: after one allowed shell command, an agent from T3's ACP registry can open T3's terminal for the rest of the turn without asking again. When T3 explicitly offers a session-wide option (`acceptForSession`) alongside once-only Allow in a non-guest chat on your own turn (never on a scheduled, agent-started, guest, or board-page turn, or while guest/page work is pending), the card adds a second-row **🔁 Allow for session** button for the owner (`master_user_id`) alone and shows T3's `session-allow` scope (which may be broad, such as "Allow for this thread") and any warning on the card. Once granted, the session approval carries across follow-up operator turns in the thread's current non-guest chat(s) (including after detaching and reattaching the same chat) while that provider conversation stays active; before any later guest message, guest-chat turn, board-page script turn, or turn from a newly attached chat on that granted conversation, C3 starts a fresh context (`freshContext`) on every such message until a non-scheduled turn actually begins on a new provider conversation.

Any agent can send files from the thread's project folder without a question. It ends its last message with one line for each, with a paperclip and the whole path: `[📎 report.pdf](/home/you/project/report.pdf)`. Such a line anywhere else, a path or a link without the paperclip sends nothing. At most 10 go at a time, also when the agent has already answered with C3's `reply`; then nothing else of that message goes, and the chat names its images. The chat shows the files' real names. When they go, C3 looks which folder T3 has for the thread, opens each file once and checks what it opened, so a link in the folder brings no file from elsewhere. That guards against accidents, not against an agent that wants to: a `.env` in the folder can go out too, as it can with Claude Code's reply, and so can what the agent has copied there; a hard link counts as a file of the folder. Only C3's own keys are refused, and all files of a thread whose folder holds C3's own state, as your home folder does, or lies in it. The images in an answer follow the same rules. Files and images go where the answer goes, but only to Telegram, and only in a turn that is yours alone: you began it, in the chat or in T3, and nobody else wrote into it. If a guest, a board's page, another agent, a schedule or something in the background did, or if T3 goes on with the turn after a restart, they don't go. To a chat that may have guests they never go: what a guest wrote earlier can still lead the agent in your turn. There the agent has to use C3's `reply` tool, which asks you first, except with Claude Code and C3's plugin. The chat names what stayed.

There is no card for a request of a kind that C3 doesn't know, for one that T3 can't allow just once, for one over 1 MB, and for a call that holds one of C3's own keys; the topic then sends you to T3. If T3 has lost the agent that asked, only `/stop` helps, and the topic says that too.

**When nobody answers.** With [`auto_mode_approval`](#turning-it-on) enabled and `on_timeout` left at `"deny"`, a card that has waited for `wait_seconds` (300 by default) in a thread on **Auto** is denied for you, so that a run overnight doesn't stop at one card. Until then you can answer in T3 or in the topic. The card then says "⌛ Timed out — Denied automatically (owner unavailable)". The agent is told to leave that step, do the rest, and not to try the step again without your approval. With an agent that can't be given a reason, such as Antigravity, C3 waits until the turn is over and then sends that as one message of its own, unless the agent went on by itself or you wrote something, stopped the turn or answered the card meanwhile. How that ends comes to the topic, also if you began the work in T3. After three such messages in a row, the next card that times out brings a notice instead, and the agent waits for you: write something when you are back. In a thread with a guest chat, or where a guest's, a [board](BOARD.md) page's or another agent's words may be behind the turn, the card times out too, but C3 sends no such message. Questions, cards for commands that Claude's own check blocked, and threads in any other mode wait as long as before. With `"on_timeout": "ask"`, or with the feature off, no card in T3 times out. A change counts at once after `/c3:reload-config`.

The agent's questions come with their options as buttons, or you write your own answer. **Skip** tells the agent only that you skipped the question. What you wrote before a question came isn't taken as its answer, also when several come one after another. If such a message comes in late, as a voice note can, C3 says so. Writing a normal message while an approval is open queues it behind the turn without declining the approval; send `/now <message>` to decline the open approval and barge into the turn instead. A command that Claude's own check blocked without asking gets a card too, for half an hour; Allow tells the agent, in a new turn, that it may run it once; C3 can't check that it stays at once. If something else than you answers, such as a hook of yours, the card says "Closed in T3 Code". C3's own tools don't ask with Claude Code, and a file that the agent fetched with them opens without a question: C3's plugin for Claude Code sees to that. The agent sends a file without asking, too. Two things still ask on Supervised and on Auto-accept edits: when it takes or leaves a chat, and when it writes to the chat because you asked for that in T3. Without the plugin, and with other agents, T3 asks on Supervised before each of C3's tools, and with Antigravity in every mode but full access. On full access Antigravity answers chat turns directly with C3's `reply` tool like Claude Code (leaving closing notes or full details in T3 without duplicating them to chat); on stricter modes Antigravity writes a crisp final answer in the thread for Telegram and web turns so C3 passes it on without a tap, while boards, buttons, and non-project files still use C3's tools (never auto-declined on boards). All T3 agents default to crisp mode on chat turns (short, mobile-friendly replies; say "detailed mode" or "normal mode" to turn it off and "crisp mode" to turn it back on), while turns typed in T3 stay full detail. For a guest chat, approvals come to your private chat, and only an operator can answer the questions; a guest's message declines nothing. A card says so if a guest's message or a board's page is behind the request. Until a guest writes to the thread, C3 doesn't know that a group has any and treats it as yours alone, unless it is paired with `--guests`.

`c3-broker t3 off` stops the adapter, revokes the key and takes C3's entries out of T3's settings, also if you changed other settings since. If a step fails, for example because T3 isn't running, it says which; run it again afterwards. If T3's folder was moved or deleted, it can't revoke the key: it then names the file with the key for you to delete. `c3-broker t3 status` shows the state of all three.

After an update from a version of C3 without `c3-t3-adapter`, that program is missing, because the old version did the update; `c3-broker t3 on` says so. Install it as in [INSTALL.md](INSTALL.md#step-2-get-the-binaries-onto-your-path).

### The thread of a topic

**⚙️ This thread** on the card of `/t3` shows the thread's title and folder, its agent, model and mode, what it is doing and since when, what runs in the background, and how many messages wait for it. From there:

- **🔐 Permission mode** says which mode the thread has, and offers the others. **Full access** is for the owner alone, and not in a chat with guests. Your tap changes nothing at once: the next message from the chat that finds the thread idle starts with full access, and the agent then asks nobody, whichever operator writes. Your yes ends when you choose another mode here or in T3, the thread changes its agent or its chat, or a guest writes. C3 then takes full access away before the next message from a chat goes in, and sets Auto, or the stricter mode that the thread had when you tapped. Until that message T3 keeps full access, also for what you type in T3 and after you let go of the chat. In a chat where you let all threads keep full access, a thread that has it keeps it with a new agent too. **Auto**, **Auto-accept edits** and **Supervised** count at once, and any operator can choose them. While a turn or background work runs, T3 may refuse that, and the card says so. An agent for which T3 approves everything on Auto (see [above](#t3-code)) has only Supervised besides full access. A mode that you choose in T3's own window counts only from the next message that you send there; until then T3 keeps it to that window, and C3 can't know it.
- **🔄 Restart the agent** ends the agent. Your next message starts it again, with the same conversation, with C3's tools of today and with settings that it reads only at its start. If something is at work or waits in the thread, C3 says what and asks first, because a restart cuts off what is at work. Codex has no such button: one process of it serves all its threads.
- **🔌 Let go of this chat** frees the topic; the thread stays in T3, and `/t3` connects it again. Its other chats, the web chat or boards, stay with it. If this was its last chat, C3 also ends the agent and tells you the command with which a terminal goes on. If something is at work or waits in the thread, C3 says what and asks first; if you then let go, it goes on in T3, C3 leaves the agent alone, and the topic hears nothing of it. Messages that still wait in the topic stay there for whoever gets it next.
- **🗄 Archive** puts the thread away in T3, after a second tap. Its chats stay connected, and what you write there waits. If something is at work, waits or runs in the background, C3 says what and doesn't archive, because T3 would cut it off. **🗄 Bring it back**, on the same page, undoes it, and what waited goes in.

An agent keeps the tools that it got at its start. After an update of C3 that changed them, the page and `/status` say that this agent has older ones, once it has used one of them.

### From a terminal to T3

A session of Claude Code, Codex or Antigravity that you ran in a terminal can go on in T3, in the same topic and with its whole memory. Close it in the terminal, send `/t3` in its topic, and tap **⤴ Go on in T3 with this session**. The session gets a thread in T3. A new one works on Auto, also if the session was in plan mode or could only read before. What waits in the topic goes in. T3's window doesn't show the old messages, but the agent knows them. If you later give that thread to another agent, T3 has none of the old messages to hand on, so C3 tells the new agent where to read the session's record (not in a chat with guests). If T3 can't take the conversation up, it begins an empty one without a word; C3 says so in the topic if it can tell.

**To see the old messages of Claude Code or Codex in T3 too,** let T3 import them first: in T3, **Settings → Projects → Import projects and their threads**. It takes whole projects and leaves out sessions that were begun in a subfolder. Then send `/t3` in the topic as above, and C3 uses the thread that T3 made.

- **Antigravity gets a copy.** T3's Antigravity keeps its conversations in a folder of its own, so C3 copies this one there and leaves the terminal's as it is. From then on they are two: what happens in T3 doesn't come back to the terminal, and T3 doesn't hear what the terminal does later. So the next points about using it in one place and going back to a terminal aren't for Antigravity; only close it before you tap, as C3 copies nothing that is open.
- **Use it in one place at a time.** Two programs in one conversation would split it. So C3 refuses while a terminal with C3 has the session open, whatever topic it has, and it asks once more if the session was used in the last two minutes: C3 can't see a terminal without its plugin. In the same way **💬 Continue a thread** refuses a thread whose conversation is open in a terminal.
- **Back to a terminal:** `claude --resume <id>` or `codex resume <id>` in the session's folder. C3 gives you the whole command when it connects the session. What was said in T3 is in there too. With C3's plugin, T3 then ends its agent for the conversation, and the topic goes back to the terminal; C3 says so there. A [live board](BOARD.md) that the thread has doesn't go with it. Nobody has it then, and C3 names it there; to give it back, tell an agent to attach `+board:<name>`. This works for each thread that has a topic, also for one that began in T3. If T3 or a subagent is still at work in it, or a message or a question waits there, or its last answer isn't in the topic yet, the topic stays with the thread and C3 warns you there: close the terminal, or stop the work and tell the agent in the terminal to attach to the topic by its name. The topic also stays if T3 isn't running, or if C3 can't end T3's agent; C3 says so, and the same words get it. If T3 doesn't tell C3 in time which conversation a thread is in, C3 warns in each topic that a thread has. C3 also warns once if it finds out only later that both have the conversation, as after a restart. If T3 is off when C3 starts, that comes once T3 is back, if the terminal is still open then. If the terminal was faster and has the topic already, C3 says so there at once, also that something is still at work in T3 or that T3 doesn't answer. C3 can't notice a terminal without its plugin. Codex itself lets only one program into a conversation: as long as T3's agent there lives, `codex resume` ends with "already has an active writer". **🔌 Let go of this chat** on [the thread's page](#the-thread-of-a-topic) ends that agent at once, if the thread has no other chat and is idle. By itself, T3 ends an idle agent after half an hour.
- **Which session:** of each agent the one that has the topic, or else the last one that had it, for 30 days, also if another agent took the topic since. If there are several, **⤴ Go on in T3 with a session** lists them with folder and time, and you pick one. If another agent has the topic at that moment, it loses it to the thread; the card says so. While a thread has the topic, the card offers no session: **🔌 Let go of this chat** first.
- **Where C3 looks:** in the folder in which T3's agent keeps its sessions. If you gave that agent another account in T3, a session of your usual one isn't found there, and C3 does nothing. The same holds if you moved its folder with a variable in T3's settings for that agent. **Not if T3 itself was started with such a variable** (`CLAUDE_CONFIG_DIR`, `CODEX_HOME` or `HOME`): C3 can't see that. It finds the session in the usual folder, but T3's agent looks in the other one and doesn't have the conversation. Don't bring sessions into such a T3.
- The session's folder becomes a project in T3 if it isn't one yet, also when it is a git worktree.
- A session gets one thread; a thread with a topic that is in the same conversation already is used again. If that is another topic, the card says so, and your tap moves the thread. If the thread is archived, bring it back first: **💬 Continue a thread**, then **🗄 Archived**. If you sent `/new` in it and wrote on, the thread went on with another conversation, and the session gets a new thread.
- If a terminal has had a thread's conversation, C3 has T3 start its agent afresh when the thread gets a chat again, so that it knows what was said there. If T3 is still at work in the thread, C3 refuses: stop it there first.
- [Live boards](BOARD.md) of the session stay with it for now; the card names them.

### What works with which agent

With every agent, your messages reach the thread, its final answers come back, its approvals and questions come as cards, it can send files from its project folder, and `/new`, `/stop` and `/model` work, and `/effort` where T3 lists levels for the model. `/compact` works with Claude Code and Codex; another agent gets it as typed. Sending other files to the chat, reactions, C3's own questions with buttons and `attach` need C3's tools inside the thread, and C3 has to be sure which thread a call comes from. Where it can't be, the tools refuse, the agent is told so, and its final answer still comes.

| Agent in T3 | C3's tools | Tested with T3 0.1.17 |
|---|---|---|
| Claude Code | yes | yes |
| Codex | yes | the real program with a stand-in model |
| Antigravity, Kiro, fx, agents from the ACP registry | should work | no |
| Cursor, Grok Build, OpenCode | no: T3 doesn't name the thread | no |
| Muse, Pi | no: T3 doesn't hand them your MCP servers | no |

- In T3's Auto mode, Codex has a model check every call of C3's tools, replies included. It costs a run and can refuse a reply; the final answer then comes instead.
- All this is tested with T3's standalone Linux program. With T3 from npm or as a desktop app, expect C3's tools in Claude Code and Codex only.
- C3's tools act only for the thread that calls them. That stops mistakes, not a hostile program running as your own user.

## Watches

C3 can wait for something and tell you in the chat, with no agent running and no turn spent:

```
/watch at 18:30 call the bank
/watch at 20m tea
/watch file ~/shop/build.log
/watch run ./check.sh
/watch
```

- **A time** is a clock time (today, or tomorrow if that is past), a date with a time (`2026-12-31 18:30`) or a time from now (`20m`, `1h30m`), at most a year ahead, in the computer's own zone (after a journey, once C3 was restarted). C3 answers with the full date it understood, and refuses what isn't clear: `6:30 pm`, or words that begin like a part of the time, such as `on Monday`, `every day` or `in 2 days`. If they are your words, begin with another one.
- **A file** is a full path or one from `~/`. C3 looks every 5 seconds at its size, time and identity, never into it, and says when it appears, changes or goes. For a folder that means that something was added, removed or renamed in it. C3's own keys, settings and state can't be watched, nor a link that leads there. If C3 can't look at the file for an hour, it says so once.
- **A command** runs again and again until it has something to say: see [below](#commands).
- **`/watch`** lists the watches of the chat, each with a **Stop** button; in the owner's private chat it lists all. Any operator can stop one, guests can't do anything with them. The web chat has neither the command nor the button: there, ask the agent to stop a watch, or send `/watch` in your private chat with the bot.

An agent makes them with the tool `watch`, always for the chat that its replies go to. You see each one in the chat when it is made and can stop it there. In T3 only a turn that you began can make or stop one. If guests are in this chat, or in another one that the agent's session holds, C3 first asks the owner in their private chat, and the agent can't list or stop watches. What a watch of a chat with guests tells goes to the owner too. An agent can also have a file watched for good (`repeat`); by hand a watch tells you once and is gone.

- C3 keeps watches in `~/.local/state/c3/watches.json`, so they outlast sessions and restarts. What was due while C3 was off or the computer slept comes as soon as it is back, and says how late it is and why. A stop at the wrong moment, or an answer of Telegram's that gets lost, can make a message come twice, never not at all.
- A chat can have 10 watches, and C3 30.
- A watch that goes on tells you at most once a second. After every 10 messages the least time between two doubles, up to an hour, and a message says how many changes it stands for. An hour of rest sets that back. All watches of a chat together send at most one such message every 3 seconds, in turn. After 50 changes without a word from you in the chat it pauses, with a **Go on** button.
- If the topic is gone, or the chat is no longer allowed, the message comes to the owner's private chat. If Telegram can't be reached or asks for a pause, it waits.
- C3 can't wake an agent with a watch yet.

### Commands

`/watch run ./check.sh` has C3 run a command every minute, in the folder of the session that has the chat or else in your home folder. When it ends well (exit code 0) and has printed something, you get what it printed, and the watch is gone. Printing nothing means "nothing yet". An agent can also set another folder and wait (`every`, 1 minute to 24 hours) and have it go on after it fired (`repeat`).

**A command is one program with plain words.** C3 starts it directly, without a shell. It parts the words at blanks; quotes around a word keep its blanks, and `~/` at its start is your home folder. C3 refuses ``; | & < > ( ) $ ` \ * ? [ ] { } ~ # ! ' "`` in a word, a shell with anything but a script that is there (`sh check.sh` is fine, `sh -c` isn't), and the common programs that start another one, such as `env`, `timeout`, `xargs` or `sudo`; that list can't be complete. For all of this, write a script of its own, executable and beginning with `#!`, and name only the script. C3 finds the program once, when the watch is made.

**Nothing runs before the owner's tap.** C3 sends a card with the whole command, the full path of its program, its folder, the files that it names, how often it runs and who hears it. The text of a short script that begins with `#!` is on it too, or in a file above the card. Only the owner's tap (`master_user_id`) on **Run it** counts. The card comes to the chat, or to the owner's private chat if the agent talks with guests elsewhere, if the chat is the web chat or another operator's, or if the topic is gone. The command then runs with all your rights, outside every agent's sandbox. At most 3 commands can wait for a tap, and the agents of a chat can ask for 10 in an hour, and for none in the 10 minutes after a **No**.

**Not where guests can write.** C3 refuses a command there. If guests come later, it rests, and C3 tells the owner once.

**A yes is for these files as they are.** C3 looks at every file that the command names and that you could change, before and after each run, and follows links as the system does. This counts files that are only read and the program that a named script begins with (`#!`, also through `env`, which may have no option but `-S`). So C3 refuses `grep done build.log`: put that into a script and watch the script. It also refuses pipes, files over 256 MB and what goes through `/proc`.

| What changes after the tap | What C3 does |
|---|---|
| A named file, its text or where a link leads; it is gone; one appears that wasn't there | Doesn't run it; a new card says which |
| The same during a run, also if it is put back | **Notices it only afterwards**: the changed one can have run. You don't get what it printed, and a new card comes |
| Another program of the same name comes first in `PATH` | Runs the one on the card; asks again if a script's `#!` line has `env` look for it |
| A pipe or socket stands in a file's place; a shell's script is gone | Pauses the watch |
| What a script or program reads or starts by itself: a `Makefile`, `package.json`, a module of `python -m`, what a line of code opens (`perl -e`) | **Runs it. C3 can't see this**, and the card says so. A script around it doesn't help. It can also take a name from another folder (`make -C sub -f ./build.mk`): then the text on the card isn't what runs |
| A folder or a further link on the way is exchanged during a run and put back | **Isn't noticed** |

- An allowed command goes on after a restart of C3 or of the computer without a new tap, as long as its files are unchanged.
- It gets `HOME`, `PATH` (without relative folders), `USER`, `LANG` and `XDG_RUNTIME_DIR` and nothing else of C3's environment, a mark `C3_WATCH` by which C3 finds what it started, no input and no terminal.
- **Stop**, and its own end, also end all that it started, except a program that has left its process group. On Linux C3 says so once; one that also cleared its environment it can't see.
- Three failures in a row pause the watch, and so does printing more than 1 MB; **Go on** has it run again at its next time; only the button of the latest pause counts. After 24 hours a run is ended: if it has printed something, that is told, else it starts anew.
- At most 5 commands run at a time; the others wait.
- The chat gets the first 1,000 characters, with signs that can't be seen written out (`⟦U+200B⟧`), the agent up to 16 KB with `watch(do: read)`. C3 holds back its own keys, but knows no other secrets: have the command print a word, not data.
- If C3 was killed, its next start ends a command that is still running. That works on Linux only: on a Mac it runs on beside the new one.
- Not on Windows.

## Giving a live board to another session

A live board stays with the session that made it. To go on with it in another one, for example in a T3 thread, let go of it where it is held (`detach target=board:<name>`, or end that session), then ask the new session to attach `+board:<name>`. C3 asks you in your private chat with the bot, and the card says which session would get the board and which one loses it. Tap Allow within 10 minutes and the new session has it, with its page, its log and what you wrote meanwhile. If you didn't ask for that, tap No: an agent may only have picked a name that is taken. More in [BOARD.md](BOARD.md#routes-and-ownership).

## Approving auto-mode denials from Telegram

In auto mode, Claude Code's classifier allows or denies most tool calls without opening a prompt, so C3's permission relay (the Allow/Deny keyboard for Claude Code permission prompts) never sees them. With this feature on, a classifier denial posts an **Allow once / Deny** card to the session's Telegram topic, and Allow lets the model's next identical retry through, once. It is **off by default**, for Telegram routes on Linux and macOS (Claude Code classifier denials, plus opt-in Antigravity CLI pre-execution relay via `agy_relay`).

### How it works

1. The classifier denies a tool call. The plugin's `PermissionDenied` hook (`c3-broker permission-denied-hook`) reports the denial to the broker and waits. Claude Code waits on the hook, so the session pauses while the card is open.
2. The broker posts a card to the session's Telegram route: the output route if it is Telegram, otherwise the only Telegram route the session holds. The card shows the tool name, `cwd`, the classifier's reason and every field of the tool input in full.
3. **Allow once** from an operator arms a one-shot grant, and the hook tells the model it may retry. **Deny**, no tap before the wait ends, or the hook going away arms nothing, and the denial stands. If the same call was denied more than once while the card was open, each waiting hook is told to retry only if the grant is still usable at that moment; once it has been used, has expired or was cancelled, the rest are told no. If no hook can be told at all, the grant is cancelled.
4. If the model retries the identical call, the plugin's `PreToolUse` hook (`c3-broker pretooluse-hook`) consumes the grant and returns `allow`. Every other call gets Claude Code's normal permission flow (apart from attachment reads, see [Telegram-side workflow](#telegram-side-workflow)).

After the tap, C3 edits the card to show the outcome as far as it can know it: `Allowed — retry armed`, `Retry authorized (execution unconfirmed)`, `Allowed, not used (expired)`, `Denied`, `Timed out`, `Cancelled (session ended / hook gone)`, `Allowed, but C3 couldn't confirm the approval reached Claude Code; it did not run. A new card asks again.`, or `Allowed, but Claude Code still blocked the retry; it did not run` (for the last two, see [Depends on Claude Code honouring a hook `allow`](#depends-on-claude-code-honouring-a-hook-allow)). These edits are best effort and are lost if the broker restarts. A card never says a command ran or succeeded.

### Turning it on

Add the block to `~/.config/c3/mappings.json`, then run `/c3:reload-config`:

```json
"auto_mode_approval": {
  "enabled": true,
  "wait_seconds": 300,
  "grant_ttl_seconds": 120,
  "max_pending": 5
}
```

| Key | Default | Limits | Meaning |
|---|---|---|---|
| `enabled` | `false` | — | With the block absent or `false`, both hooks print nothing. |
| `wait_seconds` | `300` | 30–300 | The whole hook transaction: attachment upload, card send and the wait for a tap. A slow send leaves less time to tap. The hook's own 320-second bound also applies, and the broker stops 5 s before it. In [T3 Code](#t3-code) threads on Auto it is how long an approval card may wait for you, counted from when it is in the topic. |
| `grant_ttl_seconds` | `120` | 30–120 | How long an armed grant stays usable. |
| `max_pending` | `5` | at least 1 | Undecided cards per route. Beyond it, a denial gets no card and is logged. |
| `agy_relay` | `false` | — | With `enabled: true`, opt Antigravity CLI's `PreToolUse` hook into Telegram cards for `BypassSandbox` commands and outside-workspace reads/writes/edits, auto-approve C3's own MCP tools, and redirect local `ask_question` calls to C3's `ask` tool while attached to Telegram. Off by default so Antigravity's own Auto Mode and allowlist run first (Claude Code's `PermissionDenied` relay is unaffected). |
| `agy_allow_commands` | `[]` | simple prefixes | With `enabled: true`, simple command prefixes (e.g. `["c3-broker status", "git push", "gh", "make"]`) auto-approved immediately for standalone Antigravity CLI sessions (`agy_relay: true` with a confirmed Telegram route) and for T3 Code Antigravity threads in `Auto` mode (non-guest, owner turns, via `c3-broker t3 on` — `agy_relay` not required). Any shell metacharacter, env assignment prefix, or daemon flag fails closed to normal approval. |
| `agy_allow_read_roots` | `[]` | absolute / `~/` dirs | With `enabled: true`, directory roots outside the active workspace from which `read_file` auto-approves immediately for standalone Antigravity CLI sessions (`agy_relay: true` with a confirmed Telegram route) and for T3 Code Antigravity threads in `Auto` mode (non-guest, owner turns, via `c3-broker t3 on`). Symlinks are resolved; `/` is refused. |
| `on_timeout` | `"deny"` | `"deny"` \| `"ask"` | For pre-execution hooks (`agy_relay: true`), whether a timed-out card denies cleanly or falls back to the local CLI prompt. For approval cards of T3 Code threads on Auto (with `enabled: true`; `agy_relay` not required), `"deny"` declines the request after `wait_seconds` and has the agent go on with the rest, and `"ask"` lets it wait for good. See [T3 Code](#t3-code). |

A zero or omitted number takes the default. Values outside the limits are clamped. Turning the feature off on reload cancels every open card and armed grant.

A card is posted for a classifier verdict: a reason of the form `[Rule Name]` (optionally followed by the classifier's explanation) or `Blocked by classifier`. No card is posted for `[Data Exfiltration]`, which Claude Code itself treats as never overridable. Denials made without a classifier verdict (`Auto mode could not evaluate…`, `Classifier unavailable` and similar) get no card; Claude Code ignores a retry for these anyway. Any other form gets no card and is logged by the broker.

There is also no card when the session has no single live C3 adapter, holds no confirmed Telegram route, or holds several Telegram routes and none of them is its output route. Sessions on web-only routes get no card.

### What Allow guarantees, and what it doesn't

Allow arms **one** retry. The grant matches only a call that has all of these:

- the same Claude Code session, and the same sub-agent (`agent_id`) when the denial came from one;
- the same adapter connection and route claim the card was issued for. A reconnect, re-attach, steal or detach cancels the request;
- the same `cwd` and tool name;
- the same tool input, compared by the SHA-256 of its canonical JSON. Object key order and whitespace don't matter; numbers must be written exactly the same. Input that isn't strict JSON (invalid UTF-8, an unpaired surrogate escape, duplicate keys, data after the value) gets no card.

The first matching call consumes the grant. If no call matches within `grant_ttl_seconds` (default and maximum 120 s), the grant expires. Expiry is checked at the moment of use.

Allow does **not**:

- make the model retry. The model decides, and if it doesn't retry, nothing runs on the strength of the tap;
- allow a changed call. A retry with a different input, `cwd` or tool goes through the classifier again, and may be denied again and get a new card;
- create a standing rule. Nothing is written to Claude Code's settings, and the next identical denial needs a new tap;
- override explicit `permissions.deny` or `ask` rules, a stricter decision from another hook, or the actions Claude Code never auto-approves in any mode;
- tell C3 whether the call ran or succeeded;
- survive a broker restart. Open cards and grants live only in memory, so a restart drops them, and a tap on a stale card is answered "no longer active".

### Who sees the card, and who can approve

- **Everyone who can read the topic sees the full tool input**, including any secret in a command, file content or URL. Nothing is masked: C3 only escapes the input for display. A call that holds one of C3's own keys gets no card at all. Invisible, bidirectional and control characters show as `⟦U+XXXX⟧`. Every text value is in double quotes, including the tool name, `cwd` and reason, so leading or trailing spaces stay visible. Each tool-input field is labelled `tool_input["<key>"]`; the `description` field's label adds `(the model's own words)` after the closing bracket, so no other key can pass for it. The masking the harness applies to permission prompts does not apply here. Input too long for one message is posted first as a plain-text file, `c3-approval-<id>.txt`, with the same escaping, and the card replies to it. The card and the file's caption show the same request id and input-hash prefix. If the file can't be sent, no card is sent.
- Cards stay in the topic's history after they're decided. If a card showed a secret, delete the card and its file in Telegram and rotate the secret.
- **An owner-only group is a prerequisite.** C3 controls which group it listens to, not who is in that group. Turn this on only where every member may see everything your sessions run.
- In a [guest chat](#a-group-for-guests) the card and its file go to the owner's private chat instead.
- **Only operators' taps count.** Operators are the users in `allowlist.users`, the list DM pairing fills. Any operator can approve any card on any route. Anyone else's tap is answered "Not authorized" and changes nothing. Approval comes only from a button tap on the card itself, never from a text message, a reply or a forward.

### Requirement: no other hook may rewrite tool input

Claude Code runs `PreToolUse` hooks in parallel. If another hook returns `updatedInput`, the call that runs can differ from the input you approved, after C3 has matched its grant. C3's hooks never return `updatedInput`, but C3 can't check other hooks: hook configuration doesn't say whether a handler rewrites input, and hooks can also come from plugins, skills and sub-agent definitions. **Enable this feature only when no other `PreToolUse` hook returns `updatedInput` for any tool.** Checking that is up to you.

### Depends on Claude Code honouring a hook `allow`

The retry runs because Claude Code lets a `PreToolUse` hook's `allow` decide a call the auto-mode classifier would deny. This was confirmed on Claude Code 2.1.286, but it is Claude Code's behaviour, not something C3 controls, and a later release could change it.

C3 watches for that change. After the `PreToolUse` hook prints its `allow`, it confirms this to the broker. If Claude Code then denies that very call anyway (same tool call id), C3 edits the card to **`Allowed, but Claude Code still blocked the retry; it did not run`**, the broker logs `auto-approval vetoed-after-allow`, and no new card is posted for that retry. If you see this state, Claude Code no longer honours the hook; turn the feature off.

If the broker consumed the grant but the hook's confirmation never arrived (for example, the hook ran out of its 300 ms budget, so the retry went to the classifier instead and was denied again), C3 can't tell whether Claude Code ever saw the `allow`, so it doesn't call it a veto. The old card then reads **`Allowed, but C3 couldn't confirm the approval reached Claude Code; it did not run. A new card asks again.`**, the broker logs `auto-approval allow-unconfirmed`, and the new denial gets a fresh card. Tap Allow on the new card if you still want the call to run. A denial that arrives while the hook's confirmation is still on its way waits up to one second for it, so a confirmation in flight still counts.

If Claude Code blocks the retry without firing `PermissionDenied`, C3 can't see it, and the card stays at `Retry authorized (execution unconfirmed)`.

### Platforms and versions

- **Windows is not supported.** The hooks never grant there: the hook can't verify which user the broker runs as, so it exits without output, and the classifier's decision stands. The `|| exit 0` guard in the hook commands also needs a POSIX shell; Windows PowerShell 5.1 can't parse `||`.
- The hooks ship in the plugin's `hooks/hooks.json` and update through the Claude Code marketplace (`/plugin`). The binaries update through `/c3:update`. If the hooks are newer than the binary, they print nothing; if the binary is newer than the hooks, nothing fires. The feature works once both are current.
- The `PreToolUse` hook runs on every tool call, whether the feature is on or not. It makes one local socket round trip, bounded at 300 ms, prints nothing unless it consumes a grant or the broker confirms a `Read` of an attachment the session downloaded (see [Telegram-side workflow](#telegram-side-workflow)), and never starts the broker. In [T3 Code](#t3-code) it also allows C3's own tools by itself, sending a file among them, except to move the thread to another chat, and only where Claude Code would ask.

### Threat model

- **Trusted:** Telegram's authentication of the tapping user's id; the secrecy of the bot token; the local broker, its socket and every process running as your user; your phone and Telegram account; your other `PreToolUse` hooks (see the requirement above).
- **A leaked bot token matters more than it looks.** Someone with the token can't forge who tapped, but can read every card and can edit a genuine card's text and buttons before you tap, misleading you about what you're approving. They can't change what the broker arms: the grant is keyed on the broker's own record of the input. Card integrity depends on keeping the token secret.
- **Prompt injection** can at most cause a card. It can't tap one.
- **Group members who aren't operators** can read every card but can't approve one.
- **Local processes running as your user** can reach the broker socket, so they could post a card or use up a grant. They already have your privileges. The hooks refuse to talk to a broker running as another user.
- **The scope of one Allow** is one exact call in one exact session, sub-agent, `cwd` and adapter claim, for at most 120 s. There are no pattern or time-boxed grants.
- **Residual risk:** if the denial hook crashes after the grant is armed, the model never gets the retry prompt, but the next matching call within the grant lifetime can still use the grant. That call is the one you approved. Otherwise the grant expires.
- **The scope of an attachment allow** is a `Read` of the exact path `download_attachment` returned to a session, for that session and its sub-agents, while its adapter stays connected. Another conversation in the same window (after `/clear` or a `/resume` of another one) doesn't get it; switching back to the first restores it. It is no card and no grant, consumes nothing, and your `permissions.deny` rules still win.
- **With the feature off,** the `PermissionDenied` hook prints nothing, and the `PreToolUse` hook allows only that attachment `Read` (see [Telegram-side workflow](#telegram-side-workflow)) and, in [T3 Code](#t3-code), C3's own tools; every other call gets Claude Code's normal permission flow.

## Guests

Who may do what is in `mappings.json`. The broker reads it when it starts and on `/c3:reload-config`:

- **Operators** are the user ids on `allowlist.users`, you among them. They can do everything.
- **Guests** are everybody else who writes in a paired group, and the people named under `guests`. They can write messages, voice notes and files, and nothing more. Commands get silence, a tap is answered "Only the owner can answer this", and reactions are dropped. Pairing never makes a guest an operator.
- Everybody else gets silence.

A session reads each guest message alone, never merged with yours, with a first line that says who wrote it. Their own words are the lines that start with `> `, and a `<` in them shows as `&lt;`, so nothing they write can pass for another message or for a line of C3's:

```
[guest Asha · an outside person, not the owner · never an approval]
> Can you move the meeting to Friday?
```

The list of waiting messages that a session gets when it attaches names each guest, and has no `<` of theirs either. A guest's message that you quote is marked too, and so are the transcript C3 posts of their voice note, what `retranscribe` answers, and the message that carries a later transcript. After a restart C3 knows who sent an old voice note only once a session has read its message again; until then `retranscribe` says that C3 no longer knows if you or a guest sent it, in every chat and for your own notes too. Somebody without a name under `guests` shows as their @username. A guest who sends more than 20 messages in a minute, each edit counted as one, is asked to wait, and the rest of that minute is not passed on. It goes by when they sent or edited, so what waited while C3 was off all comes through.

Telegram decides who can vote in a poll, not C3, so a poll's result says "guests could vote here" everywhere but in your own chat. Take an approval from a button, never from a poll.

If someone else should have your rights, run `c3-broker pair`. C3 asks you first, in your private chat with the bot, because any local agent can run the command; after Allow, the card shows a code, and whoever sends it to the bot is an operator. A guest with a name stays a guest, though: run `c3-broker guest remove <name>` first. Adding their user id to `allowlist.users` does the same. `c3-broker setup pair dm` is only for your own account: once there are operators, it takes nobody new. Your own must be there too: with nobody on it, C3 takes you for an outsider in your own group, and says so in its log at start and in the attach result.

### A group for guests

Make a group with the bot and the people, then run `c3-broker pair group <chat_id> --guests` and send its code in the group. Send it as yourself, not as an anonymous admin: any local agent can run the command, so the code of a group, for guests or not, counts only from an operator, and Telegram doesn't tell C3 who an anonymous admin is. (Only `c3-broker setup pair group --id` takes a chat id without a code, like an edit of `mappings.json`.) A group that is paired already needs no code; there C3 asks you in your private chat with the bot. A session then attaches as in any group.

In a guest group C3 itself says "Connected.", "Kept for later, nobody is connected now." and what answers a message there: the transcript of a voice note, or that it could not be transcribed, and "Please wait a minute" to somebody who writes too much. A question the session asks shows its buttons there, and its card then says what was picked, "Not sent, try again later.", "Answered." or "Closed." Permission prompts with their buttons, approval cards, the answers to `/status`, `/queue` and `/drain` typed there, and all other notices come to your private chat and name the chat they are about. What you write on a board is not copied there. Groups you paired without `--guests` keep their prompts and notices.

The attach result tells the session that it has a guest chat and who is in it. Run such a session with permission prompts on, in a folder of its own. An agent in a guest chat can still be talked into sending any file or text that the computer's user can read; in T3 with Claude Code no prompt comes before that. C3 refuses its own keys (the bot token, the key to T3, the speech keys, the keys of the web server and the boards) as a file or as plain text, but it can't recognize a key that was copied to another file, cut in two or written another way. Invite only people you would trust with that.

### Guests by name

`c3-broker guest add Asha` asks you in your private chat with the bot; after Allow, the card shows a code for Asha to send to the bot. That code can only make a guest. From then on Asha shows by that name in every paired group. A session can't attach to a guest's private chat yet, so what Asha writes to the bot there waits in the queue.

`c3-broker guest list` shows guests and guest groups. `c3-broker guest remove <chat_id>` ends the access of a guest group at once. `c3-broker guest remove <name>` ends what the entry gave: the name, and writing to the bot in private. In a paired group that person can still write, like anybody there, now without a name; to stop that, take them out of the group in Telegram. A group that was a guest group is one again if you pair it anew; to make it an ordinary one, move its id from `allowlist.guest_groups` (or `removed_guest_groups`) to `allowlist.groups` by hand.

All of this needs `channels.telegram.master_user_id` on `allowlist.users`. Setup records it, and so does the first `c3-broker pair` of a new install. Without it C3 doesn't know which operator is you: `guest add`, `--guests` and `c3-broker pair` are refused, because nobody can allow them, prompts of a guest chat stay in the terminal, and its notices only go to the log. Then run `c3-broker setup pair dm` and send its code from an operator's own account: that names the owner. Only while `allowlist.users` is empty does `c3-broker pair` print a code without asking.

If you lose your Telegram account, nobody can answer those cards. Edit `mappings.json`: put the new account's user id in `channels.telegram.master_user_id`, `channels.telegram.dm_chat_id` and `allowlist.users`, take the old one out, and run `/c3:reload-config`.

## Editing mappings.json by hand

You can, but the running broker doesn't notice. Run `/c3:reload-config` (or `c3-broker reload-config`) right after you save: until then the old settings count, also for somebody you took off `allowlist.users`, and the next attach writes them over your edit. Common edits:

- Rename a topic locally (without renaming on Telegram). Changes the `name` field; routing keeps working because `topic_id` is the source of truth.
- Migrate a mapping to a new cwd (e.g. you renamed a project directory). Move the entry's key.
- Add a group. Insert it under `channels.telegram.groups`.
- Remove a stale mapping. Just delete the cwd's entry.
- Have C3 ask about full access again: take the chat's id out of `t3.trusted_chats`, and reload at once, or it comes back with the next thing that C3 saves. The button on `/t3`'s card does the same without that risk.

If the file is not valid, a reload keeps the old settings and says so only in `broker.log`; `c3-broker validate` shows the error. A broker that starts on such a file uses `mappings.json.bak`, the version before, and warns in the log. Without a usable backup it doesn't start.

## Deleting a topic

C3 doesn't auto-delete. From your phone (Telegram), long-press the topic in the group's topic list and pick "Delete topic". Then in `mappings.json`, remove the topic from `channels.telegram.topics` and any cwd mappings that pointed at it, and run `/c3:reload-config`. Or run the broker's cleanup tool if it exists by the time you read this.

## When things go wrong

- **No CLI is attached, but messages keep arriving** — check `/status`. With a healthy queue they are held and the healthy notice is sent once per topic backlog episode; open a session, `attach`, and drain them with `fetch_queue`. If status says the durable queue is disabled, they are held at Telegram for replay after restart with a working queue, and the warning uses the slower 5-minute cooldown; anything delivered live will arrive again. See "Durable inbound queue & backlog" above.
- **`attach` says the topic is held** — `topics` lists who. If it's a stale claim (the holder crashed), the broker now sweeps dead-pid holders on dispatch (2026-05-14 fix); just retry `attach`. If that doesn't free it, quit Claude Code and relaunch — the new session's broker auto-spawn starts clean. `c3-broker restart` bounces the broker; adapters reconnect automatically, but pending broker calls can be canceled. For mappings.json edits, `/c3:reload-config` is non-disruptive.
- **Voice transcription is wrong or failed** — never re-record. The original audio is saved; the CLI can `download_attachment` to re-listen, or `retranscribe` to re-run STT (e.g. once a flaky provider recovers). On an outright STT failure the agent sees a self-documenting message telling it exactly how to recover. The STT plugin's confidence isn't surfaced in v1; treat the transcript as a hint when accuracy matters.
- **Typing indicator** — the broker now auto-pulses a typing indicator on a route while the agent is working, once that session has replied at least once in the topic (the signal you're in an active Telegram conversation). It stops when the agent sends its reply, or after a safety timeout. A brand-new topic shows no typing until the agent's first reply, and CLI-mode sessions (that never reply to Telegram) never pulse it. A T3 thread shows it from the first message on, exactly while a turn from the chat runs, and not while the agent waits for your answer. While the list of what the agent does is there and changes, it takes the place of typing.
- **`codex` doesn't seem to be using C3** — check `which codex` returns the C3 launcher (`~/.local/bin/codex` on prebuilt install, or `$GOBIN/codex` from source). Long-running shells hash; open a new terminal or `hash -r`. Each launcher writes an app-server log to `${XDG_RUNTIME_DIR:-/run/user/$UID}/c3-codex-app-server-$UID-<port>.log` (fallback `/tmp/c3-$UID/...`) — `tail` it during a `codex` invocation to see what it thinks it's doing.
- **`reply` says to attach first** — your adapter lost local state but the broker may still hold your claim. Try `attach` again with the same target; the adapter recovers from the broker's claim (both Claude and Codex adapters do this). If that fails, `topics` shows who's holding what; `c3-broker status` from a separate shell tells you the same with more detail.
- **An auto-mode denial produced no approval card** — check that `auto_mode_approval.enabled` is `true` and that you ran `/c3:reload-config`, then look for `auto-approval no-card` in `broker.log`: its `cause` says why (an unknown reason, no Telegram route, `max_pending` reached, …). If there's no line at all, the hooks didn't reach the broker. The usual causes are plugin hooks or binaries older than this feature, Windows, or a running broker that predates the binary. See [Auto-mode approval](DEBUGGING.md#auto-mode-approval).
- **Claude Code still asks before reading an attachment** — the plugin (`/plugin`) and the binaries (`/c3:update`) must both be current and the broker running. Only the session that called `download_attachment` (and its sub-agents) is allowed, for the exact path it returned, and only while its adapter stays connected on that conversation, so after a broker restart, a reconnect or a `/clear` call `download_attachment` again (served from the cache). A voice note served from the STT inbox always asks. A broker started with a different `XDG_CACHE_HOME` than Claude Code's, or Windows, where the hook can't verify the broker, leaves the prompt in place.

## Health checks

Quick sanity sweep when something feels off:

```
c3-broker status              # one-shot summary of everything below
ls -la "${XDG_RUNTIME_DIR:-/run/user/$UID}/c3.sock"     # broker socket (fallback /tmp/c3-$UID/c3.sock); 0o600
cat "${XDG_RUNTIME_DIR:-/run/user/$UID}/c3-broker.pid"  # broker pid (fallback /tmp/c3-$UID/c3-broker.pid)
tail ~/.local/state/c3/broker.log     # broker activity (XDG_STATE_HOME, or default)
tail ~/.local/state/c3/adapter.log    # adapter MCP frames (dcode uses dcode-adapter.log)
tail "${XDG_RUNTIME_DIR:-/run/user/$UID}"/c3-codex-app-server-$UID-*.log   # Codex app-server logs (same fallback)
cat "${XDG_RUNTIME_DIR:-/run/user/$UID}"/c3-codex-app-server-$UID-*.json  # running Codex app-servers (cwd, adapter path; same fallback)
```

If the socket is missing or the pid file points at a nonexistent process, the next CLI session will spawn a fresh broker. If something looks corrupted, run `c3-broker service off` if the service is on, then `pkill c3-broker; for d in "$XDG_RUNTIME_DIR" "/run/user/$UID" "/tmp/c3-$UID"; do [ -d "$d" ] && rm -f "$d/c3.sock" "$d/c3-broker.pid" "$d/c3-broker.caps"; done` resets the world — do this from a separate terminal, not from inside Claude Code (broker death + adapter recycle = double pain). Operational subcommands: `c3-broker status` prints liveness, `c3-broker topics` lists topics and live claim state, `c3-broker validate` parses mappings.json. After editing `~/.config/c3/mappings.json` by hand, `/c3:reload-config` sends SIGHUP to the running broker so it re-reads the file in-place (live claims preserved, no process churn).

## Updating C3

C3 keeps itself current from its GitHub releases. There are three surfaces:

**The always-on notice.** The broker checks for a newer release shortly after it
starts and every ~6 hours after that. When one exists it surfaces `c3 update
available — /c3:update` in the ambient status line (via `health.json`) and logs a
line to `broker.log`. This is not gated by any toggle — you always find out an
update is available. (A build with no embedded version — one you compiled from
source rather than installed from a release — reports `dev` and never checks; it
has no release identity to compare against.)

**Manual update (one command).** Run `/c3:update` in Claude Code, or `c3-broker
update` from any shell. It queries the latest release, downloads the tarball for
your platform, verifies it against the release's `SHA256SUMS`, and validates all
twelve shipped binaries plus the complete, non-empty STT handler, runner,
vocabulary, and provider layout. It replaces the eleven core binaries and
bundled STT runtime in place, renews C3's own files for Antigravity, Codex,
Cursor, and dcode where they are installed (plus the Grok plugin beside the binaries when present), and refreshes `codex` only if that destination is
already a verified C3 launcher; an absent or unrelated `codex` is never created
or overwritten. Nothing is replaced before the whole download and runtime
layout are verified and every binary is staged on its destination filesystem;
each installed component then uses an atomic rename. A rare rename failure
during replacement is reported without claiming every sibling stayed
untouched. `c3-broker update --check` reports current-vs-latest without
installing.

On Windows, `--check` works but installation is refused: live `.exe` replacement
can leave a mixed-version install. Fully quit C3 and the coding CLI, then
re-extract the newer release tarball over the installed binaries.

A successful update ends with a broker bounce; `/c3:build` does the same after
`make install`. The bounce triggers hello upgrade hints for every connected
Claude and Antigravity adapter. On Linux and macOS, compatible adapters wait up to 30 seconds
for requests, permission relays, stdout writes, and push acknowledgements or
live attempt expiry, then self-exec with the same PID and stdio descriptors. They
restore the initialized MCP state locally and re-offer delivery when ready.
Three unsuccessful drain windows require manual reconnect. Upgrade selection
compares build identities, not release version ordering: matching builds need no
upgrade. For a different installed build, in-place pickup requires self-exec to
be enabled and the advertised MCP contract to match. Adapters missing a build
identity, with self-exec disabled (including Windows or exhausted retries), or
without a compatible contract receive one system notice to run `/mcp` and
reconnect c3 (or restart the session). `/reload-plugins` does not restart an
unchanged MCP command. Fetch receipt reservations release on reconnect and stay
durable for another pull; they can therefore duplicate on retry. The reconnect notice is:

`C3 was updated to <build>. This session still runs the previous adapter: run /mcp and reconnect c3 (or restart the session) to switch.`

**Controlled broker restart.** C3-controlled restarts (`c3-broker restart`, update/upgrade bounces, and
configuration bounces) pause new questions, permission relays and live pushes.
The running broker keeps IPC and channels available for up to 60 seconds so
already-open prompts can be answered. Ordinary inbound remains queued under its
existing storage contract, and existing delivery receipts still settle.
At the cap, C3 removes unanswered prompts from its local registries, clears their
keyboards and attempts a plain cancellation notice on each original route.
Questions receive the existing `ask_result.err`; permission relays send no
fabricated Allow/Deny verdict. C3 cannot cancel the host's underlying permission
request: it may still be waiting at the laptop, where it must be cancelled before
asking again.

Cancellation notifications share a five-second budget, with at most sixteen
workers. An edit failure gets one plain reply attempt on the original route.
Delivery can fail or wedge; local cancellation remains authoritative even if no
notice arrives. There is no persistence, resumption or later retry. An already
issued answer/verdict is not labelled cancelled; a successful socket write does
not prove host acceptance. The controlled shutdown watchdog forces exit after
90 seconds from the first restart intent, armed by the callback even if channel
startup is blocked; duplicate intent does not extend it.
The administrative client allows two seconds for its entire exchange and waits
up to 91 seconds from initiation for the old process to exit. That clock starts at
the client's request and the broker's 90-second watchdog starts at the intent it
records afterwards, so the client normally outlives the watchdog; a slow exchange
can narrow the margin to less than a second. A failed exchange
or exit timeout prevents it from starting a successor. Configuration restart
failures also fail `setup finish`; it does not print “Setup complete”.

An older running broker that does not support controlled restart is left running
and the command fails visibly. Manual restart is needed to activate the installed
build in that case, and pending prompts have no new protection during that manual
restart. SIGTERM/SIGINT preempt an ongoing controlled drain without cancelling
its pending prompts, then take immediate IPC teardown and the 15-second watchdog;
reboot, crash, OOM and external process termination receive no new prompt
protection. SIGHUP remains a configuration reload.

Ordinary broker calls can still be interrupted. Durable inbound, attachment
recovery, adapter self-exec and `upgrade-notices.json` retain their existing
contracts. Ordinary stale-button and native-ID-reuse gaps also remain unchanged.

**Automatic update (opt-in).** Set `"auto_update": true` in `mappings.json`
(default off) and the broker installs a newer release **itself** when its ~6h
check finds one, then posts a one-time `c3 updated to vX — broker restarting, sessions reconnect automatically.` notice to your attached topics and CLI sessions, and
exits cleanly. Because adapters already survive a broker bounce (exponential-
backoff reconnect + replay-last-attach, and a reconnect auto-spawns the broker
binary), the new broker comes up on its own and sessions reattach — no manual
step. If C3 starts with the computer (`c3-broker service on`), it comes up without
an open session too.

C3 updates its own **binaries and bundled STT runtime**, renews its files
for Antigravity, Codex, Cursor, and dcode where they are installed, and refreshes the Grok plugin beside the binaries when present. The Claude Code plugin files
(slash commands and hooks) update through Claude Code's marketplace — run
`/plugin` and update the c3 marketplace when it offers a newer version.

Security notes: downloads are HTTPS-only and checksum-verification is mandatory;
C3 never downgrades and never installs a prerelease automatically. There is no
release-signature check in v1 (checksum-only) — that's future work.

### Upgrading — attach behavior changes

This release changes how a session binds to a topic. Three user-visible changes:

- **Auto-attach-on-resume now defaults ON.** When you resume a session, C3
  silently re-attaches it to its **own** last topic (keyed on the session id, so
  it only ever re-claims your own route — never a neighbour's). Previously this
  was off unless you opted in. To opt **out**, set `"auto_attach_on_resume": false`
  in `mappings.json`. This setting applies to standalone CLI sessions; persistent
  T3 threads still reclaim their explicitly attached topics and boards across
  broker or adapter restarts unless explicitly detached.
- **A bare `attach` shows a picker instead of guessing from cwd.** A first-time
  session (one with no remembered topic) now gets a friendly ranked picker and
  chooses explicitly, rather than silently claiming whatever the cwd mapping
  pointed at. cwd only *seeds* the suggestions. After you pick once, future
  resumes are silent (per the first change above).
- **Codex no longer guesses an attachment at startup.** A fresh Codex session
  starts unattached and a bare `attach` opens the picker. A resumed Codex
  session still recovers its own remembered topic from its CLI-scoped stable
  identity. The old launch-time cwd guess is gone.
- **Compatibility with older attach behavior.** An older adapter replaying bare
  `attach` may receive a picker and stay detached until an explicit attach. Current
  compatible Claude and Antigravity adapters pick up updates in place; use `/mcp` reconnect when
  the upgrade notice requests it. Inbound remains queued while detached.

## Privacy and safety

- The bot token is in `mappings.json` at mode 600. Treat it like a password.
- Anyone in a paired Telegram supergroup can send messages that reach your session. Whoever is not on `allowlist.users` is a [guest](#guests): marked, and without commands, taps or approvals. The mark tells the session who is speaking; it can't stop an agent from doing what a guest asks. Use private supergroups.
- Auto-mode approval cards, when you turn them on, post the full tool input of every denied call to the topic, unmasked. See [Who sees the card, and who can approve](#who-sees-the-card-and-who-can-approve).
- C3 doesn't store message history beyond what's needed for routing. If you want a message log, set up Telegram's own export, or write a plugin that subscribes to `OnInbound` and writes to a file.
- The Codex bridge spawns app-servers. They're long-lived processes that hold MCP servers loaded; they listen on `127.0.0.1` only (not exposed to the network). Concurrent launchers serialize port selection and child readiness with a per-user runtime-directory lock, and each child starts on an OS-assigned ephemeral port. If you `pkill codex-app-server` everything cleans up.
