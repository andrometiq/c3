# C3 Channels

A channel is a transport — the thing that carries messages between users and the broker. Plugins are the other extension seam: they add capabilities orthogonal to transport (transcription, summarization, OCR). Channels move bytes. "Slack support" is a channel; "auto-translate every inbound" is a plugin.

## Status: two-channel broker, in-tree transports

Telegram and the phase-1 web chat are shipping in-tree transports. The web
channel exercises the broker's channel-scoped routing, callback, configuration,
registration, and admin seams without changing Telegram's behavior.

Concretely:

- Every package in this repo lives under `internal/`. Go's internal-package rule means an out-of-tree module **cannot** import `github.com/Andrometiq/c3/internal/channel`, `internal/c3types`, or anything else here. There is no public package to build a channel against, and no plugin/`.so` loading path either.
- `channel.Channel` is still an internal interface. The web work exercises the broker side, but out-of-tree transports remain unsupported.

So the honest framing is: **adding a channel today means opening a pull request into this repo, and changing this interface as part of it.** It is not "implement an interface from outside." We would rather say that plainly than ship a how-to that quietly does not work.

## We want more channels — please open the PR

Web is now the second implementation. A transport with a genuinely different
identifier and delivery model (Slack, Matrix, IRC, XMPP, SMS) is still the most
useful pressure test for which parts of this internal interface are general.

If you are considering it:

- **Open an issue first** and say which transport. Not for gatekeeping — so we can tell you which of the blockers below will bite you, and so interface changes land once rather than twice.
- **Expect to change `internal/channel/channel.go`, and that's fine.** A PR that only adds a package and works around the sharp edges is worse for everyone than one that fixes the edge. The identifier types and the `Emit` contract in particular are expected to move.
- **Expect the merge to be collaborative.** The maintainer will pair on the broker-side changes (routing, gating, config) rather than hand you the whole surface.
- Telegram and web must keep working. That constraint is real, and §"Known blockers" records the places where a naive additional channel can silently break them.

The rest of this document is the map: what the interface really is today, and exactly where it will not fit you.

## Where channels live

```
internal/
├── channel/
│   ├── channel.go          # the Channel + Host interfaces
│   ├── telegram/
│   │   ├── telegram.go     # implements Channel; New() constructor + lifecycle
│   │   ├── inbound.go      # raw update → normalized Inbound
│   │   ├── outbound.go     # reply / react / edit_message / download implementations
│   │   ├── poll.go         # long-poll dispatch + event surfacing
│   │   ├── offset_tracker.go, offset_store.go   # persisted-offset machinery
│   │   └── ...             # format, media, sendrich, resilience, readback, ...
│   └── web/
│       ├── web.go, auth.go, handlers.go
│       ├── inbound.go, outbound.go
│       └── page.html, web.js, login.html, login.js, auth.html, auth.js
```

There is no dynamic registry. `cmd/c3-broker/main.go` builds the configured,
enabled transports in dependency order and registers them in one
log-and-continue loop: Telegram first, then web.

## The Channel interface

Reproduced from `internal/channel/channel.go` — read the file for the full doc comments.

```go
type Channel interface {
	Name() string
	Start(ctx context.Context, host Host) error
	Stop() error

	Capabilities() c3types.Capabilities

	SendReply(args c3types.ReplyArgs) (sentMessageID int64, err error)
	SendTyping(chatID int64, threadID *int64) error
	EditMessage(args c3types.EditArgs) (*c3types.EditResult, error)
	React(args c3types.ReactArgs) error
	DownloadAttachment(fileID string) (path string, err error)

	StopPoll(chatID, messageID int64) (*c3types.PollResult, error)

	CreateTopic(chatID int64, name string) (topicID int64, err error)
	ValidateTopic(chatID int64, threadID int64) error
}
```

Notes that are true today:

- `Name()` must match the key under `mappings.json:channels.<name>`.
- `Start` reads config via `host.Config(name, &cfg)`, opens the transport, and returns when the channel is operational; long-running work goes in goroutines. `host` is passed by interface value (`Host`, not `*Host`).
- Methods are called from broker goroutines and must be safe for concurrent use, except `Start`/`Stop`, which are sequenced.
- `Capabilities()` takes no argument in v1 deliberately: a `RouteKey` argument would introduce a `channel` → `broker` import cycle.
- `SendReply` returns the sent message id as a bare `int64`, not a result struct.
- `StopPoll`, `CreateTopic`, and `ValidateTopic` are Telegram-shaped. A transport without forum topics or bot polls can stub them with an unsupported error — but see §"Known blockers", because the identifier types are the deeper problem, not these three methods.

Channels may optionally show what an agent does now, as a silent list that grows and is deleted when it is over (`channel.WorkShower`):

```go
type WorkShower interface {
    ShowWork(chatID int64, topicID *int64, message int64, lines []WorkLine, minutes int) (int64, error)
    RemoveWork(chatID int64, message int64) error
    LastMessage(chatID int64, topicID *int64) int64
}
```

The broker decides which lines a message has and when it ends; the channel decides how they look. `ShowWork` always returns the number of a real message; `RemoveWork` deletes it (a message that is gone already counts as deleted). Return `channel.ErrNotNow` when the chat can't take a change now, and `channel.ErrRefused` when the message is lost for good. Without this interface a chat shows typing. A panic in it is recovered and logged. `ShowWork` and `RemoveWork` are called for several chats at once, but for each only one call at a time, and they compete with messages for your rate limit: leave them room.

Channels whose voice notes cannot carry an in-place status (such as Telegram; web and boards implement `VoiceStatusSender` instead) may optionally show a live "Transcribing…" message that later turns into the transcript or failure notice (`channel.TranscribingShower`):

```go
type TranscribingShower interface {
    ShowTranscribing(c3types.TranscribingArgs) (int64, error)
}
```

`Message == 0` sends a new silent reply to `ReplyTo` and returns its message id; a non-zero `Message` edits that message to update the active `Service`/`Model` or `Note` (such as the slow-retry sentence). Return `channel.ErrNotNow` when the chat is busy or paused so nothing is sent. When transcription finishes, the broker passes that id in `ReadbackArgs.Message` (for `SendReadback` / `SendReadbackWithHeld`) or edits it with `EditMessage` (for failure notices and ordered shutdown); if editing fails, the channel falls back to a new message and deletes the old one.

Channels may optionally implement live route presence:

```go
type RouteHolder struct {
    CLI       string
    PID       int
    CWD       string
    SessionID string
    Since     time.Time
    Role      string // "output" for outbound default, "input" for other held routes
}

type PresenceNotifier interface {
    SetRouteHolder(chatID int64, topicID *int64, holder *RouteHolder)
}
```

The broker calls `SetRouteHolder` asynchronously after a claim is created,
transferred, or released; a nil holder means released. It also replays current
holders just after channel registration. Notifications run outside the route
ownership path, and a channel panic is recovered and logged.

Channels may also send auto-mode approval cards by implementing two methods
(the broker discovers them by method set):

```go
SendApprovalCard(ctx context.Context, args c3types.ReplyArgs) (int64, error)
SendApprovalDocument(ctx context.Context, args c3types.ReplyArgs, name string, content []byte) (int64, error)
```

`SendApprovalCard` sends `args.Text` as HTML the broker has already escaped, with
`args.Buttons`. With `args.ReplyTo` set, it must fail rather than post the card
detached from that message. `SendApprovalDocument` uploads `content` from memory
as a plain-text file with `args.Text` as its caption. `ctx` carries the request's
deadline and must bound both rate-limit waiting and the send. A channel without
these methods gets no cards; the request is cancelled and the denial stands.
Taps arrive as callbacks with the reserved `c3:auto:` prefix. The broker resolves
them, so a channel must defer their answer to the broker, as it does for
permission-relay taps, and never route them to an agent. Telegram is the only
channel that implements this today (`internal/channel/telegram/approval.go`).

## The Host interface

```go
type Host interface {
	Config(name string, target any) error
	Emit(in *c3types.Inbound, sources ...*intake.Source) bool
	Logf(format string, args ...any)
	Done() <-chan struct{}
	NotifyHealth(ev c3types.HealthEvent)
	GateInbound(in *c3types.Inbound) GateInboundDecision
	HandleCommand(in *c3types.Inbound) (reply string, handled bool)
}
```

- `Config(name, &cfg)` — JSON round-trip of `mappings.json:channels.<name>` into your struct. See blocker 3: the round-trip goes through a closed Go struct, so it can only ever hand you keys that struct already declares.
- `Emit(*Inbound, ...*intake.Source) bool` — submit an inbound (with optional intake sources) to the per-route worker pool. **Read blocker 1 before you write the `false` branch.**
- `GateInbound(*Inbound)` — allowlist + pairing gate. Channels **MUST** call this before `Emit` and act on the decision: `GateInboundAllow` → forward to `Emit`; `GateInboundDrop` → discard silently (never log content); `GateInboundPairConsumed` → discard silently, the broker has already mutated allowlist + pairing state.
- `HandleCommand(*Inbound)` — hand a recognized broker command (`/status`, `/queue`, `/drain`, `/t3`) to the broker. On `handled=true` the channel sends the returned reply itself and MUST NOT gate, emit, queue, or route the message.
- `NotifyHealth` — report a reachability UP/DOWN **edge** (not per attempt), non-blocking. The broker updates `c3-broker status` and `health.json`, logs the edge, and retries parked voice notes on UP.
- `Done()` — closed at shutdown.
- `Logf` — use this; no `fmt.Println`.

**Not on this interface but load-bearing:** `SetPersistedCallback` and
`SetPersistFailedCallback`. A channel discovers them on its channel-bound host;
the broker stores each callback under that host's name. See blocker 2.

## Inbound events

A channel emits one normalized struct per user-originated message. The real definition is `c3types.Inbound` in `internal/c3types/types.go`:

```go
type Inbound struct {
	TestInjected     bool           `json:"TestInjected,omitempty"`
	Channel          string         `json:"Channel"`
	ChatID           int64          `json:"ChatID"`
	TopicID          *int64         `json:"TopicID"`   // nil = no topic; &1 = Telegram General; >1 = custom
	MessageID        int64          `json:"MessageID"`
	Sender           Sender         `json:"Sender"`
	Text             string         `json:"Text"`
	Attachments      []Attachment   `json:"Attachments"`
	ReplyTo          *ReplyContext  `json:"ReplyTo"`
	Timestamp        time.Time      `json:"Timestamp"`
	MediaGroupID     string         `json:"MediaGroupID,omitempty"`
	ForwardOrigin    *ForwardOrigin `json:"ForwardOrigin,omitempty"`
	ConsumedRecordID string         `json:"ConsumedRecordID,omitempty"`
	Merged           []MergedSource `json:"Merged,omitempty"`

	Kind          InboundKind   `json:"Kind,omitempty"`        // "" = ordinary message; non-empty = channel event
	Event         *InboundEvent `json:"Event,omitempty"`       // payload for a non-empty Kind
	DrainedFrom   string        `json:"DrainedFrom,omitempty"` // drain provenance; set by the broker, not by you
	V             int           `json:"V,omitempty"`           // record format version; absent or 0 means 1
	ConvKind      string        `json:"ConvKind,omitempty"`    // "dm" | "group", stated by the channel
	Edited        bool          `json:"Edited,omitempty"`      // true only for a new version of an existing MessageID
}
```

There is **no `Raw` field** and no channel-specific passthrough. The JSON tags are frozen on purpose — this struct is marshalled straight into the durable queue `.jsonl` and onto the IPC wire, so the tag names are the on-disk and wire format. Do not "tidy" one.

Set `ConvKind` if you add a channel. The allowlist gate in
`internal/broker/pairing.go` reads it first and falls back to Telegram's chat-id
sign convention only when it is absent or unknown. Set `Edited: true` when your
transport sends a corrected version of an existing message id: the broker must
retain the correction instead of replay-deduplicating it.

Poll results, reactions, and callbacks are surfaced as *events*: an `Inbound` with a non-empty `Kind` and an `Event` payload. The route worker flushes those alone and keeps them out of the text-debounce and STT paths.

For voice, set `Attachments[0].Kind = "voice"` and `.FileID`. The broker first persists an honest placeholder plus private pending state, then its bounded voice scheduler invokes `OnVoiceReceived` off the route worker. The terminal result durably resolves that row and is delivered on the same route.

## Second-channel blockers — current status

These are code-verified constraints, listed in the order they mattered. Each
heading records whether the web phase-1 broker work resolved or accepted it.

### 1. `Emit` acceptance versus durability — resolved for web, documented for push transports

**Status: resolved for web and boards via `DurableEmitter.SubmitDurable`; the
general push-transport constraint remains documented.**

`Emit` returns `false` when the per-route worker is saturated (after a grace window) or stopped. On `false`, **the message has not been persisted anywhere** and the broker cannot recover it.

The correct handling is **not** to advance past it. It is:

> **Keep the message available for retry and do not advance a cursor past it. Roll back transport bookkeeping when necessary so the retry can be emitted again.**

That reverses what earlier revisions of this document and the godoc in `channel.go` said. The earlier contract ("resolve the staged bookkeeping yourself") described a capacity **drop** — silent, unrecoverable loss of a message the user sent — which the v0.1.0 release audit removed. `BrokerHost.Emit` in `internal/broker/host.go` now records the reversal, and the Telegram implementation (`internal/channel/telegram/poll.go`, in `dispatchMessage`) implements it: on `false` it deliberately does **not** mark the update done, removes just that update's staged seam entry, and forgets its dedup record so the redelivery genuinely re-dispatches.

**Why this is a blocker rather than a footnote:** that contract is only satisfiable on a *pull* transport with a server-side cursor, or a client-controlled HTTP transport that waits for durable enqueue before acknowledging. Telegram's `getUpdates` retains unacknowledged updates and redelivers them; withholding the acknowledgement is a real backpressure primitive. A third-party *push* transport with a tight webhook deadline (such as Slack's Events API, needing a 200 within three seconds, with three retries and then the event is gone) still cannot hold backpressure across arbitrary disk or worker stalls.

The interface godoc now states the contract. Telegram leaves the update
unacknowledged. Web and boards discover the optional `channel.DurableEmitter`
interface (`SubmitDurable`) on `BrokerHost`: `POST /send`, `POST /voice-note`,
board act/file/voice endpoints, and the board recording-end timer
(`endRecording` in `internal/channel/web/board.go`) call `GateInbound` and
`SubmitDurable` and wait until the route worker durably appends the row to the
on-disk queue (without waiting for debounce or downstream adapter delivery)
before returning `202` ("sent") or appending to `board.log`. `SubmitDurable`
separates enqueue refusal from storage completion: once a job is enqueued on
the route worker, a background completion step finishes accepting and echoing
(or logging) it even if the HTTP caller disconnects or its bounded wait timeout
(strictly shorter than the HTTP write deadline) expires; retries with the same
`client_id` join that in-flight store instead of emitting a duplicate row. When
the route worker is saturated, stopped, or the wait timeout expires
(`channel.ErrEmitBusy`), web returns `503` with `Retry-After: 2`; when durable
persistence itself fails (disk error or disabled queue), web returns `500` with
an error instead of accepting or echoing the message, and resets the `client_id`
so retries can re-emit.

### 2. Persisted callbacks — fixed

**Status: fixed.** Persisted and persist-failed callbacks are maps keyed by the
registering `BrokerHost` channel and dispatched only on `Inbound.Channel`.

Previously, `Broker.persistedCB` was one `func` field:
`SetPersistedCallback` overwrote it, last write won, and `notifyPersisted`
fired it for every inbound. `SetPersistFailedCallback` had the same shape.

Neither is on the `channel.Host` interface. The Telegram channel discovers them at `Start` by an anonymous interface type-assertion on its host (`internal/channel/telegram/telegram.go`), which is why reading `channel.go` alone will not tell you they exist.

Telegram binds `onPersisted` to drive its persisted-offset tracker: the read
offset advances only to the highest contiguous `update_id` that has been
durably persisted. Under the old broker-global callback, another channel that
bound it overwrote Telegram's tracker and could freeze its contiguous prefix.
The channel-keyed callback maps remove that cross-transport failure.

The web channel registers no callback. A web inbound whose numeric chat and
message ids overlap Telegram therefore cannot pop Telegram's offset seam.

### 3. Typed web configuration — fixed for the in-tree channel

**Status: fixed for web; the general out-of-tree limitation remains.**

`mappings.ChannelConfig` in `internal/mappings/types.go` declares a fixed set of Telegram-shaped fields (`bot_token`, `default_group`, `groups`, `dm_chat_id`, `master_user_id`, `topics`, `debounce_ms`, `debounce_max_messages`, `stt_prefix`, `api_base_url`, `api_base_urls`, `rich_inbound`). There is no `map[string]any` overflow and no `json.RawMessage` passthrough.

`mappings.Read` unmarshals into that struct, discarding unknown keys. `mappings.Write` re-marshals **from** the struct and atomically replaces the file. So any broker action that saves mappings — an attach, a detach — **permanently deletes** a third-party channel's config keys from `mappings.json`. The pre-write `.bak` is one generation, so the second save eats the backup too.

The user-visible failure is nasty because it is delayed: your channel works, the operator attaches a session to some unrelated topic, and your channel silently fails to start after the next restart. And `host.Config(name, &cfg)` round-trips through the same struct, so it can only ever hand you the subset of keys `ChannelConfig` declares, however the file was written.

`ChannelConfig` now declares `enabled`, `listen`, `public_url`, `tls`, `front`, and `upload`. `enabled`
is a deep-copied `*bool` (absent means enabled), `listen` is validated as
host:port, and `public_url` must be an HTTPS origin with a host and no
path/query/fragment. `front` configures an authenticated HTTPS front (see [`BOARD.md`](BOARD.md#the-authenticated-https-front)) and `upload` configures upload-link size limits (see [`WEB.md`](WEB.md#upload-links)). TLS additionally requires `public_url` and restricts the
listener to loopback or Tailscale address ranges. A non-loopback,
non-`*.ts.net` public host is warned at startup. Operator identity remains
solely under `channels.telegram`.

### 4. Identifier shape — accepted for web phase 1

**Status: not generalized, but no longer a blocker for web.** Web deliberately
uses the already-numeric Telegram operator user id for its one DM-like route,
and `RouteKey.Channel` keeps the namespaces disjoint. `ConvKind` is read by the
allowlist gate, correcting the stale claim that it had no readers.

Every identifier seam in the interface is `int64`:

- `Inbound.ChatID`, `.MessageID`, `.TopicID`; `Sender.UserID`; `ReplyContext.MessageID`; `ReactionEvent.MessageID`
- `SendReply → (int64, error)`, `SendTyping(chatID int64, threadID *int64)`, `EditArgs{ChatID, MessageID int64}`, `ReactArgs{…}`, `StopPoll(chatID, messageID int64)`, `CreateTopic(chatID int64, …)`, `ValidateTopic(chatID, threadID int64)`
- `MakeRouteKey(channel string, chatID int64, topicID *int64)` in `internal/broker/route.go`
- `mappings.Allowlist{Users []int64, Groups []int64}`, `ChannelConfig{DMChatID, MasterUserID int64}`

Transports with opaque string identifiers (Slack channel `C…`/user `U…` ids, message timestamps like `"1718722725.000300"`; Matrix event ids; XMPP JIDs) need a mapping, and it has to be **reversible**, because the adapter hands your `int64` back to you in `EditArgs`/`ReactArgs`/`ReplyArgs`. An in-memory intern table dies on restart — and `Inbound` is marshalled into the durable queue under a frozen key set, so after a broker restart every queued line holds integers that resolve to nothing. There is no `Raw` escape hatch to carry the real identifiers alongside.

Two consequences worth calling out separately, because they are trust-boundary issues rather than ergonomics:

- **DM-vs-group prefers the channel's explicit fact.** `isPrivateChat` in
  `internal/broker/pairing.go` reads `ConvKindDM` / `ConvKindGroup` and uses
  `in.ChatID > 0` only as the legacy fallback for records whose channel did not
  state a kind.
- **The allowlist is not namespaced by channel.** `Allowlist{Users, Groups}` is a flat list of `int64`. Any integer you coin can collide with a real Telegram id and grant access across channels.

### 5. Per-channel startup isolation — fixed

**Status: fixed.**

`RegisterChannel` still starts one channel and records it only after `Start`
succeeds. The old entrypoint propagated that error out of daemon startup, so a
bad second channel took Telegram down too.

The broker constructs configured, enabled channels and registers them
Telegram-first in a log-and-continue loop. A web listener failure leaves
Telegram registered. Web registration is refused until Telegram is live,
because bot DM is the login-link delivery path.

### 6. Attach resolution with multiple channels — fixed

**Status: fixed.** `Expr` is parsed before channel resolution; the exact `web`
and `telegram` tokens are channel selectors. An explicit selector wins. DM,
topic name, and topic id go to the unique registered, enabled topic-capable
channel. Bare attach first preserves the current held set or recovers only the
session's own recorded set. Two live topic-capable channels with no selector
still fail closed instead of coin-flipping. Telegram remains primary for
unmapped hello capabilities, observe, and the topic picker; the picker also
offers the line “web — on-the-go chat (`attach web`)” when web is live.

A session may hold several routes, with exactly one output route. An explicit
target normally switches (claim it and release the others); a leading `+` or
structured `add=true` keeps the prior routes and makes the new route output.
`output(target=…)` moves only the output role, and `detach(target=…)` releases
one route while bare detach releases all. When more than one route is held,
adapter-delivered inbound is prefixed with its origin (`[web]` or
`[telegram · <topic>]`). Unqualified outbound uses the output route;
`reply`, `edit_message`, and `react` accept `channel=<held-route>` for one
message, and the broker refuses selectors outside the held set. Raw
`chat_id`/`topic_id` destination overrides remain forbidden.

Channel capabilities apply to the selected route, not just the output route.
For example, an agent with output=web may still send Telegram-only media,
polls, reactions, or keyboards via `channel=telegram` (or a held topic name),
while the same kind sent to web is refused by the web capability gate.

Install a broker containing this resolver before adding `channels.web` to
`mappings.json`. An older broker sees two configured channels but cannot parse
the selector and refuses attach.

## Configuration

Channel config lives at `mappings.json:channels.<name>`. Telegram's block:

```json
{
  "channels": {
    "telegram": {
      "bot_token": "...",
      "default_group": "main",
      "groups": {"main": {"chat_id": -100, "title": "..."}},
      "dm_chat_id": 0,
      "topics": [],
      "debounce_ms": 1500
    }
  }
}
```

Read it with `host.Config(name, &cfg)`. Subject to blocker 3: the set of keys that survive a round-trip is exactly the set `mappings.ChannelConfig` declares, and unknown keys are destroyed on the next save. `debounce_ms` defaults to 1500 when absent.

The broker-side web stanza is typed as:

```json
{
  "channels": {
    "web": {
      "enabled": true,
      "listen": "100.100.10.20:8371",
      "public_url": "https://100.100.10.20:8371",
      "tls": true
    }
  }
}
```

`enabled` is optional and defaults on. Empty `listen` means
`127.0.0.1:8371` in the web transport. `tls` defaults off. When it is on,
`public_url` is required, must be exactly an HTTPS origin, and `listen` must be
loopback or an address in `100.64.0.0/10` or `fd7a:115c:a1e0::/48`. Do not put
`master_user_id` in this stanza; web reads
`channels.telegram.master_user_id` and `dm_chat_id` as the one operator
identity and login-delivery source of truth.

### Connectivity notifications

Health edges do not trigger desktop popups or CLI turn-injection. They surface only through `health.json`, `c3-broker status`, and `broker.log`. (Older files containing a top-level `notifications` block still load and ignore it.)

#### `health.json` shape (the ambient status-line read source)

The broker writes ambient connectivity state to `$XDG_STATE_HOME/c3/health.json` (fallback `$HOME/.local/state/c3/health.json`), resolved by `broker.HealthFilePath()`. It is written atomically (temp-in-same-dir + rename, no fsync — best-effort). The top level is a **wrapper carrying broker liveness**, with the per-channel snapshot nested under `channels`:

```json
{
  "broker_pid": 12345,
  "written_unix": 1718722725,
  "version": "v0.1.0",
  "update_available": true,
  "latest_version": "v0.2.0",
  "channels": {
    "telegram": {
      "state": "down",
      "since_unix": 1718722680,
      "since_hhmm": "14:38",
      "reason": "dial failures",
      "consec": 3
    }
  }
}
```

- `broker_pid` — `os.Getpid()` of the writing broker.
- `written_unix` — unix seconds, **refreshed on every write**: edge-driven writes (UP↔DOWN) *and* a slow 45-second refresh ticker that runs regardless of edges. While the broker is alive, `written_unix` stays current.
- `version` — the running broker's build version (`"dev"` for an uninjected local build).
- `update_available` / `latest_version` — **omitted** while the broker is on the current stable release; set once the periodic update check finds a newer release, so the status line can render an update notice. Independent of the `auto_update` toggle. See "Updating C3" in [`USAGE.md`](USAGE.md).
- `voice_pending_since_unix` / `voice_retrying` — **omitted** while no voice note is waiting. Otherwise `voice_pending_since_unix` is when the oldest note whose download or transcription is still queued, running or waiting to retry reached the broker, and `voice_retrying` is `true` once that note has failed at least once. Notes whose transcription has finished but whose result is still being delivered are not counted. Refreshed by the 45-second ticker, so a status line can show a note held for a couple of minutes (for example `voice pending 3m`) and treat it as a wait, not an outage. On Telegram, the web chat and boards, a note still waiting 2 minutes after arrival also gets one short reply, on its first retry after that point: "Got this voice note. Transcription is taking longer than usual; C3 is retrying." It is sent at most once per note, never retried, and never for a transcript-only retranscribe (D041).
- `channels` — map of channel name → per-channel entry (`state` is `"up"`/`"down"`; `since_unix`/`since_hhmm`/`reason`/`consec` describe the current state). At boot it is `{}` (no outage asserted), so a crash never leaves a stale per-channel `down`.
  - For `telegram`, `state` is the **combined reachability** of both directions: the channel tracks outbound send health alongside inbound fetch health and surfaces both on one entry, so a single root cause never produces two notifications. `reason` reflects the failing direction(s): `"inbound unreachable"`, `"outbound send failing"`, or `"unreachable (inbound + outbound)"`. Outbound failure evidence is either *setup* (the connection could not be set up, so no request was sent) or *send* (anything else). While the entry is `down` the channel probes every 60 seconds with `getMe` over a fresh connection (every 5 minutes otherwise); a successful probe clears setup evidence, and only a real successful send clears send evidence. Inbound recovery never clears outbound, and a timer clears nothing. Health only reports: it gates no work (D041).

**Why the wrapper exists (broker-dead detection):** the top level used to be a flat `{"<channel>": {...}}` map written only on health edges and at startup. When the **broker process** died, the file froze at its last value (usually `up`), so a status line showed green while C3 was entirely dead. A reader now treats **`broker_pid` not alive** (e.g. `kill(pid, 0)` fails) **OR** `now - written_unix > 90s` (2× the 45s refresh interval) as broker-down/unknown, regardless of the per-channel `state`.

A second channel gets a `channels.<name>` entry here for free by calling `host.NotifyHealth` on edges.

## Channel lifecycle

What the code actually does:

```
boot (cmd/c3-broker/main.go):
  for configured channel in [telegram, web]:
    → NewBrokerHost(broker, ch.Name())
    → ch.Start(ctx, host)        # SYNCHRONOUS, on the caller's goroutine
    → on error: log and continue
    → on success: registration recorded

shutdown (broker.ShutdownWithin):
  1. drain the worker pool within the grace period
  2. ch.Stop() for each channel, SERIALLY under the channel mutex
  3. cancel the broker context
```

The order matters and is not the obvious one. Cancelling the context first, or stopping channels before draining workers, was the original bug: workers held channel references and called `SendReply` mid-flight while `Stop` tore down state, producing 20-second hangs on stale request timeouts. `broker.go` documents this at `ShutdownWithin`. Keep the order.

`Stop` may be called concurrently with an in-flight `Send*` — finish the in-flight call, then close.

## Error handling

- **Transient transport errors** (network blips, rate limits) → log, back off, keep going. Do not return from `Start`.
- **Fatal errors** (bad credentials, invalid listener, unsupported API version) → return from `Start`. Registration logs the failure and continues, so one failed transport does not take down transports already registered.
- **`Send*` errors** → return them verbatim. The broker forwards them to the adapter, which surfaces them to the CLI and the user. Do not swallow.
- **Rate limits** → respect provider-supplied retry-after (Telegram's `parameters.retry_after`, an HTTP `Retry-After` header, etc.). Wait out a short pause (Telegram: up to 10 seconds) and return an error at once for a longer one: a tool call gives up after 30 seconds, and a send that still goes out later is sent twice when the agent tries again. Pause only the chat that was refused.

## Testing

There is **no `channel.MockHost`** — it does not exist in the code. Hand-roll a fake `channel.Host` in your package's tests; `fakeChannel` in `internal/broker/attach_test.go` is the closest existing pattern for the mirror-image case.

For Telegram specifically, mock at the `gotgbot` boundary: never hit the real Bot API in tests. The existing tests under `internal/channel/telegram/` use `httptest.Server` for the HTTP layer and a synthetic `getUpdates` loop; there are a lot of them and they are the best available reference for what a channel's test suite should cover.

## When this seam reopens

**The interface generalises further when a transport with a different id and delivery model lands in-tree and teaches us the right shape — not before.**

The reasoning is short: two implementations that deliberately share numeric
operator identity do not settle the hard parts for a transport with opaque ids
or push-only delivery. `channel.go` already carries the evidence:
`Capabilities()` dropped an argument to avoid an import cycle, `StopPoll` and
the topic methods are frankly labelled Telegram-specific, `ConvKind` is read
by the allowlist gate, and web forced `Emit=false` into an explicit HTTP retry
contract. Those conclusions came from real code pressure, not a hypothetical
Slack implementation.

So the sequence remains: an additional channel lands as a PR, changes this
internal interface where it is wrong, and supplies tests for the new pressure.
Freezing a public "general" channel API before that would freeze a guess.

For now, channels remain in-tree, additional transport PRs are welcome, and
this document is the list of what must be addressed on the way in.

## Adding a channel — checklist

- [ ] Issue opened naming the transport, before the code
- [ ] Package under `internal/channel/<name>/` with an exported `New()`
- [ ] Type implements `channel.Channel` (including `Capabilities()`; stub `StopPoll`/`CreateTopic`/`ValidateTopic` with an unsupported error if the transport has no equivalent)
- [ ] Factory added to the ordered registration loop in `cmd/c3-broker/main.go` (no dynamic registry)
- [ ] `GateInbound` called before every `Emit`, and its decision honored
- [ ] `ConvKind` set on every emitted `Inbound`
- [ ] `Edited: true` set on every emitted correction that reuses an earlier `MessageID`
- [ ] `Emit`-false handling does **not** advance past the message (blocker 1) — and if your transport cannot redeliver, say so in the PR rather than working around it
- [x] Web config keys survive a mappings save (blocker 3)
- [x] Persisted-callback conflict resolved (blocker 2) — Telegram's offset tracker remains channel-scoped
- [ ] Identifier mapping is reversible across a broker restart (blocker 4)
- [ ] All `Send*` methods return errors, don't swallow
- [ ] Rate-limit handling honors provider conventions
- [ ] No `fmt.Println` — use `host.Logf`
- [ ] Tests with a hand-rolled host fake; transport mocked at its client boundary
- [ ] Telegram still passes its full test suite with your channel registered

## Telegram channel: what's there

`internal/channel/telegram/` is the reference implementation. Things it does that a second channel may want to borrow:

- **Long-polling `getUpdates`** with `allowed_updates` opt-in for `message`, `edited_message`, `callback_query`, `message_reaction`, `poll`. Forum service-message types are received but ignored in v0.1 — plumbed for future use.
- **General topic id is `1`, not `0`.** Topic id 0 means "no topic" (DM, non-forum group); General is a real topic with id 1.
- **Topics of a private chat** exist only while the bot's owner has them switched on in @BotFather. The channel says so through the optional `channel.PrivateTopics`, which also makes links to topics; the broker knows them only as a group whose chat id is the owner's. A tap there may come without its topic, so the channel looks up where it sent the card.
- **The Bot API has no `getForumTopics`.** The local `topics` registry under `mappings.json:channels.telegram.topics` is the source of truth. Topics are added when a session attaches and creates or claims one, never opportunistically from inbound traffic. The one exception is a topic that an operator makes or renames in Telegram itself: its name comes with that service message.
- **Reply threading**: an inbound with `reply_to_message` populates `ReplyContext` with `MessageID`, `User`, `Text`; the Claude adapter renders it as `reply_to_message_id` / `reply_to_text` attributes on the `<channel>` block.
- **Voice handling**: voice messages emit an inbound with `Attachments[0].Kind="voice"`, a `FileID`, and empty `Text`. The broker persists a transcription-in-progress row immediately; its two-runner scheduler later calls the STT plugin's `OnVoiceReceived`, resolves the durable row, and pushes the final text. The attachment is preserved so a CLI can re-download the audio if a transcript is ambiguous.
- **Broker bot commands (`/status`, `/queue`, `/drain`, `/t3`)**: all but `/t3` are registered at startup via `setMyCommands` so they autocomplete. An inbound that starts with `/` goes to the broker first, in the poll path **after the allowlist gate** — a stranger's command dies at the gate in silence, never a reply, and a guest's (any `/…` text) dies in the broker, just as silently. An operator's is a command if its first token is one of these (optionally `@<botname>`-suffixed on that token only, case-insensitive); any other goes to the agent. The broker answers directly and the update is never queued or routed to an agent; its `update_id` is marked done so the offset advances. A handled command with an empty reply sends nothing. Messages carrying attachments are never intercepted, so a command in a media caption cannot swallow the attachment. See `docs/COMMANDS.md` for the grammar.
- **Persisted-offset advance**: the read offset advances only to the highest contiguous `update_id` whose message has been durably persisted (`fsync`'d) to the inbound queue, or which was a no-op (gated, `/status`, or a non-message update). A voice row satisfies that boundary as soon as its honest pending placeholder is `fsync`'d; STT is later enrichment of that durable row, and startup scanning recovers unfinished rows after a crash. With the queue disabled, routed inbound holds the Telegram offset for replay after restart with a working queue; anything delivered live will arrive again, subject to the provider's retention. Storage is per-message, and debounce/merge is a delivery-presentation concern that does not merge stored lines. See `docs/USAGE.md` "Durable inbound queue & backlog".

Treat these as patterns, not templates. Your transport has its own quirks, and where they conflict with a Telegram idiom, the quirk usually wins — that conflict is exactly the information this repo is missing.
