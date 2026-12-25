# Grok leader inject protocol

This document describes the leader-socket protocol implemented by
`cmd/c3-grok-adapter` (`leader.go`, `main.go`, `recover.go`) to inject inbound
messages as live user turns in a running Grok Build TUI session.

Leader mode is **required** for live inject (`[cli] use_leader = true` in
`~/.grok/config.toml`, or launch with `grok --leader`; `c3-broker install-grok`
writes that setting and installs `plugins/c3-grok`). Without a leader socket,
inbound stays in C3's durable queue for `fetch_queue`. Outbound tools
(`attach`, `reply`, `fetch_queue`, …) always run over MCP stdio; the leader
socket is used for inbound turn injection only.

## Transport and framing

- **Socket path** (`leaderSocketPath` in `cmd/c3-grok-adapter/leader.go`),
  checked in order:
  1. `$C3_GROK_LEADER_SOCK`
  2. `$GROK_LEADER_SOCKET`
  3. `$GROK_HOME/leader.sock` (default `~/.grok/leader.sock`)
- **Dial timeout:** 5 seconds.
- **Framing:** 4-byte big-endian unsigned length prefix followed by a UTF-8
  JSON body (not newline-delimited JSON, not HTTP `Content-Length`).
- **Limits:** maximum frame size 64 MiB; write deadline 10 seconds.
- The leader process exits when its last client disconnects.

## Handshake

On each new leader connection (`connect` in `cmd/c3-grok-adapter/leader.go`):

1. **Register** (required first frame; lowercase `type` and `mode` are required):

   ```json
   {
     "type": "register",
     "client_type": "stdio",
     "mode": "stdio",
     "capabilities": {}
   }
   ```

   Wait up to 15 seconds for `{"type":"registered",...,"ready":true}` or
   `{"type":"leader_ready"}`. A `{"type":"error",...}` frame aborts the
   handshake.

2. **ACP wrapper:** JSON-RPC 2.0 ACP messages are wrapped in a leader frame
   whose `payload` is a **JSON-encoded string**:

   ```json
   {
     "type": "acp",
     "payload": "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",...}"
   }
   ```

   Server-to-client ACP frames use the same `type: "acp"` wrapper (the adapter
   decodes either a JSON string or an object in `payload`).

3. **ACP methods used by `c3-grok-adapter`:**

   | Method | Role |
   |--------|------|
   | `initialize` / `notifications/initialized` | ACP handshake (`protocolVersion: 1`, `clientInfo.name: "c3-grok-adapter"`) |
   | `session/load` | Bind to the existing TUI session (`cwd`, `sessionId`, `mcpServers: []`). The adapter never calls `session/new`, so it never creates an invisible parallel session. |
   | `session/prompt` | Inject one user turn (`sessionId`, `prompt: [{"type":"text","text":"..."}]`) |

## Session ID resolution and resume

- **Startup (`resolveGrokSessionID`):** checks `C3_GROK_SESSION_ID`, then
  `GROK_SESSION_ID`, then `$GROK_HOME/active_sessions.json` (first matching an
  ancestor PID, else the single live session in `GROK_HOME`).
- **Attach (`resolveGrokSessionIDForCWD`):** checks `C3_GROK_SESSION_ID`, then
  `GROK_SESSION_ID`, then `active_sessions.json` entries matching `cwd` (single
  entry, else single live entry, else ancestor PID; refuses on ambiguity rather
  than guessing), falling back to `resolveGrokSessionID()` when no entry matches
  `cwd`.
- **SessionStart hook (`plugins/c3-grok/hooks/hooks.json`):** runs
  `c3-broker session-hook`, which records `session_id` / `sessionId` from hook
  stdin or `GROK_SESSION_ID` when `GROK_SESSION_ID` or `GROK_HOOK_EVENT` is set.
- **Resume recovery (`cmd/c3-grok-adapter/recover.go`):** after `hello`, the
  adapter sends `recover_session` with the resolved Grok session ID (and
  re-sends it after a broker reconnect). Process exits do not send `release`,
  so the claim survives for resume and dead holders are reaped by PID liveness;
  only explicit `detach` sends `release`.

## Turn injection, mid-turn serialization, and ack contract

- **Message formatting (`formatInboundTurnText`, `formatEventTurnText`):**
  renders ordinary messages with `c3types.RenderQueuedInbound` (and channel
  events with `adaptercore.RenderEventContent`), quotes any body line starting
  with `[c3]` as `> …` so untrusted input cannot forge metadata, and appends a
  `[c3] — <sender> · <chat>[/<topic>]` trailer (or `[c3] — <kind> event`).
- **Serial queue (`grokForwardLoop`):** one worker goroutine drains a 256-item
  buffer in order. Synthesized channel events (`poll_result`, `reaction`,
  `callback`, `system`) are injected best-effort under a 10-second budget and
  never acked.
- **Draining the prior turn (`drainPending`):** Grok does not queue a second
  `session/prompt` while a turn is running. Before starting a new prompt, the
  adapter waits for the previous landed turn's terminal ACP response in
  30-second read slices until the turn finishes or the adapter shuts down. This
  drain is **not** wrapped in the 120-second landing timer. True mid-turn
  interject (merging into a running turn) is not used; follow-ups wait for the
  turn boundary.
- **Landing confirmation and queue ack (`promptUntilLanded`):** after writing
  `session/prompt`, the adapter waits up to 120 seconds for either:
  1. a `session/update` with `sessionUpdate` (or `session_update`) equal to
     `"user_message_chunk"`, matching `sessionId`, whose text is a non-empty
     prefix of the injected text (which records `pendingDrainID` so the next
     inject drains the turn's final result), or
  2. the terminal JSON-RPC result for that request ID.

  Only on confirmed landing does the adapter send `inbound_delivered` (with
  `count = covered` and `delivery_token` echoed when `covered >= 1`). Waiting
  for the echo rather than end-of-turn avoids leaving already-delivered messages
  queued if the adapter is killed mid-turn.
- **Uncertain vs busy errors (`injectWithRetry`):**
  - Post-write silence, timeout, read error, or shutdown returns
    `errInjectUncertain`: **never acked and never retried**. The message stays
    in C3's durable queue (possible duplicate on `fetch_queue`, never loss).
  - Definite busy JSON-RPC errors (such as a TUI-originated turn in flight:
    `"busy"`, `"turn in flight"`, `"already running"`, `"in progress"`, etc.)
    retry with backoff (2 s doubling to 15 s, up to 10 minutes total).
  - Any failed inject leaves the message queued and sends one MCP log notice
    telling the agent to call `fetch_queue` (re-armed once `fetch_queue` drains
    to `remaining == 0`).

## Leader lifecycle

Grok's leader model is **one shared leader process** serving one or more TUI
clients:

| User action | What happens |
|-------------|--------------|
| `grok` with `use_leader = true` | Spawns or connects to `leader.sock`; MCP adapters run as children of **leader**, not the TUI. |
| Quit TUI only | Leader (and `c3-grok-adapter`) can stay up; the broker claim stays active. |
| Kill leader (or reboot) | MCP adapter exits; broker releases the claim once the PID is gone. |
| Rebuild `c3-grok-adapter` | Takes effect only when leader respawns MCP (restarting the TUI alone is not enough). |
| Multiple Grok sessions | Share one leader; each needs its own session ID for inject (`C3_GROK_SESSION_ID` disambiguates when multiple live sessions share a directory). |
