# Work plan

What to do next, in order. `ROADMAP.md` holds what comes later and `DECISIONS.md` the rulings. Take an item out when it
lands; git history keeps the rest.

## Where things stand

- The last release is `v0.5.2`. **`v0.6.0` is not released yet:** the maintainer tags it when the T3 steps below are
  done, so when a T3 Code thread can do what C3 offers in Claude Code and Antigravity.
- Already on `master` for it: T3 Code threads in Telegram (D051), `/status`, guests (D050), upload links, starting with
  the computer, every version of a board's page kept (D048), and the fixes of a release audit.
- Being built, on a branch: full access per T3 thread. C3 asks the owner once per thread whether to keep it, except in
  groups the owner trusts. Today C3 lowers such a thread.
- `plugins/c3/.claude-plugin/plugin.json` says 0.6.0 since before the release, so the release needs a higher version.
  At the release, take the remark about v0.6.0 out of README, INSTALL and `plugins/c3/commands/setup.md`.
- Boards stay a preview until any user can open them from a phone (`ROADMAP.md`, "Boards and the web chat").

## Next: small fixes that wait for nothing

- **Wrong times:** the Claude adapter writes local time with a `Z` for everything but Telegram's own messages
  (`buildClaudeChannelFrame`, `cmd/c3-claude-adapter/main.go`).
- **Store first, then accept:** the web chat says "sent" before a message is on disk (`docs/CHANNELS.md`, "`Emit`
  acceptance versus durability").
- After a cancelled fetch in Claude Code or Antigravity the next one says "queue is empty"; the messages come a minute
  later. In Grok, a fetch that takes only a part can make messages show twice, and one that leaves nothing can leave
  them queued.
- A resume that brings the web chat back as output gives the agent no format rules for it.
- `retranscribe` gives up after 120 s in the adapters, the broker after 750 s, so a slow one looks failed. A send that
  Telegram didn't confirm in time reads "send failed", and the retry doubles the message.
- A question card whose last edit fails keeps its buttons.
- A tap on an unknown permission id reads "already answered or expired" (`permAnswerGoneText`); say "no longer active".
- When a resumed session's topic is held by another session, nothing says why it wasn't attached. A bare `attach` in an
  attached session should say how to switch.
- A replayed attach to the private chat may end at the `disambiguate_dm` question, and one outside the default group may
  miss its topic. Test it with a topic named "dm".
- `check-webchat.mjs` uses `harnessInfo`, which is defined nowhere, and more browser checks fail on the hosted runner.
  The job may fail without failing the run; take `continue-on-error` out once they pass there.
- Documents behind the code: the list in `DEBUGGING.md` of what isn't logged yet, `DECISIONS.md` D051 (the adapter does
  treat some agents differently), `docs/USAGE.md` on the start after a reboot, and README's drawing, which lacks the T3
  adapter.

## The T3 steps

What moving a session into T3 needs comes first: steps 2, 3 and 4 are built side by side, the others follow in
this order. A step with new power over an agent (approvals, full access, agents ringing each other) gets a review of
its trust side. Two rules hold for all: more power only by an owner's tap, never by a guest's message or an agent's
call; and every new call to T3 gets a step in `c3-t3-adapter check`.

1. **Left of what is built.** An answer that C3 passes on isn't a real reply to its message and can't be edited. On
   Supervised, C3's own tools wait for a yes in T3. Asking something back counts as Deny. One helper of a thread can't
   be stopped alone. `auto_attach_on_resume: false` costs T3 threads their topic. The self-check doesn't run by itself
   for a new T3 version.
2. **More than one chat per thread, then boards and Magic Links, then the web chat with voice.** Most of what T3 threads
   lack hangs on this. The state is already split into thread and chat (`cmd/c3-t3-adapter/state.go`). The chat that
   asked gets the answer, unless the owner switched the output by word; the strictest chat decides what may go in.
3. **Approve more from the chat.** One kind of card for every approval, with the full text or no Allow: Claude's file
   edits and other tools, with its permission hook as witness; long commands as a file. Files that C3 fetched open
   without a question. Not possible: Codex's file changes, whose content nobody sees before the yes, and
   Antigravity's tools, whose input T3 cuts.
4. **Waiting messages.** See, take back or push in what waits in T3. Threads that sleep, so that a message only waits
   until the owner wakes the thread: the design is open, and "store first" comes before it.
5. **Settings of a thread.** After `/model`, `/effort` and full access: the permission mode, the agent's other options,
   a restart of the agent, and a word when it runs with old C3 tools. T3 refuses a change of mode while something runs;
   the button has to say so.
6. **Find and start threads.** Agent, model, mode and worktree for a new thread, the first thread of a fresh T3, a new
   topic with it, one session from the terminal (T3 brings in a whole project), search, archive and bring back, letting
   go of a topic from `/t3`, the agent's own commands in a list.
7. **Small tools,** beside any other step: `topics`, `output` and `fetch_queue`, the output modes, crisp mode and
   dictation in parts, `/c3:ping` and `/c3:sessions` for threads, files over 50 MB.
8. **See the work.** What the agent does in one message, what it writes between steps, work at the desk, plan mode and
   to-dos; then changed files, undo and fork; then compacting by itself and a cap on cost.
9. **Time, and agents among themselves:** `ROADMAP.md`, "Agents and watches".
10. **C3's tools for Cursor, Grok Build and OpenCode.** T3 has to name the thread that calls; its makers have changed
    that for Grok Build and OpenCode in the versions after 0.1.17. Test both, then correct the table in `docs/USAGE.md`.

## Clean-up

An audit of the whole code found it fit to build on. What is left of its list goes with the feature that touches the
same code, and the rest in a round of its own at the end:

- one way for each thing (writing a file safely, C3's own messages into the queue, button prefixes, the table of hosts),
  and big files split by subject;
- out goes what nobody calls: plug-in hooks without a call site, dead settings, tests copied between adapters;
- T3 threads move to the negotiated delivery, then the other adapters, then the old path goes;
- before a third channel: one contract and one conformance test for channels, and T3 out of the Telegram package;
- a weekly test run on macOS and Windows, and a live-matrix rule that can be met: `docs/TESTING-LIVE-MATRIX.md` asks for
  126 PASS, and the best run had 91.

## Known leftovers

**Boards** (`internal/channel/web/board.js` unless named)
- The recording wave stayed flat on an Android phone; the level now comes from the mic's track (`trackMeter`). To close
  it, record 5 s on a real phone and read the broker's line `voice meter …`: `meter=track` with `lit` above 0 passes,
  `blocks=0` means no audio from the browser, `zero` equal to `frames` silence from the mic.
- Read marks are kept per browser, not per viewer. A press inside a sheet's 500 ms settle time is dropped silently.
- Boards that a restart keeps in the record without claiming them drop out at the next record write
  (`internal/broker/handler.go`, the quiet path). A skipped board output still names that board in the answer, and an
  attach made before the session's id arrives leaves the boards out of the record.
- A sheet that the page opens moves the focus to its title, so Tab, Tab, Enter meant for the page can pick a quick
  answer. Leaving the focus in the frame stops Escape from reaching the shell.
- A busy page can hold a keyboard click past the settle time. The "agent is typing" row moves the buttons by 22 px, at a
  moment that the page can predict.
- A quote line of only control, private-use or unassigned characters is blank to the broker and shown by the shell.
- A pencil selection carries the page version current on arrival, not the one drawn on. The toolbar mic tapped while
  "Finding what you marked…" shows may record without the selection. A 20 MB recording has the voice note's 95 s limit.
- Web chat: when the first part of a long voice note arrives late, a reload swaps the parts.

**Codex** (the launcher, `cmd/codex`)
- `codex resume` with `-s`, `-a` or `--dangerously-bypass-approvals-and-sandbox` doesn't start, because Codex refuses
  permission flags on a remote resume. Say so plainly.
- C3's own tools ask for approval in the terminal, once per tool. The app-server listens on loopback without a token.
- `migrate-nfs-db` is missing from the pass-through commands; `-a`, `--env` and `--local-provider` from the options
  that take a value. After `/new`, a refused topic may be held in the same window; say that too.

**Antigravity**
- Live push passes the message text in `agentapi`'s argv, readable by other local users while it runs. After a self-exec
  upgrade the CSRF token stays in the adapter's environment.
- The owner alias names a process, not a conversation, for up to 12 h: an adapter restarted under the same `agy` can
  adopt the previous conversation. Skip the alias when agy's files were readable and held no lock.
- The time a message waits in `deliverCh` isn't taken from its work budget. As PID 1, live push is off.
- `TestReparentedAdapterTrustsNoOwner` passes without its guard; nothing pins the `it.claim != nil` check in `push.go`.

**Grok:** `cmd/c3-grok-adapter/leader.go` takes the only session in the folder, then the only live one. Find out first
how Grok can name the session; removing the guess alone turns live push off.

**Claude Code** outside Linux: a topic doesn't follow a switch of conversation inside the app (`internal/hostid`).

**Claude Desktop,** besides the checklist in `docs/DESKTOP.md`:
- When the Code tab rejects `ui/message` over a draft in the composer, is that an RPC error or `isError`? A DevTools
  capture would let the panel tell "busy" from a no.
- `ui/request-display-mode {mode: "pip"}` is untested on the Linux beta, and the panel can't watch the private chat.
- If Desktop calls `prompts/get` more than once per `/fetch-queue`, the consuming default would drop messages.
- A second computer needs its own bot token: two brokers on one token get 409.

**Never tried with the real thing:** upload links on phones (change of network, locked screen, a folder), the phone
checklist in `docs/WEB.md`, guests with real accounts and each agent, a Codex resume with a real account, a watched
`claude --resume`, agents in T3 other than Claude Code, `c3-broker service on` on macOS.

**Branches on GitHub that nobody continues:** `board/sheet-guard-wip` (the guard is finished,
`scripts/board/check-sheet.mjs`), `develop` and `feat/magic-link-ux-perf`. Look at what they hold before deleting them.

## Known flaky tests

These pass alone and fail under load (timing waits), all in `internal/broker` unless named:
`TestControlledRestartCapRacesAnswerExactlyOnce`, `TestVoiceFetch_HandlerUnavailableParksUntilRestored`,
`TestHandleObserve_ReservesItsLargerEnvelope`, `TestAnAnswerFromTheFormerChatIsNotTheNextOnes` (`cmd/c3-t3-adapter`),
and under `-race` `TestSourceSchedulerRestartTargetsKeepOwnOccurrenceInReplacement`.
`TestWebHeldCopyAndKeyboardlessPermissionNotice` fails under `-count>1`, because state carries over between runs.

When the hook or `make ci` fails on one of these, run it alone before you suspect the change:
`go test ./internal/broker -run '^Name$' -count=5`. The cure for the class is to wait for a condition, not for a time.
Of the browser checks `check-voice.mjs` does the same, at another step each time; `scripts/ci.sh browser` runs a failed
check once more.

The browser checks need Node 20 or newer, Chromium (or `$CHROMIUM`) and ffmpeg; `--shots <dir>` saves screenshots.
