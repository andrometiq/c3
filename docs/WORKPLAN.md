# Work plan

What to do next, in order. `ROADMAP.md` holds the longer-term features and `DECISIONS.md` the
rulings; this file is the near-term plan for whoever picks the work up. Keep it current: strike an
item when it lands and add the commit.

## Where things stand (2026-12-09)

- The last release is `v0.5.1` (2026-12-09): Magic Link UX/performance and cropped previews, Claude
  adapter `/resume` receipt and reconnect fixes, Antigravity seamless register auto-approve, visible
  mid-turn fallback, self-exec CWD upgrade handoff, and opt-in `agy_relay`. Anything on `master`
  after it is unreleased (`git rev-list --count v0.5.1..master`).
- The big feature of v0.5.0 is **live boards** (`docs/BOARD.md`): an agent-written HTML page served
  by the web channel, with a chat per part that C3 draws itself (typing, voice notes, files, replies to
  a message, read-aloud), proposals the owner approves in one tap, and parts redrawn in place. Boards
  are reached from a phone through an authenticated HTTPS front (`docs/BOARD.md`, "The authenticated
  HTTPS front").
- The web chat (`docs/WEB.md`) shares the board's voice and speech plumbing.

## 0. Guest access (the owner's priority)

Today the only way to let someone message the bot is the allowlist, and everyone on it is a full
operator: they can answer any session's permission prompts, run `/status`, `/queue` and `/drain`,
see broker notices, and get every command C3 adds later. Build a guest role before giving anyone
else access:
- The maintainer defines what a guest may do (commands, chats, which sessions they reach, notices,
  prompts), default deny: a new command is operator-only until the guest policy grants it.
- Every inbound from a guest is marked as a guest's, in the line the session reads and in the MCP
  data, so the agent treats it as an outside person, never as the owner's instruction.
- Design first (roles, where the policy lives in `mappings.json`, how each command and inbound kind
  checks it, tests), record the ruling in `DECISIONS.md`, then build.

## 1. Ship boards as a release

The gaps between what runs today and a release, roughly in order:

1. **Recording wave on Android Chrome.** While the owner records, the shell draws a level meter
   (bars plus a ring around the mic) from a Web Audio `AnalyserNode` (`internal/channel/web/board.js`,
   `listen()` and the `WAVE` constants). On at least one Android phone the `AudioContext` created in the
   mic tap stays `suspended` and ignores `resume()`, so the wave stays flat; the recording itself
   (`MediaRecorder`) is fine. Three fix rounds failed, so redesign rather than patch: first write down
   how Android Chrome treats an `AudioContext` made before or after `getUserMedia` resolves, then pick
   one of: a fresh context per recording created after the stream arrives (closed afterwards); the
   analyser connected through a zero gain to `destination`; or a meter that doesn't use Web Audio. The
   shell sends one diagnostic line per voice note in the `X-Voice-Meter` header
   (`state=…;rate=…;frames=…;zero=…;peak=…;floor=…;lit=…`), which the broker logs as
   `board: "<name>" voice meter …`; `zero == frames` with `state=suspended` is the failure. Seen on the
   phone: with the first wave build, `state=suspended … peak=-52 lit=153` (some levels); after the
   resume fix (`6409ce1`, resume on `statechange` and on every 100 ms bar),
   `state=suspended;frames=3657;zero=3657;peak=-120;lit=0`. `scripts/board/check-voice.mjs` has a
   suspended-context case and passes, yet the phone fails, so the check doesn't reproduce Android:
   only a real Android recording proves a fix.
2. **Flaky broker tests** (below). Each one costs a pre-commit rerun.
3. **Docs and release notes:** README's board section, `docs/BOARD.md` read through once against the
   code, release notes per `AGENTS.md`, and the `plugins/c3/.claude-plugin/plugin.json` version bump.
4. **Sign-in for anyone else.** A board is reachable on the owner's tailnet or through their own
   authenticated front. Boards leave preview once any user can open them from a phone: their own
   front, or a C3-issued link over a tunnel. Never a public, unauthenticated listener. `ROADMAP.md`
   has the gate. (v0.5.0 shipped boards as an opt-in preview without it, on the maintainer's call.)
5. **Small UX items** found in daily use:
   - Read marks are per browser (shell-origin storage; a first visit counts everything as read).
     Server-side marks per viewer would follow the owner across devices.
   - A reply target that leaves the 500-entry log while a recording is running.
   - A press on the mic or any chat sheet button inside its 500 ms settle window is dropped with no
     feedback.
   - Some file types get the extension their bytes show (a `.docx` arrives as `.zip`).
6. **Validation:** use boards for real work on a few projects, and give the release one independent
   end-to-end review before tagging.

## 2. Board features after the release

- Others watching a board, and (if the owner allows) typing. The residual frame leaks in
  `docs/BOARD.md` must be closed first.
- A C3-drawn Approve that the page can't press.
- Boards for CLIs whose host turns C3's tools off (including the T3 adapter below).
- Handing a board to a new conversation; page history past 500 entries.
- Reply options for agents: today harnesses send buttons; research where polls and rich text fit
  and put it in the MCP instructions.

## 3. T3 Code adapter

A first-class adapter for T3 Code sessions is ruled to live in this repository (`DECISIONS.md` D046). T3 Code becomes the main path,
and the direct CLI path stays working as the fallback. Nothing is built yet; the design starts from
how T3 hosts a Claude thread and how its approval prompts reach the owner. Boards for T3 threads come
after it.

## 4. Unfinished work and leftovers

- Branch `board/sheet-guard-wip`: superseded by the finished sheet-button guard
  (`scripts/board/check-sheet.mjs`); delete it.
- Codex resume delivery: on a resumed Codex TUI, `resolveCodexThreadID`
  (`cmd/c3-codex-adapter/recover.go`) can't tell the short-lived empty startup thread from the
  resumed one, so it caches the wrong thread id or treats the two as ambiguous and falls back to
  pull-only. A September branch fixed it by asking `thread/read` and filtering by history, but as
  written it broke brand-new sessions (a fresh thread with no turns never qualifies, so the 9 s
  budget runs out). Rebuild it against current Codex resume behaviour, with a test for a fresh
  session and one for a resumed one.
- The Grok cross-CLI rig (September) and a narrower guest-DM branch (November) were dropped; the
  guest work is item 0 now.
- Antigravity started from inside another Antigravity's shell inherits that session's
  `ANTIGRAVITY_*` variables, so its adapter starts with the outer conversation's id and arms live
  push with the outer process's credentials (seen during the adapter's own probes). The presence
  watcher (`cmd/c3-agy-adapter/presence.go`) switches the identity to the inner conversation once
  it opens, but the push endpoint still points at the outer language server. Antigravity
  does not give these variables to MCP servers (checked on 1.5.25), so a value present at adapter
  startup is inherited; decide whether to ignore it there.
- ~~The Antigravity adapter reports its plugin folder as its working directory~~ — fixed (`6c3c23c`,
  `7810ee9`): reads parent `agy` workspace `cwd` on Linux and transfers claims across self-exec
  upgrades when `cwd` changes.
- An Antigravity recovery answer is applied without checking that its conversation is still the
  open one (`fireRecover` and `dispatchRecoverSessionResult` in `cmd/c3-agy-adapter/main.go`).
  If the conversation switches before the broker answers, the old topic's routes and
  remembered attach stay in place until the switch's own answer replaces or clears them, and a
  reconnect in that window replays the old topic. The broker answers in milliseconds and the
  presence watcher polls once a second, so it has not been seen; tag the pending request with
  its conversation id and drop a stale answer.
- Left from the v0.5.0 release audit (none blocks the release):
  - A failed board voice note can't be recovered as C3 says: `retranscribe` asks the output route's
    STT inbox (Telegram), not the board's, and `download_attachment` looks in `board-files`, not
    `voice` (`internal/broker/queue_dispatch.go`).
  - `attachmentRoute` (`internal/broker/handler.go`) falls back to the output route without asking
    whether its channel could own the file id: with a board as output and a topic held, a Telegram
    file id goes to the board and fails.
  - Boards a restart keeps in the record without claiming them (auto-attach off, or not claimable
    then) drop out at the next record write: a second `recover_session` with the same id turns
    {topic, board} into {topic} (`internal/broker/handler.go`, the quiet path).
  - The Claude adapter replays one attach, so a session holding a topic and the web chat, attached
    separately, still takes the switch path and posts "Resumed" after every broker restart.
  - After a restart's quiet board re-claim, a recovered board output that was skipped still names
    that board in `resp.Name`; an explicit attach made before the session's id arrives records only
    what is held, so its boards drop out of the record.
  - Board shell: a sheet the page opens still moves the focus to the shell (its title), so after the
    settle time Tab, Tab, Enter meant for a page form can pick the first quick answer. Leaving the
    focus in the frame instead stops Escape from reaching the shell; it needs another way to shut.
  - Board shell: a quote line of only control, private-use or unassigned characters is blank to the
    broker but shown by the shell (harmless: shown, not hidden). The Codex and Antigravity adapters'
    branch for a restart's reported route set has no test. `TestPersistenceRoundTrip`
    (`internal/channel/web/persist_test.go`) failed once under `-race`, then passed 15 runs alone.
  - Board shell: a keyboard click on a sheet button and Enter in its box are still judged when the
    shell gets round to them, so a page sharing the shell's thread (phones) could hold it busy past
    the settle time; taps are timed by their input time since v0.5.0. The "agent is typing" row
    moves the quick answers and Close 22 px with no settle, and the page can predict its 10 s hide.
  - Board shell: the toolbar mic tapped while "Finding what you marked…" shows records for `general`
    without the selection; long recordings are matched by an `X-Voice-Recording` id the shell never
    sends (empty ids match); a 20 MB file gets the voice note's 95 s deadline; a pencil selection is
    stamped with the revision current on arrival, not the one drawn on.
  - Antigravity: live push passes the message text in `agentapi`'s argv, readable by other local
    users in `/proc/<pid>/cmdline` while it runs; after a self-exec upgrade the CSRF token stays in
    `/proc/<pid>/environ` (`C3_MCP_RESUME_STATE`) for the life of the adapter.
  - Antigravity: the owner alias names a process, not a conversation, for up to 12 h, so an adapter
    restarted under the same agy (MCP restart) while agy holds no presence lock adopts the previous
    conversation until the next learn; skip the alias when agy's fds were readable and held no lock.
  - `cmd/c3-dcode-adapter` (`uniqueLiveEventSocket`) still falls back to "the only live socket", the
    flaw fixed for Antigravity's push socket.
  - Antigravity as PID 1 (a container's entrypoint): the push listener admits nobody and discovery
    skips pid 1, so live push is off there (documented in ADAPTERS.md); admit it if containers matter.
  - Antigravity tests: `TestReparentedAdapterTrustsNoOwner` passes with the reparent guard removed
    (its owner is no ancestor anyway), and nothing pins the `it.claim != nil` check in `push.go`.
  - Antigravity delivery: ~~a wake error drops "already shown"~~ (fixed in `6c3c23c`); time a
    message waits in `deliverCh` is not taken from its work budget.

## Claude Desktop adapter: open probes

Beyond the real-Windows checklist in `docs/DESKTOP.md`:
- A Windows node needs its own bot token (a second broker on one token gets 409).
- When the Code tab rejects `ui/message` because the composer holds a draft, is it an RPC error or
  `isError` on the result, and can it raise a consent dialog? A short DevTools capture would let the
  panel tell "composer busy" from a real decline.
- `ui/request-display-mode {mode: "pip"}` is unverified on the Linux beta.
- The panel takes a topic name only, so it can't watch the DM route.
- If Desktop ever calls `prompts/get` more than once per `/fetch-queue`, the consuming default would
  drop messages; switch it to peek if that is seen on a device.

## Known flaky tests

These pass alone and fail under load (timing waits), mostly in `internal/broker`:
`TestNegotiatedWorkerDeadlineHeldOnceAndLiveness`, `TestControlledRestartCapRacesAnswerExactlyOnce`,
`TestVoiceFetch_HandlerUnavailableParksUntilRestored`, `TestHandleObserve_ReservesItsLargerEnvelope`,
`TestInjectedMidTurnExactlyOnce`, and under `-race`
`TestSourceSchedulerRestartTargetsKeepOwnOccurrenceInReplacement`.
`TestWebHeldCopyAndKeyboardlessPermissionNotice` (`internal/broker/web_plumbing_test.go`) fails under `-count>1` because state
carries over between runs. When the pre-commit `make ci` fails on one of these, run that test alone
(`go test ./internal/broker -run '^Name$' -count=5`) before suspecting the change. Fixing the class
(waiting on conditions, not on time) is item 3 above.

## How work is checked here

- `make ci` is the gate; the pre-commit hook (`make hooks`) runs it. Save its output to a file and
  grep for `FAIL`: the output is long.
- Board and web chat browser checks run the real Go routes against headless Chromium with a fake
  microphone, nobody in the loop: `node scripts/board/check-voice.mjs .`,
  `node scripts/board/check-speak.mjs .`, `node scripts/board/check-webchat.mjs .`, `node scripts/board/check-pencil.mjs .`, `node scripts/board/check-live.mjs .`, `node scripts/board/check-magic-link.mjs .` from the repository
  root (Node 20+, Chromium or `$CHROMIUM`, ffmpeg). Add `--shots <dir>` for screenshots. They start
  `TestBoardBrowserHarness` / `TestWebChatBrowserHarness`, which serve the routes with a fake agent.
- Building in a git worktree: `GOFLAGS=-buildvcs=false` (the build stamps VCS data and fails in some
  worktree layouts).
- Deploy a local build with `make install && c3-broker restart`; the restart bounces every attached
  session for a few seconds, so ask the maintainer first.
- The live cross-CLI matrix (`docs/TESTING-LIVE-MATRIX.md`) takes hours and starts real CLI sessions;
  run single cells, and leave full runs to the maintainer's own terminal.
