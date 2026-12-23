# Work plan

What to do next, in order. `ROADMAP.md` holds the longer-term features and `DECISIONS.md` the
rulings; this file is the near-term plan for whoever picks the work up. Keep it current: strike an
item when it lands and add the commit.

## Where things stand (2026-12-14)

- The last release is `v0.5.2` (2026-12-14): full Antigravity CLI parity with Claude Code (conversation
  isolation, unattended `agy_relay` + Telegram/crisp defaults, `agy-resume` interactive picker and MCP
  readiness gate, `agy-title` live topic + subagent/task indicators, zero-token quota alerts, receipt
  drift & reconnect hardening, auto-update plugin refresh), Magic Link UX/crop rendering polish with
  confirmed-route Telegram mirroring, and unified board failure/recording/signed-out hardening.
  Anything on `master` after it is unreleased (`git rev-list --count v0.5.2..master`).
- The big feature of v0.5.0 is **live boards** (`docs/BOARD.md`): an agent-written HTML page served
  by the web channel, with a chat per part that C3 draws itself (typing, voice notes, files, replies to
  a message, read-aloud), proposals the owner approves in one tap, and parts redrawn in place. Boards
  are reached from a phone through an authenticated HTTPS front (`docs/BOARD.md`, "The authenticated
  HTTPS front").
- The web chat (`docs/WEB.md`) shares the board's voice and speech plumbing.
- **Upload links** (`docs/WEB.md`, "Upload links") are built and unreleased. Left: a check on real phones (Chrome on
  Android, Safari on iPhone: a change of network, a locked screen, a folder), an attach button in the web chat, and
  board files over 20 MB through the same engine.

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
   - ~~A reply target that leaves the 500-entry log while a recording is running.~~ — fixed (`384fd16`):
     `giveBack` parks replies in a WeakMap until recording finishes and drops/retries stale plain reply
     refs when a 500-line flood evicts the target.
   - A press on the mic or any chat sheet button inside its 500 ms settle window is dropped with no
     feedback.
   - ~~Some file types get the extension their bytes show (a `.docx` arrives as `.zip`).~~ — fixed
     (`8316e91`): the owner's own extension is kept.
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
- ~~A resumed Codex conversation often doesn't get its topic back~~: fixed. Codex starts the adapter
  before it lists the thread, so the one question at startup lost that race about half the time, and
  after `/resume`, `/new` or `/fork` inside Codex the old thread stays loaded, so "exactly one loaded
  thread" never held (there is no empty startup thread any more). The adapter now recognises its own
  thread (`docs/CODEX-NATIVE-QUEUE.md`). Left, all in the launcher (`cmd/codex`):
  - `codex resume` with `-s`, `-a` or `--dangerously-bypass-approvals-and-sandbox` doesn't start: Codex
    refuses permission flags on a remote resume. Say so plainly.
  - C3's own tools ask for approval in the terminal, once per tool.
  - The app-server listens on loopback without a token.
  - `migrate-nfs-db` is missing from the pass-through commands, and `-a`, `--env` and
    `--local-provider` from the options that take a value.
  - After `/new`, the refusal for a topic the old conversation still holds should say that it may be
    in the same Codex window.
  - Not checked: a resume with a real account.
- The Grok cross-CLI rig (September) and a narrower guest-DM branch (November) were dropped; the
  guest work is item 0 now.
- ~~Antigravity started from inside another Antigravity's shell inherits that session's
  `ANTIGRAVITY_*` variables~~ — fixed (`e58f36b`): adapter, hooks, and push endpoint isolate to the
  parent `agy` process's conversation.
- ~~The Antigravity adapter reports its plugin folder as its working directory~~ — fixed (`6c3c23c`,
  `7810ee9`): reads parent `agy` workspace `cwd` on Linux and transfers claims across self-exec
  upgrades when `cwd` changes.
- ~~An Antigravity recovery answer is applied without checking that its conversation is still the
  open one~~ — fixed (`1b5a125`): monotonic `convEpoch` tags recovery requests and drops stale answers
  when the conversation switches before the broker responds.
- Left from the v0.5.0 release audit (none blocks the release):
  - ~~A failed board voice note can't be recovered as C3 says, and with a board as output a Telegram
    file id goes to the board~~ — fixed: `download_attachment` and `retranscribe` go to the held
    route whose channel gave out the id (`attachmentRoute`, `internal/broker/handler.go`).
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
  - ~~`cmd/c3-dcode-adapter` falls back to "the only live socket"~~, always another window's: fixed,
    only a parent process's socket counts.
  - Grok has the same flaw: `cmd/c3-grok-adapter/leader.go` takes the only session in the folder, then
    the only live one, for recovery and live push. In leader mode the parent process proves nothing,
    so find out first how Grok can name the session; removing the guess alone turns live push off.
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
carries over between runs. When the pre-commit hook or `make ci` fails on one of these, run that test
alone (`go test ./internal/broker -run '^Name$' -count=5`) before suspecting the change. Fixing the class
(waiting on conditions, not on time) is item 3 above.

## How work is checked here

- `make ci` is the full gate; the pre-commit hook (`make hooks`) runs it without the cross-builds.
  Save its output to a file and grep for `FAIL`: the output is long.
- Board and web chat browser checks run the real Go routes against headless Chromium with a fake
  microphone, nobody in the loop: `node scripts/board/check-voice.mjs .`,
  `node scripts/board/check-speak.mjs .`, `node scripts/board/check-webchat.mjs .`, `node scripts/board/check-pencil.mjs .`, `node scripts/board/check-live.mjs .`, `node scripts/board/check-magic-link.mjs .`, `node scripts/board/check-upload.mjs .`, `node scripts/board/check-samples.mjs .` from the repository
  root (Node 20+, Chromium or `$CHROMIUM`, ffmpeg). Add `--shots <dir>` for screenshots. They start
  `TestBoardBrowserHarness` / `TestWebChatBrowserHarness` / `TestUploadBrowserHarness`, which serve the routes with a fake agent.
- Building in a git worktree: `GOFLAGS=-buildvcs=false` (the build stamps VCS data and fails in some
  worktree layouts).
- Deploy a local build with `make install && c3-broker restart`; the restart bounces every attached
  session for a few seconds, so ask the maintainer first.
- The live cross-CLI matrix (`docs/TESTING-LIVE-MATRIX.md`) takes hours and starts real CLI sessions;
  run single cells, and leave full runs to the maintainer's own terminal.
