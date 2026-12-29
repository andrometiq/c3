# AGENTS.md — C3

Guidance for AI coding agents (and human contributors) working in this repository.
Start here, then read `README.md` for the full picture.

## What C3 is

C3 bridges chat channels (Telegram today) to coding-CLI sessions (Claude Code, Codex,
and more) through one broker daemon plus a set of per-CLI MCP adapters, with
topic-based routing so many sessions can share one chat. Written in Go. See `README.md`
and `docs/` for the architecture.

## Session start

1. `README.md` — what C3 is and the architecture.
2. `docs/WORKPLAN.md` — what to do next, in order, with known bugs and flaky tests.
   Unfinished work lives on branches, not on `master`.
3. `ROADMAP.md` — future and not-yet-built work.
4. `DECISIONS.md` — decisions taken and their rationale.
5. If you keep a local, gitignored `WORKLOG.md`: `sed -n 1,12p WORKLOG.md; grep '^## ' WORKLOG.md | tail -5`,
   then read only the last entry. Never read the whole file.

## Build · test · check

- Build:   `go build ./...`   (or `make`)
- Test:    `go test ./...`    — hermetic; no network required
- Vet:     `go vet ./...`
- Format:  `gofmt -l .` should print nothing
- Full gate, before a push: `make ci` (`scripts/ci.sh check test cross`)
- Install the pre-commit hook once per clone: `make hooks`. It checks the exact staged tree with
  `scripts/ci.sh check test`: format, build, vet (also for Windows, macOS and linux/arm64) and the Go,
  speech and live-matrix unit tests (Python 3), but not the six release cross-builds, which `make ci`
  and hosted CI run.

Keep the tree green: build + `go test ./...` must pass before a change is considered done.

- `make ci` prints a lot: save it to a file and grep for `FAIL`. A few broker tests are flaky under
  load (`docs/WORKPLAN.md`, "Known flaky tests"); rerun such a test alone before blaming a change.
- In a git worktree, build with `GOFLAGS=-buildvcs=false`.
- Boards and the web chat have browser checks against the real routes, with a fake microphone and
  nobody in the loop: `scripts/ci.sh browser` runs all of `scripts/board/check-*.mjs`, one is
  `node scripts/board/check-voice.mjs .`. Run them after any change under `internal/channel/web/`; the
  hook doesn't, hosted CI does.

- Install with `make install` (or `/c3:build`): it stamps the build identity; a plain `go install`
  stamps `dev`.
- Deploy a local build with `make install && c3-broker restart`. One broker serves every attached
  session, so restarting it bounces them all for a few seconds. Ask the maintainer before
  redeploying a broker that live sessions use.

## Releases

- Versioning (D065): pre-1.0, patch releases (`v0.X.Y`) carry bugfixes, CI/reliability work, and
  small UX tweaks on existing surfaces; minor releases (`v0.X.0`) mark major milestones or new
  headline surfaces.
- A release is a pushed `v*` tag: the release workflow builds the GitHub Release and the updater
  reads the latest release. Pushing the default branch or redeploying a local broker is not a
  release. An untagged local build may report release version `dev`, and a local deploy alone
  never shows that anything was published.
- The tagged commit needs a full CI run first, or the release workflow stops before building:
  `gh workflow run ci.yml --ref <branch whose newest commit is the one to tag>`, then wait for green.
  A full run has the race detector on; the weekly run does the same but doesn't
  count for a release. If only a known flaky test failed, use "Re-run failed jobs" on that run. If the
  tag went first, start the run, then re-run the release job.
- Every release has notes, and the annotated tag message is where they live. The notes file is
  line 1 `vX.Y.Z — <one-line summary>` (shown by `git tag -n`; the release page title stays the
  bare tag), line 2 blank, then the user-facing note, which the release page shows exactly as
  written. Keep it short and grouped: a few bold group lines (what users get first, then fixes and
  internals) with one-line items under each, plain words, no implementation detail, and an upgrade
  line last. Write each paragraph and list item on one line, `- Fixed the stuck voice queue.`
  style: GitHub shows every newline in a release body as a line break, and a wrapped line that
  starts with `>` becomes a quote. Older tag messages are hard-wrapped; don't copy their shape
  (their release pages were fixed by hand, `gh release view vX.Y.Z --json body`).
  - Create the tag with `git tag -a --cleanup=verbatim vX.Y.Z -F <notes file>`; the default
    cleanup deletes `#` heading lines. Preview with `scripts/release-notes.sh vX.Y.Z` before
    pushing the tag.
  - The release workflow refuses a lightweight tag, a first line that doesn't name the tag, a
    non-blank line 2, an empty note and an unclosed code fence, before building anything. To
    recover, re-create the tag with `git tag -a -f --cleanup=verbatim …` and force-push that one
    tag on the maintainer's word; the push re-runs the workflow. A transient failure needs only
    "Re-run failed jobs". Wrong notes on a release that already went out are fixed with
    `gh release edit vX.Y.Z --notes-file <file>`, not by re-tagging; start the file from
    `gh release view vX.Y.Z --json body --jq .body`, because the workflow appends GitHub's
    **Full Changelog** link after the tag's notes and an edit from the tag alone drops it.
- Every release bumps `version` in `plugins/c3/.claude-plugin/plugin.json` in its release commit:
  marketplace users only get new plugin files (commands, hooks) on a version change. v0.2.0 to
  v0.4.0 changed plugin files without a bump.
- Check a release against what users receive (the latest GitHub Release), not the local deploy.
- Tags and pushes happen only on the maintainer's word.
- Before any push, besides the secrets scan, grep the push diff and its commit messages for the
  maintainer's keep-out terms (personal names, hosts, accounts and downstream project names; the
  maintainer keeps the list privately, so ask for it). Secret scanners have missed infrastructure
  strings here.

## Where to read

- `docs/WORKPLAN.md` — the near-term plan.
- `docs/OPERATIONS.md` — running and deploying a broker, inbound that goes missing, tests on a busy
  machine, the live matrix, speech to text, and the checklist before a push.
- `docs/BOARD.md` — live boards: routes, the chat C3 draws, voice, trust, storage, the front.
- `docs/WEB.md` — the web chat (and its voice: push-to-talk, spoken replies).
- `plugins/c3/skills/board/SKILL.md` — what an agent is told about writing and answering a board.
- `DEBUGGING.md` (root) — where to look when something goes wrong: logs, common flows, past bugs.
  `docs/DEBUGGING.md` — delivery-attempt internals for the broker's legacy and negotiated paths.
- `docs/TESTING-LIVE-MATRIX.md` — live host checks and the pre-release rule (Claude matrix, T3, Codex).
- `docs/` — deeper design: `CHANNELS.md`, `ADAPTERS.md`, `PLUGINS.md`, `COMMANDS.md`, `USAGE.md`,
  `DESKTOP.md`, `INSTALL.md`, `CODEX-NATIVE-QUEUE.md`, `GROK-INJECT.md` (Grok leader inject protocol).
  Root `INSTALL.md` is the agent's install playbook; `docs/INSTALL.md` the human walkthrough.

## Launching Claude Code with C3

Inbound Telegram messages render live only when Claude Code starts with
`claude --dangerously-load-development-channels=plugin:c3@c3` (append `--resume` or
`--resume <id>` to resume). Why, and the settings it needs: `docs/INSTALL.md` Step 4.
Give the maintainer the full command; never suggest an alias for it.

## Conventions

- Discuss non-trivial changes before building; the maintainer makes the final call.
- Commit style: `<area>: <imperative one-line summary>` (`board:`, `broker:`, `web:`, `docs:`, … or
  `c3:` for a change across areas), then a short body explaining *why*.
- This is a PUBLIC repository. Never commit secrets, credentials, personal names or home
  paths, or internal infrastructure hostnames/IPs. Keep committed docs generic.
- Prefer small, reviewable commits that keep the build and tests green at every step.
- Build features asked for by a downstream project as generic, adapter-agnostic C3 features. No
  downstream project names in code, docs, tests, fixtures or commit messages.
- Identity checks ("is this the same session / route / process?"): an unknown or empty identity
  never matches another unknown one, and identity is settled before anything that depends on it is
  answered. When a root cause points at a class of bug, sweep for the class in the same change or
  file it as owned work.
- Chat notices: if a notice would later need editing and that edit needs new durable state (for
  example a sent-message registry that survives restarts), don't send it; carry the information
  on a message that is sent anyway.
  Three exceptions:
  - The list of what an agent does now. C3 keeps the number of the open message in memory only and
    deletes it at an ordered stop. After a crash it stays as it is, and the work goes on in a new
    one. Its lines stay true.
  - A voice note's "Transcribing…" message. C3 keeps its number in memory only and turns it into
    the transcript, or a stop notice at an ordered stop. After a crash it stays as it is, and the
    words come as a new message.
  - A T3 queued-message waiting card (D066). C3 keeps its number in memory only while the owner's
    message waits behind an active turn in a non-guest Telegram chat, and deletes it (falling back
    to `"⏳ Still waiting — use /t3 waiting."`) on clear, route disconnect/move, or an ordered
    stop. After a crash it stays as it is and stale taps fail cleanly.
  Never store any of these numbers, and don't take this as leave for another message.
