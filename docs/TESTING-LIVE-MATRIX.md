# Live delivery matrix

Maintainer-run live checks against real host CLIs, outside the coding sandbox.
Unit tests cannot establish a new host record shape.

## Claude Code matrix

`scripts/live-matrix/run.sh` drives a real Claude Code binary against an
isolated `c3-broker test-serve` instance (`scripts/live-matrix/README.md`).
The Cartesian product is **180 cells**: transport × arrival state × session ×
kind × burst (`126` feasible, `54` structurally N/A). `run.sh --list` enumerates
every cell; `REPORT.md` keeps infeasible cells as N/A.

| Axis | Values |
| --- | --- |
| Transport | `channel` (dev-channels flag); `inbox` (flagless, owning-session socket); `fetch` (pull-only, peer env stripped by the proxy) |
| Arrival state | `idle`; `foreground` Python sleep; `background` Python sleep; `startup` before `notifications/initialized`; `reconnect` after `/mcp` reconnect |
| Session | `fresh` (no transcript at arrival); `resumed` (`--continue`) |
| Kind | `text`; `voice` (local placeholder + delayed transcript); `photo` (attachment metadata) |
| Burst | `single`; `double` (two messages inside debounce) |

`fresh` is feasible only for `idle` and `startup`; `foreground`, `background`
and `reconnect` require an existing transcript (`54` structural N/A). An
unavailable inbox socket, blocking host prompt, missing readiness signal, auth
error or failed setup is a `FAIL` with retained evidence, never N/A.

What `scripts/live-matrix/collect.py` checks per feasible cell:

- **Channel and inbox:** each injected source is attempted once on the expected
  transport, confirmed within 15 s via an accepted host intake record (enqueue
  and remove records are not extra deliveries, and unaccepted shapes are not
  counted), received once per source, all rows retire, no false Held notice, and
  no automatic `Live route:` chat lines.
- **Fetch:** no live transport offer, rows stay durable while the proxy holds
  the MCP tool result, the host records a successful tool result carrying the
  exact `[C3_FETCH_RECEIPT_V1]` trailer confirmed within 60 s, each injected
  source ID is returned once, and all rows retire.
- **Startup and reconnect:** no broker attempt reservation, delivery or proxy
  channel notification occurs before `notifications/initialized` is released.
  Foreground sleep exceeds the 15 s live window; background setup requires a
  matching `Bash` tool call with `run_in_background=true` and a live marker file.
- **Known harness limit:** `proxy.py` calls `attach` explicitly after
  `notifications/initialized` on every launch, so resumed and reconnect cells
  verify delivery mechanics rather than automatic `recover_session` re-attach.

## Fixtures and collection

`--collect-only` records host shapes without asserting delivery success; its
report says `COLLECTED`, never `PASS`. `--fixtures` exports sanitized records
and sidecar expectations into `cmd/c3-claude-adapter/testdata/claude-<version>/`
for `TestVersionedDeliveryReceiptCorpus`. Unknown shapes stay `accept: null`
with a `TODO:` reason until reviewed from real evidence; never promote inferred
shapes.

Verified captures currently in `cmd/c3-claude-adapter/testdata/`:

- `2.1.263`: tokenless channel user turn (negative) and peer user turn.
- `2.1.266`: channel enqueue, remove (negative) and `queued_command` attachment;
  peer bare enqueue, nested-peer `queued_command` attachment and remove (negative).

## Acceptance for a release

Run these three live checks from your own terminal against the candidate build
before tagging a release, and record each check's **date** and **host version**
in the release notes (see also `docs/OPERATIONS.md`):

- [ ] **Claude Code (10-feasible-cell subset)** — 12 matched, 10 feasible, 2 N/A,
  16 Claude sessions (~15–20 minutes):

  ```sh
  scripts/live-matrix/run.sh --cell '[ci]*-[ifs]*-*-text-single'
  ```

  All 10 feasible cells must `PASS` in `REPORT.md` (`| Cell | Result | Reason |`);
  `FAIL`, `COLLECTED` and `NOT RUN` never count as acceptance. The full 126-cell
  matrix (`scripts/live-matrix/run.sh --output "$PWD/local-notes/live-matrix-release"`,
  ~2–4 hours) is optional — run it when changing delivery transports, receipt
  parsing or testing a new major Claude Code version, and re-run failures with
  `--cell`.

- [ ] **T3 Code (Linux)** — live end-to-end run against the installed T3 and
  Claude (~10 minutes; starts its own scratch T3 and broker and never touches
  the user's own T3):

  ```sh
  C3_T3_LIVE=1 go test -count=1 -timeout 30m -run '^TestLiveT3$' -v ./cmd/c3-t3-adapter
  ```

- [ ] **Codex** — live thread-identity check against the installed Codex
  (scratch home, stand-in model, no account; ~1 minute):

  ```sh
  C3_LIVE_CODEX=1 go test -count=1 -run TestInstalledCodex ./cmd/c3-codex-adapter
  ```

- [ ] Record the date and host version of each check in the release notes, and
  review any newly captured fixtures before extending receipt shapes.
