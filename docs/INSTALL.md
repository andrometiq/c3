# Installing C3

Set-up steps for someone who has never run C3 before. Five minutes if everything goes well. If you've already used C3 and you're upgrading, skip to the bottom.

> This is the verbose human walkthrough. The agent-driven playbook (paste one
> `follow …` line and let Claude Code run it) lives in the top-level
> [`INSTALL.md`](../INSTALL.md), which also has the environment/platform routing
> table in its §0.

## What setup changes on your machine

For the Claude Code path below (default paths shown; C3 respects XDG overrides):

- **Binaries and assets:** Step 2 copies the eleven core binaries and runtime assets under `~/.local/bin`, and stages the optional Codex launcher at `~/.local/libexec/c3/codex`. Building from source (Step 2) runs `go install` into `$GOBIN` or `$(go env GOPATH)/bin`. Remove those C3 binaries/assets to undo; remove a source clone separately if you created one. Installing `claude-shim` itself does not replace `claude`.
- **Plugin:** Step 1 registers the marketplace and installs C3 through Claude Code's plugin manager. Undo inside Claude with `/plugin uninstall c3@c3` and `/plugin marketplace remove c3`.
- **Configuration:** setup creates `~/.config/c3/mappings.json` (0600), with a one-generation `mappings.json.bak` on rewrites, for the token, pairing allowlist, groups, and mappings. Restore a saved config to undo edits, or remove these files when retiring C3.
- **Voice keys (optional):** `setup stt` writes `~/.claude/stt.env` (0600), creating its parent directory if needed. Restore your previous file or remove the added keys to undo.
- **Claude settings:** Step 4 merges `channelsEnabled: true` and the C3 entry in `allowedChannelPlugins` into `~/.claude/settings.json`; the Go setup command does not edit these keys. Remove the C3 entry and restore the previous `channelsEnabled` value to undo, preserving other plugins' settings.
- **Launcher symlink (optional, default off):** only an explicit yes or `setup finish --claude-shim` creates/replaces `~/.local/bin/claude` → `claude-shim`, and may save the previous executable target in `~/.config/c3/claude-shim.json`. Undo with `c3-broker uninstall-claude-shim`; restore a previous Claude link if needed, then remove the shim config (Step 4.5).
- **Start with the computer (optional, default off):** only an explicit yes or `c3-broker service on` writes the service of Step 5C. Undo with `c3-broker service off`.
- **Broker runtime:** setup restarts the broker with the new config. It creates runtime socket/PID/capability files and state under `~/.local/state/c3` (including queue and Telegram offsets). Uninstall the host plugin and stop the broker before deleting C3 runtime/state files; deleting the queue discards held messages. See Uninstalling below.

## Choose your environment and platform

C3 runs under three host environments. Pick yours — the binary install and
Telegram config are shared; only the host-integration wiring differs.

| Environment | What it is | Host integration | Inbound |
|---|---|---|---|
| **Claude Code (CLI)** | the `claude` terminal CLI (on Windows, the `claude.exe` bundled inside Claude Desktop) | plugin marketplace + dev-channels flag (Steps 1, 4, 4.5) | live push on Linux/macOS; **poll-only** on Windows (beta) |
| **Claude Desktop** | the desktop app's **Chat / Code** tabs | `c3-broker install-desktop` (see [`DESKTOP.md`](DESKTOP.md)) | **poll-only** — `fetch_queue` |
| **CoWork** | Claude Desktop's **Cowork** tab (± hourly poll task) | same `install-desktop` | **poll-only** + optional scheduled poll |

Codex is an optional add-on to any of these (Step 5). **Grok Build**, the **Antigravity
CLI**, **Cursor Agent CLI**, and **dcode** (deepagents-code) are supported too — same
binaries, same config, one extra command each (Step 5B).

**Platform support.** **Linux is primary and fully supported.** **macOS** is
supported (prebuilt binaries). **Windows (Claude
Desktop + the bundled Claude Code) is beta** — it works and the known
Windows bugs are fixed, and the release does publish prebuilt Windows tarballs,
but inbound is poll-only (`/c3:fetch-queue`) and the Windows binaries are
cross-compiled without a clean-room CI pass. Windows-specific deltas are collected in the **Windows
(beta)** section below; skip the steps that don't apply (Step 5C, shell-rc `PATH`)
there.

The steps below are the **Claude Code (CLI)** path. For **Claude Desktop /
CoWork**, do the shared Prerequisites + Steps 2–3 (binaries + config), then
follow **[`DESKTOP.md`](DESKTOP.md)** for the `install-desktop` wiring instead
of Steps 1, 4, and 4.5.

## Prerequisites

You need:

- **Prebuilt binaries** (Linux, macOS and Windows, amd64/arm64) are attached to each release tag — the default path needs no toolchain. **Go ≥1.25** is only required if you build from source (contributors, or a platform without a prebuilt tarball): `go version` should print `go1.25` or newer. (The `go` directive in `go.mod` pins `1.25.0`; older toolchains will fail the build or silently auto-download 1.25.)
- **A Telegram bot + group, set up per the checklist below.** Five minutes if you've done it before, ten if not. (Why these steps: the bot needs to read every group message, send into topics, and create/rename/close topics — so it is promoted to admin with **Manage Topics**, and privacy mode is disabled in BotFather as belt-and-braces so it still reads messages even if admin promotion was fumbled.)

  Use **Telegram Desktop, iOS, Android, or macOS** for the group-side steps — *not Telegram Web*. Web's Topics-enable and admin-rights UIs are incomplete.

  1. **Create the bot.** Message `@BotFather` → `/newbot` → pick a display name and a username ending in `bot`. Copy the HTTP token (`1234567:abcdefg...`). Keep it private.
  2. **Disable privacy mode.** Same chat: `/setprivacy` → pick your bot → `Disable`. Without this, the bot only sees messages that mention or reply to it. (Not exposed via the Bot API — must be done in BotFather.)
  3. **Create a Telegram group** (a regular group is fine; it auto-promotes to a supergroup when you turn Topics on).
  4. **Add your bot** to the group.
  5. **Enable Topics** in group settings. Do this *before* the next step — "Allow create topics" only appears in the admin checklist once Topics are on.
  6. **Promote the bot to admin** with these rights checked: **Manage Topics**, **Send Messages**, **Delete Messages**, **Pin Messages**. Everything else off.

  Setup needs the group. Afterwards you can have your projects as topics of your own private chat with the bot instead, and leave the group unused: see [Your projects in your private chat](USAGE.md#your-projects-in-your-private-chat).
- **Your phone (or any Telegram client)** for pairing. Setup discovers your user id and the group's chat id automatically: you send a short code to the bot in DM, and another in the group. No id hunting.
- **For Codex integration:** Codex CLI installed (typically via `npm install -g @openai/codex` or similar). The C3 launcher will detect it. NVM users: take note — long-running shells hash `codex` to your NVM path, so the install step below symlinks both `~/.local/bin/codex` and the NVM bin path.
- **For voice transcription (STT plugin):** the shipped first-class STT plugin runs a four-provider chain: Gemini 3.7 Flash (OpenRouter) → Soniox Async v5 → ElevenLabs Scribe v2 → Sarvam Saaras v3. Providers without a configured key skip immediately; the first non-empty transcript wins, and `C3_STT_CHAIN` overrides the order. The plugin lives at `plugins/c3/stt/`; the broker subprocesses `python3` to run it. You need:
  - `python3` on PATH (3.11+ recommended).
  - An API key for at least one provider in the location that provider documents; `~/.claude/stt.env` is loaded by the shipped handler. Setting only one key works; the other providers are skipped.
  - No model downloads — the four bundled providers are remote APIs.

  If you don't need voice, set `mappings.json:plugins.stt.enabled=false` and skip the API keys. You can swap in a custom handler (whisper, local, anything that matches the argv contract) by setting `plugins.stt.handler_path` to your own script — see `docs/PLUGINS.md`.
- **For voice synthesis (TTS plugin):** `~/.claude/tts.env` is optional. Put `OPENROUTER_API_KEY`, `SARVAM_API_KEY`, and/or `ELEVENLABS_API_KEY` there; any of those three missing from `tts.env` falls back to its existing value in `~/.claude/stt.env`. Web chat and boards synthesize spoken replies through this plugin (automatically when Voice is on in web chat, or on demand via play buttons). Use `c3-broker tts check` to inspect availability and `c3-broker tts say <text> > reply.mp3` for a local test.

## Step 1: Install the Claude Code plugin

Add C3's marketplace straight from GitHub and install the plugin:

```
/plugin marketplace add Andrometiq/c3
/plugin install c3@c3
/reload-plugins
```

When `/plugin install` prompts for **user** vs **project** scope, choose
**user** — that makes C3 available in every Claude Code session, not just this
project.

> **Contributors / building from source:** if you want to build the binaries
> yourself or hack on C3, clone the repo into a **durable** location and add
> *that clone* as the marketplace instead (the plugin cache from a GitHub add
> doesn't carry the Go source `/c3:build` needs):
> ```bash
> git clone https://github.com/Andrometiq/c3 ~/.local/share/c3
> ```
> then `/plugin marketplace add ~/.local/share/c3`. `/c3:build` compiles from
> this directory on every build, so pick a stable path (not `~/Downloads` or
> `/tmp`) and don't move or delete it.

## Step 2: Get the binaries onto your PATH

C3 ships twelve Go binaries:

- `c3-broker` — the daemon
- `c3-claude-adapter` — Claude Code MCP server
- `c3-codex-adapter` — Codex MCP server
- `c3-grok-adapter` — Grok Build MCP server
- `c3-agy-adapter` — Antigravity CLI MCP server
- `c3-cursor-adapter` — Cursor Agent CLI MCP server (the `install-cursor` target)
- `c3-dcode-adapter` — dcode (deepagents-code) MCP server (the `install-dcode` target)
- `c3-t3-adapter` — connects threads of T3 Code (`c3-broker t3 on`, Linux)
- `c3-desktop-adapter` — Claude Desktop MCP server (the `install-desktop` target)
- `claude-shim` — the `claude` wrapper that auto-injects the dev-channels flag (symlinked into PATH by `install-claude-shim`; see Step 4.5)
- `codex` — the C3 Codex **launcher**. Deliberately NOT installed by the step below: it is named `codex` so it can take the place of the real one, and this guide puts `~/.local/bin` first on `PATH`, so installing it would silently reroute every `codex` invocation on your machine through C3. Step 5 installs it, and only if you want Codex integration.
- `migrate-legacy` — one-shot migrator from a legacy Python-prototype config layout (only relevant if you have such a config)

**Prebuilt (recommended).** Download the release tarball for your platform,
verify it, and install the binaries plus their `plugins/c3/stt` and
`plugins/c3-grok` runtime assets into a directory on your `PATH`. There is
**no version to edit** — `releases/latest/download/` always resolves to the
newest published release.

`SHA256SUMS` names every tarball of the release, so the block takes the file name
from it, and checks only the one for your platform. If there is none, or the
checksum is wrong, it installs nothing and says `STOP`. Copy the whole block: the
programs alone are not enough, because Desktop, Grok, Antigravity and systemd
need the `plugins` files beside them. The Codex launcher goes to
`~/.local/libexec/c3`, off your `PATH`, for Step 5.

```bash
OS=$(uname -s | tr '[:upper:]' '[:lower:]')
ARCH=$(uname -m); [ "$ARCH" = x86_64 ] && ARCH=amd64; [ "$ARCH" = aarch64 ] && ARCH=arm64
base="https://github.com/Andrometiq/c3/releases/latest/download"
rm -f SHA256SUMS # one from an earlier download would install that release
curl -fsSL -O "$base/SHA256SUMS"
pkg=$(grep -o "c3_[^ ]*_${OS}_${ARCH}\.tar\.gz" SHA256SUMS | head -1); pkg=${pkg%.tar.gz}
curl -fsSL -O "$base/${pkg}.tar.gz"
grep " ${pkg}.tar.gz$" SHA256SUMS > SHA256SUMS.this
if [ -n "$pkg" ] && { sha256sum -c SHA256SUMS.this || shasum -a 256 -c SHA256SUMS.this; }; then
  tar xzf "${pkg}.tar.gz"
  mkdir -p ~/.local/bin/plugins/c3/stt ~/.local/bin/plugins/c3-grok ~/.local/libexec/c3
  for b in c3-broker c3-claude-adapter c3-codex-adapter c3-grok-adapter \
           c3-agy-adapter c3-cursor-adapter c3-dcode-adapter c3-t3-adapter c3-desktop-adapter claude-shim migrate-legacy; do
    install -m 0755 "${pkg}/${b}" ~/.local/bin/
  done
  cp -R "${pkg}/plugins/c3/stt/." ~/.local/bin/plugins/c3/stt/
  cp -R "${pkg}/plugins/c3-grok/." ~/.local/bin/plugins/c3-grok/
  install -m 0755 "${pkg}/codex" ~/.local/libexec/c3/codex
else
  echo "STOP: no tarball for ${OS}/${ARCH}, or its checksum does not match. Nothing was installed."
fi
```

**If the first `curl` 404s, there is no published release to install** — either
none has been cut yet, or the newest one is a **pre-release** (`releases/latest`
deliberately skips pre-releases). Nothing is broken; build from source instead
(next), which needs no release at all.
<https://github.com/Andrometiq/c3/releases> shows what exists. To install a
*specific* older release, swap `latest/download` for `download/<tag>` — e.g.
`.../releases/download/v0.1.0` — and name `pkg` by hand; that pinned form is an
example, not a path this guide keeps current. A release from before guests knows
no guest groups: it doesn't read them, and its next save forgets them, so pair
them with `--guests` again after you come back. Until then don't run
`c3-broker setup finish`, there or here: it lets them in as ordinary groups.

Confirm the install dir (`~/.local/bin` here) is on your `PATH`. (**Windows:** a
prebuilt tarball *is* published — its binaries carry the `.exe` suffix — but
there is no shell rc; set the **User** PATH via the Settings GUI or the
PowerShell snippet in the **Windows (beta)** section. Do not use `setx PATH`.)

**From source (contributors, or a platform without a prebuilt tarball).**
With the repo cloned and added as a local marketplace
(Step 1's contributor path), run `/c3:build` inside Claude Code — a slash
command that installs the eleven core binaries in `$GOBIN` (default `~/go/bin`).
The PATH-shadowing Codex launcher remains opt-in until Step 5. Needs Go ≥1.25.
Confirm `$GOBIN` (or `$(go env GOPATH)/bin`) is on your `PATH`:

```bash
export PATH="$(go env GOPATH)/bin:$PATH"
```

## Step 3: Configure C3

Run setup **inside Claude Code** so the agent can guide you through the whole
flow — bot token, Telegram pairing, and STT keys:

```
/c3:setup
```

Prefer this over the bare terminal. If you're not in a Claude Code session,
the standalone equivalent is `c3-broker setup` — it collects the same
`mappings.json` fields, just without the agent walking you through it.

The guided flow walks through:

- Your bot token (the `1234567:abc...` string).
- **DM pairing** — you send a short code to the bot in DM; setup discovers and records your user id (`dm_chat_id`, `master_user_id`, and the operator allowlist entry) automatically.
- **Group pairing** — you send another code in the (Topics-enabled) group, as yourself, not as an anonymous admin; setup discovers and records the group's chat id. You can add more groups later with `/c3:pair` or by editing `~/.config/c3/mappings.json`.
- (Optional) voice-transcription API keys.

Completed steps are skipped on re-runs.

**Token validation.** Before writing the file, `/c3:setup` calls Telegram's `getMe` with the token. If it 401s (bad token) or times out (no network), the command refuses to write `mappings.json` and prints the actual Telegram error. Re-run `/c3:setup` after fixing the token. This avoids the failure mode where a typo in the token gets silently saved and surfaces only on the next inbound poll.

It writes `~/.config/c3/mappings.json` at mode 600 with this shape (`debounce_ms` defaults to 1500 and `stt` is enabled by default):

```json
{
  "schema_version": 1,
  "channels": {
    "telegram": {
      "bot_token": "1234567:abc...",
      "default_group": "main",
      "groups": {"main": {"chat_id": -1001234567890, "title": "My C3 Group"}},
      "dm_chat_id": 12345678,
      "master_user_id": 12345678
    }
  },
  "mappings": {},
  "allowlist": {
    "users": [12345678],
    "groups": [-1001234567890]
  }
}
```

## Step 4: Enable channel notifications

Claude Code requires explicit opt-in before it surfaces
`notifications/claude/channel` from any plugin. **Without this step the
broker delivers messages successfully but the CLI never sees them.**

Open `~/.claude/settings.json` and add (merge if other top-level keys
exist):

```json
"channelsEnabled": true,
"allowedChannelPlugins": [
  { "marketplace": "c3", "plugin": "c3" }
]
```

If `allowedChannelPlugins` already has other entries, keep them and
append `c3` alongside.

Then **restart Claude Code with the development-channels flag**:

```
claude --dangerously-load-development-channels=plugin:c3@c3
```

The plain `claude` command keeps `allowedChannelPlugins` enabled but
also gates local-marketplace plugins behind the dev flag, so the c3
adapter's `notifications/claude/channel` frames don't render live in that
session. As of v0.1 they're not lost either — C3 detects a session that
can't render and holds inbound in the durable queue (a held-notice fires
in the topic; recover with `fetch_queue`); relaunch with the flag for live
rendering. The official-marketplace plugin distribution flow doesn't need
this flag; we do, until c3 is published through Anthropic's marketplace.

## Step 4.5 (optional, default off): Install the Claude wrapper

Both `/c3:setup` and interactive `c3-broker setup` ask before installing
this wrapper, with **no** as the default. Declining leaves the existing
`claude` command untouched. For phased setup, opt in explicitly:

```bash
c3-broker setup finish --claude-shim
```

Without `--claude-shim`, `c3-broker setup finish` skips the wrapper and
prints how to add it later. Manual installation remains available:

```bash
c3-broker install-claude-shim
```

The shim is a tiny launcher symlinked at `~/.local/bin/claude` that adds
`--dangerously-load-development-channels=plugin:c3@c3` to interactive
launches. The `=` form keeps prompts positional. Known subcommands such
as `daemon`, `agents`, `auth`, `mcp`, `plugin`, and `update` pass through
untouched. Existing channel flags are preserved, adding C3 only if missing.
You can also type the launch flag yourself (Step 4); the wrapper is optional.

Each install runs the installed wrapper with `daemon --help` (daemon usage
or an agent-view-disabled notice) and `--version` (exit zero), with a
five-second timeout per command. If validation fails, installation reports
an error, removes the new link, and restores any replaced symlink or file.
An already-installed wrapper is checked without replacing its link.

An existing symlink is replaced without `--force`; its resolved executable
target is recorded in `~/.config/c3/claude-shim.json` so the wrapper can
still find Claude. An existing non-shim **regular file** is refused unless
you use `c3-broker install-claude-shim --force`. Before using `--force`,
ensure the real Claude remains available elsewhere on PATH or via
`C3_CLAUDE_REAL`; the overwritten regular file is not retained after a
successful install. `--force` does not bypass the self-test.

To remove the wrapper:

```bash
c3-broker uninstall-claude-shim
```

Uninstall removes the link; it does not recreate a previous Claude symlink.
If the wrapper replaced your only Claude link, recreate it using the
`real_claude` target recorded in `~/.config/c3/claude-shim.json` before
removing that config. For a custom location, use matching `--path PATH`
arguments for install and uninstall.

## Step 5 (optional): Enable Codex integration

If you also use the Codex CLI, run:

```
# The prebuilt path staged this file off PATH in Step 2. Source installs build
# the same staged copy now.
if [ ! -x "$HOME/.local/libexec/c3/codex" ]; then
  mkdir -p "$HOME/.local/libexec/c3"
  (cd "$HOME/.local/share/c3" &&
    go build -o "$HOME/.local/libexec/c3/codex" ./cmd/codex)
fi

c3-broker install-codex-shim
```

This is a Go subcommand that idempotently:

1. Verifies the staged executable is C3's launcher and, when no live C3 launcher exists yet, copies it next to `c3-broker`. A valid live C3 launcher is authoritative (a stale staged file cannot downgrade it); an unrelated regular file is still refused unless you pass `--force`.
2. Symlinks `~/.local/bin/codex` to the C3 `codex` launcher — **skipped on the prebuilt install**, where the launcher already *is* `~/.local/bin/codex` and there is nothing to shim.
3. Walks `~/.nvm/versions/node/*/bin/` and creates the same symlink in each version's bin dir. **This is required, not optional** — long-running shells hash `codex` to the NVM path; without these symlinks, your existing terminals bypass the C3 bridge entirely.
4. Prints a one-line audit of every symlink it created or confirmed.

Open a fresh terminal (or `hash -r` your existing one) and run `which codex`. It should resolve to `~/.local/bin/codex`. From now on every `codex` invocation goes through the C3 launcher → app-server → adapter chain. Use Codex normally.

## Step 5B (optional): Grok Build / Antigravity / Cursor / dcode

All four are add-ons to the install above, not alternatives to it — they reuse the same binaries
(Step 2) and the same `mappings.json` (Step 3):

```bash
c3-broker install-grok    # Grok Build
c3-broker install-agy     # Antigravity CLI
c3-broker install-cursor  # Cursor Agent CLI
c3-broker install-dcode   # dcode (deepagents-code)
```

`install-grok` patches `~/.grok/config.toml`, touching only the keys C3 owns: it turns on
`[cli] use_leader = true` (leader mode, required for live inbound) and points
`[mcp_servers.c3]` at `c3-grok-adapter`. If it can't do that safely it refuses and prints the
manual edit rather than writing a half-configured file. Without leader mode the adapter still
works, but inbound is pull-only. See [`GROK-INJECT.md`](GROK-INJECT.md).

`install-agy` writes a `c3` plugin into `~/.gemini/config/plugins/c3/` (MCP config, hooks,
rules and 18 skills) pointing at `c3-agy-adapter`, and sets `"title"` in
`~/.gemini/antigravity-cli/settings.json` to `c3-broker agy-title` if unset (pass `--no-title`
to skip, or `--revert-title` to remove it). Inbound arrives live once the agent has run
`c3-agy-adapter register`, once per `agy` process; until then it is pull-only through
`fetch_queue`. A conversation reopened with `/resume` re-attaches to its topic (Linux). See
[`ADAPTERS.md`](ADAPTERS.md), "Antigravity resume". `c3-broker update` refreshes the plugin;
after updating from v0.5.2 or older, run `c3-broker refresh-hosts` once.

`install-cursor` merges `mcpServers.c3` → `c3-cursor-adapter` into `~/.cursor/mcp.json`.
Cursor's stock interactive TUI has no idle-wake / channel push, so inbound is **poll-only** —
`fetch_queue`, or the `/fetch` / `/c3-fetch` slash commands (and the MCP prompt `fetch-queue`)
installed into `~/.cursor/commands/`. Do not use `c3-claude-adapter` under Cursor (black-hole
risk). Enable with `agent mcp enable c3` if prompted.

`install-dcode` merges `mcpServers.c3` → `c3-dcode-adapter` into `~/.deepagents/.mcp.json` and
installs `/skill:c3-attach`, `/skill:c3-fetch`, and `/skill:c3-topics` slash commands as dcode
user skills (`~/.deepagents/agent/skills/` — dcode has no plugin command layer, so user skills
are its slash-command surface). Live inbound needs the TUI launched with
`DEEPAGENTS_CODE_EXTERNAL_EVENT_SOCKET=1`; the adapter then injects Telegram messages into the
conversation as literal user turns over dcode's external-event socket. Without the flag inbound
is **poll-only** — `fetch_queue` or `/skill:c3-fetch`. **Linux only for live push**: the adapter
looks up the TUI's event socket in the user runtime dir (`$XDG_RUNTIME_DIR`, which dcode strips,
or `/run/user/$UID`), so on macOS it stays pull-only even with the flag set.

**T3 Code (Linux only):** with T3 running, `c3-broker t3 on` gives C3 a 30-day key to it and adds
C3's tools to T3's settings; `c3-broker t3 off` undoes both. See [T3 Code](USAGE.md#t3-code).

## Step 5C (optional): Start C3 together with the computer

Without this, the first agent session starts C3's broker, and until then nobody reads your chat. To start it with the computer, on Linux and macOS (not on Windows yet):

```bash
c3-broker service on       # `status` shows it, `off` takes it out again
```

On Linux this writes a systemd user unit, `~/.config/systemd/user/c3-broker.service`; on macOS a launchd agent, `~/Library/LaunchAgents/com.andrometiq.c3-broker.plist`. Both start when you log in. For a Linux machine where nobody logs in, run `loginctl enable-linger` once; the command reminds you.

There is always one broker. If a session's broker already runs, the service waits and takes over when that one ends. With the service on:

- `c3-broker restart` works as before. The new broker belongs to the command, and the service stands by.
- An update restarts the broker as before; the service or an open session starts the new version, whichever comes first.
- If the broker crashes, it is back after a few seconds, also with no session open. One that fails ten times within a minute is left alone on Linux; the next session or `c3-broker service on` tries again.

The service knows the `PATH` of the shell where you ran `service on`, and your XDG folders if you set them. Run it again when they change. Other variables of your shell, such as speech keys or a proxy, are not written into it; the command names those that you have set. Speech keys belong in `~/.claude/stt.env`. If you run C3 from a clone that isn't in the usual place, speech in the service also needs `plugins.stt.handler_path` (top-level `INSTALL.md` §6). The rest can go into `systemctl --user edit c3-broker` on Linux.

A unit that you once copied from `docs/systemd` is replaced, and kept beside the new one as `c3-broker.service.old1`. One that you changed yourself is left alone, and the command says so.

## Step 6: Verify

In a fresh Claude Code session (started with the dev-channels flag from
step 4) in some project directory:

```
attach
```

The agent shows a list of topics; the first line offers to create one for this folder. Pick it.

The topic appears in your Telegram supergroup. Send a message into it from your phone. It should appear in the CLI as a `<channel>` block. Reply via the agent's `reply` tool. The reply lands in the topic.

If voice messages are working: send a voice note from your phone. After a couple of seconds it should arrive in the CLI as `[Transcribed voice]: <text>`. STT can take 1-3 seconds depending on length.

## Claude Desktop / CoWork (instead of Steps 1, 4, 4.5)

If your environment is **Claude Desktop** (the app's Chat / Code tabs) or
**CoWork** (its Cowork tab) rather than the `claude` CLI, you still do the
shared **Prerequisites**, **Step 2** (binaries — including `c3-desktop-adapter`)
and **Step 3** (config). You **skip** the Claude-Code-only steps — the plugin
marketplace (Step 1), the `settings.json` channel opt-in (Step 4), and the
dev-channels flag / `claude-shim` (Step 4.5) — and instead register the adapter
with Claude Desktop:

```bash
# Quit any running C3 broker/CLI session first (run `c3-broker service off` if
# the background service is on); the installer refuses to race live
# mappings.json route/session writes.
c3-broker install-desktop
```

It merges an `mcpServers.c3` entry into Claude Desktop's per-OS config
(Windows `%APPDATA%\Claude\claude_desktop_config.json`, macOS
`~/Library/Application Support/Claude/...`, Linux `~/.config/Claude/...`),
preserving every other server. Then **fully quit and restart Claude Desktop**
(tray → Quit) so it reloads the config.

Claude Desktop is **poll-only** — inbound sits in the durable queue and you pull
it with `fetch_queue` (or the `/fetch-queue` slash command, or the "open the c3
inbox" live panel). There is no Telegram permission relay here. **CoWork** is
the same install; its only extra is an optional hourly **Cowork Scheduled Task**
that polls on a timer. Full walkthrough, the MSIX config trap, and caveats:
**[`DESKTOP.md`](DESKTOP.md)**.

## Windows (beta)

Windows is **beta**. The known Windows bugs are fixed, but apply
these deltas instead of the Linux-only steps above:

- **Binaries + STT runtime — prebuilt tarball or source.** The release publishes
  `c3_<version>_windows_amd64.tar.gz` and `..._windows_arm64.tar.gz`, whose
  binaries carry the `.exe` suffix; they are cross-compiled and have not had a
  clean-room CI pass. Keep the archive's `plugins\c3\stt` directory beside the
  installed `.exe` files; copying only the executables leaves voice
  transcription with no handler. To build instead, install **Go ≥1.25** (the portable zip
  needs no admin), clone the repo into a durable dir, and run the eleven core
  package installs used by `/c3:build`.
- **PATH — edit the *User* PATH; there is no shell rc.** Easiest is the GUI:
  Start → search "Edit environment variables for your account" → under **User
  variables** select `Path` → **Edit** → **New** → `%USERPROFILE%\.local\bin` →
  OK. The scriptable equivalent writes the **User** scope only and is safe to
  re-run:

  ```powershell
  $dir      = Join-Path $env:USERPROFILE '.local\bin'
  $userPath = [Environment]::GetEnvironmentVariable('Path', 'User')   # User scope only
  $entries  = @($userPath -split ';' | Where-Object { $_ -ne '' })
  $already  = @($entries | ForEach-Object { $_.Trim().TrimEnd('\') }) -contains $dir.TrimEnd('\')

  if ($already) {
      "$dir is already on your User PATH - nothing changed."
  } else {
      [Environment]::SetEnvironmentVariable('Path', (($entries + $dir) -join ';'), 'User')
      $env:Path = "$env:Path;$dir"   # this session too, so you can carry on here
      "Added $dir to your User PATH. Other open terminals need a restart."
  }
  ```

  Then **open a new terminal** — an already-open shell keeps the stale PATH.

  > **Do not use `setx PATH "%PATH%;..."`.** `%PATH%` is the merged
  > **system+user** PATH, so that command permanently copies the whole system
  > PATH into your user PATH — and `setx` silently truncates at 1024
  > characters. Together they shred a normal PATH. The two methods above touch
  > only the User scope and have no length limit. (Side effect of the
  > PowerShell form: reading the User PATH through .NET expands `%VAR%`
  > references, so such entries are rewritten expanded — use the GUI if you
  > rely on them staying unexpanded.)
- **`claude` isn't on PATH** — it's bundled inside the Claude Desktop app
  (`%APPDATA%\Claude\claude-code\<ver>\claude.exe`); run the Step 1 `/plugin`
  commands from that bundled Claude Code.
- **Config path** is `%USERPROFILE%\.config\c3\mappings.json`.
- **Inbound is poll-only** (both Claude Code and Desktop): the render-detector
  fails safe and holds inbound in the durable queue, so pull with
  `/c3:fetch-queue` (CLI) or `fetch_queue` / `/fetch-queue` (Desktop). Nothing
  is lost.
- **One bot token per machine** — a Windows box sharing a Linux box's token
  breaks both with `409 Conflict`; get a second bot from `@BotFather`.
- **STT needs a real Python + ffmpeg.** The Store `python3`/`python` alias is a
  no-op stub. `winget install Python.Python.3.12` + `winget install Gyan.FFmpeg`,
  then set `plugins.stt.handler_path` **and** `plugins.stt.python` (absolute
  `python.exe`) in `mappings.json` and restart the broker.
- **MSIX Desktop config trap** — Store-installed Claude Desktop loads its config
  from `...\Packages\Claude_*\LocalCache\Roaming\Claude\claude_desktop_config.json`;
  run `c3-broker install-desktop --config "<that path>"`.
- **Updates are manual** — `c3-broker update --check` works, but installation is refused on
  Windows (replacing a live `.exe` can leave a mixed-version install). Fully quit C3 / Claude
  Desktop / the CLI, then either re-extract the newer release tarball over the installed
  binaries (prebuilt install) or `git pull` → `/c3:build` (source install), and restart.
- **No start with the computer yet** (Step 5C) — the first agent session starts the broker.
- **No auto-mode approval** — Telegram approval of auto-mode denials is unsupported on
  Windows. Its hooks never grant there, so auto-mode denials stand as Claude Code made them.

See [`DESKTOP.md`](DESKTOP.md) for the remaining Windows caveats (broker
singleton, per-tab Desktop identity).

## Upgrading

Inside Claude Code, refresh the plugin files:

```
/plugin marketplace update
/plugin upgrade c3@c3
```

Then refresh the binaries: **prebuilt** — re-run Step 2's download block as-is (it resolves `latest` again, so it picks up the new release with nothing to edit); **from source** — `/c3:build`. Marketplaces added from GitHub can also auto-update the plugin files at Claude Code startup; that's off by default for third-party marketplaces — toggle it in `/plugin → Marketplaces`. (Auto-update only refreshes plugin files; the binaries still come from the matching release tarball or a rebuild.)

State (`~/.config/c3/mappings.json`) is in XDG, not the plugin cache, so upgrades don't touch it.

For the Codex side, re-run `c3-broker install-codex-shim` after updating the binaries to refresh the symlinks against the new `codex` launcher.

## Uninstalling

In Claude Code, run `/plugin uninstall c3@c3`. Then close your C3 sessions; the rest is for a shell.

**1. Undo what you turned on.** Run only the lines you need: the first if you installed the `claude` wrapper (Step 4.5), the second if you turned T3 Code on (it revokes C3's key to T3), the third if C3 starts with the computer (it would start the broker again).

```bash
c3-broker uninstall-claude-shim
c3-broker t3 off
c3-broker service off
```

If you set C3 up in another agent (Codex, Grok Build, Antigravity, Cursor, Deep Agents, Claude Desktop), take its `c3` entry out of that agent's settings; its section in the top-level `INSTALL.md` names the file.

If you ran `c3-broker install-codex-shim`, `codex` in `~/.local/bin` and in every nvm version starts C3's launcher. These lines remove it there. `find` deletes every `codex` link under nvm, so check first that they do point at the launcher. If `codex` is gone afterwards, install Codex again.

```bash
rm -f ~/.local/bin/codex ~/.local/bin/c3-codex
find ~/.nvm/versions/node -name codex -type l -delete
```

**2. Stop the broker and remove the programs.** Step 2 put them in `~/.local/bin`, with their files in `plugins/` there and the Codex launcher in `~/.local/libexec/c3`; `go install` puts them in `$GOBIN`, or in `$(go env GOPATH)/bin` when that is unset. The block looks in both. It leaves a `codex` in the Go folder alone: delete that yourself if it is C3's launcher.

```bash
pkill c3-broker
for d in "$XDG_RUNTIME_DIR" "/run/user/$UID" "/tmp/c3-$UID"; do [ -d "$d" ] && rm -f "$d/c3.sock" "$d/c3-broker.pid" "$d/c3-broker.caps"; done
for d in "$XDG_RUNTIME_DIR" "/run/user/$UID" "/tmp/c3-$UID" /tmp/; do [ -d "$d" ] && find "$d" -maxdepth 1 -name "c3-codex-app-server-$UID-*" -delete; done
bindir="$(go env GOBIN)"; [ -n "$bindir" ] || bindir="$(go env GOPATH)/bin"
for d in "$HOME/.local/bin" "$bindir"; do
  [ -d "$d" ] || continue
  rm -f "$d"/c3-broker "$d"/c3-claude-adapter "$d"/c3-codex-adapter \
        "$d"/c3-grok-adapter "$d"/c3-agy-adapter "$d"/c3-cursor-adapter "$d"/c3-dcode-adapter "$d"/c3-t3-adapter "$d"/c3-desktop-adapter \
        "$d"/claude-shim "$d"/migrate-legacy
done
rm -f ~/.local/libexec/c3/codex ~/.local/libexec/c3/codex-launcher
rm -rf ~/.local/bin/plugins/c3 ~/.local/bin/plugins/c3-grok
```

**3. Your data.** Nothing above touches it. Keep it if you may install C3 again; what you delete is gone for good:

- `rm -rf ~/.config/c3`: the bot token, who is paired, your topics and which folder uses which.
- `rm -rf ~/.local/state/c3`: messages no session has read yet, web sign-ins and the web chat, boards, watches, files sent through upload links, the logs, and C3's key to T3 if you skipped `c3-broker t3 off` (without it the key keeps working at T3).
- `rm -rf ~/.cache/c3`: attachments that sessions downloaded.
- `rm -f ~/.claude/stt.env ~/.claude/tts.env`: the API keys for voice. Make sure you have them elsewhere, or revoke them at the provider.
- `rm -rf ~/.claude/channels/telegram/inbox`: recordings of your last voice notes. Leave it if another Telegram plugin of Claude Code uses that folder too.
- `rm -rf ~/.local/share/c3`: the source clone, if you made one there, with any changes of yours, or the voice files C3 put there itself.

## Troubleshooting first-install issues

- **Building from source fails with `command not found: go`** — install Go ≥1.25, or use the prebuilt tarball instead (Step 2).
- **Binaries installed but `c3-broker` not on PATH** — the install dir isn't on `PATH` (`~/.local/bin` for prebuilt, `$(go env GOPATH)/bin` for source). See Step 2.
- **`/c3:setup` says it can't reach Telegram** — check the bot token. Try `curl https://api.telegram.org/bot<TOKEN>/getMe`; should return your bot's info.
- **Topic creation fails** — the bot isn't an admin with `Manage Topics` in the supergroup. Group settings → Administrators → your bot → toggle "Manage Topics" on.
- **`which codex` still resolves to NVM** — re-run `c3-broker install-codex-shim`, then `hash -r` (bash/zsh) or open a new terminal. Verify with `readlink $(which codex)`; it should point at the C3 `codex` launcher.
- **Voice transcription doesn't fire** — the broker log surfaces a `[plugin] stt: ...` line per voice message; check `~/.local/state/c3/broker.log`. Common causes: `~/.claude/stt.env` is missing or has no `OPENROUTER_API_KEY` / `SONIOX_API_KEY` / `ELEVENLABS_API_KEY` / `SARVAM_API_KEY` (look for `stt: msg=N error ... stderr-tail=...`); `python3` not on the broker's PATH; `mappings.json:plugins.stt.enabled` is `false`. Failing voice messages now surface as `[STT FAILED: <reason>]` in the CLI rather than silent `(voice message)`. If you don't need voice, set `enabled: false`.
