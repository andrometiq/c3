---
description: Tell the running C3 broker to re-read ~/.config/c3/mappings.json. Non-disruptive — no process restart, no adapter recycle.
allowed-tools: Bash(c3-broker reload-config)
---

Run `c3-broker reload-config` with Bash, then display the output verbatim. The subcommand resolves the broker's runtime directory (`c3-broker.caps`) using the same path rules as the broker itself. If the file confirms SIGHUP support, SIGHUP is sent and the broker swaps the in-memory mappings pointer in-place — live route claims preserved, no process churn, no adapter recycle.

If the probe refuses, the running broker is from a pre-2026-05-15 build that doesn't have a SIGHUP handler. Don't override — sending SIGHUP would kill it (Go's default handler is "terminate") and CC would close this session's MCP adapter as a side effect. The recovery is to quit Claude Code and relaunch with `claude --dangerously-load-development-channels=plugin:c3@c3` (append `--resume` to pick your session back up); the next adapter spawn auto-spawns a fresh broker with the new binary.

**What requires a real restart instead of reload:**
- Telegram bot token change (channel was initialized at broker start; reload doesn't re-init the channel)
- Telegram group additions where you need the channel to start polling new groups
- Broker binary update after `/c3:build` (the running process is the old code)
