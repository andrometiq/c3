---
name: c3-reload-config
description: Have C3's broker read ~/.config/c3/mappings.json again after a change, without restarting it.
---

# Reload C3's config

Run `c3-broker reload-config` with `run_command` (`BypassSandbox: true` only if the sandbox is on) and show what it says as it is. Every thread and session keeps its chats.

A new bot token, or a new version of C3, needs `c3-broker restart` instead. It cuts all sessions off for a few seconds, so ask the user first; T3's threads connect again by themselves.
