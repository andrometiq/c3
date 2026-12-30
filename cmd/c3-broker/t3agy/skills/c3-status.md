---
name: c3-status
description: Show how C3 is doing - its broker, its channels, which session has which chat, and its connection to T3 Code.
---

# C3's status

Run `c3-broker status`, then `c3-broker t3 status`, with `run_command` (`BypassSandbox: true` only if the sandbox is on: both have to reach C3's socket), and show what they say as it is.

- **The broker isn't running:** it starts with the next agent that starts, in T3 or elsewhere. `c3-broker service on` has it start with the computer.
- **T3's settings lack C3's entries, or the Antigravity plugin is missing or outdated:** `c3-broker t3 on` puts them back. Run it only if the user wants that.
- **The key to T3 doesn't work:** `c3-broker t3 on` makes a new one.

The user sees how this one thread is doing with `/status` in its chat. For a changed config file the `c3-reload-config` skill is enough; it needs no restart.
