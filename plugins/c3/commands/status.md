---
description: C3 broker health, channel state, live route claims.
allowed-tools: Bash(c3-broker status)
---

!`c3-broker status`

Display the output verbatim. If the broker is unreachable, tell the user to quit Claude Code (Ctrl-D or `/exit`) and relaunch with `claude --dangerously-load-development-channels=plugin:c3@c3` (append `--resume` to pick your session back up) — the next session's adapter will auto-spawn a fresh broker; a bare `claude` would leave inbound silently dead. (Don't bounce the broker from inside Claude Code; it recycles the MCP server.) For config-only changes, `/c3:reload-config` is non-disruptive. No other commentary.

**In T3 Code** the two are different:

- An unreachable broker needs no relaunch and no launch flag. It starts with the next agent that starts, in T3 or elsewhere, and the threads connect again by themselves. `c3-broker t3 status` in a terminal tells how C3 and T3 get along.
- A thread can have a Telegram topic, the web chat and boards at once, each a line of its own among the claims. Each answer goes to the chat that asked, whichever route is marked as the output, unless the user chose one with `/c3:output`.
