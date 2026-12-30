---
name: c3-update
description: Update C3 to its latest release, and with it C3's rules and skills for Antigravity in T3 Code.
---

# Update C3

Only when the user asks for it. Run `c3-broker update` with `run_command` (`BypassSandbox: true` only if the sandbox is on; a download can take minutes) and show what it says as it is. `c3-broker update --check` only looks whether there is a newer one.

An update checks the release's checksums, replaces C3's programs, writes its files for the agents anew, those of this plugin too, and restarts the broker. That cuts all sessions off for a few seconds, and T3's threads connect again by themselves. An agent that runs already gets the new tools, rules and skills at its next start: `/t3` in the chat can restart it.
