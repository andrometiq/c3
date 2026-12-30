---
name: c3-topics
description: List the Telegram topics that C3 knows, in all groups, and which session has each.
---

# C3's topics

Call the `topics` tool of the MCP server `c3_t3`, without arguments, and show the list as it is. It works in a thread without a chat too. If the tool is missing, run `c3-broker topics` with `run_command` (`BypassSandbox: true` only if the sandbox is on).

This only lists. To connect this thread to one of them, use the `c3-attach` skill, once the user has chosen.
