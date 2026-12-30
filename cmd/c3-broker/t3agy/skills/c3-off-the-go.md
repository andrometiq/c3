---
name: c3-off-the-go
description: End on-the-go mode - let go of C3's web chat and keep this T3 thread's Telegram topic - when the user says "end on-the-go mode" or "back to Telegram".
---

# End on-the-go mode

Call the `detach` tool of the MCP server `c3_t3` once with `target: "web"`. The Telegram topic was connected all along, so there is nothing to connect again.

Then say in one line that on-the-go mode is over. On an error, show it as it is. The user can do the same with `/web off` in the topic.
