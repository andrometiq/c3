---
name: c3-output
description: Have all answers of this T3 thread go to one of its chats (web or telegram), or each to the chat that asked again (asker), when the user asks for that.
---

# Choose where the answers go

Without this, each answer goes to the chat that asked, and there is nothing to set. Only when the user wants all of them in one place ("send everything to the web chat"), call the `output` tool of the MCP server `c3_t3` with `target`:

- `web` or `telegram`: all answers go there from now on, but for those on boards;
- `asker`: each goes to the chat that asked again.

A board, or a chat that guests read, can't get all answers. T3 may ask the user to allow the call. Say the result in one line, and an error as it is.
