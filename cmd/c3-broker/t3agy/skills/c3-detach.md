---
name: c3-detach
description: Disconnect this T3 thread from all its C3 chats, or from one of them (telegram, web, or board:<name>), when the user asks for it.
---

# Disconnect this thread from its chats

Only when the user asks for it. Call the `detach` tool of the MCP server `c3_t3`:

- without arguments, to let go of every chat of this thread;
- with `target` set to `telegram`, `web` or `board:<name>`, to let go of that one.

T3 may ask the user to allow the call. Say the result in one line. The thread itself goes on in T3, and messages that come to a topic without a session wait in C3's queue.
