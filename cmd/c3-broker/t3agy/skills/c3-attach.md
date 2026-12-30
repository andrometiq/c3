---
name: c3-attach
description: Connect this T3 thread to a chat of C3's when the user asks for it - a Telegram topic, their private chat with the bot, the web chat beside it (+web), or a live board (+board:<name>).
---

# Connect this thread to a chat

Only the user decides this, in T3 or in the chat. A subagent or a delegated thread does it only if its task says so.

Call the `attach` tool of the MCP server `c3_t3` with `expr` set to the target as the user named it. If they named none, call it without arguments: C3 then takes the thread's own topic again, or lists topics to choose from.

- **A topic's name or id, or `dm`** (the user's private chat with the bot): the thread gets it in place of the Telegram chat it had. Its web chat and boards stay.
- **`+web`**: adds the web chat beside that.
- **`+board:<name>`**: makes a live board, or takes up one of this thread's again. Go on with the `c3-board` skill.

T3 may ask the user to allow the call. That is meant to be so.

If the result asks for a choice, nothing is connected yet. Never choose for the user:

- **A list of topics:** ask with your question tool, with exactly the choices listed, then make the call that stands beside the one they chose. If C3 says that there are more topics, tell them that they can name any of them; the `topics` tool lists all.
- **A topic to create, one of the same name in another group, a topic called "dm", or a chat that another session has:** ask, and say what the result says about it, such as which session has the chat. Only after their yes call `attach` again as the result says (`create: true`, `steal: true`, `topic_id`, …).

Then say in one line what the result says. The chat's messages come to this thread by themselves from now on: there is nothing to arm, to register or to fetch.
