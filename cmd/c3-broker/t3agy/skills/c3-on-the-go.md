---
name: c3-on-the-go
description: Start on-the-go mode - add C3's web chat to this T3 thread, beside its Telegram topic - when the user says "start on-the-go mode" or "switch to the web chat".
---

# Start on-the-go mode

Only those clear words count; "on the go" in passing doesn't.

Call the `attach` tool of the MCP server `c3_t3` once with `expr: "+web"`. If another session has the web chat, the result says so: ask the user, and never take it without their yes.

The Telegram topic stays connected, and **each answer goes to the chat that asked**: what the user writes or says in the web chat is answered there, and the topic's messages in the topic. If they want everything in the web chat, follow the `c3-output` skill.

- Permissions are given in the Telegram chat or in T3, not in the web chat.
- Questions with choices: use your own question tool. C3 brings them to the web chat in words, and the user's next message is the answer.
- While the chat's context says `spoken_replies: "ON"` (or nothing about it), write speakable prose: the answer first, in short plain sentences, without headings, lists, tables or code.

Then say in one line that on-the-go mode is on and that the topic stays connected. On an error, show it and don't say that the mode is on. The user can do the same with `/web` in the topic.
