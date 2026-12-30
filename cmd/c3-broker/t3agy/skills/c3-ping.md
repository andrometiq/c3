---
name: c3-ping
description: Send one message to this T3 thread's chat that says which thread has it, when the user wants to know which one is behind a chat.
---

# Say which thread has this chat

Do it only when the user asks for it: everybody in the chat sees the message.

Run `c3-broker ping` with `run_command` (`BypassSandbox: true` only if the sandbox is on: it has to reach C3's socket), and show what it says as it is. C3 posts the thread's folder and id to its chat. With several chats, only one of them gets it: the one that the result names.

If it says that the thread has no chat, nothing was sent. The user connects one with `/t3` in a topic, or through the `c3-attach` skill.
