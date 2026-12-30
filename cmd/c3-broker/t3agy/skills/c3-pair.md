---
name: c3-pair
description: Let another person or a group write to C3's Telegram bot, with a 4-digit code that is good for ten minutes.
---

# Pair a person or a group

Run `c3-broker pair dm` for a person, or `c3-broker pair group <chat_id>` for a group, with `run_command` (`BypassSandbox: true` only if the sandbox is on), only when the user asked for it, and show what it says as it is.

- **A person** sends exactly the 4 digits to the bot in a private chat. If the output says that the owner was asked, the code shows on a card in the owner's Telegram chat after they tap Allow.
- **A group:** somebody who may use the bot already sends the code there, as themselves, not as an anonymous admin. All members can then write to the bot; those who aren't operators do so as guests.
