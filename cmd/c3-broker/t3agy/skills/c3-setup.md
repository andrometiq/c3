---
name: c3-setup
description: Guide the user through setting up C3 - the Telegram bot, pairing their account and a group with topics, voice transcription, and T3 Code.
---

# Set up C3

Go one step at a time, and skip what is done already. Use `run_command` (`BypassSandbox: true` only if the sandbox is on, as `c3-broker` needs its config and Telegram). Never run bare `c3-broker setup`: it asks its questions in a terminal.

1. **What is there:** run `c3-broker status` and `c3-broker t3 status`. Tell the user in a line or two what is done and what is left.
2. **The bot's token:** in Telegram, @BotFather makes a bot with `/newbot`; `/setprivacy` → **Disable** lets it read a group. The user can run `c3-broker setup token` in a terminal of their own, paste the token there and press Enter and then Ctrl-D, which keeps it out of this thread, or paste it here for `printf %s 'TOKEN' | c3-broker setup token`. A broker that runs already needs `c3-broker restart` for another token.
3. **The user's account:** make a fresh random 4-digit code (`shuf -i 1000-9999 -n 1`), have them send it to the bot in a private chat, and run `c3-broker setup pair dm --code <CODE> --timeout-sec 240`.
4. **A group with topics:** the group has Topics on, and the bot is an admin who may manage topics and send, delete and pin messages. Make another fresh code, have the user send it in the group from the account of step 3, as themselves, not as an anonymous admin, and run `c3-broker setup pair group --code <CODE> --name main --timeout-sec 240`.
5. **Voice notes (if they want them):** the user runs `c3-broker setup stt` in a terminal, so that the keys stay out of this thread.
6. **T3 Code:** if `c3-broker t3 status` says that T3 support is off or something is missing, run `c3-broker t3 on`. Agents that run already get C3's tools at their next start.
7. **The first chat:** the user sends `/t3` in a topic, or asks you to connect this thread (the `c3-attach` skill). Have them write something there, and answer it.
