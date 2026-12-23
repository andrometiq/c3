---
description: Arm a Telegram pairing window. `dm` (default) or `group <chat_id> [--guests]`. A 4-digit code, sent from Telegram within 10 min, allowlists a DM user_id or group chat_id. The owner, once known, is asked on Telegram before a `dm` code.
argument-hint: "[empty | dm | group <chat_id> [--guests]]"
allowed-tools: Bash(c3-broker pair:*)
disable-model-invocation: true
---

Run `c3-broker pair $ARGUMENTS` with Bash, then display the broker's output verbatim. The broker has armed a 10-minute pairing window and printed a 4-digit code. For `dm` once C3 knows its owner, it prints no code: it has asked the owner on Telegram, and the code shows on that card after they tap Allow. With `--guests` for a group that is paired already there is no code either, only that card.

What the user does next:
- For `dm` (default): open Telegram, send exactly the 4-digit code (no whitespace, no other characters) to the bot. On match, the broker silently adds the user_id to `~/.config/c3/mappings.json:allowlist.users` and the bot becomes responsive to that user. Wrong codes are silently ignored — the bot still looks dead until the right code arrives or the window expires.
- For `group <chat_id>`: in that group, an operator (somebody on `allowlist.users`) sends the 4-digit code, as themselves, not as an anonymous admin; from anybody else it is ignored. While there is no operator, pair `dm` first. On match, the broker allowlists the GROUP (chat_id) — every member of a paired group can write to the bot, those who are not on `allowlist.users` as guests.

If the output says `is the broker running?`, the broker isn't up. Start a fresh Claude Code session or run `c3-broker` in a terminal; the next adapter spawn auto-spawns a fresh broker.

If the user has not paired DM yet, the broker auto-armed DM pairing on its own startup — check `~/.local/state/c3/broker.log` for `pairing: DM pairing AUTO-ARMED` to see the original code (no need to re-arm).
