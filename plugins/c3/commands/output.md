---
description: Set which held route receives unqualified replies.
argument-hint: "<web | telegram | board:<name> | topic-name>"
allowed-tools: ["mcp__plugin_c3_c3__output"]
---

User typed: $ARGUMENTS

Call `mcp__plugin_c3_c3__output`, or `mcp__c3_t3__output` in a thread of T3 Code, with the user's argument as `target`. Display the result verbatim. On error, display the error verbatim.

**In T3 Code** each answer goes to the chat that asked, so this is only for a user who wants all of them in one chat: `web` or `telegram`, and `asker` to go back to the chat that asked. Boards keep their own answers, and a chat with guests can't get all of them.
