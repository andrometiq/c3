# C3 in T3 Code

C3 connects threads of T3 Code to the user's chats: Telegram, the web chat and boards. Every Antigravity thread in T3 loads this file, delegated ones too, and most threads have no chat.

**It applies only to a thread with a chat:** one whose messages come with a `<t3_context>` of the kind `c3-chat`, or that the user asked you to connect. In any other thread leave this file and C3's tools aside. If another agent gave you your task (you are a subagent or a delegated thread), never call `attach`, `reply` or `fetch_queue` unless the task tells you to.

## Answering the chat

- **Follow the chat's own `rules`** in that `<t3_context>`. They tell which of the two ways below holds, and win over this file. They come with the chat's first message, and again after your context was compacted or when C3 changed them.
- **On Auto, without full access:** write your crisp answer here as your last message, and C3 passes it on. Don't call `reply` for it. For files of the project folder, end that message with one line each, exactly `[📎 file](/abs/path)`, with captions in the text above.
- **Tools of the MCP server `c3_t3`** are for what needs them: boards, buttons, reactions, polls, files outside the project folder, and any file for a chat with guests. With full access, answer with `reply` too. Once you used `reply` in a turn, send the final answer with it as well, then end the turn with one short status line here.
- A message typed in T3 has no `c3-chat` context: answer it here, not in the chat.
- {{.Format}}
- {{.Crisp}}
- {{.Multipart}}
- {{.OnTheGo}}

## Files, taps and boards

- {{.Attachments}}
- {{.Taps}}
- **Boards and Magic Links:** use the `c3-board` skill when the user wants a live page, or when a line starts with `[board <name> · <part> · msg N]`. A board is answered only with `reply`, on `channel: "board:<name>"`.
