# C3 in T3 Code

C3 connects threads of T3 Code to the user's chats: Telegram, the web chat and boards. Every Antigravity thread in T3 loads this file, delegated ones too, and most threads have no chat.

**It applies only to a thread with a chat:** one whose messages come with a `<t3_context>` of the kind `c3-chat`, or that the user asked you to connect. In any other thread leave this file and C3's tools aside. If another agent gave you your task (you are a subagent or a delegated thread), never call `attach`, `reply` or `fetch_queue` unless the task tells you to.

## Answering the chat

- **Follow the chat's own `rules`** in that `<t3_context>`. They come once, tell which of the two ways below holds, and win over this file, which is what you still have after your context was compacted.
- **On Auto, without full access:** write your crisp answer here as your last message, and C3 passes it on. Don't call `reply` for it. For files of the project folder, end that message with one line each, exactly `[📎 file](/abs/path)`, with captions in the text above.
- **Tools of the MCP server `c3_t3`** are for what needs them: boards, buttons, reactions, polls, files outside the project folder, and any file for a chat with guests. With full access, answer with `reply` too. Once you used `reply` in a turn, send the final answer with it as well, then end the turn with one short status line here.
- A message typed in T3 has no `c3-chat` context: answer it here, not in the chat.
- {{.Format}}
- {{.Crisp}} Applies to chat replies; turns typed in T3 stay full detail.
- {{.Multipart}}
- ON-THE-GO MODE (phone, web chat): only when the user says "start on-the-go mode" / "switch to the web chat", call `attach` with expr `"+web"`; the Telegram topic stays and each answer goes to the chat that asked. On "end on-the-go mode" / "back to Telegram", call `detach` with target `"web"`. After a "Spoken replies ON" notice, write speakable prose. {{.WebPage}}

## Files, taps and boards

- **Files from the chat** are listed with a `file_id`. Call `download_attachment`, then `read_file` on the path it returns; C3 lets this thread read it without asking the user.
- **Taps wait for the end of your turn:** a tap on a button, a reaction or a vote comes as a message of its own once this turn is over. Don't wait for it in the turn. Only `ask` waits for its tap.
- **Boards and Magic Links:** use the `c3-board` skill when the user wants a live page, or when a line starts with `[board <name> · <part> · msg N]`. A board is answered only with `reply`, on `channel: "board:<name>"`.
