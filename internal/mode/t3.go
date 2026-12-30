package mode

// T3 Code's threads have several chats at once, and each answer goes to the chat that asked. So the output modes of a
// terminal (ModeProtocol) and what OnTheGoProtocol says of them don't hold there. What follows is the protocol as it holds
// in T3, for all the places where an agent there can read it: the instructions of C3's MCP server and the rules that come
// with a chat's message (cmd/c3-t3-adapter), and Antigravity's own rules file (cmd/c3-broker/t3agy/rules.md). Each piece has
// to be in the table of modetest, which every one of those places is checked against.

// T3CrispProtocol is CrispProtocol where somebody can also write at the computer.
const T3CrispProtocol = CrispProtocol + " Applies to chat replies; turns typed in T3 stay full detail."

// T3OnTheGoProtocol stands in for OnTheGoProtocol. No chat becomes the output, and what says whether replies are read aloud
// comes with each message from the web chat, not as a notice.
const T3OnTheGoProtocol = "ON-THE-GO MODE (phone, web chat): only when the user says \"start on-the-go mode\" / \"switch to the web chat\", call `attach` with expr `\"+web\"`; the Telegram topic stays and each answer goes to the chat that asked. On \"end on-the-go mode\" / \"back to Telegram\", call `detach` with target `\"web\"`. In `<t3_context>`, `\"spoken_replies\": \"ON\"` (or omitted on web chat) means write speakable prose. " + WebPageRule

// T3AttachmentRule names no tool for reading: each agent has its own. The approval is that of C3's PreToolUse hooks.
const T3AttachmentRule = "Files of a chat message are attached to it, and its context lists each `file_id`. To open one as a file, call `download_attachment`, then read the exact path it returns: for Claude Code and Antigravity, C3 approves that read by itself."

// T3TapRule keeps an agent from waiting in its turn for a tap that comes after it.
const T3TapRule = "Taps wait for the end of your turn: a tap on a button, a reaction or a vote comes as a message of its own once this turn is over. Only `ask` waits for its tap."

// T3Protocol is all of it, for the places that take it in one piece.
const T3Protocol = FormatRule + "\n\n" + T3CrispProtocol + "\n\n" + MultipartProtocol + "\n\n" + T3OnTheGoProtocol + "\n\n" + T3AttachmentRule + "\n\n" + T3TapRule
