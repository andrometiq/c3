---
name: c3-magic-link
description: Send the user a Magic Link - a live web page that they change by pointing with the Magic Pencil and speaking or typing.
---

# Send a Magic Link

A Magic Link is a live board used as a web page. Follow the `c3-board` skill, section 6, with the tools of the MCP server `c3_t3`:

1. Take a name from the user's request (`^[a-z0-9][a-z0-9-]{0,39}$`) and call `attach` with `expr: "+board:<name>"`.
2. The page is the HTML file that the user gave, else the page made in this conversation, else the starter page from the result. It must be one self-contained file: inline CSS, scripts and images, no outside URLs, storage or forms. Keep it at a path that you will edit again.
3. Publish it: `reply` with `channel: "board:<name>"`, `text: ""` and `media: [{kind: "file", path: "<absolute path>"}]`.
4. Give the user the link from the first step in your answer, where they asked for it, with one line: "Tap the pencil on the left, draw around what to change, then type or speak." In Telegram add "long-press, Open in browser".

Then answer each pencil command as the `c3-board` skill says: change the area, send the whole file again with `reply_to`, and tell in one or two sentences what changed.
