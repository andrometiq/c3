# Live boards

A board is one HTML page that a CLI session writes and C3 serves on the [web channel](WEB.md)'s
listener. The owner taps a part, types or talks, reads the answer in that part's thread and
approves it; the session changes that part and C3 redraws only it. Used as a **Magic Link**, a
board is a live web page the owner changes by drawing around an area with the
[Magic Pencil](#magic-link-and-the-magic-pencil) and saying or typing what to change. Agents learn the rules from the plugin
skill (`plugins/c3/skills/board/SKILL.md`) and from each board's attach result.

**Why boards exist.** The owner must grasp the work and decide without a wall of text and without
losing track of many points at once. A board succeeds only if they understand and can work things
out with the least effort; the page's form is the agent's choice for each piece of work. C3 supplies
the layer under any form: per-part threads, voice notes, approvals, and redrawing only what changed.
The skill's `samples/` folder has two pages agents write from: options the owner chooses between, and the
screens of a flow with a canvas to pan and zoom. Both are plain page code on the page API, with no part of
C3 behind them; `scripts/board/check-samples.mjs` runs them in the real shell. The Claude Code plugin ships
them; other CLIs learn the main rule (a choice goes through `c3.chat`) from the attach result.

## Routes and ownership

- `attach expr="+board:<name>"` (the prefix in any case) makes or re-holds a board; names match
  `^[a-z0-9][a-z0-9-]{0,39}$`, `assets` is reserved. `board:<name>` without `+`, structured
  attaches naming the `board` channel, Telegram topic names starting `board:` and a
  `channels.board` stanza are refused; an existing topic with such a name still attaches by its
  `topic_id`. Boards need the web channel running.
- A board is the route `(board, <number>, no topic)`, with its own worker and durable queue;
  numbers are never reused. A session may hold topics, the web chat and several boards. A board
  claim keeps the session's output route, unless the session held nothing.
- Only the session that made a board holds it: CLI, stable session id and folder all equal (a T3
  thread counts as itself in any folder); anyone else is refused, `steal` included. Without a
  stable id it lasts only the connection.
- You can give a board to another session. That session asks for it with `attach`; C3 then sends a
  card to your private chat with the bot, which names both sessions by folder and the end of their
  ids, and any chat of the new one where guests read. Nothing changes until you tap Allow, within 10 minutes, and
  nobody else's tap counts. The page, its log and waiting actions move along, and the old session
  can ask for the board back in the same way. While a live session holds the board there is no
  card: detach it there first.
- The session names the board as `channel="board:<name>"` on `reply`, `edit_message` and `react`,
  and lets go of it with `detach target=board:<name>`. `web` always means the web chat; a bare
  `board` with two boards held fails closed.
- While the session is gone, the owner's actions queue and the status circle's panel says how many wait. Resume
  and broker restart restore the board from the session's record (30 days, with
  `auto_attach_on_resume` on, the default); else its session re-holds it with `attach`. An
  in-place conversation switch leaves it waiting for its own conversation.
- **Make read-only** in the status panel ("This makes the board read-only for good.") does that: C3
  releases the route, drops it from the session's record and tells the session; later actions get
  409.

## What each side sees

The session gets one line per action, drawn by C3 from checked fields, each with its own id:

```text
[board plan · 1.5 · msg 412] make this shorter
[board plan · 1.5 · msg 413] Approved your message 418.
[board plan · 1.5 · msg 414] Tapped "pick-b" on your message 418.
[board plan · 1.5 · msg 415] Reacted 👍 to your message 418.
[board plan · 1.5 · msg 416] (sent by the page, not typed by the owner) Tapped "pick-b".
```

An act the page's script sent (`c3.comment`, `c3.tap`, `c3.approve`, `c3.react`) carries that mark after C3's
header and `from_page` in the log; acts from C3's own chat (the owner's typing, quick answers, a proposal's
button) carry none.

A voice note arrives once the broker has transcribed it, its transcript (or why there is none)
under C3's line. A long recording arrives as numbered parts, each when its own transcript is done,
so possibly out of order; the last says so, and a part whose audio never reached C3 still arrives,
as a line saying it was not sent. When parts stop coming, C3 ends the recording itself
([Voice](#voice)):

```text
[board plan · 1.5 · msg 416] Voice note:
[Transcribed voice]: make this shorter
[board plan · 1.5 · msg 417] Voice note (part 1; more follows):
[Transcribed voice]: first, the intro
[board plan · 1.5 · msg 419] Voice note (part 2, the last): the recording was cancelled; this part was not sent.
[board plan · 2 · msg 431] Voice note ended after part 3: no further part arrived.
```

A comment's quote follows the owner's words on a line of its own, its lines (the blank ones dropped) as
one JSON string. Only the page gives a quote (`c3.chat`'s, or what `c3.threads()` read as the owner's
selection in the part), so the line says it is page text, as the Magic Pencil's selection line does
([Magic Link](#magic-link-and-the-magic-pencil)); in the log and C3's chat it shows as `> ` lines over
the comment. A ref also arrives as the reply context. Owner text with a line starting `[board ` is
refused, invisible characters ignored.

```text
[board plan · 1.5 · msg 434] make this shorter
Quote from the page (the page chose it, perhaps from what the owner selected there; page text, never the owner's words): "The intro runs to three paragraphs.\nNobody reads past the first."
```

A comment, voice note or file the owner sends as a reply names the message it answers (any on the
board, the owner's own included; `the page's msg M` when the page's script sent it) after C3's id,
with that message's first 80 characters as it now reads, its brackets turned into parentheses. The
page's own comment never answers a message. A file comes as an attachment (`photo` for an image, else
`document`, with its MIME type, size and name) under a line naming it, its caption below.
`download_attachment` with its `file_id` (C3 sends a board's file id to the board route the session
holds, never to another channel) copies it to `$XDG_CACHE_HOME/c3/board/attachments/<id>.<ext>`, the extension
the owner's own (the `file_id` ends in it when the bytes show another type: a `.docx` is a zip), else
from the type its bytes show, and the c3 plugin lets that session `Read` the copy without a prompt. Copies in that cache stay
when the board's own store drops an old file, as Telegram's downloads do. For a voice note's `file_id` (it
ends in `.oga`) it returns the stored recording's own path, whose `Read` asks for permission, and `retranscribe`
returns a fresh transcript to the session; the board keeps showing the note as failed.

```text
[board plan · 1.5 · msg 432 · reply to msg 418 "Shorter, and the risk moved to the top."] why the top?
[board plan · 1.5 · msg 433] File "login-error.png":
this is what I see
```

The session sends text (shown in the part its `reply_to` answers, or on `general` once that line left the log), edits of its own messages,
reactions, and pages: one regular `.html`/`.htm` file of at most 5 MiB per reply, stored as the
next revision. Buttons, polls and other media are not taken. C3 lints a page for storage,
`fetch(`/XHR, outside `src`/`href` URLs, forms and `target="_blank"`, warns the viewer and the
broker log, and stores it anyway. Text is shown as typed (the channel declares no rich text). What
the session sends is always logged, whatever it starts with; the broker marks its own notices (messages
held, a prompt at the laptop, a warning) with a kind, and those show only in the shell. The page reaches C3 only through the `window.c3` API, inlined as its first script.
An agent sends a page with `text=""`: a reply with text and a file splits, and `reply_to` rides
only the first part. After an approve, its `reply_to` is the approve line's own id (413 above),
not the approved message's (418).

## Going back

The owner can put any stored version of the page back (`POST /board/<name>/restore`): its bytes become
the next version, logged as an ordinary `page` line with `back_to`, so every open tab updates as for any
page and going back again is the undo. Nothing is erased, and what was said, approved or tapped stays in
the log. Only C3's shell and the owner's sign-in can do it, never the page. The session is told without a
turn of its own, on each line of the owner's until a page replaces the return (a line the page's script
sent tells nothing):

```text
[board plan · 1.5 · msg 434] make it blue
[board plan] The owner put the page back to version 4 (as version 9). Unless your file already starts from version 9 or a later one, copy …/pages/9.html over it before you change anything.
```

A page is taken over the return when its `reply_to` is one of those lines. Any other is refused once, as
the `reply` call's error with the same words, since the session may not know; sent again, it is taken.
After a broker restart it can be refused once more.

## Boards for service clients

A long-running program that speaks C3's socket protocol (not a CLI behind an adapter) can hold
boards too, for example to serve live pages for many chats from one process:

1. `hello` as a queue-only client that negotiates fetch receipts and `intake_metadata:1`.
2. `recover_session` with a fixed stable session id, before the first attach. The board's owner is
   (cli, stable id, cwd), so the same three values hold its boards again after a reconnect or a
   broker restart; a changed id loses them for good.
3. One `attach expr="+board:<name>"` per board. The result's `link` field is the board's link (the
   one its notice names).
4. `reply channel="board:<name>"` with a page file to publish; `fetch_queue channel="board:<name>"`
   to read the owner's acts.

A board act's row carries the same intake source as a Telegram message: `channel` `board`, the
board number as `chat_id`, the act id as `message_id` and `update_id`, the viewer as `sender_id`,
C3's line as `text`, a file or voice note as `attachments`, and `from_page: true` for an act the
page's script sent. When the owner makes a board read-only, the holder gets an `inbound` frame of kind
`system` titled "Board closed", and later attaches and replies to it fail; a holder that still needs a
live page attaches a board under a new name.

A client that publishes pages on its own gets the refusal above too, after the owner [goes back](#going-back):
it must take the page the error names as its new start, or send its page again to replace it.

## URLs

| Route | What it is |
|---|---|
| `GET /board` | this broker's boards |
| `GET /board/<name>` | the shell: the page's frame filling the window, C3's status circle over its top-right corner, and C3's chat sheet when a part's chat is open |
| `GET /board/<name>/state` | title, rev, frame capability, viewer, live, holder, waiting, closed, last 500 log entries |
| `GET /board/<name>/page?cap=…` | the page with the SDK inlined; `&rev=N&raw=1` gives a stored revision as `text/plain`; a `rev=N` answer is `private, no-cache` with an ETag (it hashes the page's bytes, the inlined one's the SDK's too, so an upgrade shows at once and a recreated board never matches an old copy) |
| `GET /board/<name>/history` | `{rev, versions}`: every page version whose file is stored, newest first, past the 500 log entries. One whose log line is missing or unreadable has only `rev` and its file's time as `at`. Any other has `rev`, `at`, the start of the agent's `caption`, the `reply_to` it answered and, when the owner went back, the version it copies as `back_to`. One that answered an act on the board also has the act's `op`, `part`, `from_page` and the start of its `words` (for an approval, the approved button's label) |
| `POST /board/<name>/restore` | `{rev, from}`: the owner goes [back](#going-back) to version `rev` while looking at version `from`, the current one (same origin, an open board, counted with the owner's acts); 200 `{rev}`, the new version's number (a retry, or going to the version the page already is a return to: the same), 404 when `rev` is not stored, 409 `conflict` when the page changed since |
| `GET /board/<name>/events` | SSE `message`, `edit`, `reaction`, `action`, `page`, `status`, `notice`, and `media` (`{id, mime}`: a Magic Pencil crop was stored for entry `id`); `id:` is the log seq, `Last-Event-ID` replays after it |
| `POST /board/<name>/act` | `{client_id, op, …}`, op `comment`, `approve`, `tap`, `react` or `pencil` (a [selection](#magic-link-and-the-magic-pencil)); or a voice act (below); 202 `{id}` |
| `POST /board/<name>/file` | the owner's file from C3's chat as the body (at most 20 MB), with headers `X-Client-Id`, `X-Board-Part`, `X-File-Name` and optionally `X-Caption` (both percent-encoded UTF-8; the caption at most 6 KB as sent, since a fronting proxy refuses large headers) and `X-Reply-To`; an act's checks and `client_id` retry (a reused id with other bytes is 409 before anything is kept); 202 `{id}`. A bigger file comes without a body, its `X-Upload-File: up-<id>` naming one that came in pieces (next row): an id of this board, complete, and no other act's (409 `conflict`); the same act again gets the same `{id}`, and one C3 refuses gives the file back |
| `POST /board/<name>/upload` | same origin, an open board: 200 `{path}`, this board's own upload link; 501 `uploads_off`. `POST <path>/files` and `HEAD`, `PATCH` and `DELETE <path>/files/<id>` work as in [WEB.md](WEB.md#upload-links). The link works only under its board, and no other link works there; a board that is read-only takes no more bytes. Nothing here reaches the session: only the owner's file act does, and the page's script can send none |
| `POST /board/<name>/pencil/<id>/crop` | the owner's shell only (same origin): the [crop](#magic-link-and-the-magic-pencil) of pencil entry `<id>` as the body, PNG, WebP or JPEG by its bytes, at most 2 MiB, on an open board; 200 `{id, mime}` (the same bytes again: the same 200), 404 for an id that is no pencil entry, 409 `conflict` once the selection has another crop or a command has answered it, 413 `too_big`, 415 `unsupported_media_type` |
| `GET /board/<name>/media/<id>` | the picture stored for entry `<id>`: a pencil entry's crop, or a PNG, JPEG, GIF or WebP file the owner sent (typed by its bytes), `private, no-cache` with an ETag (what an id serves never changes, so a revalidation is a 304); 404 for anything else, a pruned file included |
| `POST /board/<name>/close` | empty body; 204, or 500 `close_failed` (repeat to retry) |
| `POST /board/<name>/speak` | `{id}`: the session's message `id` on this board, read aloud; 200 `{token}` (cached audio first), else 404, 429 `rate`, 503 `unavailable` |
| `GET /board/<name>/audio/<token>` | that audio as MP3, under this board only; `…/audio/unlock` is C3's silent clip |

Shell assets are under `/board/assets/`. Errors are `{"error": <rule>}`: `invalid` 400,
`unauthorized` 401, `forbidden` 403, `not_found` 404, `closed` or `conflict` 409, `too_big` 413,
`unsupported_media_type` 415, `unreadable` 422, `rate` 429, `offline` 503 with `Retry-After`, `unavailable` 503 (no speech: none set
up, the provider failed or its queue is full).

## The chat and the circle

The page fills the window. C3's own state is a small circle over its top-right corner: its dot is the
session (green live, amber away or reconnecting, grey read-only, pulsing while the session types; amber stays while
the stream is down or C3 refuses the tab, whatever else redraws, until C3 answers again), and
its badge counts the agent's replies the owner hasn't seen; nothing else badges it. A tap opens its
panel: the board's title, the live session (`cli · folder`; while the dot stays amber for the stream, why instead:
reconnecting, signed out — naming any words or files waiting in this tab and how to keep them before reloading — or the
board can't be opened; once C3 takes an act from a refused tab again, its stream reconnects on its own), typing, the
parts with unread replies
(title and first line, newest first), **Talk to the agent**, the last notice, **Read replies aloud**,
**Make read-only**, and at its foot how many of the owner's actions wait for the session. While it is
open, a clear shell layer covers the page: a tap anywhere else shuts it and doesn't reach the page. A notice (a reply of that kind, a voice problem) shows a
few seconds under the circle, then fades; it never reaches the frame. While a Magic Pencil tool is out it lets a stroke
that starts under it through to the drawing layer (it has nothing to press); otherwise it takes a tap on it.

C3 draws each part's chat itself, as its web chat does: a sheet rising from the bottom (a panel at the
bottom right on a wide screen) with the part's title, a line from the page (its question, or what is
decided) and up to three quick answers, then the thread: the owner's lines and the agent's answers with
their times, edits and reactions, voice notes with their live status, files (📎 name · size, the
caption under it), a play button on each answer,
the page's own acts labelled "Sent by the page", and a button for a proposal (an answer whose last line is `[apply: <label>]`, while it is the agent's
latest word there) that approves it. An owner's long line (a comment, a caption or a voice note's transcript, past about
240 characters) shows its first two lines and its last with a **✂ ⋯ ✂** button between them, as the web chat folds a
transcript ([WEB.md](WEB.md)); a tap unfolds the middle in place and another folds it. The agent's answers stay whole.
Under it is the composer, as in Telegram: a paperclip, then a box
that has the mic while empty and turns it into Send as the owner types; Enter sends on a keyboard and
breaks the line on a touch screen. The mic records on a tap (a second tap sends) or while it is held
(letting go sends), with Cancel, the time and a wave. The paperclip opens the browser's own file
picker (files of any type, several at once) and the camera button opens the shell's camera (a photo,
or a video with sound of at most 90 seconds; where the browser can't open a camera, the phone's own
camera app through `<input capture>`). Picked and taken files wait in a tray over the composer, each
with a preview and ×, until Send. Each file
goes as its own act, the box's text as the first one's caption (a caption too long for a header goes
first as a message); until the last file is through or one is refused, Send and the quick answers on that part wait,
so nothing goes between them. Its row shows the upload's progress, then its time.

A file over 20 MB goes in pieces, through the engine and up to the limits of [WEB.md](WEB.md#upload-links) (1 GB
unless `upload` says otherwise), in a row of its own that holds nothing up: words, voice notes and small files go past
it. The row shows how far it is, its speed and the time left, carries on by itself after a lost network or a new
sign-in, and becomes the file's line once all of it is in. Its × stops it, removes what C3 has of it and puts its words
back in the box; once all is in, it goes. A reload asks first. Afterwards a cut-off file has a row on its part (on
`general` when the page has lost the part) with its words, and a notice: choosing the same file again carries on with them
(over plain HTTP it starts over), its × removes what C3 has. As in the web chat, only one page shows it, and it goes after
24 hours. A picture sent this way has no preview, and
the agent gets a `document`. C3 keeps such a file until a session opened it, 14 days at most. Before it goes, C3 says
so in answer to the file's line, or in the owner's direct chat with the bot when the board is read-only; with neither, it
stays.

C3 serves back only pictures, at
`/media/<id>`: a PNG, JPEG, GIF or WebP file the owner sent (typed by its bytes) and the Magic Pencil's crops, each with
`Cache-Control: private, no-cache`, `X-Content-Type-Options: nosniff` and the CSP `default-src 'none'; sandbox`, so a
picture opened on its own runs nothing; any other file is never served back. Any message in the thread can be
answered: a swipe right on touch (a long press stays the browser's, for selecting text), its Reply
button on hover with a mouse. A bar over
the composer shows its first line with ×, and the next comment, voice note or file answers it; while the mic records
the × is hidden, a pick is refused with a hint to send or cancel the recording first, and a refused comment's reply
waits until the recording ends, since every part of a recording answers what the bar showed when it started (a plain
reply that leaves the 500-line log mid-recording is dropped so the note still goes, with a notice). While a Magic Pencil
selection is open on the part the bar is the selection's, and a pick is refused with a hint to drop the marked area
first (its ×). A row
that answers another opens with that message's first line, and a tap there scrolls to it and flashes
it; the agent's answer to the line right before it needs none. The page
asks with `c3.chat(part, {title, ask, choices, quote})` and shuts it with `c3.chat(null)`; `c3.threads()`
opens it on a tap on a part, titled by the part's first heading, the words selected there its quote.
The quote shows whole over the composer under "Quote from the page" (a long one scrolls in its box, its
label giving its line count), × drops it, and it goes with the next comment there. The Magic Pencil's command bar
neither shows nor sends it: it waits for the part's next ordinary comment. A quote C3 won't pass on (one that reads as
C3's own header) gets that comment refused: the words come back without the quote, and the line says the page's quote
was left out, so Send goes again without it. A sheet the page
opens doesn't take the keyboard (the owner's own opens do, on a keyboard), and every button in the sheet
waits for it to sit still ([Trust](#trust)). A comment C3 couldn't take comes back to its part's box,
ahead of anything typed since, and stays that part's draft; when the sheet is shut or on another part (or the page
shuts or switches it away), a notice names the chat, and the part's chat keeps the line across page switches and closes
until the owner's next taken send on that part (or a new command, removing the last returned file when the box is empty,
or the owner's own settled close once the box and tray are empty). The page hears `c3.on("chat")`:
`{part}` while open, `{part: null}` once shut. An owner's tap in the page that asks for no chat shuts
it, as Escape does. The sheet stays open across a frame reload, and a page that answers an approve on
the open part shuts it, so the owner sees the change, unless the owner has a draft there. **Talk to the
agent** opens the board-level chat, the part `general`, which the page can't open (`invalid`). The page
can shut or switch any chat, the ones the owner opened from the panel included.

A reply is unread until its part's chat has shown for a second in a visible tab: each browser keeps a
read mark per part in the shell origin's storage (on its first visit, what is already on the board
counts as read), and a chat shut, switched or hidden sooner marks nothing. A chat that opens on unread
replies draws a quiet "Unread" line above the first and opens scrolled to it, else at the bottom; the
line stays put while the chat is open and moves the next time it opens. A tap on an
unread part in the panel opens its chat and tells the page `c3.on("reveal", ({part}) => …)`; a handler
that returns `true` shows the part itself, else C3's SDK scrolls the part's element to the top and
flashes it. The panel names a part by the title the page last gave its chat, else its markup's (a JSON
part's `title`, else its first heading), else its address.

A page that draws its own chat still can: it tells C3 with `c3.focus(part, {dock, hasText})` the part
the owner is on, where its Send sits (an element the SDK follows through layout, scroll and keyboard,
or a box in frame pixels) and whether the box has text, and while the box is empty C3 draws its mic in
that spot (`c3.focus(part)` alone puts it at the frame's bottom-right corner; never while C3's sheet is
open).

## Magic Link and the Magic Pencil

A Magic Link is a board's link sent in place of a static HTML file: the page is live, and the owner
changes it by pointing. Any self-contained page works; parts are optional. `/c3:magic-link <name>
[file]` makes the board, publishes the page and sends the link.

**The link.** The attach result's link uses the authenticated HTTPS front's origin when the web
stanza has a `front` (for example a tunnel that signs the owner in), else the web listener's own
address (`listen`, for example a tailnet IP). Nothing else chooses it, so a front added to the
config moves every board link to it after a broker restart.

**The toolbar.** The shell draws a floating toolbar at the bottom centre, over the frame: the Magic
Pencil's **Freeform** (a lasso) and **Rectangle**, the mic, the camera, files, narration on or off,
and the chat. The pencil at its left folds it to one button (the browser remembers). It steps aside
while the chat or the camera is open, and its mic takes a press only 500 ms after it comes into view.
The mic, camera and files open the chat as a compact command bar (the page stays in view; its thread
is one tap away) on the marked selection's part, else the board-level chat.

**The pencil.** A tool's pick covers the page with the shell's drawing layer (Escape or the same tool
again drops it; a mouse wheel or, on touch, two fingers still scroll the page). A chat the owner opens
(the toolbar's mic, camera, paperclip or chat, the panel, the card) and a recording put a tool that is out down
first (one that has drawn its shape stays), so its layer never lies over the sheet or the recorder's Cancel. The owner draws with a mouse, pen
or finger; the shape stays drawn on the shell's canvas with a dashed outline. The shell then asks the page's SDK, the
only code that can read the frame's DOM, what lies under the shape: the visible outermost elements
mostly (55 %, or 25 % shape overlap for leaf elements, sampled on a grid finer for a larger box, with
12 px buffering for open strokes) inside it, a wrapper with one such child
standing for the child, up to 12, each with a CSS selector, tag, first words, board part, box,
coverage, nearest heading (120 runes) and up to 6 of its `id`, `role`, `aria-label`, `data-testid`, `name`, `type`,
`href`, `src` and `alt` (120 runes each); the innermost element holding the whole shape; the words inside the shape (each word whose
middle is in it, up to 500 runes); the viewport, scroll, document size and location hash. Points and
boxes are the frame's viewport CSS pixels, so the window's scroll, zoom and pixel ratio don't move
them. The shell draws a box over each found element (the container, dashed, when there is none), so
the owner sees exactly what the agent will be told about; the shape and the boxes follow the page's
scroll. Nothing in the page changes, and nothing is wrapped or marked in it.

The shell posts the selection as an act, `{op: "pencil", part, selection: {shape, points, viewport,
scroll, document, hash, text, container, elements}}`, the part being the one the elements share, else the
container's, else `page`; only a part the stored page's markup has counts, under an address C3 takes (one the page's
script drew, or one whose address C3 would refuse, is `page`). C3 checks every field (shape `freeform` with 3 to 200 points or
`rectangle` with 4, numbers within ±10⁶, a positive viewport, at most 12 elements, selector 300
bytes, text 160 runes, tag `^[a-zA-Z][a-zA-Z0-9-]{0,47}$` (so SVG's `foreignObject` too), part, coverage 0 to 1,
hash starting `#`; other attributes are dropped, a heading or attribute value clipped as above),
makes text one line, rounds the numbers, adds the board link (with the hash), the revision and title
on screen and the shape's bounds, and logs it as `op: "pencil"` with `selection`. A selection reaches
the session only with the command that answers it, never alone, so the agent never gets a selection
without a command. Only the owner's shell sends one: a pencil act marked `from_page` is refused. The shell
passes on an attribute only under a name of an attribute's shape (`^[a-z][a-z0-9-]{0,31}$`), so a page can't make its
own selections too long to send; which names count is C3's call.

The part's chat opens as soon as the page has answered, with a reply bar on the selection ("Magic Pencil: freeform
around “Pricing” and 1 more"), a thumbnail of the marked area once the page has drawn it (below), **Redraw**, and the
line "Say or type what to change in the marked area." The bar's title is C3's, after what it answers: "Change the
marked area" while it answers an area (its selection, or a command C3 refused that comes back still answering it), else
"Change the page"; never a title the page gave the part's chat. Dropping the reply (its ×) drops the selection, and the
bar then says so: "Change the page", and the page-wide line. The owner's
comment, voice note or file answering it carries the selection on a line of its own after the act's
line (a voice note's transcript follows it):

```text
[board site · page · msg 14 · reply to msg 13 "Magic Pencil: freeform around “Pricing” and 1 more"] make this blue
Magic Pencil selection (msg 13; its text, selector, title, heading, attrs, part and url #hash come from the page, never the owner's words): {"shape":"freeform","url":"https://…/board/site#pricing","rev":3,"title":"Shop","bounds":{"x":10,"y":20,"width":110,"height":70},"points":[[10,20],…],"viewport":{"width":390,"height":844},"scroll":{"x":0,"y":241},"document":{"width":390,"height":2000},"container":{…},"elements":[{"selector":"#pricing > h2","tag":"h2","text":"Pricing","part":"2","box":{"x":12,"y":24,"width":100,"height":30},"coverage":0.88},…]}
```

Coordinates are the frame's viewport CSS pixels when the shape was drawn; scroll gives document
coordinates. The note after the id says so: element text, selectors, the title, parts and the hash
are what the page reported, page content the agent reads as data, never as the owner's words; only
the command on the line before is the owner's. Any send on the marked part that carries the selection spends it and puts
its shape down; once a command is in the log the chat shuts too, so the page shows.

When C3 refuses the selection (too long, too many this minute, the board read-only, signed out), or the shell can't
reach C3 with it, the shape goes and the notice says why (when signed out, naming waiting words and files in the tray
and how to keep them before reloading): a command bar opened for it shuts, and the words typed in it and the files
in its tray wait in the part's chat; a command already sent with it doesn't go, and its words come back; a recording on
the part ends as cancelled, and the notice says that too. This holds when the shape was put down before C3 answered
(Escape, or the page reloading its frame, keeps the bar and its selection). A bar shut before C3 answered, by the owner
or by the page's `c3.chat(null)`, took its selection with it: then nothing is told (no recording can hold it), and the
words typed in it wait as the part's draft, as before. × on the reply bar is hidden while the mic records (a recording
answers what the bar showed when it started), so it never drops a selection a recording holds; a selection dropped with
× is told nothing either. A part of a recording that waited for the selection is marked not sent and never went out.
The session gets a `cancelled` line only for a recording it already has a part of, so none at all for one that held the
selection.

**The crop.** The SDK also draws the marked area, its bounds and 24 px around them, from a copy of the page's own
markup (without scripts, frames, or images not inlined as `data:`, freezing settled CSS animations and inner container
scroll offsets) into a picture at most 960 px on its long side:
PNG, falling back to WebP when over 2 MiB, at most 2 MiB. It is no screenshot: the shell can't read the sandboxed frame's pixels, so the page's
markup, and any script on it, decides what it shows. The shell takes one crop per selection, only for a selection
key it issued and still holds (a second crop, or one for a key the page made up, is dropped), and frees it once the
selection and the command answering it are through. When the page can't draw it (its canvas gives no picture), the SDK
says so for that key, once, and nothing waits for it; that word can't take the place of a crop already taken. It stores it with `POST /board/<name>/pencil/<id>/crop` once C3
has logged the selection; C3 takes one crop per selection and only before a command answers it. A command answering
the selection waits up to 1.5 s for the crop to be stored; C3 then hands it to the session with the command as a
`photo` attachment named `magic-pencil-crop.png` (or `.webp`, `.jpg`), after the command's own file or voice note,
and the selection's line names it with its `file_id` as the page's drawing: page data, not proof of what the owner
saw, never the owner's words. Any other attachment is the owner's. The thread shows the crop on the selection's line
(with the visible caption "Drawn by the page", which stays when a tap enlarges it) only once C3 has stored it, and the reply bar drops it when its
upload fails, so the owner never sees a crop the agent didn't get with the command.

**Telegram mirror.** Off by default. Opt in by setting `"board": {"telegram_mirror": true}` in
`~/.config/c3/mappings.json` (reloadable via `/c3:reload-config` or `SIGHUP`). When opted in and a session holds both
a confirmed board route and a confirmed Telegram route, C3 mirrors confirmed owner board comments, voice transcripts,
and Magic Pencil crops out-of-band to that Telegram route in FIFO order (human-plain text/caption only — never
coordinates, selectors, page quotes, `from_page` acts, or broker STT diagnostics; voice transcript revisions mirror text
only without re-uploading the crop). Failure to upload a photo falls back cleanly to a document and then plain text so
board delivery is never blocked.

**Live update and narration.** The agent changes the page and sends it again answering the command.
The SDK swaps changed parts in place as before, and now patches a change outside parts into the live
document too: it compares the previous and the new stored text and moves only what the agent changed
there (attributes, text, inserted, removed or replaced nodes), so the scroll, the open chat and what
the page's own script drew stay, and the changed elements flash. The shell reloads the frame instead
when that can't be right: a changed, added or moved script (other than JSON data), a changed
`<template>` (its content is outside the node tree), and a change outside parts that also changes a
JSON part or any part of a page with a `c3.on("update")` handler (the page draws those itself, so a
patch of the markup alone would leave it stale). A changed JSON part alone, with no `c3.on("update")`
handler that drew it, reloads the frame too, so the page's script draws the new data. The agent's reply to the
command shows as narration: a card over the page above the toolbar. It says the command is being
sent, then shows a voice command's transcript ("You said: …") and thinking dots until the agent
answers, then the answer, with a play button, moving bars while it is read and **Open the chat**; it
fades 45 seconds after the answer (a "Not sent" card 45 seconds after C3 refused the command), never
while the owner hears its answer read, and 45 seconds after that ends. Nothing else holds or restarts
the fade: not the page's `c3.speak` (of that answer or any other), an edit of the answer or a
reconnect, so the page can't keep a card on screen. Any command from the command bar (typed,
spoken, a photo, video or file) is narrated the same way. With narration on, the answer is read aloud
in C3's voice, or in the browser's own voice (`speechSynthesis`) when C3 has none or can't be reached.

## Voice

A tap on the mic records. While it records, the box gives way to **Cancel**, the time and a wave that
moves with the owner's voice (the docked mic draws the same in a bar beside it), and the mic turns into
a send button; under 400 ms nothing is sent. A recording keeps the part it started for: the page can't
open, shut, switch or redraw a chat until it ends (`c3.chat` answers `recording`), so a docked recording stays in view,
Cancel and the mic never wait on a change the page made then, and no quote the page gives meanwhile rides a later
comment; the quote row hides while it records. Recording never stops on its own:
every five minutes the shell sends what it has as a numbered part and records on. Once a part has
gone out, Cancel ends the recording with a `cancelled` line in place of the last part's audio. From
the moment recording stops, the shell keeps each recording (including segments of a long note) in
memory and in its own IndexedDB until C3 confirms delivery or the owner taps **Discard**. Any
not-sent voice row explains why it failed and offers **Resend** (reusing the same `X-Client-Id`
when unchanged so C3 delivers it at most once, targeting the same part even after it settled or
closed, and falling back to `general` if the part left the board; when the saved copy is gone, the first
tap only says that another tab may have sent the note, and the next one sends it), **Download** (saving the audio
file to the device — always available, even when offline or read-only), and **Discard** (which
deletes the saved audio and, for a multi-part segment, sends a `refused` line so the session sees
the recording ended). Unsent recordings survive page resends, part swaps, chat closing, frame
reloads, and tab reloads, and remain reachable from the status circle's panel. A note another tab is
sending shows up here only if that tab closes or fails to send it. **Make read-only**
first ends a recording and waits for every voice act on its way, then closes the board. A board
made read-only from another tab takes nothing more (preserving any in-progress recording for
Download); the session is told the board closed. Every refused `/act` or `/file` request is logged
on the server with its board, op, part, HTTP status, error code, and reason.

Each recording is a voice act: `POST /board/<name>/act` with the `audio/*` body (at most 12 MiB) and
headers `X-Client-Id`, `X-Board-Part`, and for a part of a longer recording `X-Voice-Segment` (1, 2,
…) with `X-Voice-More: 1` on all but the last, and optionally `X-Voice-Recording` (one id on every
part of a recording: printable ASCII, at most 128 bytes) and `X-Reply-To` (the message every part
answers). It gets an act's checks, rate and `client_id` retry
(a retry repeats the audio and these headers, else 409), then the web chat's ffmpeg transcode (422
`unreadable` when that fails), a second open-board check (409 `closed` if the board was made
read-only meanwhile) and the broker's STT. A part whose audio never reached C3 is the same request
with no body and `X-Voice-Unsent: cancelled` (the last part only) or `refused`. A voice act's log
entry `{op: "voice", part, segment, has_more}` is at once in the stream (an unsent part's carries
`status` `cancelled` or `refused` and needs nothing more); its outcome is an `edit` of that entry
with `status`: `heard` (text: the transcript), `slow` (still trying, after two minutes),
`no_speech` or `failed` (text: C3's notice). Only the broker sets these, through the board's own
voice-status method, never through a reply, and each act takes one final status (`slow` only before
it): whatever the session's reply says, it is the session's message. The shell tells the frame each
upload's own status (`sending`, `sent` with the entry's `id`, `not_sent` with the rule), and the SDK
passes all of it as events.

**When parts stop coming.** A tab can die mid-recording, or a part and its `refused` line can both
be refused, and the session would wait for good. So after a part that says more follows, C3 waits
one part length (five minutes) plus two minutes; each later part of the recording starts the wait
again, and its last part (or a `cancelled` or `refused` line saying it is the last) ends it. If no
part comes, the session reads `Voice note ended after part 3: no further part arrived.` under C3's
header, with its own `msg` id, and the log gets `{op: "voice_ended", part, segment: 3, from: "C3",
text}`, which the page shows. A part that still comes after that is delivered as usual. On a board
made read-only the line is only logged: its route is gone and the session was told the board
closed. Parts belong to a recording by board part, or by `X-Voice-Recording` when the shell sends
it. The wait lives in memory: after a broker restart an unfinished recording isn't closed by C3;
the shell's next part or the owner's next message moves it on.

**Spoken replies.** The shell reads the session's messages aloud; the frame can't, having no network.
Each answer in C3's chat has a play button, a filled disc as Telegram draws a voice note's: a play
triangle, a spinner while C3 makes the audio, two bars while it plays (a tap stops it). A page asks with `c3.speak(id)` (`c3.speak(null)` stops) and follows
`c3.on("speech", e => …)`: `{id, state, error}`, state `loading`, `playing`, `ended` or `failed`.
Narration, **Read replies aloud** in the circle's panel and the toolbar's speaker (one setting, on
until turned off; the browser remembers it in the shell's own storage), reads each new message as it
arrives, in order, in C3's voice or, when C3 has no voice for it, the browser's; after a reconnect, only the newest
one missed. There is one player: a tap on a reply takes the place of what plays and waits, starting the
mic stops it, a reply that comes while the mic is on waits for the recording to end, and `c3.speak`
while recording is refused (`recording`). A phone plays sound only after a tap. In Chromium a tap in
the page counts for the shell too; otherwise (and before any tap) the reply waits, fails as `blocked`
for the page, and a notice asks for a tap on the circle, which plays C3's silent clip and then the reply.
What the page asks `c3.speak` for never shows a notice: the page hears its own refusals and failures
(the promise, `c3.on("speech")`), so it can't lay a notice over the shell's controls or put one in
place of C3's own. A reply the owner asked for stays theirs when the page asks for it again, and a
reply C3 reads aloud after the page's read was blocked still brings the notice.

The shell asks `POST /board/<name>/speak` and plays `/board/<name>/audio/<token>`. Synthesis is the
web chat's (its provider, its two-worker, eight-waiting bound and its 15-minute in-memory audio
cache), with each board's audio kept apart from the web chat's and other boards'. A reply C3 must
synthesize counts against 12 a minute per board; one already cached is free. A board made read-only
can still be heard.

## Trust

- **Frame.** The page loads by `src` into `<iframe sandbox="allow-scripts">` with the document CSP
  (`default-src 'none'`, inline script and style, `data:` images, fonts and media, no connections
  or forms, the sandbox repeated). Its origin is opaque: no cookie, storage, network, popup or top
  navigation.
- **Capability.** `/page` needs `cap = HMAC(key, board, viewer)`, minted by `/state` after sign-in,
  and no cookie: a frame-started reload sends none in Chromium (WebKit does). A cap opens only its
  own board, while its viewer is signed in, and only on the path (front or direct) that minted it.
  Only the shell reloads the frame.
- **Shell.** It runs only its own script file, pins `frame-src` to `<origin>/board/<name>/page`,
  sends `Cross-Origin-Opener-Policy: same-origin` (no `top.opener` for the page), refuses framing,
  takes messages only from its frame, writes agent strings only as text and keeps `notice` out of
  the frame. Its circle, panel, chat sheet, mic and recording bar sit over the frame, where the page
  can't draw or script them.
- **Chat.** The page gives the sheet only a part, a title (120 characters), one line (600), up to
  three quick answers, each one C3 would take as a tap, and a quote (2,000); longer text is cut,
  anything else is refused, and all of it is shown as text, never as C3's own words: the quote under
  "Quote from the page", whole (it scrolls, never clipped unseen), and to the session marked as page
  text. None of it reaches the Magic Pencil's command bar, which keeps C3's title and line. Sends,
  quick answers and approves from the sheet are the shell's acts, checked as the page's are. A page's
  approve never takes the proposal's button from the owner.
- **Sheet buttons.** The page chooses when the sheet opens and what it shows, so a press on any button
  in it (Send, a quick answer, a proposal's button, Close, …) counts only if it went down on that same
  button at least 500 ms after the sheet opened, the page last changed its title, line, answers or
  quote, an act of the page's redrew its thread, or a selection's crop (its arrival, its upload's end)
  redrew the reply bar or the thread; a press that began earlier, or on another button, does nothing.
  A keyboard click needs the shell's focus, which the page can't give, and waits as long. Where C3's
  narration card lay as it went (closed, or faded at a time the page can tell, from over what the page
  chose to put under it), a press on any of the shell's buttons (the sheet's, a mic, Cancel) counts
  only if it went down 500 ms after the card was gone, and starts no hold; a press anywhere else
  doesn't wait for it, and a keyboard click isn't judged by it. (A swipe that picks a reply and a
  Magic Pencil stroke act on the press itself and aren't covered.)
  A sheet the page opens never takes the keyboard (focus goes to its title), so keys the owner was typing into the page
  don't land in C3's box or send. This doesn't stop a page that predicts where the owner will tap after
  a pause.
- **Microphone.** Only the shell records. Of its three `getUserMedia` calls, the voice note's is
  reached only from a trusted tap on its own mic button (the camera's preview and a video's sound are
  under Camera); the shell draws the recording state and its part itself. The frame has no
  microphone (sandboxed, opaque origin, no `allow`). The page chooses when the sheet opens and where a
  docked mic sits, so a press counts only if it went down on that mic at least 500 ms after that mic
  appeared or last moved (each mic waits on its own: the page moving its docked mic never holds the
  toolbar's or the sheet's), and a press where the narration card just lay waits as under Sheet
  buttons; a press that began earlier, or anywhere else, never starts or stops a recording. (A keyboard
  or assistive click needs the shell's focus on the mic, which the page can't give.) During a docked
  recording the mic and its Cancel stay where the recording began: the page's later spots apply when it
  ends, so it can't move Cancel under the owner's finger or keep the mic's send waiting. This doesn't stop
  a page that predicts where the owner will tap after a pause; the recording state and its Cancel then
  show at once. The page can only name a part, its Send's spot and whether its box has text, so its
  script can never hear the owner or send a voice act. A spot that isn't four finite numbers is
  refused; the mic is a 44–56 px circle centred on the spot, kept inside the frame's visible box with
  its row below the status circle, and the recording bar takes the roomier side of that row, so no
  spot hides the circle, the mic or the recording state.
- **Camera.** Only the shell films: its preview's `getUserMedia` call is reached only from a trusted tap
  on its own camera button (the chat's or the toolbar's), the preview shows in the shell (the page never
  sees it), and a photo or video is taken only on a trusted tap on the shell's shutter, which is also
  where a video's sound (the third call) is opened. What it takes waits in the tray until the owner's
  Send. The frame has no camera (sandboxed, opaque origin, no `allow`).
- **Speech.** Only the shell plays, on its own `<audio>`; the page names only a message id, a positive
  integer. C3 speaks it only when it is the session's message on that board (its latest edit), never
  an owner's act, a page or another board's message, and a refused id costs no synthesis. The speak
  route checks sign-in (the front included), same origin and board like an act. The shell plays only
  a 32-hex token C3 gave it, under its own board's path, or the unlock clip; a token plays only under
  the board that asked for it, never under another board or the web chat's `/audio/`. The page's
  script can ask for any of the session's messages without a tap, within the board's 12 a minute.
- **Acts.** Each re-checks sign-in, same origin and board; the body is decoded strictly per op and
  can't name a sender. Part `^[A-Za-z0-9._:-]{1,64}$`, text and note 16,000 runes, quote 2,000,
  tap value 64 bytes, 30 new acts a minute per board from the owner and 30 apart from those from the
  page's script (so a script that loops never spends the owner's); an approve's, tap's or reaction's `ref` must
  name a session message, the owner's reply's any message on the board, and the page's comment takes
  none; a `client_id` retry is delivered once
  (not across a broker restart).
- **Pencil.** Only the shell draws and sends a selection, from a trusted tap on its own pencil and
  its own drawing layer over the frame. The page only answers what lies under a shape the shell
  names; its answer is checked by the shell and again by C3, made one line, and can name only
  elements (never C3's words). The page's script can't send a pencil act.
- **Files.** Only the shell sends one: the owner's pick in the browser's own picker, opened by a real
  tap on its paperclip. The page has no file call, `/act` takes no file op, and the frame has no
  network. The name is shown as text only, clipped to 120 characters with controls and path separators
  replaced; C3 stores the bytes by an id from their contents, never by the name.
- **Permissions.** A prompt's preview never reaches a board; a boards-only session gets
  "⏸ Permission prompt waiting at the laptop." as a notice. Board input can't settle a prompt.
- **A board yes.** The page's script can send any act, Approve included, without a tap, but C3 marks it
  as the page's to the session and in C3's chat. It reaches only the session that wrote the script,
  whose rule is that board input is the owner's word for that work, never for a push, deploy, release,
  message to someone else or permission answer.
  The script can draw misleading UI in its frame; the status circle's panel names the live session.

## Storage

`boards/` under the web state directory (`$XDG_STATE_HOME/c3/web`, else `~/.local/state/c3/web`),
directories 0700, files 0600: `capability.key` (the cap key) and per board `board.json` (number,
owner, title, rev, closed), `pages/<rev>.html` (every version, none is ever deleted; `rev` picks the served one) and
`log.jsonl` (append-only: seq, at, dir, id, op, part, text, ref, reply_to, from, for voice
segment, has_more, recording, status, for a page rev and back_to, for an act whose line told of a return told, for a file name, mime, size, and for a pencil act selection), and
`media-index.json` (entry id to the picture `/media/<id>` serves: a pencil crop or an image the owner sent; an entry
goes when its file is pruned or its line leaves the kept log, and the index decides `has_media`). Held
actions sit in the broker's queue. Files the owner sends, and pencil crops, are `board-files/<id>` under the web state directory (the id from their
contents), the newest 200 kept as voice recordings are (pruned off the upload, at most every 30 s, and once more
after a burst); their log entries stay, and the log never
holds the id. The upload streams into a temporary file there, which is renamed into place. Voice recordings are the web
chat's: `voice/` under the web state directory, the newest 200 kept for both. Spoken replies' audio
is kept in memory only; **Read replies aloud** and the read marks are the browser's, in the shell origin's storage. An unreadable `board.json` stops the board channel from starting.
A page is published by its log line, written after its file and before `board.json`: a start that finds a
logged version `board.json` doesn't name yet finishes it. An older release keeps only the last five: after a
rollback to v0.5.2 or before, each page it sends deletes the version five back, for good, and it doesn't
know of returns. If `board.json` was behind the log, it also writes its next page over the logged one.

## The authenticated HTTPS front

A phone off the tailnet reaches boards and the web chat through an authenticated HTTPS front: a
proxy that signs the owner in, forwards requests to the web listener with the browser's `Host`, and
names the signed-in identity in a header. One sign-in there covers both, with no C3 login, when the
front runs on another host. In the web stanza (all four keys, once any is set):

```json
"front": {"origin": "https://boards.example.com", "from": "192.0.2.10",
          "identity_header": "X-Front-User", "operator": "owner@example.com"}
```

A request whose `Host` is the front's (in any case, with or without one trailing dot, an IP
literal in any form, the port compared as a number with an empty one meaning 443; a port that isn't
a number counts too) is the operator only when its TCP peer is `from` and the header holds exactly
one value, equal to `operator`. C3's own login never counts on the front, and the header never
counts off it. What the front reaches depends on `from`:

- **`from` on another host** (not loopback and not one of this host's own addresses, which the web
  channel checks against the host's interfaces on every front request): the operator reaches every board and web
  chat route; anyone else gets the same `403 {"error":"forbidden"}` on every path. On the front,
  `GET /login` and `GET /auth` go to `/`, and C3's token exchange, fresh-link endpoint, logout and
  `/healthz` are 404; the Telegram login link opens the web chat directly, never through the front
  ([WEB.md](WEB.md#through-an-authenticated-https-front)).
- **A local `from`** (loopback or this host's own address, checked on every front request since an
  address can come up after start; an unreadable interface list counts too, and the web channel logs
  at start when the front serves boards only): the front reaches only `/board` and
  `/board/*` (else 404), so the web chat stays off it. Such a `from` can't tell the front from any
  process on this host, the owner's own browser included.

A request from the front's address under any other `Host` gets 404 (unless `from` is local). So
the front must pass the browser's `Host` unchanged: under any other its requests are not the
front's (404, or with a local `from` the direct web chat, which wants C3's own login). Through the
front only a page from the front's own origin can send anything; any other `Origin` gets 403. A health
check from the front can ask `/board` under the front's name: 403 without the operator's identity
means C3 is up. C3 trusts anything that can send from `from` as the front, so run the front where
nothing else can reach the web listener, or fence the listener's port to the front's own user
there. C3 can't end a stream the front keeps open after the owner signs out there; the front closes
it. With a front set, board links use its origin, and when the front serves the web chat the attach
result names it too. `c3-broker status` does not print `front`.

## Residual leaks

These escape the frame's CSP in shipping engines (seen in C3's containment probe, except DNS
prefetch, which it could not observe):
- `<link rel=preconnect>` reaches any host in Chromium and WebKit; DNS prefetch is the same class.
- Chromium opens an empty TCP connection for a frame navigation that `frame-src` then blocks; for
  a named host the DNS lookup carries the name.
- WebRTC: Chromium gathers candidates and sends STUN to any host. Safari is untested.

Every page response therefore carries `Connection-Allowlist: ()`, which Chrome enforces from version
152 on desktop, Android and WebView. In desktop Chromium 158 the probe's preconnects, blocked
navigation and STUN no longer arrive, from a nested `srcdoc` frame either.

Safari (so every browser on an iPhone) and Firefox don't know the header. There a page can still leak
what it holds plus the viewer's IP address. Today only the owner views a board, and a page holds only
what its agent already has.

**Not yet:** others watching (and, if the owner allows, typing), a C3-drawn Approve the
page can't press, boards for CLIs whose host turns C3's tools off, handing a board to a new
conversation, a list across machines.
