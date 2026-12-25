# Web channel

The `web` channel is a small, private chat served by the broker. It
runs beside Telegram, gives the configured operator one browser conversation,
and drives the CLI session that has claimed the `(web, operator user id, no
topic)` route. It has no external resources or build step.

## Configure it

Install a broker version that contains the web resolver **before** adding the
`channels.web` stanza. An older broker sees the extra channel but cannot select
it and can refuse attaches.

Keep the Telegram stanza as the identity and login-delivery source of truth:

```json
{
  "schema_version": 1,
  "channels": {
    "telegram": {
      "bot_token": "...",
      "master_user_id": 123456789,
      "dm_chat_id": 123456789
    },
    "web": {
      "enabled": true,
      "listen": "100.100.10.20:8371",
      "public_url": "https://100.100.10.20:8371",
      "tls": true
    }
  },
  "allowlist": {"users": [123456789]}
}
```

`enabled` defaults to `true`. `listen` defaults to `127.0.0.1:8371`; C3 never
defaults to all interfaces. `public_url` must be one exact HTTPS origin with no
path, query, fragment, or user information when `tls` is enabled. A TLS listener
may bind only loopback or a Tailscale address (`100.64.0.0/10` or
`fd7a:115c:a1e0::/48`). Web refuses to start unless Telegram is already
registered and `master_user_id` is nonzero and in `allowlist.users`. Only
`enabled`, `listen`, `public_url`, `tls`, `front` (the web chat and boards
behind an authenticated HTTPS front, [Sign-in flow](#through-an-authenticated-https-front))
and `upload` ([Upload links](#upload-links)) are legal in the web stanza. `c3-broker status` prints `enabled`, `listen`,
`public_url` and `tls`, and the live CA fingerprint when TLS is on; it does not
print `front`. With `listen` on every interface (`0.0.0.0` or `[::]`) a
page opened at one of this host's network addresses can't sign in or send (403): put
that one address in `listen`, or the HTTPS origin a proxy serves C3 at in
`public_url`.

When this host doesn't have the `listen` address yet (a tailnet address comes up
after the broker at boot), web and boards still start, sessions keep their
routes, and C3 retries the bind until it works, waiting 1 s at first and at most
30 s. The broker log has the failure once and `web: listening` when it serves. An
address the host never gets reads the same, so check `listen` if that line never
comes. A malformed `listen` or a port in use still refuses to start.

## Attach and use it

Run the attach tool with the exact selector:

```text
attach web
```

That releases the session's prior Telegram claim and claims the web route. To
return to a Telegram route, use `attach telegram` followed by the normal DM,
name, or topic-id selection. Because the exact words `web` and `telegram` are
selectors, a Telegram topic literally named either word must be selected with
structured `name=web` / `name=telegram` or by id.

For on-the-go use, add web without releasing the Telegram topic:

```text
attach +web
```

The `+` form keeps the topic as a held input route and makes web the output
route. `output telegram` or `output <topic-name>` can move the output without
changing the held set. `detach target=web` ends the add-mode web leg and leaves
the Telegram route held. Plain `attach web` remains the intentional
single-route switch shown above.

The web route uses **Drive output mode**: unqualified `reply` calls land on the
session's output route. A session may hold several routes while driving one
output route; with more than one held, inbound carries `[web]` or
`[telegram · <topic>]` so the agent can see its origin. A single reply can use
`channel=<held-route>` without moving output. Messages on routes the session
does not hold remain durably queued until claimed.

The Drive chip and the Chat header make that ownership primary. An attached
route shows the CLI name reported by C3 and a shortened working directory, for
example **`● claude · ~/projects/example`**; a long path is middle-ellipsised.
It shows **`● connected`** when the route is attached but holder details are not
yet known, and **`○ no session`** immediately after release. Tap the Drive chip
to open the session sheet with the CLI, full working directory, PID, stable
session id, and claim time. The full path is intentionally available: this is
the authenticated operator's private, agent-driving surface, not content sent
to a shared channel. Presence is memory-only and live-only; opening an SSE
stream receives the current value, but it is not written to conversation replay
or browser-session persistence.

Phase 1 is drive-only. Web has no Allow/Deny buttons and cannot answer `ask`.
Permission prompts and questions must be answered at the laptop, so an on-the-go
drive should use permissions that were deliberately pre-approved.

## On-the-go mode

Say **“start on-the-go mode”** or **“switch to the web chat”**
(or run `/c3:on-the-go`). The agent treats that as an explicit output-mode
request: `attach +web` adds the web route, keeps the Telegram topic held for
input, makes web output so replies land in the browser, and announces Drive
mode in one line. The attach response sends or confirms the Telegram DM login
link as usual, or, behind a front that serves the web chat, names the front's
origin instead.

When **🔊 Voice** is turned on or off, the web chat sends the agent a system
notice saying **“Spoken replies ON”** or **“Spoken replies OFF.”** While it is
on, the agent follows the channel's spoken-reply guidance and writes short,
speakable prose; when it is off, normal rich-text guidance applies.

Say **“end on-the-go mode,” “back to Telegram,”** or **“back to the topic”**
(or run `/c3:off-the-go`) to end the web leg. The wrapper uses
`detach target=web`; because the Telegram topic was never
released, it remains held and becomes output without re-attachment or guessing.
The agent then announces Telegram mode. Permission prompts and
`ask` remain laptop-side throughout on-the-go mode.

## Sign-in flow

1. After a successful `attach web`, the broker checks for a live browser
   session. If none exists, it creates a 10-minute, single-use login link and
   sends it to the configured Telegram operator DM with previews disabled
   (not when the web chat is served through a front, below).
2. The link opens `/auth`; its secret is after `#`, so it never reaches the
   server in the request URL, logs, referrer, or a preview fetch.
3. Choose **Open in browser** from Telegram. In-app browsers commonly use a
   separate cookie jar and do not trust user-installed CAs. Then tap **Continue**.
4. Continue exchanges the secret with a same-origin POST, clears it from the
   address bar, and stores an HttpOnly, SameSite=Lax session cookie.

If the link is old, used, or unavailable, the login page's **Send me a fresh
link** button asks the broker to send another link to the configured operator.
It never accepts a user id from the browser. The endpoint allows one successful
request per minute and five per hour. The local command `c3-broker web link`
also asks the running broker to mint and DM a link; it never prints the secret.

### Through an authenticated HTTPS front

With `front` set and its `from` on another host (not loopback and not one of
this host's own addresses, read from the host's interfaces when the web channel
starts), one sign-in covers the web chat and boards: the front signs the owner
in and C3 asks for nothing more. `attach web` then sends no Telegram login link
and its result names the front's origin; the Telegram link above, from
`c3-broker web link` or the login page's fresh link, still opens the web chat
directly (laptop or tailnet). A local `from` can't tell the front from any
process on this host, the owner's own browser included, so with one the front
serves boards only, as before, and attach sends the Telegram link as above. The
rules for a request whose `Host` is the front's when it serves the chat (how the
`Host` is compared, the stanza and fencing the front are in
[BOARD.md](BOARD.md#the-authenticated-https-front)):

- It is the operator only when its TCP peer is `from` and the identity header
  holds exactly one value, equal to `operator`. Anything else gets the same
  `403 {"error":"forbidden"}` on every path; C3's own cookie never counts there.
- The operator reaches every web chat and board route. `GET /login` and
  `GET /auth` go to `/`; the token exchange, the fresh-link endpoint, logout and
  `/healthz` are 404, so the front can't mint, spend or end a C3 login.
- Off the front nothing changes: the identity header never counts, and a request
  from the front's address under another `Host` gets 404 (unless `from` is
  loopback).
- The front viewer's chat state (client ids, streams, the spoken-replies
  preference) is keyed by `front:<operator>`, which no cookie hashes to, and is
  never written to disk: every browser through the front shares one
  spoken-replies setting, it resets to off when the broker restarts, and a send
  retried across a broker restart is delivered again (as on a board).
- The page hides its Logout for a viewer the front signed in (every `prefs`
  frame tells the page so); sign out at the front. C3's own login keeps Logout.

## Phone access over the tailnet (private CA)

1. Set the tailnet `listen` address, matching HTTPS `public_url`, and `tls: true`.
2. Restart the broker; confirm `c3-broker status` shows `tls=true` and `ca_sha256`.
3. Run `c3-broker web ca` (or download unauthenticated `GET /ca.crt`).
4. Android: open the file and install it as a CA certificate; the monitoring notice is expected.
5. iPhone: install the profile, then enable full trust under Certificate Trust Settings.
6. Open the Telegram magic link with **Open in browser**; in-app browsers do not trust user CAs.
7. Open `public_url` and expect a normal padlock with no certificate interstitial.
8. If the tailnet IP changes, update `listen` and `public_url`, then restart; the leaf reissues and the CA stays.

Tailnets that issue certificates can instead keep C3 on loopback and use
Tailscale Serve as the HTTPS terminator. Set Serve's `*.ts.net` origin as
`public_url`, leave `tls` off, and keep Funnel off.

## Install as an app

Sign in first, open `/`, then install from that page so the app's start URL is
the chat root. On Android, use Chrome's menu and choose **Add to Home screen**.
On iOS, use Safari's **Share** menu and choose **Add to Home Screen**. iOS
ignores the SVG app icon, so C3 also serves the required 180×180 PNG touch icon.
The manifest lists 192×192 and 512×512 PNG icons first, both with the `any`
purpose, so Chrome on Android can offer installation as well as a shortcut.

The installed app has its own cookie jar. Open a fresh Telegram magic link
inside the installed app and sign in there again; signing in in an ordinary
browser tab does not authenticate the installed copy. While Drive is visible,
or while Voice or Hands-free is on in Chat, C3 requests a screen wake lock and
re-acquires it after the page becomes visible or the browser releases it.
Unsupported browsers simply continue without a wake lock.

The normal mobile boundary remains foreground use: keep the installed app
visible and the phone screen on, in a cradle or on loudspeaker. The wake lock
supports that pattern but does not make iOS background audio work; iOS suspends
microphone and Web Audio capture when the app is backgrounded or the screen
locks. C3 asks an active recorder to stop and save its assembled blob as an
IndexedDB draft on page hide, but browser termination can still outrun that
asynchronous recorder and database work.

## Security model (T1–T20)

1. The send body contains only `text` and `client_id`. C3 rejects extra JSON and
   stamps channel, route, operator, message kind, version, and time itself before
   running the default-deny inbound gate.
2. Login secrets are 32 random bytes, base64url encoded, expire after ten
   minutes, and are consumed atomically once. Failed exchanges do not burn a
   different valid link and are paced per remote address.
3. The secret is carried in a URL fragment. `GET /auth` is side-effect-free;
   only the operator's Continue POST can consume it.
4. Browser sessions use random HttpOnly, SameSite=Lax cookies and idle out after
   24 hours. Only each cookie's SHA-256 hash is persisted; the raw credential
   exists only in the browser. The cookie lasts for the same idle window across
   browser restarts. Secure is set for TLS or an HTTPS public URL.
5. Authentication, send, logout, and fresh-link POSTs require same-origin
   evidence. SSE requires the cookie and refuses an explicitly foreign Origin.
   No route sends CORS headers.
6. The default listener is loopback. HTTP headers and idle connections have
   timeouts, ordinary POST bodies are capped at 64 KiB, voice-note bodies at
   12 MiB, a piece of an upload at 8 MiB with 30 seconds of silence at most, and SSE has no server-wide write timeout. `/healthz` reveals only
   that the listener exists.
7. The fresh-link endpoint always targets the configured operator, is debounced
   to one per minute and five per hour, and labels the Telegram DM as requested
   from the login page.
8. A successful web attach mints at most one link during the attach debounce;
   two near-simultaneous claims do not produce a DM flood.
9. Used, expired, and unknown login secrets return the same denial copy. No
   secret is put in a query, server-rendered page, referrer, or log line.
10. Web never reads the Telegram token, poller, or offset store. Telegram is
    registered first and transports cannot replace another registration.
11. Outbound replies inherit the broker's structural claimed-route check; a
    tool cannot override the destination with supplied arguments. The trusted
    voice-preference system notice is channel-authored after an authenticated
    same-origin change and bypasses `GateInbound`, matching the broker's own
    `broadcastSystemEvent`; browser-authored messages still pass the gate.
12. The cookie is an **agent-driving credential**: a holder can prompt a CLI
    whose tools act on the laptop. Copying the web state files does not supply
    that credential. The surface is tailnet-private by design, not a public
    chat service.
13. The private CA and leaf keys are ECDSA P-256 PKCS#8 files, mode 0600, under
    `$XDG_STATE_HOME/c3/web/` (or `~/.local/state/c3/web/`); no private key is
    logged, served, or sent through Telegram.
14. IP literals are encoded as `iPAddress` SANs. The leaf also covers
    `localhost`, both loopback IPs, the configured listener and public hosts,
    and the machine hostname.
15. C3 creates the CA only when both CA files are absent. A missing, corrupt, or
    mismatched half is a startup refusal, never an automatic trust-anchor swap.
16. With `tls` enabled every listener, including the loopback twin, is HTTPS;
    C3 never leaves a plaintext listener beside it.
17. C3 sends no HSTS header. A stale private-IP HSTS entry could strand the
    phone after an address or certificate change.
18. TLS refuses empty-host, `0.0.0.0`, and `::` listeners; the agent-driving
    surface is never bound to every interface.
19. An agent-supplied document `path` may name any broker-readable local HTML
    file. C3 accepts and audit-logs that path under the same trusted-local-agent
    model as Telegram file sends, then persists a private copy for the web page.
    This is a real local-file read and on-screen disclosure boundary: do not
    point it at secrets. The web channel limits the new exposure to regular
    `.html`/`.htm` files of at most 5 MiB, stores copies and their directory as
    0600/0700, retains only the newest 200 documents, cookie-gates reads, and
    renders them with the document sandbox and CSP described below. It does not
    claim that an extension check identifies harmless content. Exploiting the
    files-directory symlink TOCTOU between its `Lstat` and the `O_NOFOLLOW` file
    open requires write access to the state parent, normally as the broker uid.
20. With `front` set and `from` on another host, the front is a second
    agent-driving credential: whoever can send from `from` with the operator's
    identity drives the session. Fence the listener to the front as
    [BOARD.md](BOARD.md#the-authenticated-https-front) says. Same-origin and SSE
    Origin rules apply on the front as off it. A local `from` never opens the
    web chat on the front, since any process on this host could send from it.
21. An upload link's 128 random bits name a route and are no credential: every
    upload route needs the sign-in or the front, and writes need same-origin
    evidence. Uploaded names never choose a path, on disk or in a zip. The upload
    page is the only one that may be framed, and only by C3's own pages; the chat
    takes its progress messages from that frame and origin alone. The sign-in
    page returns only to `/upload/<32 hex>`, checked on both of its pages.

## Transport behavior and limitations

On a physical keyboard, Enter sends and Shift+Enter inserts a line break; on
touch devices Enter keeps inserting a newline and the **Send** button sends.

Browser input is accepted synchronously by `POST /send`. A `202` means “sent”:
the broker accepted it onto the route worker queue, not that it is already on
disk. A broker crash in the short interval before the worker appends can lose
it. A `503` leaves the same browser message in retry state; retries reuse the
same `client_id` and message id so accepted input is not emitted twice. A voice
note that C3 couldn't take through a fault of its own (any other `5xx`: no
ffmpeg, a full disk) becomes the draft, with **Resend draft**; when it can't,
because it is a part of a longer recording or another draft is waiting, it is
retried like a `503`.

Replies use SSE with a 20-second heartbeat. The browser reconnects and replays
the last 200 sequenced conversation events: agent replies and edits plus
accepted operator-message echoes. If its `Last-Event-ID` is older than that
ring, the page says **history may be incomplete**. Reply ids and SSE sequence
ids remain monotonic across broker restarts. Typing and status notices are live
only and are not replayed. The broker marks a notice with its kind (`held`,
`permission` or `warning`), so a reply is kept whatever it starts with. A reply,
document or edit is shown only once it is saved: when it can't be, the agent gets
an error, no page has it, and it can be sent again. Route presence is also live-only; the server sends a
current `presence` frame next to `prefs` whenever a stream opens.

On a fresh page, Chat reconciles those replayed messages, own rows, and edits
in memory, renders only the newest 20 rows, positions the conversation at the
bottom before revealing the Chat panel, and keeps earlier rows behind **Load
earlier**. Reaching the top loads 20 more while preserving the visible scroll
position. A live row scrolls automatically only when the reader was within 80
px of the bottom; otherwise a **↓ new** pill offers the jump.

Agent replies and edits render a safe Markdown subset in the browser: fenced
and inline code, bold, italic, strike, click-to-reveal `||spoilers||`, links and
bare HTTP(S) URLs, headings, one-level ordered and unordered lists,
blockquotes, horizontal rules, paragraphs/line breaks, and GFM tables. The web
channel advertises both `RichText` and `RichTables`; tables render in a
horizontal-scroll wrapper. Link targets are created only for
`http:`, `https:`, `mailto:`, and `tel:` schemes. Operator messages and status
notices remain literal text with line breaks.

## Documents in the page

An agent can create a self-contained HTML report, diagram, or explainer on the
shared host and send it to the web route with the reply tool:

```text
media: [{kind:"file", path:"/path/to/report.html", caption:"Report"}]
```

Use the caption as the one-line description. A reply containing only that media
item becomes one agent row; when text and a file are sent together, the normal
capability gate emits the text row first and the document card as the next row.
The card shows the filename and size with an **Open** control that uses a
full-screen viewer inside the current page. Opening in a new tab is rejected:
as a top-level document it would be outside the parent page's CSP box, and its
response sandbox would not stop it from navigating itself to an attacker page.

Documents must keep CSS and JavaScript inline and use `data:` URLs for images,
fonts, and media. The iframe has exactly `sandbox="allow-scripts"`, without
same-origin, forms, popups, downloads, or navigation permissions. The document
response repeats that sandbox in CSP and sets `default-src 'none'`, no
connections, no base URL, no forms, and only inline script/style plus `data:`
assets. Consequently document script runs in an opaque origin: it cannot read
the session cookie or parent DOM, call same-origin C3 endpoints, fetch the
network, navigate the operator page, open popups, or persist origin storage.
These guarantees depend on the browser enforcing iframe sandboxing and Content
Security Policy; do not put secrets in agent-generated HTML.

The web channel accepts only regular `.html` and `.htm` files up to 5 MiB. It
copies them under the web state directory with a random 128-bit token, a 0700
directory, and 0600 file mode. The file store and conversation replay each keep
their newest 200 entries independently. A replayed card can therefore outlive
its file; Open performs a HEAD check, marks a missing file **expired**, and
disables the card rather than opening a broken viewer.

## Live boards

A session can also publish a live board: one HTML page per board, served on
this listener at `/board/<name>` under the same login, in the same sandboxed
frame and CSP as documents. The owner comments on and approves the page part by
part, and only the session that made a board can hold it
(`attach +board:<name>`). Boards are their own routes and never touch the web
chat's stream, replay or message ids. The `front` key puts the web chat and
boards behind one authenticated HTTPS front, the web chat only when the front
runs on another host ([Sign-in flow](#through-an-authenticated-https-front)).
Routes, trust, storage and the front are in [BOARD.md](BOARD.md).

## Upload links

Telegram bots can't fetch a file over 20 MB. The `upload_link` tool gives the
session a link to a page where the owner sends files of any normal size, many at
once or a whole folder, from a phone or a computer. A link belongs to the route
it was asked for (a Telegram topic or DM, or the web chat; on a board the owner
sends big files [in its own chat](BOARD.md)), and expires 24 hours after its last
use. It needs C3's sign-in, or the front, like every web page: signed out, the page
goes to the sign-in and comes back to the link. In Telegram, long-press the link
and choose **Open in browser**. The link names the front when it serves the web
chat, else `public_url`; without either it is a loopback address, which only this
host can open, and the tool says so.

**The page** shows live speed, time left and a bar per file. It carries on by
itself after a lost connection, a change of network, or a sign-out once the owner
is signed in again. It must stay open in the foreground: phone browsers stop a
page in the background.

**After a reload, or once its tab was closed,** the next page opened on the link in
that browser names the unfinished files. Choosing them again resumes them, and one
delivery brings them with those that had already arrived; if all had arrived, it is
delivered without a tap. What a page still open is sending is not offered to
another, and only one page is offered what was left. This needs a secure page
(HTTPS or localhost). On plain HTTP browsers offer neither locks nor hashes: only
the same tab names the files after a reload, a closed tab's are not mentioned
again, and unfinished files start over. Those already received still arrive, after
30 minutes at the latest.

**In the web chat** the 📎 left of the message box opens the same page in a sheet
over the chat (`POST /upload` answers with the chat's own link, the same one while
it lives). Closing the sheet only hides it: sending goes on, 📎 shows how far, and
leaving the chat asks first. A ⚠️ in its place, until the sheet is opened, says a
file was refused, or that files a reload or a closed tab cut off have to be chosen
again. The chat looks for those when it starts, without a tap.

**What arrives.** One selection is one delivery: the bot posts "Received 3 files
(1.2 GB)" on the route (in the web chat the files show as the owner's own message,
which is never read aloud), and the session gets one message listing each file's name,
size and `up-…` id for `download_attachment`. If no session holds the route, the
message waits in its queue. A folder, or more than 10 files, comes as one zip with
its paths. A page that went away for 30 minutes delivers the files that are
complete; the others can still be resumed for 24 hours.

```json
"upload": {"max_file_mb": 1024, "max_total_mb": 5120}
```

These are the defaults: the largest file, and everything C3 stores in all. C3
also takes at most 2,000 files at once and keeps 512 MB free on the disk; a
selection that can't fit is refused before it is sent, and one that becomes a zip
needs its size twice. When the total is reached, files a session has fetched go
first, the oldest first. A file nobody fetched goes after 14 days, with a line on
its route. What its route can't be told (a deleted topic, the bot removed) goes to
the owner's direct chat with the bot, both when files arrive and before they are
removed; the session's message then waits in the route's queue as always. With no
direct chat either, C3 keeps the files, logs it and tries again, at most hourly.

**How it resumes.** `POST /upload/<link>/files` names the selection and answers
with each file's id and the offset C3 has. `HEAD …/files/<id>` tells the offset,
`PATCH …/files/<id>` with `Upload-Offset` appends a piece of at most 8 MiB, and a wrong
offset gets `409` with the right one. What came of a cut piece is kept. A new
request on a file ends the old one, so a connection that went silent holds nothing
up. `DELETE …/files/<id>` removes a file, and `POST …/done` closes the selection;
repeating it changes nothing.

**Storage.** `$XDG_STATE_HOME/c3/web/uploads/`: `state.json` and `files/`, 0700/0600.
C3 names the files; the owner's names are labels, and no route serves an upload
back. The first `download_attachment` moves a file to
`$XDG_CACHE_HOME/c3/upload/attachments/<id>.<ext>`. If `state.json` can't be read C3
turns uploads off and says so in the broker log, and removes nothing.

**Behind a proxy** allow bodies of 5 MB (nginx `client_max_body_size 5m;`), or the
page falls back to smaller, slower pieces, and turn request buffering off
(`proxy_request_buffering off;`), so a cut piece isn't sent again from its start.

## Drive view

**Live and Hands-free are off for now.** Their voice-activity detection cut
recordings off in the middle at noise and silences, so the page hides Drive's
**Live** target and Chat's **Hands-free** button and its state pill; a later
voice round replaces them with a streaming voice model. Their code stays, and
the Live and Hands-free rows below describe it, not what the page offers.

The signed-in page lands on **Drive**, a full-screen audio appliance layered over
the same recorder, VAD, upload retry, playback queue, MediaSession, wake-lock,
and earcon state used by Chat. **Chat** remains the complete conversation UI and
keeps its composer, microphone, Voice, Stop, Replay, logout (C3's own login
only), rows, safe Markdown rendering, and persistence behavior. The Drive
**Chat** corner target and the Chat-header **Drive** target switch panels. A horizontal view
swipe is accepted only when it begins within 24 px of the left or right screen
edge, travels at least 80 px, and drifts less than 30 px vertically. Left and
right arrow keys also switch views when focus is not in an editor. The last view
is remembered in guarded local storage; the first visit uses Drive. Panel and
lamp transitions take 150 ms and are removed by reduced-motion preferences.

Drive makes the whole canvas the state lamp: charcoal **TALK**, red **REC**,
amber **WAIT**, green **SPEAKING**, blue **LIVE**, or deep-red **NO SESSION**.
The word carries the state independently of colour. Only recording/listening
breathes, and reduced motion removes that and the press scale. The centre circle
is only a hold-to-talk target; it has no idle tap or multi-tap command. During a
push-to-talk hold, an **▲ lock** affordance appears above the circle and brightens
after 30 px of upward movement. Upward movement of at least 60 px locks the
recording. Cancellation is down-only and two-stage: a down-dominant movement of
at least 96 px arms a visible red **release to cancel** zone, and only release
while still inside that zone's cached bounding rectangle commits. Returning
above 96 px or making horizontal movement dominant disarms it. Sideways
movement never arms or commits cancel, and crossing the zone without releasing
there does not cancel. Arming gives one 20 ms tick; disarming is visual-only.
Movement under 30 px does nothing, and 30–59 px upward only previews the lock.
The synthetic click after release is ignored for 400 ms.

| State | Circle press | Circle release | Separate Cancel target | Mute | Live (700 ms hold) | Replay |
| --- | --- | --- | --- | --- | --- | --- |
| `idle` | Starts the existing push-to-talk recorder; the first use opens the browser microphone prompt. Slide up 60 px to lock or down 96 px into the release zone to arm cancel. | Uploads unless the hold locked or release occurs in the armed cancel zone. | Hidden. | Latches mute. | Enters Live. | Requests and replays the newest agent reply. |
| `recording · held` | Keeps recording; up 60 px locks, while a down-dominant 96 px drag only arms cancel. | Sends normally; release in the armed zone commits guarded cancel. | Hidden. | Ignored. | Ignored. | Ignored. |
| `recording · locked` | A tap is send-only; no circle gesture can cancel. | The locking hold's release keeps recording; a later circle release sends. | Hold the visible red **✕ Cancel** target for 700 ms. An early release aborts. | Ignored. | Ignored. | Ignored. |
| `sending` / `thinking` | Ignored, except that a press during Live's 1.2-second send beat cancels that not-yet-started upload. | Ignored. | Hidden. | Latches mute and prevents the upcoming readout. | Ignored. | Ignored. |
| `speaking` | Stops and marks this reply interrupted, drops its remaining audio, and starts push-to-talk; in Live it starts the existing VAD barge-in capture. Push-to-talk retains the lock and guarded down-cancel gestures. | Push-to-talk sends unless locked or deliberately cancelled; Live capture still ends through VAD. | Hidden unless the new recording locks. | Cuts this reply immediately. | Ignored. | Requests and restarts the newest reply. |
| `live · listening` | Starts recording immediately. A down-dominant 96 px drag arms guarded cancel; sideways movement does nothing. | Does not normally end the recording; release in the armed zone cancels, otherwise VAD ends the utterance. | Hidden. | Latches mute without closing the live microphone. | Exits Live. | Requests and replays the newest reply. |
| `held / no session` | Records like idle and permits the same lock and guarded cancel gestures so the driver's action is preserved locally. | Refuses an unlocked send, or keeps a locked recording until its send tap, then gives the fixed **send refused** notice. | Appears only after lock and uses the same 700 ms hold. | Ignored. | Ignored. | Ignored. |

When Live VAD accepts an utterance, the sending earcon starts a 1.2-second beat
before the upload. Pressing the circle during that beat cancels the pending
upload and shows **cancelled** on the transcript line. A committed cancel under
five seconds discards the clip. At five seconds or longer, including during the
Live send beat, C3 keeps it as the one-slot draft and says **saved as draft**.
If the document becomes hidden during the beat, C3 cancels the beat timer and
starts that upload immediately. Push-to-talk has no delay.
The Live corner target is deliberately hold-only; a short tap shows **hold to
switch live**. A browser `pointercancel` is not treated as a deliberate cancel:
an unlocked push-to-talk recording is stopped into the draft slot instead.

All driver feedback goes through one notice table. Earcons use a 0.15 gain and
a 5 ms attack: `armed` is 880 Hz; `sending` rises 660→880 Hz; `error` is 220 Hz;
`accepted` is 990 Hz; `reply` is 560 Hz; `endspeak` falls 660→440 Hz; `entering`
rises 520→760 Hz; `reconnect` rises 520→700 Hz; `leaving` is two 320 Hz tones
with a 60 ms gap; and `document` is 1040 Hz. The vibration vocabulary includes
routine 15/20 ms ticks, a 30 ms confirmation, rising `[20,40,20]`, accepted
`[20,30,20]`, answer `[30,60,30]`, attention `[50,80,50]`, document
`[10,30,10,30,10]`, discard `[60,40,60]`, and error `[40,60,40,60,40]`.

| # | Change / notice kind | Vibration | Earcon | Spoken notice |
| --- | --- | --- | --- | --- |
| 1 | Hold start / `hold-start` | `15` | — | — |
| 2 | Lock engaged / `locked` | `[20,40,20]` | `entering` | — |
| 3 | Push-to-talk send / `sending` | `30` | `sending` | — |
| 4 | Upload accepted / `sent` | `[20,30,20]` | `accepted` | — |
| 5 | Send or recording discarded / `send-cancelled`, `recording-cancelled` | `[60,40,60]` | `error` | “Send cancelled” or “Cancelled” |
| 5b | Long cancel retained / `draft-saved` | `[20,30,20]` | `accepted` | “Saved as draft” |
| 6 | Live on / `live-on` | `[20,40,20]` | `entering` | “Live on” |
| 7 | Live off / `live-off` | `[20,40,20]` | `endspeak` | “Live off” |
| 8 | VAD listening / `listening-start` | `15` | `armed` | — |
| 9 | VAD speech ended / `speech-end` | `20` | `sending` | — |
| 10 | Transcript ready | folded into reply-ready | — | — |
| 11 | Reply arrived / `reply-ready` | `[30,60,30]` | `reply` | — |
| 12 | Reply starts speaking / `speaking-start` | `20` | — | — |
| 13 | Reply finishes speaking / `speaking-end` | `15` | `endspeak` | — |
| 14 | Barge-in / `barge-in` | `[30,30]` | `armed` | — |
| 15 | No session / session returned | `[50,80,50]` / `[20,40,20]` | `leaving` / `entering` | “No session” / “Session” |
| 16 | Disconnected / reconnected | `[50,80,50]` / `[15,40,15]` | `leaving` / `reconnect` | — |
| 17 | Permission held / returned | `[50,80,50]` / `[20,40,20]` | `leaving` / `entering` | “Permission held” / “Permission returned” |
| 18 | Document received / `document` | `[10,30,10,30,10]` | `document` | “Document received” |
| 19 | Error / send refused | `[40,60,40,60,40]` | `error` | — / “Send refused” |
| 20 | Mute / unmute | `30` | `endspeak` / `entering` | “Muted” / “Unmuted” |

Each notice carries its speech policy in the same table. The safety words
`no-session`, `session-returned`, `permission-held`, `permission-returned`,
`recording-cancelled`, `send-cancelled`, `draft-saved`, `draft-found`,
`send-refused`, `muted`, `unmuted`, and `reply-timeout` always speak, independent
of mute. The remaining state words — **Connected**, **Live on**, **Live off**,
and **Document received** — speak only while spoken replies are enabled and
unmuted. Earcons and enabled haptics still fire in either case. **Haptics** in
the **Session & settings** sheet gates vibration only; it defaults on, and the
Replay tick uses this same gate. Browsers without the Vibration API, notably
iOS Safari, hide the switch and keep sound-only feedback.

Entering Drive requests spoken replies unless the Drive mute latch is set. If
mobile autoplay has not been unlocked, the first Drive gesture performs the
existing same-origin unlock and `/voice` preference change. **Mute** is not
pause: it stops current audio locally at once, clears queued chunks, turns the
server preference off so later replies are not synthesized for this session,
and never resumes mid-sentence. Unmute affects the next clean reply. **Stop** in
Drive is the speaking-state circle barge-in; **Replay** remains a corner target
and the existing MediaSession replay actions remain available. Replay actions
request that persisted agent message through `POST /speak`, so an expired or
missed live audio event is served from cache or synthesized again. The
MediaSession pause action has stop semantics rather than resumable pause.

Agent text is never sent to browser speech synthesis. The last reply beneath the
circle is plain text preprocessed with the same Markdown, URL, emoji, and glyph
stripping rules as the bundled TTS plugin; tapping its text opens Chat, while
its small play button requests that reply's audio. The one-line
voice-note label is replaced by its transcript edit. A screen wake lock is held
for the whole time Drive is visible, even when Voice and Live are off.

`hasUnsentWork()` is the page's single leave predicate. It covers a recorder
that is active or starting, an active Live capture, Live's pending send beat,
every optimistic row still in the upload/retry map, an in-memory draft not yet
confirmed durable, and an IndexedDB write in flight. Thinking or speaking alone
does not count once the server has accepted the note. Browser navigation and
close use the native `beforeunload` prompt, and logout uses an explicit
confirmation; switching between Chat and Drive does not leave the document and
does not prompt. Logout also deletes what this browser still keeps unsent, and
asks first: the draft, the boards' recordings and the notes of unfinished
uploads (over plain HTTP only this tab's).

On `visibilitychange` to hidden and `pagehide`, an unreleased Chat or Drive
push-to-talk capture is stopped and assembled into one IndexedDB
`c3-drive-draft` slot instead of being auto-sent. Live keeps its existing forced
upload on hide, including immediate delivery of a blob already waiting in the
send beat. Both push-to-talk and Live recorders request data every second so
their chunk lists already hold most of the capture before the asynchronous
`stop` event. The next load never auto-sends: Drive offers **Resend draft ·
Discard** and says **unsent recording found** once, while Chat shows the same
choice in a small bar. Resend reuses the stored client id and normal upload retry
path while retaining the slot through retries. Only a `202 Accepted` response
deletes it; a refused resend restores the in-memory offer and writes the slot
again. Discard deletes it. IndexedDB can be unavailable, full, or denied, and a
browser or operating system can kill the page before the MediaRecorder `stop`
event or database transaction completes, so this is a best-effort last hook
rather than a transactional background recorder.

## Voice

The microphone button is a push-to-talk toggle: tap once to record and again
to stop. Clips shorter than 400 ms are discarded, and uploads over 12 MiB are
refused. A recording has no length limit: every five minutes the page sends
what it has as a numbered part and records on, starting the next part before
the last one stops so no word falls between them, as a board does. The mic
button keeps the whole recording's clock and names the part it is on
(**● 7:12 · part 2**). Each part is its own row, labelled **part 1**, **part 2**,
**part 3, the last**, drawn joined to the next, and the session reads each
transcript under `Voice note (part 1; more follows):` or
`Voice note (part 3, the last):`. Parts are transcribed separately and can reach
the session out of order; each line carries its number and whether it is the
last. A recording that has sent a part always ends with a last part: its audio,
or a line saying it was not sent. Cancelling it (Drive's cancel gestures),
Drive refusing the send while no session is attached, and a part C3 refuses
each send that line (`… the recording was cancelled; this part was not sent.`
or `… C3 couldn't take this part; it was not sent.`), and the row says
**Cancelled, not sent.** or **Not sent: C3 refused it.** Once a part has gone
out the rest can no longer become a draft: hiding the page, or a browser
`pointercancel`, sends it as the last part. `/voice-note` reads a part's place
from the headers a board voice act uses: `X-Voice-Segment` (1 to 999),
`X-Voice-More: 1` on all but the last part, and `X-Voice-Unsent: cancelled`
(last part only) or `refused` with an empty body for a part that was not sent;
a retry of a part's client id must repeat its place. Chrome and Android
normally produce WebM/Opus, while iOS commonly produces `audio/mp4` with AAC.
The channel accepts browser `audio/*` input and transcodes it at the HTTP edge
with ffmpeg to 48 kHz mono OGG/Opus before it enters the existing STT chain.
The original browser file is deleted after conversion. After origin and
authentication, `/voice-note` checks content type, size, then client-id
idempotency; a conflicting client id sent with a bad content type therefore
returns 415 rather than 409.

Converted voice notes live under the web state directory in `voice/`, mode
0600, with the newest 200 retained. Their channel-minted file ids continue to
work with `retranscribe` while retained. The optimistic `🎤 Voice note` row is
persisted like other operator rows and shows C3's live status under its label:
**sending** while it uploads, **Transcribing…** once C3 has it, then the
transcript fading in where that was. C3's notices land on the row the same way,
as persisted edits only the broker sends (a session's reply never edits a voice
note): **No speech heard** when STT heard nothing, **Couldn't transcribe** on a
failure, and **taking longer** once a note has waited two minutes, which a
transcript or final notice always replaces. Microphone capture
requires a secure context, so use the private-CA HTTPS link or loopback
`http://127.0.0.1`; the page hides the mic and explains the requirement on an
insecure origin.

The header's 🔊/🔇 control enables spoken agent replies for that browser
session. The enabling tap first plays the same-origin `/audio/unlock` silence
clip to satisfy mobile autoplay rules, then persists the preference. Synthesis
can incur provider cost and runs only while at least one web session has spoken
replies enabled and a connected SSE stream. Web leaves the speech language
automatic; the web mapping accepts no voice-language key.

Replies play in arrival order through one reusable player. **Stop** ends the
current queue and **Replay** requests the last reply through authenticated,
same-origin `POST /speak`. Every agent bubble, including a persisted row, has a
keyboard-accessible play button; it reads **…** during on-demand synthesis and
**⏸** while that message is playing. Operator bubbles never have one. Browser media-session
controls expose play, pause, stop, replay-last, and replay-previous actions on
supported lock screens. Synthesized MP3 is memory-only: audio URLs expire after
15 minutes and are not written to replay history or `sessions.json`. If Android
freezes the tab and loses the live-only audio event, the reconnected page asks
`/speak` for only the newest agent id when it is newer than the last audio that
actually played and spoken replies remain on; it never walks backward through
older replay rows. `/speak` accepts only an agent reply id still present in the
persisted replay ring, returns 404 otherwise, uses cached audio first, and runs
explicit synthesis even when the stored Voice preference is off. It shares the
normal two-worker/eight-waiting synthesis bound and returns 503 when synthesis
is unavailable. Text delivery never waits for or fails with TTS; a provider
failure produces at most one short live notice per minute.

Voice-note transcript edits remain literal text. Above roughly 240 characters,
Chat shows their first two approximate lines and final line with a real
**✂ ⋯ ✂** button between them. The button expands or folds the middle in place,
reports `aria-expanded`, and uses a short height transition that is removed by
the reduced-motion preference.

## Hands-free

Hands-free is off for now; its button is hidden (see [Drive view](#drive-view)).
What follows describes the code the page keeps.

The header's **🎙 Hands-free** button turns on Voice, unlocks playback in the
same tap, asks for microphone permission once, and then holds that microphone
open until Hands-free is turned off. A text-and-icon pill shows the complete
turn loop: **listening → recording → sending → thinking → speaking →
listening**. Turning Hands-free off stops capture and playback and releases the
microphone. Moving the app to the background pauses voice detection; if that
happens during a recording, the page finishes and uploads the utterance first.

| State | Entry action | Exits |
| --- | --- | --- |
| `idle` | Hands-free is off and the microphone is released. | Enabling Hands-free opens the microphone and enters `listening`, or `speaking` if a reply is already playing or queued. |
| `listening` | VAD follows the ambient floor and arms capture. Tracking for a recent reply is retained for its 90-second late-audio window. | Speech enters `recording`; matching late audio enters `speaking`; disabling enters `idle`; reconnecting with an unanswered inbound id returns to `thinking`. |
| `recording` | A recorder captures the continuously delayed microphone stream. | Hangover, the 60-second cap, or hiding the page stops after 300 ms and enters `sending`; a short utterance returns to `listening`. |
| `sending` | The captured blob uploads with its client id. All attempts share a 60-second deadline. | Acceptance records the inbound message id and enters `thinking`; failure or deadline expiry marks the bubble **not sent**, sounds the error cue, and enters `listening`. Push-to-talk uploads retain their normal retry policy. |
| `thinking` | The 90-second reply cap runs. The first agent message with no `reply_to` or one matching the inbound id becomes the active reply; a different non-zero `reply_to` is ignored, and so is a message without one that a reconnect replays before the inbound message's own `own` event. Its 10-second audio wait is refreshed by typing. Transient SSE errors retain both ids; a reconnect restores this state while the inbound id is still awaited. | Audio for the active reply enters `speaking`; the audio wait, reply cap, or a closed SSE stream enters `listening`; disabling enters `idle`. `own`, `status`, `typing`, and unrelated message events do not select a reply. |
| `speaking` | Reply audio plays while VAD calibrates for barge-in. | Playback completion enters `listening`; confirmed speech enters `recording`; disabling enters `idle`. |

The dependency-free VAD samples the microphone every 50 ms. It removes each
block's mean, then estimates speech-band RMS by scaling that time-domain RMS by
the square root of the 300–3400 Hz fraction of FFT power. The thresholds
therefore remain calibrated in time-domain RMS units while rumble and
out-of-band hiss are suppressed. An adaptive ambient-noise floor is used.
Speech starts after two samples above
`max(noise × 2.5, 0.012)`, ends after 900 ms below
`max(noise × 1.8, 0.008)`, discards speech shorter than 280 ms, and caps an
utterance at 60 seconds. A continuously live 300 ms delay supplies pre-roll;
the recorder continues for another 300 ms after the end hangover. These
thresholds are tuned for a foregrounded phone in a cradle or on loudspeaker,
not a pocket or a screen-off session.

While a reply is speaking, VAD ignores its first 400 ms to sample a playback
floor from the microphone alone, then requires 400 ms above
`max(playback × 8, 0.07)` to barge in. Spoken replies stay on the browser's
ordinary `<audio>` output and are deliberately not captured into the Web Audio
graph: capturing a media element can silence it on WebKit/iOS. A successful
barge-in stops and marks the reply **interrupted**, rejects later audio chunks
for it, removes the first 200 ms of loudspeaker leakage from the next capture,
and starts recording. Microphone-only playback-floor calibration is
best-effort, especially on iOS, whose echo cancellation is weaker than
Chromium's. The armed cue is a short 880 Hz tone; captured/sending uses two
rising 660/880 Hz tones; errors use a low 220 Hz tone. Earcons are quiet, use a
5 ms attack ramp, and mute VAD for 200 ms after each cue finishes.

If road noise or loudspeaker leakage repeatedly starts capture at the wrong
time, turn Hands-free off and use the push-to-talk microphone button. Loss of
the microphone or denied permission is reported under the conversation; fix
the browser permission and tap Hands-free again.

Web state lives in `$XDG_STATE_HOME/c3/web/`, or
`~/.local/state/c3/web/` when `XDG_STATE_HOME` is unset. The directory is mode
0700. `sessions.json` stores hard floors for the next reply, inbound, and SSE
event ids alongside sessions, each session's spoken-reply preference, and
client-message outcomes. `sessions.json` and
the append-only `replay.jsonl` are mode 0600 and are
updated with fsync-backed atomic state writes or fsynced replay appends. Browser
sessions and their cookies survive broker and browser restarts for the remainder
of their 24-hour idle window, as do recent client-id outcomes and the replay
ring. Ten-minute login links, typing, and status notices do not survive restart.

When the broker holds a message because no CLI owns the web route, the page
changes its connection label to **no session attached**. A later reply, edit,
or typing event changes it back to **connected**.

The private CA must be installed once in each phone's normal browser trust
store; Telegram's in-app browser may still reject it. A changed tailnet IP
requires a config update and restart so the leaf SANs can be reissued, but does
not require reinstalling the CA.

Other current limits: there is one web conversation per operator. Inbound
supports text, voice notes, and file or folder uploads via 📎 or upload links,
while agent outbound media on web chat is limited to HTML documents (no photos,
polls, reactions, buttons, or remote permission verdicts). A CLI session can
hold Telegram, web, and board routes at the same time, with one output route.
Synthesized audio is intentionally transient rather than conversation history.
Two open tabs sharing one browser session both receive the live audio event and
play each spoken reply.

## Phone verification checklist

- Install the CA from `c3-broker web ca` in the phone's system CA trust store.
- Confirm its SHA-256 fingerprint matches `c3-broker status`, then expect a padlock.
- Confirm `c3-broker status` shows web enabled, `tls=true`, the tailnet listener,
  and the exact HTTPS public URL.
- On mobile data, open the tailnet URL and request a fresh link.
- Tap the DM link once inside Telegram, then repeat with **Open in browser**;
  confirm the normal browser retains the session and the used link is denied.
- Confirm the page says connected and replies arrive incrementally over SSE.
- Send text and verify the attached CLI receives one `<channel>` turn; force one
  retry and verify it keeps one message id.
- Grant microphone permission, record a voice note, and confirm the `🎤` row
  goes from **sending** to **Transcribing…** to its transcript. On iOS, verify
  the `audio/mp4` recorder path. Record past five minutes and confirm part 1
  arrives while the mic keeps recording.
- Install from `/` after login on Android and iOS; open a fresh magic link
  inside the installed app and verify its separate cookie jar signs in.
- Enable spoken replies with one tap, hear a reply, then exercise each bubble's
  play button, Stop, Replay, and lock-screen media controls. Drop SSE before an
  audio event, reconnect, and confirm only the newest unheard agent reply is
  requested through `/speak`.
- While Hands-free is off, skip the next three Hands-free steps.
- Enable Hands-free with one tap and complete a full
  listening→recording→sending→thinking→speaking turn with the phone foregrounded
  in a cradle. Verify the wake lock survives a visibility change and its own
  release event.
- Speak over TTS after its 400 ms calibration window; confirm playback is
  marked **interrupted**, no later chunk for that reply plays, and the new
  utterance keeps its opening word. Repeat on iOS and record any self-barge-in
  caused by weaker echo cancellation.
- Background the page while listening and confirm VAD pauses without releasing
  the mic; background it while recording and confirm the finished clip uploads.
  End the microphone track and confirm the loss message and idle state.
- Hold `/voice-note` requests in a network failure. Confirm a Hands-free bubble
  becomes **not sent**, sounds the error cue, and returns to listening 60 seconds
  after its first attempt; confirm push-to-talk continues its existing retries.
- Trigger typing, an edit, a held notice, and a permission notice; verify their
  distinct page treatments and that permission still waits at the laptop.
- Reconnect with an old Last-Event-ID and verify **history may be incomplete**.
- Logout and verify the stream closes and the next visit returns to login.
  Through the authenticated front, confirm the page shows no Logout.
- Finally, reattach the CLI to its Telegram topic and complete a normal Telegram
  round trip.
