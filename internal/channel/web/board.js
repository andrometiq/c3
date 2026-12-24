// C3's board shell: the status circle and its panel, the chat sheet, the mic, and the bridge between this board's
// sandboxed frame (the agent's page, which fills the window) and C3. Only messages from the frame's own window are
// taken; agent and page strings reach this document only as text.
(() => {
  "use strict";

  const LIMITS = { textRunes: 16000, quoteRunes: 2000, valueBytes: 64, keepBytes: 64 << 10, logEntries: 500, fileBytes: 20 << 20,
    captionBytes: 6 << 10 }; // a file's caption travels percent-encoded in a header, which a fronting proxy refuses when large
  const PART = /^[A-Za-z0-9._:-]{1,64}$/;
  const ACT_FIELDS = { comment: ["part", "text", "quote", "ref"], approve: ["ref", "part", "note"], tap: ["part", "value", "ref"], react: ["ref", "emoji"] };
  const PAGE_ACT_FIELDS = { ...ACT_FIELDS, comment: ["part", "text", "quote"] }; // the page's comment answers no message
  const RULES = { 409: "closed", 413: "too_big", 429: "rate", 503: "offline" };
  const STREAM_KINDS = ["message", "edit", "reaction", "action", "page", "status", "notice", "media"];
  const REFUSALS = { 401: "Signed out. Reload to sign in.", 403: "This board can't be opened.", 404: "This board can't be opened." };
  const RETRIES = 3;
  const RETRY_MS = 1000;
  const RETRY_MAX_MS = 30000;
  const TYPING_MS = 10000;
  // Voice, as the web chat records it; a long recording goes out as numbered parts while it goes on.
  const VOICE = { minMs: 400, segmentMs: 5 * 60 * 1000, timesliceMs: 1000, retryMs: 1000, retries: 2 };
  const VOICE_DB = { name: "c3-board-voice", version: 1, store: "recordings" };
  const NOTICE_MS = 5000; // a notice shows this long under the circle, then fades
  // The docked mic (a page that draws its own chat) is a circle this wide, kept this far inside the frame's visible box
  // and from the status circle; the recording bar sits gapPx beside it. A page that names no spot gets the corner.
  const MIC = { minPx: 44, maxPx: 56, marginPx: 4, gapPx: 6, defaultPx: 48, cornerPx: 16 };
  // A press on a mic counts only if it began on that mic at least this long after the mic appeared or last moved: a
  // page that opens the sheet or moves a docked mic as a finger lands never starts a recording. Every button in the
  // chat sheet waits as long after the sheet opens or the page reshapes it, so the page can't time a tap onto Send, a
  // quick answer or an Approve either.
  const MIC_SETTLE_MS = 500;
  const READ_AFTER_MS = 1000; // a part's replies count as read once its chat has shown this long in a visible tab
  const VOICE_TYPES = ["audio/webm;codecs=opus", "audio/webm", "audio/mp4"];
  const VOICE_REASONS = { closed: "the board is read-only", rate: "too many this minute", too_big: "too long",
    unreadable: "C3 couldn't read the recording", unauthorized: "signed out, reload to sign in", not_found: "this board can't be opened",
    selection: "its selection was not sent", invalid: "the request was invalid", forbidden: "permission denied",
    conflict: "upload conflict", offline: "C3 can't be reached", unavailable: "server error",
    interrupted: "interrupted before C3 answered" };
  const VOICE_STATUS_ERRORS = { 400: "invalid", 401: "unauthorized", 403: "forbidden", 404: "not_found", 409: "conflict",
    413: "too_big", 422: "unreadable", 429: "rate", 503: "offline" };
  // A voice note's line in the chat: the upload's status, then C3's (heard: the transcript). A part of a long recording
  // that never reached C3 is a voice act with its own status, cancelled or refused.
  const VOICE_STATES = { sending: "Sending…", sent: "Transcribing…", transcribing: "Transcribing…",
    slow: "Transcribing… taking longer, C3 keeps trying.", no_speech: "No speech heard.", failed: "Couldn't transcribe it.",
    cancelled: "Cancelled, not sent.", refused: "Not sent: C3 couldn't take this part." };
  // The recording wave, as Telegram draws a voice note: one bar per stepMs (its loudest moment), newest on the right; a
  // bar is a dot in silence and grows with the voice. Loudness is RMS in dB, from gateDb above a noise floor that
  // follows the quiet level (down at once, up slowly, never above floorMaxDb) to ceilingDb at full height. It starts at
  // floorMaxDb, so the first pause sets it: a phone's gain lifts room noise well above -60 dB.
  // Plain zeros, as a mic sends while it warms up, don't set it, nor does a window that still begins with them.
  const WAVE = { samples: 2048, stepMs: 100, barPx: 3, gapPx: 2, levels: 200, ceilingDb: -10, gateDb: 6, floorStartDb: -30, floorMinDb: -90,
    floorMaxDb: -30, floorRise: 0.01, ringEase: 0.35 };
  // Spoken replies: why one wasn't read, and the setting's key in this shell's own storage (the frame has none).
  const SPEECH_REASONS = { not_found: "it is no longer on the board", rate: "too many this minute", unavailable: "speech is unavailable",
    offline: "C3 can't be reached", unauthorized: "signed out, reload to sign in", unplayable: "the audio didn't play" };
  const SPEECH_BLOCKED = "Tap the circle at the top right to hear replies.";
  const READ_ALOUD_KEY = "c3.board.readAloud";
  // The chat sheet. The page names a part and may give a title, one line for the top (its question, or what is decided)
  // and quick answers; C3 clips the strings to these and shows them as text.
  const CHAT = { titleRunes: 120, askRunes: 600, choices: 3, followPx: 80 };
  // The owner's long lines fold as the web chat folds a voice note's transcript: past thresholdChars a line shows its first
  // two lines and its last, with a ✂ ⋯ ✂ button between them for the rest; lineChars is one line when it has too few.
  const FOLD = { thresholdChars: 240, lineChars: 72 };
  // Why C3 refused a chat send or a selection. Signed out, the tab needs a reload (its stream stops for good once C3
  // refuses it), as a voice note's line and the panel say; words given back live only in this tab's memory, so their line
  // asks the owner to copy them first.
  const CHAT_REASONS = { closed: "the board is read-only", rate: "too many this minute, wait a moment", too_big: "too long",
    offline: "C3 can't be reached, try again", invalid: "C3 refused it", unauthorized: "signed out, reload to sign in",
    not_found: "this board can't be opened", forbidden: "C3 refused it", conflict: "C3 refused it",
    unavailable: "C3 couldn't take it, try again" };
  const textBack = (error) => (error === "unauthorized" ? "Your text is back in the box: copy it before you reload." : "Your text is back in the box.");
  const keepInTab = (what = "them") => `to keep ${what}, sign in again in another tab and send ${what} before you reload.`;
  // Files a signed-out refusal puts back in the tray can't be copied out, and a photo or video from C3's camera exists only
  // in this tab: a reload empties the tray, so they are kept by signing in elsewhere and sending them first.
  const filesBack = (isText, verb = "are back") => `${isText ? `Your text and files ${verb}` : `Your files ${verb} in the tray`}: ${keepInTab()}`;
  const GENERAL = "general"; // the board-level chat: the circle's "Talk to the agent"
  const CROP_CAPTION = "Drawn by the page"; // a selection's crop is the page's picture of the area, never C3's screenshot
  const GENERAL_TITLE = "General";
  const THREAD_OPS = new Set(["comment", "tap", "approve", "voice", "voice_ended", "message", "page", "file", "pencil"]);
  // Replies: on touch a message is picked by a swipe right of swipePx; the owner's acts that may answer one.
  const REPLY = { swipePx: 48 };
  const REPLY_OPS = new Set(["comment", "voice", "file"]);
  // An agent message whose last line is "[apply: <label>]" is a proposal: that line is drawn as its Approve button.
  const PROPOSAL = /(?:^|\n)\[apply: ([^\]\n]{1,24})\]$/u;
  // The Magic Pencil. A freeform stroke keeps a point every stepPx, at most maxPoints; a rectangle smaller than minPx
  // either way, or a stroke of fewer than 3 points or under minPx along its larger span, is a slip. The page has
  // answerMs to name what lies under it. A selection outside any part, or in one C3 can't address, goes to the part
  // PAGE. Elements and their strings are clipped to what C3 takes.
  const PENCIL = { stepPx: 4, maxPoints: 200, minPx: 8, answerMs: 1500, elements: 12, textRunes: 160, headingRunes: 120, attrRunes: 120, maxAttrs: 6,
    selectorBytes: 300, hashBytes: 200, wordsRunes: 500, narrationRunes: 1200, narrationMs: 45000, cropWaitMs: 1500, cropMaxBytes: 2 << 20 };
  const PAGE = "page";
  const ATTRIBUTE_NAME = /^[a-z][a-z0-9-]{0,31}$/; // a short attribute name's shape; which names count is C3's call
  const PENCIL_HINTS = { freeform: "Draw around the area to change", rectangle: "Drag a box around the area to change" };
  // A press on a mic held this long records until it is let go (hold to talk); a shorter one is a tap (tap to start,
  // tap again to send).
  const HOLD_MS = 350;
  // The camera: a video goes out as one file, so it is recorded at a rate that fits C3's file limit for maxMs, and
  // stops on its own at either.
  const CAMERA = { videoBitsPerSecond: 1500000, audioBitsPerSecond: 64000, maxMs: 90000, photoQuality: 0.9,
    videoTypes: ["video/webm;codecs=vp9,opus", "video/webm;codecs=vp8,opus", "video/webm", "video/mp4"] };
  // A reply C3 couldn't voice (no synthesizer, offline, busy) is read by the browser's own voice instead.
  const LOCAL_SPEECH_ERRORS = new Set(["unavailable", "offline", "rate", "unplayable"]);
  const LOCAL_SPEECH_START_MS = 5000; // a browser voice that hasn't started by then never will
  const MAGIC_OPEN_KEY = "c3.board.magicOpen";
  const COMMAND_ASK = "Say or type what to change on the page.";
  const TAG = /^[a-zA-Z][a-zA-Z0-9-]{0,47}$/;

  const name = location.pathname.split("/")[2] ?? "";
  const base = `/board/${name}`;
  const READ_KEY = `c3.board.read.${name}`; // the owner's read marks for this board, in this browser
  const frame = document.getElementById("page");
  const controls = Object.fromEntries(["status", "badge", "panel", "title", "session", "typing", "unsent", "unread", "talk", "notice", "close", "waiting",
    "toast", "shield", "mic", "recorder", "clock", "dock-wave", "cancel", "aloud", "player", "chat", "chat-title", "chat-close", "chat-scroll",
    "chat-ask", "chat-choices", "chat-lines", "chat-new", "chat-typing", "chat-error", "chat-quote-row", "chat-quote-label", "chat-quote", "chat-drop-quote",
    "chat-text", "chat-recorder", "chat-cancel", "chat-clock", "chat-wave", "chat-send", "chat-mic", "chat-attach", "chat-file", "chat-reply-row",
    "chat-reply-text", "chat-reply-thumb", "chat-redraw", "chat-drop-reply", "chat-expand", "chat-camera", "chat-tray", "magic", "pencil", "magic-tools", "pencil-freeform",
    "pencil-rectangle", "magic-mic", "magic-camera", "magic-attach", "magic-narrate", "magic-chat", "pencil-layer", "pencil-stage", "pencil-ink", "pencil-picks",
    "pencil-hint", "narration", "narration-label", "narration-said", "narration-text", "narration-close", "narration-play", "narration-bars",
    "narration-open", "camera", "camera-view", "camera-clock", "camera-note", "camera-photo", "camera-video", "camera-close", "camera-shutter",
    "camera-flip", "camera-file", "lightbox", "lightbox-img", "lightbox-caption", "lightbox-close"]
    .map((id) => [id.replace(/-(\w)/g, (_, letter) => letter.toUpperCase()), document.getElementById(id)]));
  const early = [];
  let state = null; // /state, kept current from the stream: the one copy this shell holds
  let lastSeq = 0;
  let pageText = null; // the stored text of state.rev, which the frame's next diff starts from
  let loadedPageRev = 0;
  let pages = Promise.resolve();
  let kept;
  let isFrameReady = false;
  let isSynced = false; // false from a stream open until /state is read: stream events wait in `early`
  let syncs = 0;
  let isOffline = false; // the stream is down or C3 refused this tab: the circle stays amber until /state is read again
  let refusedStatus = 0; // HTTP status (401/403/404) that stopped the stream; cleared once C3 takes an act again
  let retryMs = RETRY_MS;
  let typingTimer = 0;
  let toastFade = null;
  let isPanelOpen = false;
  let isBatching = false;
  let lastClosed = false;
  // O(1) indexes over state.log, kept in sync by indexEntry() / rebuildLogIndex().
  const logById = new Map();
  const outEditsById = new Map();
  const inStatusById = new Map();
  const reactionsByRef = new Map();
  const approvedRefs = new Set();
  const approvesById = new Map();
  // Local shell-owned blob: URLs of the owner's sent photos, keyed by the sending key or msg id.
  const localMedia = new Map();
  // A selection's crop is the page's own drawing of the marked area (the shell can't read the frame's pixels): one per
  // selection key the shell issued and still holds, its blob freed once nothing holds the key.
  const heldKeys = new Map(); // selection key -> how many commands on their way hold it
  const crops = new Map(); // selection key -> { blob, mime, url }
  const cropUploads = new Map(); // selection key -> its one upload to C3
  const cropOutcomes = new Map(); // selection key -> "stored" or "failed" once its upload is through, "none" if the page drew none
  const cropWaiters = new Map(); // selection key -> [resolve]
  // Cached theme / canvas state (refreshed only on prefers-color-scheme or reduced-motion change, never in hot loops).
  const inkCtx = controls.pencilInk.getContext("2d");
  let inkColor = "";
  let waveColor = "";
  let isReducedMotion = matchMedia("(prefers-reduced-motion: reduce)").matches;
  const waveDims = new WeakMap(); // canvas -> { width, height }
  let inkRaf = 0;
  // Keyed chat row cache & tray dirty tracking so updates never tear down unchanged DOM or flicker images.
  let renderedChatPart = null;
  const renderedRows = new Map(); // row key -> { sig, node }
  let lastTrayPart = null;
  let lastTraySig = "";
  const pendingProgressNodes = new Map(); // part -> text node for rAF-throttled upload progress
  const progressRafs = new Map(); // part -> rAF id
  // Active touches on #pencil-layer for 2-finger pan/scroll passthrough on mobile.
  const activeTouches = new Map(); // pointerId -> { x, y }
  let panAbort = null;
  let panScrollPending = null;
  let panScrollRaf = 0;
  // Only this shell opens the microphone, after a real tap on its own button. The page only names the part (c3.chat,
  // or c3.focus for a page that draws its own chat, with where its Send sits); a recording keeps its part.
  const canReadTrack = Boolean(window.MediaStreamTrackProcessor && window.AudioData); // Chromium's window; Safari has it in workers, for video only
  const canRecord = Boolean(window.isSecureContext && navigator.mediaDevices?.getUserMedia && window.MediaRecorder);
  let composer = { part: null, dock: null, hasText: false }; // c3.focus: dock is the page's Send in frame CSS pixels, or null
  let recording = null; // {part, started, isOpening, dock, stop(isCancelled)} while the mic is on
  let voiceKeys = 0;
  let isClosing = false; // Make read-only is waiting for the voice acts on their way
  const micSettles = new Map(); // mic -> {at}: a press on that mic that began before this performance.now() is ignored
  let cardGone = null; // {box, at}: where the narration card lay as it went, and until when a press there is dropped
  let isShadowPress = false; // the last primary press began where the card just lay
  let micPress = null; // {mic, at}: the last trusted pointerdown on a mic, which its click must follow
  let sheetSettlesAt = 0; // a press on a sheet button that began before this performance.now() is ignored
  let sheetChangesSettleAt = 0; // the same after the page last changed the open sheet: Enter in its box is ignored until then
  let sheetPress = null; // {key, at}: the last trusted pointerdown in the sheet, which a button's click must follow
  const pressKeys = new WeakMap(); // a sheet button drawn afresh on each redraw -> what it does, so a redraw keeps the press
  let placedMic = ""; // where the docked mic was last put, to see it move
  let meterLine = ""; // the wave meter's last numbers, sent with a voice note for C3's log
  let audioContext = null; // the wave's where canReadTrack is false, made in the first tap on a mic: a phone runs one only after a tap
  const uploads = new Map(); // key -> the latest status (and kept Blob until confirmed or discarded) of a recording
  const sending = new Set(); // every voice act's promise until C3 answers it
  const stoppingVoiceParts = new Map(); // part -> count of recordings finishing stop() before upload() registers them
  let durableVoiceWrites = 0; // in-flight IndexedDB writes for voice durability
  let voiceDBQueue = Promise.resolve(); // serializes IDB put/delete so an older write can never resurrect a delivered/discarded note
  let voicesRestored = false;
  // Spoken replies play here, through one reusable player: the frame has no network. A phone lets a page play sound
  // only after a tap; Chromium counts a tap in the frame for this shell too, and a tap on the shell's circle always counts.
  const speechQueue = []; // replies waiting to be read: {id, audio}, audio a promise of {token} or {error}
  let speaking = null; // the queue entry the player (or the browser's voice) is on
  let isSpeakingLocally = false; // the browser's own voice reads `speaking`, not the player
  let localUtterance = null; // what the browser's voice reads
  let speechState = null; // {id, state, error}: the last one the frame heard, told again after a frame reload
  let isReadingAloud = readSetting(); // "Read replies aloud": each new agent message is read as it arrives
  let isAudioBlocked = false; // the browser refused to play until a tap: the reply waits at the queue's head
  let isAudioUnlocked = false; // the shell's silent clip played from a tap on it
  // The chat sheet's state lives here; the page only asks for a part's chat.
  let chat = null; // {part, title, ask, choices} while the sheet is open
  const drafts = new Map(); // part -> the owner's unsent text
  const quotes = new Map(); // part -> the quote the page gave its chat (perhaps what the owner selected), its lines without blank ones
  const failures = new Map(); // part -> {what, why, error, isTextBack, isFilesBack, isQuoteLeftOut, kind, card, line}: kept until ended
  const notifiedFailures = new WeakSet(); // failure records already told by a notice when hidden from the owner
  const parkedReplies = new WeakMap(); // recording handle -> a refused send's reply, restored when the recording ends
  const refusalsTold = new WeakSet(); // selections C3 refused whose notice also said the recording on them was cancelled
  const replies = new Map(); // part -> the id of the message the owner picked to answer
  const rowIds = new WeakMap(); // a drawn message row -> its message id
  const pendingActs = new Map(); // part -> {text, ref, file, progress, at, id} from the owner's Send, quick answer or file until its line is in the log
  const approving = new Set(); // proposals whose approve is on its way, until its line is in the log
  const voiceShown = new Map(); // a voice row's key -> the status last drawn, so only a change fades in
  const unfolded = new Set(); // ids of the owner's long lines unfolded with ✂ ⋯ ✂ (a sending line's key): they stay open across redraws
  let sendingKeys = 0; // a sending line's key, its handle until C3 gives it an id
  const pageTitles = new Map(); // part -> the title the page's markup gives it
  const pageParts = new Set(); // every part address in the stored page: a selection's part must be one of them
  const chatTitles = new Map(); // part -> the title the page last opened its chat with
  let shownRows = 0; // rows the open chat had when last drawn: only new ones follow the bottom
  let readingPart = null; // the part the sheet has shown for READ_AFTER_MS in a visible tab: its replies are read
  let readTimer = 0;
  let marks = { from: 0, parts: new Map() }; // read marks: the agent's replies on a part after its mark are unread
  // The Magic Pencil's state: the shape being drawn, the selection waiting for its command, the page's answers to
  // "what is under this shape", and the narration panel's command and reply.
  let drawing = null; // {kind, points, isDrawn, scroll, key, hits} from a tool's pick until the selection is logged or dropped
  let selected = null; // {key, id, part, kind, summary, postPromise}: the active selection the next command answers
  const pencilAnswers = new Map(); // key -> resolve, until the page answers or answerMs pass
  let pageScroll = { x: 0, y: 0 }; // the frame's scroll as the page last told it: a drawn shape follows it
  // Narration: the owner's command from the toolbar or the pencil, and the agent's answer to it, over the page.
  let narration = null; // {part, commands: Set of act ids, reply, phase: "sending" | "waiting" | "error", error}
  let narrationTimer = 0; // the card's fade, while it is armed
  let fadeKey = null; // what the done card showed when its fade was armed: its answer's id, or "error"
  let heardReply = 0; // the reply the owner (or C3's read-aloud, never the page) is hearing now
  // Files picked, shot or recorded for a part's chat, shown with a preview until Send: part -> [{file, url}].
  const trays = new Map();
  const sendingTrays = new Set(); // parts whose tray is on its way, one file after another
  // Files over LIMITS.fileBytes go up in pieces beside everything else on their part (upload.js), each with a row of its
  // own: its note's key -> {part, path, size, text, ref, act, source, row} and the engine's own fields.
  const bigFiles = new Map();
  const removals = new Map(); // a big file taken back -> settles once C3 has dropped it
  let camera = null; // {stream, facing, recorder, mode} while the camera is open

  const sleep = (ms) => new Promise((resolve) => { setTimeout(resolve, ms); });
  const toFrame = (message) => frame.contentWindow.postMessage(message, "*");
  const pageURL = (rev) => `${base}/page?cap=${encodeURIComponent(state.cap)}${rev ? `&rev=${rev}&raw=1` : ""}`;
  /** The stored text of rev, or null when it can't be fetched or read in full. */
  const readPage = (rev) => fetch(pageURL(rev)).then((response) => (response.ok ? response.text() : null)).catch(() => null);
  const frameStatus = () => ({ live: state.live, waiting: state.waiting, closed: state.closed, typing: state.typing });
  const messages = (count) => `${count} message${count === 1 ? "" : "s"}`;
  const randomID = () => [...crypto.getRandomValues(new Uint8Array(16))].map((byte) => byte.toString(16).padStart(2, "0")).join("");
  const clock = (ms) => `${Math.floor(ms / 60000)}:${String(Math.floor(ms / 1000) % 60).padStart(2, "0")}`;
  const clip = (text, runes) => ([...text].length > runes ? `${[...text].slice(0, runes - 1).join("")}…` : text);
  const isReply = (entry) => entry.dir === "out" && entry.op === "message" && Boolean(entry.part);
  const isTouch = () => matchMedia("(pointer: coarse)").matches;
  const hasUndurableVoice = () => [...uploads.values()].some((voice) => (voice.status === "not_sent" || voice.status === "sending") && voice.blob?.size > 0 && !voice.durable);
  const hasBigUnderWay = () => [...bigFiles.values()].some((big) => big.source && big.state !== "failed" && !big.messageID);
  const hasWaiting = () => [...drafts.values()].some((text) => text.trim() !== "") || trays.size > 0 || hasUndurableVoice() || hasBigUnderWay();
  const signedOutLine = () => (hasWaiting() ? `Signed out. What you typed or attached waits only in this tab: ${keepInTab("it")}` : REFUSALS[401]);
  const isPartEmpty = (part) => !(chat?.part === part ? controls.chatText.value : drafts.get(part) ?? "").trim() && !trays.has(part);

  /** Target part for a kept voice note: its original part while still on the board (even settled, or a script-rendered
   *  part never declared in static HTML), falling back to general only when a previously present static page part left. */
  function effectiveVoicePart(voice) {
    if (!voice?.part || voice.part === GENERAL || voice.part === PAGE || !voice.wasPagePart || pageText === null || pageParts.has(voice.part)) return voice?.part || GENERAL;
    return GENERAL;
  }

  /** Whether part currently has a recording in progress, stopping, uploading, or waiting unsent. */
  function hasVoiceWorkOn(part) {
    if (!part) return false;
    if (recording?.part === part || (stoppingVoiceParts.get(part) ?? 0) > 0) return true;
    for (const voice of uploads.values()) {
      if ((voice.status === "sending" || voice.status === "not_sent") && (voice.part === part || effectiveVoicePart(voice) === part)) return true;
    }
    return false;
  }

  function voiceReasonText(voice) {
    const baseReason = VOICE_REASONS[voice?.error]
      ?? (voice?.httpStatus ? `server returned HTTP ${voice.httpStatus}` : "upload failed");
    const showStatus = voice?.httpStatus
      && (voice.error === "unavailable" || voice.error === "invalid" || voice.error === "forbidden" || voice.error === "conflict");
    return showStatus ? `${baseReason} (HTTP ${voice.httpStatus})` : baseReason;
  }

  function voiceNextStep(voice) {
    if (voice?.error === "closed") return "Tap Download to keep the audio.";
    if (voice?.error === "unauthorized") return "Sign in again, then tap Resend or Download.";
    if (voice?.error === "too_big" || voice?.error === "unreadable") return "Tap Download to keep the audio, or Resend to try again.";
    return "Tap Resend to try again, or Download to keep the audio.";
  }

  function voiceMimeType(raw, fallback = "audio/webm") {
    const clean = typeof raw === "string" ? raw.trim() : "";
    if (/^audio\//i.test(clean)) return clean;
    return /^audio\//i.test(fallback) ? fallback : "audio/webm";
  }

  function voiceExtension(mime) {
    const clean = (mime || "").split(";")[0].trim().toLowerCase();
    if (clean === "audio/mp4" || clean === "audio/m4a" || clean === "audio/x-m4a" || clean === "audio/aac") return "m4a";
    if (clean === "audio/ogg") return "ogg";
    if (clean === "audio/wav" || clean === "audio/wave" || clean === "audio/x-wav") return "wav";
    if (clean === "audio/mpeg" || clean === "audio/mp3") return "mp3";
    return "webm";
  }

  function voiceFilename(voice) {
    const safeBoard = (name || "board").replace(/[^A-Za-z0-9._-]/g, "_") || "board";
    const stamp = (voice?.at || new Date().toISOString()).replace(/[^0-9]/g, "").slice(0, 14) || "recording";
    const suffix = voice?.segment ? `-part${voice.segment}` : "";
    return `voice-${safeBoard}-${stamp}${suffix}.${voiceExtension(voice?.mimeType || voice?.blob?.type)}`;
  }

  /** Downloads a shell-owned Blob using a local blob: URL only; never accepts a URL string. */
  function downloadBlob(blob, filename) {
    if (!(blob instanceof Blob)) return;
    const url = URL.createObjectURL(blob);
    const link = document.createElement("a");
    link.href = url;
    link.download = filename;
    document.body.append(link);
    link.click();
    link.remove();
    setTimeout(() => URL.revokeObjectURL(url), 60000);
  }

  function openVoiceDB() {
    return new Promise((resolve, reject) => {
      if (!window.indexedDB) {
        reject(new Error("indexedDB unavailable"));
        return;
      }
      const request = window.indexedDB.open(VOICE_DB.name, VOICE_DB.version);
      request.addEventListener("upgradeneeded", () => {
        const db = request.result;
        if (!db.objectStoreNames.contains(VOICE_DB.store)) db.createObjectStore(VOICE_DB.store, { keyPath: "key" });
      });
      request.addEventListener("success", () => {
        const db = request.result;
        db.addEventListener("versionchange", () => db.close());
        resolve(db);
      });
      request.addEventListener("error", () => reject(request.error || new Error("voice storage failed")));
      request.addEventListener("blocked", () => reject(new Error("voice storage blocked")));
    });
  }

  function enqueueVoiceDB(op) {
    const next = voiceDBQueue.then(op, op);
    voiceDBQueue = next.then(() => {}, () => {});
    return next;
  }

  function writeStoredVoice(voice) {
    if (!(voice?.blob instanceof Blob) || !voice.blob.size) return Promise.resolve(false);
    return enqueueVoiceDB(async () => {
      durableVoiceWrites += 1;
      let db = null;
      try {
        db = await openVoiceDB();
        await new Promise((resolve, reject) => {
          const tx = db.transaction(VOICE_DB.store, "readwrite");
          tx.objectStore(VOICE_DB.store).put({
            key: voice.key,
            board: name,
            part: voice.part,
            lastSentPart: voice.lastSentPart || "",
            wasPagePart: Boolean(voice.wasPagePart),
            segment: voice.segment || 0,
            hasMore: Boolean(voice.has_more),
            recordingId: voice.recordingId || "",
            ref: voice.ref || 0,
            isSelection: Boolean(voice.isSelection),
            isCommand: Boolean(voice.isCommand),
            clientId: voice.clientId,
            blob: voice.blob,
            mimeType: voiceMimeType(voice.mimeType || voice.blob.type),
            status: voice.status === "not_sent" ? "not_sent" : "sending",
            error: voice.error || "",
            httpStatus: voice.httpStatus || 0,
            at: voice.at,
          });
          tx.addEventListener("complete", resolve);
          tx.addEventListener("abort", () => reject(tx.error || new Error("voice write aborted")));
          tx.addEventListener("error", () => reject(tx.error || new Error("voice write failed")));
        });
        const current = uploads.get(voice.key);
        if (current && current.blob === voice.blob && !current.durable) uploads.set(voice.key, { ...current, durable: true });
        return true;
      } catch {
        return false;
      } finally {
        db?.close();
        durableVoiceWrites = Math.max(0, durableVoiceWrites - 1);
      }
    });
  }

  function deleteStoredVoice(key) {
    if (!key) return Promise.resolve();
    return enqueueVoiceDB(async () => {
      durableVoiceWrites += 1;
      let db = null;
      try {
        db = await openVoiceDB();
        await new Promise((resolve, reject) => {
          const tx = db.transaction(VOICE_DB.store, "readwrite");
          tx.objectStore(VOICE_DB.store).delete(key);
          tx.addEventListener("complete", resolve);
          tx.addEventListener("abort", () => reject(tx.error || new Error("voice delete aborted")));
          tx.addEventListener("error", () => reject(tx.error || new Error("voice delete failed")));
        });
      } catch { /* best effort */ } finally {
        db?.close();
        durableVoiceWrites = Math.max(0, durableVoiceWrites - 1);
      }
    });
  }

  const voiceLockName = (key) => `c3-board-voice:${name}:${key}`;

  /** Runs work(hasLock) under a note's lock. A browser can have locks and still refuse the request: the note must go out
   *  all the same, so work then runs as in a browser without them. */
  async function requestVoiceLock(key, options, work) {
    let hasBegun = false;
    try {
      return await navigator.locks.request(voiceLockName(key), options, (lock) => {
        hasBegun = true;
        return work(Boolean(lock));
      });
    } catch (error) {
      if (hasBegun) throw error;
      return work(true);
    }
  }

  function withVoiceLock(key, work) {
    return navigator.locks ? requestVoiceLock(key, {}, work) : work(true);
  }

  function tryVoiceLock(key, work) {
    return navigator.locks ? requestVoiceLock(key, { ifAvailable: true }, work) : work(true);
  }

  /** A note's stored copy: record is null when it can't be used, isGone says there is none at all. */
  function readStoredVoice(key) {
    return enqueueVoiceDB(async () => {
      let db = null;
      try {
        db = await openVoiceDB();
        const record = await new Promise((resolve, reject) => {
          const tx = db.transaction(VOICE_DB.store, "readonly");
          const request = tx.objectStore(VOICE_DB.store).get(key);
          request.addEventListener("success", () => resolve(request.result || null));
          request.addEventListener("error", () => reject(request.error || new Error("voice read failed")));
        });
        return { ok: true, isGone: !record, record: record?.board === name && record.blob instanceof Blob && record.blob.size > 0 ? record : null };
      } catch {
        return { ok: false, isGone: false, record: null };
      } finally {
        db?.close();
      }
    });
  }

  async function readStoredVoices() {
    return enqueueVoiceDB(async () => {
      let db = null;
      try {
        db = await openVoiceDB();
        return await new Promise((resolve, reject) => {
          const tx = db.transaction(VOICE_DB.store, "readonly");
          const request = tx.objectStore(VOICE_DB.store).getAll();
          request.addEventListener("success", () => resolve((request.result || []).filter((item) => item?.board === name && item.blob instanceof Blob && item.blob.size > 0)));
          request.addEventListener("error", () => reject(request.error || new Error("voice read failed")));
        });
      } catch {
        return [];
      } finally {
        db?.close();
      }
    });
  }

  async function restoreStoredVoices() {
    if (voicesRestored) return;
    voicesRestored = true;
    const records = await readStoredVoices();
    if (!records.length) return;
    let restoredCount = 0;
    for (const rec of records.sort((a, b) => String(a.at || "").localeCompare(String(b.at || "")))) {
      if (uploads.has(rec.key)) continue;
      await tryVoiceLock(rec.key, async (hasLock) => {
        if (hasLock) {
          restoredCount += await restoreVoice(rec);
          return;
        }
        restoreLater(rec);
      });
    }
    showRestored(restoredCount);
  }

  /** Another tab is sending the note: once that tab is done or closed, shows it here if it is still unsent. It looks
   *  again instead of queueing for the lock, which a tab that the phone put to sleep would then keep. */
  async function restoreLater(rec) {
    for (let isOver = false; !isOver;) {
      await sleep(2000);
      await tryVoiceLock(rec.key, async (hasLock) => {
        if (!hasLock) return;
        isOver = true;
        showRestored(await restoreVoice(rec));
      });
    }
  }

  /** Puts a stored note back in this tab as not sent, under its lock; how many that was (0 when it has gone out since). */
  async function restoreVoice(rec) {
    if (uploads.has(rec.key)) return 0;
    const live = await readStoredVoice(rec.key);
    if (live.ok && !live.record) return 0;
    const current = live.record || rec;
    const wasSending = current.status !== "not_sent";
    const restored = {
      key: current.key,
      part: current.part || GENERAL,
      lastSentPart: current.lastSentPart || "",
      wasPagePart: Boolean(current.wasPagePart),
      segment: current.segment || 0,
      has_more: Boolean(current.hasMore),
      recordingId: current.recordingId || "",
      ref: current.ref || 0,
      isSelection: Boolean(current.isSelection),
      isCommand: Boolean(current.isCommand),
      clientId: current.clientId || randomID(),
      blob: current.blob,
      mimeType: voiceMimeType(current.mimeType || current.blob.type),
      status: "not_sent",
      error: wasSending ? "interrupted" : (current.error || "unavailable"),
      httpStatus: wasSending ? 0 : (current.httpStatus || 0),
      at: current.at || new Date().toISOString(),
      durable: true,
    };
    uploads.set(restored.key, restored);
    if (wasSending) await writeStoredVoice(restored);
    return 1;
  }

  function showRestored(count) {
    if (!count) return;
    drawUnsent();
    drawChat();
    notify(`${count === 1 ? "1 unsent voice note" : `${count} unsent voice notes`} kept — open its chat to Resend or Download.`);
  }

  /** A new element with its classes, holding text (as text nodes) and elements; empty ones are left out. */
  function element(tag, className, ...children) {
    const node = document.createElement(tag);
    if (className) node.classList.add(...className.split(" "));
    node.append(...children.filter(Boolean));
    return node;
  }

  function refreshThemeCache() {
    inkColor = getComputedStyle(controls.pencilInk).color || "#0969da";
    waveColor = getComputedStyle(controls.chatWave).color || inkColor;
  }
  refreshThemeCache();
  matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => { refreshThemeCache(); if (drawing) drawInk(); });
  matchMedia("(prefers-reduced-motion: reduce)").addEventListener("change", (event) => { isReducedMotion = event.matches; });

  function indexEntry(entry) {
    if (!entry) return;
    if (entry.op === "edit" && entry.dir === "out") outEditsById.set(entry.id, entry.text);
    else if (entry.op === "edit" && entry.dir === "in" && entry.status) inStatusById.set(entry.id, entry);
    else if (entry.id != null) logById.set(entry.id, entry);
    if (entry.op === "reaction" || entry.op === "react") reactionsByRef.set(entry.ref, `${reactionsByRef.get(entry.ref) ?? ""}${entry.text}`);
    if (entry.op === "approve") {
      if (!entry.from_page) approvedRefs.add(entry.ref); // the page's approve leaves C3's button
      if (entry.dir === "in") approvesById.set(entry.id, entry.part);
    }
  }

  function rebuildLogIndex() {
    logById.clear();
    outEditsById.clear();
    inStatusById.clear();
    reactionsByRef.clear();
    approvedRefs.clear();
    approvesById.clear();
    for (const entry of state?.log ?? []) indexEntry(entry);
  }

  function drawTypingIndicator() {
    const { live, closed, typing } = state;
    document.body.dataset.mode = isOffline ? "offline" : closed ? "closed" : !live ? "ended" : typing ? "typing" : "live";
    controls.typing.hidden = !(live && typing);
    if (chat) {
      const { part } = chat;
      const pending = pendingActs.get(part);
      const lastLine = state.log.findLast((entry) => entry.part === part && THREAD_OPS.has(entry.op));
      controls.chatTyping.hidden = !(typing && (pending || lastLine?.dir === "in"));
    }
  }

  function drawStatus() {
    const { live, waiting, closed, holder } = state;
    const title = state.title || name;
    controls.title.textContent = title;
    document.title = `${title} · board`;
    drawTypingIndicator();
    const folder = holder?.cwd?.split(/[\\/]/).filter(Boolean).pop() ?? holder?.cwd;
    // While the stream is down or C3 refuses the tab, the line says so (showOffline) until /state is read again.
    if (!isOffline) controls.session.textContent = closed ? "Read-only." : !live ? `Session ended.${waiting ? ` ${messages(waiting)} ${waiting === 1 ? "waits" : "wait"} for it.` : ""}`
      : holder ? `${holder.cli} · ${folder}` : "Live";
    // Waiting is a line at the panel's foot, never a badge: only unread replies ask for the owner's eye.
    controls.waiting.textContent = live && !closed && waiting ? `${messages(waiting)} waiting for the session` : "";
    controls.close.hidden = closed;
    if (closed) stopPencil();
    const closedChanged = closed !== lastClosed;
    lastClosed = closed;
    drawBadge();
    drawVoice();
    if (closedChanged && chat) drawChat();
  }

  /** The circle's badge counts the agent's replies the owner hasn't seen, and the panel lists them; nothing else badges it. */
  function drawBadge() {
    const items = unreadParts();
    const count = items.reduce((sum, item) => sum + item.count, 0);
    controls.badge.hidden = count === 0;
    controls.badge.textContent = count > 9 ? "9+" : String(count);
    controls.unread.hidden = items.length === 0;
    controls.unread.replaceChildren(...items.map(({ part, count: replies, newest }) => {
      const button = element("button", "", element("strong", "", element("span", "", titleOf(part)), replies > 1 && element("span", "", String(replies))),
        element("span", "snippet", snippetOf(newest)));
      button.addEventListener("click", () => openFromPanel(part));
      return element("li", "", button);
    }));
    drawUnsent();
  }

  /** Lists kept unsent voice notes inside the status panel with a direct Download button so audio stays reachable
   *  even after chat close, part settle/removal, tab reload, or /events + /state failure (offline/401/500). */
  function drawUnsent() {
    if (!controls.unsent) return;
    const items = [...uploads.values()].filter((voice) => voice.status === "not_sent" && Boolean(voice.blob));
    controls.unsent.hidden = items.length === 0;
    controls.unsent.replaceChildren(...items.map((voice) => {
      const targetPart = effectiveVoicePart(voice);
      const label = voice.segment ? `🎤 Unsent Part ${voice.segment} · ${titleOf(targetPart)}` : `🎤 Unsent voice · ${titleOf(targetPart)}`;
      const openBtn = element("button", "unsent-open",
        element("strong", "", element("span", "", label)),
        element("span", "snippet", `${voiceReasonText(voice)} — tap to Resend or Download`));
      openBtn.addEventListener("click", () => openFromPanel(targetPart));
      const dlBtn = element("button", "unsent-dl", "Download audio");
      dlBtn.addEventListener("click", () => downloadVoice(voice.key));
      return element("li", "", openBtn, dlBtn);
    }));
  }

  /** The parts holding replies after their read mark, newest first: {part, count, newest}. */
  function unreadParts() {
    const byPart = new Map();
    for (const entry of state?.log ?? []) {
      if (!isReply(entry) || entry.id <= Math.max(marks.from, marks.parts.get(entry.part) ?? 0)) continue;
      byPart.set(entry.part, { part: entry.part, count: (byPart.get(entry.part)?.count ?? 0) + 1, newest: entry });
    }
    return [...byPart.values()].sort((a, b) => b.newest.id - a.newest.id);
  }

  /** The id of part's first reply after its read mark, or null when it has none unread. */
  const firstUnread = (part) => state.log.find((entry) => isReply(entry) && entry.part === part
    && entry.id > Math.max(marks.from, marks.parts.get(part) ?? 0))?.id ?? null;

  /** A reply's first line as it now reads (its latest edit, without a proposal's marker line). */
  function snippetOf(reply) {
    const text = outEditsById.get(reply.id) ?? reply.text;
    return (proposalOf(text)?.body ?? text).trim().split("\n")[0];
  }

  /** Starts the clock on the open part: after READ_AFTER_MS on screen in a visible tab its replies count as read. A chat
   *  shut, switched or hidden before then marks nothing, so a page flashing chats open can't clear the badge. */
  function watchReading() {
    clearTimeout(readTimer);
    readingPart = null;
    if (!chat || document.hidden) return;
    const { part } = chat;
    readTimer = setTimeout(() => {
      readingPart = part;
      markRead(part);
    }, READ_AFTER_MS);
  }

  /** The owner's read mark on part moves to its newest reply, once the sheet has shown part long enough (watchReading). */
  function markRead(part) {
    if (document.hidden || !state || part !== readingPart) return;
    const newest = state.log.findLast((entry) => isReply(entry) && entry.part === part)?.id ?? 0;
    if (newest <= (marks.parts.get(part) ?? 0)) return;
    marks.parts.set(part, newest);
    try { localStorage.setItem(READ_KEY, JSON.stringify({ from: marks.from, parts: Object.fromEntries(marks.parts) })); } catch { /* this tab keeps them */ }
    drawBadge();
  }

  /** The read marks this browser keeps for the board. On a first visit what is on the board already counts as read. */
  function loadMarks(log) {
    try {
      const stored = JSON.parse(localStorage.getItem(READ_KEY));
      if (Number.isSafeInteger(stored?.from) && stored.parts && typeof stored.parts === "object") {
        return { from: stored.from, parts: new Map(Object.entries(stored.parts).filter(([, id]) => Number.isSafeInteger(id))) };
      }
    } catch { /* unreadable: start over */ }
    const fresh = { from: log.findLast(isReply)?.id ?? 0, parts: new Map() };
    try { localStorage.setItem(READ_KEY, JSON.stringify({ from: fresh.from, parts: {} })); } catch { /* this tab keeps them */ }
    return fresh;
  }

  /** A part's name for the sheet and the panel: the title the page opened its chat with, else its markup's, else its address. */
  const titleOf = (part) => (part === GENERAL ? GENERAL_TITLE : chatTitles.get(part) || pageTitles.get(part) || (part === PAGE ? "The page" : part));

  /** Each part's title from the stored page: a JSON part's "title", else the part's first heading. Returns the parsed page. */
  function readTitles(text) {
    if (text === null) return null;
    pageTitles.clear();
    pageParts.clear();
    const parsed = new DOMParser().parseFromString(text, "text/html");
    for (const part of parsed.querySelectorAll("[data-c3-part]")) {
      const address = part.getAttribute("data-c3-part");
      if (PART.test(address)) pageParts.add(address); // C3 refuses any other: a selection in such a part is the page's
      let title = part.querySelector("h1, h2, h3, h4, h5, h6")?.textContent;
      if (part.matches('script[type="application/json"]')) {
        try { title = JSON.parse(part.textContent)?.title; } catch { title = null; }
      }
      if (typeof title === "string" && title.trim()) pageTitles.set(part.getAttribute("data-c3-part"), clip(title.trim(), CHAT.titleRunes));
    }
    return parsed;
  }

  /** A notice under the circle for a few seconds, then it fades. A kept one (the default) stays in the panel;
   *  notify("") clears it. Text only, and never the frame. */
  function notify(text, isKept = true) {
    if (isKept) controls.notice.textContent = text;
    toastFade?.cancel();
    controls.toast.textContent = text;
    controls.toast.hidden = !text;
    if (!text) return;
    toastFade = controls.toast.animate([{ opacity: 1, offset: 0.85 }, { opacity: 0 }], NOTICE_MS);
    toastFade.finished.then(() => { controls.toast.hidden = true; }, () => {});
  }

  // The settle time runs from the second animation frame after a change, once a frame showing it has been handed over:
  // a page that shares the shell's thread (phones keep the frame in process) can't use the time up by holding the
  // thread busy before the change is even drawn. Until then the wait has no end.
  let sheetMark = 0, isChangePending = false;
  const afterPaint = (run) => requestAnimationFrame(() => requestAnimationFrame(run));
  /** Each of mics just appeared or moved: it waits MIC_SETTLE_MS before it takes a tap. Each mic has its own wait, so
   *  the page moving its docked mic never holds the toolbar's or the sheet's. */
  function settleMic(...mics) {
    for (const mic of mics) {
      const wait = { at: Infinity };
      micSettles.set(mic, wait);
      afterPaint(() => { if (micSettles.get(mic) === wait) micSettles.set(mic, { at: performance.now() + MIC_SETTLE_MS }); });
    }
  }
  const micSettlesAt = (mic) => micSettles.get(mic)?.at ?? 0;

  /** When a press really began: the input's own time, not when a busy thread got round to it. */
  const pressTime = (event) => Math.min(performance.now(), event.timeStamp);

  /** The sheet just opened or the page reshaped it: none of its buttons (its mic included) takes a tap for MIC_SETTLE_MS. */
  function settleSheet(isOpening = false) {
    const mark = ++sheetMark;
    sheetSettlesAt = Infinity;
    if (!isOpening) { sheetChangesSettleAt = Infinity; isChangePending = true; }
    afterPaint(() => {
      if (mark !== sheetMark) return;
      sheetSettlesAt = performance.now() + MIC_SETTLE_MS;
      if (isChangePending) sheetChangesSettleAt = sheetSettlesAt;
      isChangePending = false;
    });
    settleMic(controls.chatMic);
  }

  function drawClock() {
    controls.clock.textContent = controls.chatClock.textContent = recording && !recording.isOpening ? clock(performance.now() - recording.started) : "";
  }

  /** The docked mic shows where the page's Send sits while its composer is empty (not while that spot has no size: the
   *  page hides it), and through a whole recording; never while C3's own chat sheet is open, which has its mic. */
  function drawVoice() {
    drawMagic();
    if (chat) drawComposer();
    const hasSpot = composer.dock === null || composer.dock.width > 0 && composer.dock.height > 0;
    const isShown = !chat && (Boolean(recording) || composer.part !== null && !composer.hasText && hasSpot && Boolean(state) && !state.closed);
    controls.mic.hidden = !isShown;
    controls.recorder.hidden = !(isShown && recording);
    drawClock();
    if (!isShown) {
      placedMic = "";
      return;
    }
    const frameBox = frame.getBoundingClientRect();
    const mic = micBox(frameBox);
    place(controls.mic, mic);
    const spot = [mic.left, mic.top, mic.width].map(Math.round).join();
    if (spot !== placedMic) settleMic(controls.mic); // it appeared or the page moved it
    placedMic = spot;
    controls.mic.disabled = recording ? recording.isOpening : isClosing;
    controls.mic.ariaPressed = String(Boolean(recording));
    if (recording) place(controls.recorder, recorderBox(frameBox, mic));
  }

  const clamp = (value, low, high) => Math.min(Math.max(value, low), high);
  /** The part of the frame's box the window shows, MIC.marginPx in from each side. */
  const visibleBox = (frameBox) => ({ left: Math.max(frameBox.left, 0) + MIC.marginPx, top: Math.max(frameBox.top, 0) + MIC.marginPx,
    right: Math.min(frameBox.right, innerWidth) - MIC.marginPx, bottom: Math.min(frameBox.bottom, innerHeight) - MIC.marginPx });

  /** Where the docked mic goes: centred on the page's Send spot, mapped through the frame's box, as a circle MIC.minPx to
   *  MIC.maxPx wide, inside the frame's visible box, its row below the status circle. So no page can put it out of
   *  sight, cover the circle with it or with the recording bar beside it, or shrink or blow up the shell's control.
   *  While it records it stays at the spot the recording began with: the page can't move it or its Cancel under a
   *  finger, nor keep its send waiting; the page's later spot applies when the recording ends. */
  function micBox(frameBox) {
    const corner = { x: frameBox.width - MIC.cornerPx - MIC.defaultPx, y: frameBox.height - MIC.cornerPx - MIC.defaultPx, width: MIC.defaultPx, height: MIC.defaultPx };
    const dock = (recording ? recording.dock : composer.dock) ?? corner; // a recording's mic and Cancel stay where it began
    const size = clamp(Math.min(dock.width, dock.height), MIC.minPx, MIC.maxPx);
    const view = visibleBox(frameBox);
    const left = clamp(frameBox.left + dock.x + (dock.width - size) / 2, view.left, view.right - size);
    let top = clamp(frameBox.top + dock.y + (dock.height - size) / 2, view.top, view.bottom - size);
    const circleBottom = controls.status.getBoundingClientRect().bottom + MIC.marginPx;
    if (top < circleBottom) top = circleBottom;
    return { left, top, width: size, height: size };
  }

  /** The recording bar: the mic's row, on whichever side of it has more room inside the frame. */
  function recorderBox(frameBox, mic) {
    const view = visibleBox(frameBox);
    const isLeft = mic.left - view.left >= view.right - (mic.left + mic.width);
    const left = isLeft ? view.left : mic.left + mic.width + MIC.gapPx;
    const right = isLeft ? mic.left - MIC.gapPx : view.right;
    return { left, top: mic.top, width: right - left, height: mic.height };
  }

  /** Puts a shell control at box: numbers from micBox or recorderBox, never a page string. */
  function place(element, box) {
    for (const side of ["left", "top", "width", "height"]) element.style.setProperty(side, `${Math.round(box[side])}px`);
  }

  async function startRecording() {
    const part = chat?.part ?? composer.part;
    if (recording || !part || state.closed || isClosing) return;
    if (drawing && !drawing.isDrawn) stopPencil(); // a tool's layer would lie over the recorder and its Cancel
    stopSpeech(); // recording and speaking never overlap
    if (!canReadTrack && !audioContext && window.AudioContext) audioContext = new AudioContext(); // in the tap, so a phone lets it run
    audioContext?.resume().catch(() => {});
    let isCancelled = false;
    // A docked recording keeps the dock it began with (micBox): the page's later docks apply when it ends.
    const opening = { part, started: performance.now(), isOpening: true, dock: composer.dock, stop: () => {
      isCancelled = true;
      recording = null; // Cancel frees the shell at once, not when the browser opens the mic
      drawVoice();
      playNext();
    } };
    recording = opening;
    drawVoice();
    const stream = await navigator.mediaDevices.getUserMedia({ audio: { echoCancellation: true, noiseSuppression: true, autoGainControl: true } })
      .catch(() => null);
    if (!stream || isCancelled) {
      stream?.getTracks().forEach((track) => track.stop());
      if (recording !== opening) return; // cancelled: a later recording may hold the mic now
      recording = null;
      if (!stream) notify("Microphone unavailable: check the browser's permission.");
      playNext();
      return drawVoice();
    }
    try {
      recording = record(part, stream, opening.dock);
    } catch { // the browser can't record it: the mic goes off again
      stream.getTracks().forEach((track) => track.stop());
      recording = null;
      notify("Recording didn't start in this browser. Try again.");
      playNext();
    }
    drawVoice();
  }

  /** The mic on for part: every VOICE.segmentMs the recording so far goes out as a numbered part, and recording goes on.
   *  Once a part has gone out, the recording always ends with a last part the session sees: its audio, or a line that
   *  it was not sent. */
  function record(part, stream, dock) {
    const started = performance.now();
    const type = VOICE_TYPES.find((candidate) => MediaRecorder.isTypeSupported?.(candidate)) ?? "";
    let segment = 1;
    let finished = null; // finish()'s promise: settled once C3 has answered the recording's last act
    let current = startSegment(); // first: a recorder that throws leaves only the stream to stop
    // Chromium ends the track and not the recorder when the permission is withdrawn. A track's own stop() fires no "ended".
    stream.getAudioTracks()[0].addEventListener("ended", () => finish(false), { once: true });
    let stopListening = () => {};
    try { stopListening = listen(stream); } catch { meterLine = "meter=failed"; } // the wave never costs the recording
    const ref = answering(part); // every part answers the message picked when it started
    const sel = holdSelection(part); // let go once the last part is through
    const isCommand = Boolean(chat?.isCommand && chat.part === part); // a command: its answer is narrated
    const wasPagePart = pageText !== null && pageParts.has(part); // only fall back to general if a static page part later leaves
    const recordingId = randomID();
    const sentParts = []; // each part's upload so far: true once it reached the session
    const ticker = setInterval(drawClock, 250);
    const rotation = setInterval(() => {
      const ended = current;
      current = startSegment(); // the next part starts before this one stops, so no word falls between them
      sentParts.push(beforeClosing(ended.end({ segment, hasMore: true })));
      segment += 1;
    }, VOICE.segmentMs);

    /** A recorder for the next part; end(fields) stops it and returns its upload, settled once C3 answers it. */
    function startSegment() {
      const recorder = type ? new MediaRecorder(stream, { mimeType: type }) : new MediaRecorder(stream);
      const chunks = [];
      let ending = null; // end()'s fields for the upload, or false to drop it
      const uploaded = new Promise((resolve) => {
        recorder.addEventListener("stop", () => {
          if (ending === null) finish(false); // the microphone went away: what it heard goes out as the last part
          const releaseStop = ending?.releaseStop;
          if (!ending) {
            releaseStop?.();
            resolve(false);
            return;
          }
          const mimeType = voiceMimeType(recorder.mimeType || type);
          const blob = new Blob(chunks, { type: mimeType });
          resolve(upload({ part, wasPagePart, ref, sel, isCommand, recordingId, mimeType, blob, ...ending }));
        }, { once: true });
      });
      recorder.addEventListener("dataavailable", (event) => { if (event.data.size) chunks.push(event.data); });
      recorder.addEventListener("error", () => finish(false), { once: true });
      recorder.start(VOICE.timesliceMs);
      return { end: (fields) => { ending = fields; if (recorder.state !== "inactive") recorder.stop(); return uploaded; } };
    }

    function finish(isCancelled) {
      if (finished) return finished;
      clearInterval(ticker);
      clearInterval(rotation);
      stopListening();
      const isTooShort = segment === 1 && performance.now() - started < VOICE.minMs;
      const isDropped = isCancelled || isTooShort;
      const last = { part, ref, ...(segment > 1 && { segment, recordingId }) };
      const ends = !isDropped && !last.segment && isPartEmpty(part) ? { card: notSentCard(part), record: failures.get(part) ?? null } : null;
      if (!isDropped && replies.get(part) === ref) replies.delete(part); // sent as that reply
      let stopHeld = false;
      const releaseStop = () => {
        if (!stopHeld) return;
        stopHeld = false;
        const left = (stoppingVoiceParts.get(part) ?? 1) - 1;
        if (left > 0) stoppingVoiceParts.set(part, left);
        else stoppingVoiceParts.delete(part);
      };
      if (!isDropped) {
        stopHeld = true;
        stoppingVoiceParts.set(part, (stoppingVoiceParts.get(part) ?? 0) + 1);
      }
      // A cancel ends with a line only for a recording the session has seen a part of (a part held back for a selection
      // C3 refused never went out).
      finished = beforeClosing(current.end(isDropped ? false : { segment: last.segment, ends, releaseStop })
        .then(async () => isDropped && last.segment && (await Promise.all(sentParts)).some(Boolean)
          && sendUnsent({ ...last, ref: liveReplyRef(sel, ref) }, "cancelled", Boolean(sel)))
        .finally(releaseStop));
      finished.then(() => letGoSelection(sel), () => letGoSelection(sel));
      stream.getTracks().forEach((track) => track.stop());
      recording = null;
      if (isCommand && !isDropped) sentCommand(part);
      else if (sel && !isDropped && selected?.key === sel.key) spendSelection(part);
      const parked = parkedReplies.get(handle);
      if (parked && !replies.has(part) && logById.has(parked)) replies.set(part, parked);
      const outcome = isTooShort && !isCancelled ? "Too short: nothing sent." : isCancelled && last.segment ? `Recording cancelled after part ${segment - 1}.` : "";
      if (outcome) notify(outcome, false);
      drawVoice();
      playNext(); // replies that came while the mic was on
      return finished;
    }
    const handle = { part, started, isOpening: false, sel, dock, stop: finish };
    return handle;
  }

  /** The wave and the ring: the mic's loudness, as a bar every WAVE.stepMs moving left and as a ring around the mic
   *  that swells with the voice, so the owner sees at a glance that the mic hears them. Returns what stops it. */
  function listen(stream) {
    meterLine = "";
    const meter = canReadTrack ? trackMeter(stream) : audioContext ? contextMeter(stream) : null;
    if (!meter) return () => {};
    const samples = new Float32Array(WAVE.samples);
    const levels = [];
    let floorDb = WAVE.floorStartDb, loudestDb = -Infinity, ring = 0, barStarted = performance.now();
    let frames = 0, zeroFrames = 0, peakDb = -Infinity, litBars = 0; // what the meter saw, for C3's log
    let request = requestAnimationFrame(function step(now) {
      request = requestAnimationFrame(step);
      meter.read(samples);
      const decibels = decibelsOf(samples);
      frames++;
      if (decibels < -100) zeroFrames++;
      peakDb = Math.max(peakDb, decibels);
      loudestDb = Math.max(loudestDb, decibels);
      ring += (levelAt(decibels, floorDb) - ring) * WAVE.ringEase; // smoothed over a few frames
      ringTo(ring);
      if (now - barStarted < WAVE.stepMs) return;
      barStarted = now;
      levels.push(levelAt(loudestDb, floorDb));
      if (levels.at(-1) > 0.05) litBars++;
      meterLine = `${meter.state()};frames=${frames};zero=${zeroFrames};` +
        `peak=${Math.round(peakDb)};floor=${Math.round(floorDb)};lit=${litBars}`;
      levels.splice(0, levels.length - WAVE.levels);
      if (samples[0] !== 0) floorDb = clamp(floorDb + (loudestDb - floorDb) * (loudestDb < floorDb ? 1 : WAVE.floorRise), WAVE.floorMinDb, WAVE.floorMaxDb);
      loudestDb = -Infinity;
      drawWave(levels);
    });
    return () => {
      cancelAnimationFrame(request);
      meter.stop();
      ringTo(0);
    };
  }

  /** The mic's newest samples straight from its track, the way MediaRecorder gets them: no AudioContext, so no speaker
   *  stream that can fail. Android Chrome's can as the mic opens, and the context then stays suspended for good. */
  function trackMeter(stream) {
    const reader = new MediaStreamTrackProcessor({ track: stream.getAudioTracks()[0] }).readable.getReader();
    const latest = new Float32Array(WAVE.samples);
    let block = new Float32Array(0), blocks = 0, rate = 0, state = "live";
    (async () => {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        try {
          if (block.length !== value.numberOfFrames) block = new Float32Array(value.numberOfFrames);
          value.copyTo(block, { planeIndex: 0, format: "f32-planar" });
          rate = value.sampleRate;
        } finally {
          value.close();
        }
        const newest = block.subarray(-latest.length);
        latest.copyWithin(0, newest.length);
        latest.set(newest, latest.length - newest.length);
        blocks++;
      }
      state = "ended";
    })().catch(() => { state = "failed"; }).then(() => latest.fill(0)); // the last sound mustn't stay drawn
    return { read: (samples) => samples.set(latest), state: () => `meter=track;state=${state};rate=${rate};blocks=${blocks}`,
      stop: () => reader.cancel().catch(() => {}) };
  }

  /** The same through Web Audio, where a page can't read the track (Safari, Firefox). */
  function contextMeter(stream) {
    // A phone can suspend the context once the mic opens, so it is resumed whenever it isn't running.
    const keepRunning = () => { if (audioContext.state !== "running") audioContext.resume().catch(() => {}); };
    keepRunning();
    audioContext.addEventListener("statechange", keepRunning);
    const analyser = audioContext.createAnalyser(); // its default window is WAVE.samples
    const source = audioContext.createMediaStreamSource(stream);
    source.connect(analyser);
    const timer = setInterval(keepRunning, WAVE.stepMs);
    return { read: (samples) => analyser.getFloatTimeDomainData(samples),
      state: () => `meter=context;state=${audioContext.state};rate=${audioContext.sampleRate}`,
      stop: () => {
        clearInterval(timer);
        audioContext.removeEventListener("statechange", keepRunning);
        source.disconnect();
      } };
  }

  /** The RMS loudness of samples in dB below full scale. */
  function decibelsOf(samples) {
    const meanSquare = samples.reduce((sum, sample) => sum + sample * sample, 0) / samples.length;
    return 10 * Math.log10(Math.max(meanSquare, 1e-12));
  }

  /** decibels as a level: 0 up to gateDb above the noise floor (silence), 1 at ceilingDb and above. */
  const levelAt = (decibels, floorDb) => clamp((decibels - floorDb - WAVE.gateDb) / (WAVE.ceilingDb - floorDb - WAVE.gateDb), 0, 1);

  /** The ring behind both mics: a number from 0 (at the button's edge) to 1, never a page value. It doesn't move the
   *  button or widen what it takes taps on (the ring takes none). */
  function ringTo(level) {
    for (const mic of [controls.mic, controls.chatMic]) mic.style.setProperty("--level", level.toFixed(2));
  }

  /** Draws levels (0 to 1) as round centred bars, the newest at the right, on whichever wave canvas shows: silence is a
   *  dot as tall as it is wide. */
  function drawWave(levels) {
    const scale = devicePixelRatio || 1;
    for (const canvas of [controls.chatWave, controls.dockWave]) {
      if (!canvas.clientWidth) continue;
      const targetW = Math.round(canvas.clientWidth * scale);
      const targetH = Math.round(canvas.clientHeight * scale);
      const cached = waveDims.get(canvas);
      const context = canvas.getContext("2d");
      if (!cached || cached.width !== targetW || cached.height !== targetH) {
        canvas.width = targetW;
        canvas.height = targetH;
        waveDims.set(canvas, { width: targetW, height: targetH });
      } else {
        context.clearRect(0, 0, targetW, targetH);
      }
      context.fillStyle = waveColor;
      const [width, step] = [WAVE.barPx * scale, (WAVE.barPx + WAVE.gapPx) * scale];
      const shown = levels.slice(-Math.floor(targetW / step));
      context.beginPath();
      shown.forEach((level, index) => {
        const height = width + level * (targetH - width);
        (context.roundRect ?? context.rect).call(context, targetW - (shown.length - index) * step, (targetH - height) / 2, width, height, width / 2);
      });
      context.fill();
    }
  }

  /** Make read-only waits for promise: a voice act on its way to C3. */
  function beforeClosing(promise) {
    const done = () => sending.delete(promise);
    sending.add(promise);
    promise.then(done, done);
    return promise;
  }

  const voiceHeaders = ({ part, segment, hasMore, recordingId, ref }) => ({ "X-Board-Part": part, ...(segment && { "X-Voice-Segment": String(segment) }),
    ...(hasMore && { "X-Voice-More": "1" }), ...(segment && recordingId && { "X-Voice-Recording": recordingId }),
    ...(ref && { "X-Reply-To": String(ref) }), ...(meterLine && { "X-Voice-Meter": meterLine }) });

  /** Public view of a voice upload handed to the sandboxed frame: never leaks the Blob or X-Client-Id. */
  const frameVoice = (voice) => ({ key: voice.key, part: voice.part, ...(voice.segment ? { segment: voice.segment } : {}),
    has_more: Boolean(voice.has_more), status: voice.status, ...(voice.error ? { error: voice.error } : {}),
    ...(voice.id ? { id: voice.id } : {}), ...(voice.attempt ? { attempt: voice.attempt } : {}), at: voice.at });

  /** Posts one voice act with a caller-owned client_id; transient network/503 errors retry briefly with the same
   *  client_id so C3 takes it once, then return a concrete error so the row offers Resend and Download. */
  async function postVoice(headers, body, onAttempt = () => {}, clientId = randomID()) {
    const request = { method: "POST", headers: { ...headers, "X-Client-Id": clientId }, body };
    for (let attempt = 0; ; attempt++) {
      onAttempt(attempt);
      const response = await fetch(`${base}/act`, request).catch(() => null);
      if (response?.ok) {
        const parsed = await response.json().catch(() => null);
        if (Number.isSafeInteger(parsed?.id) && parsed.id > 0) {
          comeBack();
          return { id: parsed.id, status: response.status };
        }
        // A proxy/SSO 302->200 HTML page is never C3 confirmation: keep the audio instead of deleting it.
        return { error: response.redirected ? "unauthorized" : "unavailable", status: response.status };
      }
      if (!response) {
        if (navigator.onLine === false || attempt >= VOICE.retries) return { error: "offline", status: 0 };
        await sleep(Math.min(VOICE.retryMs * 2 ** attempt, RETRY_MAX_MS));
        continue;
      }
      const parsed = await response.json().catch(() => null);
      const rawError = typeof parsed?.error === "string" && Object.hasOwn(VOICE_REASONS, parsed.error) ? parsed.error : "";
      const code = rawError || VOICE_STATUS_ERRORS[response.status] || "unavailable";
      if (response.status === 503 && attempt < VOICE.retries) {
        const retrySec = Number(response.headers.get("Retry-After"));
        await sleep(Math.min((retrySec > 0 ? retrySec * 1000 : VOICE.retryMs * 2 ** attempt), RETRY_MAX_MS));
        continue;
      }
      if (response.status === 429 && attempt < VOICE.retries) {
        const retrySec = Number(response.headers.get("Retry-After"));
        if (retrySec > 0 && retrySec <= 5) {
          await sleep(retrySec * 1000);
          continue;
        }
      }
      return { error: code, status: response.status };
    }
  }

  /** Keeps a voice act's reply ref when it is a selection's or still in the tab's log; drops a plain ref that left it. */
  const liveReplyRef = (sel, ref) => (ref && (sel || logById.has(ref)) ? ref : undefined);

  /** The act for a part whose audio never reached C3 (cancelled or refused), so the session still sees every part. */
  async function sendUnsent(fields, reason, isSelection = false) {
    const post = (replyRef) => postVoice({ "Content-Type": "audio/webm", ...voiceHeaders({ ...fields, ref: replyRef }), "X-Voice-Unsent": reason }, "");
    const sent = await post(fields.ref);
    if (sent.error === "invalid" && !isSelection && fields.ref) return post(undefined);
    return sent;
  }

  /** Sends one recording. Keeps the audio in memory and IndexedDB from the moment recording stops until C3 confirms
   *  delivery or the owner taps Discard, so no failure can lose a recording. True once C3 accepted the audio. */
  async function upload({ part, wasPagePart, blob, mimeType, segment, hasMore, recordingId, ref, sel, isCommand, ends, releaseStop }) {
    const key = `voice-${++voiceKeys}-${randomID().slice(0, 8)}`;
    const initialMime = voiceMimeType(mimeType || blob.type);
    let clientId = randomID();
    const isPagePart = Boolean(wasPagePart);
    let targetPart = effectiveVoicePart({ part, wasPagePart: isPagePart });
    const at = new Date().toISOString();
    const initialVoice = {
      key, part, lastSentPart: targetPart, wasPagePart: isPagePart, segment: segment || 0, has_more: Boolean(hasMore), recordingId: recordingId || "",
      ref: sel ? (sel.id || 0) : (ref || 0), isSelection: Boolean(sel), isCommand: Boolean(isCommand), clientId,
      blob, mimeType: initialMime, status: "sending", error: "", httpStatus: 0, at, durable: false,
    };
    tellVoice(initialVoice, false);
    releaseStop?.(); // registered in uploads: receive("page") now sees it via hasVoiceWorkOn()
    return withVoiceLock(key, async () => {
      await writeStoredVoice(initialVoice);

      const dropReplacedFailure = () => {
        const card = notSentCard(part);
        if (isCommand && card && isPartEmpty(part) && failures.get(part)?.card !== card) {
          failures.delete(part);
          if (chat?.part === part) showChatError(failureOf(part));
        }
      };
      const resolved = await resolveSelectionRef(sel, ref);
      if (resolved.error) { // the command's selection never reached C3: keep the audio so the owner can still Resend or Download it
        if (isCommand) noteCommand(part, { error: resolved.error, isVoice: true });
        dropReplacedFailure();
        // Clear ref so a later Resend never attaches an unrelated pre-selection reply id.
        const voice = { ...(uploads.get(key) ?? initialVoice), ref: 0, isSelection: false, status: "not_sent", error: "selection", httpStatus: 0 };
        await writeStoredVoice(voice);
        tellVoice({ ...voice, status: "not_sent", error: "selection" }, !refusalsTold.has(sel)); // the refusal's notice said it all
        return false;
      }
      let resolvedRef = liveReplyRef(sel, resolved.ref);
      let isReplyDropped = Boolean(resolved.ref && !resolvedRef);
      targetPart = effectiveVoicePart({ part, wasPagePart: isPagePart });
      if (targetPart !== initialVoice.lastSentPart || (resolvedRef || 0) !== initialVoice.ref) {
        const updated = { ...(uploads.get(key) ?? initialVoice), lastSentPart: targetPart, ref: resolvedRef || 0 };
        uploads.set(key, updated);
        await writeStoredVoice(updated);
      }
      let sent = await postVoice({ "Content-Type": initialMime, ...voiceHeaders({ part: targetPart, segment, hasMore, recordingId, ref: resolvedRef }) }, blob,
        (attempt) => tellVoice({ ...(uploads.get(key) ?? initialVoice), lastSentPart: targetPart, ref: resolvedRef || 0, clientId, status: "sending", attempt }, false), clientId);
      if (sent.error === "invalid" && !sel && resolvedRef) {
        resolvedRef = undefined;
        isReplyDropped = true;
        clientId = randomID(); // X-Reply-To changed: fresh client_id avoids 409 conflict
        const updated = { ...(uploads.get(key) ?? initialVoice), lastSentPart: targetPart, ref: 0, clientId };
        uploads.set(key, updated);
        await writeStoredVoice(updated);
        sent = await postVoice({ "Content-Type": initialMime, ...voiceHeaders({ part: targetPart, segment, hasMore, recordingId, ref: undefined }) }, blob,
          (attempt) => tellVoice({ ...(uploads.get(key) ?? initialVoice), lastSentPart: targetPart, ref: 0, clientId, status: "sending", attempt }, false), clientId);
      }
      if (isCommand) noteCommand(part, { ...sent, isVoice: true });
      if (!sent.error) {
        await deleteStoredVoice(key);
        if (ends) endFailure(part, ends);
        if (isReplyDropped) notify("Voice note sent without its reply: that message left the board.", false);
        if (targetPart !== part) notify("Voice note sent to General (its original part left the board).", false);
        tellVoice({ ...(uploads.get(key) ?? initialVoice), part: targetPart, lastSentPart: targetPart, ref: resolvedRef || 0, blob: null, status: "sent", error: "", httpStatus: 0, id: sent.id }, false);
        return true;
      }
      dropReplacedFailure();
      const failed = { ...(uploads.get(key) ?? initialVoice), part, lastSentPart: targetPart, ref: resolvedRef || 0, clientId, status: "not_sent", error: sent.error, httpStatus: sent.status || 0 };
      await writeStoredVoice(failed);
      tellVoice(failed, true);
      return false;
    });
  }

  /** Resends a kept not-sent voice note using the same client_id when unchanged (exact-once), falling back to
   *  general if its original part left the board. */
  function resendVoice(key) {
    const voice = uploads.get(key);
    if (!voice || voice.status === "sending" || !voice.blob || state?.closed) return Promise.resolve(false);
    const origPart = voice.part;
    const prevSentPart = voice.lastSentPart || origPart;
    const targetPart = effectiveVoicePart(voice);
    const nextIsSelection = voice.error === "selection" ? false : Boolean(voice.isSelection);
    let nextRef = voice.error === "selection" ? undefined : (nextIsSelection ? voice.ref : liveReplyRef(false, voice.ref));
    // Rotate client_id when target/ref changed, on 409 conflict, or on cached server 403 forbidden (never emitted, so safe).
    const needsFreshId = targetPart !== prevSentPart || (nextRef || 0) !== (voice.ref || 0)
      || voice.error === "conflict" || voice.error === "forbidden" || !voice.clientId;
    let clientId = needsFreshId ? randomID() : voice.clientId;
    const mimeType = voiceMimeType(voice.mimeType || voice.blob.type);
    const sendingVoice = { ...voice, part: origPart, lastSentPart: targetPart, isSelection: nextIsSelection, ref: nextRef || 0, clientId, mimeType, status: "sending", error: "", httpStatus: 0, attempt: 0 };
    tellVoice(sendingVoice, false);

    return beforeClosing(tryVoiceLock(key, async (hasLock) => {
      if (!hasLock) {
        uploads.set(key, voice);
        drawUnsent();
        drawChat();
        notify("Another tab is sending this voice note.");
        return false;
      }
      if (voice.durable && (await readStoredVoice(key)).isGone) {
        // Most likely sent from another tab, but this may be the only copy left: the row stays, and the next tap sends it.
        uploads.set(key, { ...voice, durable: false });
        drawUnsent();
        drawChat();
        notify("Another tab sent or discarded this voice note, or the browser dropped its saved copy. Tap Resend again to send it from here, or Discard.");
        return false;
      }
      await writeStoredVoice(sendingVoice);
      let sent = await postVoice({ "Content-Type": mimeType, ...voiceHeaders({ part: targetPart, segment: sendingVoice.segment, hasMore: sendingVoice.has_more, recordingId: sendingVoice.recordingId, ref: nextRef || undefined }) },
        sendingVoice.blob,
        (attempt) => tellVoice({ ...(uploads.get(key) ?? sendingVoice), status: "sending", attempt }, false), clientId);
      if (sent.error === "invalid" && !nextIsSelection && nextRef) {
        nextRef = undefined;
        clientId = randomID();
        const updated = { ...(uploads.get(key) ?? sendingVoice), ref: 0, clientId };
        uploads.set(key, updated);
        await writeStoredVoice(updated);
        sent = await postVoice({ "Content-Type": mimeType, ...voiceHeaders({ part: targetPart, segment: sendingVoice.segment, hasMore: sendingVoice.has_more, recordingId: sendingVoice.recordingId, ref: undefined }) },
          sendingVoice.blob,
          (attempt) => tellVoice({ ...(uploads.get(key) ?? sendingVoice), ref: 0, clientId, status: "sending", attempt }, false), clientId);
      }
      if (!sent.error) {
        await deleteStoredVoice(key);
        if (sendingVoice.isCommand) {
          noteCommand(origPart, { id: sent.id, isVoice: true });
          if (failures.get(origPart)?.kind === "send") {
            failures.delete(origPart);
            if (chat?.part === origPart) showChatError(failureOf(origPart));
          }
        }
        tellVoice({ ...(uploads.get(key) ?? sendingVoice), part: targetPart, lastSentPart: targetPart, ref: nextRef || 0, blob: null, status: "sent", error: "", httpStatus: 0, id: sent.id }, false);
        if (targetPart !== origPart) notify("Voice note sent to General (its original part left the board).", false);
        return true;
      }
      const failed = { ...(uploads.get(key) ?? sendingVoice), part: origPart, lastSentPart: targetPart, ref: nextRef || 0, clientId, status: "not_sent", error: sent.error, httpStatus: sent.status || 0 };
      await writeStoredVoice(failed);
      tellVoice(failed, true);
      return false;
    }));
  }

  /** Saves a kept voice note's audio file to the device; always available, never blocked by server or auth state. */
  function downloadVoice(key) {
    const voice = uploads.get(key);
    if (!voice?.blob) return;
    downloadBlob(voice.blob, voiceFilename(voice));
  }

  /** Discards a kept voice note at the owner's tap, deleting its IndexedDB copy and ending a multi-part sequence if needed. */
  function discardVoice(key) {
    const voice = uploads.get(key);
    if (!voice || voice.status === "sending") return;
    uploads.delete(key);
    deleteStoredVoice(key);
    drawUnsent();
    drawChat();
    const hasSibling = Boolean(voice.recordingId) && (
      Boolean(state?.log?.some((entry) => entry.op === "voice" && entry.recording === voice.recordingId))
      || [...uploads.values()].some((other) => other.recordingId === voice.recordingId)
    );
    const isIn = Boolean(state?.log?.some((entry) => entry.op === "voice" && entry.recording === voice.recordingId && entry.segment === voice.segment)); // from another tab
    if (voice.segment > 0 && !isIn && (voice.segment > 1 || hasSibling) && voice.error !== "selection" && !state?.closed) {
      beforeClosing(sendUnsent({
        part: effectiveVoicePart(voice),
        segment: voice.segment,
        hasMore: voice.has_more,
        recordingId: voice.recordingId,
        ref: liveReplyRef(voice.isSelection, voice.ref),
      }, "refused", Boolean(voice.isSelection)));
    }
  }

  /** An upload's status: a row in C3's chat until its voice act is in the log, and an event for the page (c3.on("voice"));
   *  one C3 refused is also a notice. */
  function tellVoice(voice, isNew = true) {
    const prev = uploads.get(voice.key);
    const stored = { ...voice, durable: Boolean(voice.durable || (prev?.durable && prev.blob === voice.blob)), at: prev?.at ?? voice.at ?? new Date().toISOString() };
    if (stored.id && logById.has(stored.id)) {
      uploads.delete(stored.key); // its line is in already
      deleteStoredVoice(stored.key);
    } else {
      uploads.set(stored.key, stored);
    }
    if (isNew && stored.status === "not_sent") {
      notify(`${stored.segment ? `Part ${stored.segment}` : "Voice note"} not sent: ${voiceReasonText(stored)}. ${voiceNextStep(stored)}`);
    }
    if (isFrameReady) toFrame({ c3: "voice", voice: frameVoice(stored) });
    drawUnsent();
    drawChat();
  }

  /** Reply id's audio from C3: {token}, or {error} with C3's rule. */
  async function fetchSpeech(id) {
    const response = await fetch(`${base}/speak`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ id }) })
      .catch(() => null);
    const body = (await response?.json().catch(() => null)) ?? {};
    if (response?.ok && /^[0-9a-f]{32}$/.test(body.token)) return { token: body.token };
    return { error: response ? body.error || "unavailable" : "offline" };
  }

  /** Queues reply id and asks C3 for its audio at once, so it is ready when its turn comes. While the browser waits for a
   *  tap, only the newest reply waits with it, and one the page didn't ask for says so (a page's blocked read tells
   *  nobody but the page, so C3's own read-aloud would otherwise wait in silence). isPages: the page asked for it, and its
   *  failures are the page's alone. */
  function queueSpeech(id, isPages = false) {
    if (isAudioBlocked) speechQueue.splice(0);
    speechQueue.push({ id, audio: fetchSpeech(id), isPages });
    if (isAudioBlocked && !isPages) notify(SPEECH_BLOCKED);
    playNext();
  }

  /** Plays the next queued reply, unless one plays, the mic is on or the browser wants a tap first. */
  async function playNext() {
    if (speaking || recording || isAudioBlocked || !speechQueue.length) return;
    const entry = speechQueue.shift();
    speaking = entry;
    tellSpeech(entry.id, "loading");
    const { token, error } = await entry.audio;
    if (speaking !== entry) return; // stopped meanwhile
    if (error) return LOCAL_SPEECH_ERRORS.has(error) && speakLocally(entry) ? undefined : endSpeech(error);
    playAudio(token).then(() => {
      if (speaking !== entry) return;
      tellSpeech(entry.id, "playing");
      if (controls.notice.textContent === SPEECH_BLOCKED) notify(""); // the browser plays again
    }, (problem) => {
      if (speaking !== entry) return;
      if (problem.name !== "NotAllowedError") return speakLocally(entry) || endSpeech("unplayable");
      speaking = null;
      speechQueue.unshift(entry);
      isAudioBlocked = true;
      tellSpeech(entry.id, "failed", "blocked");
      if (!entry.isPages) notify(SPEECH_BLOCKED);
    });
  }

  /** Reads entry's reply with the browser's own voice (speechSynthesis), when C3 couldn't voice it. False when the
   *  browser has no voice. */
  function speakLocally(entry) {
    const reply = logById.get(entry.id);
    if (!window.speechSynthesis || !window.SpeechSynthesisUtterance || !reply || reply.dir !== "out" || reply.op !== "message") return false;
    const utterance = new SpeechSynthesisUtterance(clip(snippetText(reply), PENCIL.narrationRunes));
    isSpeakingLocally = true;
    localUtterance = utterance; // held, so the browser keeps it (and its end event) alive
    const watchdog = setTimeout(() => { if (speaking === entry && speechState?.state !== "playing") endSpeech("unplayable"); }, LOCAL_SPEECH_START_MS);
    utterance.addEventListener("start", () => { clearTimeout(watchdog); if (speaking === entry) tellSpeech(entry.id, "playing"); });
    utterance.addEventListener("end", () => { if (speaking === entry) endSpeech(); });
    utterance.addEventListener("error", (event) => {
      if (speaking === entry && event.error !== "interrupted" && event.error !== "canceled") endSpeech("unplayable");
    });
    speechSynthesis.cancel();
    speechSynthesis.speak(utterance);
    return true;
  }

  /** Plays name on the shell's one player: a token C3 gave for this board's audio (fetchSpeech checks it), or "unlock",
   *  C3's silent clip. */
  function playAudio(name) {
    controls.player.src = `${base}/audio/${name}`;
    return controls.player.play();
  }

  /** The player is done with the reply (error: why it wasn't read; told to the owner unless the page asked for it, which
   *  hears it itself); the next one plays. */
  function endSpeech(error = "") {
    const { id, isPages } = speaking;
    speaking = null;
    isSpeakingLocally = false;
    tellSpeech(id, error ? "failed" : "ended", error);
    if (error && !isPages) notify(`Couldn't read the reply aloud: ${SPEECH_REASONS[error] ?? "C3 refused it"}.`, false);
    playNext();
  }

  /** Stops the player and empties the queue: a tap on a reply, c3.speak(null), the mic or "Read replies aloud" off. */
  function stopSpeech() {
    speechQueue.splice(0);
    if (!speaking) return;
    const { id } = speaking;
    speaking = null;
    if (isSpeakingLocally) speechSynthesis.cancel();
    else controls.player.pause();
    isSpeakingLocally = false;
    tellSpeech(id, "ended");
  }

  /** A reply's place in the player, for the chat's play buttons and the page (c3.on("speech")): loading, playing, ended,
   *  or failed with C3's rule (blocked: the browser waits for a tap). */
  function tellSpeech(id, phase, error) {
    const wasHeld = isNarrationHeld();
    speechState = { id, state: phase, ...(error && { error }) };
    heardReply = phase === "playing" && !speaking?.isPages ? id : 0;
    if (isFrameReady) toFrame({ c3: "speech", speech: speechState });
    drawChat();
    if (narration) drawNarrationPlay();
    if (narration && isNarrationHeld() !== wasHeld) scheduleFade(); // the owner began or stopped hearing the card's reply
  }

  /** c3.speak(id) from the page (isPages), or a play button in the chat or on the card: id plays now, in place of whatever
   *  played or waited; null stops. Not while the mic is on. Returns the rule refusing it, or "". What the page asked for
   *  never shows a notice: the page hears its own refusals and failures (the promise, c3.on("speech")), so it can't put
   *  a notice over the shell's controls or in place of C3's own. A reply the owner asked for stays theirs when the page
   *  asks for it again. */
  function speakForPage(id, isPages = false) {
    if (id !== null && !(Number.isSafeInteger(id) && id > 0)) return "invalid";
    if (id !== null && recording) {
      if (!isPages) notify("Stop recording to listen.", false);
      return "recording";
    }
    const isOwners = !isPages || [speaking, ...speechQueue].some((entry) => entry?.id === id && !entry.isPages);
    stopSpeech();
    if (id === null) return "";
    isAudioBlocked = false; // the tap that asked may have let the shell play: try
    queueSpeech(id, !isOwners);
    return "";
  }

  /** A new agent message, read aloud when the owner turned that on. */
  function readAloud(id) {
    if (isReadingAloud) queueSpeech(id);
  }

  /** A real tap on the shell lets its player play on a phone: the silent clip plays, then the reply that waited. Only when
   *  sound is wanted, since any sound pauses the owner's own music. */
  function unlockAudio(event) {
    const isWanted = isAudioBlocked || isReadingAloud && !isAudioUnlocked;
    if (!event.isTrusted || speaking || !isWanted) return;
    if (window.speechSynthesis && window.SpeechSynthesisUtterance) speechSynthesis.speak(new SpeechSynthesisUtterance("")); // a phone's voice too
    playAudio("unlock").then(() => {
      isAudioUnlocked = true;
      isAudioBlocked = false;
      playNext();
    }, () => {});
  }

  /** Narration ("Read replies aloud") is this browser's, kept in the shell's storage: on until the owner turns it off. */
  function readSetting() {
    try { return localStorage.getItem(READ_ALOUD_KEY) !== "off"; } catch { return true; }
  }

  function saveSetting(isOn) {
    try { localStorage.setItem(READ_ALOUD_KEY, isOn ? "on" : "off"); } catch { /* this tab keeps it */ }
  }

  /** Narration on or off, from the toolbar's speaker or the panel's "Read replies aloud": one setting. */
  function setNarration(isOn, event) {
    isReadingAloud = isOn;
    controls.aloud.checked = isOn;
    saveSetting(isOn);
    if (isOn) unlockAudio(event);
    else stopSpeech();
    drawMagic();
    notify(isOn ? "Narration on: the agent's replies are read aloud." : "Narration off.", false);
  }

  // ---------- the Magic Link toolbar and the Magic Pencil ----------

  /** The toolbar: shown on a board the owner can still change, out of the way while the chat or the camera is open;
   *  its tools show what is on. */
  function drawMagic() {
    const wasHidden = controls.magic.hidden;
    controls.magic.hidden = !state || state.closed || Boolean(chat) || Boolean(camera);
    if (wasHidden && !controls.magic.hidden) settleMic(controls.magicMic); // its mic just came into view, perhaps under a finger
    controls.pencilFreeform.ariaPressed = String(drawing?.kind === "freeform" && !drawing.isDrawn);
    controls.pencilRectangle.ariaPressed = String(drawing?.kind === "rectangle" && !drawing.isDrawn);
    controls.magicMic.ariaPressed = String(Boolean(recording));
    controls.magicNarrate.ariaPressed = String(isReadingAloud);
    controls.magicNarrate.ariaLabel = isReadingAloud ? "Narration on: tap to stop reading replies aloud" : "Narration off: tap to read replies aloud";
  }

  /** The pencil folds the toolbar to itself and opens it again; the choice stays in this browser. */
  function foldMagic(isOpen) {
    controls.magic.dataset.mode = isOpen ? "open" : "folded";
    controls.pencil.ariaExpanded = String(isOpen);
    for (const tool of controls.magicTools.querySelectorAll("button")) tool.disabled = !isOpen;
    try { localStorage.setItem(MAGIC_OPEN_KEY, isOpen ? "open" : "folded"); } catch { /* this tab keeps it */ }
  }

  /** Shifts the pencil stage by numbers only (GPU-composited scroll follow, never a page string). */
  function shiftStage(x, y) {
    controls.pencilStage.style.setProperty("transform", `translate3d(${Math.round(x)}px, ${Math.round(y)}px, 0)`);
  }

  /** A tool's pick: the drawing layer covers the page (the page never sees the drawing) until a shape is drawn, Escape
   *  or the same tool again. Not while the mic records. */
  function startPencil(kind) {
    if (recording) return notify("Stop recording first.", false);
    if (!state || state.closed) return undefined;
    if (drawing?.kind === kind && !drawing.isDrawn) return stopPencil(); // the same tool again puts it down
    if (chat) closeChat();
    hideNarration();
    cancelAnimationFrame(inkRaf);
    inkRaf = 0;
    drawing = { kind, points: [], isDrawn: false, scroll: null };
    selected = null;
    releaseKeys();
    shiftStage(0, 0);
    drawInk();
    controls.pencilPicks.replaceChildren();
    controls.pencilLayer.classList.remove("drawn");
    controls.pencilLayer.hidden = false;
    controls.pencilHint.textContent = PENCIL_HINTS[kind];
    controls.pencilHint.hidden = false;
    drawMagic();
    return undefined;
  }

  /** Drops the drawing; a selection already logged stays in its thread. */
  function stopPencil() {
    drawing = null;
    cancelAnimationFrame(inkRaf);
    inkRaf = 0;
    panAbort?.abort();
    panAbort = null;
    activeTouches.clear();
    controls.pencilLayer.hidden = true;
    controls.pencilHint.hidden = true;
    controls.pencilPicks.replaceChildren();
    shiftStage(0, 0);
    drawInk();
    drawMagic();
    releaseKeys();
  }

  function queueDrawInk() {
    if (inkRaf) return;
    inkRaf = requestAnimationFrame(() => {
      inkRaf = 0;
      drawInk();
    });
  }

  function queuePanScroll(dx, dy) {
    if (!panScrollPending) panScrollPending = { x: dx, y: dy };
    else panScrollPending = { x: panScrollPending.x + dx, y: panScrollPending.y + dy };
    if (panScrollRaf) return;
    panScrollRaf = requestAnimationFrame(() => {
      panScrollRaf = 0;
      const delta = panScrollPending;
      panScrollPending = null;
      if (delta && isFrameReady) toFrame({ c3: "scroll", scroll: delta });
    });
  }

  /** The owner's stroke, by mouse, pen or finger: freeform keeps the path (every point the browser saw, coalesced ones
   *  included), rectangle the box from the press to the release. Two-finger touch pans/scrolls the page smoothly. */
  function onPencilDown(event) {
    if (!event.isTrusted || !drawing || drawing.isDrawn) return;
    event.preventDefault();
    if (event.pointerType === "touch") {
      activeTouches.set(event.pointerId, { x: event.clientX, y: event.clientY });
      if (activeTouches.size >= 2) {
        // Cancel any in-progress single-finger stroke and switch to 2-finger pan passthrough.
        panAbort?.abort();
        if (drawing) drawing = { ...drawing, points: [] };
        drawInk();
        const panDone = new AbortController();
        panAbort = panDone;
        const onPanMove = (moved) => {
          if (!activeTouches.has(moved.pointerId)) return;
          const prev = activeTouches.get(moved.pointerId);
          const dx = moved.clientX - prev.x, dy = moved.clientY - prev.y;
          activeTouches.set(moved.pointerId, { x: moved.clientX, y: moved.clientY });
          if (activeTouches.size >= 2) queuePanScroll(-dx / activeTouches.size, -dy / activeTouches.size);
        };
        const onPanEnd = (ended) => {
          activeTouches.delete(ended.pointerId);
          if (activeTouches.size === 0) panDone.abort();
        };
        controls.pencilLayer.addEventListener("pointermove", onPanMove, { signal: panDone.signal });
        controls.pencilLayer.addEventListener("pointerup", onPanEnd, { signal: panDone.signal });
        controls.pencilLayer.addEventListener("pointercancel", onPanEnd, { signal: panDone.signal });
        return;
      }
    }
    if (!event.isPrimary) return;
    controls.pencilLayer.setPointerCapture?.(event.pointerId);
    const start = [event.clientX, event.clientY];
    drawing = { ...drawing, points: [start] };
    const done = new AbortController();
    panAbort = done;
    const add = (point) => {
      const last = drawing.points.at(-1);
      if (drawing.kind === "rectangle") drawing = { ...drawing, points: [start, point] };
      else if (Math.hypot(point[0] - last[0], point[1] - last[1]) >= PENCIL.stepPx) drawing.points.push(point);
    };
    const move = (moved) => {
      if (!drawing) return done.abort(); // dropped mid-stroke (Escape)
      if (moved.pointerId !== event.pointerId) return undefined;
      if (moved.pointerType === "touch") activeTouches.set(moved.pointerId, { x: moved.clientX, y: moved.clientY });
      if (drawing.kind === "rectangle") {
        drawing = { ...drawing, points: [start, [moved.clientX, moved.clientY]] };
      } else {
        for (const point of moved.getCoalescedEvents?.() ?? []) add([point.clientX, point.clientY]);
        add([moved.clientX, moved.clientY]);
      }
      return queueDrawInk();
    };
    controls.pencilLayer.addEventListener("pointermove", move, { signal: done.signal });
    controls.pencilLayer.addEventListener("pointerup", (ended) => {
      if (ended.pointerType === "touch") activeTouches.delete(ended.pointerId);
      if (ended.pointerId !== event.pointerId) return;
      for (const point of ended.getCoalescedEvents?.() ?? []) add([point.clientX, point.clientY]);
      add([ended.clientX, ended.clientY]);
      cancelAnimationFrame(inkRaf);
      inkRaf = 0;
      done.abort();
      drawInk();
      if (drawing) finishPencil();
    }, { signal: done.signal });
    controls.pencilLayer.addEventListener("pointercancel", (cancelled) => {
      if (cancelled.pointerType === "touch") activeTouches.delete(cancelled.pointerId);
      cancelAnimationFrame(inkRaf);
      inkRaf = 0;
      done.abort();
      if (drawing) drawing = { ...drawing, points: [] };
      drawInk();
    }, { signal: done.signal });
  }

  /** The drawing's points as the shape's outline: a rectangle's four corners (top left first, clockwise), else the stroke. */
  function shapeOf({ kind, points }) {
    if (kind !== "rectangle" || points.length < 2) return points;
    const [[x1, y1], [x2, y2]] = [points[0], points.at(-1)];
    const [left, top, right, bottom] = [Math.min(x1, x2), Math.min(y1, y2), Math.max(x1, x2), Math.max(y1, y2)];
    return [[left, top], [right, top], [right, bottom], [left, bottom]];
  }

  /** The shape on the layer's canvas, from numbers only: drawn once at original viewport coordinates, and shifted on
   *  scroll via GPU-composited transform on #pencil-stage (zero continuous repaints). */
  function drawInk() {
    const canvas = controls.pencilInk;
    const scale = Math.min(devicePixelRatio || 1, 2);
    const [width, height] = [Math.round(innerWidth * scale), Math.round(innerHeight * scale)];
    if (canvas.width !== width || canvas.height !== height) [canvas.width, canvas.height] = [width, height];
    inkCtx.setTransform(1, 0, 0, 1, 0, 0);
    inkCtx.clearRect(0, 0, width, height);
    const shape = shapeOf(drawing ?? { points: [] });
    if (shape.length < 2) return;
    inkCtx.scale(scale, scale);
    inkCtx.beginPath();
    shape.forEach(([x, y], index) => (index ? inkCtx.lineTo(x, y) : inkCtx.moveTo(x, y)));
    const isRect = drawing?.kind === "rectangle";
    if (isRect || drawing?.isDrawn) inkCtx.closePath();
    if (isRect || drawing?.isDrawn) {
      inkCtx.fillStyle = drawing.isDrawn ? "rgb(130 80 223 / 8%)" : "rgb(9 105 218 / 12%)";
      inkCtx.fill();
    }
    inkCtx.setLineDash([7, 5]);
    inkCtx.lineWidth = 2.5;
    inkCtx.lineJoin = "round";
    inkCtx.lineCap = "round";
    inkCtx.strokeStyle = inkColor;
    inkCtx.stroke();
  }

  /** A box over each element the page named under the shape (the container, dashed, when it named none), placed once
   *  from the numbers it gave inside #pencil-stage so scroll-follow is pure GPU transform. */
  function drawPicks(hits, frameBox) {
    const offset = { x: 0, y: 0 };
    const boxes = hits.elements.length ? hits.elements.map((element) => ({ ...element.box, isContainer: false }))
      : hits.container ? [{ ...hits.container.box, isContainer: true }] : [];
    controls.pencilPicks.replaceChildren(...boxes.map((box) => {
      const pick = element("div", box.isContainer ? "pick container" : "pick");
      place(pick, pickBox(box, frameBox, offset));
      return pick;
    }));
  }

  /** Where a found element's box goes over the frame: the page's numbers (checked by readHits) moved by the frame's
   *  place and offset; the box takes no taps. */
  function pickBox(box, frameBox, offset) {
    return { left: frameBox.left + box.x + offset.x, top: frameBox.top + box.y + offset.y, width: box.width, height: box.height };
  }

  /** The page scrolled (it tells the shell): a single GPU-composited transform moves the drawn shape and picks. */
  function followScroll(scroll) {
    if (!scroll || !Number.isFinite(scroll.x) || !Number.isFinite(scroll.y)) return;
    pageScroll = { x: scroll.x, y: scroll.y };
    if (!drawing?.isDrawn || !drawing.scroll) return;
    shiftStage(drawing.scroll.x - pageScroll.x, drawing.scroll.y - pageScroll.y);
  }

  function summaryOfHits(kind, hits) {
    const count = hits.elements.length;
    if (!count) return `Magic Pencil: ${kind}, no element under it`;
    const first = hits.elements[0];
    const what = first.text ? `“${clip(first.text, 40)}”` : first.tag;
    return count === 1 ? `Magic Pencil: ${kind} around ${what}` : `Magic Pencil: ${kind} around ${what} and ${count - 1} more`;
  }

  function notifyCropWaiters(key) {
    const list = cropWaiters.get(key);
    if (!list) return;
    cropWaiters.delete(key);
    for (const resolve of list) resolve();
  }

  /** The page's drawing of a marked area, taken once and only for a selection key the shell issued and still holds: a
   *  second crop for the key, or one for any other key, is dropped. */
  function onPencilCrop(message) {
    const { key, mime, bytes } = message ?? {};
    if (!heldKeys.has(key) || crops.has(key) || cropOutcomes.has(key)) return;
    if (bytes === undefined || bytes === null) { // the page couldn't draw it: no command waits for it, and none comes later
      cropOutcomes.set(key, "none");
      return notifyCropWaiters(key);
    }
    if (mime !== "image/webp" && mime !== "image/png") return;
    if (!(bytes instanceof ArrayBuffer) || bytes.byteLength === 0 || bytes.byteLength > PENCIL.cropMaxBytes) return;
    const blob = new Blob([bytes], { type: mime });
    crops.set(key, { blob, mime, url: URL.createObjectURL(blob) });
    if (selected?.key === key) {
      if (selected.id) sendCrop(key, selected.id);
      if (chat?.part === selected.part) {
        drawComposer();
        settleSheet(); // the page chose when its crop came, not the owner: the reshaped bar waits again
      }
    }
    notifyCropWaiters(key);
  }

  /** Stores a selection's crop with C3, once: POST /board/{name}/pencil/{id}/crop. Its thread row shows it only once C3
   *  has it; C3 refuses it once a command has answered the selection, so the row never shows a crop the agent lacks. */
  function sendCrop(key, id) {
    const crop = crops.get(key);
    if (!crop || !id) return null;
    if (!cropUploads.has(key)) {
      cropUploads.set(key, fetch(`${base}/pencil/${id}/crop`, { method: "POST", headers: { "Content-Type": crop.mime }, body: crop.blob })
        .then((response) => {
          if (!response.ok) throw new Error(`crop ${response.status}`);
          cropOutcomes.set(key, "stored");
          const entry = logById.get(id);
          if (entry) {
            const isGained = !entry.has_media;
            entry.has_media = true;
            entry.media_mime = crop.mime;
            // The row gains its picture's box now (once there, a load changes nothing): in a thread that shows, what is
            // around it moves at the network's moment, so the sheet waits again. The command bar hides the thread.
            if (patchChatRow(id) && isGained) settleSheet();
          }
        })
        .catch(() => {
          cropOutcomes.set(key, "failed"); // the reply bar stops showing it: it won't go with the command
          if (selected?.key === key && chat?.part === selected.part) {
            drawComposer();
            settleSheet(); // the network chose when the bar lost its picture
          }
        })
        .finally(releaseKeys));
    }
    return cropUploads.get(key);
  }

  /** Holds the open part's selection for a command on its way, so its crop still rides after the sheet stepped aside. */
  function holdSelection(part) {
    const sel = selected?.part === part ? selected : null;
    if (sel && heldKeys.has(sel.key)) heldKeys.set(sel.key, heldKeys.get(sel.key) + 1);
    return sel;
  }

  /** The command is through with its selection. */
  function letGoSelection(sel) {
    if (sel && heldKeys.has(sel.key)) heldKeys.set(sel.key, Math.max(0, heldKeys.get(sel.key) - 1));
    releaseKeys();
  }

  /** Lets go of each selection key nothing holds (not the drawing or the selection, no command on its way with it, no
   *  crop upload under way): its crop's blob is freed, and a crop the page sends for it later is dropped. */
  function releaseKeys() {
    for (const [key, commands] of heldKeys) {
      const crop = crops.get(key);
      if (commands > 0 || drawing?.key === key || selected?.key === key || (cropUploads.has(key) && !cropOutcomes.has(key))) continue;
      heldKeys.delete(key);
      crops.delete(key);
      cropUploads.delete(key);
      cropOutcomes.delete(key);
      if (crop) URL.revokeObjectURL(crop.url);
      notifyCropWaiters(key);
    }
  }

  /** Resolves the ref for a command answering a selection: awaits its pencil POST, then up to PENCIL.cropWaitMs for its
   *  crop to be stored, so C3 attaches the crop to the command. */
  async function resolveSelectionRef(sel, fallbackRef) {
    if (!sel) return { ref: fallbackRef };
    let id = sel.id;
    if (!id && sel.postPromise) {
      const posted = await sel.postPromise.catch(() => ({ error: "offline" }));
      if (posted?.error) return { error: posted.error }; // C3 refused the selection or never got it
      id = posted?.value?.id ?? sel.id;
    }
    if (!id) return { error: "offline" };
    if (!heldKeys.has(sel.key)) return { ref: id };
    const started = performance.now();
    if (!crops.has(sel.key) && !cropOutcomes.has(sel.key)) {
      await Promise.race([
        new Promise((resolve) => {
          const list = cropWaiters.get(sel.key) ?? [];
          list.push(resolve);
          cropWaiters.set(sel.key, list);
        }),
        sleep(600),
      ]);
    }
    const upload = sendCrop(sel.key, id);
    if (upload) {
      const remaining = Math.max(0, PENCIL.cropWaitMs - (performance.now() - started));
      if (remaining > 0) await Promise.race([upload, sleep(remaining)]);
    }
    return { ref: id };
  }

  /** A drawn shape: the page names what lies under it, the found elements are boxed, the command bar opens IMMEDIATELY,
   *  and C3 logs the selection + uploads its cropped screenshot asynchronously (awaited before any command posts). */
  async function finishPencil() {
    const shape = shapeOf(drawing);
    const xs = shape.map(([x]) => x), ys = shape.map(([, y]) => y);
    const spanX = Math.max(...xs) - Math.min(...xs), spanY = Math.max(...ys) - Math.min(...ys);
    const isTooSmall = drawing.kind === "rectangle" ? (spanX < PENCIL.minPx || spanY < PENCIL.minPx) : (shape.length < 3 || Math.max(spanX, spanY) < PENCIL.minPx);
    if (isTooSmall) {
      drawing = { ...drawing, points: [] };
      drawInk();
      return notify("Too small: draw around the area again.", false);
    }
    const key = randomID();
    drawing = { ...drawing, isDrawn: true, id: key, key };
    heldKeys.set(key, 0);
    const mine = key; // a drawing dropped or replaced meanwhile sends nothing
    const isMine = () => drawing?.id === mine;
    controls.pencilLayer.classList.add("drawn");
    controls.pencilHint.textContent = "Finding what you marked…";
    drawInk();
    drawMagic();
    const frameBox = frame.getBoundingClientRect();
    const step = Math.ceil(shape.length / PENCIL.maxPoints);
    const points = shape.filter((_, index) => index % step === 0).map(([x, y]) => [x - frameBox.left, y - frameBox.top]);
    const kind = drawing.kind;
    const hits = readHits(await askPage(kind, points, key), frameBox);
    if (!isMine()) return releaseKeys(); // dropped while the page answered (Escape, a tool again)
    pageScroll = hits.scroll;
    drawing = { ...drawing, scroll: hits.scroll, hits };
    shiftStage(0, 0);
    drawPicks(hits, frameBox);
    const part = hits.part;
    const selection = { shape: kind, points, viewport: hits.viewport, scroll: hits.scroll, document: hits.document, elements: hits.elements,
      ...(hits.hash && { hash: hits.hash }), ...(hits.container && { container: hits.container }), ...(hits.text && { text: hits.text }) };
    const postPromise = postAct({ op: "pencil", part, selection });
    const sel = { key, id: null, part, kind, summary: summaryOfHits(kind, hits), postPromise }; // what a recording into it holds
    selected = sel;
    controls.pencilHint.textContent = hits.elements.length ? `Marked ${hits.elements.length === 1 ? "1 element" : `${hits.elements.length} elements`}. Say the change.`
      : "Marked the area. Say the change.";
    // Open command bar immediately (no busy-poll waiting for POST/SSE).
    openCommand(part, "Say or type what to change in the marked area.");
    const { value, error } = await postPromise;
    if (error) {
      // Told whether or not the shape is still drawn: Escape or a reload of the page puts the shape down and keeps the bar
      // and its selection, so its refusal still shuts the bar and ends a recording into it. A bar shut first (by the owner,
      // or the page's c3.chat(null)) took its selection with it: nothing is told, and the words wait as the part's draft.
      if (selected?.key === key) {
        if (isMine()) stopPencil();
        selected = null;
        // A recording on the part ends, cancelled, before more is said into it: one holding this selection could never go.
        // Its parts held for the selection are marked not sent without a notice of their own, so this one, which says
        // why and that the recording was cancelled, is what the owner is left with.
        const isRecording = recording?.part === part;
        if (isRecording) {
          refusalsTold.add(sel);
          recording.stop(true);
        }
        const reason = `${CHAT_REASONS[error] ?? "C3 refused it"}.${isRecording ? " The recording was cancelled." : ""}`;
        const why = `Selection not sent: ${reason}`;
        // Signed out, the reload the notice asks for loses the words typed and files waiting for the part (they live only in this tab).
        const isTyped = Boolean(drafts.get(part)?.trim());
        const isFiled = error === "unauthorized" && trays.has(part);
        const waits = isFiled ? `${why} ${isTyped ? "What you typed and your files wait" : "Your files wait"} in “${titleOf(part)}”: ${keepInTab()}`
          : `${why} What you typed waits in “${titleOf(part)}”${error === "unauthorized" ? ": copy it before you reload" : ""}.`;
        const back = isFiled ? filesBack(isTyped, "wait") : textBack(error);
        if (chat?.part === part && chat.isCommand && !closeChat()) { // the bar was this selection's: it shuts, the words and files wait
          if (isTyped || isFiled) {
            const kept = { what: "Selection not sent", why: `${reason} ${back}`, error, isTextBack: isTyped, isFilesBack: isFiled,
              isQuoteLeftOut: false, kind: "send", card: null, line: `${why} ${back}` };
            notifiedFailures.add(kept);
            failures.set(part, kept);
          }
          notify(isTyped || isFiled ? waits : why);
        } else {
          if (chat?.part === part) { // the part's thread shows (the page reopened it): it loses its reply row on the network's timing
            drawComposer();
            settleSheet();
          }
          notify(error === "unauthorized" && (isTyped || isFiled) ? waits : why);
        }
      } else if (recording?.sel === sel) { // a recording into it outlived the selection (× is hidden while it records)
        refusalsTold.add(sel);
        recording.stop(true);
        if (chat?.part === part) settleSheet(); // the open bar's composer changed on the network's timing, as in the branch above
        notify(`Selection not sent: ${CHAT_REASONS[error] ?? "C3 refused it"}. The recording was cancelled.`);
      }
      return releaseKeys();
    }
    if (selected?.key === key) {
      selected = { ...selected, id: value.id };
      replies.set(part, value.id);
      if (chat?.part === part) drawComposer();
    }
    sendCrop(key, value.id); // also once the sheet stepped aside: a command on its way holds the key
    return undefined;
  }

  /** Asks the page what lies under the shape; null if it doesn't answer in time. */
  function askPage(kind, points, key = randomID()) {
    if (!isFrameReady) return Promise.resolve(null);
    return new Promise((resolve) => {
      const timer = setTimeout(() => { pencilAnswers.delete(key); resolve(null); }, PENCIL.answerMs);
      pencilAnswers.set(key, (value) => { clearTimeout(timer); pencilAnswers.delete(key); resolve(value); });
      toFrame({ c3: "pencil", pencil: { key, kind, points } });
    });
  }

  /** The page's answer, checked and clipped to what C3 takes; anything malformed is left out (the shape alone still
   *  goes), and without an answer the frame's own box stands in for its viewport. */
  function readHits(answer, frameBox) {
    const isNumber = (value) => typeof value === "number" && Number.isFinite(value) && Math.abs(value) <= 1e6;
    const size = (value, fallback) => (value && isNumber(value.width) && isNumber(value.height) && value.width > 0 && value.height > 0
      ? { width: value.width, height: value.height } : fallback);
    const viewport = size(answer?.viewport, { width: Math.max(frameBox.width, 1), height: Math.max(frameBox.height, 1) });
    const scroll = answer?.scroll && isNumber(answer.scroll.x) && isNumber(answer.scroll.y) ? { x: answer.scroll.x, y: answer.scroll.y } : { x: 0, y: 0 };
    const element = (value) => {
      const box = value?.box;
      if (!value || typeof value.selector !== "string" || !value.selector.trim() || /[\u0000-\u001f\u007f-\u009f\u2028\u2029]/.test(value.selector)
        || new TextEncoder().encode(value.selector).length > PENCIL.selectorBytes || typeof value.tag !== "string" || !TAG.test(value.tag)
        || !box || ![box.x, box.y, box.width, box.height].every(isNumber) || box.width < 0 || box.height < 0) return null;
      const coverage = isNumber(value.coverage) ? Math.min(Math.max(value.coverage, 0), 1) : undefined;
      const heading = typeof value.heading === "string" ? clip(value.heading.replace(/\s+/g, " ").trim(), PENCIL.headingRunes) : "";
      let attrs;
      if (value.attrs && typeof value.attrs === "object" && !Array.isArray(value.attrs)) {
        const cleanAttrs = {};
        let count = 0;
        for (const [k, v] of Object.entries(value.attrs)) {
          if (count >= PENCIL.maxAttrs) break;
          // C3 keeps only the attribute names it allows (boardpencil.go); the shell passes on a name only in an
          // attribute's shape, so a page can't make its own selections too long to send, and its strings clipped.
          if (typeof v !== "string" || !ATTRIBUTE_NAME.test(k)) continue;
          const clean = clip(v.replace(/\s+/g, " ").trim(), PENCIL.attrRunes);
          if (!clean) continue;
          cleanAttrs[k] = clean;
          count++;
        }
        if (count) attrs = cleanAttrs;
      }
      return { selector: value.selector, tag: value.tag, text: clip(typeof value.text === "string" ? value.text : "", PENCIL.textRunes),
        ...(typeof value.part === "string" && PART.test(value.part) && { part: value.part }),
        ...(heading && { heading }), ...(attrs && { attrs }),
        box: { x: box.x, y: box.y, width: box.width, height: box.height }, ...(coverage !== undefined && { coverage }) };
    };
    const hash = typeof answer?.hash === "string" && answer.hash.startsWith("#") && new TextEncoder().encode(answer.hash).length <= PENCIL.hashBytes
      && !/[\u0000-\u001f\u007f-\u009f\u2028\u2029]/.test(answer.hash) ? answer.hash : "";
    const text = typeof answer?.text === "string" ? clip(answer.text.replace(/\s+/g, " ").trim(), PENCIL.wordsRunes) : "";
    // The page names the part, but only one its stored markup has counts (C3 addresses parts there: a part the page's
    // script drew has no thread an approve or the agent can reach); anything else is the whole page's.
    const part = typeof answer?.part === "string" && pageParts.has(answer.part) && answer.part !== GENERAL ? answer.part : PAGE;
    return { part, viewport, scroll, document: size(answer?.document, viewport), hash, text, container: element(answer?.container),
      elements: (Array.isArray(answer?.elements) ? answer.elements : []).map(element).filter(Boolean).slice(0, PENCIL.elements) };
  }

  /** The part a toolbar command goes to: the marked selection's, else the board-level chat. */
  const commandPart = () => selected?.part ?? GENERAL;

  /** The chat as a command bar on part: compact (the page stays in view), the thread a tap away, and what the owner
   *  sends from it is narrated. The owner opened it (isFocused: on a keyboard, straight to typing). Returns the rule
   *  refusing it, or "". */
  function openCommand(part, ask, isFocused = true) {
    const failure = failures.get(part);
    if (isPartEmpty(part)) failures.delete(part); // a new command starts clean once nothing waits in the part
    const problem = openChat(part, { title: part === GENERAL ? "Talk to the agent" : "", ask, choices: [] }, { isOwners: true, isFocused, isCommand: true });
    if (problem && failure) failures.set(part, failure); // no bar opened: the part's chat still says it when it opens next
    if (!problem && chat) {
      chat = { ...chat, isCommand: true };
      showChatError("");
      drawChat();
    }
    return problem;
  }

  // ---------- narration ----------

  /** The owner's send carried part's marked area: spend the area as the part's reply and put its shape down. */
  function spendSelection(part) {
    if (selected?.part === part && selected.id && replies.get(part) === selected.id) replies.delete(part);
    if (drawing?.isDrawn) stopPencil();
    selected = null;
    releaseKeys();
  }

  /** The owner sent a command from the command bar: the bar and the marked shape step aside so the page shows, and the
   *  narration takes over, saying it is on its way. */
  function sentCommand(part) {
    if (narration?.part !== part || narration.phase === "error" || narration.reply) narration = { part, commands: new Set(), reply: null, phase: "sending" };
    // The command went with the held selection, so it spent the part's reply if that is the selection: also when C3 took
    // the selection after a recording into it began (the recording bound the reply it found then). Before closeChat, which
    // lets go of the selection.
    spendSelection(part);
    if (chat?.part === part && !recording) closeChat();
    drawNarration();
  }

  /** C3 answered a command's act: {id} (the agent's answer to it is narrated) or {error}. */
  function noteCommand(part, { id, error, status, isVoice }) {
    if (narration?.part !== part) return;
    if (id) narration = { ...narration, commands: new Set([...narration.commands, id]), phase: "waiting" };
    else if (!narration.commands.size) narration = { ...narration, phase: "error", error, httpStatus: status || 0, isVoice: Boolean(isVoice) };
    drawNarration();
  }

  /** Each log line, for the narration: the agent's answer to a command (a message, or a new page), and the voice
   *  command's transcript as C3 hears it. */
  function followNarration(entry, isLive) {
    if (!narration) return;
    const isAnswer = entry.dir === "out" && narration.commands.has(entry.reply_to) && (entry.op === "message" || entry.op === "page");
    if (isAnswer && isLive && entry.op === "message") narration = { ...narration, reply: entry.id };
    if (isAnswer || entry.op === "edit" && (entry.id === narration.reply || narration.commands.has(entry.id))) drawNarration();
  }

  /** The command's voice transcript once C3 heard it, else "". */
  function heardOf(commands) {
    let text = "";
    for (const id of commands) {
      const status = inStatusById.get(id);
      if (status?.status === "heard") text = status.text ?? "";
    }
    return text;
  }

  /** Part's live "Not sent" card (its narration of a command C3 refused), else null: what a send on part ends. */
  const notSentCard = (part) => (narration?.part === part && narration.phase === "error" ? narration : null);

  /** What part's narration card says of a command C3 refused, for the card and for the part's sheet when the card steps
   *  aside for it; "" when the card says no such thing. When a kept send failure belongs to this card, the card reads
   *  its full line (copy/keep clauses included), so shutting the sheet never turns a 401 file refusal into "reload". */
  const cardFailure = (part) => {
    const card = notSentCard(part);
    if (!card) return "";
    const kept = failures.get(part);
    return kept?.kind === "send" && kept.card === card ? kept.line
      : card.isVoice ? `Not sent: ${voiceReasonText(card)}. ${voiceNextStep(card)}`
      : `Not sent: ${CHAT_REASONS[card.error] ?? VOICE_REASONS[card.error] ?? "C3 refused it"}.`;
  };

  /** Part's current failure line for the sheet: its kept record first, else its "Not sent" card's line. */
  const failureOf = (part) => failures.get(part)?.line ?? cardFailure(part);

  /** Ends the kept failure and/or "Not sent" card captured when an act began, matched by identity. */
  function endFailure(part, ends) {
    if (!ends) return;
    if (ends.record && failures.get(part) === ends.record) failures.delete(part);
    if (ends.card && narration === ends.card) hideNarration();
    if (chat?.part === part) showChatError(failureOf(part));
  }

  /** Tells the owner once when the page closes or switches away from a part whose plain failure has no card to show it. */
  function notifyHiddenFailure(part) {
    const kept = part && failures.get(part);
    if (!kept || notifiedFailures.has(kept) || notSentCard(part)) return;
    if (pendingActs.get(part)?.ends?.record === kept || sendingTrays.has(part)) return;
    notifiedFailures.add(kept);
    notify(`${kept.what} in “${titleOf(part)}”: ${kept.why}`);
  }

  /** The narration card: sending, transcribing or thinking (with the dots) until the agent answers, then the answer as
   *  it now reads, with bars while it is read aloud; it fades narrationMs after the answer (or C3's refusal), steps
   *  aside while the chat is open on its part (the thread shows it there). */
  function drawNarration() {
    if (!narration || !state) return hideNarration();
    const { commands, phase } = narration;
    const replyEntry = narration.reply && logById.get(narration.reply);
    const reply = replyEntry?.op === "message" ? replyEntry : null;
    const isPage = state.log.some((entry) => entry.dir === "out" && entry.op === "page" && commands.has(entry.reply_to));
    let isVoice = false;
    for (const id of commands) if (logById.get(id)?.op === "voice") { isVoice = true; break; }
    const heard = heardOf(commands);
    const isThinking = !reply && phase === "waiting";
    controls.narration.dataset.mode = reply ? "answered" : phase;
    controls.narrationLabel.textContent = reply ? "The agent" : phase === "sending" ? "Sending" : phase === "error" ? "Not sent" : "The agent";
    controls.narrationSaid.textContent = heard ? `You said: “${clip(heard, 160)}”` : "";
    const text = reply ? snippetText(reply) : phase === "sending" ? "Sending your command…" : phase === "error"
      ? cardFailure(narration.part)
      : isPage ? "The agent updated the page." : isVoice && !heard ? "Transcribing your voice" : !state.live ? "The session is away; it answers when it is back."
        : "Thinking";
    controls.narrationText.replaceChildren(clip(text, PENCIL.narrationRunes), ...(isThinking && state.live && !isPage
      ? [element("span", "dots", element("i"), element("i"), element("i"))] : []));
    controls.narrationPlay.hidden = !reply;
    drawNarrationPlay();
    controls.narration.hidden = chat?.part === narration.part;
    const done = narration.reply || (phase === "error" ? "error" : null);
    if (done !== fadeKey) { // the card just became done, or shows a new answer: its fade starts (or stops: not done)
      fadeKey = done;
      scheduleFade();
    }
    return undefined;
  }

  /** A done card (answered or refused) fades narrationMs after it is done, or after the owner's hearing of its reply ends;
   *  never while that plays. Nothing else restarts it: not an edit, a reconnect or anything the page asks c3.speak for,
   *  so the page can't hold a card (a false "Not sent" say) on screen. */
  function scheduleFade() {
    clearTimeout(narrationTimer);
    narrationTimer = 0;
    if (fadeKey && !isNarrationHeld()) narrationTimer = setTimeout(hideNarration, PENCIL.narrationMs);
  }

  /** A reply's whole text as it now reads, without a proposal's marker line. */
  function snippetText(reply) {
    const text = outEditsById.get(reply.id) ?? reply.text;
    return (proposalOf(text)?.body ?? text).trim();
  }

  const isNarrationPlaying = () => Boolean(narration?.reply) && speechState?.id === narration.reply && ["loading", "playing"].includes(speechState.state);
  /** The owner is hearing the card's reply: only that holds its fade (the page's c3.speak of it never does). */
  const isNarrationHeld = () => Boolean(narration?.reply) && heardReply === narration.reply;
  function drawNarrationPlay() {
    const phase = isNarrationPlaying() ? speechState.state : "idle";
    controls.narrationPlay.classList.remove("idle", "loading", "playing");
    controls.narrationPlay.classList.add(phase);
    controls.narrationPlay.ariaLabel = { loading: "Preparing spoken reply", playing: "Stop spoken reply" }[phase] ?? "Play spoken reply";
    controls.narrationBars.hidden = phase !== "playing";
  }

  function hideNarration() {
    clearTimeout(narrationTimer);
    narrationTimer = 0;
    fadeKey = null;
    // The card goes (closed, or its fade at a time the page can tell) from over what the page may have put under it (its
    // sheet's quick answers, its docked mic and that mic's Cancel): its shadow drops a press where it lay, nowhere else.
    if (narration && !controls.narration.hidden) {
      const gone = cardGone = { box: controls.narration.getBoundingClientRect(), at: Infinity };
      afterPaint(() => { if (cardGone === gone) cardGone = { ...gone, at: performance.now() + MIC_SETTLE_MS }; });
    }
    narration = null;
    controls.narration.hidden = true;
  }

  // ---------- the camera ----------

  const canCapture = () => Boolean(window.isSecureContext && navigator.mediaDevices?.getUserMedia);
  const isCamera = (id) => camera?.id === id;

  /** The camera, for the open chat's part: a live preview in the shell (the page never sees it). Where the browser
   *  can't open a camera, the phone's own camera app takes the shot through a file input instead. */
  async function openCamera() {
    if (!chat || state.closed) return;
    if (recording) {
      notify("Stop recording first.", false);
      return;
    }
    if (!canCapture()) {
      controls.cameraFile.click(); // in the owner's tap: the phone's camera app
      return;
    }
    stopSpeech();
    camera = { id: randomID(), stream: null, facing: "environment", recorder: null, mode: "photo", part: chat.part };
    drawCamera();
    controls.camera.hidden = false;
    controls.cameraShutter.focus();
    drawMagic();
    await startCameraStream();
  }

  /** The preview's stream from the camera facing camera.facing; a refusal says why and offers the camera app. */
  async function startCameraStream() {
    const { id, facing } = camera;
    camera.stream?.getTracks().forEach((track) => track.stop());
    controls.cameraNote.replaceChildren();
    const stream = await navigator.mediaDevices.getUserMedia({ video: { facingMode: facing, width: { ideal: 1920 }, height: { ideal: 1080 } } })
      .catch((problem) => problem);
    if (!isCamera(id)) return stream instanceof MediaStream && stream.getTracks().forEach((track) => track.stop());
    if (stream instanceof MediaStream) camera.stream?.getTracks().forEach((track) => track.stop()); // a flip that answered first
    if (!(stream instanceof MediaStream)) {
      const fallback = element("button", "", "Use the camera app");
      fallback.addEventListener("click", (event) => {
        if (!event.isTrusted) return;
        closeCamera();
        controls.cameraFile.click();
      });
      controls.cameraNote.replaceChildren(stream?.name === "NotAllowedError" ? "The browser didn't allow the camera." : "No camera could be opened.",
        element("br"), fallback);
      return undefined;
    }
    camera = { ...camera, stream };
    controls.cameraView.srcObject = stream;
    return controls.cameraView.play().catch(() => {});
  }

  function drawCamera() {
    if (!camera) return;
    const isVideo = camera.mode === "video", isRecording = Boolean(camera.recorder);
    controls.camera.dataset.mode = camera.mode;
    controls.cameraShutter.ariaPressed = String(isRecording);
    controls.cameraPhoto.ariaPressed = String(!isVideo);
    controls.cameraVideo.ariaPressed = String(isVideo);
    controls.cameraPhoto.disabled = controls.cameraVideo.disabled = controls.cameraFlip.disabled = isRecording;
    controls.cameraShutter.ariaLabel = !isVideo ? "Take a photo" : isRecording ? "Stop recording the video" : "Record a video";
    controls.cameraClock.hidden = !isRecording;
    if (isRecording) controls.cameraClock.textContent = `${clock(performance.now() - camera.recorder.started)} / ${clock(CAMERA.maxMs)}`;
  }

  function closeCamera() {
    if (!camera) return;
    const { recorder, stream } = camera;
    camera = null;
    recorder?.stop(false);
    stream?.getTracks().forEach((track) => track.stop());
    controls.cameraView.srcObject = null;
    controls.camera.hidden = true;
    drawMagic();
  }

  const stamp = () => new Date().toISOString().slice(0, 19).replace(/[-:]/g, "").replace("T", "-");

  /** The shutter: a photo from the preview's frame, or a video's start and stop. What it took joins the tray. */
  function onShutter(event) {
    if (!event.isTrusted || !camera?.stream) return undefined;
    if (camera.mode === "photo") return takePhoto();
    if (camera.recorder) return camera.recorder.stop(true);
    return recordVideo();
  }

  function takePhoto() {
    const { videoWidth: width, videoHeight: height } = controls.cameraView;
    if (!width || !height) return;
    const canvas = document.createElement("canvas");
    [canvas.width, canvas.height] = [width, height];
    canvas.getContext("2d").drawImage(controls.cameraView, 0, 0, width, height);
    const { part } = camera;
    canvas.toBlob((blob) => {
      if (blob) addToTray(part, [new File([blob], `photo-${stamp()}.jpg`, { type: "image/jpeg" })]);
    }, "image/jpeg", CAMERA.photoQuality);
    closeCamera();
  }

  /** A video with sound: the microphone joins the camera's stream for it. It stops at CAMERA.maxMs or before the
   *  recording outgrows C3's file limit, and what it recorded joins the tray. */
  async function recordVideo() {
    const { id, part } = camera;
    const voice = await navigator.mediaDevices.getUserMedia({ audio: { echoCancellation: true, noiseSuppression: true } }).catch(() => null);
    if (!isCamera(id) || camera.recorder) return voice?.getTracks().forEach((track) => track.stop());
    const type = CAMERA.videoTypes.find((candidate) => MediaRecorder.isTypeSupported?.(candidate)) ?? "";
    let recorder;
    try {
      recorder = new MediaRecorder(new MediaStream([...camera.stream.getVideoTracks(), ...(voice?.getAudioTracks() ?? [])]),
        { ...(type && { mimeType: type }), videoBitsPerSecond: CAMERA.videoBitsPerSecond, audioBitsPerSecond: CAMERA.audioBitsPerSecond });
    } catch {
      voice?.getTracks().forEach((track) => track.stop());
      notify("This browser can't record video here: take a photo, or use the camera app.", false);
      return undefined;
    }
    const chunks = [];
    let size = 0, isKept = true;
    const stop = (keep) => {
      isKept = keep;
      if (recorder.state !== "inactive") recorder.stop();
    };
    const started = performance.now();
    const ticker = setInterval(() => {
      drawCamera();
      if (performance.now() - started >= CAMERA.maxMs) stop(true);
    }, 250);
    recorder.addEventListener("dataavailable", (event) => {
      if (!event.data.size) return;
      chunks.push(event.data);
      size += event.data.size;
      if (size > LIMITS.fileBytes * 0.95) stop(true);
    });
    recorder.addEventListener("stop", () => {
      clearInterval(ticker);
      voice?.getTracks().forEach((track) => track.stop());
      const mimeType = (recorder.mimeType || type || "video/webm").split(";")[0];
      if (isKept && chunks.length) addToTray(part, [new File(chunks, `video-${stamp()}.${mimeType.endsWith("mp4") ? "mp4" : "webm"}`, { type: mimeType })]);
      if (isCamera(id)) closeCamera();
    }, { once: true });
    camera = { ...camera, recorder: { started, stop } };
    recorder.start(1000);
    drawCamera();
    return undefined;
  }

  // ---------- the tray: files waiting to be sent ----------

  /** Adds files to part's tray, each with a preview. */
  function addToTray(part, files) {
    const tray = trays.get(part) ?? [];
    for (const file of files) tray.push({ file, url: /^(image|video|audio)\//.test(file.type) ? URL.createObjectURL(file) : "" });
    if (tray.length) trays.set(part, tray); // a tray means files wait: none without one, or Send drops the words
    if (chat?.part === part) {
      showChatError(failureOf(part));
      drawChat();
    }
  }

  function dropFromTray(part, item) {
    const tray = (trays.get(part) ?? []).filter((kept) => kept !== item);
    if (item.url) URL.revokeObjectURL(item.url);
    if (tray.length) trays.set(part, tray);
    else trays.delete(part);
    if (!tray.length) {
      const kept = failures.get(part);
      if (kept?.isFilesBack && isPartEmpty(part)) endFailure(part, { card: kept.card, record: kept });
    }
    drawChat();
  }

  /** A picture or a video's first frame for the tray, from url: always a blob: URL the shell made of the owner's own
   *  file (addToTray). */
  function preview(tag, url) {
    const media = document.createElement(tag);
    media.muted = media.playsInline = true; // a video's thumbnail: its first frame, silent and in place
    media.preload = "metadata";
    media.src = url;
    return media;
  }

  /** The open part's tray: a thumbnail per file (the picture, a still of the video, else its kind) and its remove button.
   *  Dirty-checked so unrelated chat events never flicker or re-decode previews. */
  function drawTray() {
    const tray = trays.get(chat.part) ?? [];
    const sig = tray.map((item) => item.url || `${item.file.name}:${item.file.size}`).join("|");
    if (lastTrayPart === chat.part && lastTraySig === sig) return;
    lastTrayPart = chat.part;
    lastTraySig = sig;
    controls.chatTray.hidden = tray.length === 0;
    controls.chatTray.replaceChildren(...tray.map((item) => {
      const kind = ["image", "video", "audio"].find((known) => item.file.type.startsWith(`${known}/`)) ?? "file";
      const thumb = element("span", `thumb ${kind}`, item.url && (kind === "image" || kind === "video") ? preview(kind === "image" ? "img" : "video", item.url)
        : (item.file.name.split(".").pop() || "file").slice(0, 5));
      const drop = element("button", "drop", "×");
      drop.ariaLabel = `Remove ${item.file.name}`;
      drop.addEventListener("click", () => dropFromTray(chat.part, item));
      return element("li", "", thumb, element("span", "name", item.file.name), drop);
    }));
  }

  /** A line left the tab's log: the picture the tab kept for it (a blob: URL of a photo it sent) is freed. */
  function forgetPicture(id) {
    const url = localMedia.get(id);
    if (!url) return;
    URL.revokeObjectURL(url);
    localMedia.delete(id);
  }

  /** Media URL for a message id or local selection key: strictly a shell-created blob: URL or this board's numeric /media/{id}. */
  function mediaURL(id) {
    if (localMedia.has(id)) return localMedia.get(id);
    if (Number.isSafeInteger(id) && id > 0) return `${base}/media/${id}`;
    return "";
  }

  /** Assigns a checked shell media URL (blob: or this board's /media/<positive-int>) to an image element. */
  function applyMediaSrc(img, url) {
    const isMedia = url.startsWith(`${base}/media/`) && /^[1-9]\d*$/.test(url.slice(base.length + 7));
    if (!url || (!url.startsWith("blob:") && !isMedia)) return false;
    img.src = url;
    return true;
  }

  /** Whether part's reply bar answers a marked area: its selection (C3 has it or not yet), or a reply that is a Magic
   *  Pencil selection (a command C3 refused comes back still answering its area). */
  const answersArea = (part) => selected?.part === part || logById.get(answering(part))?.op === "pencil";

  /** The reply bar's picture: the open selection's crop (not once its upload failed), else what C3 stored for the line
   *  it answers. */
  function replyThumbURL() {
    if (selected && selected.part === chat?.part) {
      const crop = crops.get(selected.key);
      if (crop) return cropOutcomes.get(selected.key) === "failed" ? "" : crop.url;
      return selected.id && logById.get(selected.id)?.has_media ? mediaURL(selected.id) : "";
    }
    const answered = answering(chat?.part);
    return answered && (localMedia.has(answered) || logById.get(answered)?.has_media) ? mediaURL(answered) : "";
  }

  /** A selection's crop as C3 stored it, with a caption under it saying the page drew it (a phone shows no hover
   *  title). */
  function cropThumb(id) {
    const img = mediaThumb(id, "The marked area, as the page drew it", CROP_CAPTION);
    if (!img) return null;
    img.title = CROP_CAPTION;
    return element("figure", "chat-crop", img, element("figcaption", "", CROP_CAPTION));
  }

  function mediaThumb(id, alt, caption = "") {
    const url = mediaURL(id);
    if (!url) return null;
    const img = document.createElement("img");
    img.classList.add("chat-media");
    img.loading = "lazy";
    img.decoding = "async";
    img.alt = alt;
    if (!applyMediaSrc(img, url)) return null;
    img.addEventListener("click", () => openLightbox(url, caption));
    return img;
  }

  function openLightbox(url, caption = "") {
    if (!applyMediaSrc(controls.lightboxImg, url)) return;
    controls.lightboxCaption.textContent = caption;
    controls.lightboxCaption.hidden = !caption;
    controls.lightbox.hidden = false;
    controls.lightboxClose.focus();
  }

  function closeLightbox() {
    controls.lightbox.hidden = true;
  }

  // ---------- the chat sheet ----------

  /** Opens (or refreshes) the sheet on part. options are the page's, checked by readChat, unless isOwners (C3's own: the
   *  panel, the toolbar, the pencil); null keeps what the page gave last. A chat that opens marks where its unread replies
   *  begin, and the mark stays put while it is open. A recording keeps its own part on screen. The command bar is C3's:
   *  the page can switch or shut it, never retitle it or reword its line. Only a chat the owner opened takes the keyboard
   *  (isFocused), so keys typed into the page never land in C3's box. While the mic records, the page can't open, switch,
   *  shut or redraw the sheet: a docked recording stays in view, its buttons never wait on a change the page made then, so
   *  Cancel and the mic take the owner's first press. A sheet the owner opens puts down a tool that is out (its layer
   *  would lie over the sheet). Returns the rule refusing it, or "". */
  function openChat(part, options, { isOwners = false, isFocused = isOwners, isCommand = false } = {}) {
    if (!state) return "offline";
    if (recording && (part !== recording.part || !isOwners)) return "recording"; // nor open, switch or redraw a sheet while it records
    const isNew = chat?.part !== part;
    if (isOwners && drawing && !drawing.isDrawn) stopPencil();
    if (!isNew && chat.isCommand && !isOwners) return ""; // the page's title, line and quote never reach the command bar
    const prev = !isOwners && isNew ? chat?.part : null;
    const shape = isNew ? "" : sheetShape();
    const fields = options ?? (isNew ? { title: "", ask: "", choices: [] } : chat);
    const quote = options?.quote ? quoteText(options.quote) : "";
    chat = { part, title: fields.title, ask: fields.ask, choices: fields.choices, unreadFrom: isNew ? firstUnread(part) : chat.unreadFrom,
      isCommand: isNew ? isCommand : chat.isCommand, isExpanded: isNew ? false : chat.isExpanded };
    if (fields.title) chatTitles.set(part, fields.title);
    if (quote) quotes.set(part, quote);
    const isReshaped = !isNew && sheetShape() !== shape;
    if (isNew) {
      shownRows = 0;
      renderedChatPart = null;
      renderedRows.clear();
      controls.chatText.value = drafts.get(part) ?? "";
      // A fresh command bar starts clean; otherwise the part's kept failure or its card's line, as the card steps aside.
      showChatError(isCommand ? "" : failureOf(part));
      controls.chat.hidden = false;
      // drawNarration's rule: never over its own part's sheet (which says it now), and back over any other part's.
      if (narration) controls.narration.hidden = narration.part === part;
      if (isFrameReady) toFrame({ c3: "chat", chat: { part } });
      notifyHiddenFailure(prev);
    }
    // The sheet and its mic just appeared, or the page moved its buttons, at a moment the page may have chosen.
    if (isNew || isReshaped) settleSheet(isNew);
    if (isNew) watchReading();
    drawVoice();
    drawChat();
    if (isNew && isFocused && !isTouch() && !state.closed) controls.chatText.focus(); // on a keyboard, straight to typing
    else if (isNew) controls.chatTitle.focus(); // on touch no keyboard pops up, and a page-opened sheet types nothing: the shell holds the focus
    return "";
  }

  /** What the open sheet shows above its thread, which the page sets: a change moves the buttons under it. */
  const sheetShape = () => JSON.stringify([titleOf(chat.part), chat.ask, chat.choices, quotes.get(chat.part) ?? ""]);

  /** A quote as the sheet shows it and C3 sends it: its lines without the blank ones, so none can push another out of the
   *  owner's sight; "" when nothing is left. */
  const quoteText = (quote) => quote.split(/[\n\r\v\f\u0085\u2028\u2029]/).filter((line) => !isBlankLine(line)).join("\n");
  /** A line that shows nothing: spaces, and characters that draw nothing (as C3's Go side drops them), only. */
  const isBlankLine = (line) => !line.replace(/[\p{Cf}\p{Default_Ignorable_Code_Point}\p{Variation_Selector}\u2800\u{1D159}]/gu, "").trim();

  /** Shuts the sheet, except while it records (the recording's part stays on screen). Returns the rule refusing it, or "". */
  function closeChat() {
    if (!chat) return "";
    if (recording) return "recording";
    chat = null;
    renderedChatPart = null;
    renderedRows.clear();
    controls.chat.hidden = true;
    if (drawing?.isDrawn) stopPencil(); // the selection's shape goes with its chat; the selection stays in the thread
    selected = null;
    releaseKeys();
    if (narration) controls.narration.hidden = false;
    watchReading();
    if (isFrameReady) toFrame({ c3: "chat", chat: { part: null } });
    drawVoice();
    return "";
  }

  /** Shuts the sheet at the owner's own settled act (× or Escape): ends the part's kept failure once nothing waits there. */
  function closeByOwner(isSettled = true) {
    const part = chat?.part;
    const isEmpty = part && isPartEmpty(part);
    if (!part || closeChat()) return;
    if (isSettled && isEmpty) {
      failures.delete(part);
      if (notSentCard(part)) drawNarration();
    }
  }

  /** An unread reply in the panel: the page brings its part into view (c3.on("reveal")) and its chat opens. */
  function openFromPanel(part) {
    controls.panel.hidePopover?.();
    if (isFrameReady) toFrame({ c3: "reveal", reveal: { part } });
    const problem = openChat(part, null, { isOwners: true });
    if (problem === "recording") notify("Stop recording first.", false);
    else if (problem) notify("C3 is offline or signed out — tap Download audio in the panel to keep it.", false);
  }

  /** A chat request from the page: the part (null closes; never the board-level chat) and its strings, each a string or absent, clipped to fit; up to
   *  CHAT.choices quick answers, each one C3 takes as a tap. Null if any field is malformed. */
  function readChat({ value, title, ask, choices = [], quote }) {
    const isText = (text) => text === undefined || text === null || typeof text === "string";
    const isChoice = (choice) => typeof choice === "string" && choice.trim() !== "" && new TextEncoder().encode(choice).length <= LIMITS.valueBytes;
    if (!(value === null || typeof value === "string" && PART.test(value) && value !== GENERAL) || ![title, ask, quote].every(isText)) return null;
    if (!Array.isArray(choices) || choices.length > CHAT.choices || !choices.every(isChoice)) return null;
    return { part: value, title: clip(title ?? "", CHAT.titleRunes), ask: clip(ask ?? "", CHAT.askRunes), choices: [...choices],
      quote: clip(quote ?? "", LIMITS.quoteRunes) };
  }

  function showChatError(text) {
    controls.chatError.textContent = text;
    controls.chatError.hidden = !text;
  }

  /** Reconciles #chat-lines children in place so unchanged message rows (and their decoded images) are never detached. */
  function syncChatLines(nodes) {
    const parent = controls.chatLines;
    const keep = new Set(nodes);
    for (const child of [...parent.children]) {
      if (!keep.has(child)) child.remove();
    }
    for (let i = 0; i < nodes.length; i++) {
      const want = nodes[i];
      const cur = parent.children[i];
      if (cur !== want) parent.insertBefore(want, cur ?? null);
    }
  }

  /** Updates a single message row in place (e.g. when SSE event: media arrives) without rebuilding the chat. */
  function patchChatRow(id) {
    if (!chat || !state) return;
    const entry = logById.get(id);
    if (!entry || entry.part !== chat.part) return;
    const folded = { edits: outEditsById, statuses: inStatusById, reactions: reactionsByRef, approved: approvedRefs, logged: logById };
    const lines = state.log.filter((item) => item.part === chat.part && THREAD_OPS.has(item.op));
    const latestReply = lines.findLast(isReply)?.id;
    let patched = false;
    const replaceRow = (targetId) => {
      const cached = renderedRows.get(`msg:${targetId}`);
      const target = logById.get(targetId);
      if (!cached || !target || target.part !== chat.part) return;
      const index = lines.findIndex((item) => item.id === targetId);
      if (index < 0) return;
      const fresh = rowOf(target, folded, latestReply);
      if (fresh.classList.contains("msg")) answerable(fresh, target, lines[index - 1]);
      const sig = rowSignature(target, folded, latestReply, lines[index - 1]);
      cached.node.replaceWith(fresh);
      renderedRows.set(`msg:${targetId}`, { sig, node: fresh });
      patched = true;
    };
    replaceRow(id);
    if (entry.op === "pencil") {
      for (const item of lines) {
        if (item.ref === id && REPLY_OPS.has(item.op)) replaceRow(item.id);
      }
    }
    if (!patched) return;
    return controls.chat.dataset.mode === "thread"; // the thread shows: the row's new size moves what is around it
  }

  /** Draws the open sheet from the log: the page's title, line and quick answers, the thread, the composer. */
  function drawChat() {
    if (!chat || !state) return;
    const { part } = chat;
    const pending = pendingActs.get(part);
    controls.chat.dataset.mode = chat.isCommand && !chat.isExpanded ? "command" : "thread";
    // A part's command bar is C3's: its title says what the bar answers, never the page's text (General keeps its own).
    controls.chatTitle.textContent = chat.isCommand && part !== GENERAL ? (answersArea(part) ? "Change the marked area" : "Change the page") : titleOf(part);
    controls.chatAsk.textContent = chat.ask;
    controls.chatAsk.hidden = !chat.ask;
    controls.chatChoices.replaceChildren(...chat.choices.map((choice) => {
      const button = element("button", "", choice);
      button.disabled = state.closed || Boolean(pending) || sendingTrays.has(part);
      pressKeys.set(button, `choice:${choice}`);
      button.addEventListener("click", () => choose(part, choice));
      return button;
    }));
    controls.chatChoices.hidden = chat.choices.length === 0;
    const scroller = controls.chatScroll;
    const prevHeight = scroller.scrollHeight;
    const isNearBottom = prevHeight - scroller.scrollTop - scroller.clientHeight <= CHAT.followPx;
    const rows = threadRows(part);
    const listNodes = rows.length ? rows : [element("li", "empty", part === GENERAL ? "Talk to the agent about anything here." : "Type, or tap the mic to talk.")];
    syncChatLines(listNodes);
    const unreadLine = shownRows === 0 && controls.chatLines.querySelector(".unread-line");
    if (unreadLine) controls.chatScroll.scrollTop = unreadLine.offsetTop - 8; // opens where the owner stopped reading
    else if ((rows.length > shownRows || scroller.scrollHeight > prevHeight) && (isNearBottom || shownRows === 0)) scrollChat();
    else if (rows.length > shownRows) controls.chatNew.hidden = false;
    shownRows = rows.length;
    drawTypingIndicator();
    drawTray();
    drawComposer();
  }

  function scrollChat() {
    controls.chatScroll.scrollTop = controls.chatScroll.scrollHeight;
    controls.chatNew.hidden = true;
  }

  /** The quote that goes with the next comment, whole: the page gave it, so it says so, and when it is taller than its
   *  box the label says it scrolls, so no line rides the owner's words out of sight. Never in the command bar, which
   *  sends none, nor while the mic records: a voice note takes no quote, which waits for the part's next ordinary
   *  comment. The one place that decides the quote row (drawComposer calls it). */
  function drawQuote() {
    const quote = chat.isCommand || recording ? "" : quotes.get(chat.part) ?? "";
    const wasText = controls.chatQuote.textContent;
    controls.chatQuote.textContent = quote;
    controls.chatQuoteRow.hidden = !quote;
    if (quote !== wasText) controls.chatQuote.scrollTop = 0;
    const isClipped = Boolean(quote) && controls.chatQuote.scrollHeight > controls.chatQuote.clientHeight + 1;
    const lines = quote.split("\n").length;
    controls.chatQuoteRow.dataset.mode = isClipped ? "clipped" : "whole";
    controls.chatQuoteLabel.textContent = isClipped ? `Quote from the page · ${lines} lines, scroll to read it all` : "Quote from the page";
  }

  /** As in Telegram: the paperclip picks a file, an empty box has the mic, text turns it into Send, and the reply bar shows the
   *  message the owner answers (with crop thumbnail + Redraw for Magic Pencil); while recording, the box gives way to Cancel,
   *  the time and the wave, and the mic sends. */
  function drawComposer() {
    drawQuote();
    const hasText = controls.chatText.value.trim() !== "" || trays.has(chat.part);
    const isRecording = Boolean(recording);
    const wasMicHidden = controls.chatMic.hidden;
    controls.chatText.hidden = isRecording;
    controls.chatRecorder.hidden = !isRecording;
    controls.chatSend.hidden = isRecording || !hasText || state.closed;
    controls.chatMic.hidden = !isRecording && (hasText || state.closed);
    if (wasMicHidden && !controls.chatMic.hidden) settleMic(controls.chatMic);
    controls.chatMic.disabled = recording ? recording.isOpening : isClosing;
    controls.chatMic.ariaPressed = String(isRecording);
    controls.chatSend.disabled = controls.chatAttach.disabled = controls.chatCamera.disabled = pendingActs.has(chat.part) || sendingTrays.has(chat.part);
    controls.chatAttach.hidden = controls.chatCamera.hidden = isRecording || state.closed;
    const isPendingSelection = selected?.part === chat.part;
    // From the stroke on the bar is the selection's: a Reply picked before it was marked doesn't show while C3 has yet to
    // answer its POST (what a command then answers is the selection's, once C3 has it).
    const answered = isPendingSelection && !selected.id ? undefined : answering(chat.part);
    const replyLine = answered ? (firstLineOf(answered) || (isPendingSelection ? selected.summary : "")) : (isPendingSelection ? selected.summary : "");
    controls.chatReplyText.textContent = replyLine;
    const thumbUrl = replyThumbURL();
    const hasThumb = Boolean(thumbUrl) && applyMediaSrc(controls.chatReplyThumb, thumbUrl);
    controls.chatReplyThumb.hidden = !hasThumb;
    controls.chatRedraw.hidden = !(isPendingSelection || drawing?.isDrawn) || state.closed || isRecording;
    // Every part of a recording answers what the bar showed when it started (record() takes the reply and the selection
    // then), so × can't drop either while the mic is on; its box stays, so nothing in the bar moves as it goes and comes.
    controls.chatDropReply.hidden = isRecording;
    controls.chatReplyRow.hidden = !controls.chatReplyText.textContent || state.closed;
    controls.chatText.disabled = state.closed;
    controls.chatText.placeholder = state.closed ? "This board is read-only." : chat.isCommand && chat.ask ? chat.ask
      : chat.part === GENERAL ? "Message the agent" : "Message";
    controls.chatClose.disabled = isRecording;
  }

  function rowSignature(entry, folded, latestReply, previous) {
    const edit = folded.edits.get(entry.id) ?? "";
    const status = folded.statuses.get(entry.id);
    const react = folded.reactions.get(entry.id) ?? "";
    const approved = folded.approved.has(entry.id) ? 1 : 0;
    const isApp = approving.has(entry.id) ? 1 : 0;
    const isLatest = entry.id === latestReply ? 1 : 0;
    const speech = speechState?.id === entry.id ? speechState.state : "";
    const media = localMedia.get(entry.id) ?? (entry.has_media ? entry.media_mime || "1" : "");
    const prevId = previous?.id ?? 0;
    const isUnfolded = unfolded.has(entry.id) ? 1 : 0; // a line unfolded while it was sending lands unfolded
    const quoted = answeredBy(entry, previous); // the line it quotes may be edited, heard or leave the log
    const quotedEntry = quoted ? logById.get(quoted) : null;
    const quotedCrop = entry.dir === "in" && REPLY_OPS.has(entry.op) && quotedEntry?.op === "pencil" && quotedEntry.has_media ? 1 : 0;
    return `${entry.op}|${entry.text ?? ""}|${edit}|${status?.status ?? entry.status ?? ""}|${status?.text ?? ""}|${react}|${approved}|${isApp}|${isLatest}|${speech}|${media}|${state.closed ? 1 : 0}|${prevId}|${isUnfolded}|${quoted ? firstLineOf(quoted) : ""}|${quotedCrop}`;
  }

  /** The open part's rows: its lines from the log (edits, statuses and reactions folded in), the owner's recordings C3 hasn't
   *  logged yet, and the owner's comment or quick answer on its way. Reuses unchanged DOM nodes by key. */
  function threadRows(part) {
    if (renderedChatPart !== part) {
      renderedChatPart = part;
      renderedRows.clear();
    }
    const folded = { edits: outEditsById, statuses: inStatusById, reactions: reactionsByRef, approved: approvedRefs, logged: logById };
    const lines = state.log.filter((entry) => entry.part === part && THREAD_OPS.has(entry.op));
    const latestReply = lines.findLast(isReply)?.id;
    const activeKeys = new Set();
    const rows = lines.flatMap((entry, index) => {
      const key = `msg:${entry.id}`;
      activeKeys.add(key);
      const sig = rowSignature(entry, folded, latestReply, lines[index - 1]);
      let cached = renderedRows.get(key);
      let row;
      if (cached && cached.sig === sig) {
        row = cached.node;
      } else {
        row = rowOf(entry, folded, latestReply);
        if (row.classList.contains("msg")) answerable(row, entry, lines[index - 1]);
        renderedRows.set(key, { sig, node: row });
      }
      if (entry.id === chat.unreadFrom) {
        const uKey = `unread:${entry.id}`;
        activeKeys.add(uKey);
        const uCached = renderedRows.get(uKey);
        if (uCached) return [uCached.node, row];
        const pair = entry.id === chat.unreadFrom ? [element("li", "unread-line", "Unread"), row] : [row];
        renderedRows.set(uKey, { sig: "unread", node: pair[0] });
        return pair;
      }
      return [row];
    });
    for (const voice of uploads.values()) {
      const targetPart = effectiveVoicePart(voice);
      if ((voice.part === part || targetPart === part) && !(voice.id && folded.logged.has(voice.id))) {
        const key = `voice:${voice.key}`;
        activeKeys.add(key);
        const sig = `${voice.status}|${voice.error ?? ""}|${voice.httpStatus ?? 0}|${voice.attempt ?? 0}|${voice.blob ? 1 : 0}|${state.closed ? 1 : 0}|${targetPart}`;
        const cached = renderedRows.get(key);
        if (cached && cached.sig === sig) rows.push(cached.node);
        else {
          const node = voiceRow({ ...voice, upload: voice }, folded);
          renderedRows.set(key, { sig, node });
          rows.push(node);
        }
      }
    }
    for (const big of bigFiles.values()) {
      if (effectiveVoicePart(big) === part && !folded.logged.has(big.messageID)) rows.push(big.row ??= bigRow(big));
    }
    const pending = pendingActs.get(part);
    if (pending && !(pending.id && folded.logged.has(pending.id))) {
      const key = `pending:${pending.key}`;
      activeKeys.add(key);
      const pendingRefEntry = pending.ref ? logById.get(pending.ref) : null;
      const pendingCrop = pendingRefEntry?.op === "pencil" && pendingRefEntry.has_media ? 1 : 0;
      const sig = `${pending.key}|${pending.ref ?? 0}|${pendingCrop}|${pending.text ?? ""}|${pending.file?.name ?? ""}|${pending.url ?? ""}|${unfolded.has(pending.id ?? pending.key) ? 1 : 0}`;
      const cached = renderedRows.get(key);
      if (cached && cached.sig === sig) {
        rows.push(cached.node);
      } else {
        const sent = pending.progress === undefined ? "" : ` ${Math.round(pending.progress * 100)}%`;
        const progressNode = document.createTextNode(`sending…${sent}`);
        pendingProgressNodes.set(part, progressNode);
        if (pending.url) localMedia.set(pending.key, pending.url);
        const node = element("li", "msg mine", pending.ref && quoteHeader(pending.ref), pendingCrop && cropThumb(pending.ref), pending.file && fileLabel(pending.file),
          pending.text && foldedBody(pending.text, pending.id ?? pending.key), pending.url && mediaThumb(pending.key, "Photo"), element("div", "meta", progressNode));
        renderedRows.set(key, { sig, node });
        rows.push(node);
      }
    } else {
      pendingProgressNodes.delete(part);
    }
    for (const key of renderedRows.keys()) {
      if (!activeKeys.has(key)) renderedRows.delete(key);
    }
    return rows;
  }

  function rowOf(entry, folded, latestReply) {
    if (entry.op === "message") return replyRow(entry, folded, entry.id === latestReply);
    if (entry.op === "voice") return voiceRow(entry, folded);
    if (entry.op === "approve") { // the message as it read when approved, never a later edit
      const approved = state.log.findLast((line) => line.seq < entry.seq && line.dir === "out" && line.id === entry.ref && (line.op === "message" || line.op === "edit"));
      const proposal = proposalOf(approved?.text ?? "");
      const what = proposal ? `“${proposal.label}”` : "the agent's answer";
      return element("li", "note", entry.from_page ? `Sent by the page: approved ${what}.` : `You approved ${what}.`);
    }
    if (entry.op === "page") return element("li", "note", "The agent updated the page.");
    if (entry.op === "voice_ended") return element("li", "note", entry.text);
    if (entry.op === "pencil") return element("li", "msg mine", element("span", "label", "Magic Pencil"),
      entry.has_media && cropThumb(entry.id), // only once C3 has it: the agent got it with the command
      element("div", "body", entry.text.replace(/^Magic Pencil: /, "")), meta(entry));
    if (entry.op === "file") return element("li", "msg mine", fileLabel(entry), entry.text && foldedBody(entry.text, entry.id),
      (entry.has_media || localMedia.has(entry.id)) && mediaThumb(entry.id, "Photo"), meta(entry));
    if (entry.from_page) return element("li", "msg page", element("span", "label", "Sent by the page"), element("div", "body", entry.text), meta(entry));
    return element("li", "msg mine", foldedBody(entry.text, entry.id), meta(entry)); // the owner's comment or quick answer
  }

  /** A long text's first two lines, the middle and its last line, cut as the web chat cuts a voice note's transcript (its
   *  own lines when it has four or more, else about FOLD.lineChars each at a space); null when it is short. */
  function foldParts(text) {
    if (text.length <= FOLD.thresholdChars) return null;
    const lines = text.replace(/\r\n?/g, "\n").split("\n");
    if (lines.length >= 4) return { head: lines.slice(0, 2).join("\n"), middle: lines.slice(2, -1).join("\n"), tail: lines.at(-1) };
    let headEnd = text.lastIndexOf(" ", FOLD.lineChars * 2);
    if (headEnd < FOLD.lineChars) headEnd = FOLD.lineChars * 2;
    let tailStart = text.indexOf(" ", text.length - FOLD.lineChars);
    if (tailStart <= headEnd) tailStart = text.length - FOLD.lineChars;
    return { head: text.slice(0, headEnd).trimEnd(), middle: text.slice(headEnd, tailStart).trim(), tail: text.slice(tailStart).trimStart() };
  }

  /** The body of an owner's line: its text, or for a long one its head, the ✂ ⋯ ✂ button and its tail, the middle hidden
   *  until a tap unfolds it in place (another folds it again). The line with message id stays unfolded across redraws. */
  function foldedBody(text, id) {
    const parts = foldParts(text);
    if (!parts || !parts.middle) return element("div", "body", text);
    const middle = element("div", "", parts.middle);
    const toggle = element("button", "fold", "✂ ⋯ ✂");
    toggle.ariaControlsElements = [middle];
    const show = (isOpen) => {
      middle.hidden = !isOpen;
      toggle.ariaExpanded = String(isOpen);
      toggle.ariaLabel = isOpen ? "Fold the message" : "Show the whole message";
    };
    show(unfolded.has(id));
    toggle.addEventListener("click", () => {
      const isOpening = middle.hidden;
      if (isOpening && id) unfolded.add(id);
      else unfolded.delete(id);
      show(isOpening);
      middle.classList.toggle("fresh", isOpening); // fades in on the tap, never on a redraw
    });
    return element("div", "body", element("div", "", parts.head), toggle, middle, element("div", "", parts.tail));
  }

  /** The agent's reply: its text as it now reads, its reactions, its time and a play button; a proposal, while it is the
   *  agent's latest word here and not yet approved, carries its Approve button. */
  function replyRow(entry, folded, isLatest) {
    const text = folded.edits.get(entry.id) ?? entry.text;
    const proposal = proposalOf(text);
    const row = element("li", "msg", element("div", "body", proposal ? proposal.body : text),
      folded.reactions.has(entry.id) && element("div", "", folded.reactions.get(entry.id)));
    if (proposal && isLatest && !folded.approved.has(entry.id) && !state.closed) {
      const apply = element("button", "apply", approving.has(entry.id) ? "Approving…" : proposal.label);
      apply.disabled = approving.has(entry.id);
      pressKeys.set(apply, `apply:${entry.id}`);
      apply.addEventListener("click", () => approveReply(entry.id));
      row.append(apply);
    }
    row.append(meta(entry, playButton(entry.id), folded.edits.has(entry.id) && "edited"));
    return row;
  }

  /** The owner's voice note: where the upload is, then C3's status, then the transcript fading in where the status was.
   *  A kept not-sent note always offers Resend and Download (plus Discard) so a recording is never lost. */
  function voiceRow(entry, folded) {
    const settled = entry.upload ? null : folded.statuses.get(entry.id);
    const status = entry.upload?.status ?? settled?.status ?? entry.status ?? "transcribing";
    const text = status === "heard" ? settled.text : status === "not_sent"
      ? `Not sent: ${voiceReasonText(entry.upload)}. ${voiceNextStep(entry.upload)}` : VOICE_STATES[status] ?? VOICE_STATES.transcribing;
    const body = status === "heard" ? foldedBody(text, entry.id) : element("div", "body state", text);
    const key = entry.upload?.key ?? entry.id;
    if (voiceShown.has(key) && voiceShown.get(key) !== status) body.classList.add("fresh");
    voiceShown.set(key, status);
    let actions = null;
    if (status === "not_sent" && entry.upload?.blob) {
      const resend = element("button", "voice-action voice-resend", "Resend");
      resend.disabled = Boolean(state?.closed);
      pressKeys.set(resend, `voice-resend:${entry.upload.key}`);
      resend.addEventListener("click", () => resendVoice(entry.upload.key));
      const download = element("button", "voice-action voice-download", "Download");
      pressKeys.set(download, `voice-download:${entry.upload.key}`);
      download.addEventListener("click", () => downloadVoice(entry.upload.key));
      const discard = element("button", "voice-action voice-discard", "Discard");
      pressKeys.set(discard, `voice-discard:${entry.upload.key}`);
      discard.addEventListener("click", () => discardVoice(entry.upload.key));
      actions = element("div", "voice-actions", resend, download, discard);
    }
    return element("li", "msg mine", element("span", "label", entry.segment ? `🎤 Part ${entry.segment}` : "🎤 Voice note"), body, actions, meta(entry));
  }

  /** A file's line in its row, as text: 📎, its name and its size. */
  const fileLabel = ({ name: fileName, size }) => element("span", "label",
    `📎 ${fileName} · ${size < 1 << 20 ? `${Math.ceil(size / 1024)} KB` : `${(size / (1 << 20)).toFixed(1)} MB`}`);

  /** A message's row takes the owner's reply (its Reply button on a mouse; a swipe on touch, onRowPress) and,
   *  when it answers another message, opens with that message's first line: an owner's reply always, the agent's answer only
   *  when it answers something other than the line right before it. */
  function answerable(row, entry, previous) {
    rowIds.set(row, entry.id);
    const answered = answeredBy(entry, previous);
    const answeredEntry = answered ? logById.get(answered) : null;
    const refCrop = entry.dir === "in" && REPLY_OPS.has(entry.op) && answeredEntry?.op === "pencil" && answeredEntry.has_media ? cropThumb(answered) : null;
    const header = answered && quoteHeader(answered);
    if (refCrop) row.prepend(refCrop);
    if (header) row.prepend(header);
    const reply = element("button", "reply", "Reply");
    reply.addEventListener("click", () => replyTo(entry.id));
    row.append(reply);
  }

  /** The message whose first line opens entry's row, if any (see answerable). */
  function answeredBy(entry, previous) {
    return entry.dir === "in" ? REPLY_OPS.has(entry.op) && entry.ref : entry.reply_to !== previous?.id && entry.reply_to;
  }

  /** The one-line quote of message id over a row that answers it; a tap scrolls the thread to that message and flashes it. */
  function quoteHeader(id) {
    const text = firstLineOf(id);
    if (!text) return null;
    const header = element("button", "quoted", text);
    header.addEventListener("click", () => {
      const row = [...controls.chatLines.children].find((item) => rowIds.get(item) === id);
      row?.scrollIntoView({ block: "center" });
      row?.classList.remove("flash");
      requestAnimationFrame(() => row?.classList.add("flash"));
    });
    return header;
  }

  /** Message id's first line as its row reads, or "" once the log no longer holds it. */
  function firstLineOf(id) {
    const entry = logById.get(id);
    if (!entry) return "";
    if (entry.op === "message") return snippetOf(entry);
    if (entry.op === "file") return `📎 ${entry.name}`;
    const status = inStatusById.get(id);
    const heard = status?.status === "heard" ? status.text : undefined;
    return (entry.op === "voice" ? heard ?? "🎤 Voice note" : entry.text).trim().split("\n")[0];
  }

  /** The owner picked message id to answer: the reply bar shows it until a comment, voice note or file goes with it. While
   *  the mic records, every part of the recording answers what the bar showed when it started (as × is hidden then), and
   *  while a marked area is open on the part the next command answers that: either way a pick is refused with a hint,
   *  not taken silently (dropping the area for it could throw away what the owner just drew). */
  function replyTo(id) {
    if (!chat || state.closed) return;
    if (recording) return notify("To answer a message, send or cancel the recording first.", false);
    if (selected?.part === chat.part) return notify("To answer a message, drop the marked area first.", false);
    replies.set(chat.part, id);
    drawChat(); // a command bar's title follows what it now answers
    if (!isTouch()) controls.chatText.focus();
  }

  /** The message the owner answers on part, trusting an active selection's id even before SSE echoes it into the log,
   *  and otherwise keeping only ids the log still holds. */
  function answering(part) {
    if (selected?.part === part && selected.id) return selected.id;
    const ref = replies.get(part);
    if (ref && !logById.has(ref)) replies.delete(part);
    return replies.get(part);
  }

  /** A finger on a message, moved REPLY.swipePx to the right, picks it to answer; a long press stays the browser's (text
   *  selection). */
  function onRowPress(event) {
    const id = rowIds.get(event.target.closest(".msg"));
    if (!id || !event.isTrusted || event.pointerType === "mouse") return;
    const start = { x: event.clientX, y: event.clientY }, done = new AbortController();
    addEventListener("pointermove", (moved) => {
      const [dx, dy] = [moved.clientX - start.x, moved.clientY - start.y];
      if (dx >= REPLY.swipePx && Math.abs(dy) < dx) {
        done.abort();
        replyTo(id);
      }
    }, { signal: done.signal });
    for (const end of ["pointerup", "pointercancel"]) addEventListener(end, () => done.abort(), { signal: done.signal });
  }

  /** A row's foot: what the caller adds, then the time. */
  function meta(entry, ...extras) {
    const at = new Date(entry.at ?? Date.now());
    return element("div", "meta", ...extras, element("span", "", at.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })));
  }

  /** A reply's play button, drawn by CSS as Telegram draws a voice note's: a filled disc whose triangle reads it aloud, a
   *  spinner while C3 makes the audio, a pause sign while it plays (a tap stops it). */
  function playButton(id) {
    const phase = speechState?.id === id && ["loading", "playing"].includes(speechState.state) ? speechState.state : "idle";
    const button = element("button", `round play ${phase}`);
    button.ariaLabel = { loading: "Preparing spoken reply", playing: "Stop spoken reply" }[phase] ?? "Play spoken reply";
    button.ariaBusy = String(phase === "loading");
    button.addEventListener("click", () => speakForPage(phase === "idle" ? id : null));
    return button;
  }

  /** An agent message's proposal: its text without the marker line, and its button's label; else null. */
  function proposalOf(text) {
    const match = PROPOSAL.exec(text.trimEnd());
    return match && match[1].trim() ? { body: text.trimEnd().slice(0, match.index).trimEnd(), label: match[1].trim() } : null;
  }

  /** The owner's comment, quick answer or file on part, shown as sending (pending: its text, the message it answers, a file's
   *  name and size, the "Not sent" card it ends) until its line is in the log; post() sends it. Returns C3's rule refusing
   *  it, or "". */
  async function deliver(part, pending, post) {
    const key = `sending:${++sendingKeys}`;
    pendingActs.set(part, { ...pending, key, at: new Date().toISOString() });
    if (chat?.part === part) showChatError(pending.ends || pending.file ? "" : failureOf(part));
    drawChat();
    if (chat?.part === part) scrollChat();
    const { value, error } = await post();
    // The owner's own words or files on the part went: what its card and kept line said is over, matched by identity.
    // A quick answer names only a prior tap failure, never the owner's own send failure or "Not sent" card.
    if (!error && pending.ends) endFailure(part, pending.ends);
    if (unfolded.delete(key) && value?.id) unfolded.add(value.id); // unfolded while sending: it stays open once it has its id
    if (pending.url) {
      if (!error && value?.id) localMedia.set(value.id, pending.url);
      localMedia.delete(key);
    }
    if (error || logById.has(value?.id)) pendingActs.delete(part); // its line may already be in
    else pendingActs.set(part, { ...pendingActs.get(part), id: value.id });
    drawChat();
    return error ?? "";
  }

  /** Send: the files in the tray (the box's text as the first one's caption), else the box's text as a comment. From
   *  the command bar the sheet steps aside at once and the narration follows the command. */
  async function sendText() {
    const part = chat.part, text = controls.chatText.value.trim();
    if (trays.has(part)) return sendTray(part, text);
    if (!text || state.closed || pendingActs.has(part) || sendingTrays.has(part)) return; // a tray on its way holds the part to its last file
    const isCommand = chat.isCommand;
    const quote = isCommand ? undefined : quotes.get(part), ref = answering(part), sel = holdSelection(part); // a command takes no page quote
    const ends = { card: notSentCard(part), record: failures.get(part) ?? null }; // taken, these words end it
    drafts.delete(part);
    if (!isCommand) quotes.delete(part); // it waits for the part's next ordinary comment
    replies.delete(part);
    controls.chatText.value = "";
    if (isCommand) sentCommand(part);
    else if (sel) spendSelection(part);
    let finalRef = ref, isSelectionLost = false;
    const error = await deliver(part, { text, ref, ends }, async () => {
      const resolved = await resolveSelectionRef(sel, ref);
      letGoSelection(sel);
      if (resolved.error) { // no command goes without its selection
        isSelectionLost = true;
        return tracked(part, isCommand, Promise.resolve({ error: resolved.error }));
      }
      finalRef = resolved.ref;
      return tracked(part, isCommand, postChecked({ op: "comment", part, text, ...(quote && { quote }), ...(finalRef && { ref: finalRef }) }));
    });
    if (!error) return;
    if (!isSelectionLost) return giveBack(part, { text, quote, ref: finalRef, isQuoteJudged: true }, error, isCommand, "Not sent", ends);
    giveBack(part, { text, quote, ref: null }, error, false, "Selection not sent", ends); // its bar doesn't come back: the selection is gone
    if (chat?.part === part) settleSheet(); // the words came back into the open sheet on the network's timing
  }

  /** An act's outcome, told to the narration first when it is a command. */
  async function tracked(part, isCommand, posted) {
    const result = await posted;
    if (isCommand) noteCommand(part, { id: result.value?.id, error: result.error });
    return result;
  }

  /** The tray's files, one act each, in order; each answers the reply bar's message. A caption too long for a file
   *  header goes first as a comment. Until the last file is through (or one is refused), nothing else the owner sends
   *  on the part goes: Send, Enter and its quick answers wait, so no words fall between the caption and the files. */
  async function sendTray(part, text) {
    if (state.closed || pendingActs.has(part) || sendingTrays.has(part)) return;
    sendingTrays.add(part);
    try {
      await sendTrayItems(part, text);
    } finally {
      sendingTrays.delete(part);
      drawChat();
    }
  }

  async function sendTrayItems(part, text) {
    const items = trays.get(part) ?? [], ref = answering(part), sel = holdSelection(part), isCommand = chat.isCommand;
    const ends = { card: notSentCard(part), record: failures.get(part) ?? null }; // the last file names it: it stops at a refused file, so the last one taken means all went
    trays.delete(part);
    drafts.delete(part);
    replies.delete(part);
    controls.chatText.value = "";
    if (isCommand) sentCommand(part);
    else if (sel) spendSelection(part);
    drawChat();
    const resolved = await resolveSelectionRef(sel, ref);
    letGoSelection(sel);
    if (resolved.error) { // no file goes as a command without its selection: the tray and the words wait
      trays.set(part, [...items, ...(trays.get(part) ?? [])]);
      if (isCommand) noteCommand(part, { error: resolved.error });
      giveBack(part, { text, ref: null, isFilesBack: true }, resolved.error, false, "Selection not sent", ends);
      if (chat?.part === part) settleSheet();
      return undefined;
    }
    const finalRef = resolved.ref;
    let caption = text;
    const giveBackFrom = (index, error) => {
      trays.set(part, [...items.slice(index), ...(trays.get(part) ?? [])]); // what didn't go waits in the tray again
      giveBack(part, { text: caption, ref: finalRef, isFilesBack: true }, error, isCommand, "Not sent", ends);
    };
    if (encodeURIComponent(caption).length > LIMITS.captionBytes) {
      const { error } = await tracked(part, isCommand, postChecked({ op: "comment", part, text: caption, ...(finalRef && { ref: finalRef }) }));
      if (error) return giveBackFrom(0, error);
      caption = "";
    }
    for (const [index, item] of items.entries()) {
      const { file } = item;
      if (file.size > LIMITS.fileBytes) { // nothing waits for it, and what goes wrong shows in its own row
        sendBig(part, item, caption, finalRef, isCommand, Boolean(sel));
        if (index === items.length - 1) endFailure(part, ends);
        caption = "";
        continue;
      }
      const isImage = Boolean(item.url && file.type.startsWith("image/"));
      const error = await deliver(part, { text: caption, ref: finalRef, file: { name: file.name, size: file.size }, ...(isImage && { url: item.url }),
        ...(index === items.length - 1 && { ends }) }, () => tracked(part, isCommand, postFile(part, file, caption, finalRef)));
      if (error) return giveBackFrom(index, error);
      // Keep image blob URLs cached in localMedia (set inside deliver) so the chat bubble renders instantaneously; revoke others.
      if (item.url && !isImage) URL.revokeObjectURL(item.url);
      caption = "";
    }
    return undefined;
  }

  /** An act C3 refused or never got: its text goes back into part's box ahead of whatever the owner typed since (and into
   *  the part's draft, so shutting the sheet keeps it), its quote and reply where they were (not a reply C3 found
   *  invalid; while the mic records on the part, the reply waits until the recording ends), and the owner is told why.
   *  isFilesBack: the caller put the files that didn't go back in the tray. isQuoteJudged: C3 judged the comment with
   *  its quote. C3 refuses (invalid) a page quote it won't pass on (one that reads as C3's own header) as it refuses a
   *  reply it can't take, and stays the only judge: such a quote is left out and the reply kept, and the line says so;
   *  if the reply was at fault, the send without the quote says so. */
  function giveBack(part, { text, quote, ref, isFilesBack = false, isQuoteJudged = false }, error, isCommand = false, what = "Not sent", ends = null) {
    if (isCommand && !chat) openCommand(part, "", false); // the bar stepped aside for the command: it comes back with it
    const isQuoteLeftOut = isQuoteJudged && Boolean(quote) && error === "invalid";
    if (quote && !isQuoteLeftOut && !quotes.has(part)) quotes.set(part, quote);
    if (ref && (error !== "invalid" || isQuoteLeftOut)) {
      if (recording?.part === part && !recording.isOpening) parkedReplies.set(recording, ref);
      else if (!replies.has(part)) replies.set(part, ref);
    }
    putTextBack(part, text);
    const card = ends?.card && narration === ends.card ? ends.card : isCommand || what === "Selection not sent" ? notSentCard(part) : null;
    if (ends?.card && narration === ends.card) {
      Object.assign(narration, { error });
      fadeKey = null; // fresh refusal restarts the 45 s fade
    }
    tellFailure(part, what, error, { isTextBack: Boolean(text), isFilesBack, isQuoteLeftOut, kind: "send", card });
    if (card && narration === card) drawNarration();
  }

  function putTextBack(part, text) {
    const isShown = chat?.part === part;
    const typed = isShown ? controls.chatText.value : drafts.get(part) ?? "";
    const restored = text && typed.trim() ? `${text}\n\n${typed}` : text || typed;
    if (restored) drafts.set(part, restored);
    if (isShown) controls.chatText.value = restored;
  }

  // ---------- big files ----------

  const uploader = window.c3Uploader({ onState: bigChanged, onProgress: drawBig, onSignIn: () => {} });
  const BIG_KEY = `c3-upload:${base}:`; // its note, as the web chat's upload page keeps one: what a page that is gone left
  const BIG_REASONS = { closed: "the board is read-only", uploads_off: "C3 couldn't open its store for big files, see its log",
    expired: "C3 no longer has the start of it, choose the file again", conflict: "C3 already has it in another message" };

  /** Sends one tray file over LIMITS.fileBytes: its bytes in pieces, then the file act that names them. */
  async function sendBig(part, { file: source, url }, text, ref, isCommand, isSelection = false) {
    if (url) URL.revokeObjectURL(url);
    const lefts = [...bigFiles.values()].filter((left) => left.state === "left" && isSameFile(left, { path: source.name, size: source.size }));
    const old = text ? null : lefts.find((left) => left.text) ?? lefts[0]; // its reply mark goes with its words, never with newer ones
    text ||= old?.text ?? "";
    if (logById.has(old?.ref)) ref ||= old.ref;
    for (const left of lefts) if (left.text && left.text !== text) putTextBack(effectiveVoicePart(left), left.text); // newer words went in its place
    const id = uploader.newId();
    const big = { key: BIG_KEY + id, part, wasPagePart: pageParts.has(part), source, path: source.name, size: source.size, text, ref, isCommand, isSelection,
      state: "preparing", offset: 0, inFlight: 0, speedOf: uploader.speedometer(),
      act: { "X-Client-Id": randomID(), "X-Board-Part": part, "X-File-Name": encodeURIComponent(source.name), "Content-Type": source.type || "application/octet-stream",
        ...(text && { "X-Caption": encodeURIComponent(text) }), ...(ref && { "X-Reply-To": String(ref) }) } };
    for (const left of lefts) bigFiles.delete(left.key); // C3 goes on with it
    bigFiles.set(big.key, big);
    drawChat();
    if (chat?.part === part) scrollChat();
    await uploader.own(big.key).catch(() => {});
    if (!uploader.stops(big)) noteBig(big); // so a page that goes before C3 knows of it leaves word too
    for (const left of lefts) {
      if (!canGoOn(left)) uploader.remove(left);
      uploader.note(left.key, null);
    }
    big.registered = registerBig(big, id);
  }

  /** Hands big to C3 under selection id once no copy of the same file is under way or being dropped: C3 keeps one. */
  async function registerBig(big, id) {
    const isTwin = (other) => other.over && isSameFile(other, big) && other.fingerprint === big.fingerprint;
    const others = () => [...removals].find(([gone]) => gone !== big && isSameFile(gone, big))?.[1] ?? [...bigFiles.values()].find(isTwin)?.over;
    try {
      big.fingerprint = await uploader.fingerprint(big.source);
      for (let isFree; !uploader.stops(big) && (isFree = others());) await isFree;
      if (uploader.stops(big)) return;
      big.over = new Promise((resolve) => { big.end = () => { delete big.over; resolve(); }; });
      const { path } = await uploader.persist((failures) => uploader.ask("POST", `${base}/upload`, {}, failures), (isSignedOut) => bigWaits(big, isSignedOut));
      if (!uploader.stops(big)) await uploader.register(path, { id }, [big]);
    } catch (error) {
      uploader.setState(big, "failed", typeof error.code === "string" ? error.code : "unreadable"); // a DOMException's code is a number
    }
  }

  const isSameFile = (one, other) => one.path === other.path && one.size === other.size;
  const canGoOn = (left) => Boolean(left.id && crypto.subtle); // without a hash (plain HTTP) the same file starts over
  const bigWaits = (big, isSignedOut) => uploader.setState(big, isSignedOut ? "paused" : "lost");

  function noteBig({ key, part, wasPagePart, path, size, text, ref, isSelection, id, url }, act) {
    uploader.note(key, { part, wasPagePart, path, size, text, ref, isSelection, id, url, act });
  }

  function bigChanged(big) {
    drawBig(big);
    if (big.state === "waiting") noteBig(big);
    if (big.state === "received") {
      Object.assign(big, { isWhole: true });
      big.act["X-Board-Part"] = effectiveVoicePart(big); // its row shows there by now; from here on it is the claim's
      noteBig(big, big.act); // from here on a reload has only this to say again
      sayBig(big);
    }
    if (big.state !== "failed") return;
    uploader.note(big.key, null);
    endBigCommand(big);
    if (chat?.part !== effectiveVoicePart(big)) notify(`Not sent in “${titleOf(effectiveVoicePart(big))}”: ${big.path}, ${bigReason(big)}`);
    big.end?.();
  }

  /** The act that hands C3's copy to the session. C3 takes it once, however often it is said. */
  async function sayBig(big) {
    let isBusy = false;
    let isReplyDropped = false;
    try {
      const { id } = await uploader.persist(async (failures) => {
        const send = () => uploader.ask("POST", `${base}/file`, null, failures, { ...big.act, "X-Upload-File": big.id });
        try {
          try {
            return await send();
          } catch (error) {
            if (error.code !== "invalid" || !big.act["X-Reply-To"] || big.isSelection) throw error;
            delete big.act["X-Reply-To"];
            big.act["X-Client-Id"] = randomID(); // X-Reply-To changed: fresh client_id avoids 409 conflict
            Object.assign(big, { ref: 0 });
            noteBig(big, big.act);
            isReplyDropped = true;
            return await send();
          }
        } catch (error) {
          isBusy = error.code === "rate";
          if (isBusy) throw new Error("again in a moment");
          throw error;
        }
      }, (isSignedOut) => (isBusy ? uploader.setState(big, "busy") : bigWaits(big, isSignedOut)));
      big.messageID = id;
      uploader.note(big.key, null);
      if (isReplyDropped) notify("File sent without its reply: that message left the board.", false);
      if (big.isCommand) noteCommand(big.part, { id });
      if (logById.has(id)) bigFiles.delete(big.key); // else its line takes the row with it (receive)
      big.end?.();
      comeBack();
      drawChat();
    } catch (error) {
      uploader.setState(big, "failed", error.code);
    }
  }

  /** × on a big file: C3 drops what it has of it, and its words go back into the box. */
  function dropBig(big) {
    uploader.remove(big, big.state === "failed" && [...bigFiles.values()].some((other) => other !== big && other.state !== "failed" && isSameFile(other, big)));
    removals.set(big, Promise.resolve(big.registered).then(() => big.letGo).then(() => removals.delete(big))); // one being registered is dropped after it
    forgetBig(big);
    endBigCommand(big);
    if (big.text) putTextBack(effectiveVoicePart(big), big.text);
    drawChat();
  }

  /** The card of a command that was only this file goes: the file's row, and a notice, say what came of it. */
  function endBigCommand(big) {
    if (big.isCommand && narration?.part === big.part && !narration.commands.size) hideNarration();
  }

  function forgetBig(big) {
    uploader.note(big.key, null);
    bigFiles.delete(big.key);
    big.end?.();
  }

  /** A big file whose page is gone: its row says so; one that only had to be said is said again. */
  function adoptBig(key, left) {
    const big = { ...left, key, state: left.act ? "received" : "left", isWhole: Boolean(left.act) };
    bigFiles.set(key, big);
    if (left.act) sayBig(big);
    else {
      const lefts = [...bigFiles.values()].filter((each) => each.state === "left"), isOne = lefts.length === 1;
      notify(`Not finished: ${lefts.map((each) => `${each.path} in “${titleOf(effectiveVoicePart(each))}”`).join(", ")}. Choose the same ${isOne ? "file" : "files"} there again${
        lefts.every(canGoOn) ? ` and ${isOne ? "it carries" : "they carry"} on` : ""}.`);
    }
    drawChat();
  }

  const bigReason = ({ reason }) => (BIG_REASONS[reason] ? `${BIG_REASONS[reason]}.` : uploader.reasonText(reason));

  function bigText(big) {
    if (big.state === "left") return `Not finished. Choose the same file again ${canGoOn(big) ? "and it carries on from where it stopped" : "to send it"}.`;
    if (big.state === "failed") return `Not sent: ${bigReason(big)}`;
    if (big.state === "lost") return "connection lost, trying again";
    if (big.state === "paused") return "waiting for you to sign in";
    if (big.state === "busy") return "too many messages this minute, trying again";
    if (big.state === "preparing") return "getting ready";
    if (big.state !== "sending") return big.state === "received" ? "sending… 100%" : "sending…";
    const sent = uploader.sentOf(big), speed = big.speedOf(sent);
    return [`sending… ${Math.min(99, Math.floor(100 * sent / big.size))}%`, speed > 0 && `${uploader.size(speed)}/s`,
      speed > 0 && uploader.duration((big.size - sent) / speed)].filter(Boolean).join(" · ");
  }

  function drawBig(big) {
    if (!big.row) return;
    if (big.state !== "sending") big.speedOf?.(null);
    big.row.querySelector(".meta").textContent = bigText(big);
    big.row.querySelector("button").hidden = big.isWhole && big.state !== "failed"; // its act is on the way: too late to take it back
  }

  function bigRow(big) {
    const drop = element("button", "drop", "×");
    drop.ariaLabel = `Remove ${big.path}`;
    pressKeys.set(drop, `big-drop:${big.key}`);
    drop.addEventListener("click", () => dropBig(big));
    const line = element("div", "meta");
    line.ariaLive = "off"; // it changes several times a second
    big.row = element("li", "msg mine big", drop, big.ref && quoteHeader(big.ref), fileLabel({ name: big.path, size: big.size }), big.text && foldedBody(big.text, big.key), line);
    drawBig(big);
    return big.row;
  }

  /** What failed on part (what: "Not sent", …) and C3's rule why: kept on the part until ended, shown in the sheet when
   *  it shows part, else a notice naming the chat. A refused tap or Approve never overwrites a kept send failure (whose
   *  copy/keep clause must stay). */
  function tellFailure(part, what, error, { isTextBack = false, isFilesBack = false, isQuoteLeftOut = false, kind = "send", card = null } = {}) {
    const back = isFilesBack && error === "unauthorized" ? filesBack(isTextBack) : isTextBack ? textBack(error) : "";
    const why = `${CHAT_REASONS[error] ?? "C3 refused it"}.${isQuoteLeftOut ? " The page's quote was left out." : ""}${back ? ` ${back}` : ""}`;
    const line = `${what}: ${why}`;
    if (kind !== "send" && failures.get(part)?.kind === "send") {
      notify(`${what} in “${titleOf(part)}”: ${why}`, false);
      return drawChat();
    }
    const kept = { what, why, error, isTextBack, isFilesBack, isQuoteLeftOut, kind, card, line };
    failures.set(part, kept);
    if (chat?.part === part) showChatError(line);
    else {
      notifiedFailures.add(kept);
      notify(`${what} in “${titleOf(part)}”: ${why}`);
    }
    drawChat();
  }

  async function choose(part, choice) {
    if (state.closed || pendingActs.has(part) || sendingTrays.has(part)) return;
    const kept = failures.get(part);
    const ends = kept?.kind === "tap" ? { record: kept } : null;
    const error = await deliver(part, { text: choice, ...(ends && { ends }) }, () => postChecked({ op: "tap", part, value: choice }));
    if (error) tellFailure(part, "Not sent", error, { kind: "tap" });
  }

  async function approveReply(id) {
    const part = chat.part;
    const kept = failures.get(part);
    const ends = kept?.kind === "approve" ? { record: kept } : null;
    approving.add(id);
    drawChat();
    const { error } = await postChecked({ op: "approve", ref: id, part });
    if (error || approvedRefs.has(id)) approving.delete(id);
    if (error) tellFailure(part, "Not approved", error, { kind: "approve" });
    else if (ends) endFailure(part, ends);
    else if (chat?.part === part) showChatError(failureOf(part));
    drawChat();
  }

  function setTyping(isTyping, isStatusNew = false) {
    clearTimeout(typingTimer);
    if (isTyping) typingTimer = setTimeout(() => setTyping(false), TYPING_MS);
    if (state.typing === isTyping && !isStatusNew) return;
    state.typing = isTyping;
    if (isStatusNew) drawStatus();
    else drawTypingIndicator();
    if (isFrameReady) toFrame({ c3: "status", status: frameStatus() });
  }

  /** A stream event; isLive is false for the lines a reconnect catches up on. */
  function receive(kind, data, isLive = true) {
    if (!isSynced) return early.push([kind, data]);
    if (kind === "notice") {
      notify(data.text); // the shell only: never the frame
    } else if (kind === "media") {
      if (Number.isSafeInteger(data?.id) && data.id > 0) {
        const entry = logById.get(data.id);
        if (entry) {
          const isGained = !entry.has_media;
          entry.has_media = true;
          if (typeof data.mime === "string") entry.media_mime = data.mime;
          if (isGained && !isBatching && patchChatRow(data.id)) settleSheet(); // as sendCrop's: the row gained its picture
        }
      }
    } else if (kind === "status") {
      if (data.live !== state.live || data.closed !== state.closed) notify("");
      if (data.closed && recording) {
        recording.stop(Boolean(recording.isOpening)); // keep any recorded audio so the owner can Download it
        notify("The board is read-only now: the recording stopped.");
      }
      Object.assign(state, { live: data.live, waiting: data.waiting, closed: data.closed });
      if ("holder" in data) state.holder = data.holder;
      setTyping(Boolean(data.typing), true);
    } else if (data.seq > lastSeq) {
      lastSeq = data.seq;
      state.log.push(data);
      if (state.log.length > LIMITS.logEntries) {
        for (const gone of state.log.splice(0, state.log.length - LIMITS.logEntries)) forgetPicture(gone.id);
        rebuildLogIndex();
      } else {
        indexEntry(data);
      }
      if (data.dir === "out" && (kind === "message" || kind === "page")) setTyping(false);
      if (isLive && data.dir === "out" && kind === "message") readAloud(data.id);
      if (pendingActs.get(data.part)?.id === data.id) pendingActs.delete(data.part); // the owner's line is in: its row is the log's now
      for (const [key, big] of bigFiles) if (big.messageID === data.id) bigFiles.delete(key);
      for (const [key, voice] of uploads) {
        if (voice.id === data.id) {
          uploads.delete(key); // so is a recording's
          deleteStoredVoice(key);
        }
      }
      if (data.op === "approve" && !data.from_page) approving.delete(data.ref); // and an approve's: its button is gone for good
      if (data.from_page && data.part === chat?.part) settleSheet(); // the page's own act redraws the open thread: its buttons may move
      if (chat && isReply(data) && data.part === chat.part) markRead(chat.part); // the owner is looking at it
      if (!isBatching) followNarration(data, isLive);
      if (kind === "page" && chat && isApproveOn(data.reply_to, chat.part) && !drafts.get(chat.part) && !trays.has(chat.part) && !hasVoiceWorkOn(chat.part)) closeChat(); // show the change
      if (kind === "page") {
        state.rev = data.rev;
        pages = pages.then(() => showPage(data));
      } else if (isFrameReady) {
        toFrame({ c3: "entry", kind, entry: data });
      }
      if (!isBatching) {
        drawBadge();
        drawChat();
      }
    }
  }

  const isApproveOn = (id, part) => approvesById.get(id) === part;

  /** Hands the frame the previous and the new stored text; when that can't be done, reloads the frame. */
  async function showPage(entry) {
    const next = entry.rev === loadedPageRev && pageText !== null ? pageText : await readPage(entry.rev);
    if (next !== null) loadedPageRev = entry.rev;
    const title = readTitles(next)?.title.trim();
    if (title) state.title = title;
    drawStatus();
    drawChat(); // a part's new heading retitles the open sheet (its title is one clipped line: nothing under it moves)
    if (next === null || !isFrameReady) {
      pageText = next;
      return reloadFrame();
    }
    toFrame({ c3: "page", entry, previous: pageText, next });
    pageText = next;
  }

  function reloadFrame() {
    if (drawing) stopPencil(); // a shape and its boxes belong to the page they were drawn on
    pageScroll = { x: 0, y: 0 };
    isFrameReady = false;
    composer = { ...composer, part: null, hasText: false }; // the new page names its part again
    drawVoice();
    frame.src = pageURL();
  }

  function sendReady() {
    isFrameReady = true;
    const { board, title, rev, viewer, live, waiting, closed, log } = state;
    toFrame({ c3: "ready", ready: { board, title, rev, viewer, live, waiting, closed, log, kept } });
    toFrame({ c3: "status", status: frameStatus() });
    for (const voice of uploads.values()) if (voice.status === "sending") toFrame({ c3: "voice", voice: frameVoice(voice) });
    if (speaking && speechState) toFrame({ c3: "speech", speech: speechState });
    if (chat) toFrame({ c3: "chat", chat: { part: chat.part } }); // the sheet stayed open across the reload
  }

  /** An act body: the op's own fields only, each of its type and within its limit. */
  function checkAct(body, actFields = ACT_FIELDS) {
    const fields = body && Object.hasOwn(actFields, body.op) ? actFields[body.op] : null;
    if (!fields || Object.keys(body).some((key) => key !== "op" && !fields.includes(key))) return "invalid";
    const { part, ref, ...texts } = body;
    if (part !== undefined && !(typeof part === "string" && PART.test(part))) return "invalid";
    if (ref !== undefined && !(Number.isSafeInteger(ref) && ref > 0)) return "invalid";
    if (Object.values(texts).some((value) => typeof value !== "string")) return "invalid";
    const runes = (text) => [...(text ?? "")].length;
    if (runes(body.text) > LIMITS.textRunes || runes(body.note) > LIMITS.textRunes || runes(body.quote) > LIMITS.quoteRunes) return "too_big";
    if (new TextEncoder().encode(body.value ?? "").length > LIMITS.valueBytes) return "too_big";
    return "";
  }

  /** The shell's own act, checked as the page's are, then posted: {value} or {error}. */
  async function postChecked(body) {
    const problem = checkAct(body);
    return problem ? { error: problem } : postAct(body);
  }

  /** Uploads a file act (its fields as headers), throttling progress updates via rAF on only its progress textNode;
   *  a 503 or a lost connection is retried with the same client id, so C3 takes it once. */
  async function postFile(part, file, caption, ref) {
    const headers = { "X-Client-Id": randomID(), "X-Board-Part": part, "X-File-Name": encodeURIComponent(file.name),
      ...(caption && { "X-Caption": encodeURIComponent(caption) }), ...(ref && { "X-Reply-To": String(ref) }) };
    for (let attempt = 0; ; attempt++) {
      const reply = await sendBody(`${base}/file`, headers, file, (progress) => {
        if (pendingActs.has(part)) pendingActs.set(part, { ...pendingActs.get(part), progress });
        if (progressRafs.has(part)) return;
        progressRafs.set(part, requestAnimationFrame(() => {
          progressRafs.delete(part);
          const node = pendingProgressNodes.get(part);
          const cur = pendingActs.get(part);
          if (node && cur && cur.progress !== undefined) node.textContent = `sending… ${Math.round(cur.progress * 100)}%`;
        }));
      });
      if (reply.status === 202) {
        comeBack();
        return { value: { id: reply.id } };
      }
      if (reply.status && reply.status !== 503 || attempt === RETRIES) return { error: reply.error || (reply.status ? RULES[reply.status] ?? "unavailable" : "offline") };
      await sleep(Math.min(reply.retryAfter || 2, 10) * 1000);
    }
  }

  /** One POST through XMLHttpRequest, which (unlike fetch) tells how much of the body has gone: C3's JSON with the status (0
   *  when the connection failed) and Retry-After. */
  function sendBody(url, headers, body, onProgress) {
    return new Promise((resolve) => {
      const request = new XMLHttpRequest();
      request.open("POST", url);
      for (const [header, value] of Object.entries(headers)) request.setRequestHeader(header, value);
      request.upload.addEventListener("progress", (event) => onProgress(event.loaded / (event.total || 1)));
      request.addEventListener("loadend", () => {
        let reply = {};
        try { reply = JSON.parse(request.responseText); } catch { /* not C3's answer */ }
        resolve({ ...reply, status: request.status, retryAfter: Number(request.getResponseHeader("Retry-After")) });
      });
      request.send(body);
    });
  }

  /** Posts one act; a 503 or a lost connection is retried with the same client_id, so C3 takes it once. */
  async function postAct(body) {
    const request = JSON.stringify({ client_id: randomID(), ...body });
    let isAskedAgain = false;
    for (let attempt = 0; ; attempt++) {
      const response = await fetch(`${base}/act`, { method: "POST", redirect: "manual", headers: { "Content-Type": "application/json" }, body: request })
        .catch(() => null);
      if (response?.type === "opaqueredirect") return { error: "unauthorized" };
      if (response?.ok) {
        const parsed = await response.json().catch(() => null);
        if (Number.isSafeInteger(parsed?.id) && parsed.id > 0) {
          comeBack();
          return { value: { id: parsed.id } };
        }
        if (response.status === 202 && !parsed && !isAskedAgain) { // C3 took it, but the answer was cut off: the same client_id brings it again
          isAskedAgain = true;
          continue;
        }
        return { error: response.redirected ? "unauthorized" : "unavailable" };
      }
      if (response && response.status !== 503 || attempt >= RETRIES) {
        const rule = response && (await response.json().catch(() => ({}))).error;
        return { error: rule || (response ? RULES[response.status] ?? "unavailable" : "offline") };
      }
      await sleep(Math.min(Number(response?.headers.get("Retry-After")) || 2, 10) * 1000);
    }
  }

  /** The composer a focus message names, or null if any field is malformed: the part (null: none), its Send's box in
   *  frame CSS pixels (null: the default corner; kept for a recording when the part goes), whether it has text. */
  function readComposer({ value, dock = null, hasText = false }) {
    const isPart = value === null || typeof value === "string" && PART.test(value);
    const isDock = dock === null || typeof dock === "object" && ["x", "y", "width", "height"].every((side) => Number.isFinite(dock[side]))
      && dock.width >= 0 && dock.height >= 0;
    if (!isPart || !isDock || typeof hasText !== "boolean") return null;
    if (value === null) return { part: null, dock: composer.dock, hasText: false };
    return { part: value, dock: dock && { x: dock.x, y: dock.y, width: dock.width, height: dock.height }, hasText };
  }

  async function onFrameMessage(message) {
    const { op, call, body, value, dock, hasText } = message;
    if (op === "hello") return sendReady();
    if (op === "pencil") return pencilAnswers.get(message.key)?.(value);
    if (op === "pencil_crop") return onPencilCrop(message);
    if (op === "scroll") return followScroll(value);
    if (op === "reload") return reloadFrame();
    if (op === "chat") {
      const request = readChat(message);
      const prev = chat?.part;
      const problem = !request ? "invalid" : request.part === null ? closeChat() : openChat(request.part, request);
      if (!problem && request?.part === null) notifyHiddenFailure(prev);
      return toFrame({ c3: "result", call, ...(problem ? { error: problem } : {}) });
    }
    if (op === "focus") {
      const next = readComposer({ value, dock, hasText });
      if (next) composer = next;
      drawVoice();
      return toFrame({ c3: "result", call, ...(next ? {} : { error: "invalid" }) });
    }
    if (op === "speak") {
      const problem = speakForPage(value, true);
      return toFrame({ c3: "result", call, ...(problem ? { error: problem } : {}) });
    }
    if (op === "keep") {
      const isKept = typeof value === "string" && new TextEncoder().encode(value).length <= LIMITS.keepBytes;
      if (isKept) kept = value;
      return toFrame({ c3: "result", call, ...(isKept ? {} : { error: "too_big" }) });
    }
    if (op !== "act") return undefined;
    const problem = checkAct(body, PAGE_ACT_FIELDS); // refuses a from_page of the page's own, and a reply
    return toFrame({ c3: "result", call, ...(problem ? { error: problem } : await postAct({ ...body, from_page: true })) });
  }

  addEventListener("message", (event) => { // only the sandboxed frame: its window, its opaque origin
    if (event.source !== frame.contentWindow || event.origin !== "null" || !state || !event.data || typeof event.data !== "object") return;
    onFrameMessage(event.data);
  });

  // A recording going on ends first (after a part has gone out, with its last act), and every voice act on its way
  // reaches C3 before the board stops taking acts.
  controls.close.addEventListener("click", async () => {
    if (!confirm("This makes the board read-only for good.")) return;
    controls.panel.hidePopover?.();
    const wasRecording = Boolean(recording);
    isClosing = true;
    recording?.stop(true);
    if (sending.size) notify("Sending the voice notes on their way first…");
    await Promise.all(sending);
    const response = await fetch(`${base}/close`, { method: "POST", redirect: "manual" }).catch(() => null);
    isClosing = false;
    const isClosed = response?.status === 204;
    if (isClosed) receive("status", { ...state, closed: true });
    notify(!isClosed ? "Making it read-only failed. Try again." : wasRecording ? "The board is read-only now: the recording stopped." : "");
    drawVoice();
  });
  // While the panel is open a clear shell layer covers the frame: a tap anywhere else shuts the panel (the popover's own
  // light dismiss) and never reaches the page, and the page can't shut it.
  controls.panel.addEventListener("toggle", (event) => {
    isPanelOpen = event.newState === "open";
    controls.shield.hidden = !isPanelOpen;
    if (!isPanelOpen) return;
    if (refusedStatus === 401) controls.session.textContent = signedOutLine();
    toastFade?.cancel(); // the panel shows the notice itself
    controls.toast.hidden = true;
  });
  controls.talk.addEventListener("click", () => {
    controls.panel.hidePopover?.();
    if (openChat(GENERAL, null, { isOwners: true })) notify("Stop recording first.", false);
  });

  /** A real press on one of the shell's own mics, judged when it went down: it must have begun on this mic once the mic
   *  had sat still (or come into view) for MIC_SETTLE_MS. A keyboard or assistive click (no press, detail 0)
   *  needs the shell's focus on the mic, which the page can't give it. A tap starts a recording and the next one sends
   *  it; a press held HOLD_MS records until it is let go (onMicRelease). */
  function onMicTap(event) {
    const press = micPress;
    micPress = null;
    clearTimeout(press?.timer);
    if (!event.isTrusted || press?.isHold) return; // a hold started (and sent) it already
    if (press ? press.mic !== event.currentTarget || press.at < micSettlesAt(press.mic) : event.detail !== 0) return;
    if (!canRecord) return notify("Voice needs the HTTPS link.", false);
    if (recording) recording.stop(false);
    else beginTalk(event.currentTarget);
  }
  /** Any button in the chat sheet takes a click only from a real press that began on that same button (by what it does,
   *  so a redraw between press and release keeps it) once the sheet had sat still for MIC_SETTLE_MS: the page chooses
   *  when the sheet opens and can reshape it, so a press it timed onto Send, a quick answer or an Approve as the owner's
   *  finger landed is dropped. A keyboard or assistive click (no press, detail 0) needs the shell's focus, which the page
   *  can't give, and waits as long, so a key the owner meant for the page can't land on a sheet that just opened. The
   *  mic's own listener then judges its press as well. */
  function isSettledPress(event, button) {
    const press = sheetPress;
    sheetPress = null;
    if (!event.isTrusted) return false;
    if (event.detail === 0) return performance.now() >= sheetSettlesAt; // a key or assistive click: no press to judge
    if (!press) return false;
    return press.key === (pressKeys.get(button) ?? button) && press.at >= sheetSettlesAt;
  }
  controls.chat.addEventListener("pointerdown", (event) => {
    const button = event.target.closest?.("button");
    sheetPress = event.isTrusted ? { key: button ? pressKeys.get(button) ?? button : null, at: pressTime(event) } : null;
  }, true);
  controls.chat.addEventListener("pointercancel", () => { sheetPress = null; }, true); // a scroll took the finger
  // The sheet and the toolbar sit at the bottom of the viewport, so a change to it moves every button in them: the page
  // can do that under a finger (focusing its own field opens a phone's keyboard). Any change settles them again. A tap on
  // Send that closes the keyboard still counts: its click fires before the resize.
  const viewportNow = () => {
    const view = globalThis.visualViewport;
    return [innerWidth, innerHeight, view?.width, view?.height, view?.offsetLeft, view?.offsetTop, view?.scale].map((side) => Math.round((side ?? 0) * 100)).join();
  };
  let viewportSeen = viewportNow(); // the viewport at load, so the first press is not taken for a change
  const onViewportMove = () => {
    const box = viewportNow();
    if (box === viewportSeen) return; // the same change told twice (the window's event and the visual viewport's)
    viewportSeen = box;
    if (chat) settleSheet();
    else settleMic(controls.mic, controls.magicMic); // the toolbar and its mic ride the viewport's bottom too
  };
  addEventListener("resize", onViewportMove);
  globalThis.visualViewport?.addEventListener("resize", onViewportMove);
  globalThis.visualViewport?.addEventListener("scroll", onViewportMove);
  addEventListener("pointerdown", onViewportMove, true); // a press that comes before the resize event is judged against the viewport as it now stands
  // The narration card's shadow (hideNarration casts it; the page can't): a primary press that began inside the box where
  // the card lay, before MIC_SETTLE_MS after the paint without it, is dropped at its click, before any of the shell's own
  // listeners (the sheet's guard, a mic, Cancel), and starts no hold. So a second tap on the card's close, or a press just
  // as it fades, never lands on what the page put under it; a press anywhere else waits for nothing.
  addEventListener("pointerdown", (event) => {
    if (!event.isPrimary) return;
    const box = cardGone?.box;
    isShadowPress = event.isTrusted && event.button === 0 && Boolean(box) && pressTime(event) < cardGone.at
      && event.clientX >= box.left && event.clientX <= box.right && event.clientY >= box.top && event.clientY <= box.bottom;
  }, true);
  addEventListener("click", (event) => {
    if (event.detail === 0) return; // a key or assistive click: no press to judge
    const isDropped = isShadowPress;
    isShadowPress = false;
    if (!isDropped) return;
    sheetPress = null;
    clearTimeout(micPress?.timer);
    micPress = null;
    event.stopImmediatePropagation();
    event.preventDefault();
  }, true);
  controls.chat.addEventListener("click", (event) => {
    const button = event.target.closest?.("button");
    if (!button) { sheetPress = null; return; } // a press on the box or the thread is spent here
    if (isSettledPress(event, button)) return;
    event.stopImmediatePropagation(); // before it reaches the button's own listener
    event.preventDefault();
  }, true);
  function onMicPress(event) {
    clearTimeout(micPress?.timer);
    micPress = event.isTrusted ? { mic: event.currentTarget, at: pressTime(event) } : null;
    if (!micPress || event.button > 0 || recording || micPress.at < micSettlesAt(micPress.mic) || isShadowPress || !canRecord) return; // while recording, a press is a tap: it sends
    const { mic, at } = micPress;
    micPress = { ...micPress, pointerId: event.pointerId };
    const timer = setTimeout(() => {
      if (micPress?.at !== at) return;
      micPress = { ...micPress, isHold: true };
      beginTalk(mic);
    }, HOLD_MS);
    micPress = { ...micPress, timer };
  }
  /** A held mic let go: what it heard goes out. */
  function onMicRelease(event) {
    const press = micPress;
    if (!press || !event.isTrusted || press.pointerId !== undefined && event.pointerId !== press.pointerId) return; // another finger
    clearTimeout(press.timer);
    if (!press.isHold) return; // a tap: its click decides
    micPress = null; // done: a click that may follow is not a keyboard one (its detail isn't 0), so it is ignored
    if (recording?.isOpening) notify("Hold the mic a little longer: it was still opening.", false);
    recording?.stop(false);
  }
  /** The toolbar's mic talks as a command (on the marked area, else to the agent about the page); a chat's or the
   *  docked mic records for its part. */
  function beginTalk(mic) {
    if (mic === controls.magicMic && openCommand(commandPart(), selected ? "Say or type what to change in the marked area." : COMMAND_ASK)) return;
    startRecording();
  }
  for (const mic of [controls.mic, controls.chatMic, controls.magicMic]) {
    mic.addEventListener("pointerdown", onMicPress);
    mic.addEventListener("click", onMicTap);
    mic.addEventListener("contextmenu", (event) => event.preventDefault()); // a long press is a hold, not a menu
  }
  addEventListener("pointerup", onMicRelease);
  addEventListener("pointercancel", onMicRelease);
  controls.cancel.addEventListener("click", () => recording?.stop(true));
  controls.chatCancel.addEventListener("click", () => recording?.stop(true));
  controls.chatClose.addEventListener("click", () => closeByOwner());
  pressKeys.set(controls.chatSend, "send");
  controls.chatSend.addEventListener("click", sendText);
  controls.chatNew.addEventListener("click", scrollChat);
  controls.chatScroll.addEventListener("scroll", () => {
    const scroller = controls.chatScroll;
    if (scroller.scrollHeight - scroller.scrollTop - scroller.clientHeight <= CHAT.followPx) controls.chatNew.hidden = true;
  });
  controls.chatDropQuote.addEventListener("click", () => {
    quotes.delete(chat.part);
    drawChat();
  });
  controls.chatDropReply.addEventListener("click", () => {
    if (recording) return; // hidden then: the recording answers what the bar showed when it started
    replies.delete(chat.part);
    let isReworded = false;
    if (selected?.part === chat.part) {
      selected = null;
      if (drawing?.isDrawn) stopPencil();
      if (chat.isCommand && chat.ask !== COMMAND_ASK) { // no area is marked now: the bar's title, line and box stop saying so
        chat = { ...chat, ask: COMMAND_ASK };
        isReworded = true;
      }
    }
    releaseKeys();
    drawChat();
    // The box's size follows its placeholder and the expanded bar shows the line: on some widths the new words take a line
    // less, which moves the sheet's buttons, so they wait again.
    if (isReworded) settleSheet();
  });
  controls.chatRedraw.addEventListener("click", (event) => {
    if (!event.isTrusted) return;
    startPencil(selected?.kind ?? drawing?.kind ?? "freeform");
  });
  controls.chatReplyThumb.addEventListener("click", () => {
    const url = replyThumbURL();
    const isCrop = answersArea(chat?.part);
    if (url) openLightbox(url, isCrop ? CROP_CAPTION : "");
  });
  controls.lightboxClose.addEventListener("click", closeLightbox);
  controls.lightbox.addEventListener("click", (event) => { if (event.target === controls.lightbox) closeLightbox(); });
  controls.chatLines.addEventListener("pointerdown", onRowPress);
  // Only the owner's tap on the paperclip or the camera opens the browser's own picker or the camera, and only what
  // they pick or take joins the tray, to be sent with Send.
  controls.chatAttach.addEventListener("click", (event) => { if (event.isTrusted) controls.chatFile.click(); });
  controls.chatCamera.addEventListener("click", (event) => { if (event.isTrusted) openCamera(); });
  for (const input of [controls.chatFile, controls.cameraFile]) {
    input.addEventListener("change", () => {
      const files = [...input.files];
      input.value = ""; // the same file can be picked again
      if (files.length && chat) addToTray(chat.part, files);
    });
  }
  controls.chatExpand.addEventListener("click", () => {
    if (!chat) return;
    chat = { ...chat, isExpanded: true };
    showChatError(failureOf(chat.part));
    drawChat();
    scrollChat();
  });
  controls.magicAttach.addEventListener("click", (event) => {
    if (event.isTrusted && !openCommand(commandPart(), selected ? "Say or type what to change in the marked area." : COMMAND_ASK)) controls.chatFile.click();
  });
  controls.magicCamera.addEventListener("click", (event) => {
    if (event.isTrusted && !openCommand(commandPart(), selected ? "Say or type what to change in the marked area." : COMMAND_ASK)) openCamera();
  });
  controls.magicChat.addEventListener("click", () => {
    const recentPart = selected?.part ?? narration?.part ?? state?.log?.findLast((entry) => THREAD_OPS.has(entry.op) && entry.part)?.part ?? GENERAL;
    if (openChat(recentPart, null, { isOwners: true })) notify("Stop recording first.", false);
  });
  controls.magicNarrate.addEventListener("click", (event) => setNarration(!isReadingAloud, event));
  controls.cameraClose.addEventListener("click", closeCamera);
  controls.cameraShutter.addEventListener("click", onShutter);
  controls.cameraFlip.addEventListener("click", () => {
    if (!camera || camera.recorder) return;
    camera = { ...camera, facing: camera.facing === "environment" ? "user" : "environment" };
    startCameraStream();
  });
  for (const [button, mode] of [[controls.cameraPhoto, "photo"], [controls.cameraVideo, "video"]]) {
    button.addEventListener("click", () => {
      if (!camera || camera.recorder) return;
      camera = { ...camera, mode };
      drawCamera();
    });
  }
  controls.chatText.addEventListener("input", () => {
    drafts.set(chat.part, controls.chatText.value);
    drawComposer();
  });
  controls.chatText.addEventListener("keydown", (event) => {
    // As the web chat: Enter sends and Shift+Enter breaks the line on a keyboard; on touch Enter is a newline.
    if (event.key !== "Enter" || event.shiftKey || event.isComposing || isTouch()) return;
    event.preventDefault();
    if (performance.now() < sheetChangesSettleAt) return; // the page just changed the sheet (its quote, say): Enter again
    sendText();
  });
  addEventListener("keydown", (event) => {
    if (event.key !== "Escape" || isPanelOpen) return;
    if (!controls.lightbox.hidden) closeLightbox();
    else if (camera) closeCamera();
    else if (drawing) stopPencil();
    else if (chat) closeByOwner(performance.now() >= sheetSettlesAt);
  });
  controls.pencil.addEventListener("click", (event) => {
    if (!event.isTrusted) return;
    if (drawing) stopPencil();
    foldMagic(controls.magic.dataset.mode === "folded");
  });
  controls.pencilFreeform.addEventListener("click", (event) => { if (event.isTrusted) startPencil("freeform"); });
  controls.pencilRectangle.addEventListener("click", (event) => { if (event.isTrusted) startPencil("rectangle"); });
  controls.pencilLayer.addEventListener("pointerdown", onPencilDown);
  // While a tool is out the layer covers the page, so a wheel scrolls the page through the shell.
  controls.pencilLayer.addEventListener("wheel", (event) => {
    event.preventDefault();
    const scale = event.deltaMode === 1 ? 16 : event.deltaMode === 2 ? innerHeight : 1;
    if (isFrameReady) toFrame({ c3: "scroll", scroll: { x: event.deltaX * scale, y: event.deltaY * scale } });
  }, { passive: false });
  controls.narrationClose.addEventListener("click", () => {
    if (isNarrationPlaying()) stopSpeech();
    hideNarration();
  });
  controls.narrationOpen.addEventListener("click", () => {
    const part = narration?.part;
    const problem = part ? openChat(part, null, { isOwners: true }) : ""; // before the card goes: its part's sheet says what it said
    if (problem) notify("Stop recording first.", false); // the card stays: its part's sheet didn't open to say what it said
    else {
      const card = part ? notSentCard(part) : null;
      if (card && !failures.has(part)) {
        const line = cardFailure(part);
        const kept = { what: "Not sent", why: line.replace(/^Not sent: /, ""), error: card.error, isTextBack: false, isFilesBack: false,
          isQuoteLeftOut: false, kind: "send", card: null, line };
        notifiedFailures.add(kept);
        failures.set(part, kept);
      }
      hideNarration();
    }
  });
  controls.narrationPlay.addEventListener("click", () => { if (narration?.reply) speakForPage(isNarrationPlaying() ? null : narration.reply); });
  document.addEventListener("visibilitychange", watchReading);
  // Any tap on the shell lets a phone play the narration that follows it.
  document.addEventListener("pointerdown", unlockAudio, true);
  controls.status.addEventListener("click", unlockAudio);
  controls.aloud.checked = isReadingAloud;
  controls.aloud.addEventListener("change", (event) => setNarration(controls.aloud.checked, event));
  try { foldMagic(localStorage.getItem(MAGIC_OPEN_KEY) !== "folded"); } catch { foldMagic(true); }
  // Only a reply that is playing ends here: the unlock clip may end while the next reply still loads.
  const isReplyPlaying = () => Boolean(speaking) && speechState.state === "playing";
  controls.player.addEventListener("ended", () => { if (isReplyPlaying() && !isSpeakingLocally) endSpeech(); });
  controls.player.addEventListener("error", () => { if (isReplyPlaying() && !isSpeakingLocally) endSpeech("unplayable"); });
  addEventListener("resize", drawVoice);
  addEventListener("beforeunload", (event) => { if (recording || sending.size || durableVoiceWrites > 0 || hasUndurableVoice() || hasBigUnderWay()) event.preventDefault(); });

  // Fetch /state on first load or when an EventSource hasn't received an event id yet (so no Last-Event-ID is sent).
  /** Every open of the stream, the browser's own reconnects included, reads /state again: lines replayed after a drop
   *  are caught up as after any time away (only the newest missed reply is read aloud), never as new ones. */
  function connect() {
    const stream = new EventSource(`${base}/events`);
    for (const kind of STREAM_KINDS) stream.addEventListener(kind, (event) => receive(kind, JSON.parse(event.data)));
    stream.addEventListener("open", () => sync(stream));
    stream.addEventListener("error", () => {
      if (state) showOffline("Reconnecting…");
      if (stream.readyState === EventSource.CLOSED) reconnect(); // a refused reconnect: the browser stops trying
    });
  }

  /** The circle while the stream is down or refused: the amber dot and the panel's line saying why, never the last live
   *  state, whatever redraws the sheet or the status meanwhile. */
  function showOffline(text) {
    isOffline = true;
    document.body.dataset.mode = "offline";
    controls.session.textContent = text;
  }

  /** C3 refused this tab (401/403/404): stop reconnecting until C3 takes an act again (comeBack). */
  function showRefusal(status) {
    refusedStatus = status;
    showOffline(status === 401 ? signedOutLine() : REFUSALS[status]);
  }

  /** A refused tab tries its stream again once C3 takes an act from it (signed in again in another tab). */
  function comeBack() {
    if (!refusedStatus) return;
    refusedStatus = 0;
    retryMs = RETRY_MS;
    connect();
  }

  async function reconnect() {
    if (state) showOffline("Reconnecting…");
    await sleep(retryMs);
    retryMs = Math.min(retryMs * 2, RETRY_MAX_MS);
    const { status } = await fetch(`${base}/state`).catch(() => ({}));
    if (REFUSALS[status]) showRefusal(status);
    else connect();
  }

  async function sync(stream) {
    const turn = ++syncs;
    isSynced = false;
    const response = await fetch(`${base}/state`).catch(() => null);
    const fresh = response?.ok ? await response.json().catch(() => null) : null;
    // A later open reads it again, and so does a stream that dropped meanwhile (its own reconnect opens it again): an
    // answer is applied only while the stream it was read for is open.
    if (turn !== syncs || stream.readyState !== EventSource.OPEN) return;
    if (!fresh) {
      stream.close();
      if (REFUSALS[response?.status]) showRefusal(response.status);
      else reconnect();
      return;
    }
    retryMs = RETRY_MS;
    isSynced = true;
    isOffline = false; // C3 answered: the redraws below show the board's own state
    refusedStatus = 0;
    if (state) catchUp(fresh);
    else begin(fresh);
    for (const [kind, data] of early.splice(0)) receive(kind, data);
  }

  function begin(fresh) {
    state = { ...fresh, typing: false };
    lastSeq = state.log.at(-1)?.seq ?? 0;
    rebuildLogIndex();
    marks = loadMarks(state.log);
    drawStatus();
    restoreStoredVoices();
    const { rev } = state;
    pages = pages.then(async () => {
      pageText = rev > 0 ? await readPage(rev) : null;
      if (pageText !== null) loadedPageRev = rev;
      readTitles(pageText);
      drawBadge();
      drawChat();
      uploader.leftBehind(BIG_KEY, adoptBig); // now that a part's title, or that it left the page, is known
    });
    reloadFrame();
  }

  /** After a reconnect: the lines and status the stream missed, batched through receive() and rendered once. */
  function catchUp(fresh) {
    Object.assign(state, { cap: fresh.cap, title: fresh.title });
    const seen = lastSeq;
    // A line already held may have gained or lost its picture while the stream was down (the replay brings lines, never a
    // media event): C3's word in /state stands, and the rows redraw with the batch below.
    let isGainedInThread = false;
    for (const line of fresh.log) {
      if (line.op === "edit" || line.op === "reaction") continue; // it carries another line's id (C3's remember() skips it too)
      const held = logById.get(line.id);
      if (!held || held === line) continue;
      if (!held.has_media && line.has_media && held.part === chat?.part) isGainedInThread = true;
      held.has_media = Boolean(line.has_media);
      if (line.media_mime) held.media_mime = line.media_mime;
      else delete held.media_mime;
    }
    isBatching = true;
    try {
      for (const entry of fresh.log) receive(entry.dir === "in" && entry.op !== "edit" ? "action" : entry.op, entry, false);
    } finally {
      isBatching = false;
    }
    const missed = fresh.log.findLast((entry) => entry.seq > seen && entry.dir === "out" && entry.op === "message");
    if (missed) readAloud(missed.id); // of the replies missed while away, only the newest is read
    receive("status", fresh);
    drawBadge();
    drawChat();
    if (isGainedInThread && controls.chat.dataset.mode === "thread") settleSheet(); // as sendCrop's: a row gained its picture
    if (narration) drawNarration();
    if (fresh.rev === state.rev) return;
    const { rev } = fresh; // its page line fell out of the history: show that revision from scratch
    state.rev = rev;
    pages = pages.then(async () => {
      pageText = await readPage(rev);
      if (pageText !== null) loadedPageRev = rev;
      readTitles(pageText);
      reloadFrame();
    });
  }

  restoreStoredVoices();
  connect();
})();
