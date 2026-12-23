#!/usr/bin/env node
// Board shell browser check: the REAL Go board routes (TestBoardBrowserHarness, whose fake agent answers every line, plays
// the broker's STT readback for a voice note, proposes when asked to "propose" and answers an approve with a new page),
// C3's real shell and SDK, and headless Chromium with a fake microphone (--use-fake-device-for-media-stream
// --use-fake-ui-for-media-stream). Nobody in the loop. The shell is served with one change: VOICE.segmentMs 2500 instead
// of 5 minutes, so the numbered-parts path runs in seconds.
// Native chat: C3 draws the chat sheet itself (c3.chat; c3.threads() on the starter page), with a Telegram-style
// composer, a moving wave while recording, unread replies on the circle, the general chat and the panel's light dismiss.
// The docked mic (c3.focus) stays for pages that draw their own chat.
// Composer: files from the paperclip (the browser's own picker) in a tray that shows whole above the box, replies picked
// by a swipe or a hover Reply button (refused with a hint while the mic records, taken once it ends), quote headers that
// jump to the message, a reply dropped once its message leaves the log, and a play button drawn as a filled disc. A tray
// whose caption goes first as a comment is one send: until its last file, nothing else on the part goes. The owner's long lines (typed, or a voice note's transcript) fold their
// middle behind ✂ ⋯ ✂.
// Usage: check-voice.mjs <c3 checkout> [--shots <dir>]. Prints PASS/FAIL per check; exit 1 on any FAIL.

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawn, execFileSync } from "node:child_process";
import { Browser } from "./cdp.mjs";
import { findChromium } from "./chromium.mjs";

const [checkout = process.cwd(), , shots = ""] = process.argv.slice(2);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const work = fs.mkdtempSync(path.join(os.tmpdir(), "c3-voice-check-"));
const results = [];
const report = (isPass, name, detail) => { results.push(isPass); console.log(`${isPass ? "PASS" : "FAIL"}  ${name.padEnd(9)} ${detail}`); };

// Assets: the checkout's own, with a short part length.
const web = path.join(checkout, "internal/channel/web");
const assets = path.join(work, "assets");
fs.mkdirSync(assets);
for (const name of ["board.html", "board-sdk.js", "board-starter.html"]) fs.copyFileSync(path.join(web, name), path.join(assets, name));
const shellSource = fs.readFileSync(path.join(web, "board.js"), "utf8");
if (!shellSource.includes("segmentMs: 5 * 60 * 1000")) throw new Error("board.js has no 5-minute segmentMs to shorten");
fs.writeFileSync(path.join(assets, "board.js"), shellSource.replace("segmentMs: 5 * 60 * 1000", "segmentMs: 2500"));

const tone = path.join(work, "tone.mp3");
execFileSync("ffmpeg", ["-v", "error", "-f", "lavfi", "-i", "sine=frequency=440:duration=1.5", "-ac", "1", "-ar", "24000", "-c:a", "libmp3lame", "-b:a", "32k", tone]);
const info = path.join(work, "harness.json");
const inboundsPath = path.join(work, "inbounds.jsonl");
const downloadsDir = path.join(work, "downloads");
fs.mkdirSync(downloadsDir);
const harness = spawn("go", ["test", "./internal/channel/web/", "-run", "^TestBoardBrowserHarness$", "-count=1"], {
  cwd: checkout, stdio: "ignore",
  env: { ...process.env, C3_BOARD_HARNESS: info, C3_BOARD_HARNESS_SECONDS: "360", C3_BOARD_HARNESS_ASSETS: assets, C3_BOARD_HARNESS_SPEECH: tone, C3_BOARD_HARNESS_INBOUNDS: inboundsPath },
});
const receivedInbounds = () => (fs.existsSync(inboundsPath) ? fs.readFileSync(inboundsPath, "utf8").trim().split("\n").filter(Boolean).map((line) => JSON.parse(line)) : []);
for (let waited = 0; !fs.existsSync(info); waited += 200) {
  if (waited > 120000) throw new Error("the harness did not start");
  await sleep(200);
}
const { url, cookies, boards, control } = JSON.parse(fs.readFileSync(info, "utf8"));

const wrapper = path.join(work, "chromium");
// The fake mic plays this file on a loop from each capture's start: 0.4 s of nothing at all, as a mic sends while it warms
// up, then faint room noise with 1 s of loud speech-like sound in it (a voiced tone with syllable-rate swells, from 1.5 s),
// so the wave and the ring can be checked without anyone talking.
const speech = path.join(work, "speech.wav");
execFileSync("ffmpeg", ["-v", "error", "-f", "lavfi", "-i",
  "aevalsrc=exprs='if(lt(t,0.4),0,0.012*(random(0)-0.5)+if(between(t,1.5,2.5),(0.45*sin(2*PI*180*t)+0.15*sin(2*PI*540*t))*(0.6+0.4*sin(2*PI*4*t)),0))':s=48000:d=4",
  "-ac", "1", "-c:a", "pcm_s16le", speech]);
// --disable-audio-output: sound goes to a stand-in that takes 16 streams, so a check can use them all up.
fs.writeFileSync(wrapper, `#!/bin/sh\nexec ${JSON.stringify(findChromium())} --disable-audio-output --use-fake-device-for-media-stream --use-fake-ui-for-media-stream --use-file-for-fake-audio-capture=${speech} "$@"\n`, { mode: 0o755 });
process.env.CHROMIUM = wrapper;
const browser = Browser.launch({ width: 390, height: 844 });
const errors = [];
try {
  const session = await browser.newPage();
  let frameSession = null;
  browser.onEvent(({ method, params, sessionId }) => {
    if (sessionId !== session && sessionId !== frameSession) return;
    if (method === "Runtime.exceptionThrown") errors.push(params.exceptionDetails.exception?.description ?? params.exceptionDetails.text);
    if (method === "Target.attachedToTarget" && params.targetInfo.type === "iframe") {
      frameSession = params.sessionId;
      browser.send("Runtime.enable", {}, frameSession).catch(() => {});
    }
  });
  const send = (method, params) => browser.send(method, params, session);
  for (const domain of ["Page", "Runtime", "Network"]) await send(`${domain}.enable`);
  await browser.send("Browser.setDownloadBehavior", { behavior: "allow", downloadPath: downloadsDir }).catch(() => {});
  // Keep what the shell opens to hear the owner: each AudioContext, mic track and track reader, so a check can see what is
  // left open. __readDelayMs holds a reader's first read back.
  await send("Page.addScriptToEvaluateOnNewDocument", { source: `(() => { const media = navigator.mediaDevices; if (!media) return;
    window.__audioContexts = []; window.__mics = []; window.__readers = [];
    window.AudioContext = class extends AudioContext { constructor(...args) { super(...args); __audioContexts.push(this); } };
    const open = media.getUserMedia.bind(media);
    media.getUserMedia = async (constraints) => { const stream = await open(constraints); __mics.push(...stream.getTracks()); return stream; };
    window.MediaStreamTrackProcessor = class extends MediaStreamTrackProcessor { get readable() {
      const stream = super.readable, getReader = stream.getReader.bind(stream);
      stream.getReader = () => { const reader = getReader(), read = reader.read.bind(reader), entry = { isOpen: true, reads: 0 };
        __readers.push(entry);
        reader.closed.catch(() => {}).then(() => { entry.isOpen = false; });
        const held = new Promise((resolve) => setTimeout(resolve, window.__readDelayMs ?? 0));
        reader.read = () => held.then(read).then((result) => { if (!result.done) entry.reads += 1; return result; });
        return reader; };
      return stream; } }; })()` });
  await send("Target.setAutoAttach", { autoAttach: true, waitForDebuggerOnStart: false, flatten: true });
  await send("Emulation.setDeviceMetricsOverride", { width: 390, height: 844, deviceScaleFactor: 2, mobile: true });
  await send("Network.setCookie", { ...cookies[0], url });
  // Narration is on by default; this check plays replies only from their play buttons, so it starts with it off.
  await send("Page.addScriptToEvaluateOnNewDocument", { source: `try { localStorage.setItem("c3.board.readAloud", "off"); } catch { /* the sandboxed frame */ }` });
  await send("Page.navigate", { url: boards.plan });

  async function evaluate(expression, sessionId = session) {
    const result = await browser.send("Runtime.evaluate", { expression, awaitPromise: true, returnByValue: true }, sessionId);
    if (result.exceptionDetails) throw new Error(`threw: ${result.exceptionDetails.exception?.description ?? result.exceptionDetails.text}`);
    return result.result.value;
  }
  const inShell = (expression) => evaluate(expression);
  const inFrame = (expression) => evaluate(expression, frameSession);
  async function until(check, what, ms = 10000) {
    for (const end = Date.now() + ms; Date.now() < end; await sleep(100)) if (await check().catch(() => false)) return true;
    throw new Error(`timed out waiting for ${what}`);
  }
  async function click({ x, y }) {
    for (const type of ["mousePressed", "mouseReleased"]) await send("Input.dispatchMouseEvent", { type, x, y, button: "left", clickCount: 1 });
    await sleep(100);
  }
  const center = (selector) => inShell(`(() => { const r = document.querySelector(${JSON.stringify(selector)}).getBoundingClientRect(); return { x: r.x + r.width / 2, y: r.y + r.height / 2 }; })()`);
  const frameTop = () => inShell(`(() => { const r = document.getElementById("page").getBoundingClientRect(); return { x: r.x, y: r.y }; })()`);
  /** The middle of an element in the frame, in the shell's coordinates. */
  async function inFrameAt(selector) {
    const [top, spot] = [await frameTop(), await inFrame(`(() => { const r = document.querySelector(${JSON.stringify(selector)}).getBoundingClientRect(); return { x: r.x + 20, y: r.y + 16 }; })()`)];
    return { x: top.x + spot.x, y: top.y + spot.y };
  }
  // The shell's own controls: boxes while shown (null when hidden), the sheet's texts, the circle and the panel.
  const ui = () => inShell(`(() => { const box = (id) => { const e = document.getElementById(id); if (!e || e.hidden || !e.checkVisibility()) return null;
      const r = e.getBoundingClientRect(); return { x: r.x, y: r.y, width: r.width, height: r.height }; };
    const text = (id) => document.getElementById(id).textContent;
    const mic = document.getElementById("chat-mic");
    return { chat: box("chat"), title: text("chat-title"), ask: box("chat-ask") ? text("chat-ask") : "", choices: [...document.querySelectorAll("#chat-choices button")].map((b) => b.textContent),
      lines: text("chat-lines"), mic: box("chat-mic"), send: box("chat-send"), field: box("chat-text"), recorder: box("chat-recorder"), pressed: mic.ariaPressed,
      clock: text("chat-clock"), placeholder: document.getElementById("chat-text").placeholder, applies: [...document.querySelectorAll("#chat-lines .apply")].map((b) => b.textContent),
      docked: box("mic"), dockBar: box("recorder"), dockPressed: document.getElementById("mic").ariaPressed, dockClock: text("clock"),
      status: box("status"), frame: box("page"), badge: document.getElementById("badge").hidden ? "" : text("badge"), panel: Boolean(box("panel")),
      unread: [...document.querySelectorAll("#unread button")].map((b) => b.textContent), waiting: text("waiting"), session: text("session"),
      notice: text("notice"), toast: document.getElementById("toast").hidden ? "" : text("toast"), error: box("chat-error") ? text("chat-error") : "",
      reply: box("chat-reply-row") ? text("chat-reply-text") : "", box: document.getElementById("chat-text").value }; })()`);
  /** Mic tracks and track readers still open, and how many readers there have been. */
  const listening = () => inShell(`({ mics: __mics.filter((track) => track.readyState === "live").length, readers: __readers.filter((reader) => reader.isOpen).length, made: __readers.length })`);
  const isRecording = async () => { const now = await ui(); return now.pressed === "true" && /^\d+:\d\d$/.test(now.clock); };
  const log = () => inShell(`fetch(location.pathname + "/state").then((r) => r.json()).then((s) => s.log)`);
  const shot = async (name) => { if (shots) { fs.mkdirSync(shots, { recursive: true }); await sleep(250); fs.writeFileSync(path.join(shots, name), Buffer.from((await send("Page.captureScreenshot", { format: "png" })).data, "base64")); } };
  const isInside = (inner, outer) => inner.x >= outer.x && inner.y >= outer.y && inner.x + inner.width <= outer.x + outer.width && inner.y + inner.height <= outer.y + outer.height;
  const isApart = (a, b) => a.x + a.width <= b.x || b.x + b.width <= a.x || a.y + a.height <= b.y || b.y + b.height <= a.y;
  const round = (box) => box && Object.fromEntries(Object.entries(box).map(([key, value]) => [key, typeof value === "number" ? Math.round(value) : value]));
  const typeInSheet = async (text) => { await inShell(`document.getElementById("chat-text").focus(), true`); await send("Input.insertText", { text }); await sleep(100); };
  const press = async (key) => { for (const type of ["keyDown", "keyUp"]) await send("Input.dispatchKeyEvent", { type, key, code: key, windowsVirtualKeyCode: key === "Escape" ? 27 : 13 }); await sleep(150); };
  const window_ = { x: 0, y: 0, width: 390, height: 844 };
  const settled = () => sleep(650); // past the 500 ms the mic and every sheet button wait after the sheet opens or moves
  const answers = async (part) => (await log()).filter((entry) => entry.dir === "out" && entry.op === "message" && entry.part === part);

  await until(() => inFrame("Boolean(window.c3) && document.querySelector('[data-c3-part]') !== null"), "the page in its frame");
  await until(async () => (await ui()).status !== null, "the status circle");
  await inFrame(`window.__seen = { chat: [], reveal: [] }; c3.on("chat", (e) => __seen.chat.push(e.part)); c3.on("reveal", (e) => { __seen.reveal.push(e.part); return false; }); true`);
  await sleep(300);
  const idle = await ui();
  report(!idle.chat && !idle.docked && idle.frame.width === 390 && idle.frame.height === 844 && idle.status.x + idle.status.width <= 390 && idle.status.y < 20 && !idle.badge, "closed",
    `nothing open -> sheet ${idle.chat ? "shown" : "hidden"}, docked mic ${idle.docked ? "shown" : "hidden"}, frame ${JSON.stringify(round(idle.frame))}, circle ${JSON.stringify(round(idle.status))}, badge "${idle.badge}"`);

  // The page can't hear: no microphone in the frame, and no frame message starts the recorder.
  const framed = await inFrame(`navigator.mediaDevices ? navigator.mediaDevices.getUserMedia({ audio: true }).then(() => "opened", (e) => e.name) : "no mediaDevices"`);
  const before = (await log()).length;
  await inFrame(`parent.postMessage({ op: "act", call: 900, body: { op: "voice", part: "1" } }, "*"), parent.postMessage({ op: "record", call: 901 }, "*"), true`);
  await sleep(500);
  report(framed !== "opened" && (await log()).length === before && (await ui()).pressed === "false", "page", `frame getUserMedia -> ${framed}; frame "act voice" and "record" messages -> log ${before} -> ${(await log()).length}`);

  // A tap on a part (c3.threads()) opens C3's own sheet: the part's title, an empty box with the mic where Send goes.
  await click(await inFrameAt('[data-c3-part="1"] p'));
  await until(async () => (await ui()).chat !== null, "the chat sheet");
  await sleep(300);
  const empty = await ui();
  await shot("chat-empty.png");
  report(empty.title === "1 First part" && empty.mic && !empty.send && empty.field && isApart(empty.chat, empty.status) && Math.round(empty.chat.y + empty.chat.height) === 844
    && /Type, or tap the mic/.test(empty.lines) && JSON.stringify(await inFrame("__seen.chat")) === '["1"]', "open",
    `tap part 1 -> sheet ${JSON.stringify(round(empty.chat))} titled "${empty.title}", mic ${JSON.stringify(round(empty.mic))}, Send ${empty.send ? "shown" : "hidden"}; page heard chat ${JSON.stringify(await inFrame("__seen.chat"))}`);

  // Typing turns the mic into Send; Send posts the comment, the agent's answer lands in the thread; an empty box has the mic.
  // Every button in the sheet takes a tap only once the sheet has sat still for 500 ms after it opened (a page chooses
  // when it opens): the owner reads and types first, so this check waits that long before its taps on the sheet.
  await settled();
  await typeInSheet("Keep the intro short.");
  const typing = await ui();
  await shot("chat-typing.png");
  await click(await center("#chat-send"));
  await until(async () => /Answer to msg \d+ on part "1"/.test((await ui()).lines), "the agent's answer in the thread");
  const answered = await ui();
  const comment = (await log()).find((entry) => entry.op === "comment" && entry.part === "1");
  report(!typing.mic && typing.send && comment?.text === "Keep the intro short." && answered.mic && !answered.send && /Keep the intro short\./.test(answered.lines), "typing",
    `text in the box -> mic ${typing.mic ? "shown" : "hidden"}, Send ${typing.send ? "shown" : "hidden"}; Send -> log comment ${JSON.stringify(comment && { part: comment.part, text: comment.text })}; `
    + `emptied -> mic ${answered.mic ? "back" : "gone"}; thread "${answered.lines.slice(0, 120)}"`);

  // An owner's long line folds as the web chat folds a voice note's transcript: its first lines, ✂ ⋯ ✂, its last line. A
  // tap unfolds the middle in place, it stays open when the sheet is drawn again, and another tap folds it. A short line
  // stays whole. The button says what it does and controls the folded middle.
  /** The owner's last row whose text starts with text: its fold button (label, state, the part it controls), the parts
   *  shown, all its parts' text, its height. */
  const foldOf = (text) => inShell(`(() => { const row = [...document.querySelectorAll("#chat-lines .msg.mine")].findLast((r) => r.querySelector(".body")?.textContent.startsWith(${JSON.stringify(text)}));
    if (!row) return null; const body = row.querySelector(".body"), button = body.querySelector(".fold"), parts = [...body.children].filter((e) => e.tagName === "DIV");
    button?.scrollIntoView({ block: "center" });
    return { button: button?.textContent ?? null, expanded: button?.ariaExpanded ?? null, label: button?.ariaLabel ?? null,
      controlsMiddle: button?.ariaControlsElements?.length === 1 && button.ariaControlsElements[0] === parts[1], shown: parts.filter((e) => e.checkVisibility()).map((e) => e.textContent),
      text: parts.map((e) => e.textContent).join(" "), height: Math.round(row.getBoundingClientRect().height), isSending: row.querySelector(".meta").textContent.startsWith("sending…"),
      isRedrawn: !row.__seen, at: button && (() => { const r = button.getBoundingClientRect(); row.__seen = true; return { x: r.x + r.width / 2, y: r.y + r.height / 2 }; })() }; })()`);
  const sameWords = (a, b) => a.replace(/\s+/g, " ").trim() === b.replace(/\s+/g, " ").trim();
  const longLine = `Long note: ${"the intro should say what the board is for, who reads it and what they decide on it. ".repeat(8).trim()} The end.`;
  await typeInSheet(longLine);
  await click(await center("#chat-send"));
  await until(async () => (await answers("1")).length === 2, "the answer to the long line");
  await sleep(300);
  const folded = await foldOf("Long note:");
  const shortFold = await foldOf("Keep the intro short.");
  await shot("chat-fold.png");
  await click(await center("#chat-lines .fold"));
  await sleep(300);
  const unfoldedRow = await foldOf("Long note:");
  await shot("chat-fold-open.png");
  await send("Emulation.setEmulatedMedia", { features: [{ name: "prefers-color-scheme", value: "dark" }] });
  await shot("chat-fold-open-dark.png");
  await send("Emulation.setEmulatedMedia", { features: [] });
  await press("Escape");
  await until(async () => (await ui()).chat === null, "Escape to shut the sheet");
  await inFrame(`c3.chat("1"), true`);
  await until(async () => (await ui()).chat !== null, "part 1's sheet again");
  await sleep(300);
  const redrawn = await foldOf("Long note:");
  await settled();
  await click(await center("#chat-lines .fold"));
  await sleep(300);
  const refolded = await foldOf("Long note:");
  report(folded?.button === "✂ ⋯ ✂" && folded.expanded === "false" && folded.shown.length === 2 && folded.shown[0].startsWith("Long note:") && folded.shown[1].endsWith("The end.")
    && sameWords(folded.text, longLine) && shortFold?.button === null && unfoldedRow?.expanded === "true" && unfoldedRow.shown.length === 3 && unfoldedRow.height > folded.height
    && redrawn?.expanded === "true" && redrawn.shown.length === 3 && refolded?.expanded === "false" && refolded.shown.length === 2 && refolded.height === folded.height
    && folded.label === "Show the whole message" && folded.controlsMiddle && unfoldedRow.label === "Fold the message" && redrawn.label === "Fold the message"
    && refolded.label === "Show the whole message", "fold",
    `a ${longLine.length}-character line -> "${folded?.shown[0].slice(0, 40)}…" ${folded?.button} "…${folded?.shown[1].slice(-30)}" (${folded?.height} px, every word kept ${folded && sameWords(folded.text, longLine)}); `
    + `a short line -> button ${shortFold?.button}; tap -> expanded ${unfoldedRow?.expanded}, ${unfoldedRow?.shown.length} parts, ${unfoldedRow?.height} px; `
    + `sheet shut and opened -> expanded ${redrawn?.expanded}; tap again -> expanded ${refolded?.expanded}, ${refolded?.height} px; `
    + `button labelled "${folded?.label}" -> "${unfoldedRow?.label}", controls the middle ${folded?.controlsMiddle}`);

  // A long line still sending, unfolded, stays open when the sheet is drawn again and once it is in the log. C3's answer
  // to the send is held back (the browser holds the request), so the line stays "sending…" while the page asks for the
  // open chat again, which redraws the sheet.
  const sendingLine = `Sending note: ${"keep this open while it goes out and after it lands in the thread. ".repeat(6).trim()} Sent.`;
  let heldAct = null;
  const stopHolding = browser.onEvent(({ method, params, sessionId }) => {
    if (method !== "Fetch.requestPaused" || sessionId !== session) return;
    if (!heldAct && (params.request.postData ?? "").includes("Sending note:")) heldAct = params.requestId;
    else browser.send("Fetch.continueRequest", { requestId: params.requestId }, session).catch(() => {});
  });
  await send("Fetch.enable", { patterns: [{ urlPattern: "*/board/plan/act", requestStage: "Request" }] });
  await typeInSheet(sendingLine);
  await click(await center("#chat-send"));
  await until(async () => heldAct !== null && (await foldOf("Sending note:"))?.isSending, "the long line held while sending");
  await click((await foldOf("Sending note:")).at);
  await sleep(300);
  const openedSending = await foldOf("Sending note:");
  await inFrame(`c3.chat("1"), true`);
  await sleep(300);
  const redrawnSending = await foldOf("Sending note:");
  await send("Fetch.continueRequest", { requestId: heldAct });
  await until(async () => (await log()).some((entry) => entry.op === "comment" && entry.text === sendingLine), "the sent line in the log");
  const sentLine = (await log()).find((entry) => entry.op === "comment" && entry.text === sendingLine);
  await until(async () => (await answers("1")).some((entry) => entry.reply_to === sentLine.id), "the answer to the sent line");
  await sleep(300);
  const landed = await foldOf("Sending note:");
  stopHolding();
  await send("Fetch.disable");
  report(openedSending?.isSending && openedSending.expanded === "true" && redrawnSending?.isRedrawn && redrawnSending.isSending && redrawnSending.expanded === "true"
    && landed?.isRedrawn && !landed.isSending && landed.expanded === "true" && landed.shown.length === 3, "foldsend",
    `a long line held while sending -> tap -> expanded ${openedSending?.expanded}; the sheet redrawn (a new row ${redrawnSending?.isRedrawn}, still sending ${redrawnSending?.isSending}) -> expanded ${redrawnSending?.expanded}; `
    + `sent and answered -> expanded ${landed?.expanded}, ${landed?.shown.length} parts shown`);

  // A mic the page just made appear takes no tap for 500 ms (a page can't slide it under a finger).
  await press("Escape");
  await until(async () => (await ui()).chat === null, "Escape to shut the sheet");
  await inFrame(`c3.chat("1"), true`);
  await until(async () => (await ui()).mic !== null, "the mic in the reopened sheet");
  await click(await center("#chat-mic"));
  await sleep(400);
  const early = await ui();
  // A press that began before the mic settled and ended after it: judged by where and when it went down.
  await press("Escape");
  await until(async () => (await ui()).chat === null, "Escape to shut the sheet");
  await inFrame(`c3.chat("1"), true`);
  await until(async () => (await ui()).mic !== null, "the mic in the sheet again");
  const spot = await center("#chat-mic");
  await send("Input.dispatchMouseEvent", { type: "mousePressed", ...spot, button: "left", clickCount: 1 });
  await sleep(700);
  await send("Input.dispatchMouseEvent", { type: "mouseReleased", ...spot, button: "left", clickCount: 1 });
  await sleep(300);
  const straddled = await ui();
  await settled();
  await click(await center("#chat-mic"));
  await until(isRecording, "recording after the mic settled");
  await sleep(900); // the whole step stays under the shortened 2.5 s part, so this note is one part
  // The wave's bar heights, from its pixels: bars of different heights mean it follows the level, not a fixed pattern.
  const waveBars = (id) => inShell(`(() => { const c = document.getElementById(${JSON.stringify(id)}); const d = c.getContext("2d").getImageData(0, 0, c.width, c.height).data;
    const heights = []; for (let x = 0; x < c.width; x++) { let n = 0; for (let y = 0; y < c.height; y++) if (d[(y * c.width + x) * 4 + 3]) n++; if (n) heights.push(n); }
    return { inked: heights.length, low: Math.min(...heights), high: Math.max(...heights), key: heights.join() }; })()`);
  const wave = await waveBars("chat-wave");
  await sleep(300);
  const wave2 = await waveBars("chat-wave");
  const recordingUi = await ui();
  await shot("chat-recording.png");
  report(early.pressed === "false" && straddled.pressed === "false" && recordingUi.recorder && !recordingUi.field && recordingUi.mic && wave.inked > 20 && wave2.inked > wave.inked
    && /^0:0[01]$/.test(recordingUi.clock), "record",
    `tap 0.1 s after the page opened the sheet -> ${early.pressed === "true" ? "RECORDING" : "ignored"}; pressed at once, released 0.7 s later -> ${straddled.pressed === "true" ? "RECORDING" : "ignored"}; after it settled -> recording ${recordingUi.clock}, box gave way to ${JSON.stringify(round(recordingUi.recorder))}; `
    + `wave ${wave.inked} -> ${wave2.inked} inked columns (moving)`);

  // Stop and send: the row reads Sending…, Transcribing…, then the transcript; then the agent answers.
  await inShell(`window.__voiceStates = []; new MutationObserver(() => { const rows = [...document.querySelectorAll("#chat-lines .msg.mine")].filter((r) => r.querySelector(".label"));
    const text = rows.at(-1)?.querySelector(".body")?.textContent; if (text && __voiceStates.at(-1) !== text) __voiceStates.push(text); }).observe(document.getElementById("chat-lines"), { childList: true, subtree: true }); true`);
  await click(await center("#chat-mic"));
  await until(async () => /harness transcript of[\s\S]*Answer to msg/.test((await ui()).lines), "the transcript, then the answer, in the thread");
  const states = await inShell("__voiceStates");
  const voices = (await log()).filter((entry) => entry.op === "voice" || entry.status);
  report(states.includes("Transcribing…") && /harness transcript of \d+ bytes/.test(states.at(-1)) && voices[0]?.part === "1" && voices[1]?.status === "heard", "voicerow",
    `the voice row read ${JSON.stringify(states)}; log ${JSON.stringify(voices.map(({ id, op, part, status }) => ({ id, op, part, status })))}`);

  await settled();
  await click(await center("#chat-mic"));
  await until(isRecording, "recording again");
  await click(await center("#chat-mic"));
  await sleep(400);
  const short = await ui();
  const afterShort = (await log()).length;
  report(short.toast === "Too short: nothing sent." && !short.badge, "short", `tap, tap -> toast "${short.toast}", badge "${short.badge}"`);

  await settled();
  await click(await center("#chat-mic"));
  await until(isRecording, "recording to cancel");
  await sleep(800);
  await click(await center("#chat-cancel"));
  await sleep(1200);
  const cancelled = await ui();
  const afterCancel = await listening();
  report((await log()).length === afterShort && cancelled.pressed === "false" && !cancelled.recorder && cancelled.mic && cancelled.field, "cancel",
    `Cancel -> log ${afterShort} -> ${(await log()).length}, box back ${Boolean(cancelled.field)}, mic ${cancelled.mic ? "back" : "gone"}`);

  // While the mic records, the page can't redraw the sheet either (it already can't shut or switch it): a page that calls
  // c3.chat on the recording's part every 300 ms, a new quote each time, is refused ("recording"), so Cancel never waits
  // on a change the page made and takes the owner's first tap; and no quote the page gave meanwhile rides the next comment.
  await settled();
  await inShell(`(() => { window.__acts = []; const real = window.fetch;
    window.fetch = (input, init) => { try { if (String(input).endsWith("/act") && init?.body) window.__acts.push(JSON.parse(init.body)); } catch {} return real(input, init); };
    window.__unspy = () => { window.fetch = real; }; return true; })()`);
  await click(await center("#chat-mic"));
  await until(isRecording, "recording under the page's storm");
  await sleep(300);
  await inFrame(`window.__stormAnswers = []; window.__n = 0; window.__storm = setInterval(() => c3.chat("1", { quote: "q" + (++window.__n) })
    .then(() => __stormAnswers.push("ok"), (e) => __stormAnswers.push(e.message)), 300); true`);
  await sleep(1200);
  const stormQuote = await inShell(`document.getElementById("chat-quote-row").hidden ? "" : document.getElementById("chat-quote").textContent`);
  await inFrame(`(clearInterval(window.__storm), true)`);
  await click(await center("#chat-cancel"));
  await sleep(250);
  const stormCancel = (await ui()).pressed;
  for (let i = 0; i < 4 && (await ui()).pressed === "true"; i++) { await click(await center("#chat-cancel")); await sleep(250); }
  const stormAnswers = await inFrame("__stormAnswers");
  await settled();
  await typeInSheet("after the storm");
  await sleep(700); // past the settle time
  await click(await center("#chat-send"));
  await until(async () => (await log()).some((entry) => entry.op === "comment" && entry.text === "after the storm"), "the comment after the storm", 8000).catch(() => {});
  const afterStorm = (await log()).find((entry) => entry.op === "comment" && entry.text === "after the storm");
  const stormAct = (await inShell("window.__acts")).find((act) => act.op === "comment" && act.text === "after the storm");
  await inShell("window.__unspy(), true");
  const stormEnd = await ui();
  report(stormCancel === "false" && stormAnswers.length >= 3 && stormAnswers.every((answer) => answer === "recording") && stormQuote === "" && Boolean(stormAct) && !("quote" in stormAct), "recstorm",
    `recording, the page's c3.chat("1", {quote}) every 300 ms -> ${JSON.stringify(stormAnswers)}, quote shown "${stormQuote}"; the first tap on Cancel -> recording ${stormCancel}; `
    + `the next comment ${stormAct ? `went with quote ${JSON.stringify(stormAct.quote)}` : `DIDN'T GO (recording ${stormEnd.pressed}, box "${stormEnd.box}", line "${stormEnd.error}")`}`);
  if (afterStorm) await until(async () => (await answers("1")).some((entry) => entry.reply_to === afterStorm.id), "the answer to the comment after the storm");
  else {
    for (let i = 0; i < 3 && (await ui()).pressed === "true"; i++) { await sleep(700); await click(await center("#chat-cancel")); await sleep(300); }
    await inShell(`(() => { const box = document.getElementById("chat-text"); box.value = ""; box.dispatchEvent(new Event("input")); return true; })()`);
  }

  await settled();
  const beforeLong = await listening();
  await click(await center("#chat-mic"));
  await until(isRecording, "a long recording");
  await inFrame(`c3.chat(null).then(() => "shut", (e) => e.message)`).then((answer) => { globalThis.closeWhileRecording = answer; });
  await sleep(6200);
  const stillRecording = (await ui()).pressed;
  await click(await center("#chat-mic"));
  await until(async () => (await log()).filter((entry) => entry.op === "voice").length === 4 && (await log()).filter((entry) => entry.status === "heard").length === 4, "three parts heard", 15000);
  const afterLong = await listening();
  const parts = (await log()).filter((entry) => entry.op === "voice").slice(1).map(({ segment, has_more }) => `${segment}${has_more ? "+" : ""}`);
  report(stillRecording === "true" && parts.join(",") === "1+,2+,3" && globalThis.closeWhileRecording === "recording", "parts",
    `6.2 s at 2.5 s parts -> recording still on (${stillRecording}); voice acts ${parts.join(", ")}; the page shutting the sheet meanwhile -> ${globalThis.closeWhileRecording}`);

  // A voice note's long transcript folds the same way: the owner's long voice notes are what made the thread a wall.
  const longTranscript = `Spoken note: ${"keep the old flow for a week and then move everyone over to the new one. ".repeat(8).trim()} That is all.`;
  fs.writeFileSync(control, `transcript plan ${longTranscript}\n`);
  await until(async () => !fs.existsSync(control), "the harness to take the transcript");
  await settled();
  await click(await center("#chat-mic"));
  await until(isRecording, "recording the long note");
  await sleep(900);
  await click(await center("#chat-mic"));
  await until(async () => (await log()).some((entry) => entry.status === "heard" && entry.text === longTranscript), "the long transcript", 15000);
  await sleep(300);
  const voiceFold = await foldOf("Spoken note:");
  await shot("chat-fold-voice.png");
  report(voiceFold?.button === "✂ ⋯ ✂" && voiceFold.expanded === "false" && voiceFold.shown.length === 2 && voiceFold.shown[1].endsWith("That is all.") && sameWords(voiceFold.text, longTranscript), "foldvoice",
    `a ${longTranscript.length}-character transcript -> "${voiceFold?.shown[0].slice(0, 40)}…" ${voiceFold?.button} "…${voiceFold?.shown[1]?.slice(-30)}", expanded ${voiceFold?.expanded}`);

  // After a part has gone out, the recording always ends with a last part the session sees.
  const voiceActs = async () => (await log()).filter((entry) => entry.op === "voice");
  const describe = (acts) => acts.map(({ segment, has_more, status }) => `${segment}${has_more ? "+" : ""}${status ? ` ${status}` : ""}`).join(", ");
  async function recordPastOnePart() {
    const before = (await voiceActs()).length;
    await settled();
    await click(await center("#chat-mic"));
    await until(isRecording, "recording past one part");
    await until(async () => (await voiceActs()).length === before + 1, "part 1 to go out", 8000);
    return before;
  }
  let partsBefore = await recordPastOnePart();
  await click(await center("#chat-cancel"));
  await until(async () => (await voiceActs()).length === partsBefore + 2, "the cancelled last part", 8000);
  const cancelledParts = (await voiceActs()).slice(partsBefore);
  const cancelNote = (await ui()).toast;
  report(describe(cancelledParts) === "1+, 2 cancelled" && cancelNote === "Recording cancelled after part 1.", "cancel+",
    `a part out, then Cancel -> voice acts ${describe(cancelledParts)}; toast "${cancelNote}"`);

  await inShell(`(() => { const real = window.fetch; window.fetch = (url, init) => { const headers = init?.headers ?? {};
    const isLastAudio = headers["X-Voice-Segment"] === "2" && !headers["X-Voice-More"] && !headers["X-Voice-Unsent"];
    return isLastAudio ? Promise.resolve(new Response('{"error":"unreadable"}', { status: 422, headers: { "Content-Type": "application/json" } })) : real(url, init); };
    window.__restoreFetch = () => { window.fetch = real; }; return true; })()`);
  partsBefore = await recordPastOnePart();
  await click(await center("#chat-mic"));
  await until(() => inShell(`Boolean(document.querySelector(".voice-resend") && document.querySelector(".voice-download") && document.querySelector(".voice-discard"))`), "the refused part 2 row with Resend, Download, Discard", 8000);
  await inShell("window.__restoreFetch(), true");
  const refusedNote = await ui();
  const hasActionsBeforeDiscard = await inShell(`({
    resend: Boolean(document.querySelector(".voice-resend")),
    download: Boolean(document.querySelector(".voice-download")),
    discard: Boolean(document.querySelector(".voice-discard")),
  })`);
  await settled();
  await click(await center(".voice-discard"));
  await until(async () => (await voiceActs()).length === partsBefore + 2, "the discarded refused part 2 line", 8000);
  const refusedParts = (await voiceActs()).slice(partsBefore);
  report(describe(refusedParts) === "1+, 2 refused" && hasActionsBeforeDiscard.resend && hasActionsBeforeDiscard.download && hasActionsBeforeDiscard.discard
    && refusedNote.notice.startsWith("Part 2 not sent: C3 couldn't read the recording.") && !refusedNote.badge, "refused",
    `a part out, then the last part refused (422) -> kept with Resend/Download/Discard (${JSON.stringify(hasActionsBeforeDiscard)}); after Discard -> voice acts ${describe(refusedParts)}; notice "${refusedNote.notice}" (no badge: "${refusedNote.badge}")`);

  // The wave and the ring follow the voice (the fake mic's file: nothing, room noise, 1 s loud, room noise). Quiet draws
  // round dots, the loud second tall bars; the ring behind the mic swells while it is loud and the button doesn't move,
  // so a tap on it while the ring is large still stops the recording.
  /** Records the fake mic's file once and stops: the bars drawn, the ring, and whether the mic kept its place. */
  async function recordWave(shots = false) {
    await settled();
    await click(await center("#chat-mic"));
    await until(isRecording, "recording the loud second");
    const sample = () => inShell(`(() => { const mic = document.getElementById("chat-mic"), r = mic.getBoundingClientRect();
      return { ring: Number(getComputedStyle(mic).getPropertyValue("--level")) || 0, x: r.x, y: r.y,
        outside: document.elementFromPoint(r.x - 6, r.y + r.height / 2) === mic }; })()`);
    const { x, y } = await sample();
    const rings = [];
    let movedOrWider = false, isLoudShot = false;
    for (const started = Date.now(); Date.now() - started < 3800; await sleep(40)) {
      const now = await sample();
      rings.push({ at: Date.now() - started, ring: now.ring });
      movedOrWider ||= now.x !== x || now.y !== y || now.outside;
      if (shots && now.ring > 0.6 && !isLoudShot) {
        isLoudShot = true;
        await shot("chat-recording-loud.png");
      }
    }
    if (shots) await shot("chat-recording-quiet.png");
    const bars = await inShell(`(() => { const c = document.getElementById("chat-wave"), d = c.getContext("2d").getImageData(0, 0, c.width, c.height).data, runs = [];
      for (let x = 0, run = null; x <= c.width; x++) { let n = 0; for (let y = 0; x < c.width && y < c.height; y++) if (d[(y * c.width + x) * 4 + 3] > 128) n++;
        if (n && !run) runs.push(run = { height: n }); else if (n) run.height = Math.max(run.height, n); else run = null; }
      const dot = 3 * devicePixelRatio; return runs.map((bar) => (bar.height <= dot + 2 ? "d" : bar.height >= c.height / 2 ? "T" : "m")).join(""); })()`);
    await click(await center("#chat-mic")); // the ring is the voice's, not the button's: this tap stops the recording
    await until(async () => (await ui()).pressed === "false", "the tap to stop the recording");
    const loud = Math.max(...rings.map(({ ring }) => ring)), quiet = Math.min(...rings.filter(({ at }) => at > 3100).map(({ ring }) => ring));
    return { follows: /d{5,}[dm]*T{5,}[Tm]*d{5,}/.test(bars) && loud > quiet + 0.4, movedOrWider,
      text: `bars, oldest first (d dot, T tall, m between): ${bars}; ring ${loud.toFixed(2)} while loud, ${quiet.toFixed(2)} in the last quiet` };
  }
  const loudness = await recordWave(true);
  report(loudness.follows && !loudness.movedOrWider, "loudness", `${loudness.text}; `
    + `the mic ${loudness.movedOrWider ? "MOVED or took taps outside itself" : "stayed put and took no taps outside itself"}; a tap stopped the recording`);

  // Android Chrome's speaker stream can fail as the mic opens, and an AudioContext then stays suspended for good (seen on
  // a phone: flat dots, no ring). Here every stream is taken, that of a context the shell already had too, so any context it
  // records with fails the same way.
  const shellContexts = await inShell("__audioContexts.length");
  const spare = await inShell(`(async () => { await Promise.all(__audioContexts.map((context) => context.suspend())); window.__taken = Array.from({ length: 16 }, () => new AudioContext()); await new Promise((resolve) => setTimeout(resolve, 500));
    const spare = new AudioContext(); await new Promise((resolve) => setTimeout(resolve, 500)); __taken.push(spare); return spare.state; })()`);
  const noSpeaker = [await recordWave(), await recordWave()];
  const afterNoSpeaker = await listening();
  await inShell(`Promise.all(__taken.map((context) => context.close())).then(() => true)`);
  report(spare === "suspended" && noSpeaker.every(({ follows }) => follows), "nospeaker",
    `every speaker stream taken (one more context: ${spare}), two recordings in a row -> ${noSpeaker.map(({ text }) => text).join(" | ")}`);
  report(shellContexts === 0, "nocontext", `AudioContexts the shell made for its recordings so far: ${shellContexts}`);

  // However a recording ends, the mic is off and nothing reads it any more; a long one keeps one reader over its parts.
  await inShell("window.__readDelayMs = 1500, true");
  await settled();
  await click(await center("#chat-mic"));
  await until(isRecording, "recording with a slow reader");
  await sleep(700);
  await click(await center("#chat-mic"));
  await until(async () => (await ui()).pressed === "false", "the tap to stop before the first read");
  await sleep(1500); // past the held read
  const afterSlow = { ...await listening(), reads: await inShell("__readers.at(-1)?.reads") };
  await inShell("window.__readDelayMs = 0, true");
  const ended = { "two in a row": afterNoSpeaker, cancelled: afterCancel, "cut into parts": afterLong, "stopped before the first read": afterSlow };
  report(Object.values(ended).every(({ mics, readers }) => mics === 0 && readers === 0) && afterLong.made === beforeLong.made + 1 && afterSlow.reads === 0, "micoff",
    `left open -> ${Object.entries(ended).map(([how, { mics, readers }]) => `${how}: ${mics} mics, ${readers} readers`).join("; ")}; readers for the long one ${afterLong.made - beforeLong.made}, reads by the stopped one ${afterSlow.reads}`);

  // The microphone permission withdrawn mid-word: the browser ends the mic's track, and the recording ends with it. What was
  // heard goes out once, and nothing goes on showing a voice.
  const setMicrophone = (setting) => browser.send("Browser.setPermission", { permission: { name: "microphone" }, setting, origin: new URL(url).origin });
  const ringNow = () => inShell(`Number(getComputedStyle(document.getElementById("chat-mic")).getPropertyValue("--level")) || 0`);
  const lastBeforeGone = (await voiceActs()).at(-1).id;
  await settled();
  await click(await center("#chat-mic"));
  await until(isRecording, "recording until the mic goes away");
  await until(async () => (await ringNow()) > 0.6, "the loud second");
  await setMicrophone("denied");
  const sinceGone = async () => (await voiceActs()).filter((entry) => entry.id > lastBeforeGone);
  const isHeard = async () => { const last = (await sinceGone()).at(-1); return Boolean(last) && !last.has_more && (await log()).some((entry) => entry.id === last.id && entry.status === "heard"); };
  await until(isHeard, "what was heard to arrive", 6000).catch(() => {});
  await sleep(1000); // a second ending would send again
  const gone = { ...await listening(), ring: await ringNow(), pressed: (await ui()).pressed, isHeard: await isHeard(), lasts: (await sinceGone()).filter((entry) => !entry.has_more).length };
  if (gone.pressed === "true") await click(await center("#chat-mic"));
  await setMicrophone("granted");
  report(gone.pressed === "false" && gone.isHeard && gone.lasts === 1 && gone.ring === 0 && gone.mics === 0 && gone.readers === 0, "micgone",
    `the mic's permission withdrawn mid-word -> recording ${gone.pressed}, what was heard ${gone.isHeard ? "arrived" : "DIDN'T ARRIVE"}, last parts ${gone.lasts}, ring ${gone.ring}; ${gone.mics} mics and ${gone.readers} readers open`);

  // A recorder that won't start: the mic goes off again, the shell says so, and the next tap records.
  await settled();
  await inShell(`(() => { const real = MediaRecorder.prototype.start; window.__restoreStart = () => { MediaRecorder.prototype.start = real; };
    MediaRecorder.prototype.start = () => { throw new DOMException("no encoder", "NotSupportedError"); }; return true; })()`);
  await click(await center("#chat-mic"));
  await sleep(1000);
  const unstarted = { ...await listening(), ...await ui(), ring: await ringNow() };
  await inShell("window.__restoreStart(), true");
  if (unstarted.pressed === "true") await click(await center("#chat-cancel"));
  await settled();
  await click(await center("#chat-mic"));
  const recordsAgain = await until(isRecording, "recording again after the recorder failed").catch(() => false);
  await click(await center("#chat-cancel"));
  report(unstarted.pressed === "false" && Boolean(unstarted.field) && unstarted.mics === 0 && unstarted.readers === 0 && unstarted.ring === 0
    && unstarted.toast === "Recording didn't start in this browser. Try again." && recordsAgain, "norecorder",
    `the recorder throws -> recording ${unstarted.pressed}, ${unstarted.mics} mics and ${unstarted.readers} readers open, toast "${unstarted.toast}", notice "${unstarted.notice}"; the next tap records: ${recordsAgain}`);

  // A proposal: the agent's [apply: …] line is drawn as one button; it approves that answer on this part, and the page
  // the agent sends for it shuts the sheet so the owner sees the change.
  // The harness still answers the parts above; a later answer would rightly take the proposal's button away.
  for (let last = -1, now = (await log()).length; now !== last; await sleep(1500)) [last, now] = [now, (await log()).length];
  await typeInSheet("Please propose a shorter intro.");
  await click(await center("#chat-send"));
  await until(async () => (await ui()).applies.length === 1, "the proposal's button");
  const proposal = await ui();
  await shot("chat-proposal.png");
  const proposed = (await answers("1")).at(-1);
  await click(await center("#chat-lines .apply"));
  await until(async () => (await ui()).chat === null, "the sheet to shut for the new page", 8000);
  await until(() => inFrame(`document.querySelector('[data-c3-part="1"]').textContent.includes("approved")`), "the part to change in place");
  const approved = (await log()).find((entry) => entry.op === "approve");
  await inFrame(`c3.chat("1"), true`);
  await until(async () => /You approved “Make it so”\./.test((await ui()).lines), "the approve's note in the reopened chat");
  report(JSON.stringify(proposal.applies) === '["Make it so"]' && !proposal.lines.includes("[apply:") && approved?.ref === proposed.id && approved.part === "1", "proposal",
    `answer with [apply: Make it so] -> buttons ${JSON.stringify(proposal.applies)}, marker line ${proposal.lines.includes("[apply:") ? "shown" : "hidden"}; tap -> log approve ${JSON.stringify(approved && { ref: approved.ref, part: approved.part })}; page changed, sheet shut`);

  // The page's own title, line and quick answers; a quick answer is a tap on that part.
  await inFrame(`c3.chat("2", { title: "Second part", ask: "Keep this part as it is?", choices: ["Keep", "Drop"] }), true`);
  await until(async () => (await ui()).choices.length === 2, "the quick answers");
  await settled();
  await click(await center("#chat-choices button"));
  await until(async () => (await answers("2")).length === 1, "the answer to the choice");
  const tap = (await log()).find((entry) => entry.op === "tap");
  const chose = await ui();
  report(chose.title === "Second part" && chose.ask === "Keep this part as it is?" && tap?.part === "2" && tap.text === "Keep" && /Keep/.test(chose.lines), "choice",
    `c3.chat("2", {title, ask, choices}) -> "${chose.title}" / "${chose.ask}" / ${JSON.stringify(chose.choices)}; tap Keep -> log ${JSON.stringify(tap && { op: tap.op, part: tap.part, text: tap.text })}`);

  // A reply's play button plays it on the shell's player. It is a filled disc (32 px seen, 44 px to tap) with a play
  // triangle, a spinner while C3 makes the audio and two bars while it plays (CSS draws them; sampled every 20 ms).
  await until(async () => (await inShell(`document.querySelectorAll("#chat-lines .play").length`)) > 0, "a play button");
  const playLook = () => inShell(`(() => { const b = document.querySelector("#chat-lines .msg:not(.mine) .play"), r = b.getBoundingClientRect(), disc = getComputedStyle(b, "::before");
    return { hit: Math.round(r.width) + "x" + Math.round(r.height), disc: disc.width + " " + disc.height + " " + disc.borderRadius + " " + disc.backgroundColor, label: b.ariaLabel, text: b.textContent }; })()`);
  const idlePlay = await playLook();
  await inShell(`window.__icons = []; window.__sampleIcon = () => { const b = document.querySelector("#chat-lines .msg:not(.mine) .play"); if (!b) return;
    const s = getComputedStyle(b, "::after"), icon = s.animationName === "spin" ? "spinner" : s.clipPath.startsWith("polygon") ? "triangle" : s.borderLeftWidth !== "0px" ? "bars" : "none";
    if (__icons.at(-1) !== icon) __icons.push(icon); }; __sampleIcon(); window.__iconTimer = setInterval(__sampleIcon, 20); true`);
  await click(await center("#chat-lines .msg:not(.mine) .play"));
  await until(() => inShell(`!document.getElementById("player").paused && Boolean(document.querySelector("#chat-lines .play[aria-label='Stop spoken reply']"))`), "the reply to play");
  const playing = await inShell(`({ src: document.getElementById("player").currentSrc.replace(location.origin, ""), label: document.querySelector("#chat-lines .play[aria-label='Stop spoken reply']")?.ariaLabel ?? "" })`);
  await shot("chat-play.png");
  const icons = await inShell("clearInterval(__iconTimer), __icons");
  report(/^\/board\/plan\/audio\/[0-9a-f]{32}$/.test(playing.src) && playing.label === "Stop spoken reply" && idlePlay.hit === "44x44" && /^32px 32px 50% rgb/.test(idlePlay.disc)
    && !idlePlay.disc.endsWith("rgba(0, 0, 0, 0)") && idlePlay.text === "" && icons.join() === "triangle,spinner,bars", "play",
    `button ${idlePlay.hit} to tap, disc "${idlePlay.disc}", "${idlePlay.label}"; tap -> icons ${icons.join(" -> ")}, player ${playing.src}, "${playing.label}"`);
  await sleep(1800);

  // Files. The paperclip opens the browser's own picker (a real tap); the box's text goes with the file as its caption and
  // the box clears; the row shows 📎 name · size, the caption and the upload's progress, then its time; the agent answers.
  await inFrame(`c3.chat("1"), true`);
  await until(async () => (await ui()).title === "1 First part", "part 1's chat");
  await settled();
  await send("Page.setInterceptFileChooserDialog", { enabled: true });
  async function pickFile(file) {
    const opened = browser.waitForEvent("Page.fileChooserOpened", session, 5000);
    await click(await center("#chat-attach"));
    const { backendNodeId } = await opened;
    await send("DOM.setFileInputFiles", { files: [file], backendNodeId });
    await sleep(150);
  }
  const notes = path.join(work, "notes.txt");
  fs.writeFileSync(notes, "a line of notes\n".repeat(4000)); // 64,000 bytes
  await typeInSheet("Here are my notes.");
  await inShell(`window.__fileMeta = []; new MutationObserver(() => { const row = [...document.querySelectorAll("#chat-lines .msg.mine")].findLast((r) => r.querySelector(".label")?.textContent.startsWith("📎"));
    const text = row?.querySelector(".meta").textContent; if (text && __fileMeta.at(-1) !== text) __fileMeta.push(text); }).observe(document.getElementById("chat-lines"), { childList: true, subtree: true }); true`);
  await pickFile(notes);
  await until(() => inShell(`document.querySelectorAll("#chat-tray li").length === 1`), "the file in the tray");
  // The tray keeps its full height while the thread fills the sheet, with the keyboard shut and open (a phone's keyboard
  // shrinks the layout viewport: interactive-widget=resizes-content): the preview, its name and × show whole above the
  // composer, never squeezed under it. Only on a very short screen (a phone on its side, keyboard open) does the tray give
  // way, so Send stays on screen.
  const trayFit = () => inShell(`(() => { const tray = document.getElementById("chat-tray"), box = tray.getBoundingClientRect(), scroller = document.getElementById("chat-scroll");
    const composer = document.getElementById("chat-compose").getBoundingClientRect(), li = tray.querySelector("li");
    const shown = [".thumb", ".name", ".drop"].map((part) => li.querySelector(part).getBoundingClientRect());
    return { height: Math.round(box.height), content: tray.scrollHeight, isFull: scroller.scrollHeight > scroller.clientHeight,
      isWhole: tray.scrollHeight <= tray.clientHeight && shown.every((r) => r.top >= box.top - 0.5 && r.bottom <= box.bottom + 0.5 && r.bottom <= composer.top + 0.5) }; })()`);
  await until(() => inShell(`document.querySelector("#chat-tray li").getAnimations().length === 0`), "the file to settle in the tray"); // it grows in
  const trayShut = await trayFit();
  await shot("chat-tray.png");
  await inShell(`document.getElementById("chat-text").focus(), true`);
  await send("Emulation.setDeviceMetricsOverride", { width: 390, height: 500, deviceScaleFactor: 2, mobile: true });
  await sleep(400);
  const trayOpen = await trayFit();
  await shot("chat-tray-keyboard.png");
  await send("Emulation.setEmulatedMedia", { features: [{ name: "prefers-color-scheme", value: "dark" }] });
  await shot("chat-tray-keyboard-dark.png");
  await send("Emulation.setEmulatedMedia", { features: [] });
  await send("Emulation.setDeviceMetricsOverride", { width: 844, height: 200, deviceScaleFactor: 2, mobile: true });
  await sleep(400);
  const sideways = await inShell(`(() => { const send = document.getElementById("chat-send").getBoundingClientRect(), box = document.getElementById("chat-text").getBoundingClientRect();
    return { send: Math.round(send.bottom), box: Math.round(box.bottom), isOnScreen: send.top >= 0 && send.bottom <= innerHeight && box.top >= 0 && box.bottom <= innerHeight }; })()`);
  await shot("chat-tray-sideways.png");
  await send("Emulation.setDeviceMetricsOverride", { width: 390, height: 844, deviceScaleFactor: 2, mobile: true });
  await sleep(400);
  const trayBack = await trayFit();
  report(trayShut.isFull && trayShut.isWhole && trayOpen.isWhole && sideways.isOnScreen && trayBack.isWhole, "tray",
    `a long thread, a file picked -> tray ${trayShut.height} px for ${trayShut.content} px of preview, whole above the composer ${trayShut.isWhole}; `
    + `keyboard open (500 px tall) -> ${trayOpen.height} px for ${trayOpen.content}, whole ${trayOpen.isWhole}; `
    + `844 by 200 -> Send ends at ${sideways.send} px, the box at ${sideways.box} px, on screen ${sideways.isOnScreen}; 390 by 844 again -> whole ${trayBack.isWhole}`);
  await sleep(300); // the turns moved the sheet: its buttons wait out the settle time again
  await click(await center("#chat-send"));
  const boxAfterPick = (await ui()).box;
  await until(async () => (await log()).some((entry) => entry.op === "file"), "the file act in the log");
  const fileAct = (await log()).find((entry) => entry.op === "file");
  await until(async () => (await answers("1")).some((entry) => entry.reply_to === fileAct.id), "the agent's answer to the file");
  await sleep(300);
  const fileRow = await inShell(`(() => { const row = [...document.querySelectorAll("#chat-lines .msg.mine")].find((r) => r.querySelector(".label")?.textContent.startsWith("📎"));
    row.scrollIntoView({ block: "center" }); return { label: row.querySelector(".label").textContent, body: row.querySelector(".body")?.textContent, links: row.querySelectorAll("a, img").length }; })()`);
  await shot("chat-file.png");
  await send("Emulation.setEmulatedMedia", { features: [{ name: "prefers-color-scheme", value: "dark" }] });
  await shot("chat-file-dark.png");
  await send("Emulation.setEmulatedMedia", { features: [] });
  const fileMeta = await inShell("__fileMeta");
  report(fileAct.part === "1" && fileAct.text === "Here are my notes." && fileAct.name === "notes.txt" && fileAct.size === 64000 && fileAct.mime === "text/plain"
    && boxAfterPick === "" && fileRow.label === "📎 notes.txt · 63 KB" && fileRow.body === "Here are my notes." && fileRow.links === 0 && fileMeta.some((meta) => meta.startsWith("sending…")), "file",
    `caption typed, paperclip, picked notes.txt -> box "${boxAfterPick}"; log ${JSON.stringify({ op: fileAct.op, part: fileAct.part, text: fileAct.text, name: fileAct.name, size: fileAct.size, mime: fileAct.mime })}; `
    + `row "${fileRow.label}" / "${fileRow.body}" (no link or image), its foot ${JSON.stringify(fileMeta)}; agent answered`);

  // Over 20 MB the shell says so and nothing leaves; neither the page nor a script click can open the picker.
  const big = path.join(work, "big.bin");
  fs.closeSync(fs.openSync(big, "w"));
  fs.truncateSync(big, 20 * 1024 * 1024 + 1);
  const fileActs = async () => (await log()).filter((entry) => entry.op === "file").length;
  await pickFile(big);
  await sleep(400);
  const tooBig = { error: (await ui()).error, acts: await fileActs() };
  const trayAfterBig = await inShell(`document.querySelectorAll("#chat-tray li").length`);
  await typeInSheet("long ".repeat(1300)); // 6.5 KB as sent: too much for a header, so it goes first as a message
  await pickFile(notes);
  await click(await center("#chat-send"));
  await until(async () => (await fileActs()) === 2, "the file after its long caption");
  const longCaption = { comment: (await log()).findLast((entry) => entry.op === "comment")?.text.length ?? 0, file: (await log()).findLast((entry) => entry.op === "file") };
  let isPickerOpened = false;
  const stopWatching = browser.onEvent(({ method }) => { if (method === "Page.fileChooserOpened") isPickerOpened = true; });
  await inFrame(`window.__results = []; addEventListener("message", (e) => { if (e.data?.c3 === "result" && e.data.call >= 960) __results.push(e.data); });
    parent.postMessage({ op: "file", call: 960 }, "*"); parent.postMessage({ op: "act", call: 961, body: { op: "file", part: "1", text: "x" } }, "*");
    parent.postMessage({ op: "act", call: 962, body: { op: "comment", part: "1", text: "page reply", ref: ${fileAct.id} } }, "*"); true`);
  await inShell(`document.getElementById("chat-attach").click(), true`); // untrusted, as no page can reach it anyway
  await sleep(700);
  stopWatching();
  const pageResults = await inFrame("__results");
  const pageReply = (await log()).some((entry) => entry.text === "page reply");
  report(tooBig.error === "Not added: big.bin is over 20 MB." && tooBig.acts === 1 && trayAfterBig === 0 && longCaption.comment > 6000
    && longCaption.file?.text === "" && !isPickerOpened && await fileActs() === 2 && !pageReply
    && JSON.stringify(pageResults.map(({ call, error }) => [call, error])) === '[[961,"invalid"],[962,"invalid"]]', "files",
    `a 20 MB + 1 file -> "${tooBig.error}", tray ${trayAfterBig}; a 6.5 KB caption -> sent first as a ${longCaption.comment}-rune message, then the file without one; `
    + `the page's "file" and file-act messages and a script click on the paperclip -> picker ${isPickerOpened ? "OPENED" : "never opened"}, file acts ${await fileActs()}; `
    + `the page's comment answering msg ${fileAct.id} -> ${JSON.stringify(pageResults)}, logged ${pageReply}`);

  // A caption too long for a file header goes first as a comment of its own, while the files wait: the whole tray is one
  // send. Until C3 has answered it all, Send, Enter and the page's quick answer on the part send nothing, so no later
  // words can go between the caption and the files (nor end a "Not sent" a later file may still earn). C3 holds the
  // caption here and refuses the second file: the line says so, and the words typed meanwhile are still in the box.
  await inFrame(`c3.chat("1", { choices: ["Keep"] }), true`);
  await until(async () => (await ui()).choices.length === 1, "part 1's quick answer");
  await settled();
  const second = path.join(work, "second.txt");
  fs.writeFileSync(second, "the second file\n");
  let heldCaption = null, captionFiles = 0;
  const stopHoldingCaption = browser.onEvent(({ method, params, sessionId }) => {
    if (method !== "Fetch.requestPaused" || sessionId !== session) return;
    const isFile = /\/file$/.test(params.request.url);
    if (!heldCaption && !isFile && (params.request.postData ?? "").includes("wait wait")) heldCaption = params.requestId;
    else if (isFile && ++captionFiles === 2) {
      browser.send("Fetch.fulfillRequest", { requestId: params.requestId, responseCode: 429, responseHeaders: [{ name: "Content-Type", value: "application/json" },
        { name: "Retry-After", value: "30" }], body: Buffer.from(JSON.stringify({ error: "rate" })).toString("base64") }, session).catch(() => {});
    } else browser.send("Fetch.continueRequest", { requestId: params.requestId }, session).catch(() => {});
  });
  await send("Fetch.enable", { patterns: [{ urlPattern: "*/board/plan/act", requestStage: "Request" }, { urlPattern: "*/board/plan/file", requestStage: "Request" }] });
  const ownerActs = async (op) => (await log()).filter((entry) => entry.dir === "in" && entry.op === op).length;
  const [commentsBefore, tapsBefore, filesBefore] = [await ownerActs("comment"), await ownerActs("tap"), await fileActs()];
  await typeInSheet("wait ".repeat(1300));
  await pickFile(notes);
  await pickFile(second);
  await click(await center("#chat-send"));
  await until(async () => heldCaption !== null, "the long caption held on its way");
  const gapBeforeType = await inShell(`({ choice: document.querySelector("#chat-choices button")?.disabled, attach: document.getElementById("chat-attach").disabled,
    camera: document.getElementById("chat-camera").disabled, trayHidden: document.getElementById("chat-tray").hidden })`);
  await typeInSheet("also blue");
  const gapSend = await inShell(`(() => { const b = document.getElementById("chat-send"); return { hidden: b.hidden, disabled: b.disabled }; })()`);
  await inShell(`document.querySelector("#chat-choices button").scrollIntoView({ block: "center" }), true`); // above a long thread
  await settled();
  await click(await center("#chat-choices button"));
  await sleep(1000); // a tap C3 took is in the log by now: it no longer holds the part
  await click(await center("#chat-send"));
  await press("Enter");
  await sleep(700);
  const gap = { comments: await ownerActs("comment") - commentsBefore, taps: await ownerActs("tap") - tapsBefore, files: await fileActs() - filesBefore };
  await send("Fetch.continueRequest", { requestId: heldCaption });
  await until(async () => (await ui()).error.startsWith("Not sent"), "the second file refused");
  await sleep(300);
  const captionEnd = { ...await ui(), comments: await ownerActs("comment") - commentsBefore, files: await fileActs() - filesBefore,
    tray: await inShell(`[...document.querySelectorAll("#chat-tray li .name")].map((n) => n.textContent)`) };
  stopHoldingCaption();
  await send("Fetch.disable");
  report(gapBeforeType.choice === true && gapBeforeType.attach === true && gapBeforeType.camera === true && gapBeforeType.trayHidden === true
    && gapSend.hidden === false && gapSend.disabled === true && gap.comments === 0 && gap.taps === 0 && captionEnd.comments === 1 && captionEnd.files === 1
    && captionEnd.error === "Not sent: too many this minute, wait a moment." && captionEnd.box === "also blue" && JSON.stringify(captionEnd.tray) === '["second.txt"]', "captionwait",
    `a 6.5 KB caption with two files, C3 holding the caption -> before typing ${JSON.stringify(gapBeforeType)}; the owner typed "also blue": Send ${JSON.stringify(gapSend)}; the quick answer, Send and Enter -> `
    + `at C3 comments +${gap.comments}, taps +${gap.taps}, files +${gap.files}; C3 took the caption and the first file and refused the second -> comments +${captionEnd.comments}, `
    + `files +${captionEnd.files}, line "${captionEnd.error}", box "${captionEnd.box}", tray ${JSON.stringify(captionEnd.tray)}`);
  // What came back leaves the sheet as the next checks expect it: no tray, an empty box, no quick answers.
  await inShell(`(() => { const box = document.getElementById("chat-text"); box.value = ""; box.dispatchEvent(new Event("input")); return true; })()`);
  await settled();
  for (let left = 3; left > 0 && await inShell(`document.querySelectorAll("#chat-tray li").length`); left -= 1) { await click(await center("#chat-tray li .drop")); await settled(); }
  await inFrame(`c3.chat("1", {}), true`);
  await until(async () => (await ui()).choices.length === 0, "part 1's sheet without its quick answer");
  await settled();

  // Replies on touch: a swipe right on a message puts it in the reply bar, and what is sent next answers it; the new row
  // opens with a quote of that message, and a tap on the quote scrolls the thread to it and flashes it.
  await send("Emulation.setTouchEmulationEnabled", { enabled: true, maxTouchPoints: 1 });
  const rowAt = (text) => inShell(`(() => { const row = [...document.querySelectorAll("#chat-lines .msg")].find((r) => r.querySelector(".body")?.textContent === ${JSON.stringify(text)});
    row.scrollIntoView({ block: "center" }); const r = row.getBoundingClientRect(); return { x: r.x + r.width / 2, y: r.y + r.height / 2 }; })()`);
  async function touch({ x, y }, moves, holdMs = 0) {
    await send("Input.dispatchTouchEvent", { type: "touchStart", touchPoints: [{ x, y }] });
    for (const dx of moves) {
      await send("Input.dispatchTouchEvent", { type: "touchMove", touchPoints: [{ x: x + dx, y }] });
      await sleep(30);
    }
    await sleep(holdMs);
    await send("Input.dispatchTouchEvent", { type: "touchEnd", touchPoints: [] });
    await sleep(250);
  }
  const firstComment = (await log()).find((entry) => entry.op === "comment" && entry.part === "1");
  await touch(await rowAt(firstComment.text), [12, 24, 36, 48, 60]);
  const swiped = await ui();
  await shot("chat-reply-bar.png");
  await typeInSheet("Is it short enough now?");
  await click(await center("#chat-send"));
  await until(async () => (await log()).some((entry) => entry.text === "Is it short enough now?"), "the reply in the log");
  const reply = (await log()).find((entry) => entry.text === "Is it short enough now?");
  await until(async () => (await answers("1")).some((entry) => entry.reply_to === reply.id), "the agent's answer to the reply");
  await sleep(300);
  const quoteOf = (text) => inShell(`[...document.querySelectorAll("#chat-lines .msg")].find((r) => r.querySelector(".body")?.textContent.startsWith(${JSON.stringify(text)}))?.querySelector(".quoted")?.textContent ?? null`);
  const quoted = { reply: await quoteOf("Is it short enough now?"), answer: await quoteOf(`Answer to msg ${reply.id} `) };
  await shot("chat-reply.png");
  await send("Emulation.setEmulatedMedia", { features: [{ name: "prefers-color-scheme", value: "dark" }] });
  await shot("chat-reply-dark.png");
  await send("Emulation.setEmulatedMedia", { features: [] });
  const target = () => inShell(`(() => { const row = [...document.querySelectorAll("#chat-lines .msg")].find((r) => r.querySelector(".body")?.textContent === ${JSON.stringify(firstComment.text)});
    const view = document.getElementById("chat-scroll").getBoundingClientRect(), box = row.getBoundingClientRect();
    return { isInView: box.top >= view.top && box.bottom <= view.bottom, isFlashing: row.classList.contains("flash") }; })()`);
  const beforeJump = await target();
  await click(await inShell(`(() => { const r = [...document.querySelectorAll("#chat-lines .msg")].find((row) => row.querySelector(".body")?.textContent === "Is it short enough now?")
    .querySelector(".quoted").getBoundingClientRect(); return { x: r.x + r.width / 2, y: r.y + r.height / 2 }; })()`));
  await sleep(300);
  const afterJump = await target();
  await shot("chat-reply-jump.png");
  report(swiped.reply === firstComment.text && reply.ref === firstComment.id && quoted.reply === firstComment.text && quoted.answer === null && (await ui()).reply === ""
    && !beforeJump.isInView && afterJump.isInView && afterJump.isFlashing, "swipe",
    `swipe right on "${firstComment.text}" -> bar "${swiped.reply}"; Send -> log ref ${reply.ref} (want ${firstComment.id}), bar cleared; its row's quote "${quoted.reply}", the agent's answer right after it quotes ${JSON.stringify(quoted.answer)}; `
    + `tap the quote -> the message ${beforeJump.isInView ? "was already" : "scrolled"} in view (${afterJump.isInView}), flashing ${afterJump.isFlashing}`);

  // A long press stays the browser's (it picks nothing); the bar's × drops a picked message.
  const fileAnswer = (await answers("1")).find((entry) => entry.reply_to === fileAct.id);
  await touch(await rowAt(fileAnswer.text), [], 700);
  const pressed = (await ui()).reply;
  await touch(await rowAt(fileAnswer.text), [12, 24, 36, 48, 60]);
  const swipedAgain = (await ui()).reply;
  await click(await center("#chat-drop-reply"));
  report(pressed === "" && swipedAgain === fileAnswer.text && (await ui()).reply === "", "drop",
    `hold 0.7 s on "${fileAnswer.text}" -> bar "${pressed}"; swipe -> "${swipedAgain}"; × -> bar "${(await ui()).reply}"`);
  // While the mic records, every part of the recording answers what the bar showed when it started: a pick then (here a
  // swipe; the Reply button below) is refused with a hint and the bar stays; once the recording ends, a pick is taken.
  // The recording is cancelled well inside a part's length (2.5 s here), so nothing reaches the session.
  const pickHint = "To answer a message, send or cancel the recording first.";
  await settled();
  await click(await center("#chat-mic"));
  await until(isRecording, "recording before the swipe");
  await touch(await rowAt(firstComment.text), [12, 24, 36, 48, 60]);
  const swipeWhile = { reply: (await ui()).reply, toast: (await ui()).toast, isRecording: await isRecording() };
  await click(await center("#chat-cancel"));
  await until(async () => (await ui()).pressed !== "true", "the recording cancelled");
  await touch(await rowAt(firstComment.text), [12, 24, 36, 48, 60]);
  const swipeAfter = (await ui()).reply;
  await click(await center("#chat-drop-reply"));
  await send("Emulation.setTouchEmulationEnabled", { enabled: false });

  // On a mouse a message shows a Reply button while hovered; a voice note sent with the bar answers that message. (The
  // button is hidden only on a coarse pointer, which touch emulation gave the steps above.)
  await send("Emulation.setDeviceMetricsOverride", { width: 1024, height: 844, deviceScaleFactor: 1, mobile: false });
  await sleep(400);
  const fileBox = await inShell(`(() => { const row = [...document.querySelectorAll("#chat-lines .msg.mine")].find((r) => r.querySelector(".label")?.textContent.startsWith("📎"));
    row.scrollIntoView({ block: "center" }); const r = row.getBoundingClientRect(); return { x: r.x + r.width / 2, y: r.y + r.height / 2, hidden: getComputedStyle(row.querySelector(".reply")).opacity }; })()`);
  await send("Input.dispatchMouseEvent", { type: "mouseMoved", x: fileBox.x, y: fileBox.y });
  await sleep(200);
  const hovered = await inShell(`(() => { const button = [...document.querySelectorAll("#chat-lines .msg.mine")].find((r) => r.querySelector(".label")?.textContent.startsWith("📎")).querySelector(".reply");
    const r = button.getBoundingClientRect(); return { x: r.x + r.width / 2, y: r.y + r.height / 2, opacity: getComputedStyle(button).opacity }; })()`);
  await shot("chat-reply-hover.png");
  if (hovered.opacity !== "1") throw new Error(`the Reply button didn't show on hover (opacity ${hovered.opacity})`);
  await click(hovered);
  const hoverBar = (await ui()).reply;
  const voicesBefore = (await log()).filter((entry) => entry.op === "voice").length;
  await settled();
  await click(await center("#chat-mic"));
  await until(isRecording, "recording the reply");
  await sleep(900);
  await click(await center("#chat-mic"));
  await until(async () => (await log()).filter((entry) => entry.op === "voice").length === voicesBefore + 1, "the voice reply in the log");
  const voiceReply = (await log()).filter((entry) => entry.op === "voice").at(-1);
  await until(async () => (await answers("1")).some((entry) => entry.reply_to === voiceReply.id), "the agent's answer to the voice reply", 15000);
  const voiceQuote = await inShell(`[...document.querySelectorAll("#chat-lines .msg.mine")].findLast((r) => r.querySelector(".label")?.textContent.startsWith("🎤"))?.querySelector(".quoted")?.textContent ?? null`);
  report(fileBox.hidden === "0" && hovered.opacity === "1" && hoverBar === "📎 notes.txt" && voiceReply.ref === fileAct.id && voiceQuote === "📎 notes.txt" && (await ui()).reply === "", "hover",
    `mouse over the file's row -> Reply ${fileBox.hidden} -> ${hovered.opacity} opaque; click -> bar "${hoverBar}"; a voice note -> log ref ${voiceReply.ref} (want ${fileAct.id}), its row's quote "${voiceQuote}", bar cleared`);
  // The Reply button while the mic records: refused with the same hint; once the recording ends, taken.
  const replyButton = async () => {
    const row = await inShell(`(() => { const row = [...document.querySelectorAll("#chat-lines .msg.mine")].find((r) => r.querySelector(".label")?.textContent.startsWith("📎"));
      row.scrollIntoView({ block: "center" }); const r = row.getBoundingClientRect(); return { x: r.x + r.width / 2, y: r.y + r.height / 2 }; })()`);
    await send("Input.dispatchMouseEvent", { type: "mouseMoved", ...row });
    await sleep(200);
    const spot = await inShell(`(() => { const r = [...document.querySelectorAll("#chat-lines .msg.mine")].find((row) => row.querySelector(".label")?.textContent.startsWith("📎"))
      .querySelector(".reply").getBoundingClientRect(); return { x: r.x + r.width / 2, y: r.y + r.height / 2 }; })()`);
    await send("Input.dispatchMouseEvent", { type: "mouseMoved", ...spot });
    await sleep(200);
    await click(spot);
    await sleep(100);
  };
  await until(async () => (await ui()).toast === "", "the swipe's hint to fade", 8000).catch(() => {});
  await settled();
  await click(await center("#chat-mic"));
  await until(isRecording, "recording before the Reply button");
  await replyButton();
  const buttonWhile = { reply: (await ui()).reply, toast: (await ui()).toast, isRecording: await isRecording() };
  await click(await center("#chat-cancel"));
  await until(async () => (await ui()).pressed !== "true", "the recording cancelled");
  await replyButton();
  const buttonAfter = (await ui()).reply;
  await click(await center("#chat-drop-reply"));
  report(swipeWhile.isRecording && swipeWhile.reply === "" && swipeWhile.toast === pickHint && swipeAfter === firstComment.text
    && buttonWhile.isRecording && buttonWhile.reply === "" && buttonWhile.toast === pickHint && buttonAfter === "📎 notes.txt", "recpick",
    `recording: a swipe on "${firstComment.text}" -> bar "${swipeWhile.reply}", hint "${swipeWhile.toast}"; cancelled, the swipe again -> bar "${swipeAfter}"; `
    + `recording: the Reply button on the file -> bar "${buttonWhile.reply}", hint "${buttonWhile.toast}"; cancelled, the button again -> bar "${buttonAfter}"`);

  // A refused comment's reply waits while the owner records on that part: the bar stays empty during the recording (so it
  // never shows a reply the recording won't carry), the voice note goes with no ref, and the reply comes back once the
  // recording ends.
  await replyButton();
  let heldGiveBack = null;
  const stopGiveBack = browser.onEvent(({ method, params, sessionId }) => {
    if (method !== "Fetch.requestPaused" || sessionId !== session) return;
    if (!heldGiveBack && (params.request.postData ?? "").includes("Please change this.")) heldGiveBack = params.requestId;
    else browser.send("Fetch.continueRequest", { requestId: params.requestId }, session).catch(() => {});
  });
  await send("Fetch.enable", { patterns: [{ urlPattern: "*/board/plan/act", requestStage: "Request" }] });
  await typeInSheet("Please change this.");
  await settled();
  await click(await center("#chat-send"));
  await until(async () => heldGiveBack !== null, "the comment held for giveBack while recording");
  await settled();
  const giveBackVoicesBefore = (await voiceActs()).length;
  await click(await center("#chat-mic"));
  await until(isRecording, "recording while the comment is out");
  await send("Fetch.fulfillRequest", { requestId: heldGiveBack, responseCode: 413, responseHeaders: [{ name: "Content-Type", value: "application/json" }],
    body: Buffer.from('{"error":"too_big"}').toString("base64") });
  await until(async () => (await ui()).error.startsWith("Not sent: too long"), "the 413 refusal while recording");
  const duringGiveBack = { reply: (await ui()).reply, error: (await ui()).error };
  await sleep(800);
  await click(await center("#chat-mic"));
  await until(async () => (await voiceActs()).length > giveBackVoicesBefore, "the voice note sent during giveBack", 10000);
  stopGiveBack();
  await send("Fetch.disable");
  const giveBackVoice = (await voiceActs()).at(-1);
  await until(async () => (await answers("1")).some((entry) => entry.reply_to === giveBackVoice.id), "the answer to the voice note", 15000);
  const afterGiveBack = { reply: (await ui()).reply, box: (await ui()).box };
  report(duringGiveBack.reply === "" && giveBackVoice.ref === 0 && afterGiveBack.reply === "📎 notes.txt" && afterGiveBack.box === "Please change this.", "givebackrec",
    `comment refused 413 while recording -> bar during recording "${duringGiveBack.reply}", voice note ref ${giveBackVoice.ref}; after recording -> bar "${afterGiveBack.reply}", box "${afterGiveBack.box}"`);
  await settled();
  await click(await center("#chat-drop-reply"));
  await inShell(`(() => { const box = document.getElementById("chat-text"); box.value = ""; box.dispatchEvent(new Event("input")); return true; })()`);
  await settled();

  // A picked message that leaves the log (its newest 500 lines) is dropped from the bar, and the next message answers
  // nothing, so C3 never refuses it for a ref it no longer holds.
  await send("Input.dispatchMouseEvent", { type: "mouseMoved", x: fileBox.x, y: fileBox.y });
  const again = await inShell(`(() => { const row = [...document.querySelectorAll("#chat-lines .msg.mine")].find((r) => r.querySelector(".label")?.textContent.startsWith("📎"));
    row.scrollIntoView({ block: "center" }); const r = row.querySelector(".reply").getBoundingClientRect(); return { x: r.x + r.width / 2, y: r.y + r.height / 2 }; })()`);
  await send("Input.dispatchMouseEvent", { type: "mouseMoved", ...again });
  await sleep(200);
  await click(again);
  const beforeFlood = (await ui()).reply;
  fs.writeFileSync(control, "flood plan\n");
  await until(async () => (await ui()).reply === "", "the bar to drop the reply once its message left the log", 30000);
  await typeInSheet("After the flood.");
  await click(await center("#chat-send"));
  await until(async () => (await log()).some((entry) => entry.text === "After the flood."), "the message after the flood", 10000);
  const afterFlood = (await log()).find((entry) => entry.text === "After the flood.");
  report(beforeFlood === "📎 notes.txt" && afterFlood.ref === 0 && !(await log()).some((entry) => entry.id === fileAct.id) && (await ui()).error === "", "stale",
    `bar "${beforeFlood}"; the log moved past msg ${fileAct.id} -> bar gone; the next message sent with ref ${afterFlood.ref}, no error`);
  await until(async () => (await answers("1")).some((entry) => entry.reply_to === afterFlood.id), "the answer after the flood");

  // A picked message leaving the 500-line log mid-recording drops the plain ref on upload (with a notice) and on a
  // multi-part cancel's unsent line, so neither the voice note nor the cancelled line is lost to 400 invalid.
  async function hoverReplyOn(bodyText) {
    let row = null;
    await until(async () => {
      row = await inShell(`(() => { const r = [...document.querySelectorAll("#chat-lines .msg")].findLast((n) => n.querySelector(".body")?.textContent === ${JSON.stringify(bodyText)});
        if (!r) return null; r.scrollIntoView({ block: "center" }); const b = r.getBoundingClientRect(); return { x: b.x + b.width / 2, y: b.y + b.height / 2 }; })()`);
      return Boolean(row);
    }, `row "${bodyText}" in DOM`, 8000);
    await send("Input.dispatchMouseEvent", { type: "mouseMoved", ...row });
    await sleep(200);
    const btn = await inShell(`(() => { const r = [...document.querySelectorAll("#chat-lines .msg")].findLast((n) => n.querySelector(".body")?.textContent === ${JSON.stringify(bodyText)});
      const b = r.querySelector(".reply").getBoundingClientRect(); return { x: b.x + b.width / 2, y: b.y + b.height / 2 }; })()`);
    await send("Input.dispatchMouseEvent", { type: "mouseMoved", ...btn });
    await sleep(200);
    await click(btn);
  }
  await inShell(`(() => { window.__floodToasts = []; const t = document.getElementById("toast");
    new MutationObserver(() => { if (!t.hidden && t.textContent) window.__floodToasts.push(t.textContent); }).observe(t, { childList: true, characterData: true, subtree: true, attributes: true, attributeFilter: ["hidden"] });
    return true; })()`);
  await hoverReplyOn("After the flood.");
  const floodPick = (await ui()).reply;
  await settled();
  await click(await center("#chat-mic"));
  await until(isRecording, "recording before the mid-recording flood");
  fs.writeFileSync(control, "flood plan\n");
  await until(async () => !(await log()).some((entry) => entry.id === afterFlood.id), "the picked message to leave the log mid-recording", 30000);
  await sleep(500);
  await click(await center("#chat-mic"));
  await until(async () => (await voiceActs()).some((entry) => entry.id > afterFlood.id && !entry.has_more), "the voice note's last part, sent after the flood", 15000);
  const floodVoice = (await voiceActs()).findLast((entry) => entry.id > afterFlood.id);
  const floodToasts = await inShell("window.__floodToasts");
  await until(async () => (await answers("1")).some((entry) => entry.reply_to === floodVoice.id), "the answer to the flooded voice note", 15000);
  // Cancelled multi-part recording after its picked reply left the log: the cancelled line still reaches the session.
  await typeInSheet("Pick before cancel flood.");
  await settled();
  await click(await center("#chat-send"));
  await until(async () => (await log()).some((entry) => entry.text === "Pick before cancel flood."), "the cancel-flood target in the log", 10000);
  const cancelTarget = (await log()).findLast((entry) => entry.text === "Pick before cancel flood.");
  await until(async () => (await answers("1")).some((entry) => entry.reply_to === cancelTarget.id), "the answer to the cancel-flood target", 10000);
  await hoverReplyOn("Pick before cancel flood.");
  await settled();
  await click(await center("#chat-mic"));
  await until(isRecording, "recording past part 1 before cancel flood");
  await until(async () => (await voiceActs()).some((entry) => entry.id > cancelTarget.id), "part 1 before cancel flood", 8000);
  fs.writeFileSync(control, "flood plan\n");
  await until(async () => !(await log()).some((entry) => entry.id === cancelTarget.id), "cancel target to leave the log", 30000);
  await click(await center("#chat-cancel"));
  await until(async () => (await voiceActs()).some((entry) => entry.id > cancelTarget.id && entry.status === "cancelled"), "the cancelled line after flood", 10000);
  const cancelFloodParts = (await voiceActs()).filter((entry) => entry.id > cancelTarget.id);
  report(floodPick === "After the flood." && floodVoice.ref === 0 && !floodToasts.some((t) => t.includes("not sent"))
    && floodToasts.includes("Voice note sent without its reply: that message left the board.")
    && cancelFloodParts.at(-1)?.status === "cancelled" && cancelFloodParts.at(-1)?.ref === 0, "floodvoice",
  `reply "${floodPick}" left the log mid-recording -> voice ref ${floodVoice.ref}, toasts ${JSON.stringify(floodToasts)}; `
    + `multi-part cancel after flood -> ${describe(cancelFloodParts)}`);
  for (let last = -1, now = (await log()).length; now !== last; await sleep(1500)) [last, now] = [now, (await log()).length];
  await send("Emulation.setDeviceMetricsOverride", { width: 390, height: 844, deviceScaleFactor: 2, mobile: true });
  await sleep(1200); // the answers are read: the chat is open on them
  await inFrame(`c3.chat("2"), true`); // back to the short thread the steps below start from
  await until(async () => (await ui()).title === "Second part", "part 2's chat again");

  // A tap in the page that asks for no chat shuts the sheet; a tap on another part switches to it.
  await click(await inFrameAt('[data-c3-part="3"] p'));
  await until(async () => (await ui()).title === "3 Third part", "the sheet to switch to part 3");
  await click(await inFrameAt("h1"));
  await until(async () => (await ui()).chat === null, "a tap on the page to shut the sheet");
  report(true, "dismiss", `tap part 3 -> sheet on "3 Third part"; tap the page's title -> sheet shut; page heard ${JSON.stringify((await inFrame("__seen.chat")).slice(-3))}`);

  // The circle's panel shuts on a tap anywhere else, through the shell's own layer: the tap never reaches the page.
  await click(await center("#status"));
  await until(async () => (await ui()).panel, "the panel");
  const heardBefore = (await inFrame("__seen.chat")).length;
  await click(await inFrameAt('[data-c3-part="1"] p'));
  await until(async () => !(await ui()).panel, "a tap over the page to shut the panel", 3000);
  await sleep(300);
  const afterPanel = { chat: (await ui()).chat, heard: (await inFrame("__seen.chat")).length };
  report(!afterPanel.chat && afterPanel.heard === heardBefore, "panel",
    `circle -> panel open; tap over part 1 -> panel shut, sheet ${afterPanel.chat ? "OPENED (the tap reached the page)" : "still shut"}, page chat events ${heardBefore} -> ${afterPanel.heard}`);

  // Talk to the agent: the panel opens the board-level chat on part "general".
  await click(await center("#status"));
  await until(async () => (await ui()).panel, "the panel");
  await click(await center("#talk"));
  await until(async () => (await ui()).chat !== null, "the general chat");
  await settled();
  await typeInSheet("How is the board going overall?");
  await click(await center("#chat-send"));
  await until(async () => (await answers("general")).length === 1, "the answer in the general chat");
  await sleep(300);
  const general = await ui();
  await shot("chat-general.png");
  await send("Emulation.setEmulatedMedia", { features: [{ name: "prefers-color-scheme", value: "dark" }] });
  await shot("chat-general-dark.png");
  await send("Emulation.setEmulatedMedia", { features: [] });
  const generalLine = (await log()).find((entry) => entry.op === "comment" && entry.part === "general");
  await sleep(1100); // the owner reads it: a reply counts as read once its chat has shown for a second
  const pageGeneral = await inFrame(`c3.chat("general").then(() => "opened", (e) => e.message)`);
  const stillGeneral = (await ui()).title;
  // The owner taps another part (here the page's script does): the sheet follows, so the next words go to that part.
  const pageSwitch = await inFrame(`c3.chat("1").then(() => "switched", (e) => e.message)`);
  const switched = (await ui()).title;
  report(general.title === "General" && general.placeholder === "Message the agent" && generalLine?.text === "How is the board going overall?" && /on part "general"/.test(general.lines)
    && pageGeneral === "invalid" && stillGeneral === "General" && pageSwitch === "switched" && switched === "1 First part", "general",
    `Talk to the agent -> "${general.title}" (${general.placeholder}); log ${JSON.stringify(generalLine && { part: generalLine.part, text: generalLine.text })}; `
    + `the page opening "general" itself -> ${pageGeneral}; the page switching it to part 1 -> ${pageSwitch}, sheet on "${switched}"`);
  await press("Escape");

  // Unread: a reply on a part whose chat is shut badges the circle; the panel lists it; a tap reveals the part and opens
  // its chat, which reads it. Waiting actions never badge.
  await inFrame(`c3.comment("3", "Anything new on the third part?"), true`);
  await until(async () => (await ui()).badge === "1", "the unread badge");
  await inFrame(`c3.chat("3").then(() => c3.chat(null)), true`); // a page flashing the chat open can't read it
  await sleep(1500);
  const flashed = await ui();
  const badged = await ui();
  await shot("circle-unread.png");
  await click(await center("#status"));
  await until(async () => (await ui()).panel, "the panel");
  await sleep(200);
  const listed = await ui();
  await shot("panel-unread.png");
  await click(await center("#unread button"));
  await until(async () => (await ui()).chat !== null, "the unread part's chat");
  await sleep(400);
  const halfSecond = await ui();
  await until(async () => (await ui()).badge === "", "the reply to count as read after a second", 3000);
  const revealed = await ui();
  await shot("reveal-open.png");
  report(flashed.badge === "1" && halfSecond.badge === "1" && /Sent by the page\s*Anything new on the third part\?/.test(revealed.lines) && badged.badge === "1" && listed.unread.length === 1 && /^3 Third part/.test(listed.unread[0]) && /Answer to msg \d+ on part "3"/.test(listed.unread[0])
    && revealed.title === "3 Third part" && !revealed.badge && JSON.stringify(await inFrame("__seen.reveal")) === '["3"]', "unread",
    `reply on part 3 -> badge "${badged.badge}", still "${flashed.badge}" after the page flashed its chat; the page's own comment labelled "Sent by the page"; 0.4 s open -> "${halfSecond.badge}"; panel lists ${JSON.stringify(listed.unread)}; tap -> page revealed ${JSON.stringify(await inFrame("__seen.reveal"))}, chat on "${revealed.title}", badge "${revealed.badge}"`);
  await press("Escape");

  // The unread line: two replies came while part 1's chat was shut (its thread is long by now); it opens at a quiet
  // "Unread" line above the first of them, in view, and the line stays put after the read mark moves.
  const answeredBefore = (await answers("1")).length;
  // The second question is long, so what follows the line is taller than the sheet: opening at the bottom would hide it.
  const longQuestion = `Second question while away: ${"how does this part change if we keep the old flow for a week? ".repeat(20).trim()}`;
  for (const [index, text] of ["First question while away", longQuestion].entries()) {
    await inFrame(`c3.comment("1", ${JSON.stringify(text)}), true`);
    await until(async () => (await answers("1")).length === answeredBefore + index + 1, `answer ${index + 1} while the chat is shut`);
  }
  await until(async () => (await ui()).badge === "2", "two unread replies");
  const firstAway = (await log()).find((entry) => entry.op === "comment" && entry.text === "First question while away").id;
  await click(await center("#status"));
  await until(async () => (await ui()).panel, "the panel");
  await click(await center("#unread button"));
  await until(async () => (await ui()).chat !== null, "part 1's chat");
  await sleep(300);
  const unreadAt = () => inShell(`(() => { const line = document.querySelector("#chat-lines .unread-line"); if (!line) return null;
    const first = line.nextElementSibling, view = document.getElementById("chat-scroll").getBoundingClientRect(), box = first.getBoundingClientRect();
    const scroller = document.getElementById("chat-scroll");
    return { lines: document.querySelectorAll("#chat-lines .unread-line").length, first: first.querySelector(".body").textContent,
      isInView: box.top >= view.top && box.bottom <= view.bottom, isAtBottom: scroller.scrollHeight - scroller.scrollTop - scroller.clientHeight < 2,
      scrolls: scroller.scrollHeight > scroller.clientHeight }; })()`);
  const opened = await unreadAt();
  await until(async () => (await ui()).badge === "", "the replies to count as read", 3000);
  const kept = await unreadAt();
  await shot("chat-unread.png");
  report(opened?.lines === 1 && opened.first.startsWith(`Answer to msg ${firstAway} `) && opened.isInView && opened.scrolls && !opened.isAtBottom
    && kept?.first === opened.first, "unreadline",
    `two replies while shut -> badge 2; open -> one "Unread" line above "${opened?.first}", in view ${opened?.isInView}, thread scrolls ${opened?.scrolls}, `
    + `at the bottom ${opened?.isAtBottom}; read a second later -> line still above "${kept?.first}"`);
  await press("Escape");

  // The dot rule: a session that is away holds the owner's lines; that never badges the circle, it is a line in the panel.
  fs.writeFileSync(control, "end plan\n");
  await until(async () => (await ui()).session.startsWith("Session ended"), "the session to go away");
  await inFrame(`c3.comment("2", "This waits for the session."), true`);
  await until(async () => /1 message waits/.test((await ui()).session), "the held line");
  const held = await ui();
  fs.writeFileSync(control, "resume plan\n");
  await until(async () => (await ui()).badge === "1", "the held line's answer to badge the circle", 10000);
  report(!held.badge, "dots", `session away, one line held -> badge "${held.badge}", panel "${held.session}"; session back, it answers -> badge "${(await ui()).badge}"`);

  // The docked mic, for a page that draws its own chat (c3.focus): it sits on the page's Send spot, can't be put over
  // the shell's controls, takes no tap for 500 ms after it appears or moves, and records with the wave in its bar.
  const dock = { x: 300, y: 760, width: 52, height: 52 };
  await inFrame(`c3.focus("1", { dock: ${JSON.stringify(dock)}, hasText: false }), true`);
  await until(async () => (await ui()).docked !== null, "the docked mic");
  await click(await center("#mic"));
  await sleep(300);
  const dockEarly = await ui();
  const hostile = { circle: { x: 350, y: 6, width: 36, height: 36 }, huge: { x: -500, y: -500, width: 5000, height: 5000 }, away: { x: 2000, y: 3000, width: 10, height: 10 }, topLeft: { x: 0, y: 0, width: 44, height: 44 } };
  const placed = {};
  for (const [label, spot] of Object.entries(hostile)) {
    await inFrame(`parent.postMessage({ op: "focus", call: 950, value: "1", dock: ${JSON.stringify(spot)}, hasText: false }, "*"), true`);
    await sleep(150);
    placed[label] = (await ui()).docked;
  }
  const isSafe = (mic) => mic && isInside(mic, window_) && isApart(mic, idle.status) && mic.width >= 44 && mic.width <= 56 && mic.width === mic.height;
  await inFrame(`c3.focus("1", { dock: ${JSON.stringify(dock)}, hasText: false }), true`);
  await sleep(150);
  await click(await center("#mic")); // it just moved back: ignored
  await sleep(300);
  const movedTap = (await ui()).dockPressed;
  await settled();
  await click(await center("#mic"));
  await until(async () => (await ui()).dockPressed === "true" && /^\d+:\d\d$/.test((await ui()).dockClock), "the docked recording");
  await sleep(1200);
  const docked = await ui();
  const dockWave = (await waveBars("dock-wave")).inked;
  await click(await center("#cancel"));
  await sleep(600);
  report(dockEarly.dockPressed === "false" && movedTap === "false" && Object.values(placed).every(isSafe) && docked.dockBar && isApart(docked.dockBar, docked.docked) && dockWave > 20, "dock",
    `docked mic tapped as it appeared -> ${dockEarly.dockPressed === "true" ? "RECORDING" : "ignored"}, right after it moved -> ${movedTap === "true" ? "RECORDING" : "ignored"}; hostile spots ${Object.entries(placed).map(([label, mic]) => `${label} ${JSON.stringify(round(mic))}`).join(", ")}; `
    + `settled -> recording, bar ${JSON.stringify(round(docked.dockBar))} with ${dockWave} wave pixels`);
  await inFrame(`c3.focus(null), true`);

  // A recording into a selection still on its way, which C3 then refuses: its first part waited for the selection and
  // never went out, so the session gets no line for the recording at all, not even its last part's "cancelled". The
  // notice the owner is left with says why, and that the recording was cancelled (the part's own row says not sent).
  const heldBefore = (await voiceActs()).length;
  let heldSelection = null;
  const stopHoldingSelection = browser.onEvent(({ method, params, sessionId }) => {
    if (method !== "Fetch.requestPaused" || sessionId !== session) return;
    if (!heldSelection && /"op":"pencil"/.test(params.request.postData ?? "")) heldSelection = params.requestId; // refused below
    else browser.send("Fetch.continueRequest", { requestId: params.requestId }, session).catch(() => {});
  });
  await send("Fetch.enable", { patterns: [{ urlPattern: "*/board/plan/act", requestStage: "Request" }] });
  const toolShown = () => inShell(`document.getElementById("pencil-rectangle").checkVisibility()`);
  if (!(await toolShown())) await click(await center("#pencil"));
  await click(await center("#pencil-rectangle"));
  const [pageTop, partBox] = [await frameTop(), await inFrame(`(() => { const r = document.querySelector('[data-c3-part="1"] p').getBoundingClientRect(); return { x: r.x, y: r.y, width: r.width, height: r.height }; })()`)];
  const corners = [[pageTop.x + partBox.x - 8, pageTop.y + partBox.y - 8], [pageTop.x + partBox.x + partBox.width / 2, pageTop.y + partBox.y + 4],
    [pageTop.x + partBox.x + Math.min(partBox.width, 300) + 8, pageTop.y + partBox.y + partBox.height + 8]];
  await send("Input.dispatchMouseEvent", { type: "mouseMoved", x: corners[0][0], y: corners[0][1] });
  await send("Input.dispatchMouseEvent", { type: "mousePressed", x: corners[0][0], y: corners[0][1], button: "left", buttons: 1, clickCount: 1 });
  for (const [x, y] of corners.slice(1)) await send("Input.dispatchMouseEvent", { type: "mouseMoved", x, y, button: "left", buttons: 1 });
  await send("Input.dispatchMouseEvent", { type: "mouseReleased", x: corners[2][0], y: corners[2][1], button: "left", clickCount: 1 });
  await until(async () => heldSelection !== null, "the selection on its way to C3");
  await until(async () => (await ui()).mic !== null, "the bar for the selection on its way");
  await settled();
  await click(await center("#chat-mic"));
  await until(isRecording, "recording into the selection on its way");
  await sleep(3500); // part 1 ends at 2.5 s and waits for its selection
  await send("Fetch.fulfillRequest", { requestId: heldSelection, responseCode: 400, responseHeaders: [{ name: "Content-Type", value: "application/json" }],
    body: Buffer.from('{"error":"invalid"}').toString("base64") });
  await sleep(3000);
  const heldParts = (await voiceActs()).slice(heldBefore);
  const heldEnd = await ui();
  stopHoldingSelection();
  await send("Fetch.disable");
  if (heldEnd.pressed === "true") { // a shell that kept recording: cancelled here, so the next case starts without it
    await click(await center("#chat-cancel"));
    await until(async () => (await ui()).pressed !== "true", "the recording cancelled", 8000).catch(() => {});
    await sleep(1200);
  }
  report(heldParts.length === 0 && heldEnd.pressed !== "true" && heldEnd.notice === "Selection not sent: C3 refused it. The recording was cancelled.", "refusedheld",
    `a part held for a selection C3 then refused -> voice acts ${describe(heldParts) || "none"}, recording ${heldEnd.pressed === "true" ? "still on" : "ended"}, notice "${heldEnd.notice}"`);

  // Voice durability: every refusal (400 invalid, 403, 409, 413, 500, offline) keeps the audio in memory + IndexedDB
  // with a concrete reason (never "C3 refused it"), offers Download (playable audio file) and Resend, and delivers
  // to the session exactly once when resent.
  const verifyDownloadPlayable = async (label) => {
    const beforeFiles = new Set(fs.readdirSync(downloadsDir));
    await settled();
    await click(await center(".voice-download"));
    let downloaded = "";
    await until(async () => {
      const fresh = fs.readdirSync(downloadsDir).filter((f) => !beforeFiles.has(f) && !f.endsWith(".crdownload") && !f.endsWith(".tmp"));
      if (!fresh.length) return false;
      const full = path.join(downloadsDir, fresh[0]);
      if (fs.statSync(full).size === 0) return false;
      downloaded = full;
      return true;
    }, `downloaded audio file for ${label}`, 8000);
    // Probe with ffmpeg to prove the downloaded file is genuinely playable audio.
    execFileSync("ffmpeg", ["-v", "error", "-i", downloaded, "-f", "null", "-"]);
    return path.basename(downloaded);
  };

  await inFrame(`c3.chat("1"), true`);
  await until(async () => Boolean((await ui()).chat) && (await ui()).mic !== null, "part 1 sheet for durability checks");
  // Discard any kept recording left over from refusedheld above so durability checks start with a clean thread.
  while (await inShell(`Boolean(document.querySelector(".voice-discard"))`)) {
    await inShell(`document.querySelector(".voice-discard").scrollIntoView({ block: "center" }), true`);
    await settled();
    await click(await center(".voice-discard"));
    await sleep(150);
  }

  const refusalCases = [
    { name: "400", status: 400, error: "invalid", wantReason: "invalid" },
    { name: "403", status: 403, error: "forbidden", wantReason: "permission denied" },
    { name: "409", status: 409, error: "conflict", wantReason: "conflict" },
    { name: "413", status: 413, error: "too_big", wantReason: "too long" },
    { name: "500", status: 500, error: "unavailable", wantReason: "server error" },
    { name: "200html", status: 200, html: "<html>Sign in</html>", wantReason: "server error" },
    { name: "offline", status: 0, error: "offline", wantReason: "can't be reached" },
  ];
  let allRefusalsOK = true;
  const refusalDetails = [];
  for (const tc of refusalCases) {
    let failVoice = true;
    const stopFault = browser.onEvent(({ method, params, sessionId }) => {
      if (method !== "Fetch.requestPaused" || sessionId !== session) return;
      const ct = Object.entries(params.request.headers || {}).find(([k]) => k.toLowerCase() === "content-type")?.[1] ?? "";
      if (failVoice && /\/board\/plan\/act$/.test(params.request.url) && ct.startsWith("audio/")) {
        if (tc.status === 0) {
          browser.send("Fetch.failRequest", { requestId: params.requestId, errorReason: "InternetDisconnected" }, session).catch(() => {});
        } else if (tc.html) {
          browser.send("Fetch.fulfillRequest", {
            requestId: params.requestId,
            responseCode: tc.status,
            responseHeaders: [{ name: "Content-Type", value: "text/html" }],
            body: Buffer.from(tc.html).toString("base64"),
          }, session).catch(() => {});
        } else {
          browser.send("Fetch.fulfillRequest", {
            requestId: params.requestId,
            responseCode: tc.status,
            responseHeaders: [{ name: "Content-Type", value: "application/json" }],
            body: Buffer.from(JSON.stringify({ error: tc.error })).toString("base64"),
          }, session).catch(() => {});
        }
        return;
      }
      browser.send("Fetch.continueRequest", { requestId: params.requestId }, session).catch(() => {});
    });
    await send("Fetch.enable", { patterns: [{ urlPattern: "*/board/plan/act", requestStage: "Request" }] });
    const inboundsBefore = receivedInbounds().length;
    const voicesBefore = (await voiceActs()).length;
    await settled();
    await click(await center("#chat-mic"));
    await until(isRecording, `recording for ${tc.name} refusal`);
    await sleep(700);
    await click(await center("#chat-mic"));
    await until(() => inShell(`Boolean(document.querySelector(".voice-resend") && document.querySelector(".voice-download"))`),
      `Resend + Download buttons for ${tc.name}`, 12000);
    const rowState = await inShell(`(() => {
      const row = document.querySelector(".voice-resend")?.closest("li");
      return { text: row?.querySelector(".body")?.textContent ?? "", resend: Boolean(row?.querySelector(".voice-resend")), download: Boolean(row?.querySelector(".voice-download")) };
    })()`);
    const dlFile = await verifyDownloadPlayable(tc.name);
    // Lift the fault and tap Resend: must deliver exactly once to the session.
    failVoice = false;
    await settled();
    await click(await center(".voice-resend"));
    await until(async () => (await voiceActs()).length === voicesBefore + 1, `resent voice act for ${tc.name}`, 10000);
    await until(() => inShell(`!document.querySelector(".voice-resend")`), `cleared unsent row after resend for ${tc.name}`, 8000);
    await sleep(250);
    stopFault();
    await send("Fetch.disable");
    const newInbounds = receivedInbounds().slice(inboundsBefore).filter((entry) => entry.Text.includes("Voice note:"));
    const ok = rowState.resend && rowState.download
      && !rowState.text.includes("C3 refused it")
      && rowState.text.toLowerCase().includes(tc.wantReason)
      && Boolean(dlFile)
      && newInbounds.length === 1;
    if (!ok) allRefusalsOK = false;
    refusalDetails.push(`${tc.name}:${ok ? "ok" : `FAIL(${JSON.stringify({ rowState, dlFile, inbounds: newInbounds.length })})`}`);
  }
  report(allRefusalsOK, "durability", `voice refusal codes -> ${refusalDetails.join(", ")}`);

  // Tab reload persistence: record, fail with 500, reload the tab, verify the note survives in IndexedDB with Resend
  // and Download, download is playable after reload, and Resend delivers it once.
  {
    let failVoice = true;
    const stopReloadFault = browser.onEvent(({ method, params, sessionId }) => {
      if (method !== "Fetch.requestPaused" || sessionId !== session) return;
      const ct = Object.entries(params.request.headers || {}).find(([k]) => k.toLowerCase() === "content-type")?.[1] ?? "";
      if (failVoice && /\/board\/plan\/act$/.test(params.request.url) && ct.startsWith("audio/")) {
        browser.send("Fetch.fulfillRequest", {
          requestId: params.requestId,
          responseCode: 500,
          responseHeaders: [{ name: "Content-Type", value: "application/json" }],
          body: Buffer.from(JSON.stringify({ error: "unavailable" })).toString("base64"),
        }, session).catch(() => {});
        return;
      }
      browser.send("Fetch.continueRequest", { requestId: params.requestId }, session).catch(() => {});
    });
    await send("Fetch.enable", { patterns: [{ urlPattern: "*/board/plan/act", requestStage: "Request" }] });
    await settled();
    await click(await center("#chat-mic"));
    await until(isRecording, "recording for reload durability");
    await sleep(700);
    await click(await center("#chat-mic"));
    await until(() => inShell(`Boolean(document.querySelector(".voice-resend"))`), "not-sent row before tab reload", 8000);
    failVoice = false;
    stopReloadFault();
    await send("Fetch.disable");

    const inboundsBeforeReload = receivedInbounds().length;
    const voicesBeforeReload = (await voiceActs()).length;
    await inShell("window.__beforeReload = true");
    await send("Page.addScriptToEvaluateOnNewDocument", { source: "delete window.MediaStreamTrackProcessor" }); // for "noreader" below
    await send("Page.reload");
    await until(() => inShell(`!window.__beforeReload && document.body?.dataset.mode === "live" && Boolean(document.querySelector("#unsent .unsent-open") && document.querySelector("#unsent .unsent-dl"))`),
      "restored unsent voice entry + direct Download in panel after reload", 12000);
    await click(await center("#status"));
    await until(async () => (await ui()).panel, "panel open after reload");
    await click(await center("#unsent .unsent-open"));
    await until(() => inShell(`Boolean(document.querySelector(".voice-resend") && document.querySelector(".voice-download"))`), "restored Resend + Download in chat after reload", 8000);
    const reloadDl = await verifyDownloadPlayable("reload");
    await settled();
    await click(await center(".voice-resend"));
    await until(async () => (await voiceActs()).length === voicesBeforeReload + 1, "post-reload resent voice act", 10000);
    await until(() => inShell(`!document.querySelector(".voice-resend") && document.getElementById("unsent").hidden`), "unsent cleared after post-reload Resend", 8000);
    await sleep(250);
    const reloadInbounds = receivedInbounds().slice(inboundsBeforeReload).filter((entry) => entry.Text.includes("Voice note:"));
    report(Boolean(reloadDl) && reloadInbounds.length === 1, "reloaddb",
      `tab reload with unsent voice note -> restored in panel & thread, downloaded ${reloadDl}, resent once (${reloadInbounds.length} session inbound)`);
  }

  // Safari and Firefox can't read the track in the page: there the wave comes from an AudioContext. The checks from here on
  // run that way too.
  const lastNote = (await voiceActs()).at(-1).id;
  const noReader = await recordWave();
  await until(async () => { // its last part answered: a later answer would take the next proposal's button away
    const note = (await voiceActs()).at(-1);
    return note.id > lastNote && !note.has_more && (await log()).some((entry) => entry.dir === "out" && entry.op === "message" && entry.reply_to === note.id);
  }, "the answer to the note without a track reader", 15000);
  const contexts = await inShell("__audioContexts.length");
  report(noReader.follows && contexts === 1 && (await listening()).mics === 0, "noreader", `no track reader -> ${noReader.text}; ${contexts} AudioContext`);
  // A phone may suspend that context once the mic opens: while it records, the shell resumes it.
  await settled();
  await click(await center("#chat-mic"));
  await until(isRecording, "recording for the suspend check");
  const suspendedTo = await inShell(`(async () => { const context = __audioContexts.at(-1); await context.suspend(); return context.state; })()`);
  await sleep(600);
  const resumedTo = await inShell("__audioContexts.at(-1).state");
  await click(await center("#chat-cancel"));
  await until(async () => (await ui()).pressed === "false", "Cancel to end the suspend check's recording");
  report(suspendedTo === "suspended" && resumedTo === "running", "suspend", `audio context suspended mid-recording -> ${suspendedTo}, 0.6 s later -> ${resumedTo}`);

  // Approve + page-resend race during recording + settled part + removed-part fallback to general.
  {
    for (let last = -1, now = (await log()).length; now !== last; await sleep(1200)) [last, now] = [now, (await log()).length];
    await typeInSheet("Please propose settling part 1.");
    await click(await center("#chat-send"));
    await until(async () => (await ui()).applies.length === 1, "proposal button for approve-resend race", 10000);
    await settled();
    // Pause the approve POST so we start recording deterministically BEFORE the approve-resend page arrives.
    let heldApprove = null;
    const stopApproveHold = browser.onEvent(({ method, params, sessionId }) => {
      if (method !== "Fetch.requestPaused" || sessionId !== session) return;
      if (!heldApprove && /\/board\/plan\/act$/.test(params.request.url) && (params.request.postData ?? "").includes('"op":"approve"')) {
        heldApprove = params.requestId;
        return;
      }
      browser.send("Fetch.continueRequest", { requestId: params.requestId }, session).catch(() => {});
    });
    await send("Fetch.enable", { patterns: [{ urlPattern: "*/board/plan/act", requestStage: "Request" }] });
    const revBefore = await inShell(`fetch(location.pathname + "/state").then((r) => r.json()).then((s) => s.rev)`);
    await click(await center("#chat-lines .apply"));
    await until(async () => heldApprove !== null, "approve POST held in flight", 8000);
    await settled();
    await click(await center("#chat-mic"));
    await until(isRecording, "recording started before approve-resend", 8000);
    // Release approve while recording is in progress: the new page revision lands and settles part 1 mid-recording!
    await send("Fetch.continueRequest", { requestId: heldApprove });
    stopApproveHold();
    await send("Fetch.disable");
    await until(async () => (await inShell(`fetch(location.pathname + "/state").then((r) => r.json()).then((s) => s.rev)`)) > revBefore,
      "approve-resend new page revision during recording", 10000);
    const midRecording = await isRecording();
    const voicesBeforeSettle = (await voiceActs()).length;
    await sleep(500);
    await click(await center("#chat-mic"));
    await until(async () => (await voiceActs()).length === voicesBeforeSettle + 1, "voice delivered across approve-resend on settled part", 10000);
    const settledVoice = (await voiceActs()).at(-1);
    report(midRecording && settledVoice?.part === "1", "settled",
      `approve-resend arrived mid-recording (kept recording=${midRecording}) -> delivered to settled part ${JSON.stringify(settledVoice?.part)} (msg ${settledVoice?.id})`);

    // Removed part fallback: record on part 2, fail 500, resend a page WITHOUT data-c3-part="2", tap Resend -> goes to general.
    await inFrame(`c3.chat("2"), true`);
    await until(async () => Boolean((await ui()).chat) && (await ui()).title.includes("Second") && (await ui()).mic !== null, "part 2 sheet for removed-part check");
    let failPart2 = true;
    const stopPart2Fault = browser.onEvent(({ method, params, sessionId }) => {
      if (method !== "Fetch.requestPaused" || sessionId !== session) return;
      const ct = Object.entries(params.request.headers || {}).find(([k]) => k.toLowerCase() === "content-type")?.[1] ?? "";
      if (failPart2 && /\/board\/plan\/act$/.test(params.request.url) && ct.startsWith("audio/")) {
        browser.send("Fetch.fulfillRequest", {
          requestId: params.requestId,
          responseCode: 500,
          responseHeaders: [{ name: "Content-Type", value: "application/json" }],
          body: Buffer.from(JSON.stringify({ error: "unavailable" })).toString("base64"),
        }, session).catch(() => {});
        return;
      }
      browser.send("Fetch.continueRequest", { requestId: params.requestId }, session).catch(() => {});
    });
    await send("Fetch.enable", { patterns: [{ urlPattern: "*/board/plan/act", requestStage: "Request" }] });
    await settled();
    await click(await center("#chat-mic"));
    await until(isRecording, "recording on part 2 before part removal");
    await sleep(700);
    await click(await center("#chat-mic"));
    await until(() => inShell(`Boolean(document.querySelector(".voice-resend"))`), "part 2 not-sent row", 8000);
    failPart2 = false;
    stopPart2Fault();
    await send("Fetch.disable");

    const trimmedPage = path.join(work, "trimmed.html");
    fs.writeFileSync(trimmedPage, `<!doctype html><html><body><section data-c3-part="1"><h1>1 First part</h1><p>Only part 1 remains.</p></section><script src="/board/assets/board-sdk.js"></script><script>c3.threads();</script></body></html>`);
    fs.appendFileSync(control, `page plan ${trimmedPage}\n`);
    await until(() => inFrame(`!document.querySelector('[data-c3-part="2"]')`), "part 2 removed from page", 10000);
    await sleep(300);
    const voicesBeforeFallback = (await voiceActs()).length;
    await settled();
    await click(await center(".voice-resend"));
    await until(async () => (await voiceActs()).length === voicesBeforeFallback + 1, "resent voice after part 2 removal", 10000);
    const fallbackVoice = (await voiceActs()).at(-1);
    report(fallbackVoice?.part === "general", "gonepart",
      `part 2 removed after failed voice note -> Resend delivered to part ${JSON.stringify(fallbackVoice?.part)} (msg ${fallbackVoice?.id})`);

    // Script-rendered / ad-hoc part (not in static [data-c3-part] HTML) must deliver to that part, never reroute to general.
    await inFrame(`c3.chat("adhoc-card", { title: "Dynamic Card" }), true`);
    await until(async () => Boolean((await ui()).chat) && (await ui()).title === "Dynamic Card" && (await ui()).mic !== null, "ad-hoc script part sheet", 8000);
    const voicesBeforeAdhoc = (await voiceActs()).length;
    await settled();
    await click(await center("#chat-mic"));
    await until(isRecording, "recording on ad-hoc part", 8000);
    await sleep(700);
    await click(await center("#chat-mic"));
    await until(async () => (await voiceActs()).length === voicesBeforeAdhoc + 1, "ad-hoc part voice delivered", 10000);
    const adhocVoice = (await voiceActs()).at(-1);
    report(adhocVoice?.part === "adhoc-card", "adhocpart",
      `voice recorded on script-rendered part "adhoc-card" -> delivered to ${JSON.stringify(adhocVoice?.part)} (msg ${adhocVoice?.id})`);
  }

  // Make read-only mid-recording: the last part's line reaches C3 before the board stops taking acts.
  await inFrame(`c3.chat("1"), true`);
  await until(async () => (await ui()).mic !== null, "the sheet again");
  partsBefore = await recordPastOnePart();
  await inShell("window.confirm = () => true, true");
  await click(await center("#status"));
  await until(async () => (await ui()).panel, "the panel");
  await click(await center("#close"));
  await until(() => inShell(`fetch(location.pathname + "/state").then((r) => r.json()).then((s) => s.closed)`), "the board to be read-only", 15000);
  await sleep(300);
  const closedParts = (await voiceActs()).slice(partsBefore);
  const closed = await ui();
  report(describe(closedParts) === "1+, 2 cancelled" && closed.notice === "The board is read-only now: the recording stopped." && !closed.mic && !closed.recorder && closed.placeholder === "This board is read-only.", "readonly",
    `a part out, then Make read-only -> voice acts ${describe(closedParts)} before it closed; notice "${closed.notice}", mic ${closed.mic ? "shown" : "gone"}, box "${closed.placeholder}"`);
  report(errors.length === 0, "errors", `${errors.length} errors${errors.length ? `: ${errors.join(" | ")}` : ""}`);
} catch (error) {
  report(false, "run", error.message);
} finally {
  await browser.close();
  fs.rmSync(info, { force: true });
  harness.kill();
  fs.rmSync(work, { recursive: true, force: true });
}
const failed = results.filter((isPass) => !isPass).length;
console.log(failed ? `${failed} check(s) failed` : `${results.length} checks passed`);
process.exit(failed ? 1 : 0);
