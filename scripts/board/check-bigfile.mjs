#!/usr/bin/env node
// Big files on a board, browser check: the REAL Go board and upload routes (TestBoardBrowserHarness, whose fake agent
// answers every line and fetches an uploaded file as a session would), C3's real shell and SDK, and headless Chromium.
// A file over 20 MB goes up in pieces in a row of its own while other words and files go past it, and becomes one file
// act; it survives a lost network, a sign-out and a reload; × takes it back, and only it. What C3 says of a file shows.
// Usage: check-bigfile.mjs <c3 checkout> [--shots <dir>]. Prints PASS/FAIL per check; exit 1 on any FAIL.

import crypto from "node:crypto";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { Browser } from "./cdp.mjs";

const [checkout = process.cwd(), , shots = ""] = process.argv.slice(2);
const MIB = 1 << 20;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const work = fs.mkdtempSync(path.join(os.tmpdir(), "c3-bigfile-check-"));
const results = [];
const report = (isPass, name, detail) => { results.push(isPass); console.log(`${isPass ? "PASS" : "FAIL"}  ${name.padEnd(9)} ${detail}`); };

// The network between the browser and C3: rate limits what the browser sends (bytes a second, 0: not at all), and it can
// be down.
const network = { rate: 0, isDown: false, isFull: false, port: 0, links: new Set() };
const proxy = net.createServer((browser) => {
  if (network.isDown || !network.port) return browser.destroy();
  const c3 = net.connect(network.port, "127.0.0.1");
  const link = { browser, c3 };
  network.links.add(link);
  browser.on("data", async (chunk) => {
    if (network.rate) { browser.pause(); await sleep(1000 * chunk.length / network.rate); browser.resume(); }
    c3.write(chunk);
  });
  c3.on("data", (chunk) => browser.write(chunk));
  const end = () => { network.links.delete(link); browser.destroy(); c3.destroy(); };
  for (const socket of [browser, c3]) { socket.on("error", end); socket.on("close", end); }
});
await new Promise((resolve) => proxy.listen(0, "127.0.0.1", resolve));
const origin = `http://127.0.0.1:${proxy.address().port}`;
function cut() { network.isDown = true; for (const { browser, c3 } of [...network.links]) { browser.destroy(); c3.destroy(); } }

const info = path.join(work, "harness.json");
const inboundsPath = path.join(work, "inbounds.jsonl");
// GOTMPDIR too: Go puts a test's folder there when it is set, and "stop" and "left ×" look for C3's files under work.
const harness = spawn("go", ["test", "./internal/channel/web/", "-run", "^TestBoardBrowserHarness$", "-count=1", "-timeout=20m"], {
  cwd: checkout, stdio: "ignore", env: { ...process.env, TMPDIR: work, GOTMPDIR: work, C3_BOARD_HARNESS: info, C3_BOARD_HARNESS_SECONDS: "900", C3_BOARD_HARNESS_INBOUNDS: inboundsPath, C3_BOARD_HARNESS_ORIGIN: origin },
});
for (let waited = 0; !fs.existsSync(info); waited += 200) {
  if (waited > 180000) throw new Error("the harness did not start");
  await sleep(200);
}
const { url, cookies, boards, control } = JSON.parse(fs.readFileSync(info, "utf8"));
network.port = Number(new URL(url).port);
const board = origin + new URL(boards.plan).pathname;
const inbounds = () => (fs.existsSync(inboundsPath) ? fs.readFileSync(inboundsPath, "utf8").split("\n").filter(Boolean).map((line) => JSON.parse(line)) : []);

const sums = {};
function makeFile(name, bytes) {
  const file = path.join(work, name), content = crypto.randomBytes(bytes);
  fs.writeFileSync(file, content);
  sums[name] = crypto.createHash("sha256").update(content).digest("hex");
  return file;
}

const browser = Browser.launch({ width: 390, height: 844 });
const errors = [];
try {
  const session = await browser.newPage();
  let frameSession = null, asked = 0;
  const send = (method, params) => browser.send(method, params, session);
  browser.onEvent(({ method, params, sessionId }) => {
    if (method === "Runtime.exceptionThrown" && (sessionId === session || sessionId === frameSession)) errors.push(params.exceptionDetails.exception?.description ?? params.exceptionDetails.text);
    if (method === "Page.javascriptDialogOpening" && sessionId === session) { asked++; send("Page.handleJavaScriptDialog", { accept: true }).catch(() => {}); }
    if (method === "Target.attachedToTarget" && params.targetInfo.type === "iframe") {
      frameSession = params.sessionId;
      browser.send("Runtime.enable", {}, frameSession).catch(() => {});
    }
  });
  for (const domain of ["Page", "Runtime", "Network", "DOM"]) await send(`${domain}.enable`);
  await send("Target.setAutoAttach", { autoAttach: true, waitForDebuggerOnStart: false, flatten: true });
  await send("Emulation.setDeviceMetricsOverride", { width: 390, height: 844, deviceScaleFactor: 2, mobile: true });
  await send("Emulation.setTouchEmulationEnabled", { enabled: true, maxTouchPoints: 1 });
  await send("Network.setCookie", { ...cookies[0], url: origin });
  await send("Page.addScriptToEvaluateOnNewDocument", { source: `try { localStorage.setItem("c3.board.readAloud", "off"); } catch { /* the sandboxed frame */ }` });

  async function evaluate(expression, sessionId = session) {
    const result = await browser.send("Runtime.evaluate", { expression, awaitPromise: true, returnByValue: true }, sessionId);
    if (result.exceptionDetails) throw new Error(`threw: ${result.exceptionDetails.exception?.description ?? result.exceptionDetails.text}`);
    return result.result.value;
  }
  const inFrame = (expression) => evaluate(expression, frameSession);
  const text = (id) => evaluate(`(() => { const e = document.getElementById(${JSON.stringify(id)}); return e.hidden || !e.checkVisibility() ? "" : e.value ?? e.textContent; })()`);
  /** The rows of big files in the open sheet: name line, words, foot, and whether × shows. */
  const bigRows = () => evaluate(`[...document.querySelectorAll("#chat-lines .msg.big")].map((row) => ({ name: row.querySelector(".label").textContent, text: row.querySelector(".body")?.textContent ?? "",
    foot: row.querySelector(".meta").textContent, quoted: row.querySelector(".quoted")?.textContent ?? "", isDroppable: !row.querySelector(".drop").hidden }))`);
  async function until(check, what, ms = 40000) {
    for (const end = Date.now() + ms; Date.now() < end; await sleep(40)) { const found = await check().catch(() => false); if (found) return found; }
    throw new Error(`timed out waiting for ${what}; rows ${JSON.stringify(await bigRows().catch(() => null))}, error "${await text("chat-error").catch(() => "")}"`);
  }
  const untilRow = (check, what, ms) => until(async () => (await bigRows()).find(check), what, ms);
  async function click(selector) {
    await sleep(650); // past the 500 ms every sheet button waits after the sheet opens or moves
    const { x, y } = await evaluate(`(() => { const e = document.querySelector(${JSON.stringify(selector)}); e.scrollIntoView({ block: "nearest" }); const r = e.getBoundingClientRect(); return { x: r.x + r.width / 2, y: r.y + r.height / 2 }; })()`);
    for (const type of ["mousePressed", "mouseReleased"]) await send("Input.dispatchMouseEvent", { type, x, y, button: "left", clickCount: 1 });
    await sleep(100);
  }
  const log = () => evaluate(`fetch(location.pathname + "/state").then((r) => r.json()).then((s) => s.log)`);
  const fileActs = async (name) => (await log()).filter((entry) => entry.op === "file" && entry.name === name);
  /** The act of name once a session has fetched it: {act, inbound, isIntact}. */
  const delivered = (name) => until(async () => {
    const [act] = await fileActs(name);
    const fetched = act && inbounds().find((line) => line.fetched === act.id);
    return fetched && { act, inbound: inbounds().find((line) => line.MessageID === act.id), isIntact: fetched.sha256 === sums[name] };
  }, `${name} to reach the session`, 90000);
  async function shot(name) {
    if (!shots) return;
    fs.mkdirSync(shots, { recursive: true });
    for (const scheme of ["light", "dark"]) {
      await send("Emulation.setEmulatedMedia", { features: [{ name: "prefers-color-scheme", value: scheme }] });
      await sleep(150);
      fs.writeFileSync(path.join(shots, `bigfile-${name}-${scheme}.png`), Buffer.from((await send("Page.captureScreenshot", { format: "png" })).data, "base64"));
    }
  }
  async function openChat(part) {
    await until(() => inFrame("Boolean(window.c3)"), "the page in its frame");
    await inFrame(`c3.chat(${JSON.stringify(part)}), true`);
    await until(() => evaluate(`document.getElementById("chat").checkVisibility()`), "the chat sheet");
  }
  async function load(part) {
    await send("Page.navigate", { url: board });
    await until(() => evaluate(`document.readyState === "complete" && document.getElementById("session").textContent !== ""`), "the board");
    await sleep(500);
    if (part) await openChat(part);
  }
  async function type(words) { await evaluate(`document.getElementById("chat-text").focus(), true`); await send("Input.insertText", { text: words }); }
  async function pick(...files) {
    const { root } = await send("DOM.getDocument");
    const { nodeId } = await send("DOM.querySelector", { nodeId: root.nodeId, selector: "#chat-file" });
    await send("DOM.setFileInputFiles", { nodeId, files });
    await sleep(150);
  }
  const percent = (row) => Number(/(\d+)%/.exec(row.foot)?.[1] ?? 0);
  /** × of the row whose text has words, by a real press. */
  async function drop(words) {
    await evaluate(`(() => { for (const row of document.querySelectorAll("#chat-lines .msg.big")) row.querySelector(".drop").toggleAttribute("data-press", row.textContent.includes(${JSON.stringify(words)})); return true; })()`);
    await click("#chat-lines .msg.big .drop[data-press]");
  }
  /** Swipes the line with these words to the right: the next message answers it. */
  async function swipe(words) {
    await until(() => evaluate(`[...document.querySelectorAll("#chat-lines .msg")].some((row) => row.textContent.includes(${JSON.stringify(words)}))`), "the line to swipe");
    await sleep(700); // the sheet comes to rest
    const { x, y } = await evaluate(`(() => { const row = [...document.querySelectorAll("#chat-lines .msg")].find((each) => each.textContent.includes(${JSON.stringify(words)}));
      row.scrollIntoView({ block: "center" }); const box = row.getBoundingClientRect(); return { x: box.x + 20, y: box.y + box.height / 2 }; })()`);
    await send("Input.dispatchTouchEvent", { type: "touchStart", touchPoints: [{ x, y }] });
    for (const moved of [12, 24, 36, 48, 60]) { await send("Input.dispatchTouchEvent", { type: "touchMove", touchPoints: [{ x: x + moved, y }] }); await sleep(30); }
    await send("Input.dispatchTouchEvent", { type: "touchEnd", touchPoints: [] });
    await until(async () => (await text("chat-reply-text")).includes(words), "the reply bar");
  }
  const stored = () => fs.readdirSync(work, { recursive: true }).filter((name) => /uploads\/files\/up-/.test(name));
  /** Answers the page's requests to pattern by answer(request): how to fail or fulfil it, or nothing to let it through. */
  async function intercept(pattern, answer) {
    await send("Fetch.enable", { patterns: [{ urlPattern: pattern, requestStage: "Request" }] });
    const stop = browser.onEvent(({ method, params, sessionId }) => {
      if (method !== "Fetch.requestPaused" || sessionId !== session) return;
      const { errorReason, ...response } = answer(params.request) ?? {};
      const how = errorReason ? "failRequest" : response.responseCode ? "fulfillRequest" : "continueRequest";
      send(`Fetch.${how}`, { requestId: params.requestId, ...(errorReason ? { errorReason } : response) }).catch(() => {});
    });
    return async () => { stop(); await send("Fetch.disable"); };
  }
  const isOver = async () => { const rows = await bigRows(); return rows.every((row) => row.foot.startsWith("Not sent")) && [rows]; };
  const notes = () => evaluate(`Object.keys(localStorage).filter((key) => key.startsWith("c3-upload:")).length`);
  async function step(name, run) {
    try { const [isPass, detail] = await run(); report(isPass, name, detail); } catch (error) { report(false, name, error.message); }
    Object.assign(network, { rate: 0, isDown: false, isFull: false });
    for (const name of Object.keys(sums)) fs.rmSync(path.join(work, name), { force: true }); // they add up, and /tmp is often memory
    for (const name of stored()) fs.rmSync(path.join(work, name), { force: true });
  }

  await load("1");
  await step("beside", async () => {
    await type("First words.");
    await click("#chat-send");
    const first = await until(async () => (await log()).find((entry) => entry.text === "First words."), "the first comment");
    await until(() => evaluate(`document.querySelectorAll("#chat-lines .msg.mine").length === 1 && document.querySelectorAll("#chat-lines .msg").length === 2`), "the answer");
    await sleep(650);
    const from = await evaluate(`(() => { const r = document.querySelector("#chat-lines .msg.mine").getBoundingClientRect(); return { x: r.x + 20, y: r.y + r.height / 2 }; })()`);
    await send("Input.dispatchTouchEvent", { type: "touchStart", touchPoints: [from] });
    for (const moved of [12, 24, 36, 48, 60]) { await send("Input.dispatchTouchEvent", { type: "touchMove", touchPoints: [{ x: from.x + moved, y: from.y }] }); await sleep(30); }
    await send("Input.dispatchTouchEvent", { type: "touchEnd", touchPoints: [] });
    await until(async () => (await text("chat-reply-text")) === "First words.", "the reply bar");
    network.rate = 3 * MIB;
    await type("the north wall");
    await pick(makeFile("Site walk.mp4", 24 * MIB), makeFile("small.txt", 64000));
    const tray = await evaluate(`document.querySelectorAll("#chat-tray li").length`);
    await click("#chat-send");
    const sending = await untilRow((row) => percent(row) >= 10 && /^sending… \d+% · [\d.]+ [MK]B\/s · \d+ (s|min) left$/.test(row.foot), "its progress, speed and time left");
    await shot("sending");
    await until(async () => (await fileActs("small.txt")).length === 1, "the small file past it");
    await type("Words meanwhile.");
    await click("#chat-send");
    await until(async () => (await log()).some((entry) => entry.text === "Words meanwhile."), "the words past it");
    const still = (await bigRows())[0];
    cut();
    const lost = await untilRow((row) => row.foot === "connection lost, trying again", "the lost connection to show");
    await shot("lost");
    await sleep(3000);
    Object.assign(network, { rate: 0, isDown: false });
    const { act, inbound, isIntact } = await delivered("Site walk.mp4");
    await until(async () => (await bigRows()).length === 0, "its row to become the message");
    await until(async () => (await log()).some((entry) => entry.dir === "out" && entry.reply_to === act.id), "the agent's answer");
    const acts = await fileActs("Site walk.mp4"), small = (await fileActs("small.txt"))[0];
    return [tray === 2 && sending.text === "the north wall" && sending.quoted.includes("First words.") && still && percent(still) < 100 && Boolean(lost) && acts.length === 1 && isIntact
      && act.part === "1" && act.text === "the north wall" && act.ref === first.id && act.size === 24 * MIB && small.text === "" && small.id < act.id
      && inbound.Attachments.length === 1 && inbound.Attachments[0].Kind === "document" && await notes() === 0,
    `"${sending.foot}"; a small file and words went past it at ${percent(still)}%; then "${lost.foot}"; ${acts.length} act, caption "${act.text}", answering msg ${act.ref}, intact ${isIntact}`];
  });

  await step("limit", async () => {
    await type("too much");
    await pick(makeFile("Too big.mov", 32 * MIB));
    await click("#chat-send");
    const refused = await untilRow((row) => row.foot.startsWith("Not sent"), "the refusal");
    await shot("refused");
    await click("#chat-lines .msg.big .drop");
    await until(async () => (await bigRows()).length === 0, "the row to go");
    const box = await text("chat-text");
    await evaluate(`document.getElementById("chat-text").value = "", true`);
    return [refused.foot === "Not sent: it is over the limit of 31.5 MB a file." && box === "too much" && (await fileActs("Too big.mov")).length === 0, `"${refused.foot}"; × put "${box}" back in the box`];
  });

  const filesAtC3 = () => fs.readdirSync(work, { recursive: true }).filter((name) => /uploads\/files\/up-/.test(name)).length;

  await step("stop", async () => {
    network.rate = 2 * MIB;
    await type("on second thought");
    await pick(makeFile("Stopped.mp4", 24 * MIB));
    await click("#chat-send");
    await untilRow((row) => percent(row) >= 8, "some of it to go");
    const before = filesAtC3();
    await click("#chat-lines .msg.big .drop");
    await until(async () => (await bigRows()).length === 0, "the row to go");
    const box = await text("chat-text");
    await evaluate(`document.getElementById("chat-text").value = "", true`);
    network.rate = 0;
    await sleep(1500);
    const kept = filesAtC3();
    return [box === "on second thought" && (await fileActs("Stopped.mp4")).length === 0 && await notes() === 0 && before > 0 && kept === 0, `× put "${box}" back; no act, no note, ${kept} of ${before} files left at C3`];
  });

  await step("reload", async () => {
    network.rate = 2 * MIB;
    await pick(makeFile("Reloaded.mp4", 24 * MIB));
    await click("#chat-send");
    await untilRow((row) => percent(row) >= 25, "a quarter of it to go");
    asked = 0;
    await load();
    const notice = await text("toast");
    await openChat("1");
    const left = await untilRow((row) => row.foot.startsWith("Not finished"), "the row of what was cut off");
    await shot("left");
    network.rate = 2 * MIB;
    await pick(path.join(work, "Reloaded.mp4"));
    await click("#chat-send");
    const on = await untilRow((row) => percent(row) > 0, "it to go on");
    const rows = (await bigRows()).length;
    network.rate = 0;
    const { isIntact } = await delivered("Reloaded.mp4");
    return [asked === 1 && notice.includes("Reloaded.mp4") && left.isDroppable && percent(on) >= 20 && rows === 1 && isIntact && (await fileActs("Reloaded.mp4")).length === 1,
      `leaving asked ${asked} time; "${notice}"; row "${left.foot}"; the same file went on at ${percent(on)}%, ${rows} row; intact ${isIntact}`];
  });

  await step("left ×", async () => {
    network.rate = 2 * MIB;
    await pick(makeFile("Given up.mp4", 24 * MIB));
    await click("#chat-send");
    await untilRow((row) => percent(row) >= 10, "some of it to go");
    await load("1");
    await untilRow((row) => row.foot.startsWith("Not finished"), "the row of what was cut off");
    const { targetId } = await browser.send("Target.createTarget", { url: "about:blank" }); // the page that has it is alive: another tab says nothing of it
    const { sessionId: other } = await browser.send("Target.attachToTarget", { targetId, flatten: true });
    await browser.send("Network.setCookie", { ...cookies[0], url: origin }, other);
    await browser.send("Page.navigate", { url: board }, other);
    await sleep(4000);
    const elsewhere = await evaluate(`document.getElementById("toast").textContent`, other);
    await browser.send("Target.closeTarget", { targetId });
    const before = filesAtC3();
    await click("#chat-lines .msg.big .drop");
    await until(async () => (await bigRows()).length === 0 && filesAtC3() === before - 1, "C3 to drop it");
    await load("1");
    await sleep(1000);
    return [elsewhere === "" && await notes() === 0 && (await bigRows()).length === 0, `another tab said "${elsewhere}"; × took the row, the note and C3's ${before - filesAtC3()} file; nothing after another reload`];
  });

  await step("last word", async () => {
    await send("Fetch.enable", { patterns: [{ urlPattern: "*/file", requestStage: "Request" }] }); // the act never gets out
    let isActLost = false;
    const stop = browser.onEvent(({ method, params, sessionId }) => { if (method === "Fetch.requestPaused" && sessionId === session) isActLost = true, send("Fetch.failRequest", { requestId: params.requestId, errorReason: "Failed" }).catch(() => {}); });
    await type("said after the reload");
    await pick(makeFile("Last word.mp4", 21 * MIB));
    await click("#chat-send");
    await until(async () => isActLost, "its act to be lost", 60000);
    const waiting = await untilRow((row) => row.foot === "connection lost, trying again", "the row to say so");
    stop();
    await send("Fetch.disable");
    await load();
    const { act, isIntact } = await delivered("Last word.mp4");
    return [isIntact && !waiting.isDroppable && act.text === "said after the reload" && (await fileActs("Last word.mp4")).length === 1 && await notes() === 0, `C3 has it all and its act is lost: × ${waiting.isDroppable ? "still offered" : "gone"}; said again after a reload with nothing picked, once, "${act.text}"; intact ${isIntact}`];
  });

  await step("twice", async () => {
    await load("1");
    const file = makeFile("Twice.mp4", 21 * MIB);
    await type("only once said");
    await pick(file, file);
    await click("#chat-send");
    await until(async () => (await fileActs("Twice.mp4")).length === 2 && !(await bigRows()).length, "both acts", 120000);
    const captions = (await fileActs("Twice.mp4")).map((act) => act.text ?? "");
    return [captions.toSorted().join("|") === "|only once said" && await notes() === 0, `one file twice in a tray -> 2 acts, captions ${JSON.stringify(captions)}`];
  });

  await step("unheard", async () => {
    const outcomes = [];
    for (const how of ["no network", "signed out"]) {
      const name = `Unheard, ${how}.mp4`, words = `words, ${how}`;
      await load("1");
      if (how === "no network") cut(); else await send("Network.clearBrowserCookies");
      await type(words);
      await pick(makeFile(name, 21 * MIB));
      await click("#chat-send");
      const before = await untilRow((row) => row.foot === (how === "no network" ? "connection lost, trying again" : "waiting for you to sign in"), "C3 not to hear of it", 40000);
      network.isDown = false;
      await send("Network.setCookie", { ...cookies[0], url: origin });
      await load("1");
      const left = await untilRow((row) => row.name.includes(name), "its row after the reload");
      const notice = await text("toast");
      if (how === "no network") { // a new pick brings the words back, × does too
        await pick(path.join(work, name));
        await click("#chat-send");
        const { act } = await delivered(name);
        outcomes.push([left.text === words && notice.includes(name) && act.text === words, `${before.foot} -> after a reload "${left.foot}", picked again it went with "${act.text}"`]);
      } else {
        await drop(name);
        await until(async () => !(await bigRows()).length, "the row to go");
        const box = await text("chat-text");
        await evaluate(`document.getElementById("chat-text").value = "", true`);
        outcomes.push([left.text === words && notice.includes(name) && box === words && await notes() === 0, `${before.foot} -> after signing in here "${left.foot}", × put "${box}" back`]);
      }
    }
    return [outcomes.every(([isPass]) => isPass), outcomes.map(([, detail]) => detail).join("; ")];
  });

  await step("panel", async () => {
    await load("1");
    network.rate = 1 * MIB;
    await pick(makeFile("Under way.mp4", 24 * MIB));
    await click("#chat-send");
    await untilRow((row) => percent(row) >= 4, "some to go");
    await send("Network.clearBrowserCookies");
    cut();
    network.isDown = false;
    const line = await until(async () => { const now = await evaluate(`document.getElementById("session").textContent`); return now.startsWith("Signed out") && now; }, "the panel to say so", 40000);
    await send("Network.setCookie", { ...cookies[0], url: origin });
    network.rate = 0;
    const { isIntact } = await delivered("Under way.mp4");
    return [line.includes("another tab") && isIntact, `signed out with a file under way -> "${line}"; signed in elsewhere it went on; intact ${isIntact}`];
  });

  await step("× old row", async () => {
    await load("1");
    const file = makeFile("Again.mp4", 24 * MIB);
    network.rate = 6 * MIB;
    let isRefused = false;
    const stop = await intercept("*/files/up-*", ({ method }) => {
      if (method !== "PATCH" || isRefused || !network.isFull) return undefined;
      isRefused = true;
      return { responseCode: 507, responseHeaders: [{ name: "Upload-Error", value: "no_space" }] };
    });
    await pick(file);
    await click("#chat-send");
    await untilRow((row) => percent(row) >= 15, "some to go");
    network.isFull = true;
    const refused = await untilRow((row) => row.foot.startsWith("Not sent"), "the refusal");
    await stop();
    network.rate = 3 * MIB;
    await pick(file);
    await click("#chat-send");
    await until(async () => (await bigRows()).some((row) => percent(row) >= 25), "the second to go on");
    await drop("Not sent");
    await sleep(1500);
    network.rate = 0;
    const [rows] = await until(isOver, "an end", 120000);
    return [rows.length === 0 && (await delivered("Again.mp4")).isIntact, `"${refused.foot}"; sent again, × on the old row -> ${rows.length ? `"${rows[0].foot}"` : "the new one arrived"}`];
  });

  await step("× refused", async () => {
    let isRefused = false;
    const stop = await intercept("*/files/up-*", ({ method }) => {
      if (method !== "PATCH" || isRefused || !stored().length) return undefined;
      isRefused = true;
      return { responseCode: 507, responseHeaders: [{ name: "Upload-Error", value: "no_space" }] };
    });
    const before = stored().length;
    await pick(makeFile("Alone.mp4", 21 * MIB));
    await click("#chat-send");
    await untilRow((row) => row.foot.startsWith("Not sent"), "the refusal");
    const during = stored().length;
    await drop("Alone.mp4");
    await until(async () => stored().length === before, "C3 to drop it");
    await stop();
    return [during === before + 1, `a refused file alone: × takes C3's ${during - before} file too`];
  });

  await step("× again", async () => {
    network.rate = 4 * MIB;
    const file = makeFile("Taken back.mp4", 24 * MIB);
    await pick(file);
    await click("#chat-send");
    await untilRow((row) => percent(row) >= 15, "some to go");
    let lost = 0;
    const stop = await intercept("*/files/up-*", ({ method }) => (method === "DELETE" && lost < 2 ? (lost++, { errorReason: "ConnectionReset" }) : undefined));
    await drop("Taken back.mp4");
    await pick(file, file);
    await click("#chat-send");
    await sleep(4000);
    network.rate = 0;
    const [rows] = await until(isOver, "an end", 120000);
    await stop();
    const acts = await fileActs("Taken back.mp4");
    return [lost === 2 && rows.length === 0 && acts.length === 2, `×, its removal lost ${lost} times, the same file twice again -> ${rows.length ? `"${rows[0].foot}"` : `${acts.length} acts`}`];
  });

  await step("true words", async () => {
    const file = makeFile("Changed.mp4", 21 * MIB);
    await pick(file);
    await sleep(1200);
    fs.writeFileSync(file, crypto.randomBytes(21 * MIB)); // the device can't read what was picked any more
    await click("#chat-send");
    const unreadable = await untilRow((row) => row.foot.startsWith("Not sent"), "the refusal");
    await drop("Changed.mp4");
    let times = 0;
    const stop = await intercept("*/file", () => (times++ < 2 ? { responseCode: 429, responseHeaders: [{ name: "Content-Type", value: "application/json" }], body: Buffer.from('{"error":"rate"}').toString("base64") } : undefined));
    await pick(makeFile("Rate.mp4", 21 * MIB));
    await click("#chat-send");
    const rate = await untilRow((row) => /^(too many|Not sent)/.test(row.foot), "the word on the rate", 150000); // the whole file goes up first
    const { isIntact } = await delivered("Rate.mp4");
    await stop();
    return [unreadable.foot === "Not sent: this device can’t read the file. Choose it again." && rate.foot === "too many messages this minute, trying again" && isIntact, `"${unreadable.foot}"; "${rate.foot}", then it went`];
  });

  await step("two left", async () => {
    await load("1");
    network.rate = 3 * MIB;
    await type("older words");
    const file = makeFile("Left A.mp4", 24 * MIB);
    await pick(file, makeFile("Left B.mp4", 24 * MIB));
    await click("#chat-send");
    await until(async () => (await bigRows()).filter((row) => percent(row) >= 3).length === 2, "both to go");
    await load("1");
    await until(async () => (await bigRows()).length === 2, "both rows");
    const notice = await text("toast");
    await drop("Left B.mp4");
    network.rate = 0;
    await type("newer words");
    await pick(file);
    await click("#chat-send");
    const { act } = await delivered("Left A.mp4"), box = await text("chat-text");
    await evaluate(`document.getElementById("chat-text").value = "", true`);
    return [notice.includes("Left A.mp4") && notice.includes("Left B.mp4") && act.text === "newer words" && box === "older words", `"${notice}"; the first again with "${act.text}" puts "${box}" back in the box`];
  });

  await step("reply mark", async () => { // goes with the words it was made for, never with newer ones
    await load("1");
    await type("A line to answer.");
    await click("#chat-send");
    const line = await until(async () => (await log()).find((entry) => entry.text === "A line to answer."), "the line");
    const refs = [];
    for (const [name, words] of [["Marked.mp4", ""], ["Marked 2.mp4", "newer words"]]) {
      await load("1");
      await swipe("A line to answer.");
      const file = makeFile(name, 24 * MIB);
      network.rate = 3 * MIB;
      await type("marked words");
      await pick(file);
      await click("#chat-send");
      await untilRow((row) => percent(row) >= 8, "some to go");
      await load("1");
      await untilRow((row) => row.foot.startsWith("Not finished"), "the row of what was cut off");
      network.rate = 0;
      if (words) await type(words);
      await pick(file);
      await click("#chat-send");
      const { act } = await delivered(name);
      refs.push([act.text, act.ref ?? 0]);
      await evaluate(`document.getElementById("chat-text").value = "", true`);
    }
    return [JSON.stringify(refs) === JSON.stringify([["marked words", line.id], ["newer words", 0]]), `picked again after a reload -> ${JSON.stringify(refs)}, the line is msg ${line.id}`];
  });

  await step("× registering", async () => { // C3 has heard of it, but its answer comes late
    await load("1");
    const before = stored().length;
    let late = "", asked = 0;
    await send("Fetch.enable", { patterns: [{ urlPattern: "*/files", requestStage: "Response" }] });
    const stop = browser.onEvent(({ method, params, sessionId }) => {
      if (method !== "Fetch.requestPaused" || sessionId !== session) return;
      if (asked++ === 0) late = params.requestId; else send("Fetch.continueRequest", { requestId: params.requestId }).catch(() => {});
    });
    const file = makeFile("Late.mp4", 21 * MIB);
    await pick(file);
    await click("#chat-send");
    await until(async () => late, "C3 to hear of it");
    await drop("Late.mp4");
    await pick(file);
    await click("#chat-send");
    const waiting = await untilRow((row) => row.name.includes("Late.mp4"), "the row of the second pick");
    await sleep(1000);
    const askedMeanwhile = asked;
    await send("Fetch.continueRequest", { requestId: late });
    const { isIntact } = await delivered("Late.mp4");
    stop();
    await send("Fetch.disable");
    await until(async () => stored().length === before, "C3 to hold nothing of it");
    return [askedMeanwhile === 1 && waiting.foot === "getting ready" && isIntact && (await fileActs("Late.mp4")).length === 1 && await notes() === 0, `× before C3 answered, picked again: "${waiting.foot}", then once and intact ${isIntact}`];
  });

  await step("plain HTTP", async () => { // neither locks nor hashes
    const { identifier } = await send("Page.addScriptToEvaluateOnNewDocument", { source: `Object.defineProperty(Navigator.prototype, "locks", { get() {} }); Object.defineProperty(Crypto.prototype, "subtle", { get() {} });` });
    await load("1");
    network.rate = 4 * MIB;
    const before = stored().length;
    const file = makeFile("Plain.mp4", 24 * MIB);
    await pick(file);
    await click("#chat-send");
    await untilRow((row) => percent(row) >= 15, "some to go");
    await load("1");
    const left = await untilRow((row) => row.foot.startsWith("Not finished"), "the row of what was cut off");
    await pick(file);
    await click("#chat-send");
    await until(async () => (await bigRows()).some((row) => percent(row) > 0), "it to start over");
    await until(async () => stored().length === before + 1, "C3 to drop the old half");
    network.rate = 0;
    const { isIntact } = await delivered("Plain.mp4");
    await until(async () => stored().length === before, "C3 to hold nothing of it");
    await send("Page.removeScriptToEvaluateOnNewDocument", { identifier });
    return [left.foot === "Not finished. Choose the same file again to send it." && isIntact, `"${left.foot}"; it starts over, and C3 drops the old half; intact ${isIntact}`];
  });

  await step("C3's word", async () => {
    await load("1");
    const [{ id }] = await fileActs("Rate.mp4"), notice = "🗑 1 file never opened by a session";
    const isShown = () => evaluate(`[...document.querySelectorAll("#chat-lines .msg")].some((row) => row.checkVisibility() && row.textContent.includes(${JSON.stringify(notice)}))`);
    fs.appendFileSync(control, `answer plan ${id} ${notice}\n`);
    await until(isShown, "the notice in the file's thread");
    fs.appendFileSync(control, "flood plan\n");
    await until(async () => !(await log()).some((entry) => entry.id === id), "the file's line to leave the log", 40000);
    fs.appendFileSync(control, `answer plan ${id} ${notice}\n`);
    await until(async () => (await log()).some((entry) => entry.text === notice && entry.part === "general"), "the notice after its line left");
    await click("#chat-close");
    await click("#status");
    await click("#talk");
    await until(isShown, "the notice in the general chat");
    return [true, "the notice of an unopened file shows in the file's thread, and in the general chat once the file's line left the log"];
  });

  await step("part gone", async () => {
    await load("2");
    network.rate = 2 * MIB;
    await pick(makeFile("On part 2.mp4", 24 * MIB));
    await click("#chat-send");
    await untilRow((row) => percent(row) >= 10, "some of it to go");
    const trimmed = path.join(work, "trimmed.html");
    fs.writeFileSync(trimmed, `<!doctype html><html><body><section data-c3-part="1"><h1>First</h1><p>Only part 1 remains.</p></section><script>c3.threads();</script></body></html>`);
    fs.appendFileSync(control, `page plan ${trimmed}\n`);
    await until(() => inFrame(`!document.querySelector('[data-c3-part="2"]')`), "part 2 to leave the page");
    await load("1");
    await sleep(1000);
    const onOne = (await bigRows()).filter((each) => each.name.includes("On part 2.mp4")).length;
    await click("#chat-close");
    await click("#status");
    await click("#talk");
    const row = await untilRow((each) => each.name.includes("On part 2.mp4"), "its row on the general chat");
    return [onOne === 0 && row.foot.startsWith("Not finished"), `part 2 left the page -> on part 1 ${onOne} rows, in the general chat "${row.foot}"`];
  });

  await step("part goes", async () => {
    await load("1");
    network.rate = 2 * MIB;
    await pick(makeFile("As part 1 goes.mp4", 24 * MIB));
    await click("#chat-send");
    await untilRow((row) => percent(row) >= 10, "some of it to go");
    const bare = path.join(work, "bare.html");
    fs.writeFileSync(bare, `<!doctype html><html><body><h1 data-c3-part="9">Another</h1><script>c3.threads();</script></body></html>`);
    fs.appendFileSync(control, `page plan ${bare}\n`);
    await until(() => inFrame(`!document.querySelector('[data-c3-part="1"]')`), "part 1 to leave the page");
    network.rate = 0;
    const { act } = await delivered("As part 1 goes.mp4");
    return [act.part === "general", `part 1 left the page while its file went up -> the file is on "${act.part}", where its row was`];
  });

  await step("closed", async () => {
    await openChat("9");
    network.rate = 2 * MIB;
    await type("for a board that closes");
    const before = stored().length;
    await pick(makeFile("Closing.mp4", 24 * MIB));
    await click("#chat-send");
    await untilRow((row) => percent(row) >= 10, "some of it to go");
    await evaluate(`fetch(location.pathname + "/close", { method: "POST" }).then((r) => r.status)`);
    const row = await untilRow((each) => each.foot.startsWith("Not sent"), "the refusal", 30000);
    await drop("Closing.mp4");
    await until(async () => stored().length === before, "C3 to drop it");
    return [row.foot === "Not sent: the board is read-only." && await text("chat-text") === "for a board that closes", `"${row.foot}"; × put "${await text("chat-text")}" back, nothing left at C3`];
  });
  report(errors.length === 0, "errors", `${errors.length} errors${errors.length ? `: ${errors.join(" | ")}` : ""}`);
} catch (error) {
  report(false, "run", error.stack);
} finally {
  await browser.close();
  proxy.close();
  fs.rmSync(info, { force: true });
  harness.kill();
  await sleep(500);
  fs.rmSync(work, { recursive: true, force: true });
}
console.log(`${results.filter(Boolean).length}/${results.length} passed`);
process.exit(results.every(Boolean) ? 0 : 1);
