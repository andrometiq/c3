#!/usr/bin/env node
// Big files on a board, browser check: the REAL Go board and upload routes (TestBoardBrowserHarness, whose fake agent
// answers every line and fetches an uploaded file as a session would), C3's real shell and SDK, and headless Chromium.
// A file over 20 MB goes up in pieces in a row of its own while other words and files go past it, and becomes one file
// act; it survives a lost network and a reload; × takes it back.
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
const network = { rate: 0, isDown: false, port: 0, links: new Set() };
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
const harness = spawn("go", ["test", "./internal/channel/web/", "-run", "^TestBoardBrowserHarness$", "-count=1"], {
  cwd: checkout, stdio: "ignore", env: { ...process.env, TMPDIR: work, C3_BOARD_HARNESS: info, C3_BOARD_HARNESS_SECONDS: "300", C3_BOARD_HARNESS_INBOUNDS: inboundsPath, C3_BOARD_HARNESS_ORIGIN: origin },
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
  async function until(check, what, ms = 15000) {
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
  }, `${name} to reach the session`, 40000);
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
  const notes = () => evaluate(`Object.keys(localStorage).filter((key) => key.startsWith("c3-upload:")).length`);
  async function step(name, run) {
    try { const [isPass, detail] = await run(); report(isPass, name, detail); } catch (error) { report(false, name, error.message); }
    Object.assign(network, { rate: 0, isDown: false });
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

  await step("stop", async () => {
    network.rate = 2 * MIB;
    await type("on second thought");
    await pick(makeFile("Stopped.mp4", 24 * MIB));
    await click("#chat-send");
    await untilRow((row) => percent(row) >= 8, "some of it to go");
    await click("#chat-lines .msg.big .drop");
    await until(async () => (await bigRows()).length === 0, "the row to go");
    const box = await text("chat-text");
    await evaluate(`document.getElementById("chat-text").value = "", true`);
    network.rate = 0;
    await sleep(1500);
    const kept = fs.readdirSync(work, { recursive: true }).filter((name) => /uploads\/files\/up-/.test(name));
    return [box === "on second thought" && (await fileActs("Stopped.mp4")).length === 0 && await notes() === 0 && kept.length === 0, `× put "${box}" back; no act, no note, ${kept.length} files left at C3`];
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
    const files = () => fs.readdirSync(work, { recursive: true }).filter((name) => /uploads\/files\/up-/.test(name)).length;
    await load("1");
    await untilRow((row) => row.foot.startsWith("Not finished"), "the row of what was cut off");
    const { targetId } = await browser.send("Target.createTarget", { url: "about:blank" }); // the page that has it is alive: another tab says nothing of it
    const { sessionId: other } = await browser.send("Target.attachToTarget", { targetId, flatten: true });
    await browser.send("Network.setCookie", { ...cookies[0], url: origin }, other);
    await browser.send("Page.navigate", { url: board }, other);
    await sleep(4000);
    const elsewhere = await evaluate(`document.getElementById("toast").textContent`, other);
    await browser.send("Target.closeTarget", { targetId });
    const before = files();
    await click("#chat-lines .msg.big .drop");
    await until(async () => (await bigRows()).length === 0 && files() === before - 1, "C3 to drop it");
    await load("1");
    await sleep(1000);
    return [elsewhere === "" && await notes() === 0 && (await bigRows()).length === 0, `another tab said "${elsewhere}"; × took the row, the note and C3's ${before - files()} file; nothing after another reload`];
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
