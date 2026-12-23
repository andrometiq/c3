#!/usr/bin/env node
// Upload page browser check, alone and in the web chat's 📎: the REAL Go routes (TestUploadBrowserHarness) and pages, headless Chromium, and
// between them a proxy that cuts, silences and slows connections the way a phone's network does. Nobody in the loop.
// Usage: check-upload.mjs <c3 checkout> [--shots <dir>]. Prints PASS/FAIL per check; exit 1 on any FAIL.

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
const work = fs.mkdtempSync(path.join(os.tmpdir(), "c3-upload-check-"));
const results = [];
const report = (isPass, name, detail) => { results.push(isPass); console.log(`${isPass ? "PASS" : "FAIL"}  ${name.padEnd(9)} ${detail}`); };

// The network: bytes from the browser pass at `rate` a second (0: at once), are swallowed on every connection open when
// `silence` is called, and are cut off by `cut`. `isDown` refuses new connections. `isDoneLost` swallows every /done.
const network = { rate: 0, isDown: false, isDoneLost: false, links: new Set(), port: 0 };
network.cut = () => { for (const link of [...network.links]) { link.browser.resetAndDestroy(); link.c3.destroy(); } };
network.silence = () => { for (const link of network.links) link.isSilent = true; };
const proxy = net.createServer((browser) => {
  if (network.isDown) return browser.resetAndDestroy();
  const c3 = net.connect(network.port, "127.0.0.1");
  const link = { browser, c3, isSilent: false };
  network.links.add(link);
  browser.on("data", async (chunk) => {
    if (network.isDoneLost && chunk.includes("/done HTTP/")) link.isSilent = true;
    if (link.isSilent) return;
    if (network.rate) { browser.pause(); await sleep(1000 * chunk.length / network.rate); browser.resume(); }
    if (!link.isSilent) c3.write(chunk);
  });
  c3.on("data", (chunk) => { if (!link.isSilent) browser.write(chunk); });
  const end = () => { network.links.delete(link); browser.destroy(); c3.destroy(); };
  for (const socket of [browser, c3]) { socket.on("error", end); socket.on("close", end); }
});
await new Promise((resolve) => proxy.listen(0, "127.0.0.1", resolve));
const origin = `http://127.0.0.1:${proxy.address().port}`;

const info = path.join(work, "harness.json");
const harness = spawn("go", ["test", "./internal/channel/web/", "-run", "^TestUploadBrowserHarness$", "-count=1", "-timeout=20m"], {
  cwd: checkout, stdio: "ignore",
  env: { ...process.env, GOFLAGS: "-buildvcs=false", C3_UPLOAD_HARNESS: info, C3_UPLOAD_HARNESS_ORIGIN: origin, C3_UPLOAD_HARNESS_SECONDS: "800" },
});
for (let waited = 0; !fs.existsSync(info); waited += 200) {
  if (waited > 180000) throw new Error("the harness did not start");
  await sleep(200);
}
const harnessInfo = JSON.parse(fs.readFileSync(info, "utf8"));
network.port = harnessInfo.port;
// Every selection the session was given: {files: [{name, size, sha256, entries}], received, missing}.
const deliveries = () => (fs.existsSync(harnessInfo.deliveries) ? fs.readFileSync(harnessInfo.deliveries, "utf8").split("\n").filter(Boolean).map((line) => JSON.parse(line)) : []);

const sent = {}; // path -> SHA-256
function makeFile(name, bytes) {
  const file = path.join(work, name);
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const content = crypto.randomBytes(bytes);
  fs.writeFileSync(file, content);
  sent[name] = crypto.createHash("sha256").update(content).digest("hex");
  return file;
}

const browser = Browser.launch({ width: 390, height: 844 });
const errors = [];
try {
  browser.onEvent(({ method, params }) => {
    if (method === "Runtime.exceptionThrown") errors.push(params.exceptionDetails.exception?.description ?? params.exceptionDetails.text);
  });
  const page = await browser.newPage();
  const send = (method, params = {}) => browser.send(method, params, page);
  for (const domain of ["Page", "Runtime", "DOM"]) await send(`${domain}.enable`);
  // A reload with an upload under way asks first; the owner says yes, or no while `isStaying`.
  let isStaying = false;
  let asked = 0;
  browser.onEvent(({ method, sessionId }) => { if (method === "Page.javascriptDialogOpening" && sessionId === page) { asked++; send("Page.handleJavaScriptDialog", { accept: !isStaying }).catch(() => {}); } });
  await send("Emulation.setDeviceMetricsOverride", { width: 390, height: 844, deviceScaleFactor: 2, mobile: true });
  async function evaluateOn(sessionId, expression) {
    const result = await browser.send("Runtime.evaluate", { expression, awaitPromise: true, returnByValue: true }, sessionId);
    if (result.exceptionDetails) throw new Error(`threw: ${result.exceptionDetails.exception?.description ?? result.exceptionDetails.text}`);
    return result.result.value;
  }
  const evaluate = (expression) => evaluateOn(page, expression);
  const view = () => evaluate(`({ headline: document.getElementById("headline").textContent, speed: document.getElementById("speed").textContent,
    left: document.getElementById("left").textContent, detail: document.getElementById("detail").textContent,
    note: document.getElementById("unfinished").hidden ? "" : document.getElementById("unfinished").textContent, signIn: !document.getElementById("sign-in").hidden,
    rows: [...document.querySelectorAll("#files li")].map((row) => ({ name: row.querySelector(".name").textContent, state: row.dataset.state, text: row.querySelector(".state").textContent })) })`);
  async function until(check, what, ms = 45000) {
    for (const end = Date.now() + ms; Date.now() < end; await sleep(50)) { const found = await check(); if (found) return found; }
    throw new Error(`timed out waiting for ${what}; page ${JSON.stringify(await view().catch(() => null))}`);
  }
  const untilView = (check, what, ms) => until(async () => { const now = await view(); return check(now) && now; }, what, ms);
  const isAllReceived = (now) => now.headline === "Received. You can close this page." && now.rows.every((row) => ["received", "failed"].includes(row.state));
  async function shot(name) {
    if (!shots) return;
    fs.mkdirSync(shots, { recursive: true });
    for (const scheme of ["light", "dark"]) {
      await send("Emulation.setEmulatedMedia", { features: [{ name: "prefers-color-scheme", value: scheme }] });
      await sleep(80);
      fs.writeFileSync(path.join(shots, `upload-${name}-${scheme}.png`), Buffer.from((await send("Page.captureScreenshot", { format: "png" })).data, "base64"));
    }
  }
  async function pick(input, paths) {
    const { root } = await send("DOM.getDocument");
    const { nodeId } = await send("DOM.querySelector", { nodeId: root.nodeId, selector: input });
    await send("DOM.setFileInputFiles", { nodeId, files: paths });
  }
  async function open() {
    await send("Page.navigate", { url: origin + harnessInfo.link });
    await until(() => evaluate(`document.readyState === "complete" && Boolean(document.getElementById("pick"))`).catch(() => false), "the page");
  }
  const delivered = (count) => until(async () => deliveries().length >= count && deliveries()[count - 1], `delivery ${count}`);
  const isIntact = (delivery) => delivery.files.every((file) => file.entries ? file.entries.every((entry) => entry.sha256 === sent[entry.name]) : file.sha256 === sent[file.name]);
  const percent = (now) => Number(/(\d+)%/.exec(now.rows[0]?.text)?.[1] ?? 0);

  // Signed out, the page goes to sign-in, which remembers where to return to.
  await open().catch(() => {});
  await until(() => evaluate(`location.pathname === "/login"`), "the sign-in page");
  const remembered = await evaluate(`localStorage.getItem("c3-login-next")`);
  await send("Page.navigate", { url: `${origin}/auth#${harnessInfo.token}` });
  await until(() => evaluate(`Boolean(document.getElementById("continue"))`), "the Continue button");
  await evaluate(`document.getElementById("continue").click(), true`);
  await until(() => evaluate(`Boolean(document.getElementById("choose-files"))`).catch(() => false), "the return to the upload page");
  report(remembered === harnessInfo.link && await evaluate("location.pathname") === harnessInfo.link, "sign-in", `returned to the link after signing in`);
  await sleep(200);
  await shot("empty");

  // One recording over Telegram's limit. The connection is cut in the middle of a piece.
  network.rate = 8 * MIB;
  await pick("#files-input", [makeFile("Meeting recording.m4a", 24 * MIB)]);
  const sending = await untilView((now) => percent(now) >= 25 && /MB\/s/.test(now.speed) && now.left, "speed and time left");
  await shot("sending");
  network.isDown = true;
  network.cut();
  const lost = await untilView((now) => now.headline === "Connection lost, trying again", "the lost connection to show");
  await shot("lost");
  await sleep(1500);
  network.isDown = false;
  const cutAt = Date.now();
  await untilView((now) => now.rows[0].state === "sending" && percent(now) >= percent(lost), "sending again");
  const recovered = Date.now() - cutAt;
  network.rate = 0;
  await untilView(isAllReceived, "the recording received");
  await shot("received");
  let delivery = await delivered(1);
  report(isIntact(delivery) && delivery.files[0].size === 24 * MIB && recovered < 8000, "cut",
    `at ${percent(sending)}% "${sending.speed}", "${sending.left}"; then "${lost.headline}"; sending again ${recovered} ms after the network was back; 24 MiB intact`);

  // The network changes: the open connections go silent without closing, and only new ones work.
  network.rate = 8 * MIB;
  await pick("#files-input", [makeFile("Silent.mov", 20 * MIB)]);
  const newest = (now) => now.rows[0];
  await untilView((now) => /[2-9]\d%/.test(newest(now).text), "the second file under way");
  network.silence();
  await sleep(300);
  const changedAt = Date.now();
  await evaluate(`window.dispatchEvent(new Event("online")), true`);
  network.rate = 0;
  await untilView(isAllReceived, "the file over the new connection");
  const moved = Date.now() - changedAt;
  delivery = await delivered(2);
  report(isIntact(delivery) && moved < 15000, "silent", `the old connections silent, all over a new one ${moved} ms later (C3 itself would wait 30 s for the old one); intact`);

  // The same with no event from the browser: the page notices by itself.
  network.rate = 8 * MIB;
  await pick("#files-input", [makeFile("Unnoticed.mov", 20 * MIB)]);
  await untilView((now) => /[2-9]\d%/.test(newest(now).text), "the third file under way");
  network.silence();
  const silentAt = Date.now();
  await untilView((now) => newest(now).state === "lost", "the page to notice");
  const noticed = Date.now() - silentAt;
  network.rate = 0;
  await untilView(isAllReceived, "the file after the silence");
  delivery = await delivered(3);
  report(isIntact(delivery) && noticed < 25000, "stall", `noticed after ${noticed} ms without any event; intact`);

  // A reload in the middle, two of three files received: the page asks for the third, goes on from where it was, and the
  // session gets all three together.
  network.rate = 8 * MIB;
  const reloadFile = makeFile("Reloaded.bin", 24 * MIB);
  await pick("#files-input", [reloadFile, makeFile("First.jpg", 1000), makeFile("Second.jpg", 2000)]);
  await untilView((now) => /[4-9]\d%/.test(newest(now).text) && now.rows.slice(1).every((row) => row.state === "received"), "two files received and one under way");
  await send("Page.reload");
  await until(() => evaluate(`document.readyState === "complete" && !document.querySelector("#files li")`).catch(() => false), "the reloaded page");
  const after = await untilView((now) => now.note, "the note after the reload");
  await shot("reloaded");
  network.rate = 1 * MIB;
  await pick("#files-input", [reloadFile]);
  const resumed = await untilView((now) => now.rows[0]?.state === "sending", "sending after the reload");
  network.rate = 0;
  await untilView(isAllReceived, "the reloaded file");
  delivery = await delivered(4);
  report(percent(resumed) >= 25 && isIntact(delivery) && delivery.files.length === 3 && delivery.missing === 0 && after.note.startsWith("Not finished yet: Reloaded.bin."), "reload", `"${after.note}" went on at ${percent(resumed)}%; ${delivery.files.length} files in one delivery, intact`);

  // Several files at once, one of them empty, one removed on the way.
  network.rate = 3 * MIB;
  await pick("#files-input", [makeFile("IMG_2041.jpg", 3 * MIB), makeFile("A long name that a phone screen has no room for, really.pdf", 2 * MIB), makeFile("empty.txt", 0), makeFile("Unwanted.zip", 6 * MIB)]);
  await untilView((now) => now.rows.length === 5 && now.rows.slice(0, 2).every((row) => row.state === "sending"), "several files");
  await shot("several");
  await evaluate(`[...document.querySelectorAll("#files li")].find((row) => row.textContent.includes("Unwanted.zip")).querySelector(".remove").click(), true`);
  network.rate = 0;
  await untilView(isAllReceived, "several files received");
  delivery = await delivered(5);
  report(delivery.files.length === 3 && delivery.missing === 0 && isIntact(delivery), "several", `${delivery.files.map((file) => file.name).join(", ")} in one delivery; the removed one not in it`);

  // A folder keeps its paths, in one zip.
  for (let i = 1; i <= 30; i++) makeFile(`Site photos/day ${1 + i % 2}/IMG_${i}.jpg`, 40000 + i);
  await pick("#folder-input", [path.join(work, "Site photos")]);
  await untilView((now) => now.rows.length === 34 && isAllReceived(now), "the folder received");
  await shot("folder");
  delivery = await delivered(6);
  report(delivery.files.length === 1 && delivery.files[0].name === "Site photos.zip" && delivery.files[0].entries.length === 30 && isIntact(delivery), "folder", `30 files as ${delivery.files[0].name}, paths kept, intact`);

  // Files and a folder dropped on the page (a computer).
  makeFile("Dropped/inner/note.txt", 100);
  makeFile("Loose.txt", 200);
  const at = { x: 190, y: 300, data: { items: [], files: [path.join(work, "Dropped"), path.join(work, "Loose.txt")], dragOperationsMask: 1 } };
  for (const type of ["dragEnter", "dragOver", "drop"]) await send("Input.dispatchDragEvent", { type, ...at });
  delivery = await delivered(7);
  report(delivery.files[0].entries?.map((entry) => entry.name).sort().join() === "Dropped/inner/note.txt,Loose.txt" && isIntact(delivery), "drop", `${delivery.files[0].name}: ${delivery.files[0].entries?.map((entry) => entry.name).join(", ")}`);

  // A small body limit on a proxy: the pieces get smaller until they pass.
  fs.writeFileSync(harnessInfo.control, "limit\n");
  await until(async () => !fs.existsSync(harnessInfo.control), "the limit");
  await pick("#files-input", [makeFile("Behind a proxy.bin", 5 * MIB)]);
  delivery = await delivered(8);
  report(isIntact(delivery), "proxy", "5 MiB through a proxy that takes 1 MB at a time");
  await untilView(isAllReceived, "the page to finish");

  // Signed out on the way: the page says so and carries on after the sign-in.
  network.rate = 6 * MIB;
  await pick("#files-input", [makeFile("Signed out.bin", 12 * MIB)]);
  await untilView((now) => /[2-9]\d%/.test(newest(now).text), "the last file under way");
  const { cookies } = await send("Network.getCookies", { urls: [origin] });
  await send("Network.clearBrowserCookies");
  const out = await untilView((now) => now.signIn, "the signed-out note");
  await shot("signed-out");
  await send("Network.setCookie", { ...cookies[0], url: origin });
  await evaluate(`document.dispatchEvent(new Event("visibilitychange")), true`);
  network.rate = 0;
  const back = await untilView(isAllReceived, "the upload after signing in");
  delivery = await delivered(9);
  report(isIntact(delivery) && out.headline === "Sign in to carry on" && !back.signIn, "signed out", `"${out.headline}", then all received; intact`);

  // The same file picked again while it is being sent, and the browser reporting only a new estimate of the speed.
  network.rate = 4 * MIB;
  const twice = makeFile("Picked twice.bin", 12 * MIB);
  await pick("#files-input", [twice]);
  await untilView((now) => /[1-9]\d%/.test(newest(now).text), "the file under way");
  await pick("#files-input", [twice]);
  const again = await untilView((now) => now.note, "the note on the second pick");
  const isCalm = await evaluate(`(async () => {
    for (let i = 0; i < 10; i++) {
      navigator.connection.dispatchEvent(new Event("change"));
      await new Promise((resolve) => setTimeout(resolve, 50));
      if (document.getElementById("headline").textContent.startsWith("Connection lost")) return false;
    }
    return true; })()`);
  network.rate = 0;
  await untilView(isAllReceived, "the file picked twice");
  delivery = await delivered(10);
  report(isIntact(delivery) && delivery.files.length === 1 && again.rows.filter((row) => row.name === "Picked twice.bin").length === 1 && isCalm, "twice", `"${again.note}"; one row, one delivery, ${isCalm ? "no" : "a FALSE"} lost connection on a new speed estimate`);

  // Two picks under way at a reload, each with one file received: both unfinished files picked again bring everything.
  const reload = async () => {
    await send("Page.reload");
    await until(() => evaluate(`document.readyState === "complete" && !document.querySelector("#files li")`).catch(() => false), "the reloaded page");
  };
  network.rate = 4 * MIB;
  const unfinished = [makeFile("Big one.bin", 12 * MIB), makeFile("Big two.bin", 12 * MIB)];
  await pick("#files-input", [makeFile("Small one.jpg", 1000), unfinished[0]]);
  await untilView((now) => newest(now).name === "Small one.jpg", "the first pick");
  await pick("#files-input", [makeFile("Small two.jpg", 2000), unfinished[1]]);
  await untilView((now) => newest(now).name === "Small two.jpg" && now.rows.slice(0, 4).every((row) => row.state === (row.name.startsWith("Small") ? "received" : "sending")), "both picks under way");
  await reload();
  network.rate = 0;
  await pick("#files-input", unfinished);
  await delivered(12);
  const both = deliveries().slice(10);
  report(both.every(isIntact) && both.flatMap((each) => each.files.map((file) => file.name)).sort().join() === "Big one.bin,Big two.bin,Small one.jpg,Small two.jpg",
    "two picks", `after a reload: ${both.map((each) => each.files.map((file) => file.name).join(" + ")).join(", then ")}; intact`);
  await untilView(isAllReceived, "the page to finish");

  // Everything received, and only the page's last word lost with the reload.
  network.isDoneLost = true;
  await pick("#files-input", [makeFile("Last word.jpg", 3000)]);
  await untilView((now) => now.headline === "Finishing", "the last word on its way");
  await sleep(500);
  const early = deliveries().length;
  network.isDoneLost = false;
  await reload();
  delivery = await delivered(13);
  report(early === 12 && isIntact(delivery) && delivery.files[0].name === "Last word.jpg", "last word", "said again after a reload, with nothing picked; intact");

  // Too big for the harness's 30 MB limit, and an expired link: plain words.
  await pick("#files-input", [makeFile("Too big.bin", 31 * MIB)]);
  const refused = await untilView((now) => newest(now).state === "failed", "the refusal");
  await shot("refused");
  const wide = await evaluate("document.documentElement.scrollWidth");
  await send("Page.navigate", { url: `${origin}/upload/${"0".repeat(32)}` });
  await until(() => evaluate(`document.getElementById("expired")?.checkVisibility() && !document.getElementById("pick").checkVisibility()`), "the expired note");
  await shot("expired");
  report(/over the limit of 31(\.\d)? MB/.test(newest(refused).text) && wide <= 390, "refused", `"${newest(refused).text}"; an unknown link says it has expired; no sideways scrolling`);

  // The web chat's 📎: the same page in a sheet, by real taps. Closed, it goes on sending through a cut, and 📎 shows how far.
  const chat = `document.getElementById("upload-frame").contentDocument`;
  const attach = () => evaluate(`document.getElementById("attach").textContent`);
  const tap = async (selector, isInSheet) => {
    const { x, y } = await evaluate(`(() => { const page = ${isInSheet ? chat : "document"}; const box = page.querySelector(${JSON.stringify(selector)}).getBoundingClientRect();
      const frame = ${isInSheet} ? document.getElementById("upload-frame").getBoundingClientRect() : { x: 0, y: 0 };
      return { x: frame.x + box.x + box.width / 2, y: frame.y + box.y + box.height / 2 }; })()`);
    for (const type of ["mousePressed", "mouseReleased"]) await send("Input.dispatchMouseEvent", { type, x, y, button: "left", clickCount: 1 });
  };
  const mine = () => evaluate(`[...document.querySelectorAll(".message")].map((row) => [row.classList.contains("mine"), row.querySelector(".body").textContent])`);
  await send("Page.navigate", { url: `${origin}/` });
  await until(() => evaluate(`document.readyState === "complete" && Boolean(document.getElementById("drive-chat"))`).catch(() => false), "the web chat");
  await evaluate(`document.getElementById("drive-chat").click(), true`);
  await until(() => evaluate(`document.getElementById("view-chat").classList.contains("history-ready")`), "the chat's history");
  await sleep(400);
  await evaluate(`document.getElementById("text").value = "Words in the box", true`);
  await shot("chat");
  // Signed out, the sheet says so instead of staying empty, and works on the next tap once signed in.
  const signIn = (await send("Network.getCookies", { urls: [origin] })).cookies[0];
  await send("Network.clearBrowserCookies");
  await tap("#attach");
  await until(() => evaluate(`document.getElementById("upload-status").textContent.startsWith("You are signed out")`), "the signed-out line");
  await shot("sheet-signed-out");
  await send("Network.setCookie", { ...signIn, url: origin });
  await tap("#upload-close");
  await send("Page.setInterceptFileChooserDialog", { enabled: true });
  let chooser = null;
  browser.onEvent(({ method, params, sessionId }) => { if (method === "Page.fileChooserOpened" && sessionId === page) chooser = params; });
  await tap("#attach");
  await until(() => evaluate(`!document.getElementById("upload-frame").hidden`), "the upload page in the sheet");
  await sleep(200);
  await shot("sheet-empty");
  const isSheetFull = await evaluate(`(() => { const box = document.getElementById("upload-frame").getBoundingClientRect(); return box.height > 400 && Math.abs(innerHeight - box.bottom) < 2; })()`);
  await tap("#choose-files", true);
  await until(() => chooser, "the file picker");
  network.rate = 6 * MIB;
  await send("DOM.setFileInputFiles", { backendNodeId: chooser.backendNodeId, files: [makeFile("From the chat.m4a", 24 * MIB)] });
  await until(async () => /^[1-9]\d%$/.test(await attach()), "the percentage on 📎");
  await shot("sheet-sending");
  await tap("#upload-close");
  await until(() => evaluate(`!document.getElementById("upload-sheet").open`), "the closed sheet");
  const closedAt = await attach();
  await shot("chat-sending");
  network.isDown = true;
  network.cut();
  await until(() => evaluate(`document.getElementById("attach").dataset.tone === "warn"`), "📎 to show the lost connection");
  await shot("chat-lost");
  network.isDown = false;
  await evaluate(`document.getElementById("send").click(), true`);
  isStaying = true;
  asked = 0;
  send("Page.reload").catch(() => {}); // refused, so it may not answer
  await until(() => asked, "the question before leaving");
  isStaying = false;
  await until(async () => parseInt(await attach(), 10) > parseInt(closedAt, 10) + 10, "📎 to go on after the cut");
  await tap("#attach");
  const reopened = await evaluate(`${chat}.querySelector("#files .state").textContent`);
  network.rate = 0;
  delivery = await delivered(14);
  await until(async () => await attach() === "📎", "📎 at rest");
  await until(async () => (await mine()).some(([, text]) => text.startsWith("📎")), "the files in the chat");
  await sleep(500);
  await shot("sheet-received");
  await tap("#upload-close");
  await sleep(200);
  await shot("chat-received");
  const rows = (await mine()).filter(([, text]) => /📎|Words/.test(text));
  const chatWidth = await evaluate("document.documentElement.scrollWidth");
  report(isIntact(delivery) && isSheetFull && asked === 1 && chatWidth <= 390 && JSON.stringify(rows) === JSON.stringify([[true, "Words in the box"], [true, "📎 From the chat.m4a"]]), "chat",
    `closed at ${closedAt}, cut, reopened at "${reopened}"; leaving asked ${asked} time; the owner's messages: ${rows.map(([isMine, text]) => `${isMine ? "" : "NOT HIS "}"${text}"`).join(", ")}; intact`);

  // A file refused while the sheet is closed marks 📎 until it was looked at.
  network.isDown = true;
  network.cut();
  await tap("#attach");
  chooser = null;
  await tap("#choose-files", true);
  await until(() => chooser, "the file picker again");
  await send("DOM.setFileInputFiles", { backendNodeId: chooser.backendNodeId, files: [makeFile("Too big for the chat.bin", 31 * MIB)] });
  await until(async () => await attach() === "0%", "the file on its way");
  await tap("#upload-close");
  network.isDown = false;
  await until(async () => await attach() === "⚠️", "📎 to show the refusal");
  await shot("chat-refused");
  await tap("#attach");
  await shot("sheet-refused");
  const inSheet = await evaluate(`${chat}.querySelector("#files .state").textContent`);
  await tap("#upload-close");
  await until(async () => await attach() === "📎", "📎 at rest again");
  report(/over the limit/.test(inSheet), "chat no", `"${inSheet}", ⚠️ on 📎 until it was opened`);

  // The chat again, in tabs of their own: what a reload, a closed tab or a second tab makes of files under way.
  await send("Page.navigate", { url: `${origin}/login` });
  let tabs = [];
  async function chatTab(isPlainHTTP = false) {
    const id = await browser.newPage();
    const tab = { id, asked: 0, send: (method, params = {}) => browser.send(method, params, id), evaluate: (expression) => evaluateOn(id, expression) };
    tabs.push(tab);
    for (const domain of ["Page", "Runtime", "DOM"]) await tab.send(`${domain}.enable`);
    browser.onEvent(({ method, sessionId }) => { if (method === "Page.javascriptDialogOpening" && sessionId === id) { tab.asked++; tab.send("Page.handleJavaScriptDialog", { accept: true }).catch(() => {}); } });
    await tab.send("Emulation.setDeviceMetricsOverride", { width: 390, height: 844, deviceScaleFactor: 2, mobile: true });
    tab.until = (expression, what, ms) => until(() => tab.evaluate(expression).catch(() => false), what, ms);
    const isLoaded = `!window.isBefore && document.readyState === "complete" && !document.getElementById("connection").textContent.startsWith("reconnecting")`;
    tab.reload = async () => { await tab.evaluate("window.isBefore = true"); await tab.send("Page.reload"); await tab.until(isLoaded, "the reloaded chat"); };
    tab.close = async () => { tabs = tabs.filter((each) => each !== tab); await tab.send("Page.close").catch(() => {}); await sleep(500); };
    tab.sheet = async (isOpen) => {
      await tab.evaluate(`document.getElementById("${isOpen ? "attach" : "upload-close"}").click()`);
      if (isOpen) await tab.until(`!document.getElementById("upload-frame").hidden && ${chat}.readyState === "complete"`, "the upload page in the sheet");
    };
    tab.attach = () => tab.evaluate(`document.getElementById("attach").textContent`);
    tab.note = () => tab.evaluate(`${chat}.getElementById("unfinished").hidden ? "" : ${chat}.getElementById("unfinished").textContent`);
    tab.pick = async (...paths) => {
      const { result } = await tab.send("Runtime.evaluate", { expression: `${chat}.getElementById("files-input")` });
      await tab.send("DOM.setFileInputFiles", { objectId: result.objectId, files: paths });
    };
    tab.isPast = (least) => tab.until(`parseInt(document.getElementById("attach").textContent, 10) >= ${least}`, `${least}% on 📎`);
    if (isPlainHTTP) await tab.send("Page.addScriptToEvaluateOnNewDocument", { source: `Object.defineProperty(Navigator.prototype, "locks", { value: undefined }); Object.defineProperty(Crypto.prototype, "subtle", { value: undefined });` });
    await tab.send("Page.navigate", { url: `${origin}/` });
    await tab.until(isLoaded, "the chat");
    return tab;
  }
  const settle = () => sleep(2500); // longer than a page waits for another's lock
  const arrived = (name) => until(() => deliveries().find((each) => each.files.some((file) => file.name === name)), `the delivery of ${name}`);
  const timesArrived = (name) => deliveries().flatMap((each) => each.files).filter((file) => file.name === name).length;
  async function step(name, run) {
    try {
      const [isPass, detail] = await run();
      report(isPass, name, detail);
    } catch (error) { report(false, name, String(error.message)); }
    Object.assign(network, { rate: 0, isDown: false, isDoneLost: false });
    for (const tab of [...tabs]) await tab.close();
    await evaluate(`localStorage.clear()`);
    for (const name of Object.keys(sent)) if (!name.includes("/")) fs.rmSync(path.join(work, name), { force: true }); // they add up, and /tmp is often memory
  }

  await step("chat left", async () => {
    const tab = await chatTab();
    const file = makeFile("Left behind.bin", 12 * MIB);
    await tab.sheet(true);
    network.rate = 4 * MIB;
    await tab.pick(file);
    await tab.sheet(false);
    await tab.isPast(25);
    await tab.reload();
    await tab.until(`document.getElementById("attach").textContent === "⚠️"`, "⚠️ on 📎 with no tap", 8000);
    await tab.sheet(true);
    const note = await tab.note();
    await tab.sheet(false);
    await tab.until(`document.getElementById("attach").textContent === "📎"`, "📎 at rest once it was seen", 3000);
    await tab.pick(file);
    await tab.until(`parseInt(document.getElementById("attach").textContent, 10) > 0`, "it to go on");
    const wentOnAt = parseInt(await tab.attach(), 10);
    network.rate = 0;
    return [isIntact(await arrived("Left behind.bin")) && note.startsWith("Not finished yet: Left behind.bin.") && wentOnAt >= 20,
      `⚠️ after the reload, "${note}"; went on at ${wentOnAt}%; intact`];
  });

  await step("chat word", async () => {
    const tab = await chatTab();
    await tab.sheet(true);
    network.isDoneLost = true;
    await tab.pick(makeFile("Chat's last word.jpg", 3000));
    await tab.until(`${chat}.getElementById("headline").textContent === "Finishing"`, "the last word on its way");
    await sleep(500);
    const early = timesArrived("Chat's last word.jpg");
    network.isDoneLost = false;
    await tab.reload();
    const isWhole = isIntact(await arrived("Chat's last word.jpg"));
    await settle();
    const mark = await tab.attach();
    return [early === 0 && isWhole && mark === "📎", `said again after a reload with no tap; ${mark}; intact`];
  });

  await step("two tabs", async () => {
    const [one, other] = [await chatTab(), await chatTab()];
    const file = makeFile("Alone.bin", 12 * MIB);
    await one.sheet(true);
    network.rate = 4 * MIB;
    await one.pick(file);
    await one.isPast(25);
    await one.reload();
    network.rate = 0;
    await sleep(1000);
    await other.reload();
    await other.sheet(true);
    await settle();
    const offered = await other.note();
    await other.pick(makeFile("Small.txt", 300));
    await arrived("Small.txt");
    await settle();
    await one.sheet(true);
    const notes = [await one.note()];
    await one.reload();
    await one.sheet(true);
    await settle();
    notes.push(await one.note());
    await one.pick(file);
    const isWhole = isIntact(await arrived("Alone.bin"));
    return [isWhole && offered === "" && notes.every((note) => note.startsWith("Not finished yet: Alone.bin.")),
      `the other tab was offered "${offered}"; after it sent its own file the first still said ${JSON.stringify(notes)}; intact`];
  });

  await step("live tab", async () => {
    const [one, other] = [await chatTab(), await chatTab()];
    const file = makeFile("Both tabs.bin", 16 * MIB);
    await one.sheet(true);
    network.rate = 2 * MIB;
    await one.pick(file);
    await one.isPast(10);
    await other.reload();
    await other.sheet(true);
    await settle();
    const offered = [await other.note(), await other.attach()].join(" ").trim();
    await one.close();
    network.rate = 0;
    const next = await Promise.all([chatTab(), chatTab()]);
    await settle();
    const marks = await Promise.all(next.map((tab) => tab.attach()));
    const heir = next[marks.indexOf("⚠️")];
    if (!heir) return [false, `the other tab was offered "${offered}"; once the first was closed, two new ones showed ${marks.join(" ")}`];
    await heir.pick(file);
    const isWhole = isIntact(await arrived("Both tabs.bin"));
    await sleep(500);
    return [isWhole && offered === "📎" && marks.toSorted().join() === ["⚠️", "📎"].toSorted().join() && timesArrived("Both tabs.bin") === 1,
      `the other tab showed "${offered}"; once the first was closed, two new ones showed ${marks.join(" ")}; delivered once, intact`];
  });

  // A file given up on is named for a day, not for as long as the chat is opened every day.
  await step("chat 24 h", async () => {
    const tab = await chatTab();
    await tab.sheet(true);
    network.rate = 1 * MIB;
    await tab.pick(makeFile("Given up.bin", 12 * MIB));
    await tab.isPast(10);
    await tab.reload();
    const isMarked = () => tab.until(`document.getElementById("attach").textContent === "⚠️"`, "⚠️ on 📎", 8000);
    await isMarked();
    const age = (hours) => tab.evaluate(`(() => { const key = Object.keys(localStorage).find((key) => key.startsWith("c3-upload:")), entry = JSON.parse(localStorage.getItem(key));
      if (${hours}) { entry.at -= ${hours} * 3600e3; localStorage.setItem(key, JSON.stringify(entry)); } return (Date.now() - entry.at) / 3600e3; })()`);
    await age(23);
    await tab.reload();
    await isMarked();
    const kept = await age(0);
    await age(2);
    await tab.reload();
    await settle();
    const mark = await tab.attach();
    return [kept > 22.9 && mark === "📎", `after 23 h and a reload the note is ${kept.toFixed(1)} h old; after 25 h 📎 shows ${mark}`];
  });

  // Plain HTTP: neither locks nor hashes. The tab that was reloaded knows, another doesn't, and the file starts over.
  await step("no locks", async () => {
    const tab = await chatTab(true);
    const file = makeFile("Plain.bin", 12 * MIB);
    await tab.sheet(true);
    network.rate = 1 * MIB;
    await tab.pick(file);
    await tab.isPast(10);
    const other = await chatTab(true);
    await other.sheet(true);
    await settle();
    const offered = await other.note();
    await tab.reload();
    await tab.until(`document.getElementById("attach").textContent === "⚠️"`, "⚠️ on 📎 with no tap", 8000);
    network.rate = 0;
    await tab.pick(file);
    const delivery = await arrived("Plain.bin");
    await settle();
    const left = await tab.evaluate(`Object.keys(sessionStorage).filter((key) => key.startsWith("c3-upload:")).length`);
    return [isIntact(delivery) && offered === "" && left === 0 && delivery.missing === 0, `⚠️ after the reload in the same tab, "${offered}" in another; ${delivery.files.length} file, ${delivery.missing} missing; intact`];
  });

  await step("chat box", async () => {
    const tab = await chatTab();
    await tab.evaluate(`document.getElementById("drive-chat").click()`);
    const sizes = JSON.parse(await tab.evaluate(`JSON.stringify(["text", "attach", "mic", "send"].map((id) => Math.round(document.getElementById(id).getBoundingClientRect().width)))`));
    await tab.evaluate(`document.getElementById("attach").textContent = "100%"`);
    const isCutOff = await tab.evaluate(`document.getElementById("attach").scrollWidth > document.getElementById("attach").clientWidth`);
    return [sizes[0] >= 180 && sizes.slice(1).every((width) => width >= 44) && !isCutOff, `on a 390 px screen the message box is ${sizes[0]} px wide, the buttons ${sizes.slice(1).join(", ")}${isCutOff ? "; 100% DOESN'T FIT" : ""}`];
  });

  await step("chat keys", async () => {
    const tab = await chatTab();
    await tab.send("Page.bringToFront");
    await tab.evaluate(`document.getElementById("drive-chat").click()`);
    await tab.sheet(true);
    await tab.evaluate(`document.getElementById("upload-close").focus()`);
    for (const type of ["keyDown", "keyUp"]) await tab.send("Input.dispatchKeyEvent", { type, key: "ArrowLeft", code: "ArrowLeft", windowsVirtualKeyCode: 37 });
    const isChat = await tab.evaluate(`document.getElementById("view-chat").getAttribute("aria-hidden") === "false"`);
    return [isChat, `the left arrow with the sheet open ${isChat ? "left the chat where it was" : "SWITCHED the view behind it"}`];
  });

  const rowOf = (name, state = "") => `[...${chat}.querySelectorAll('#files li${state && `[data-state="${state}"]`}')].find((row) => row.textContent.includes(${JSON.stringify(name)}))`;
  /** Answers the first of tab's requests to C3's files that isMeant takes by how, a Fetch command and its fields; returns {isMet, stop}. */
  async function refuseOne(tab, isMeant, how, fields) {
    const refusal = { isMet: false, stop: async () => { off(); await tab.send("Fetch.disable"); } };
    const off = browser.onEvent(({ method, params, sessionId }) => {
      if (method !== "Fetch.requestPaused" || sessionId !== tab.id) return;
      const isIt = !refusal.isMet && isMeant(params.request);
      refusal.isMet ||= isIt;
      tab.send(isIt ? how : "Fetch.continueRequest", { requestId: params.requestId, ...(isIt && fields) }).catch(() => {});
    });
    await tab.send("Fetch.enable", { patterns: [{ urlPattern: "*/files/up-*", requestStage: "Request" }] });
    return refusal;
  }

  for (const how of ["at once", "at the second try"]) await step(`× last, ${how}`, async () => {
    const tab = await chatTab();
    const kept = `Kept, ${how}.jpg`, unwanted = `Unwanted, ${how}.bin`;
    await tab.sheet(true);
    network.rate = 3 * MIB;
    await tab.pick(makeFile(kept, 1000), makeFile(unwanted, 12 * MIB));
    await tab.until(`${rowOf(kept, "received")} && ${rowOf(unwanted, "sending")}`, "one received, one under way");
    const loss = how === "at once" ? null : await refuseOne(tab, ({ method }) => method === "DELETE", "Fetch.failRequest", { errorReason: "ConnectionReset" });
    await tab.evaluate(`${rowOf(unwanted)}.querySelector(".remove").click()`);
    const { files, missing } = await arrived(kept);
    await loss?.stop();
    return [files.length === 1 && missing === 0 && (!loss || loss.isMet), `the last one under way taken out, C3 hears of it ${how} -> the session got ${files.map((file) => file.name)}, missing ${missing}`];
  });

  await step("× refused", async () => {
    const tab = await chatTab();
    const file = makeFile("Refused once.bin", 12 * MIB);
    await tab.sheet(true);
    network.rate = 4 * MIB;
    let pieces = 0;
    const refusal = await refuseOne(tab, ({ method }) => method === "PATCH" && ++pieces === 3, "Fetch.fulfillRequest", { responseCode: 507, responseHeaders: [{ name: "Upload-Error", value: "no_space" }] });
    await tab.pick(file);
    await tab.until(rowOf("Refused once.bin", "failed"), "the refusal");
    await refusal.stop();
    network.rate = 2 * MIB;
    await tab.pick(file);
    await tab.until(rowOf("Refused once.bin", "sending"), "the second to go on");
    await tab.evaluate(`${rowOf("Refused once.bin", "failed")}.querySelector(".remove").click()`);
    await sleep(1000);
    network.rate = 0;
    await tab.until(`${rowOf("Refused once.bin", "received")} || ${rowOf("Refused once.bin", "failed")}`, "an end");
    const end = await tab.evaluate(`${rowOf("Refused once.bin")}.querySelector(".state").textContent`);
    return [timesArrived("Refused once.bin") === 1 || Boolean(await arrived("Refused once.bin")), `sent again, × on the refused row -> "${end}"`];
  });

  await step("× one refused", async () => {
    const tab = await chatTab();
    await tab.sheet(true);
    network.rate = 3 * MIB;
    await tab.pick(makeFile("One.bin", 16 * MIB), makeFile("Two.bin", 16 * MIB));
    await tab.until(`${rowOf("One.bin", "sending")} && ${rowOf("Two.bin", "sending")}`, "both to go");
    await sleep(2500);
    const refusal = await refuseOne(tab, ({ method }) => method === "PATCH", "Fetch.fulfillRequest", { responseCode: 507, responseHeaders: [{ name: "Upload-Error", value: "no_space" }] });
    await tab.until(`${rowOf("One.bin", "failed")} || ${rowOf("Two.bin", "failed")}`, "the refusal");
    await refusal.stop();
    const out = await tab.evaluate(`Boolean(${rowOf("One.bin", "failed")})`) ? "One.bin" : "Two.bin", kept = out === "One.bin" ? "Two.bin" : "One.bin";
    const foot = await tab.evaluate(`${rowOf(out)}.querySelector(".state").textContent`);
    await tab.evaluate(`${rowOf(out)}.querySelector(".remove").click()`);
    network.rate = 0;
    const { files, missing } = await arrived(kept);
    return [missing === 0, `${out} "${foot}" taken out while ${kept} goes on -> the session got ${files.map((file) => file.name)}, missing ${missing}`];
  });

  await step("chat label", async () => {
    const tab = await chatTab();
    await tab.sheet(true);
    network.rate = 4 * MIB;
    await tab.pick(makeFile("Labelled.bin", 12 * MIB));
    await tab.isPast(10);
    const label = `document.getElementById("attach").getAttribute("aria-label")`;
    const sending = await tab.evaluate(label);
    network.isDown = true;
    network.cut();
    await tab.until(`document.getElementById("attach").dataset.tone === "warn"`, "the lost connection on 📎");
    const lost = await tab.evaluate(label);
    network.isDown = false;
    network.rate = 0;
    await arrived("Labelled.bin");
    return [/^Sending 1 file, \d+%$/.test(sending) && /^Connection lost, trying again, \d+%$/.test(lost), `"${sending}", then "${lost}"`];
  });

  // Last, for it ends the sign-in.
  await step("chat out", async () => {
    const tab = await chatTab();
    await tab.send("Page.bringToFront");
    await tab.sheet(true);
    network.rate = 2 * MIB;
    await tab.pick(makeFile("Stopped.bin", 12 * MIB));
    await tab.isPast(5);
    const at = await tab.evaluate(`(() => { const box = document.getElementById("upload-frame").getBoundingClientRect(); return { x: box.x + box.width / 2, y: box.bottom - 5 }; })()`);
    for (const type of ["mousePressed", "mouseReleased"]) await tab.send("Input.dispatchMouseEvent", { type, ...at, button: "left", clickCount: 1 }); // the browser asks only after a touch
    await tab.sheet(false);
    await tab.evaluate(`document.getElementById("logout").click()`);
    await tab.until(`location.pathname === "/login"`, "the sign-in page");
    return [tab.asked === 1, `signing out while sending asked ${tab.asked} time${tab.asked === 1 ? "" : "s"}`];
  });

  await sleep(500);
  report(deliveries().length === 25 && errors.length === 0, "once", `${deliveries().length} deliveries for 25 finished selections; ${errors.length ? errors.join(" | ") : "no page exceptions"}`);
} catch (error) {
  report(false, "run", String(error.stack ?? error));
} finally {
  await browser.close();
  proxy.close();
  network.cut();
  fs.rmSync(info, { force: true });
  await new Promise((resolve) => { harness.once("exit", resolve); setTimeout(() => { harness.kill(); resolve(); }, 5000); });
  fs.rmSync(work, { recursive: true, force: true });
}
const failed = results.filter((isPass) => !isPass).length;
console.log(`${results.length - failed}/${results.length} passed`);
process.exit(failed ? 1 : 0);
