#!/usr/bin/env node
// Board samples browser check: the pages agents copy (plugins/c3/skills/board/samples) on the REAL Go board routes
// (TestBoardBrowserHarness), C3's real shell and SDK, and headless Chromium at phone size with touch. Nobody in the loop.
// It checks that both samples obey the board skill's own rules and stay readable and tappable (light and dark, phone and
// wide); that an option swaps in place, is brought out over C3's sheet for an unread reply and is chosen in the
// owner's own name, also once options were added or replaced; and that the canvas pans, pinches, tells a drag from a tap, keeps its view when a screen changes, and is found by the Magic Pencil.
// Usage: check-samples.mjs <c3 checkout> [--shots <dir>]. Prints PASS/FAIL per check; exit 1 on any FAIL.

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { Browser } from "./cdp.mjs";

const [checkout = process.cwd(), , shots = ""] = process.argv.slice(2);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const work = fs.mkdtempSync(path.join(os.tmpdir(), "c3-samples-check-"));
const results = [];
function report(isPass, name, detail) {
  results.push(isPass);
  console.log(`${isPass ? "PASS" : "FAIL"} ${name}: ${detail}`);
}
const PHONE = { width: 390, height: 844 }, WIDE = { width: 1280, height: 800 };
const samplePath = (name) => path.resolve(checkout, "plugins/c3/skills/board/samples", `${name}.html`);
const pages = { options: fs.readFileSync(samplePath("options"), "utf8"), screens: fs.readFileSync(samplePath("screens"), "utf8") };

// What the sandboxed frame or C3's wire refuses, read from the text.
const FORBIDDEN = { "an outside URL": /https?:\/\/|\b(?:src|href)\s*=\s*["']?(?!data:|#)/i, "a network call": /\bfetch\s*\(|XMLHttpRequest|WebSocket/,
  "browser storage": /localStorage|sessionStorage|document\.cookie/, "a form or new window": /<form|target\s*=|window\.open/i,
  "a page reload": /location\.(?:reload|assign|replace|href)/, "an act sent as the page's": /c3\.(?:tap|comment|approve|react)\s*\(/ };
for (const [name, page] of Object.entries(pages)) {
  const code = page.replace(/<!--[\s\S]*?-->/g, "").replace(/^\s*\/\/.*$/gm, "");
  const addresses = [...code.matchAll(/<\w+[^>]*\sdata-c3-part="([^"]*)"/g)].map((match) => match[1]);
  const broken = Object.entries(FORBIDDEN).filter(([, pattern]) => pattern.test(code)).map(([rule]) => rule);
  if (new Set(addresses).size !== addresses.length) broken.push("an address used twice");
  if (addresses.some((address) => !/^[A-Za-z0-9._:-]{1,64}$/.test(address) || ["general", "page"].includes(address))) broken.push("a bad address");
  if (!addresses.length || !code.includes("c3.threads()")) broken.push("no part to talk about");
  report(!broken.length, `${name}-rules`, broken.length ? `has ${broken.join(", ")}` : `${addresses.length} parts, nothing the frame refuses`);
}

const info = path.join(work, "harness.json");
const inbounds = path.join(work, "inbounds.jsonl");
const harness = spawn("go", ["test", "./internal/channel/web/", "-run", "^TestBoardBrowserHarness$", "-count=1"], {
  cwd: checkout, stdio: "ignore",
  env: { ...process.env, C3_BOARD_HARNESS: info, C3_BOARD_HARNESS_SECONDS: "300", C3_BOARD_HARNESS_PAGE: samplePath("options"), C3_BOARD_HARNESS_INBOUNDS: inbounds },
});
let browser = null;
try {
  for (let waited = 0; !fs.existsSync(info); waited += 200) {
    if (waited > 240000 || harness.exitCode !== null) throw new Error("the harness did not start");
    await sleep(200);
  }
  const { url, cookies, boards, control } = JSON.parse(fs.readFileSync(info, "utf8"));
  /** The agent sends text as the board's next page. */
  const publish = (board, name, text) => {
    const file = path.join(work, `${name}.html`);
    fs.writeFileSync(file, text);
    fs.writeFileSync(`${control}.new`, `page ${board} ${file}\n`);
    fs.renameSync(`${control}.new`, control);
  };
  browser = Browser.launch(PHONE);
  const session = await browser.newPage();
  const errors = [];
  let frameSession = null;
  browser.onEvent(({ method, params, sessionId }) => {
    if (method === "Runtime.exceptionThrown") errors.push(params.exceptionDetails.exception?.description ?? params.exceptionDetails.text);
    if (method === "Target.attachedToTarget" && sessionId === session && params.targetInfo.type === "iframe") {
      frameSession = params.sessionId;
      browser.send("Runtime.enable", {}, frameSession).catch(() => {});
    }
  });
  const send = (method, params, target = session) => browser.send(method, params, target);
  for (const domain of ["Page", "Runtime", "Network"]) await send(`${domain}.enable`);
  await send("Target.setAutoAttach", { autoAttach: true, waitForDebuggerOnStart: false, flatten: true });
  await send("Network.setCookie", { ...cookies[0], url });
  await send("Page.addScriptToEvaluateOnNewDocument", { source: `try { localStorage.setItem("c3.board.readAloud", "off"); } catch { /* the sandboxed frame */ }` });

  async function evaluate(expression, target) {
    const result = await send("Runtime.evaluate", { expression, awaitPromise: true, returnByValue: true }, target);
    if (result.exceptionDetails) throw new Error(`threw: ${result.exceptionDetails.exception?.description ?? result.exceptionDetails.text}`);
    return result.result.value;
  }
  const inShell = (expression) => evaluate(expression, session);
  const inFrame = (expression) => evaluate(expression, frameSession);
  async function until(check, what, ms = 10000) {
    for (const end = Date.now() + ms; Date.now() < end; await sleep(100)) if (await Promise.resolve().then(check).catch(() => false)) return;
    throw new Error(`timed out waiting for ${what}`);
  }
  const isWithin = async (check, ms) => until(check, "", ms).then(() => true, () => false);
  const boxIn = (where, selector) => where(`(() => { const r = document.querySelector(${JSON.stringify(selector)}).getBoundingClientRect(); return { x: r.x, y: r.y, width: r.width, height: r.height }; })()`);
  const middle = ({ x, y, width, height }) => [x + width / 2, y + height / 2];
  const frameSpot = async (selector) => middle(await boxIn(inFrame, selector));
  const touch = (type, spots) => send("Input.dispatchTouchEvent", { type, touchPoints: spots.map(([x, y], id) => ({ x, y, id })) });
  const swipe = async (...steps) => { // each step is the fingers' spots
    await touch("touchStart", steps[0]);
    for (const step of steps.slice(1)) { await touch("touchMove", step); await sleep(20); }
    await touch("touchEnd", []);
    await sleep(350);
  };
  const tap = (spot) => swipe([spot]);
  const stroke = async (...spots) => { // the mouse, for C3's own controls
    const mouse = (type, [x, y], buttons) => send("Input.dispatchMouseEvent", { type, x, y, button: buttons || type === "mouseReleased" ? "left" : "none", buttons, clickCount: 1 });
    await mouse("mouseMoved", spots[0], 0);
    await mouse("mousePressed", spots[0], 1);
    for (const spot of spots.slice(1)) await mouse("mouseMoved", spot, 1);
    await mouse("mouseReleased", spots.at(-1), 0);
    await sleep(200);
  };
  const press = async (selector) => stroke(middle(await boxIn(inShell, selector)));
  const isChatOpen = () => inShell(`!document.getElementById("chat").hidden`);
  const chatTitle = () => inShell(`document.getElementById("chat-title").textContent`);
  const closeChat = async () => { await inFrame("c3.chat(null).then(() => true, () => true)"); await until(async () => !(await isChatOpen()), "the chat to shut"); await sleep(300); };
  const log = () => inShell(`fetch(location.pathname + "/state").then((r) => r.json()).then((state) => state.log)`);
  const linesReceived = () => (fs.existsSync(inbounds) ? fs.readFileSync(inbounds, "utf8").trim().split("\n").filter(Boolean).map((line) => JSON.parse(line).Text) : []);
  const shot = async (name) => {
    if (!shots) return;
    fs.mkdirSync(shots, { recursive: true });
    fs.writeFileSync(path.join(shots, `${name}.png`), Buffer.from((await send("Page.captureScreenshot", { format: "png" })).data, "base64"));
  };
  const setLook = async (size, scheme) => {
    const isPhone = size.width === PHONE.width;
    await send("Emulation.setDeviceMetricsOverride", { ...size, deviceScaleFactor: isPhone ? 2 : 1, mobile: isPhone });
    await send("Emulation.setTouchEmulationEnabled", { enabled: isPhone, maxTouchPoints: 5 });
    for (const target of [session, frameSession].filter(Boolean)) await send("Emulation.setEmulatedMedia", { features: [{ name: "prefers-color-scheme", value: scheme }] }, target);
    await sleep(300);
  };
  const open = async (board, title) => {
    await setLook(PHONE, "light");
    await send("Page.navigate", { url: boards[board] });
    await until(async () => (await inFrame(`document.title + document.readyState`)) === `${title}complete`, `${title} in the frame`);
    await inFrame("c3.ready.then(() => true)");
    await sleep(500);
  };
  /** An unread reply on part, opened by the owner from the circle's panel once the thread is long enough to fill C3's sheet. */
  const openUnread = async (part) => {
    for (let count = 1; count <= 6; count++) {
      await inFrame(`c3.comment(${JSON.stringify(part)}, "Is this right?").then(() => true)`);
      await until(async () => (await log()).filter((entry) => entry.dir === "out" && entry.op === "message" && entry.part === part).length === count, "the answer");
    }
    await sleep(300);
    await press("#status");
    await until(() => inShell(`Boolean(document.querySelector("#unread button")?.checkVisibility())`), "the unread reply in the panel");
    await press("#unread button");
    await until(isChatOpen, "the unread reply's chat");
    await sleep(700);
    const sheet = await boxIn(inShell, "#chat");
    if (sheet.height < PHONE.height * 0.7) throw new Error(`the sheet is only ${sheet.height}px high`);
    return sheet.y;
  };

  // Read in the page as it is drawn: what is wrong with its size, colours and parts.
  const LOOK = `(() => {
    const wrong = [];
    const name = (e) => e.localName + (e.id ? "#" + e.id : "") + " \\"" + e.textContent.trim().slice(0, 20) + "\\"";
    const isSeen = (e) => e.checkVisibility({ visibilityProperty: true, opacityProperty: true });
    if (document.documentElement.scrollWidth > innerWidth) wrong.push("the page scrolls sideways");
    const rgb = (text) => text.match(/[\\d.]+/g).map(Number);
    const light = (text) => rgb(text).slice(0, 3).map((v) => (v /= 255) <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4).reduce((sum, v, i) => sum + v * [0.2126, 0.7152, 0.0722][i], 0);
    const paperOf = (e) => { for (; e; e = e.parentElement) { const color = getComputedStyle(e).backgroundColor; if (rgb(color)[3] !== 0) return color; } return "rgb(255, 255, 255)"; };
    for (const e of document.body.querySelectorAll("*")) {
      if (!isSeen(e) || e.closest("script")) continue;
      if (e.matches("button, label") && (e.offsetHeight < 44 || e.offsetWidth < 44)) wrong.push(name(e) + " is hard to hit");
      if (![...e.childNodes].some((node) => node.nodeType === 3 && node.nodeValue.trim())) continue;
      const style = getComputedStyle(e);
      if (parseFloat(style.fontSize) < 15) wrong.push(name(e) + " is small");
      const [a, b] = [light(style.color), light(paperOf(e))].sort((x, y) => y - x);
      if ((a + 0.05) / (b + 0.05) < 4.5) wrong.push(name(e) + " is faint");
    }
    for (const part of document.querySelectorAll("[data-c3-part]")) {
      if (getComputedStyle(part).display !== "block") wrong.push(part.dataset.c3Part + " is not a plain block");
      if (part.querySelector("script")) wrong.push(part.dataset.c3Part + " holds a script");
    }
    const last = [...document.querySelectorAll("main > *")].at(-1).getBoundingClientRect().bottom + scrollY;
    if (document.documentElement.scrollHeight - last < 64) wrong.push("C3's toolbar covers its end");
    return wrong;
  })()`;
  const checkLook = async (name) => {
    const wrong = [];
    for (const [size, sizeName] of [[WIDE, "wide"], [PHONE, "phone"]]) for (const scheme of ["dark", "light"]) {
      await setLook(size, scheme);
      wrong.push(...(await inFrame(LOOK)).map((line) => `${sizeName} ${scheme}: ${line}`));
      await shot(`${name}-${sizeName}-${scheme}`);
    }
    report(!wrong.length, `${name}-look`, wrong.length ? wrong.join("; ") : "readable, tappable and plain at 390 and 1280 px, light and dark");
  };

  // ---------- options ----------
  await open("plan", "Three ways to list the day");
  await checkLook("options");
  const optionsShown = () => inFrame(`[...document.querySelectorAll(".option")].filter((e) => e.checkVisibility({ visibilityProperty: true })).map((e) => e.dataset.c3Part.at(-1)).join("")`);
  await setLook(WIDE, "light");
  const wideTops = await inFrame(`[...document.querySelectorAll(".option")].map((e) => Math.round(e.getBoundingClientRect().top))`);
  report(await optionsShown() === "abc" && new Set(wideTops).size === 1, "wide", `on a wide screen options ${await optionsShown()} side by side`);
  await setLook({ ...PHONE, height: 640 }, "light"); // a short phone, so the page scrolls

  await inFrame("scrollTo(0, 150), true");
  const before = { shown: await optionsShown(), scroll: await inFrame("scrollY"), top: (await boxIn(inFrame, `[data-c3-part="option:a"]`)).y };
  await tap(await frameSpot(`[data-show="option:b"]`));
  const after = { shown: await optionsShown(), scroll: await inFrame("scrollY"), top: (await boxIn(inFrame, `[data-c3-part="option:b"]`)).y };
  report(before.shown === "a" && after.shown === "b" && before.scroll > 0 && before.scroll === after.scroll && before.top === after.top && !(await isChatOpen()), "swap",
    `B took A's place: ${before.shown} -> ${after.shown}, scroll ${before.scroll} -> ${after.scroll}, chat open ${await isChatOpen()}`);

  await setLook(PHONE, "light");
  await shot("options-b");

  const optionSheet = await openUnread("option:c");
  const title = await boxIn(inFrame, `[data-c3-part="option:c"] h2`);
  report(await optionsShown() === "c" && title.y >= 0 && title.y + title.height <= optionSheet, "reveal",
    `the owner opened an unread reply on hidden C -> ${await optionsShown()} shows, its title at ${Math.round(title.y)} over the sheet at ${Math.round(optionSheet)}`);
  await closeChat();

  await tap(await frameSpot(`[data-show="option:c"]`));
  for (const [key, code] of [["Tab", 9], ["Tab", 9], ["Enter", 13]]) { // past Choose, over the hidden options' buttons
    await send("Input.dispatchKeyEvent", { type: "keyDown", key, code: key, windowsVirtualKeyCode: code, ...(key === "Enter" && { text: "\r" }) });
    await send("Input.dispatchKeyEvent", { type: "keyUp", key, code: key, windowsVirtualKeyCode: code });
  }
  const isKeyed = await isWithin(isChatOpen, 3000);
  report(isKeyed && await chatTitle() === "C. Next one first", "keyboard", `Tab, Tab, Enter from C -> chat "${isKeyed ? await chatTitle() : "none"}"`);
  await closeChat();

  await tap(await frameSpot(`button[data-choose]`));
  await until(isChatOpen, "the question");
  await sleep(800); // past the sheet's settle time
  await shot("options-choose");
  const answers = await inShell(`[...document.querySelectorAll("#chat-choices button")].map((button) => button.textContent)`);
  await press("#chat-choices button:nth-child(2)");
  await until(() => linesReceived().some((line) => line.includes("Keep B")), "the choice to reach the session");
  const choice = linesReceived().find((line) => line.includes("Keep B"));
  report(answers.join() === "Keep A,Keep B,Keep C" && /Tapped "Keep B"/.test(choice) && !choice.includes("sent by the page"), "choose", `quick answers ${answers.join(", ")} -> ${JSON.stringify(choice)}`);
  await closeChat();

  const optionD = pages.options.match(/ *<section class="option" data-c3-part="option:c">[\s\S]*?<\/section>\n/)[0].replace("option:c", "option:d").replace("C. Next", "D. Next").replace("about C", "about D");
  const tabD = `    <button type="button" data-show="option:d" aria-pressed="false">D</button>\n`;
  const sectionC = / *<section class="option" data-c3-part="option:c">[\s\S]*?<\/section>\n/, tabC = / *<button type="button" data-show="option:c".*\n/;
  const openChoose = async (name, page, letters) => {
    publish("plan", name, page);
    await until(async () => (await inFrame(`[...document.querySelectorAll(".option")].map((e) => e.dataset.c3Part.at(-1)).join("")`)) === letters, `options ${letters}`);
    await inFrame("scrollTo(0, 0), true");
    await tap(await frameSpot("button[data-choose]"));
    const isOpened = await isWithin(isChatOpen, 3000);
    await sleep(800);
    return isOpened ? asked() : { ask: "", choices: "no chat" };
  };
  const asked = async () => ({ ask: await inShell(`document.getElementById("chat-ask").textContent`), choices: await inShell(`[...document.querySelectorAll("#chat-choices button")].map((button) => button.textContent).join()`) });
  const pickedLine = async (word) => ((await isWithin(() => linesReceived().some((line) => line.includes(word)), 3000)) ? linesReceived().find((line) => line.includes(word)) : "none");

  const replaced = await openChoose("replaced", pages.options.replace(sectionC, () => optionD).replace(tabC, () => tabD), "abd");
  if (replaced.choices.includes("Keep D")) await press("#chat-choices button:nth-child(3)");
  const pickD = await pickedLine('Tapped "Keep D"');
  report(replaced.choices === "Keep A,Keep B,Keep D" && !pickD.includes("sent by the page"), "replaced", `D in C's place -> quick answers ${replaced.choices} -> ${pickD}`);
  if (await isChatOpen()) await closeChat();

  // B alone, as the sample's own note says: without the others, the bar and the header's data-choose.
  const onlyB = pages.options.replace(/ *<section class="option" data-c3-part="option:[ac]">[\s\S]*?<\/section>\n/g, "")
    .replace(/ *<div class="bar"[\s\S]*?<\/div>\n/, "").replace(' data-choose>\n    <h1>', ">\n    <h1>");
  publish("plan", "again", pages.options);
  await until(async () => (await inFrame(`!!document.querySelector('[data-c3-part="option:c"]')`)), "option C again");
  await tap(await frameSpot(`[data-show="option:c"]`));
  const opened = await openChoose("opened", pages.options, "abc");
  publish("plan", "meanwhile", pages.options.replace(sectionC, () => optionD).replace(tabC, () => tabD));
  await isWithin(async () => (await asked()).choices.includes("Keep D"), 3000);
  const updated = await asked();
  const inPlace = await optionsShown();
  publish("plan", "decided", onlyB);
  const isShut = await isWithin(async () => !(await isChatOpen()), 3000);
  report(opened.choices === "Keep A,Keep B,Keep C" && updated.choices === "Keep A,Keep B,Keep D" && inPlace === "d" && isShut, "meanwhile",
    `C on screen becomes D while the owner is choosing -> "${inPlace}" shows, quick answers ${opened.choices} -> ${updated.choices}; only B is left -> chat shut ${isShut}`);
  if (await isChatOpen()) await closeChat();

  const four = await openChoose("four", pages.options.replace(sectionC, (section) => section + optionD).replace(tabC, (tab) => tab + tabD), "abcd");
  let said = "none";
  if (four.choices === "") {
    await press("#chat-text");
    await send("Input.insertText", { text: "Take D please" });
    await sleep(700);
    await press("#chat-send");
    said = await pickedLine("Take D please");
  }
  report(four.ask.includes("D") && said !== "none" && !said.includes("sent by the page"), "four", `four options -> "${four.ask}", quick answers "${four.choices}", the owner's words ${said}`);
  if (await isChatOpen()) await closeChat();

  publish("plan", "three", pages.options);
  await until(async () => (await inFrame(`document.querySelectorAll(".option").length`)) === 3, "the first three options");
  await tap(await frameSpot(`[data-show="option:c"]`));
  publish("plan", "kept", onlyB); // with C on screen
  await until(async () => (await inFrame(`document.querySelectorAll(".option").length`)) === 1, "the page with B alone");
  await sleep(200);
  report(await optionsShown() === "b", "winner", `the agent removed A and the option on screen, C -> "${await optionsShown()}" shows`);

  // ---------- screens ----------
  publish("other", "screens", pages.screens);
  await sleep(500);
  await open("other", "Booking a repair");
  await checkLook("screens");
  const zoomNow = async () => (await boxIn(inFrame, `[data-c3-part="screen:day"]`)).width / 290;
  const place = async () => { const { x, y } = await boxIn(inFrame, `[data-c3-part="screen:day"]`); return [Math.round(x), Math.round(y), Math.round(await zoomNow() * 100)].join(); };
  await tap(await frameSpot("#full"));
  await sleep(700);
  const day = await boxIn(inFrame, `[data-c3-part="screen:day"]`);
  report(day.x >= 0 && day.x + day.width <= PHONE.width && await inFrame(`document.querySelector(".if-full").checkVisibility() && !document.querySelector(".if-free").checkVisibility()`), "state",
    `the demo control -> screen 2 comes into view (x ${Math.round(day.x)}) with nothing free`);
  await shot("screens-state");
  await tap(await frameSpot("#free"));

  await tap(await frameSpot("#map"));
  await inFrame("scrollTo(0, 0), true");
  const stage = await boxIn(inFrame, ".stage");
  const isInStage = `[...document.querySelectorAll(".screen")].every((e) => { const r = e.getBoundingClientRect(), s = document.querySelector(".stage").getBoundingClientRect(); return r.x >= s.x && r.right <= s.right && r.y >= s.y && r.bottom <= s.bottom; })`;
  const fitted = { isAll: await inFrame(isInStage), title: await inFrame(`30 * document.querySelector(".screen h2").getBoundingClientRect().height / document.querySelector(".screen h2").offsetHeight`) };
  for (const [size, sizeName] of [[WIDE, "wide"], [PHONE, "phone"]]) {
    await setLook(size, "dark");
    await inFrame(`document.getElementById("all").click(), true`);
    await shot(`screens-map-${sizeName}`);
  }
  await setLook(PHONE, "light");
  report(fitted.isAll && fitted.title >= 13 && stage.height < PHONE.height * 0.7, "map", `opens with all four screens in view, titles ${fitted.title.toFixed(1)}px, ${Math.round(stage.height)}px of ${PHONE.height} high`);

  const [cx, cy] = middle(stage);
  const start = await place();
  await swipe([[cx + 60, cy]], [[cx + 30, cy]], [[cx - 20, cy + 10]], [[cx - 60, cy + 20]]);
  const dragged = await place();
  report(start !== dragged && !(await isChatOpen()) && await inFrame("scrollY") === 0, "drag", `one finger ${start} -> ${dragged} (x, y, zoom %), chat open ${await isChatOpen()}`);
  // A mouse's drag ends in a click on the screen under it, which a finger's doesn't.
  const held = await frameSpot(`[data-c3-part="screen:day"] .phone`);
  await stroke(held, [held[0] - 20, held[1] + 10], [held[0] - 60, held[1] + 20]);
  const isOpened = await isWithin(isChatOpen, 1500);
  report(await place() !== dragged && !isOpened, "mousedrag", `the mouse held on screen 2, ${dragged} -> ${await place()}, chat open ${isOpened}`);
  if (isOpened) await closeChat();
  await swipe([[cx - 40, cy], [cx + 40, cy]], [[cx - 60, cy], [cx + 60, cy]], [[cx - 80, cy], [cx + 80, cy]]);
  const pinched = await place();
  report(await zoomNow() > fitted.title / 30 * 1.5 && await inShell("visualViewport.scale") === 1 && !(await isChatOpen()), "pinch", `two fingers ${dragged} -> ${pinched}, C3's own zoom ${await inShell("visualViewport.scale")}`);

  publish("other", "screens-2", pages.screens.replace("Friday morning", "Thursday morning"));
  await until(() => inFrame(`document.querySelector('[data-c3-part="screen:day"]').textContent.includes("Thursday")`), "the changed screen");
  report(await place() === pinched, "inplace", `the agent changed screen 2 -> it shows, view ${pinched} -> ${await place()}`);

  const viewNow = () => inFrame(`document.querySelector(".world").style.transform`);
  const unmoved = await viewNow();
  await inFrame("scrollTo(0, 9999), true");
  await tap(await frameSpot("#full"));
  await sleep(500);
  const isFull = await inFrame(`document.querySelector("#full").checked`);
  report(isFull && await viewNow() === unmoved, "mapstate", `the demo control on the map (taken ${isFull}) -> view ${unmoved} -> ${await viewNow()}`);
  await inFrame(`document.querySelector("#free").click(), scrollTo(0, 0), true`);

  const mapSheet = await openUnread("screen:booked");
  const booked = await boxIn(inFrame, `[data-c3-part="screen:booked"]`);
  const canvas = await boxIn(inFrame, ".stage");
  await shot("screens-map-reveal");
  report(booked.y >= Math.max(0, canvas.y) && booked.y + booked.height <= mapSheet && booked.x >= 0 && booked.x + booked.width <= PHONE.width, "mapreveal",
    `the owner opened an unread reply on screen 4 -> it lies from ${Math.round(booked.y)} to ${Math.round(booked.y + booked.height)}, the sheet from ${Math.round(mapSheet)}`);
  await closeChat();
  await inFrame(`document.getElementById("all").click(), scrollTo(0, 0), true`);
  await tap(await frameSpot(`[data-c3-part="screen:check"] .phone`));
  const isTapped = await isWithin(isChatOpen, 3000);
  report(isTapped && await chatTitle() === "3. The check", "tap", `a tap on a screen -> chat "${isTapped ? await chatTitle() : "none"}"`);
  await closeChat();

  const [dx, dy] = await frameSpot(`[data-c3-part="screen:check"] .phone`);
  await swipe([[dx, dy]], ...[1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 2, 4].map((drift) => [[dx + drift, dy]]));
  const isDrifted = await isWithin(isChatOpen, 3000);
  report(isDrifted, "drift", `a tap that wobbles 14px in all and ends 4px away -> chat open ${isDrifted}`);
  if (isDrifted) await closeChat();

  await press("#pencil-rectangle");
  const target = await boxIn(inFrame, `[data-c3-part="screen:problem"] .phone`);
  await stroke([target.x - 4, target.y - 4], [target.x + 30, target.y + 30], [target.x + target.width + 4, target.y + target.height + 4]);
  await until(async () => (await log()).some((entry) => entry.op === "pencil"), "the Magic Pencil's selection");
  const marked = (await log()).findLast((entry) => entry.op === "pencil");
  report(marked.part === "screen:problem", "pencil", `a rectangle at ${Math.round(await zoomNow() * 100)}% zoom -> part ${marked.part}, ${marked.selection.elements.map((element) => element.selector).join(", ")}`);
  await closeChat();

  // A changed script reloads the page: the view comes back from c3.keep.
  await tap(await frameSpot("#closer"));
  const kept = await place();
  await inFrame("window.isOldPage = true");
  publish("other", "screens-3", pages.screens.replace("c3.threads();", "c3.threads(); // again"));
  await until(async () => (await inFrame("!window.isOldPage && document.readyState")) === "complete", "the reloaded page");
  await sleep(500);
  report(await place() === kept, "keep", `a reload by a changed script -> view ${kept} -> ${await place()}`);

  await tap(await frameSpot("#one-by-one"));
  const first = await boxIn(inFrame, `[data-c3-part="screen:problem"]`);
  await swipe([[330, first.y + 200]], [[250, first.y + 200]], [[150, first.y + 200]], [[60, first.y + 200]]);
  await sleep(700);
  report((await boxIn(inFrame, `[data-c3-part="screen:problem"]`)).x < first.x - 100 && await zoomNow() === 1 && !(await isChatOpen()), "swipe", `one by one again, a swipe moves screen 1 from x ${Math.round(first.x)} to ${Math.round((await boxIn(inFrame, `[data-c3-part="screen:problem"]`)).x)}`);

  report(errors.length === 0, "errors", errors.length ? errors.join(" | ") : "no script errors in the shell or the samples");
} catch (error) {
  report(false, "run", error.stack ?? String(error));
} finally {
  await browser?.close();
  fs.rmSync(info, { force: true });
  harness.kill();
  fs.rmSync(work, { recursive: true, force: true });
}
const failed = results.filter((isPass) => !isPass).length;
console.log(failed ? `${failed} check(s) failed` : `${results.length} checks passed`);
process.exit(failed ? 1 : 0);
