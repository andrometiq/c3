// What the browser checks share: a folder of their own, the report, the Go harness that serves the real routes, the
// browser with the page in it, and an end that always comes.
// A check is given `seconds` for all it does, the harness's compiling too. Past that it hangs: it fails, names the last
// thing it reported, and closes its browser.

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { Browser } from "./cdp.mjs";
import { findChromium } from "./chromium.mjs";

export const [checkout = process.cwd(), , shots = ""] = process.argv.slice(2);
findChromium(); // without a browser the check ends here
export const work = fs.mkdtempSync(path.join(os.tmpdir(), "c3-browser-check-"));
export const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
export const results = [];
let lastName = "its start";
export function report(isPass, name, detail) {
  results.push(isPass);
  lastName = name;
  console.log(`${isPass ? "PASS" : "FAIL"}  ${name.padEnd(10)} ${detail}`);
}

/** Runs body, then cleanUp however body ended (also by a signal, or by not ending), and exits: 1 on any FAIL. */
export async function run(seconds, body, cleanUp) {
  const cutOff = new Promise((_, reject) => {
    setTimeout(() => reject(new Error(`still running after ${seconds} s: it hangs after "${lastName}"`)), seconds * 1000);
    for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"]) process.once(signal, () => reject(new Error(`stopped by ${signal}`)));
  });
  await Promise.race([body(), cutOff]).catch((error) => report(false, "run", error.stack ?? String(error)));
  await cleanUp();
  fs.rmSync(work, { recursive: true, force: true, maxRetries: 10, retryDelay: 200 });
  const failed = results.filter((isPass) => !isPass).length;
  console.log(failed ? `${failed} FAILED` : `all ${results.length} passed`);
  process.exit(failed ? 1 : 0);
}

/** Opens a page in browser: its session, and the helpers a check drives it with. */
export async function openPage(browser, inbounds = "") {
  const errors = [];
  const newPage = async () => {
    const session = await browser.newPage();
    // Not Network: it would send every byte of an upload over the pipe. A check that needs it enables it.
    for (const domain of ["Page", "Runtime"]) await browser.send(`${domain}.enable`, {}, session);
    return session;
  };
  browser.onEvent(({ method, params, sessionId }) => {
    if (method === "Runtime.exceptionThrown") errors.push(params.exceptionDetails.exception?.description ?? params.exceptionDetails.text);
    if (method === "Target.attachedToTarget" && params.targetInfo.type === "iframe" && sessionId === session) {
      page.frame = params.sessionId;
      browser.send("Runtime.enable", {}, page.frame).catch(() => {});
    }
  });
  const session = await newPage();
  const send = (method, params, target = session) => browser.send(method, params, target);
  async function evaluate(expression, target = session) {
    const result = await send("Runtime.evaluate", { expression, awaitPromise: true, returnByValue: true }, target);
    if (result.exceptionDetails) throw new Error(`threw: ${result.exceptionDetails.exception?.description ?? result.exceptionDetails.text}`);
    return result.result.value;
  }
  const page = {
    browser, session, errors, newPage, send, evaluate,
    frame: null, // the session of the board's frame: a new one after each load
    inShell: (expression) => evaluate(expression),
    inFrame: (expression) => evaluate(expression, page.frame),
    async until(isTrue, what, ms = 15000, every = 100) {
      for (const end = Date.now() + ms; Date.now() < end; await sleep(every)) if (await Promise.resolve().then(isTrue).catch(() => false)) return true;
      throw new Error(`timed out waiting for ${what}`);
    },
    center: (selector, target) => evaluate(`(() => { const r = document.querySelector(${JSON.stringify(selector)}).getBoundingClientRect(); return { x: r.x + r.width / 2, y: r.y + r.height / 2 }; })()`, target),
    /** The board's log, and what the session has read. */
    log: () => evaluate(`fetch(location.pathname + "/state").then((r) => r.json()).then((s) => s.log)`),
    received: () => (fs.existsSync(inbounds) ? fs.readFileSync(inbounds, "utf8").split("\n").filter(Boolean).map((line) => JSON.parse(line)) : []),
    async shot(name, target) {
      if (!shots) return;
      fs.mkdirSync(shots, { recursive: true });
      await sleep(250);
      fs.writeFileSync(path.join(shots, name), Buffer.from((await send("Page.captureScreenshot", { format: "png" }, target)).data, "base64"));
    },
  };
  await send("Target.setAutoAttach", { autoAttach: true, waitForDebuggerOnStart: false, flatten: true });
  return page;
}

export const reportErrors = (errors) => report(errors.length === 0, "errors", errors.join(" | ") || "no script errors");

/**
 * Runs body against Test<kind>BrowserHarness and a browser. settings are the harness's C3_<KIND>_HARNESS_* variables,
 * width, height, scale and flags the browser's. body gets the page (openPage) and what the harness wrote: url, boards,
 * control ...
 */
export async function runInBrowser({ kind = "Board", seconds, settings = {}, flags = [], width = 390, height = 844, scale }, body) {
  const prefix = `C3_${kind.toUpperCase()}_HARNESS`, info = path.join(work, "harness.json"), inbounds = `${info}.inbounds`;
  // GOTMPDIR too: Go puts a test's folder there when it is set, and what a check leaves must go with its work folder.
  const env = { ...process.env, TMPDIR: work, GOTMPDIR: work, [prefix]: info };
  for (const [name, value] of Object.entries({ SECONDS: seconds, INBOUNDS: inbounds, ...settings })) env[`${prefix}_${name}`] = value;
  let harness = null, browser = null;
  await run(seconds, async () => {
    harness = spawn("go", ["test", "./internal/channel/web/", "-run", `^Test${kind}BrowserHarness$`, "-count=1", "-timeout=0"],
      { cwd: checkout, stdio: ["ignore", "ignore", "inherit"], env });
    for (; !fs.existsSync(info); await sleep(200)) if (harness.exitCode !== null) throw new Error("the harness did not start");
    await sleep(200); // the file is there before its text is
    const served = JSON.parse(fs.readFileSync(info, "utf8"));
    browser = Browser.launch({ width, height, scale, flags });
    const page = Object.assign(await openPage(browser, inbounds), served);
    if (kind === "Board") await page.send("Network.setCookie", { ...served.cookies[0], url: served.url });
    await body(page);
    reportErrors(page.errors);
  }, async () => {
    fs.rmSync(info, { force: true }); // the harness ends when its file is gone
    for (let waited = 0; harness.exitCode === null && waited < 5000; waited += 100) await sleep(100);
    harness.kill();
    await browser?.close(); // last: one cut off as it started may only now have its browser
  });
}
