// The Chromium binary the browser checks drive: $CHROMIUM, else the usual install paths. Without one a check can't run:
// it says so and ends, as a failure in CI and as a skip elsewhere.
import fs from "node:fs";

export function findChromium() {
  const candidates = [process.env.CHROMIUM, "/usr/bin/chromium", "/usr/bin/chromium-browser", "/usr/bin/google-chrome"];
  const found = candidates.find((candidate) => candidate && fs.existsSync(candidate));
  if (found) return found;
  console.log(`${process.env.CI ? "FAIL" : "SKIP"}  no Chromium found, so nothing was checked; set CHROMIUM=/path/to/chromium`);
  process.exit(process.env.CI ? 1 : 0);
}
