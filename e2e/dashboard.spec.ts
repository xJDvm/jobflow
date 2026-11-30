/**
 * End-to-end test of the dashboard (design §4): jobs flow, a demo worker is
 * killed, the dashboard shows it as dead, and its expired lease is reclaimed.
 *
 * The API runs with a 3 s lease (see `playwright.config.ts`), so the reclaim
 * shows within seconds of the kill. Set `SCREENSHOTS=1` to save
 * `docs/dashboard.png` and `docs/reclaim.png`.
 */
import { fileURLToPath } from "node:url";

import { expect, test, type Locator, type Page } from "@playwright/test";

const SAVE_SCREENSHOTS = process.env.SCREENSHOTS === "1";
const DOCS_DIR = new URL("../docs/", import.meta.url);
/** Budget for the reclaim to appear after the kill: the lease, then the next claim. */
const RECLAIM_TIMEOUT_MS = 30_000;
/** Address of the icon request that the browser makes without a `<link rel="icon">`. */
const FAVICON_URL = /\/favicon\.ico$/;

/** Locates the value of the readout in the dashboard section with this heading. */
function readoutOf(page: Page, heading: string): Locator {
  return page
    .getByRole("region", { name: heading, exact: true })
    .locator(".readout-value");
}

/** Locates the value of the readout labelled `label` in the section with this heading. */
function labelledReadoutOf(page: Page, heading: string, label: string): Locator {
  return page
    .getByRole("region", { name: heading, exact: true })
    .locator(".readout", { hasText: label })
    .locator(".readout-value");
}

/** Reads a numeric readout such as `12.5/s` or `2`. */
async function numberIn(readout: Locator): Promise<number> {
  return Number.parseFloat((await readout.textContent()) ?? "");
}

/** Saves a screenshot into `docs/` when `SCREENSHOTS=1`. */
async function capture(page: Page, name: string): Promise<void> {
  if (SAVE_SCREENSHOTS) {
    await page.screenshot({ path: fileURLToPath(new URL(name, DOCS_DIR)) });
  }
}

test("kill a worker and watch its lease be reclaimed", async ({ page }) => {
  const problems: string[] = [];
  page.on("console", (message) => {
    // The browser requests /favicon.ico by itself; the dashboard ships no icon, so that 404 is expected.
    if (message.type() === "error" && !FAVICON_URL.test(message.location().url)) {
      problems.push(message.text());
    }
  });
  page.on("pageerror", (error) => {
    problems.push(error.message);
  });

  await page.goto("/");
  const throughput = readoutOf(page, "Throughput");
  await expect.poll(() => numberIn(throughput)).toBeGreaterThan(0);
  await capture(page, "dashboard.png");

  const worker = page.getByRole("row", { name: /\bdemo-1\b/ });
  await worker.getByRole("button", { name: "Kill worker 1", exact: true }).click();
  await expect(worker).toContainText("Dead");

  const reclaimed = labelledReadoutOf(page, "Stuck jobs", "Reclaimed in total");
  await expect
    .poll(() => numberIn(reclaimed), { timeout: RECLAIM_TIMEOUT_MS })
    .toBeGreaterThan(0);
  await capture(page, "reclaim.png");

  expect(problems).toEqual([]);
});
