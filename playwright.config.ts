/**
 * Playwright configuration of the end-to-end test (design §4).
 *
 * `webServer` starts the API from its build output and the dashboard from the
 * Vite preview build, both on 127.0.0.1 with fixed ports. Run `npm run build`
 * before `npm run e2e`. The API writes its database to a temporary directory, so
 * the repository's `./data` is never touched.
 *
 * The browser is Playwright's own Chromium unless `PW_EXECUTABLE` names another
 * Chromium binary.
 */
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

import { defineConfig } from "@playwright/test";

const root = dirname(fileURLToPath(import.meta.url));
const HOST = "127.0.0.1";
/** Fixed because `packages/web/vite.config.ts` proxies `/api` to this port. */
const API_PORT = 8787;
const WEB_PORT = 4173;
/** Prefix of the temporary directory; the teardown only removes directories with it. */
const DATA_DIR_PREFIX = "jobflow-e2e-";
/** Startup budget of each server, in milliseconds. */
const STARTUP_TIMEOUT_MS = 120_000;
/** Lease of the demo jobs, in milliseconds: short, so that a reclaim shows within seconds. */
const LEASE_MS = 3_000;

/**
 * The runner creates the data directory once and exports it, so the worker
 * processes that load this file again reuse it instead of creating their own.
 */
process.env.JOBFLOW_E2E_DIR ??= mkdtempSync(join(tmpdir(), DATA_DIR_PREFIX));
const dataDir = process.env.JOBFLOW_E2E_DIR;

const pwExecutable = process.env.PW_EXECUTABLE;

export default defineConfig({
  testDir: "e2e",
  testMatch: /.*\.spec\.ts$/,
  globalTeardown: "./e2e/global-teardown.ts",
  timeout: 60_000,
  expect: { timeout: 10_000 },
  fullyParallel: false,
  workers: 1,
  retries: 0,
  forbidOnly: process.env.CI !== undefined,
  reporter: [["list"]],
  webServer: [
    {
      command: `${JSON.stringify(process.execPath)} ${JSON.stringify(join(root, "packages", "server", "dist", "main.js"))}`,
      cwd: dataDir,
      url: `http://${HOST}:${API_PORT}/api/stats`,
      env: {
        ...process.env,
        HOST,
        PORT: String(API_PORT),
        JOBFLOW_LEASE_MS: String(LEASE_MS),
        DEMO_WORKERS: "3",
        DEMO_SEED: "1",
      },
      // A server left over from another run may use another lease, so the test never reuses it.
      reuseExistingServer: false,
      timeout: STARTUP_TIMEOUT_MS,
    },
    {
      command: `npm run preview -w @jobflow/web -- --port ${WEB_PORT} --strictPort`,
      cwd: root,
      url: `http://${HOST}:${WEB_PORT}/`,
      reuseExistingServer: process.env.CI === undefined,
      timeout: STARTUP_TIMEOUT_MS,
    },
  ],
  use: {
    baseURL: `http://${HOST}:${WEB_PORT}/`,
    viewport: { width: 1280, height: 800 },
    deviceScaleFactor: 2,
    launchOptions:
      pwExecutable === undefined
        ? {}
        : { executablePath: pwExecutable, args: ["--no-sandbox"] },
  },
  projects: [{ name: "chromium", use: { browserName: "chromium" } }],
});
