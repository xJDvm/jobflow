/**
 * Development runner (design §3.4). Starts the API server and the Vite dev
 * server together, forwards SIGINT and SIGTERM to both, and exits as soon as
 * either one stops. No extra dependency is needed.
 *
 * `npm run dev` builds `@jobflow/core` and `@jobflow/server` first, because the
 * server runs from `dist/`. `DEMO_WORKERS` defaults to 3 when it is not set, so
 * the dashboard has workers to show. Vite proxies `/api` to the server.
 */
import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { dirname, join } from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const viteBin = join(root, "node_modules", "vite", "bin", "vite.js");
const serverEntry = join(root, "packages", "server", "dist", "main.js");

if (!existsSync(viteBin)) {
  process.stderr.write("dev: vite is not installed; run `npm ci` first\n");
  process.exit(1);
}

const services = [
  {
    name: "server",
    args: [serverEntry],
    cwd: root,
    env: { ...process.env, DEMO_WORKERS: process.env.DEMO_WORKERS ?? "3" },
  },
  {
    name: "web",
    args: [viteBin],
    cwd: join(root, "packages", "web"),
    env: process.env,
  },
];

let running = services.length;
let shuttingDown = false;
let exitCode = 0;

/**
 * Stops every service that is still running. Calls after the first one do nothing.
 *
 * @param reason Why the runner is stopping, written to stderr.
 */
function shutdown(reason) {
  if (shuttingDown) {
    return;
  }
  shuttingDown = true;
  process.stderr.write(`dev: stopping (${reason})\n`);
  for (const child of children) {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill("SIGTERM");
    }
  }
}

/**
 * Records that a service has ended. The runner exits once all of them have.
 *
 * @param name Name of the service that ended.
 * @param reason Exit code or signal, for the log.
 */
function serviceEnded(name, reason) {
  running -= 1;
  if (!shuttingDown) {
    exitCode = 1;
    shutdown(`${name} ${reason}`);
  }
  if (running === 0) {
    process.exit(exitCode);
  }
}

const children = services.map((service) => {
  const child = spawn(process.execPath, service.args, {
    cwd: service.cwd,
    env: service.env,
    stdio: "inherit",
  });
  // A failed spawn can emit both `error` and `exit`; the service is counted once.
  let ended = false;
  const end = (reason) => {
    if (!ended) {
      ended = true;
      serviceEnded(service.name, reason);
    }
  };
  child.on("error", (error) => {
    process.stderr.write(`dev: ${service.name} failed to start: ${error.name}\n`);
    end("failed to start");
  });
  child.on("exit", (code, signal) => {
    end(signal === null ? `exited with ${code}` : `stopped by ${signal}`);
  });
  return child;
});

for (const signal of ["SIGINT", "SIGTERM"]) {
  process.on(signal, () => {
    shutdown(signal);
  });
}
