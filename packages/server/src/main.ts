/**
 * Process entry point: opens the job database, runs the demo worker pool, serves
 * the API and the metrics stream, and shuts down cleanly on SIGINT or SIGTERM.
 *
 * Environment: `HOST` (default 127.0.0.1), `PORT` (default 8787), the lease
 * duration `JOBFLOW_LEASE_MS` (default 30000), and the demo pool settings
 * `DEMO_WORKERS`, `DEMO_SEED` and `DEMO_MAX_QUEUED` (see `config.ts`). `DEMO_WORKERS=0` runs the API without the demo. The database
 * lives at `./data/jobflow.db`, relative to the working directory.
 */
import { mkdirSync } from "node:fs";
import { dirname } from "node:path";

import { Metrics, openDatabase, Queue, systemClock } from "@jobflow/core";

import {
  readDemoConfig,
  readLeaseMs,
  readListenConfig,
  type DemoConfig,
  type ListenConfig,
} from "./config.js";
import { DemoPool } from "./demo.js";
import { createHttpServer } from "./http.js";
import { createRouter } from "./routes.js";
import { EventStream } from "./sse.js";

const DB_PATH = "./data/jobflow.db";
/** Sliding window of the throughput and latency figures, in milliseconds. */
const METRICS_WINDOW_MS = 10_000;
/** Time a shutdown may take before the process exits anyway, in milliseconds. */
const FORCED_EXIT_MS = 10_000;

interface Config {
  readonly listen: ListenConfig;
  readonly demo: DemoConfig;
  /** Lease duration of the queue, in milliseconds. */
  readonly leaseMs: number;
}

function loadConfig(): Config {
  try {
    return {
      listen: readListenConfig(process.env),
      demo: readDemoConfig(process.env),
      leaseMs: readLeaseMs(process.env),
    };
  } catch (error) {
    console.error(error instanceof Error ? error.message : "invalid configuration");
    process.exit(1);
  }
}

function describeFailure(error: unknown): string {
  return error instanceof Error ? error.name : "unknown error";
}

function start(): void {
  const { listen, demo, leaseMs } = loadConfig();
  mkdirSync(dirname(DB_PATH), { recursive: true });
  const db = openDatabase(DB_PATH);
  const clock = systemClock;
  const queue = new Queue(db, { clock, leaseMs });
  const metrics = new Metrics({ windowMs: METRICS_WINDOW_MS });
  const onBackgroundError = (error: unknown): void => {
    console.error("background task failed:", describeFailure(error));
  };

  const pool =
    demo.workers > 0
      ? new DemoPool({
          queue,
          metrics,
          clock,
          workers: demo.workers,
          seed: demo.seed,
          maxQueued: demo.maxQueued,
          leaseMs,
          onError: onBackgroundError,
        })
      : null;
  const events = new EventStream({
    queue,
    metrics,
    clock,
    workers: () => pool?.workers() ?? [],
    onError: onBackgroundError,
  });
  const server = createHttpServer(
    createRouter(queue, { events, demo: pool ?? undefined }),
    {
      onError: (error) => {
        console.error("request failed:", describeFailure(error));
      },
    },
  );

  const shutdown = async (): Promise<void> => {
    // Unref'd so that it never keeps a finished process alive.
    const forcedExit = setTimeout(() => {
      process.exit(1);
    }, FORCED_EXIT_MS);
    forcedExit.unref();
    events.close();
    server.closeIdleConnections();
    const serverClosed = new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
    await Promise.all([serverClosed, pool?.stop()]);
    db.close();
    clearTimeout(forcedExit);
  };
  process.once("SIGINT", () => {
    void shutdown();
  });
  process.once("SIGTERM", () => {
    void shutdown();
  });

  pool?.start();
  server.listen(listen.port, listen.host, () => {
    console.log(`jobflow API listening on http://${listen.host}:${listen.port}`);
    if (pool !== null) {
      console.log(`demo pool running with ${demo.workers} workers`);
    }
  });
}

start();
