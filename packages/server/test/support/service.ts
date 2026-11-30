import type { Server } from "node:http";
import type { DatabaseSync } from "node:sqlite";

import { Metrics, openDatabase, Queue } from "@jobflow/core";

import { DemoPool, type DemoPoolOptions } from "../../src/demo.js";
import { createHttpServer } from "../../src/http.js";
import { createRouter } from "../../src/routes.js";
import { EventStream } from "../../src/sse.js";
import { addressOf } from "./harness.js";
import { SimulatedTime } from "./simulated-time.js";

/** Pool settings a test may override; the clock, queue and metrics are fixed. */
export type PoolTuning = Partial<Omit<DemoPoolOptions, "queue" | "metrics" | "clock">>;

/** Options of {@link startService}. */
export interface ServiceOptions {
  /** Whether to run a demo pool. Default true. */
  readonly demo?: boolean;
  /** Overrides for the pool. Defaults: 2 deterministic workers, no failures. */
  readonly pool?: PoolTuning;
}

/** A running API with its demo pool and stream, all on one simulated timeline. */
export interface Service {
  readonly baseUrl: string;
  readonly time: SimulatedTime;
  readonly queue: Queue;
  readonly metrics: Metrics;
  readonly pool: DemoPool | null;
  readonly events: EventStream;
}

const cleanups: (() => Promise<void>)[] = [];

/**
 * Starts the API on an ephemeral loopback port, backed by an in-memory database.
 * Time and timers come from one {@link SimulatedTime}. The demo pool, when
 * enabled, is started before this function returns.
 */
export async function startService(options: ServiceOptions = {}): Promise<Service> {
  const time = new SimulatedTime();
  const db = openDatabase(":memory:");
  const queue = new Queue(db, { clock: time });
  const metrics = new Metrics({ windowMs: 10_000 });
  const pool =
    options.demo === false
      ? null
      : new DemoPool({
          queue,
          metrics,
          clock: time,
          scheduler: time,
          workers: 2,
          minLatencyMs: 100,
          maxLatencyMs: 100,
          failureRate: 0,
          pollMs: 50,
          ...options.pool,
        });
  const events = new EventStream({
    queue,
    metrics,
    clock: time,
    scheduler: time,
    workers: () => pool?.workers() ?? [],
  });
  const server = createHttpServer(createRouter(queue, { events, demo: pool ?? undefined }));
  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", resolve);
  });
  cleanups.push(() => releaseService(server, events, db));
  pool?.start();
  return {
    baseUrl: `http://127.0.0.1:${addressOf(server).port}`,
    time,
    queue,
    metrics,
    pool,
    events,
  };
}

/** Releases every service started by {@link startService}. */
export async function closeServices(): Promise<void> {
  for (const cleanup of cleanups.splice(0)) {
    await cleanup();
  }
}

/**
 * Ends the streams, drops the connections, closes the server and the database.
 * The demo pool is not drained: its simulated timers have no real resources,
 * and an in-flight job would wait for a clock that no longer advances.
 */
async function releaseService(server: Server, events: EventStream, db: DatabaseSync): Promise<void> {
  events.close();
  server.closeAllConnections();
  await new Promise<void>((resolve) => {
    server.close(() => {
      resolve();
    });
  });
  db.close();
}
