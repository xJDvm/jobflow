import type { DatabaseSync } from "node:sqlite";

import { afterEach, describe, expect, it } from "vitest";
import fc from "fast-check";

import { Metrics, mulberry32, openDatabase, Queue } from "@jobflow/core";

import { DEMO_QUEUE, DemoPool, drawOutcome, type DemoPoolOptions } from "../src/demo.js";

import { SimulatedTime } from "./support/simulated-time.js";

const databases: DatabaseSync[] = [];

afterEach(() => {
  for (const db of databases.splice(0)) {
    if (db.isOpen) {
      db.close();
    }
  }
});

/** A pool over a fresh in-memory queue on a simulated timeline. */
interface Rig {
  readonly time: SimulatedTime;
  readonly db: DatabaseSync;
  readonly queue: Queue;
  readonly metrics: Metrics;
  readonly pool: DemoPool;
}

/** Builds a rig. Defaults: one worker, 100 ms jobs that never fail. */
function rig(overrides: Partial<DemoPoolOptions> = {}): Rig {
  const time = new SimulatedTime();
  const db = openDatabase(":memory:");
  databases.push(db);
  const queue = new Queue(db, { clock: time });
  const metrics = new Metrics({ windowMs: 10_000 });
  const pool = new DemoPool({
    queue,
    metrics,
    clock: time,
    scheduler: time,
    workers: 1,
    minLatencyMs: 100,
    maxLatencyMs: 100,
    failureRate: 0,
    pollMs: 50,
    ...overrides,
  });
  return { time, db, queue, metrics, pool };
}

/** Number of queued demo jobs. */
function queuedDemoJobs(queue: Queue): number {
  return (
    queue.stats().byQueue.find((entry) => entry.queue === DEMO_QUEUE)?.counts.queued ?? 0
  );
}

describe("drawOutcome", () => {
  it("keeps the latency inside its bounds and never fails when the rate is zero", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 0, max: 0xffff_ffff }),
        fc.integer({ min: 0, max: 5_000 }),
        fc.integer({ min: 0, max: 5_000 }),
        (seed, a, b) => {
          const minLatencyMs = Math.min(a, b);
          const maxLatencyMs = Math.max(a, b);
          const rng = mulberry32(seed);
          for (let i = 0; i < 50; i += 1) {
            const outcome = drawOutcome(rng, { minLatencyMs, maxLatencyMs, failureRate: 0 });
            expect(Number.isInteger(outcome.latencyMs)).toBe(true);
            expect(outcome.latencyMs).toBeGreaterThanOrEqual(minLatencyMs);
            expect(outcome.latencyMs).toBeLessThanOrEqual(maxLatencyMs);
            expect(outcome.fails).toBe(false);
          }
        },
      ),
    );
  });

  it("always fails when the rate is close to one", () => {
    const rng = mulberry32(7);
    for (let i = 0; i < 1_000; i += 1) {
      expect(
        drawOutcome(rng, { minLatencyMs: 0, maxLatencyMs: 0, failureRate: 0.999_999 }).fails,
      ).toBe(true);
    }
  });

  it("is reproducible: the same seed gives the same sequence", () => {
    fc.assert(
      fc.property(fc.integer({ min: 0, max: 0xffff_ffff }), (seed) => {
        const settings = { minLatencyMs: 10, maxLatencyMs: 900, failureRate: 0.3 };
        const first = mulberry32(seed);
        const second = mulberry32(seed);
        for (let i = 0; i < 20; i += 1) {
          expect(drawOutcome(first, settings)).toEqual(drawOutcome(second, settings));
        }
      }),
    );
  });
});

describe("DemoPool options", () => {
  it.each<[string, Partial<DemoPoolOptions>]>([
    ["zero workers", { workers: 0 }],
    ["too many workers", { workers: 17 }],
    ["a fractional worker count", { workers: 1.5 }],
    ["a negative seed", { seed: -1 }],
    ["a seed above 32 bits", { seed: 2 ** 32 }],
    ["a minimum latency above the maximum", { minLatencyMs: 200, maxLatencyMs: 100 }],
    ["a negative latency", { minLatencyMs: -1 }],
    ["a failure rate of one", { failureRate: 1 }],
    ["a negative failure rate", { failureRate: -0.1 }],
    ["a NaN failure rate", { failureRate: Number.NaN }],
    ["a zero queue limit", { maxQueued: 0 }],
    ["a queue limit above 1000", { maxQueued: 1001 }],
    ["a zero producer interval", { produceIntervalMs: 0 }],
    ["a lease below 3 ms", { leaseMs: 2 }],
    ["a zero poll interval", { pollMs: 0 }],
  ])("rejects %s", (_label, overrides) => {
    expect(() => rig(overrides)).toThrow(RangeError);
  });

  it("accepts the defaults", () => {
    const time = new SimulatedTime();
    const db = openDatabase(":memory:");
    databases.push(db);
    const queue = new Queue(db, { clock: time });
    const metrics = new Metrics({ windowMs: 10_000 });
    expect(() => new DemoPool({ queue, metrics, clock: time })).not.toThrow();
  });
});

describe("DemoPool producer", () => {
  it("never leaves more demo jobs queued than maxQueued", async () => {
    const { time, queue, pool } = rig({ maxQueued: 7 });
    pool.start();
    pool.kill(1);
    await time.advance(5_000);
    expect(queuedDemoJobs(queue)).toBe(7);
    await time.advance(5_000);
    expect(queuedDemoJobs(queue)).toBe(7);
  });

  it("stops producing after stop()", async () => {
    const { time, queue, pool } = rig({ maxQueued: 50 });
    pool.start();
    await pool.stop();
    await time.advance(5_000);
    expect(queuedDemoJobs(queue)).toBe(0);
  });
});

describe("DemoPool kill and restart", () => {
  it("marks the worker dead and returns its abandoned job to the queue", async () => {
    const { time, queue, pool } = rig({ minLatencyMs: 60_000, maxLatencyMs: 60_000 });
    pool.start();
    await time.advance(1_000);
    expect(queue.stats().byState.running).toBe(1);

    expect(pool.kill(1)).toEqual({ id: 1, owner: "demo-1", state: "dead" });
    expect(pool.workers()[0]?.state).toBe("dead");

    // The lease was taken before the kill, so expiry and the reaper tick at
    // 40 000 ms (leaseMs / 3 multiples) return the job to the queue.
    await time.advance(45_000);
    const job = queue.get(1);
    expect(job?.state).toBe("queued");
    expect(job?.leaseOwner).toBeNull();
    expect(queue.stats().byState.running).toBe(0);
  });

  it("reports unknown slots and repeated kills as rejections", () => {
    const { pool } = rig({ workers: 2 });
    pool.start();
    expect(pool.kill(3)).toBe("unknown");
    expect(pool.kill(0)).toBe("unknown");
    expect(pool.kill(1)).toMatchObject({ state: "dead" });
    expect(pool.kill(1)).toBe("conflict");
  });

  it("restarts a killed slot and rejects a restart of a running one", async () => {
    const { time, pool } = rig();
    pool.start();
    expect(pool.restart(1)).toBe("conflict");
    pool.kill(1);
    expect(pool.restart(1)).toEqual({ id: 1, owner: "demo-1", state: "running" });
    expect(pool.workers()[0]?.state).toBe("running");
    await time.advance(1_000);
    expect(pool.restart(9)).toBe("unknown");
  });

  it("rejects kill and restart once the pool has stopped", async () => {
    const { pool } = rig();
    pool.start();
    await pool.stop();
    expect(pool.kill(1)).toBe("conflict");
    expect(pool.restart(1)).toBe("conflict");
  });
});

describe("DemoPool lifecycle", () => {
  it("cancels every timer when stopped with no job in flight", async () => {
    const { time, pool } = rig();
    pool.start();
    await pool.stop();
    expect(time.pendingCount()).toBe(0);
  });

  it("cannot be started twice", async () => {
    const { pool } = rig();
    pool.start();
    expect(() => {
      pool.start();
    }).toThrow(Error);
    await pool.stop();
    expect(() => {
      pool.start();
    }).toThrow(Error);
  });

  it("reports background failures and keeps producing", async () => {
    const errors: unknown[] = [];
    const { time, db, pool } = rig({
      onError: (error) => {
        errors.push(error);
      },
    });
    pool.start();
    db.close();
    await time.advance(1_000);
    expect(errors.length).toBeGreaterThan(0);
  });
});

describe("DemoPool completions", () => {
  it("records every succeeded job once in the metrics, even with failures", async () => {
    await fc.assert(
      fc.asyncProperty(fc.integer({ min: 0, max: 0xffff_ffff }), async (seed) => {
        const { time, queue, metrics, pool, db } = rig({
          workers: 2,
          seed,
          minLatencyMs: 50,
          maxLatencyMs: 400,
          failureRate: 0.3,
        });
        pool.start();
        await time.advance(5_000);
        const succeeded = queue.stats().byState.succeeded;
        expect(succeeded).toBeGreaterThan(0);
        expect(Math.round(metrics.throughputPerSec(time.now()) * 10)).toBe(succeeded);
        db.close();
      }),
      { numRuns: 10 },
    );
  });

  it("records the enqueue-to-ack latency, never below the simulated latency", async () => {
    const { time, metrics, pool } = rig({ minLatencyMs: 100, maxLatencyMs: 100 });
    pool.start();
    await time.advance(2_000);
    const fastest = metrics.percentile(0, time.now());
    expect(fastest).not.toBeNull();
    expect(fastest).toBeGreaterThanOrEqual(100);
  });
});
