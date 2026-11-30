import { afterEach, describe, expect, it } from "vitest";
import fc from "fast-check";

import type { DatabaseSync } from "node:sqlite";

import { advanceSimulation, ManualScheduler } from "./support/simulation.js";
import {
  InvalidJobError,
  LeaseLostError,
  ManualClock,
  openDatabase,
  Queue,
  Worker,
  type Handler,
  type QueueOptions,
  type Scheduler,
  type WorkerOptions,
} from "../src/index.js";

const opened: DatabaseSync[] = [];

afterEach(() => {
  for (const db of opened.splice(0)) {
    db.close();
  }
});

const START = 1_000_000;

interface Simulation {
  readonly queue: Queue;
  readonly clock: ManualClock;
  worker(handler: Handler, options: Omit<WorkerOptions, "scheduler">): Worker;
  /** Moves time forward, firing each timer at its due instant on the way. */
  advance(ms: number): Promise<void>;
}

function simulate(options: QueueOptions = {}): Simulation {
  const db = openDatabase(":memory:");
  opened.push(db);
  const clock = new ManualClock(START);
  const scheduler = new ManualScheduler(clock);
  const queue = new Queue(db, {
    clock,
    leaseMs: 1_000,
    rng: () => 0,
    ...options,
  });
  return {
    queue,
    clock,
    worker: (handler, workerOptions) =>
      new Worker(queue, handler, { ...workerOptions, scheduler }),
    advance(ms) {
      return advanceSimulation(clock, scheduler, ms);
    },
  };
}

function gate(): { wait: Promise<void>; open: () => void } {
  let open: () => void = () => undefined;
  const wait = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { wait, open };
}

/** Scheduler decorator that counts the timers armed and not yet fired or cancelled. */
class ArmedTimerCounter implements Scheduler {
  readonly #inner: Scheduler;
  #armed = 0;

  constructor(inner: Scheduler) {
    this.#inner = inner;
  }

  get armed(): number {
    return this.#armed;
  }

  schedule(callback: () => void, delayMs: number): () => void {
    this.#armed += 1;
    let pending = true;
    const release = (): void => {
      if (pending) {
        pending = false;
        this.#armed -= 1;
      }
    };
    const cancel = this.#inner.schedule(() => {
      release();
      callback();
    }, delayMs);
    return () => {
      release();
      cancel();
    };
  }
}

function enqueueOne(queue: Queue, payload: number): number {
  return queue.enqueue({ queue: "mail", payload }).job.id;
}

function enqueueMany(queue: Queue, count: number): number[] {
  return Array.from(
    { length: count },
    (_, n) => queue.enqueue({ queue: "mail", payload: n }).job.id,
  );
}

function statesOf(queue: Queue, ids: number[]): (string | undefined)[] {
  return ids.map((id) => queue.get(id)?.state);
}

describe("Worker construction", () => {
  it.each([
    ["an empty id", { id: "", queue: "mail" }],
    ["an id with NUL", { id: "w\u0000", queue: "mail" }],
    ["an id longer than 128 characters", { id: "w".repeat(129), queue: "mail" }],
    ["an invalid queue name", { id: "w", queue: "Mail!" }],
  ])("rejects %s", (_label, options) => {
    const { queue } = simulate();
    expect(
      () => new Worker(queue, async () => undefined, { ...options, scheduler: new ManualScheduler(new ManualClock()) }),
    ).toThrow(InvalidJobError);
  });

  it.each([
    ["a zero concurrency", { concurrency: 0 }],
    ["a fractional poll interval", { pollMs: 1.5 }],
    ["a negative heartbeat interval", { heartbeatMs: -1 }],
    ["an unsafe integer", { concurrency: Number.MAX_SAFE_INTEGER + 1 }],
  ])("rejects %s", (_label, numeric) => {
    const { queue } = simulate();
    expect(
      () => new Worker(queue, async () => undefined, { id: "w", queue: "mail", ...numeric }),
    ).toThrow(InvalidJobError);
  });

  it("refuses to start twice, to restart after a stop, and to start after a kill", async () => {
    const sim = simulate();
    const worker = sim.worker(async () => undefined, { id: "w", queue: "mail" });
    worker.start();
    expect(() => worker.start()).toThrow(/cannot start/);
    await worker.stop();
    expect(() => worker.start()).toThrow(/cannot start/);

    const killed = sim.worker(async () => undefined, { id: "k", queue: "mail" });
    killed.kill();
    expect(() => killed.start()).toThrow(/cannot start/);
  });

  it("resolves stop() at once when the worker never started", async () => {
    const sim = simulate();
    await sim.worker(async () => undefined, { id: "w", queue: "mail" }).stop();
  });
});

describe("Worker processing", () => {
  it("processes every enqueued job and acknowledges each one", async () => {
    const sim = simulate();
    const ids = enqueueMany(sim.queue, 10);
    const seen: unknown[] = [];
    const worker = sim.worker(
      async (payload) => {
        seen.push(payload);
      },
      { id: "w1", queue: "mail", concurrency: 3 },
    );

    worker.start();
    await sim.advance(1_000);

    expect(statesOf(sim.queue, ids)).toEqual(Array<string>(10).fill("succeeded"));
    expect(seen).toEqual(Array.from({ length: 10 }, (_, n) => n));
    expect(worker.counters.acked).toBe(10);
  });

  it("passes the attempt number and an unaborted signal to the handler", async () => {
    const sim = simulate();
    enqueueOne(sim.queue, 0);
    const contexts: { attempt: number; aborted: boolean }[] = [];
    const worker = sim.worker(
      async (_payload, { attempt, signal }) => {
        contexts.push({ attempt, aborted: signal.aborted });
      },
      { id: "w", queue: "mail" },
    );

    worker.start();
    await sim.advance(0);

    expect(contexts).toEqual([{ attempt: 1, aborted: false }]);
  });

  it("fails a job whose handler throws and retries it after the backoff", async () => {
    const sim = simulate({ maxAttempts: 3 });
    const id = enqueueOne(sim.queue, 0);
    const worker = sim.worker(
      async (_payload, { attempt }) => {
        if (attempt === 1) {
          throw new Error("boom");
        }
      },
      { id: "w", queue: "mail" },
    );

    worker.start();
    await sim.advance(0);

    expect(sim.queue.get(id)).toMatchObject({
      state: "succeeded",
      attempts: 2,
      lastError: "boom",
    });
    expect(worker.counters).toMatchObject({ acked: 1, failed: 1 });
  });

  it("dead-letters a job once its attempts are exhausted", async () => {
    const sim = simulate({ maxAttempts: 2 });
    const id = enqueueOne(sim.queue, 0);
    const attempts: number[] = [];
    const worker = sim.worker(
      async (_payload, { attempt }) => {
        attempts.push(attempt);
        throw new Error("boom");
      },
      { id: "w", queue: "mail" },
    );

    worker.start();
    await sim.advance(0);

    expect(attempts).toEqual([1, 2]);
    expect(sim.queue.get(id)).toMatchObject({ state: "dead", attempts: 2, lastError: "boom" });
    expect(worker.counters).toMatchObject({ acked: 0, failed: 2 });
  });

  it("records non-Error rejections without crashing", async () => {
    const sim = simulate({ maxAttempts: 1 });
    const text = enqueueOne(sim.queue, 0);
    const object = enqueueOne(sim.queue, 1);
    const worker = sim.worker(
      async (payload) => {
        if (payload === 0) {
          throw "plain text";
        }
        throw Object.create(null);
      },
      { id: "w", queue: "mail" },
    );

    worker.start();
    await sim.advance(0);

    expect(sim.queue.get(text)?.lastError).toBe("plain text");
    expect(sim.queue.get(object)?.lastError).toBe("handler rejected with a non-error value");
    expect(worker.counters.failed).toBe(2);
  });

  it("never runs more handlers at once than the concurrency limit", async () => {
    const sim = simulate();
    enqueueMany(sim.queue, 12);
    let running = 0;
    let peak = 0;
    const releases: (() => void)[] = [];
    const worker = sim.worker(
      async () => {
        running += 1;
        peak = Math.max(peak, running);
        await new Promise<void>((resolve) => releases.push(resolve));
        running -= 1;
      },
      { id: "w", queue: "mail", concurrency: 3 },
    );

    worker.start();
    await sim.advance(0);
    expect(running).toBe(3);

    for (let next = releases.shift(); next !== undefined; next = releases.shift()) {
      next();
      await sim.advance(0);
    }

    expect(peak).toBe(3);
    expect(worker.counters.acked).toBe(12);
  });

  it("keeps claiming new work as soon as a slot frees up", async () => {
    const sim = simulate();
    const ids = enqueueMany(sim.queue, 2);
    const release = gate();
    const started: number[] = [];
    const worker = sim.worker(
      async (payload) => {
        started.push(payload as number);
        await release.wait;
      },
      { id: "w", queue: "mail", concurrency: 2 },
    );

    worker.start();
    await sim.advance(0);
    expect(started).toEqual([0, 1]);
    expect(statesOf(sim.queue, ids)).toEqual(["running", "running"]);

    release.open();
    await sim.advance(0);
    expect(worker.counters.acked).toBe(2);
  });
});

describe("Worker.stop", () => {
  it("waits for in-flight handlers and claims nothing new", async () => {
    const sim = simulate();
    const ids = enqueueMany(sim.queue, 3);
    const release = gate();
    const started: number[] = [];
    const worker = sim.worker(
      async (payload) => {
        started.push(payload as number);
        await release.wait;
      },
      { id: "w", queue: "mail", concurrency: 1, heartbeatMs: 300 },
    );

    worker.start();
    await sim.advance(0);
    expect(started).toEqual([0]);

    let stopped = false;
    const stopping = worker.stop().then(() => {
      stopped = true;
    });
    await sim.advance(5_000);
    expect(stopped).toBe(false);

    release.open();
    await stopping;
    expect(stopped).toBe(true);
    expect(worker.counters.acked).toBe(1);

    await sim.advance(10_000);
    expect(started).toEqual([0]);
    expect(statesOf(sim.queue, ids)).toEqual(["succeeded", "queued", "queued"]);
  });

  it("still fails an in-flight job whose handler rejects during the stop", async () => {
    const sim = simulate({ maxAttempts: 1 });
    const id = enqueueOne(sim.queue, 0);
    const release = gate();
    const worker = sim.worker(
      async () => {
        await release.wait;
        throw new Error("late failure");
      },
      { id: "w", queue: "mail" },
    );

    worker.start();
    await sim.advance(0);
    const stopping = worker.stop();
    release.open();
    await stopping;

    expect(sim.queue.get(id)).toMatchObject({ state: "dead", lastError: "late failure" });
  });
});

describe("Worker.kill", () => {
  it("abandons the lease so it expires, and another worker finishes the job", async () => {
    const sim = simulate({ leaseMs: 1_000 });
    const id = enqueueOne(sim.queue, 0);
    const hang = gate();
    let victimSignal: AbortSignal | undefined;
    const victim = sim.worker(
      async (_payload, { signal }) => {
        victimSignal = signal;
        await hang.wait;
      },
      { id: "victim", queue: "mail", heartbeatMs: 300 },
    );

    victim.start();
    await sim.advance(0);
    victim.kill();

    expect(victimSignal?.aborted).toBe(true);

    // Heartbeats at 300, 600 and 900 would have extended the lease if they still ran.
    await sim.advance(900);
    expect(sim.queue.get(id)?.state).toBe("running");

    const survivor = sim.worker(async () => undefined, {
      id: "survivor",
      queue: "mail",
      pollMs: 100,
    });
    survivor.start();
    await sim.advance(100);

    expect(sim.queue.get(id)).toMatchObject({ state: "succeeded", attempts: 2 });
    expect(survivor.counters.acked).toBe(1);

    hang.open();
    await sim.advance(0);
    expect(victim.counters).toMatchObject({ acked: 0, failed: 0, staleAcks: 0, staleFails: 0 });
    expect(sim.queue.get(id)?.state).toBe("succeeded");
  });

  it("forgets a hanging in-flight job and cancels its heartbeat after kill", async () => {
    const sim = simulate({ leaseMs: 1_000 });
    const id = enqueueOne(sim.queue, 0);
    const manual = new ManualScheduler(sim.clock);
    const timers = new ArmedTimerCounter(manual);
    let started = 0;
    const worker = new Worker(
      sim.queue,
      () => {
        started += 1;
        return new Promise<void>(() => undefined);
      },
      { id: "victim", queue: "mail", heartbeatMs: 300, scheduler: timers },
    );

    worker.start();
    await advanceSimulation(sim.clock, manual, 0);
    expect(started).toBe(1);
    expect(timers.armed).toBe(1);

    worker.kill();
    expect(timers.armed).toBe(0);

    await advanceSimulation(sim.clock, manual, 10_000);
    expect(started).toBe(1);
    expect(sim.queue.get(id)?.state).toBe("running");
    await worker.stop();
  });

  it("arms no heartbeat for a lease taken by a handler that kills the worker synchronously", async () => {
    const sim = simulate({ leaseMs: 1_000 });
    const id = enqueueOne(sim.queue, 0);
    const manual = new ManualScheduler(sim.clock);
    const timers = new ArmedTimerCounter(manual);
    let started = 0;
    const victim: Worker = new Worker(
      sim.queue,
      () => {
        started += 1;
        victim.kill();
        return new Promise<void>(() => undefined);
      },
      { id: "victim", queue: "mail", heartbeatMs: 300, scheduler: timers },
    );

    victim.start();
    await advanceSimulation(sim.clock, manual, 0);
    expect(started).toBe(1);
    expect(timers.armed).toBe(0);

    // A heartbeat at 300, 600 or 900 would have renewed the lease past its expiry.
    await advanceSimulation(sim.clock, manual, 10_000);
    expect(timers.armed).toBe(0);
    expect(sim.queue.get(id)?.state).toBe("running");

    const survivor = sim.worker(async () => undefined, { id: "survivor", queue: "mail" });
    survivor.start();
    await advanceSimulation(sim.clock, manual, 0);
    expect(sim.queue.get(id)).toMatchObject({ state: "succeeded", attempts: 2 });
  });

  it("claims nothing new after a handler kills the worker synchronously", async () => {
    const sim = simulate({ leaseMs: 1_000 });
    const ids = enqueueMany(sim.queue, 3);
    const manual = new ManualScheduler(sim.clock);
    const timers = new ArmedTimerCounter(manual);
    let started = 0;
    const victim: Worker = new Worker(
      sim.queue,
      () => {
        started += 1;
        victim.kill();
        return new Promise<void>(() => undefined);
      },
      { id: "victim", queue: "mail", heartbeatMs: 300, scheduler: timers },
    );

    victim.start();
    await advanceSimulation(sim.clock, manual, 0);
    expect(started).toBe(1);
    expect(timers.armed).toBe(0);
    expect(statesOf(sim.queue, ids)).toEqual(["running", "queued", "queued"]);
  });

  it("resolves stop() without waiting for a hanging handler", async () => {
    const sim = simulate();
    enqueueOne(sim.queue, 0);
    const worker = sim.worker(() => new Promise<void>(() => undefined), {
      id: "w",
      queue: "mail",
    });

    worker.start();
    await sim.advance(0);
    worker.kill();

    await worker.stop();
  });
});

describe("Worker heartbeats", () => {
  it("keeps the lease of a long job alive past its nominal expiry", async () => {
    const sim = simulate({ leaseMs: 1_000 });
    const id = enqueueOne(sim.queue, 0);
    const release = gate();
    let aborted = false;
    const worker = sim.worker(
      async (_payload, { signal }) => {
        signal.addEventListener("abort", () => {
          aborted = true;
        });
        await release.wait;
      },
      { id: "w", queue: "mail", heartbeatMs: 300 },
    );

    worker.start();
    await sim.advance(5_000);

    expect(aborted).toBe(false);
    expect(sim.queue.claim("mail", "other")).toBeNull();

    release.open();
    await sim.advance(0);
    expect(sim.queue.get(id)?.state).toBe("succeeded");
    expect(worker.counters.acked).toBe(1);
  });

  it("aborts the handler and discards its result when a heartbeat finds the lease lost", async () => {
    const sim = simulate({ leaseMs: 100 });
    const id = enqueueOne(sim.queue, 0);
    let reason: unknown;
    const worker = sim.worker(
      async (_payload, { attempt, signal }) => {
        if (attempt > 1) {
          return;
        }
        await new Promise<void>((resolve) => {
          signal.addEventListener("abort", () => {
            reason = signal.reason;
            resolve();
          });
        });
      },
      { id: "w", queue: "mail", heartbeatMs: 500 },
    );

    worker.start();
    // The first heartbeat fires at 500, after the lease expired at 100. The
    // worker then reclaims its own job and runs it again as attempt 2.
    await sim.advance(500);

    expect(reason).toBeInstanceOf(LeaseLostError);
    expect(worker.counters).toMatchObject({ leaseLost: 1, acked: 1, failed: 0 });
    expect(sim.queue.get(id)).toMatchObject({ state: "succeeded", attempts: 2 });
  });

  it("counts an ack rejected after the lease expired without a heartbeat", async () => {
    const sim = simulate({ leaseMs: 100 });
    const id = enqueueOne(sim.queue, 0);
    const release = gate();
    const worker = sim.worker(
      async () => {
        await release.wait;
      },
      { id: "w", queue: "mail", heartbeatMs: 10_000 },
    );

    worker.start();
    await sim.advance(200);
    expect(sim.queue.reclaimExpired()).toBe(1);

    release.open();
    await sim.advance(0);

    expect(worker.counters).toMatchObject({ staleAcks: 1, acked: 1 });
    expect(sim.queue.get(id)).toMatchObject({ state: "succeeded", attempts: 2 });
  });

  it("counts a fail rejected after the lease expired and does not treat it as fatal", async () => {
    const sim = simulate({ leaseMs: 100 });
    const id = enqueueOne(sim.queue, 0);
    const release = gate();
    const worker = sim.worker(
      async (_payload, { attempt }) => {
        if (attempt === 1) {
          await release.wait;
          throw new Error("too late");
        }
      },
      { id: "w", queue: "mail", heartbeatMs: 10_000 },
    );

    worker.start();
    await sim.advance(200);
    expect(sim.queue.reclaimExpired()).toBe(1);

    release.open();
    await sim.advance(0);

    expect(worker.counters).toMatchObject({ staleFails: 1, failed: 0, acked: 1 });
    expect(sim.queue.get(id)).toMatchObject({ state: "succeeded", attempts: 2 });
  });
});

describe("Worker with the system scheduler", () => {
  it("processes a job using real timers and stops cleanly", async () => {
    const db = openDatabase(":memory:");
    opened.push(db);
    const queue = new Queue(db);
    const { job } = queue.enqueue({ queue: "mail", payload: "hello" });
    const worker = new Worker(queue, async () => undefined, {
      id: "real",
      queue: "mail",
      pollMs: 5,
      heartbeatMs: 1_000,
    });

    worker.start();
    try {
      await eventually(() => queue.get(job.id)?.state === "succeeded");
    } finally {
      await worker.stop();
    }
    expect(worker.counters.acked).toBe(1);
  });
});

/** Polls `check` with real timers until it holds, or fails after about two seconds. */
async function eventually(check: () => boolean): Promise<void> {
  for (let attempt = 0; attempt < 400; attempt++) {
    if (check()) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  throw new Error("condition was not reached in time");
}

describe("Worker properties", () => {
  it("settles every job, never exceeds the concurrency limit and respects max attempts", async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 1, max: 8 }),
        fc.integer({ min: 1, max: 4 }),
        fc.array(fc.boolean(), { maxLength: 40 }),
        async (jobCount, concurrency, outcomes) => {
          const sim = simulate({ maxAttempts: 3 });
          const ids = enqueueMany(sim.queue, jobCount);
          let running = 0;
          let peak = 0;
          let calls = 0;
          const worker = sim.worker(
            async () => {
              const succeeds = outcomes[calls] ?? true;
              calls += 1;
              running += 1;
              peak = Math.max(peak, running);
              // Yield a few microtasks so that handlers overlap.
              for (let tick = 0; tick < 3; tick++) {
                await Promise.resolve();
              }
              running -= 1;
              if (!succeeds) {
                throw new Error("planned failure");
              }
            },
            { id: "w", queue: "mail", concurrency },
          );

          worker.start();
          for (let step = 0; step < 200; step++) {
            await sim.advance(1_000);
            if (statesOf(sim.queue, ids).every((state) => state !== "queued" && state !== "running")) {
              break;
            }
          }

          const states = statesOf(sim.queue, ids);
          expect(states.every((state) => state === "succeeded" || state === "dead")).toBe(true);
          expect(peak).toBeLessThanOrEqual(concurrency);
          expect(worker.counters.acked + worker.counters.failed).toBe(calls);
          expect(worker.counters.acked).toBe(states.filter((state) => state === "succeeded").length);
          for (const id of ids) {
            expect(sim.queue.get(id)?.attempts).toBeLessThanOrEqual(3);
          }
          await worker.stop();
        },
      ),
      { numRuns: 100 },
    );
  });
});
