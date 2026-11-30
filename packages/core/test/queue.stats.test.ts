/*
 * Tests of Queue.stats (design §3.1 and §4). The property test runs random
 * operations on a real in-memory queue and checks every snapshot against counts
 * taken one job at a time with Queue.get, which never uses the aggregate query.
 */
import type { DatabaseSync } from "node:sqlite";

import fc from "fast-check";
import { afterEach, describe, expect, it } from "vitest";

import {
  InvalidJobError,
  ManualClock,
  mulberry32,
  openDatabase,
  Queue,
  type JobState,
  type Lease,
  type QueueOptions,
  type QueueStats,
  type StateCounts,
} from "../src/index.js";

const opened: DatabaseSync[] = [];

afterEach(() => {
  for (const db of opened.splice(0)) {
    db.close();
  }
});

const START = 1_000_000;
const LEASE_MS = 1_000;
const NUM_RUNS = 200;
const QUEUES = ["alpha", "beta"] as const;
const OWNERS = ["w0", "w1"] as const;
const JOB_STATES: readonly JobState[] = ["queued", "running", "succeeded", "dead"];

function setup(options: QueueOptions = {}): { queue: Queue; clock: ManualClock } {
  const db = openDatabase(":memory:");
  opened.push(db);
  const clock = new ManualClock(START);
  return {
    queue: new Queue(db, { clock, leaseMs: LEASE_MS, rng: mulberry32(7), ...options }),
    clock,
  };
}

function claimOrFail(queue: Queue, name: string, owner: string): Lease {
  const lease = queue.claim(name, owner);
  if (lease === null) {
    throw new Error(`expected a claimable job in queue ${name}`);
  }
  return lease;
}

function zeroCounts(): StateCounts {
  return { queued: 0, running: 0, succeeded: 0, dead: 0 };
}

describe("Queue.stats", () => {
  it("reports zero everywhere for an empty database", () => {
    const { queue } = setup();
    expect(queue.stats()).toEqual({
      byState: zeroCounts(),
      byQueue: [],
      stuck: 0,
      reclaimed: 0,
    });
  });

  it("counts jobs by state, and by state within each queue", () => {
    const { queue } = setup();
    queue.enqueue({ queue: "mail", payload: "a" });
    queue.enqueue({ queue: "mail", payload: "b" });
    queue.enqueue({ queue: "mail", payload: "c", maxAttempts: 1 });
    queue.enqueue({ queue: "billing", payload: "d" });

    const acked = claimOrFail(queue, "mail", "w0");
    queue.ack(acked);
    claimOrFail(queue, "mail", "w0");
    const doomed = claimOrFail(queue, "mail", "w0");
    expect(queue.fail(doomed, "boom")).toBe("dead");

    expect(queue.stats()).toEqual({
      byState: { queued: 1, running: 1, succeeded: 1, dead: 1 },
      byQueue: [
        { queue: "billing", counts: { queued: 1, running: 0, succeeded: 0, dead: 0 } },
        { queue: "mail", counts: { queued: 0, running: 1, succeeded: 1, dead: 1 } },
      ],
      stuck: 0,
      reclaimed: 0,
    });
  });

  it("sorts the per-queue entries by name whatever the insertion order", () => {
    const { queue } = setup();
    queue.enqueue({ queue: "zeta", payload: 1 });
    queue.enqueue({ queue: "alpha", payload: 2 });
    queue.enqueue({ queue: "mid", payload: 3 });
    expect(queue.stats().byQueue.map((entry) => entry.queue)).toEqual([
      "alpha",
      "mid",
      "zeta",
    ]);
  });

  it("keeps the dead count in byState after a dead job is retried", () => {
    const { queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1, maxAttempts: 1 });
    queue.fail(claimOrFail(queue, "mail", "w0"), "boom");
    expect(queue.stats().byState.dead).toBe(1);
    expect(queue.retryDead(job.id)).toBe(true);
    expect(queue.stats().byState).toEqual({ queued: 1, running: 0, succeeded: 0, dead: 0 });
  });

  it("counts a running job as stuck only once its lease has expired", () => {
    const { queue, clock } = setup();
    queue.enqueue({ queue: "mail", payload: 1 });
    claimOrFail(queue, "mail", "w0");

    clock.advance(LEASE_MS - 1);
    expect(queue.stats().stuck).toBe(0);
    clock.advance(1);
    expect(queue.stats().stuck).toBe(1);
  });

  it("does not count a job whose heartbeat kept the lease live", () => {
    const { queue, clock } = setup();
    queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w0");

    clock.advance(900);
    expect(queue.heartbeat(lease)).not.toBeNull();
    clock.advance(900);
    expect(queue.stats().stuck).toBe(0);
  });

  it("counts only the expired leases among several running jobs", () => {
    const { queue, clock } = setup();
    queue.enqueue({ queue: "mail", payload: 1 });
    queue.enqueue({ queue: "mail", payload: 2 });
    queue.enqueue({ queue: "billing", payload: 3 });
    claimOrFail(queue, "mail", "w0");
    clock.advance(600);
    claimOrFail(queue, "mail", "w1");
    claimOrFail(queue, "billing", "w0");

    clock.advance(400);
    const stats = queue.stats();
    expect(stats.byState.running).toBe(3);
    expect(stats.stuck).toBe(1);
  });

  it("does not reclaim stuck jobs, so they stay running until reclaimed", () => {
    const { queue, clock } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    claimOrFail(queue, "mail", "w0");
    clock.advance(LEASE_MS);

    expect(queue.stats().stuck).toBe(1);
    expect(queue.stats().stuck).toBe(1);
    expect(queue.get(job.id)?.state).toBe("running");

    expect(queue.reclaimExpired()).toBe(1);
    expect(queue.stats()).toMatchObject({
      byState: { queued: 1, running: 0 },
      stuck: 0,
    });
  });

  it("counts a reclaimed lease once, whether a claim or reclaimExpired takes it back", () => {
    const { queue, clock } = setup();
    queue.enqueue({ queue: "mail", payload: 1 });
    queue.enqueue({ queue: "mail", payload: 2 });
    claimOrFail(queue, "mail", "w0");
    clock.advance(LEASE_MS);
    expect(queue.stats().reclaimed).toBe(0);

    claimOrFail(queue, "mail", "w1");
    expect(queue.stats()).toMatchObject({ reclaimed: 1, stuck: 0 });

    clock.advance(LEASE_MS);
    expect(queue.reclaimExpired()).toBe(1);
    expect(queue.stats().reclaimed).toBe(2);
  });

  it("keeps counting reclaims of jobs that went dead, and of queues not claimed", () => {
    const { queue, clock } = setup();
    queue.enqueue({ queue: "mail", payload: 1, maxAttempts: 1 });
    queue.enqueue({ queue: "billing", payload: 2 });
    claimOrFail(queue, "mail", "w0");
    claimOrFail(queue, "billing", "w0");
    clock.advance(LEASE_MS);

    expect(queue.reclaimExpired("mail")).toBe(1);
    expect(queue.stats()).toMatchObject({
      byState: { queued: 0, running: 1, succeeded: 0, dead: 1 },
      reclaimed: 1,
    });
    expect(queue.reclaimExpired("billing")).toBe(1);
    expect(queue.stats().reclaimed).toBe(2);
  });

  it("does not count a stale lease that was acked or heartbeated in time", () => {
    const { queue, clock } = setup();
    queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w0");
    clock.advance(LEASE_MS - 1);
    queue.ack(lease);
    clock.advance(LEASE_MS);
    expect(queue.reclaimExpired()).toBe(0);
    expect(queue.stats().reclaimed).toBe(0);
  });

  it("uses the given time for expiry, and the clock when no time is given", () => {
    const { queue } = setup();
    queue.enqueue({ queue: "mail", payload: 1 });
    claimOrFail(queue, "mail", "w0");

    expect(queue.stats(START + LEASE_MS - 1).stuck).toBe(0);
    expect(queue.stats(START + LEASE_MS).stuck).toBe(1);
    expect(queue.stats().stuck).toBe(0);
    expect(queue.stats().reclaimed).toBe(0);
  });

  it("rejects a time that is not a safe integer", () => {
    const { queue } = setup();
    expect(() => queue.stats(1.5)).toThrow(InvalidJobError);
    expect(() => queue.stats(Number.NaN)).toThrow(InvalidJobError);
  });
});

type Action =
  | { kind: "enqueue"; queue: (typeof QUEUES)[number]; maxAttempts: number }
  | { kind: "claim"; queue: (typeof QUEUES)[number]; owner: (typeof OWNERS)[number] }
  | { kind: "ack"; pick: number }
  | { kind: "fail"; pick: number }
  | { kind: "heartbeat"; pick: number }
  | { kind: "retryDead"; pick: number }
  | { kind: "advance"; ms: number }
  | { kind: "reclaim" };

const actionArbitrary: fc.Arbitrary<Action> = fc.oneof(
  fc.record({
    kind: fc.constant("enqueue" as const),
    queue: fc.constantFrom(...QUEUES),
    maxAttempts: fc.integer({ min: 1, max: 3 }),
  }),
  fc.record({
    kind: fc.constant("claim" as const),
    queue: fc.constantFrom(...QUEUES),
    owner: fc.constantFrom(...OWNERS),
  }),
  fc.record({ kind: fc.constant("ack" as const), pick: fc.nat({ max: 50 }) }),
  fc.record({ kind: fc.constant("fail" as const), pick: fc.nat({ max: 50 }) }),
  fc.record({ kind: fc.constant("heartbeat" as const), pick: fc.nat({ max: 50 }) }),
  fc.record({ kind: fc.constant("retryDead" as const), pick: fc.nat({ max: 50 }) }),
  fc.record({ kind: fc.constant("advance" as const), ms: fc.integer({ min: 0, max: 1_500 }) }),
  fc.record({ kind: fc.constant("reclaim" as const) }),
);

/**
 * Returns the queue name of every running job whose lease has expired at `now`,
 * read one job at a time. Each of them is reclaimed by the next claim of its
 * queue or by the next reclaimExpired.
 */
function expiredRunningQueues(queue: Queue, ids: readonly number[], now: number): string[] {
  const names: string[] = [];
  for (const id of ids) {
    const job = queue.get(id);
    if (job?.state === "running" && job.leaseExpiresAt !== null && job.leaseExpiresAt <= now) {
      names.push(job.queue);
    }
  }
  return names;
}

/**
 * Counts the jobs one at a time with `get`, the same way a reader of the table
 * would, and returns what `stats` must report for them. `reclaimed` is the
 * number of reclaims the model has seen so far.
 */
function expectedStats(
  queue: Queue,
  ids: readonly number[],
  now: number,
  reclaimed: number,
): QueueStats {
  const byState = zeroCounts();
  const byName = new Map<string, StateCounts>();
  let stuck = 0;
  for (const id of ids) {
    const job = queue.get(id);
    if (job === null) {
      throw new Error(`job ${id} disappeared`);
    }
    byState[job.state] += 1;
    const counts = byName.get(job.queue) ?? zeroCounts();
    counts[job.state] += 1;
    byName.set(job.queue, counts);
    if (job.state === "running" && job.leaseExpiresAt !== null && job.leaseExpiresAt <= now) {
      stuck += 1;
    }
  }
  const byQueue = [...byName.entries()]
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
    .map(([name, counts]) => ({ queue: name, counts }));
  return { byState, byQueue, stuck, reclaimed };
}

describe("Queue.stats property", () => {
  it("agrees with a per-job count after every random operation", () => {
    fc.assert(
      fc.property(fc.array(actionArbitrary, { maxLength: 80 }), (actions) => {
        const { queue, clock } = setup({ maxAttempts: 2, backoff: { baseMs: 50, capMs: 400 } });
        const ids: number[] = [];
        const leases: Lease[] = [];
        let reclaimed = 0;
        const pick = <T>(items: readonly T[], index: number): T | undefined =>
          items.length === 0 ? undefined : items[index % items.length];

        for (const action of actions) {
          const expired = expiredRunningQueues(queue, ids, clock.now());
          switch (action.kind) {
            case "enqueue": {
              const { job } = queue.enqueue({
                queue: action.queue,
                payload: ids.length,
                maxAttempts: action.maxAttempts,
              });
              ids.push(job.id);
              break;
            }
            case "claim": {
              // A claim reclaims the expired leases of its queue before selecting.
              reclaimed += expired.filter((name) => name === action.queue).length;
              const lease = queue.claim(action.queue, action.owner);
              if (lease !== null) {
                leases.push(lease);
              }
              break;
            }
            case "ack": {
              const lease = pick(leases, action.pick);
              if (lease !== undefined) {
                queue.ack(lease);
              }
              break;
            }
            case "fail": {
              const lease = pick(leases, action.pick);
              if (lease !== undefined) {
                queue.fail(lease, "boom");
              }
              break;
            }
            case "heartbeat": {
              const lease = pick(leases, action.pick);
              if (lease !== undefined) {
                queue.heartbeat(lease);
              }
              break;
            }
            case "retryDead": {
              const id = pick(ids, action.pick);
              if (id !== undefined) {
                queue.retryDead(id);
              }
              break;
            }
            case "advance":
              clock.advance(action.ms);
              break;
            case "reclaim":
              reclaimed += expired.length;
              queue.reclaimExpired();
              break;
          }

          const now = clock.now();
          const stats = queue.stats();
          expect(stats).toEqual(expectedStats(queue, ids, now, reclaimed));
          const total = JOB_STATES.reduce((sum, state) => sum + stats.byState[state], 0);
          expect(total).toBe(ids.length);
          for (const state of JOB_STATES) {
            const perQueue = stats.byQueue.reduce((sum, entry) => sum + entry.counts[state], 0);
            expect(perQueue).toBe(stats.byState[state]);
          }
        }
      }),
      { numRuns: NUM_RUNS, seed: 20261130 },
    );
  });
});
