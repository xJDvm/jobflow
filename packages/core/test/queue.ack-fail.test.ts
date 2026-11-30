import { afterEach, describe, expect, it } from "vitest";
import fc from "fast-check";
import type { DatabaseSync } from "node:sqlite";

import {
  backoffDelay,
  InvalidJobError,
  ManualClock,
  mulberry32,
  openDatabase,
  Queue,
  type BackoffPolicy,
  type FailOutcome,
  type Lease,
  type QueueOptions,
} from "../src/index.js";

const opened: DatabaseSync[] = [];

afterEach(() => {
  for (const db of opened.splice(0)) {
    db.close();
  }
});

function setup(options: QueueOptions = {}): {
  db: DatabaseSync;
  queue: Queue;
  clock: ManualClock;
} {
  const db = openDatabase(":memory:");
  opened.push(db);
  const clock = new ManualClock(1_000_000);
  return { db, queue: new Queue(db, { clock, ...options }), clock };
}

function claimOrFail(queue: Queue, name: string, owner: string): Lease {
  const lease = queue.claim(name, owner);
  if (lease === null) {
    throw new Error(`expected a claimable job in queue ${name}`);
  }
  return lease;
}

/**
 * Puts a leased job back into `queued`, as an expired lease would be. The
 * reaper that does this for real lands in a later commit, so the tests model it
 * directly. The fencing token is left untouched, as the reaper will do.
 */
function requeue(db: DatabaseSync, jobId: number): void {
  db.prepare("UPDATE jobs SET state = 'queued' WHERE id = ?").run(jobId);
}

/** Any Unicode scalar value: code points outside the surrogate range. */
const scalarValue = fc
  .integer({ min: 0, max: 0x10ffff })
  .filter((codePoint) => codePoint < 0xd800 || codePoint > 0xdfff);

function fromCodePoints(codePoints: number[]): string {
  return String.fromCodePoint(...codePoints);
}

function eventTypes(db: DatabaseSync, jobId: number): string[] {
  const rows = db
    .prepare("SELECT type FROM job_events WHERE job_id = ? ORDER BY id")
    .all(jobId);
  return rows.map((row) => String(row.type));
}

function eventRows(
  db: DatabaseSync,
  jobId: number,
  type: string,
): Record<string, unknown>[] {
  return db
    .prepare(
      "SELECT worker, token, at, detail FROM job_events WHERE job_id = ? AND type = ? ORDER BY id",
    )
    .all(jobId, type);
}

describe("Queue.ack", () => {
  it("returns true and marks the leased job succeeded", () => {
    const { queue, clock } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w1");
    clock.advance(500);

    expect(queue.ack(lease)).toBe(true);
    expect(queue.get(job.id)).toMatchObject({
      state: "succeeded",
      leaseExpiresAt: null,
      finishedAt: 1_000_500,
      updatedAt: 1_000_500,
    });
  });

  it("records one acked event with the worker and token", () => {
    const { db, queue, clock } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w1");
    clock.advance(9);
    queue.ack(lease);

    expect(eventRows(db, job.id, "acked")).toEqual([
      { worker: "w1", token: lease.token, at: 1_000_009, detail: null },
    ]);
    expect(eventTypes(db, job.id)).toEqual(["enqueued", "claimed", "acked"]);
  });

  it("returns false and changes nothing when the token is stale", () => {
    const { db, queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    const first = claimOrFail(queue, "mail", "w1");
    requeue(db, job.id);
    const second = claimOrFail(queue, "mail", "w2");

    expect(queue.ack(first)).toBe(false);
    expect(queue.get(job.id)).toMatchObject({
      state: "running",
      leaseOwner: "w2",
      leaseToken: second.token,
    });
    expect(eventTypes(db, job.id)).not.toContain("acked");

    expect(queue.ack(second)).toBe(true);
    expect(queue.get(job.id)?.state).toBe("succeeded");
  });

  it("returns false for an expired lease that no one has reclaimed yet, and changes nothing", () => {
    const { db, queue, clock } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w1");
    clock.set(lease.expiresAt);
    const before = queue.get(job.id);

    expect(queue.ack(lease)).toBe(false);
    expect(queue.get(job.id)).toEqual(before);
    expect(eventTypes(db, job.id)).not.toContain("acked");
  });

  it("still accepts an ack in the last millisecond before the lease expires", () => {
    const { queue, clock } = setup();
    queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w1");
    clock.set(lease.expiresAt - 1);

    expect(queue.ack(lease)).toBe(true);
  });

  it("returns false for a job that was never claimed", () => {
    const { db, queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });

    expect(queue.ack({ jobId: job.id, token: 1 })).toBe(false);
    expect(queue.get(job.id)?.state).toBe("queued");
    expect(eventTypes(db, job.id)).toEqual(["enqueued"]);
  });

  it("returns false for an unknown job id", () => {
    const { queue } = setup();
    expect(queue.ack({ jobId: 999, token: 1 })).toBe(false);
  });

  it("returns false on a second ack of the same lease and records only one event", () => {
    const { db, queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w");

    expect(queue.ack(lease)).toBe(true);
    expect(queue.ack(lease)).toBe(false);
    expect(eventRows(db, job.id, "acked")).toHaveLength(1);
  });

  it("rejects every token except the current one, for any number of re-claims", () => {
    fc.assert(
      fc.property(fc.integer({ min: 1, max: 6 }), (rounds) => {
        const { db, queue } = setup();
        const { job } = queue.enqueue({
          queue: "mail",
          payload: 1,
          maxAttempts: 10,
        });
        const stale: Lease[] = [];
        for (let round = 1; round < rounds; round += 1) {
          stale.push(claimOrFail(queue, "mail", "w"));
          requeue(db, job.id);
        }
        const current = claimOrFail(queue, "mail", "w");
        for (const lease of stale) {
          expect(queue.ack(lease)).toBe(false);
        }
        expect(queue.ack(current)).toBe(true);
      }),
      { numRuns: 100 },
    );
  });
});

describe("Queue.fail with retries", () => {
  it("reschedules run_at inside the backoff bounds using the injected seeded rng", () => {
    const policy: BackoffPolicy = { baseMs: 1_000, capMs: 60_000 };
    const { queue, clock } = setup({ rng: mulberry32(42), backoff: policy });
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w");

    expect(queue.fail(lease, "boom")).toBe("retry");

    const delay = backoffDelay(1, policy, mulberry32(42));
    expect(delay).toBeGreaterThanOrEqual(0);
    expect(delay).toBeLessThanOrEqual(1_000);
    expect(queue.get(job.id)).toMatchObject({
      state: "queued",
      attempts: 1,
      runAt: clock.now() + delay,
      leaseExpiresAt: null,
      finishedAt: null,
      lastError: "boom",
    });
  });

  it("keeps every retry delay within min(cap, base * 2^(attempt-1)) for any seed", () => {
    const policy: BackoffPolicy = { baseMs: 250, capMs: 4_000 };
    fc.assert(
      fc.property(fc.nat(), (seed) => {
        const { queue, clock } = setup({
          rng: mulberry32(seed),
          backoff: policy,
          maxAttempts: 6,
        });
        const { job } = queue.enqueue({ queue: "mail", payload: 1 });
        for (let attempt = 1; attempt <= 5; attempt += 1) {
          clock.advance(policy.capMs);
          const lease = claimOrFail(queue, "mail", "w");
          const failedAt = clock.now();
          expect(queue.fail(lease, "boom")).toBe("retry");
          const ceiling = Math.min(
            policy.capMs,
            policy.baseMs * 2 ** (attempt - 1),
          );
          const runAt = queue.get(job.id)?.runAt ?? Number.NaN;
          expect(runAt - failedAt).toBeGreaterThanOrEqual(0);
          expect(runAt - failedAt).toBeLessThanOrEqual(ceiling);
        }
      }),
      { numRuns: 100 },
    );
  });

  it("does not make a retried job claimable before its run_at", () => {
    // With rng close to 1 the full-jitter delay is the ceiling: min(500, 500) = 500.
    const { queue, clock } = setup({
      rng: () => 0.999,
      backoff: { baseMs: 500, capMs: 500 },
    });
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    queue.fail(claimOrFail(queue, "mail", "w"), "boom");

    expect(queue.get(job.id)?.runAt).toBe(clock.now() + 500);
    clock.advance(499);
    expect(queue.claim("mail", "w")).toBeNull();
    clock.advance(1);
    expect(claimOrFail(queue, "mail", "w").attempt).toBe(2);
  });

  it("records a failed event carrying the stored error", () => {
    const { db, queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    queue.fail(claimOrFail(queue, "mail", "w1"), "connection reset");

    expect(eventRows(db, job.id, "failed")).toEqual([
      { worker: "w1", token: 1, at: 1_000_000, detail: "connection reset" },
    ]);
    expect(eventTypes(db, job.id)).not.toContain("dead");
  });
});

describe("Queue.fail dead-letter queue", () => {
  it("moves the job to dead once maxAttempts is reached and lists it", () => {
    const { db, queue, clock } = setup({
      rng: () => 0,
      backoff: { baseMs: 10, capMs: 10 },
    });
    const { job } = queue.enqueue({
      queue: "mail",
      payload: { to: "x" },
      maxAttempts: 3,
    });

    const outcomes: FailOutcome[] = [];
    for (let round = 0; round < 3; round += 1) {
      clock.advance(10);
      outcomes.push(
        queue.fail(claimOrFail(queue, "mail", "w"), `failure ${round + 1}`),
      );
    }

    expect(outcomes).toEqual(["retry", "retry", "dead"]);
    expect(queue.get(job.id)).toMatchObject({
      state: "dead",
      attempts: 3,
      maxAttempts: 3,
      lastError: "failure 3",
      finishedAt: clock.now(),
      leaseExpiresAt: null,
    });
    expect(eventTypes(db, job.id)).toEqual([
      "enqueued",
      "claimed",
      "failed",
      "claimed",
      "failed",
      "claimed",
      "failed",
      "dead",
    ]);
    expect(queue.listDead("mail").map((dead) => dead.id)).toEqual([job.id]);
    clock.advance(1_000_000);
    expect(queue.claim("mail", "w")).toBeNull();
  });

  it("sends a job to dead on its first failure when maxAttempts is 1", () => {
    const { queue } = setup();
    const { job } = queue.enqueue({
      queue: "mail",
      payload: 1,
      maxAttempts: 1,
    });

    expect(queue.fail(claimOrFail(queue, "mail", "w"), "boom")).toBe("dead");
    expect(queue.get(job.id)?.state).toBe("dead");
  });

  it("records dead after failed, both in one transaction", () => {
    const { db, queue } = setup();
    const { job } = queue.enqueue({
      queue: "mail",
      payload: 1,
      maxAttempts: 1,
    });
    queue.fail(claimOrFail(queue, "mail", "w"), "boom");

    expect(eventTypes(db, job.id)).toEqual([
      "enqueued",
      "claimed",
      "failed",
      "dead",
    ]);
  });
});

describe("Queue.fail stale leases", () => {
  it("returns stale for an expired lease that no one has reclaimed yet, and changes nothing", () => {
    const { db, queue, clock } = setup({ rng: () => 0 });
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w1");
    clock.set(lease.expiresAt + 1);
    const before = queue.get(job.id);

    expect(queue.fail(lease, "late failure")).toBe("stale");
    expect(queue.get(job.id)).toEqual(before);
    expect(eventTypes(db, job.id)).not.toContain("failed");
  });

  it("returns stale and changes nothing when the token is old", () => {
    const { db, queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    const first = claimOrFail(queue, "mail", "w1");
    requeue(db, job.id);
    const second = claimOrFail(queue, "mail", "w2");
    const before = queue.get(job.id);
    const eventsBefore = eventTypes(db, job.id);

    expect(queue.fail(first, "late failure")).toBe("stale");
    expect(queue.get(job.id)).toEqual(before);
    expect(eventTypes(db, job.id)).toEqual(eventsBefore);

    expect(queue.fail(second, "real failure")).toBe("retry");
  });

  it("returns stale for a job that is not running and for an unknown id", () => {
    const { db, queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });

    expect(queue.fail({ jobId: job.id, token: 1 }, "boom")).toBe("stale");
    expect(queue.fail({ jobId: 404, token: 1 }, "boom")).toBe("stale");
    expect(queue.get(job.id)?.state).toBe("queued");
    expect(eventTypes(db, job.id)).toEqual(["enqueued"]);
  });

  it("returns stale for a dead job and does not record a second dead event", () => {
    const { db, queue } = setup();
    const { job } = queue.enqueue({
      queue: "mail",
      payload: 1,
      maxAttempts: 1,
    });
    const lease = claimOrFail(queue, "mail", "w");
    expect(queue.fail(lease, "boom")).toBe("dead");

    expect(queue.fail(lease, "again")).toBe("stale");
    expect(
      eventTypes(db, job.id).filter((type) => type === "dead"),
    ).toHaveLength(1);
  });
});

describe("Queue.fail error text", () => {
  it("keeps a short message unchanged", () => {
    const { queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    queue.fail(claimOrFail(queue, "mail", "w"), "timeout after 30s");
    expect(queue.get(job.id)?.lastError).toBe("timeout after 30s");
  });

  it("truncates last_error to 1024 bytes without splitting a three-byte character", () => {
    const { queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    queue.fail(claimOrFail(queue, "mail", "w"), "€".repeat(1_000));

    const stored = queue.get(job.id)?.lastError ?? "";
    expect(stored).toBe("€".repeat(341));
    expect(Buffer.byteLength(stored, "utf8")).toBe(1_023);
  });

  it("keeps exactly 1024 bytes when four-byte characters fill the limit", () => {
    const { queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    queue.fail(claimOrFail(queue, "mail", "w"), "\u{1F600}".repeat(300));

    expect(queue.get(job.id)?.lastError).toBe("\u{1F600}".repeat(256));
  });

  it("never stores more than 1024 bytes and always stops at a code point boundary", () => {
    fc.assert(
      fc.property(
        fc.array(scalarValue, { maxLength: 2_000 }).map(fromCodePoints),
        (message) => {
          const { queue } = setup();
          const { job } = queue.enqueue({ queue: "mail", payload: 1 });
          queue.fail(claimOrFail(queue, "mail", "w"), message);

          const expected = message.replaceAll("\u0000", "�");
          const stored = queue.get(job.id)?.lastError ?? "";
          expect(Buffer.byteLength(stored, "utf8")).toBeLessThanOrEqual(1_024);
          expect(expected.startsWith(stored)).toBe(true);
          if (stored.length < expected.length) {
            const next = [...expected.slice(stored.length)][0] ?? "";
            expect(Buffer.byteLength(stored + next, "utf8")).toBeGreaterThan(
              1_024,
            );
          }
        },
      ),
      { numRuns: 200 },
    );
  });

  it("stores NUL characters as U+FFFD so the rest of the message is kept", () => {
    const { queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    queue.fail(claimOrFail(queue, "mail", "w"), "before\u0000after");

    expect(queue.get(job.id)?.lastError).toBe("before�after");
  });

  it("accepts a message of exactly 64 KiB and stores its first 1 KiB", () => {
    const { queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    queue.fail(claimOrFail(queue, "mail", "w"), "a".repeat(64 * 1024));

    expect(queue.get(job.id)?.lastError).toBe("a".repeat(1_024));
  });

  it("measures the 64 KiB limit in UTF-8 bytes", () => {
    const { queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w");

    expect(() => queue.fail(lease, "€".repeat(21_846))).toThrow(
      InvalidJobError,
    );
    expect(queue.fail(lease, "€".repeat(21_845))).toBe("retry");
    expect(queue.get(job.id)?.lastError).toBe("€".repeat(341));
  });

  it("rejects a message over 64 KiB without changing the job", () => {
    const { db, queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w");
    const eventsBefore = eventTypes(db, job.id);

    expect(() => queue.fail(lease, "a".repeat(64 * 1024 + 1))).toThrow(
      InvalidJobError,
    );
    expect(queue.get(job.id)).toMatchObject({
      state: "running",
      lastError: null,
    });
    expect(eventTypes(db, job.id)).toEqual(eventsBefore);
  });

  it.each<unknown>([42, null, undefined, { message: "x" }])(
    "rejects a non-string error %j",
    (error) => {
      const { queue } = setup();
      queue.enqueue({ queue: "mail", payload: 1 });
      const lease = claimOrFail(queue, "mail", "w");

      expect(() => queue.fail(lease, error as string)).toThrow(InvalidJobError);
      expect(queue.get(lease.jobId)?.state).toBe("running");
    },
  );
});

describe("Queue.retryDead", () => {
  it("returns a dead job to queued with attempts 0 and no lease", () => {
    const { db, queue, clock } = setup();
    const { job } = queue.enqueue({
      queue: "mail",
      payload: 1,
      maxAttempts: 1,
    });
    queue.fail(claimOrFail(queue, "mail", "w"), "boom");
    clock.advance(5_000);

    expect(queue.retryDead(job.id)).toBe(true);
    expect(queue.get(job.id)).toMatchObject({
      state: "queued",
      attempts: 0,
      runAt: clock.now(),
      leaseOwner: null,
      leaseExpiresAt: null,
      finishedAt: null,
    });
    expect(eventTypes(db, job.id).at(-1)).toBe("retried");
    expect(queue.listDead()).toEqual([]);
  });

  it("makes the job claimable again, with a fresh attempt and a higher token", () => {
    const { queue } = setup();
    const { job } = queue.enqueue({
      queue: "mail",
      payload: { n: 1 },
      maxAttempts: 1,
    });
    const first = claimOrFail(queue, "mail", "w1");
    queue.fail(first, "boom");
    queue.retryDead(job.id);

    const again = claimOrFail(queue, "mail", "w2");
    expect(again).toMatchObject({
      jobId: job.id,
      attempt: 1,
      owner: "w2",
      payload: { n: 1 },
    });
    expect(again.token).toBeGreaterThan(first.token);
    expect(queue.ack(first)).toBe(false);
    expect(queue.ack(again)).toBe(true);
  });

  it("returns false for jobs that are not dead and for unknown ids, without events", () => {
    const { db, queue } = setup();
    const running = queue.enqueue({ queue: "mail", payload: 1 }).job;
    claimOrFail(queue, "mail", "w");
    const done = queue.enqueue({ queue: "mail", payload: 2, priority: 10 }).job;
    queue.ack(claimOrFail(queue, "mail", "w"));
    const queued = queue.enqueue({ queue: "mail", payload: 3 }).job;

    expect(queue.retryDead(queued.id)).toBe(false);
    expect(queue.retryDead(running.id)).toBe(false);
    expect(queue.retryDead(done.id)).toBe(false);
    expect(queue.retryDead(12_345)).toBe(false);
    expect(eventTypes(db, queued.id)).toEqual(["enqueued"]);
    expect(eventTypes(db, done.id)).not.toContain("retried");
  });
});

describe("Queue.listDead", () => {
  function killJob(
    queue: Queue,
    queueName: string,
    payload: unknown,
    maxAttempts = 1,
  ): number {
    const { job } = queue.enqueue({ queue: queueName, payload, maxAttempts });
    queue.fail(claimOrFail(queue, queueName, "w"), "boom");
    return job.id;
  }

  it("returns an empty list when nothing is dead", () => {
    const { queue } = setup();
    expect(queue.listDead()).toEqual([]);
  });

  it("lists dead jobs of all queues, most recently dead first", () => {
    const { queue, clock } = setup();
    const first = killJob(queue, "mail", 1);
    clock.advance(10);
    const second = killJob(queue, "sms", 2);
    queue.enqueue({ queue: "mail", payload: "alive" });

    expect(queue.listDead().map((job) => job.id)).toEqual([second, first]);
  });

  it("filters by queue name", () => {
    const { queue } = setup();
    const mail = killJob(queue, "mail", 1);
    killJob(queue, "sms", 2);

    expect(queue.listDead("mail").map((job) => job.id)).toEqual([mail]);
    expect(queue.listDead("push")).toEqual([]);
  });

  it("returns at most 50 jobs by default and honours an explicit limit", () => {
    const { queue } = setup();
    for (let i = 0; i < 55; i += 1) {
      killJob(queue, "mail", i);
    }
    expect(queue.listDead()).toHaveLength(50);
    expect(queue.listDead("mail", 3)).toHaveLength(3);
  });

  it.each([1, 200])("accepts the limit boundary %i", (limit) => {
    const { queue } = setup();
    killJob(queue, "mail", 1);
    expect(queue.listDead(undefined, limit)).toHaveLength(1);
  });

  it.each([0, -1, 201, 1.5, Number.NaN, Number.MAX_SAFE_INTEGER + 1])(
    "rejects the limit %p",
    (limit) => {
      const { queue } = setup();
      expect(() => queue.listDead(undefined, limit)).toThrow(InvalidJobError);
    },
  );

  it("rejects an invalid queue name", () => {
    const { queue } = setup();
    expect(() => queue.listDead("Not Valid")).toThrow(InvalidJobError);
  });
});
