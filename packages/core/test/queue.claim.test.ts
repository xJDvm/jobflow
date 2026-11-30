import { afterEach, describe, expect, it } from "vitest";
import fc from "fast-check";

import type { DatabaseSync } from "node:sqlite";

import {
  InvalidJobError,
  ManualClock,
  openDatabase,
  Queue,
  type Lease,
  type QueueOptions,
} from "../src/index.js";
import { unicodeText } from "./unicode-text.js";

const opened: DatabaseSync[] = [];

afterEach(() => {
  for (const db of opened.splice(0)) {
    db.close();
  }
});

function setup(options: QueueOptions = {}): { db: DatabaseSync; queue: Queue; clock: ManualClock } {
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
 * directly to exercise repeated claims of the same job.
 */
function requeue(db: DatabaseSync, jobId: number): void {
  db.prepare("UPDATE jobs SET state = 'queued' WHERE id = ?").run(jobId);
}

function eventsOf(db: DatabaseSync, jobId: number): unknown[] {
  return db
    .prepare("SELECT type, worker, token, at, detail FROM job_events WHERE job_id = ? ORDER BY id")
    .all(jobId);
}

describe("Queue.claim order", () => {
  it("returns the highest priority first, then the oldest run_at, then the lowest id", () => {
    const { queue, clock } = setup();
    const low = queue.enqueue({ queue: "mail", payload: "low", priority: 0 }).job;
    const highLate = queue.enqueue({
      queue: "mail",
      payload: "high-late",
      priority: 5,
      runAt: clock.now() + 10,
    }).job;
    clock.advance(20);
    const highEarly = queue.enqueue({
      queue: "mail",
      payload: "high-early",
      priority: 5,
      runAt: clock.now() - 15,
    }).job;

    const order = [
      claimOrFail(queue, "mail", "w").jobId,
      claimOrFail(queue, "mail", "w").jobId,
      claimOrFail(queue, "mail", "w").jobId,
    ];
    expect(order).toEqual([highEarly.id, highLate.id, low.id]);
  });

  it("claims FIFO by id within one priority and run_at", () => {
    const { queue } = setup();
    const ids = [1, 2, 3, 4].map(
      () => queue.enqueue({ queue: "mail", payload: null, priority: 2 }).job.id,
    );
    const claimed = ids.map(() => claimOrFail(queue, "mail", "w").jobId);
    expect(claimed).toEqual(ids);
  });

  it("claims the lowest id first when priority and run_at tie", () => {
    const { queue, clock } = setup();
    const later = queue.enqueue({ queue: "mail", payload: "a", runAt: clock.now() }).job;
    const earlier = queue.enqueue({ queue: "mail", payload: "b", runAt: clock.now() }).job;
    expect(later.id).toBeLessThan(earlier.id);
    expect(claimOrFail(queue, "mail", "w").jobId).toBe(later.id);
  });

  it("orders any mix of priorities and run_at values as the claim rule states", () => {
    const jobArbitrary = fc.record({
      priority: fc.integer({ min: -3, max: 3 }),
      runAt: fc.integer({ min: 0, max: 5 }),
    });
    fc.assert(
      fc.property(fc.array(jobArbitrary, { minLength: 1, maxLength: 25 }), (inputs) => {
        const { queue, clock } = setup();
        const base = clock.now();
        const enqueued = inputs.map((input) => {
          const runAt = base + input.runAt;
          const job = queue.enqueue({
            queue: "mail",
            payload: null,
            priority: input.priority,
            runAt,
          }).job;
          return { id: job.id, priority: input.priority, runAt };
        });
        const expected = [...enqueued]
          .sort((a, b) => b.priority - a.priority || a.runAt - b.runAt || a.id - b.id)
          .map((job) => job.id);

        clock.advance(10);
        const claimed: number[] = [];
        for (let lease = queue.claim("mail", "w"); lease !== null; lease = queue.claim("mail", "w")) {
          claimed.push(lease.jobId);
        }
        expect(claimed).toEqual(expected);
      }),
      { numRuns: 200 },
    );
  });

  it("only claims jobs of the requested queue", () => {
    const { queue } = setup();
    const other = queue.enqueue({ queue: "sms", payload: 1, priority: 99 }).job;
    const mine = queue.enqueue({ queue: "mail", payload: 1 }).job;
    expect(claimOrFail(queue, "mail", "w").jobId).toBe(mine.id);
    expect(claimOrFail(queue, "sms", "w").jobId).toBe(other.id);
  });
});

describe("Queue.claim states and run_at", () => {
  it("does not claim a job that is already running", () => {
    const { db, queue } = setup();
    const job = queue.enqueue({ queue: "mail", payload: 1 }).job;
    const first = claimOrFail(queue, "mail", "w1");

    expect(queue.claim("mail", "w2")).toBeNull();
    expect(queue.get(job.id)).toMatchObject({
      state: "running",
      leaseOwner: "w1",
      leaseToken: first.token,
      attempts: 1,
    });
    expect(eventsOf(db, job.id)).toHaveLength(2);
  });

  it("does not claim a running job even when a queued job exists beside it", () => {
    const { queue } = setup();
    const first = queue.enqueue({ queue: "mail", payload: 1 }).job;
    const second = queue.enqueue({ queue: "mail", payload: 2 }).job;

    expect(claimOrFail(queue, "mail", "w1").jobId).toBe(first.id);
    expect(claimOrFail(queue, "mail", "w2").jobId).toBe(second.id);
    expect(queue.claim("mail", "w3")).toBeNull();
  });

  it("does not claim a job whose run_at is in the future until the clock reaches it", () => {
    const { queue, clock } = setup();
    const job = queue.enqueue({ queue: "mail", payload: 1, runAt: clock.now() + 1_000 }).job;

    expect(queue.claim("mail", "w")).toBeNull();
    clock.advance(999);
    expect(queue.claim("mail", "w")).toBeNull();
    clock.advance(1);
    expect(claimOrFail(queue, "mail", "w").jobId).toBe(job.id);
  });

  it("claims a future job later even when a higher priority one is not yet due", () => {
    const { queue, clock } = setup();
    queue.enqueue({ queue: "mail", payload: "later", priority: 10, runAt: clock.now() + 500 });
    const due = queue.enqueue({ queue: "mail", payload: "due", priority: 0 }).job;

    expect(claimOrFail(queue, "mail", "w").jobId).toBe(due.id);
    expect(queue.claim("mail", "w")).toBeNull();
  });

  it("returns null when the queue is empty", () => {
    const { queue } = setup();
    expect(queue.claim("mail", "w")).toBeNull();
  });

  it("returns null and writes no event when only another queue has jobs", () => {
    const { db, queue } = setup();
    const { job } = queue.enqueue({ queue: "sms", payload: 1 });

    expect(queue.claim("mail", "w")).toBeNull();
    expect(queue.get(job.id)?.state).toBe("queued");
    expect(eventsOf(db, job.id)).toEqual([
      expect.objectContaining({ type: "enqueued" }) as unknown,
    ]);
  });

  it("returns null when every job is in the future", () => {
    const { queue, clock } = setup();
    queue.enqueue({ queue: "mail", payload: 1, runAt: clock.now() + 1 });
    expect(queue.claim("mail", "w")).toBeNull();
  });
});

describe("Queue.claim lease fields", () => {
  it("returns the lease with owner, expiry, attempt, payload and queue", () => {
    const { queue, clock } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: { to: "a@example.test" } });
    clock.advance(250);

    const lease = queue.claim("mail", "worker-1");
    expect(lease).toEqual({
      jobId: job.id,
      token: 1,
      owner: "worker-1",
      expiresAt: 1_000_250 + 30_000,
      attempt: 1,
      payload: { to: "a@example.test" },
      queue: "mail",
    });
  });

  it("stores the running state, owner, token and expiry on the job", () => {
    const { queue, clock } = setup({ leaseMs: 5_000 });
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    clock.advance(40);

    const lease = claimOrFail(queue, "mail", "w");
    expect(queue.get(job.id)).toMatchObject({
      state: "running",
      attempts: 1,
      leaseOwner: "w",
      leaseToken: lease.token,
      leaseExpiresAt: 1_000_040 + 5_000,
      updatedAt: 1_000_040,
      finishedAt: null,
    });
    expect(lease.expiresAt).toBe(1_005_040);
  });

  it("applies leaseMs from the queue options", () => {
    const { queue } = setup({ leaseMs: 7 });
    queue.enqueue({ queue: "mail", payload: 1 });
    expect(claimOrFail(queue, "mail", "w").expiresAt).toBe(1_000_007);
  });

  it("gives two queue instances on one database disjoint leases", () => {
    const db = openDatabase(":memory:");
    opened.push(db);
    const clock = new ManualClock(0);
    const first = new Queue(db, { clock });
    const second = new Queue(db, { clock });
    const a = first.enqueue({ queue: "mail", payload: "a" }).job;
    const b = first.enqueue({ queue: "mail", payload: "b" }).job;

    const leaseA = claimOrFail(first, "mail", "w1");
    const leaseB = claimOrFail(second, "mail", "w2");
    expect([leaseA.jobId, leaseB.jobId].sort()).toEqual([a.id, b.id].sort());
    expect(second.claim("mail", "w3")).toBeNull();
  });

  it("rejects a lease expiry beyond the safe integer range without changing the job", () => {
    const { queue, clock } = setup({ leaseMs: 30_000 });
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    clock.set(Number.MAX_SAFE_INTEGER - 10);

    expect(() => queue.claim("mail", "w")).toThrow(InvalidJobError);
    expect(queue.get(job.id)?.state).toBe("queued");
  });
});

describe("Queue.claim tokens and attempts", () => {
  it("starts the token of each job at 1, independently of other jobs", () => {
    const { queue } = setup();
    for (let i = 0; i < 5; i += 1) {
      queue.enqueue({ queue: "mail", payload: i });
    }
    const tokens = [1, 2, 3, 4, 5].map(() => claimOrFail(queue, "mail", "w").token);
    expect(tokens).toEqual([1, 1, 1, 1, 1]);
  });

  it("increases a job's token on every new lease of that job", () => {
    const { db, queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });

    const tokens: number[] = [];
    for (let attempt = 1; attempt <= 4; attempt += 1) {
      const lease = claimOrFail(queue, "mail", "w");
      tokens.push(lease.token);
      requeue(db, job.id);
    }
    expect(tokens).toEqual([1, 2, 3, 4]);
    expect(queue.get(job.id)?.leaseToken).toBe(4);
  });

  it("increments attempts on each claim and reports the attempt in the lease", () => {
    const { db, queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1, maxAttempts: 9 });

    const attempts = [1, 2, 3].map(() => {
      const lease = claimOrFail(queue, "mail", "w");
      requeue(db, job.id);
      return lease.attempt;
    });
    expect(attempts).toEqual([1, 2, 3]);
    expect(queue.get(job.id)).toMatchObject({ attempts: 3, maxAttempts: 9 });
  });

  it("keeps the token of a lease after the job is claimed again by someone else", () => {
    const { db, queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    const first = claimOrFail(queue, "mail", "w1");
    requeue(db, job.id);
    const second = claimOrFail(queue, "mail", "w2");

    expect(first.token).toBe(1);
    expect(second.token).toBe(2);
    expect(second.owner).toBe("w2");
  });
});

describe("Queue.claim events", () => {
  it("records one claimed event per claim with the worker, token and time", () => {
    const { db, queue, clock } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    clock.advance(77);
    const lease = claimOrFail(queue, "mail", "worker-9");

    expect(eventsOf(db, job.id)).toEqual([
      { type: "enqueued", worker: null, token: null, at: 1_000_000, detail: null },
      { type: "claimed", worker: "worker-9", token: lease.token, at: 1_000_077, detail: null },
    ]);
  });

  it("records a claimed event for each re-claim of the same job", () => {
    const { db, queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    claimOrFail(queue, "mail", "w1");
    requeue(db, job.id);
    claimOrFail(queue, "mail", "w2");

    const types = eventsOf(db, job.id).map((event) => (event as { type: string }).type);
    expect(types).toEqual(["enqueued", "claimed", "claimed"]);
  });
});

describe("Queue.claim input validation", () => {
  it.each(["", "Mail", "mail queue", "a/b", "mail\n", "a".repeat(65)])(
    "rejects queue name %j",
    (name) => {
      const { queue } = setup();
      expect(() => queue.claim(name, "w")).toThrow(InvalidJobError);
    },
  );

  it("rejects a queue name that is not a string", () => {
    const { queue } = setup();
    expect(() => queue.claim(42 as unknown as string, "w")).toThrow(InvalidJobError);
  });

  it.each(["", 7, undefined, null])("rejects owner %j", (owner) => {
    const { queue } = setup();
    expect(() => queue.claim("mail", owner as string)).toThrow(InvalidJobError);
  });

  it("accepts an owner of exactly 128 characters and rejects 129", () => {
    const { queue } = setup();
    queue.enqueue({ queue: "mail", payload: 1 });
    queue.enqueue({ queue: "mail", payload: 2 });

    expect(() => queue.claim("mail", "w".repeat(129))).toThrow(InvalidJobError);
    expect(claimOrFail(queue, "mail", "w".repeat(128)).owner).toHaveLength(128);
  });

  it.each(["\u0000", "a\u0000b", "w\u0000", "\u0000w"])(
    "rejects owner %j that contains a NUL and leaves the job queued",
    (owner) => {
      const { db, queue } = setup();
      const { job } = queue.enqueue({ queue: "mail", payload: 1 });

      expect(() => queue.claim("mail", owner)).toThrow(/NUL/);
      expect(queue.get(job.id)?.state).toBe("queued");
      expect(eventsOf(db, job.id)).toHaveLength(1);
    },
  );

  it("accepts owners without NUL and rejects owners with a NUL anywhere", () => {
    fc.assert(
      fc.property(
        unicodeText({ minLength: 1, maxLength: 128 }),
        unicodeText({ maxLength: 60 }),
        fc.boolean(),
        (text, extra, withNul) => {
          const { queue } = setup();
          queue.enqueue({ queue: "mail", payload: 1 });
          const owner = withNul ? `${text}\u0000${extra}` : text;

          if (withNul) {
            expect(() => queue.claim("mail", owner)).toThrow(InvalidJobError);
          } else {
            expect(claimOrFail(queue, "mail", owner).owner).toBe(owner);
          }
        },
      ),
      { numRuns: 200 },
    );
  });

  it("counts owner length in code points, not UTF-16 units", () => {
    const { queue } = setup();
    queue.enqueue({ queue: "mail", payload: 1 });
    queue.enqueue({ queue: "mail", payload: 2 });

    expect(() => queue.claim("mail", "\u{1F600}".repeat(129))).toThrow(InvalidJobError);
    expect(claimOrFail(queue, "mail", "\u{1F600}".repeat(128)).owner).toBe(
      "\u{1F600}".repeat(128),
    );
  });

  it("does not change state when validation fails", () => {
    const { db, queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });

    expect(() => queue.claim("mail", "")).toThrow(InvalidJobError);
    expect(queue.get(job.id)?.state).toBe("queued");
    expect(eventsOf(db, job.id)).toHaveLength(1);
  });
});
