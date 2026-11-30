import { afterEach, describe, expect, it } from "vitest";
import fc from "fast-check";

import type { DatabaseSync } from "node:sqlite";

import {
  InvalidJobError,
  LeaseLostError,
  ManualClock,
  openDatabase,
  Queue,
  type Lease,
  type QueueOptions,
} from "../src/index.js";

const opened: DatabaseSync[] = [];

afterEach(() => {
  for (const db of opened.splice(0)) {
    db.close();
  }
});

const START = 1_000_000;

function setup(options: QueueOptions = {}): { db: DatabaseSync; queue: Queue; clock: ManualClock } {
  const db = openDatabase(":memory:");
  opened.push(db);
  const clock = new ManualClock(START);
  return { db, queue: new Queue(db, { clock, leaseMs: 1_000, ...options }), clock };
}

function claimOrFail(queue: Queue, name: string, owner: string): Lease {
  const lease = queue.claim(name, owner);
  if (lease === null) {
    throw new Error(`expected a claimable job in queue ${name}`);
  }
  return lease;
}

function eventsOf(db: DatabaseSync, jobId: number): unknown[] {
  return db
    .prepare("SELECT type, worker, token, at, detail FROM job_events WHERE job_id = ? ORDER BY id")
    .all(jobId);
}

describe("Queue.heartbeat", () => {
  it("extends the lease to now plus leaseMs and returns the new expiry", () => {
    const { queue, clock } = setup();
    queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w");

    clock.advance(600);
    expect(queue.heartbeat(lease)).toBe(START + 600 + 1_000);
    expect(queue.get(lease.jobId)?.leaseExpiresAt).toBe(START + 600 + 1_000);
    expect(queue.get(lease.jobId)?.updatedAt).toBe(START + 600);
  });

  it("keeps the lease alive past the original expiry", () => {
    const { queue, clock } = setup();
    queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w1");

    for (let step = 0; step < 10; step += 1) {
      clock.advance(900);
      expect(queue.heartbeat(lease)).not.toBeNull();
    }
    expect(queue.get(lease.jobId)?.state).toBe("running");
    expect(queue.claim("mail", "w2")).toBeNull();
  });

  it("does not write events", () => {
    const { db, queue, clock } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w");
    const before = eventsOf(db, job.id);

    clock.advance(100);
    queue.heartbeat(lease);
    expect(eventsOf(db, job.id)).toEqual(before);
  });

  it("returns null for a lease whose expiry has passed and changes nothing", () => {
    const { db, queue, clock } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w");
    const before = queue.get(job.id);

    clock.set(lease.expiresAt + 1);
    expect(queue.heartbeat(lease)).toBeNull();
    expect(queue.get(job.id)).toEqual(before);
    expect(eventsOf(db, job.id)).toHaveLength(2);
  });

  it("treats the exact expiry instant as too late", () => {
    const { queue, clock } = setup();
    queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w");

    clock.set(lease.expiresAt);
    expect(queue.heartbeat(lease)).toBeNull();
  });

  it("accepts the last instant before expiry", () => {
    const { queue, clock } = setup();
    queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w");

    clock.set(lease.expiresAt - 1);
    expect(queue.heartbeat(lease)).toBe(lease.expiresAt - 1 + 1_000);
  });

  it("returns null for a stale token and does not extend the current lease", () => {
    const { db, queue, clock } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    const first = claimOrFail(queue, "mail", "w1");
    clock.set(first.expiresAt + 1);
    const second = claimOrFail(queue, "mail", "w2");
    const expiresAt = queue.get(job.id)?.leaseExpiresAt;

    expect(queue.heartbeat(first)).toBeNull();
    expect(queue.get(job.id)).toMatchObject({ leaseToken: second.token, leaseExpiresAt: expiresAt });
    expect(queue.heartbeat(second)).not.toBeNull();
    expect(eventsOf(db, job.id)).toHaveLength(4);
  });

  it("returns null for a job that is not running", () => {
    const { queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    const lease = { jobId: job.id, token: 1 };

    expect(queue.heartbeat(lease)).toBeNull();
    const claimed = claimOrFail(queue, "mail", "w");
    expect(queue.ack(claimed)).toBe(true);
    expect(queue.heartbeat(claimed)).toBeNull();
  });

  it("returns null for an unknown job id", () => {
    const { queue } = setup();
    expect(queue.heartbeat({ jobId: 404, token: 1 })).toBeNull();
  });

  it("rejects a new expiry beyond the safe integer range without changing the lease", () => {
    const { queue, clock } = setup();
    queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "w");
    const before = queue.get(lease.jobId);

    clock.set(Number.MAX_SAFE_INTEGER - 10);
    expect(() => queue.heartbeat(lease)).toThrow(InvalidJobError);
    expect(queue.get(lease.jobId)).toEqual(before);
  });

  it("matches a reference model over random time steps", () => {
    fc.assert(
      fc.property(fc.array(fc.integer({ min: 0, max: 1_500 }), { minLength: 1, maxLength: 30 }), (steps) => {
        const { queue, clock } = setup();
        queue.enqueue({ queue: "mail", payload: 1 });
        const lease = claimOrFail(queue, "mail", "w");
        let expiresAt = lease.expiresAt;

        for (const step of steps) {
          clock.advance(step);
          const live = clock.now() < expiresAt;
          const result = queue.heartbeat(lease);
          if (live) {
            expiresAt = clock.now() + 1_000;
            expect(result).toBe(expiresAt);
          } else {
            expect(result).toBeNull();
          }
        }
      }),
      { numRuns: 300 },
    );
  });
});

describe("Queue.reclaimExpired", () => {
  it("returns 0 when no lease has expired", () => {
    const { queue, clock } = setup();
    queue.enqueue({ queue: "mail", payload: 1 });
    claimOrFail(queue, "mail", "w");
    clock.advance(999);
    expect(queue.reclaimExpired()).toBe(0);
  });

  it("requeues an expired job with run_at = now and clears owner and expiry", () => {
    const { queue, clock } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1, maxAttempts: 3 });
    const lease = claimOrFail(queue, "mail", "w1");

    clock.set(lease.expiresAt);
    expect(queue.reclaimExpired()).toBe(1);
    expect(queue.get(job.id)).toMatchObject({
      state: "queued",
      runAt: lease.expiresAt,
      leaseOwner: null,
      leaseExpiresAt: null,
      leaseToken: lease.token,
      attempts: 1,
      finishedAt: null,
    });
  });

  it("moves a job with exhausted attempts to dead with 'lease expired'", () => {
    const { db, queue, clock } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1, maxAttempts: 1 });
    const lease = claimOrFail(queue, "mail", "w1");

    clock.advance(5_000);
    expect(queue.reclaimExpired()).toBe(1);
    expect(queue.get(job.id)).toMatchObject({
      state: "dead",
      lastError: "lease expired",
      leaseExpiresAt: null,
      finishedAt: START + 5_000,
    });
    expect(eventsOf(db, job.id).slice(-2)).toEqual([
      { type: "expired", worker: "w1", token: lease.token, at: START + 5_000, detail: null },
      { type: "dead", worker: "w1", token: lease.token, at: START + 5_000, detail: null },
    ]);
  });

  it("keeps an earlier last_error when an expired job goes dead", () => {
    const { queue, clock } = setup({ rng: () => 0 });
    const { job } = queue.enqueue({ queue: "mail", payload: 1, maxAttempts: 2 });
    const first = claimOrFail(queue, "mail", "w1");
    expect(queue.fail(first, "smtp timeout")).toBe("retry");

    claimOrFail(queue, "mail", "w2");
    clock.advance(1_000);
    expect(queue.reclaimExpired()).toBe(1);
    expect(queue.get(job.id)).toMatchObject({ state: "dead", lastError: "smtp timeout" });
  });

  it("requeues an expired job without losing its earlier last_error", () => {
    const { queue, clock } = setup({ rng: () => 0 });
    const { job } = queue.enqueue({ queue: "mail", payload: 1, maxAttempts: 3 });
    const first = claimOrFail(queue, "mail", "w1");
    expect(queue.fail(first, "smtp timeout")).toBe("retry");

    claimOrFail(queue, "mail", "w2");
    clock.advance(1_000);
    expect(queue.reclaimExpired()).toBe(1);
    expect(queue.get(job.id)).toMatchObject({ state: "queued", lastError: "smtp timeout" });
  });

  it("does not touch running leases that have not expired", () => {
    const { queue, clock } = setup();
    const expired = queue.enqueue({ queue: "mail", payload: 1 }).job;
    const live = queue.enqueue({ queue: "mail", payload: 2 }).job;
    claimOrFail(queue, "mail", "w1");
    clock.advance(500);
    claimOrFail(queue, "mail", "w2");
    clock.advance(500);

    expect(queue.reclaimExpired()).toBe(1);
    expect(queue.get(expired.id)?.state).toBe("queued");
    expect(queue.get(live.id)).toMatchObject({ state: "running", leaseOwner: "w2" });
  });

  it("counts and reclaims every expired job across queues", () => {
    const { queue, clock } = setup();
    for (let i = 0; i < 3; i += 1) {
      queue.enqueue({ queue: "mail", payload: i });
      queue.enqueue({ queue: "sms", payload: i });
      claimOrFail(queue, "mail", "w");
      claimOrFail(queue, "sms", "w");
    }
    clock.advance(1_000);
    expect(queue.reclaimExpired()).toBe(6);
    expect(queue.reclaimExpired()).toBe(0);
  });

  it("restricted to one queue, leaves other queues' expired leases alone", () => {
    const { queue, clock } = setup();
    const mail = queue.enqueue({ queue: "mail", payload: 1 }).job;
    const sms = queue.enqueue({ queue: "sms", payload: 1 }).job;
    claimOrFail(queue, "mail", "w");
    claimOrFail(queue, "sms", "w");
    clock.advance(1_000);

    expect(queue.reclaimExpired("mail")).toBe(1);
    expect(queue.get(mail.id)?.state).toBe("queued");
    expect(queue.get(sms.id)?.state).toBe("running");
  });

  it("rejects an invalid queue name", () => {
    const { queue } = setup();
    expect(() => queue.reclaimExpired("Mail")).toThrow(InvalidJobError);
  });

  it("records one expired event per reclaimed job with the lease owner and token", () => {
    const { db, queue, clock } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    const lease = claimOrFail(queue, "mail", "worker-7");
    clock.set(lease.expiresAt + 3);

    queue.reclaimExpired();
    expect(eventsOf(db, job.id).slice(-1)).toEqual([
      {
        type: "expired",
        worker: "worker-7",
        token: lease.token,
        at: lease.expiresAt + 3,
        detail: null,
      },
    ]);
  });
});

describe("claim reclaims expired leases opportunistically", () => {
  it("hands an expired job to the next claimer with a higher token", () => {
    const { queue, clock } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    const first = claimOrFail(queue, "mail", "w1");

    clock.set(first.expiresAt);
    const second = claimOrFail(queue, "mail", "w2");
    expect(second).toMatchObject({ jobId: job.id, token: first.token + 1, owner: "w2", attempt: 2 });
  });

  it("only reclaims expired jobs of the queue being claimed", () => {
    const { db, queue, clock } = setup();
    const sms = queue.enqueue({ queue: "sms", payload: 1 }).job;
    claimOrFail(queue, "sms", "w1");
    clock.advance(1_000);

    expect(queue.claim("mail", "w2")).toBeNull();
    expect(queue.get(sms.id)?.state).toBe("running");
    expect(eventsOf(db, sms.id)).toHaveLength(2);
  });

  it("makes the first worker's ack and fail stale once the job is reclaimed", () => {
    const { queue, clock } = setup();
    queue.enqueue({ queue: "mail", payload: 1 });
    const first = claimOrFail(queue, "mail", "w1");

    clock.set(first.expiresAt);
    claimOrFail(queue, "mail", "w2");
    expect(queue.ack(first)).toBe(false);
    expect(queue.fail(first, "late failure")).toBe("stale");
    expect(queue.heartbeat(first)).toBeNull();
  });

  it("marks an expired job with exhausted attempts dead instead of leasing it", () => {
    const { queue, clock } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: 1, maxAttempts: 1 });
    const first = claimOrFail(queue, "mail", "w1");

    clock.set(first.expiresAt);
    expect(queue.claim("mail", "w2")).toBeNull();
    expect(queue.get(job.id)).toMatchObject({ state: "dead", lastError: "lease expired" });
  });
});

describe("LeaseLostError", () => {
  it("is an Error carrying the job id and a name", () => {
    const error = new LeaseLostError(42);
    expect(error).toBeInstanceOf(Error);
    expect(error.name).toBe("LeaseLostError");
    expect(error.jobId).toBe(42);
    expect(error.message).toContain("42");
  });
});
