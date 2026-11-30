import { afterEach, describe, expect, it } from "vitest";
import fc from "fast-check";

import type { DatabaseSync } from "node:sqlite";

import {
  InvalidJobError,
  ManualClock,
  openDatabase,
  PayloadTooLargeError,
  Queue,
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

function countRows(db: DatabaseSync, table: string): number {
  const row = db.prepare(`SELECT COUNT(*) AS n FROM ${table}`).get();
  return Number(row?.n);
}

describe("Queue.enqueue idempotency", () => {
  it("creates the job once and returns the existing one for the same key", () => {
    const { db, queue } = setup();
    const first = queue.enqueue({ queue: "mail", payload: { to: "a" }, idempotencyKey: "k1" });
    const second = queue.enqueue({ queue: "mail", payload: { to: "b" }, idempotencyKey: "k1" });

    expect(first.created).toBe(true);
    expect(second.created).toBe(false);
    expect(second.job.id).toBe(first.job.id);
    expect(second.job.payload).toEqual({ to: "a" });
    expect(countRows(db, "jobs")).toBe(1);
  });

  it("creates two jobs for the same key in different queues", () => {
    const { db, queue } = setup();
    const a = queue.enqueue({ queue: "mail", payload: 1, idempotencyKey: "same" });
    const b = queue.enqueue({ queue: "sms", payload: 1, idempotencyKey: "same" });

    expect(a.created).toBe(true);
    expect(b.created).toBe(true);
    expect(a.job.id).not.toBe(b.job.id);
    expect(countRows(db, "jobs")).toBe(2);
  });

  it("never deduplicates jobs enqueued without a key", () => {
    const { db, queue } = setup();
    const a = queue.enqueue({ queue: "mail", payload: "same" });
    const b = queue.enqueue({ queue: "mail", payload: "same" });

    expect(a.created).toBe(true);
    expect(b.created).toBe(true);
    expect(countRows(db, "jobs")).toBe(2);
  });

  it("does not record a second enqueued event for a duplicate", () => {
    const { db, queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: null, idempotencyKey: "once" });
    queue.enqueue({ queue: "mail", payload: null, idempotencyKey: "once" });

    expect(countEvents(db, job.id)).toBe(1);
  });

  it("accepts a key of exactly 128 characters and rejects 129", () => {
    const { queue } = setup();
    expect(queue.enqueue({ queue: "mail", payload: 1, idempotencyKey: "k".repeat(128) }).created).toBe(
      true,
    );
    expect(() =>
      queue.enqueue({ queue: "mail", payload: 1, idempotencyKey: "k".repeat(129) }),
    ).toThrow(InvalidJobError);
  });
});

describe("Queue.enqueue defaults", () => {
  it("stores a queued job with the documented defaults", () => {
    const { queue, clock } = setup();
    const { job, created } = queue.enqueue({ queue: "mail", payload: { n: 1 } });

    expect(created).toBe(true);
    expect(job).toEqual({
      id: expect.any(Number) as number,
      queue: "mail",
      payload: { n: 1 },
      state: "queued",
      priority: 0,
      attempts: 0,
      maxAttempts: 5,
      runAt: clock.now(),
      leaseOwner: null,
      leaseToken: null,
      leaseExpiresAt: null,
      idempotencyKey: null,
      lastError: null,
      createdAt: clock.now(),
      updatedAt: clock.now(),
      finishedAt: null,
    });
  });

  it("defaults runAt to the clock's current time", () => {
    const { queue, clock } = setup();
    clock.advance(4_321);
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });
    expect(job.runAt).toBe(1_004_321);
    expect(job.createdAt).toBe(1_004_321);
  });

  it("keeps an explicit runAt, including one in the past", () => {
    const { queue } = setup();
    expect(queue.enqueue({ queue: "mail", payload: 1, runAt: 2_000_000 }).job.runAt).toBe(2_000_000);
    expect(queue.enqueue({ queue: "mail", payload: 1, runAt: 5 }).job.runAt).toBe(5);
  });

  it("uses the queue-level and per-job maxAttempts", () => {
    const { queue } = setup({ maxAttempts: 3 });
    expect(queue.enqueue({ queue: "mail", payload: 1 }).job.maxAttempts).toBe(3);
    expect(queue.enqueue({ queue: "mail", payload: 1, maxAttempts: 9 }).job.maxAttempts).toBe(9);
  });

  it("keeps priority and key on the stored job", () => {
    const { queue } = setup();
    const { job } = queue.enqueue({
      queue: "mail",
      payload: 1,
      priority: -7,
      idempotencyKey: "key-1",
    });
    expect(job.priority).toBe(-7);
    expect(job.idempotencyKey).toBe("key-1");
  });

  it("records a single enqueued event with the enqueue time", () => {
    const { db, queue, clock } = setup();
    clock.advance(10);
    const { job } = queue.enqueue({ queue: "mail", payload: 1 });

    const events = db
      .prepare("SELECT type, worker, token, at FROM job_events WHERE job_id = ?")
      .all(job.id);
    expect(events).toEqual([{ type: "enqueued", worker: null, token: null, at: 1_000_010 }]);
  });
});

describe("Queue.get", () => {
  it("returns the job that enqueue created", () => {
    const { queue } = setup();
    const { job } = queue.enqueue({ queue: "mail", payload: { a: [1, 2] } });
    expect(queue.get(job.id)).toEqual(job);
  });

  it("returns null for an unknown id", () => {
    const { queue } = setup();
    expect(queue.get(404)).toBeNull();
  });
});

describe("payload limits", () => {
  it("accepts a payload whose JSON is exactly the limit", () => {
    // JSON text of "x".repeat(n) is n + 2 bytes.
    const { queue } = setup({ maxPayloadBytes: 12 });
    expect(queue.enqueue({ queue: "mail", payload: "x".repeat(10) }).created).toBe(true);
  });

  it("rejects one byte over the limit with PayloadTooLargeError", () => {
    const { queue } = setup({ maxPayloadBytes: 12 });
    let caught: unknown;
    try {
      queue.enqueue({ queue: "mail", payload: "x".repeat(11) });
    } catch (error) {
      caught = error;
    }
    expect(caught).toBeInstanceOf(PayloadTooLargeError);
    expect(caught).toMatchObject({ bytes: 13, limit: 12 });
  });

  it("counts UTF-8 bytes, not characters", () => {
    // "€" is one character but three bytes; the JSON text is 5 bytes.
    const { queue } = setup({ maxPayloadBytes: 4 });
    expect(() => queue.enqueue({ queue: "mail", payload: "€" })).toThrow(PayloadTooLargeError);
    expect(queue.enqueue({ queue: "mail", payload: "" }).created).toBe(true);
  });

  it("uses 64 KiB by default", () => {
    const { queue } = setup();
    const atLimit = "a".repeat(64 * 1024 - 2);
    expect(queue.enqueue({ queue: "mail", payload: atLimit }).created).toBe(true);
    expect(() => queue.enqueue({ queue: "mail", payload: `${atLimit}a` })).toThrow(
      PayloadTooLargeError,
    );
  });

  it("leaves no job or event behind when the payload is rejected", () => {
    const { db, queue } = setup({ maxPayloadBytes: 8 });
    expect(() => queue.enqueue({ queue: "mail", payload: "x".repeat(100) })).toThrow(
      PayloadTooLargeError,
    );
    expect(countRows(db, "jobs")).toBe(0);
    expect(countRows(db, "job_events")).toBe(0);
  });

  it("accepts exactly the payloads whose UTF-8 JSON size is within the limit", () => {
    const limit = 64;
    const { queue } = setup({ maxPayloadBytes: limit });
    fc.assert(
      fc.property(fc.string({ unit: "grapheme", maxLength: 80 }), (text) => {
        const bytes = Buffer.byteLength(JSON.stringify(text), "utf8");
        if (bytes <= limit) {
          expect(queue.enqueue({ queue: "mail", payload: text }).created).toBe(true);
        } else {
          expect(() => queue.enqueue({ queue: "mail", payload: text })).toThrow(
            PayloadTooLargeError,
          );
        }
      }),
      { numRuns: 300 },
    );
  });
});

describe("input validation", () => {
  it.each(["", "Mail", "mail queue", "mañana", "a/b", " mail", "mail\n", "a".repeat(65)])(
    "rejects queue name %j",
    (name) => {
      const { queue } = setup();
      expect(() => queue.enqueue({ queue: name, payload: 1 })).toThrow(InvalidJobError);
    },
  );

  it.each(["a", "job_queue-1", "a".repeat(64)])("accepts queue name %j", (name) => {
    const { queue } = setup();
    expect(queue.enqueue({ queue: name, payload: 1 }).job.queue).toBe(name);
  });

  it("rejects a queue name that is not a string", () => {
    const { queue } = setup();
    expect(() => queue.enqueue({ queue: 42 as unknown as string, payload: 1 })).toThrow(
      InvalidJobError,
    );
  });

  it("rejects an empty or non-string idempotency key", () => {
    const { queue } = setup();
    expect(() => queue.enqueue({ queue: "mail", payload: 1, idempotencyKey: "" })).toThrow(
      InvalidJobError,
    );
    expect(() =>
      queue.enqueue({ queue: "mail", payload: 1, idempotencyKey: 7 as unknown as string }),
    ).toThrow(InvalidJobError);
  });

  it("rejects an idempotency key with a NUL character and stores nothing", () => {
    const { db, queue } = setup();
    queue.enqueue({ queue: "mail", payload: 1, idempotencyKey: "a" });

    expect(() =>
      queue.enqueue({ queue: "mail", payload: 1, idempotencyKey: "a\u0000b" }),
    ).toThrow(/NUL/);
    expect(() => queue.enqueue({ queue: "mail", payload: 1, idempotencyKey: "\u0000" })).toThrow(
      InvalidJobError,
    );
    expect(countRows(db, "jobs")).toBe(1);
  });

  it("accepts keys without NUL, round-trips them and deduplicates them", () => {
    fc.assert(
      fc.property(
        unicodeText({ minLength: 1, maxLength: 128 }),
        (key) => {
          const { queue } = setup();
          const first = queue.enqueue({ queue: "mail", payload: 1, idempotencyKey: key });
          const second = queue.enqueue({ queue: "mail", payload: 2, idempotencyKey: key });

          expect(first.job.idempotencyKey).toBe(key);
          expect(second.created).toBe(false);
          expect(second.job.id).toBe(first.job.id);
        },
      ),
      { numRuns: 200 },
    );
  });

  it("rejects every idempotency key that contains a NUL, wherever it is", () => {
    fc.assert(
      fc.property(
        unicodeText({ maxLength: 60 }),
        unicodeText({ maxLength: 60 }),
        (before, after) => {
          const { queue } = setup();
          expect(() =>
            queue.enqueue({ queue: "mail", payload: 1, idempotencyKey: `${before}\u0000${after}` }),
          ).toThrow(InvalidJobError);
        },
      ),
      { numRuns: 200 },
    );
  });

  it.each([1.5, Number.NaN, Number.POSITIVE_INFINITY, 2 ** 53, "3"])(
    "rejects priority %s",
    (priority) => {
      const { queue } = setup();
      expect(() =>
        queue.enqueue({ queue: "mail", payload: 1, priority: priority as number }),
      ).toThrow(InvalidJobError);
    },
  );

  it("accepts the extremes of the safe integer range as priority", () => {
    const { queue } = setup();
    expect(queue.enqueue({ queue: "mail", payload: 1, priority: Number.MAX_SAFE_INTEGER }).job.priority).toBe(
      Number.MAX_SAFE_INTEGER,
    );
    expect(queue.enqueue({ queue: "mail", payload: 1, priority: Number.MIN_SAFE_INTEGER }).job.priority).toBe(
      Number.MIN_SAFE_INTEGER,
    );
  });

  it.each([1.5, Number.NaN, 2 ** 53])("rejects runAt %s", (runAt) => {
    const { queue } = setup();
    expect(() => queue.enqueue({ queue: "mail", payload: 1, runAt })).toThrow(InvalidJobError);
  });

  it.each([0, -1, 1.5, Number.NaN])("rejects maxAttempts %s", (maxAttempts) => {
    const { queue } = setup();
    expect(() => queue.enqueue({ queue: "mail", payload: 1, maxAttempts })).toThrow(InvalidJobError);
  });

  it.each([
    ["undefined", undefined],
    ["a function", () => 1],
    ["a symbol", Symbol("s")],
    ["a bigint", 1n],
  ])("rejects a payload that is %s", (_label, payload) => {
    const { queue } = setup();
    expect(() => queue.enqueue({ queue: "mail", payload })).toThrow(InvalidJobError);
  });

  it("rejects a circular payload", () => {
    const { queue } = setup();
    const cyclic: Record<string, unknown> = {};
    cyclic.self = cyclic;
    expect(() => queue.enqueue({ queue: "mail", payload: cyclic })).toThrow(InvalidJobError);
  });

  it("rejects invalid queue options", () => {
    const db = openDatabase(":memory:");
    opened.push(db);
    expect(() => new Queue(db, { leaseMs: 0 })).toThrow(InvalidJobError);
    expect(() => new Queue(db, { maxAttempts: 1.5 })).toThrow(InvalidJobError);
    expect(() => new Queue(db, { maxPayloadBytes: -1 })).toThrow(InvalidJobError);
    expect(() => new Queue(db, { backoff: { baseMs: 0, capMs: 10 } })).toThrow(RangeError);
  });
});

function countEvents(db: DatabaseSync, jobId: number): number {
  const row = db.prepare("SELECT COUNT(*) AS n FROM job_events WHERE job_id = ?").get(jobId);
  return Number(row?.n);
}
