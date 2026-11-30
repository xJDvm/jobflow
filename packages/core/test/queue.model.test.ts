/*
 * Model-based property tests of the queue (design §4). Random command sequences
 * run against the real `Queue` on an in-memory database and against a small
 * reference model that implements the same rules. After every step the stored
 * rows must equal the model, and the invariants of design §3.2 must hold.
 *
 * Reproducing a failure: fast-check reports the failing `seed` and `path`. The
 * seed is fixed in {@link SEED} (fast-check would otherwise use `Date.now()`), so
 * `npm test` always replays the same sequences. To replay a reported failure,
 * set `SEED` to the reported seed and pass the reported `path` to `fc.assert`.
 * All time comes from a {@link ManualClock}; nothing sleeps.
 */
import type { DatabaseSync } from "node:sqlite";

import fc from "fast-check";
import { describe, expect, it } from "vitest";

import {
  ManualClock,
  mulberry32,
  openDatabase,
  Queue,
  type BackoffPolicy,
  type FailOutcome,
  type JobState,
  type Rng,
} from "../src/index.js";

const SEED = 20261130;
const NUM_RUNS = 200;
const MAX_COMMANDS = 60;

const START = 1_000_000;
const LEASE_MS = 1_000;
const DEFAULT_MAX_ATTEMPTS = 3;
const BACKOFF: BackoffPolicy = { baseMs: 100, capMs: 800 };
/**
 * Long enough that every queued `run_at`, backoff and lease set by the generated
 * commands has passed before the final drain.
 */
const DRAIN_MS = 10_000;
const MAX_DRAIN_CLAIMS = 1_000;
const LEASE_EXPIRED_ERROR = "lease expired";

const QUEUES = ["alpha", "beta"] as const;
const OWNERS = ["w0", "w1", "w2"] as const;
const KEYS = ["k0", "k1"] as const;
const ERRORS = ["timeout", "reset", "boom"] as const;
const JOB_STATES: readonly JobState[] = ["queued", "running", "succeeded", "dead"];

/** Operation names, used to check which operation may cause which transition. */
type Operation =
  | "enqueue"
  | "claim"
  | "heartbeat"
  | "ack"
  | "fail"
  | "advanceClock"
  | "reclaim"
  | "retryDead";

/**
 * Transitions allowed per operation (design §3.1 and §3.2 invariant 1). Any
 * other change of state is a violation. `succeeded` is terminal, and `dead`
 * returns to `queued` only through `retryDead`.
 */
const ALLOWED_TRANSITIONS: Readonly<
  Record<JobState, Partial<Record<JobState, readonly Operation[]>>>
> = {
  queued: { running: ["claim"] },
  running: {
    queued: ["fail", "reclaim", "claim"],
    dead: ["fail", "reclaim", "claim"],
    succeeded: ["ack"],
  },
  succeeded: {},
  dead: { queued: ["retryDead"] },
};

/** Reference model: one row per job, plus every lease ever handed out. */
interface ModelJob {
  readonly id: number;
  readonly queue: string;
  readonly priority: number;
  readonly payload: number;
  readonly idempotencyKey: string | null;
  readonly maxAttempts: number;
  state: JobState;
  attempts: number;
  runAt: number;
  token: number | null;
  owner: string | null;
  expiresAt: number | null;
  lastError: string | null;
  finishedAt: number | null;
}

interface IssuedLease {
  readonly jobId: number;
  readonly token: number;
  readonly owner: string;
}

interface Model {
  now: number;
  readonly jobs: Map<number, ModelJob>;
  readonly leases: IssuedLease[];
  readonly rng: Rng;
  /** Last state seen per job, for the transition check. */
  readonly states: Map<number, JobState>;
  /** Highest fencing token seen per job, for the monotonicity check. */
  readonly tokens: Map<number, number>;
}

/** The system under test: a queue on an in-memory database and its clock. */
interface Sut {
  readonly db: DatabaseSync;
  readonly queue: Queue;
  readonly clock: ManualClock;
}

/** One job row as stored, with the owner visible only while running. */
interface JobSnapshot {
  id: number;
  queue: string;
  state: JobState;
  priority: number;
  attempts: number;
  maxAttempts: number;
  runAt: number;
  token: number | null;
  expiresAt: number | null;
  owner: string | null;
  idempotencyKey: string | null;
  lastError: string | null;
  finishedAt: number | null;
}

interface EnqueueSpec {
  queue: string;
  payload: number;
  priority: number;
  runAtOffset: number | undefined;
  maxAttempts: number | undefined;
  idempotencyKey: string | undefined;
}

const SELECT_SNAPSHOTS = `
  SELECT id, queue, state, priority, attempts, max_attempts AS maxAttempts,
         run_at AS runAt, lease_token AS token, lease_expires_at AS expiresAt,
         CASE WHEN state = 'running' THEN lease_owner END AS owner,
         idempotency_key AS idempotencyKey, last_error AS lastError,
         finished_at AS finishedAt
  FROM jobs
  ORDER BY id
`;

describe("Queue model-based properties", () => {
  it("matches the reference model and keeps invariants 1-7 after every step", () => {
    // Repeated entries weight the mix towards enqueue, claim and the lease
    // operations, so that most sequences have jobs and leases to act on.
    const commandArbs: fc.Arbitrary<fc.Command<Model, Sut>>[] = [
      enqueueSpecArb().map(enqueueCommand),
      enqueueSpecArb().map(enqueueCommand),
      enqueueSpecArb().map(enqueueCommand),
      claimSpecArb().map((spec) => claimCommand(spec.queue, spec.owner)),
      claimSpecArb().map((spec) => claimCommand(spec.queue, spec.owner)),
      claimSpecArb().map((spec) => claimCommand(spec.queue, spec.owner)),
      leaseIndexArb().map(heartbeatCommand),
      leaseIndexArb().map(ackCommand),
      leaseIndexArb().map(ackCommand),
      fc.record({ index: leaseIndexArb(), error: errorArb() }).map(({ index, error }) => failCommand(index, error)),
      fc.record({ index: leaseIndexArb(), error: errorArb() }).map(({ index, error }) => failCommand(index, error)),
      fc.integer({ min: 0, max: 1_500 }).map(advanceCommand),
      fc.integer({ min: 0, max: 1_500 }).map(advanceCommand),
      fc.option(fc.constantFrom(...QUEUES), { nil: undefined }).map(reclaimCommand),
      fc.integer({ min: 1, max: MAX_COMMANDS }).map(retryDeadCommand),
    ];

    fc.assert(
      fc.property(fc.commands(commandArbs, { maxCommands: MAX_COMMANDS, size: "max" }), (commands) => {
        const sut = createSut();
        try {
          fc.modelRun(() => ({ model: createModel(), real: sut }), commands);
          drain(sut);
        } finally {
          sut.db.close();
        }
      }),
      { seed: SEED, numRuns: NUM_RUNS },
    );
  });
});

function createSut(): Sut {
  const db = openDatabase(":memory:");
  const clock = new ManualClock(START);
  const queue = new Queue(db, {
    clock,
    rng: mulberry32(SEED),
    leaseMs: LEASE_MS,
    backoff: BACKOFF,
    maxAttempts: DEFAULT_MAX_ATTEMPTS,
  });
  return { db, queue, clock };
}

function createModel(): Model {
  return {
    now: START,
    jobs: new Map(),
    leases: [],
    rng: mulberry32(SEED),
    states: new Map(),
    tokens: new Map(),
  };
}

function enqueueSpecArb(): fc.Arbitrary<EnqueueSpec> {
  return fc.record({
    queue: fc.constantFrom(...QUEUES),
    payload: fc.integer({ min: 0, max: 99 }),
    priority: fc.integer({ min: -2, max: 2 }),
    runAtOffset: fc.option(fc.integer({ min: -300, max: 1_200 }), { nil: undefined }),
    maxAttempts: fc.option(fc.integer({ min: 1, max: 3 }), { nil: undefined }),
    idempotencyKey: fc.option(fc.constantFrom(...KEYS), { nil: undefined }),
  });
}

function claimSpecArb(): fc.Arbitrary<{ queue: string; owner: string }> {
  return fc.record({
    queue: fc.constantFrom(...QUEUES),
    owner: fc.constantFrom(...OWNERS),
  });
}

/** Index into the leases handed out so far; taken modulo their count at run time. */
function leaseIndexArb(): fc.Arbitrary<number> {
  return fc.nat({ max: 1_000 });
}

function errorArb(): fc.Arbitrary<string> {
  return fc.constantFrom(...ERRORS);
}

function enqueueCommand(spec: EnqueueSpec): fc.Command<Model, Sut> {
  return {
    check: () => true,
    run(model, sut) {
      const runAt = model.now + (spec.runAtOffset ?? 0);
      const expected = modelEnqueue(model, { ...spec, runAt });
      const actual = sut.queue.enqueue({
        queue: spec.queue,
        payload: spec.payload,
        priority: spec.priority,
        runAt: spec.runAtOffset === undefined ? undefined : runAt,
        maxAttempts: spec.maxAttempts,
        idempotencyKey: spec.idempotencyKey,
      });
      expect(actual.created).toBe(expected.created);
      expect(actual.job.id).toBe(expected.id);
      verify(model, sut, "enqueue");
    },
    toString: () => `enqueue(${JSON.stringify(spec)})`,
  };
}

function claimCommand(queue: string, owner: string): fc.Command<Model, Sut> {
  return {
    check: () => true,
    run(model, sut) {
      const expected = modelClaim(model, queue, owner);
      const actual = sut.queue.claim(queue, owner);
      expect(actual).toEqual(expected);
      verify(model, sut, "claim");
    },
    toString: () => `claim(${queue}, ${owner})`,
  };
}

function heartbeatCommand(index: number): fc.Command<Model, Sut> {
  return {
    check: (model) => model.leases.length > 0,
    run(model, sut) {
      const lease = pickLease(model, index);
      const before = observe(sut.db);
      const expected = modelHeartbeat(model, lease);
      expect(sut.queue.heartbeat(lease)).toBe(expected);
      if (expected === null) {
        expect(observe(sut.db)).toEqual(before);
      }
      verify(model, sut, "heartbeat");
    },
    toString: () => `heartbeat(lease #${index})`,
  };
}

function ackCommand(index: number): fc.Command<Model, Sut> {
  return {
    check: (model) => model.leases.length > 0,
    run(model, sut) {
      const lease = pickLease(model, index);
      const before = observe(sut.db);
      const expected = modelAck(model, lease);
      expect(sut.queue.ack(lease)).toBe(expected);
      if (!expected) {
        expect(observe(sut.db)).toEqual(before);
      }
      verify(model, sut, "ack");
    },
    toString: () => `ack(lease #${index})`,
  };
}

function failCommand(index: number, error: string): fc.Command<Model, Sut> {
  return {
    check: (model) => model.leases.length > 0,
    run(model, sut) {
      const lease = pickLease(model, index);
      const before = observe(sut.db);
      const expected: FailOutcome = modelFail(model, lease, error);
      expect(sut.queue.fail(lease, error)).toBe(expected);
      if (expected === "stale") {
        expect(observe(sut.db)).toEqual(before);
      }
      if (expected === "retry") {
        // Invariant 4: the new run_at lies within [now, now + ceiling].
        const job = sut.queue.get(lease.jobId);
        if (job === null) {
          throw new Error(`job ${lease.jobId} vanished after a retry`);
        }
        expect(job.runAt).toBeGreaterThanOrEqual(model.now);
        expect(job.runAt).toBeLessThanOrEqual(model.now + modelCeiling(job.attempts));
      }
      verify(model, sut, "fail");
    },
    toString: () => `fail(lease #${index}, ${JSON.stringify(error)})`,
  };
}

function advanceCommand(ms: number): fc.Command<Model, Sut> {
  return {
    check: () => true,
    run(model, sut) {
      model.now += ms;
      sut.clock.advance(ms);
      verify(model, sut, "advanceClock");
    },
    toString: () => `advanceClock(${ms})`,
  };
}

function reclaimCommand(queue: string | undefined): fc.Command<Model, Sut> {
  return {
    check: () => true,
    run(model, sut) {
      const expected = modelReclaim(model, queue);
      expect(sut.queue.reclaimExpired(queue)).toBe(expected);
      verify(model, sut, "reclaim");
    },
    toString: () => `reclaim(${queue ?? "all queues"})`,
  };
}

function retryDeadCommand(id: number): fc.Command<Model, Sut> {
  return {
    check: () => true,
    run(model, sut) {
      const expected = modelRetryDead(model, id);
      expect(sut.queue.retryDead(id)).toBe(expected);
      verify(model, sut, "retryDead");
    },
    toString: () => `retryDead(${id})`,
  };
}

/**
 * Final check of invariant 1 (no loss): once the clock has passed every lease
 * and run_at, claiming and acking until nothing is claimable must leave every
 * job in `succeeded` or `dead`.
 */
function drain(sut: Sut): void {
  sut.clock.advance(DRAIN_MS);
  let claims = 0;
  for (const queue of QUEUES) {
    let lease = sut.queue.claim(queue, "drain");
    while (lease !== null) {
      claims += 1;
      if (claims > MAX_DRAIN_CLAIMS) {
        throw new Error("drain did not terminate");
      }
      expect(sut.queue.ack(lease)).toBe(true);
      lease = sut.queue.claim(queue, "drain");
    }
  }
  for (const row of observe(sut.db)) {
    expect(["succeeded", "dead"], `job ${row.id} after drain`).toContain(row.state);
  }
}

/**
 * Checks the stored rows against the model and the invariants of design §3.2
 * that can be read off a single step. Called after every command.
 */
function verify(model: Model, sut: Sut, operation: Operation): void {
  expect(sut.clock.now()).toBe(model.now);
  const observed = observe(sut.db);
  expect(observed).toEqual(expectedSnapshots(model));

  for (const row of observed) {
    // Invariant 3: attempts stay within the bound, and dead means exhausted.
    expect(row.attempts, `job ${row.id} attempts`).toBeLessThanOrEqual(row.maxAttempts);
    if (row.state === "dead") {
      expect(row.attempts, `job ${row.id} dead`).toBe(row.maxAttempts);
    }
    // The lease expiry is set exactly while the job is running.
    expect(row.expiresAt !== null, `job ${row.id} lease fields`).toBe(row.state === "running");

    // Invariant 7: fencing tokens never decrease.
    const token = row.token ?? 0;
    expect(token, `job ${row.id} token`).toBeGreaterThanOrEqual(model.tokens.get(row.id) ?? 0);
    model.tokens.set(row.id, token);

    // State machine: only the listed operations may cause a transition.
    const previous = model.states.get(row.id);
    if (previous === undefined) {
      expect(operation, `job ${row.id} created`).toBe("enqueue");
      expect(row.state).toBe("queued");
    } else if (previous !== row.state) {
      expect(ALLOWED_TRANSITIONS[previous][row.state] ?? [], `job ${row.id} ${previous} -> ${row.state}`).toContain(
        operation,
      );
    }
    model.states.set(row.id, row.state);
  }

  // Invariant 2: at most one live lease per job, and no two leases share a token.
  const liveLeaseJobs = model.leases
    .filter((lease) => isLive(model, lease) !== undefined)
    .map((lease) => lease.jobId);
  expect(new Set(liveLeaseJobs).size).toBe(liveLeaseJobs.length);
  for (const job of model.jobs.values()) {
    const tokens = model.leases.filter((lease) => lease.jobId === job.id).map((lease) => lease.token);
    expect(new Set(tokens).size, `job ${job.id} lease tokens`).toBe(tokens.length);
  }

  // Invariant 6: at most one job per idempotency key in each queue.
  const keys = observed.flatMap((row) =>
    row.idempotencyKey === null ? [] : [JSON.stringify([row.queue, row.idempotencyKey])],
  );
  expect(new Set(keys).size).toBe(keys.length);
}

function observe(db: DatabaseSync): JobSnapshot[] {
  return db.prepare(SELECT_SNAPSHOTS).all().map(readSnapshot);
}

function readSnapshot(row: Record<string, unknown>): JobSnapshot {
  return {
    id: integer(row.id),
    queue: text(row.queue),
    state: jobState(row.state),
    priority: integer(row.priority),
    attempts: integer(row.attempts),
    maxAttempts: integer(row.maxAttempts),
    runAt: integer(row.runAt),
    token: nullable(row.token, integer),
    expiresAt: nullable(row.expiresAt, integer),
    owner: nullable(row.owner, text),
    idempotencyKey: nullable(row.idempotencyKey, text),
    lastError: nullable(row.lastError, text),
    finishedAt: nullable(row.finishedAt, integer),
  };
}

function expectedSnapshots(model: Model): JobSnapshot[] {
  return [...model.jobs.values()].map((job) => ({
    id: job.id,
    queue: job.queue,
    state: job.state,
    priority: job.priority,
    attempts: job.attempts,
    maxAttempts: job.maxAttempts,
    runAt: job.runAt,
    token: job.token,
    expiresAt: job.expiresAt,
    owner: job.state === "running" ? job.owner : null,
    idempotencyKey: job.idempotencyKey,
    lastError: job.lastError,
    finishedAt: job.finishedAt,
  }));
}

function modelEnqueue(
  model: Model,
  spec: EnqueueSpec & { runAt: number },
): { id: number; created: boolean } {
  if (spec.idempotencyKey !== undefined) {
    for (const job of model.jobs.values()) {
      if (job.queue === spec.queue && job.idempotencyKey === spec.idempotencyKey) {
        return { id: job.id, created: false };
      }
    }
  }
  const id = model.jobs.size + 1;
  model.jobs.set(id, {
    id,
    queue: spec.queue,
    priority: spec.priority,
    payload: spec.payload,
    idempotencyKey: spec.idempotencyKey ?? null,
    maxAttempts: spec.maxAttempts ?? DEFAULT_MAX_ATTEMPTS,
    state: "queued",
    attempts: 0,
    runAt: spec.runAt,
    token: null,
    owner: null,
    expiresAt: null,
    lastError: null,
    finishedAt: null,
  });
  return { id, created: true };
}

/** Returns expired leases of the queue (or of all queues) to `queued`, or to `dead` when exhausted. */
function modelReclaim(model: Model, queue: string | undefined): number {
  let reclaimed = 0;
  for (const job of model.jobs.values()) {
    if (job.state !== "running" || job.expiresAt === null || job.expiresAt > model.now) {
      continue;
    }
    if (queue !== undefined && job.queue !== queue) {
      continue;
    }
    reclaimed += 1;
    job.expiresAt = null;
    if (job.attempts < job.maxAttempts) {
      job.state = "queued";
      job.runAt = model.now;
      job.owner = null;
    } else {
      job.state = "dead";
      job.lastError ??= LEASE_EXPIRED_ERROR;
      job.finishedAt = model.now;
    }
  }
  return reclaimed;
}

interface ModelClaim {
  jobId: number;
  token: number;
  owner: string;
  expiresAt: number;
  attempt: number;
  payload: number;
  queue: string;
}

/**
 * Claim: reclaim the queue's expired leases first, then lease the first queued
 * job by priority (higher first), run_at, and id.
 */
function modelClaim(model: Model, queue: string, owner: string): ModelClaim | null {
  modelReclaim(model, queue);
  let next: ModelJob | undefined;
  for (const job of model.jobs.values()) {
    if (job.queue !== queue || job.state !== "queued" || job.runAt > model.now) {
      continue;
    }
    if (next === undefined || claimsBefore(job, next)) {
      next = job;
    }
  }
  if (next === undefined) {
    return null;
  }
  const token = (next.token ?? 0) + 1;
  const expiresAt = model.now + LEASE_MS;
  next.state = "running";
  next.attempts += 1;
  next.token = token;
  next.owner = owner;
  next.expiresAt = expiresAt;
  model.leases.push({ jobId: next.id, token, owner });
  return {
    jobId: next.id,
    token,
    owner,
    expiresAt,
    attempt: next.attempts,
    payload: next.payload,
    queue,
  };
}

function claimsBefore(a: ModelJob, b: ModelJob): boolean {
  if (a.priority !== b.priority) {
    return a.priority > b.priority;
  }
  if (a.runAt !== b.runAt) {
    return a.runAt < b.runAt;
  }
  return a.id < b.id;
}

/**
 * A lease is live when its job is running under the same token and its expiry
 * is still in the future (design §1 and §3.1). Returns the job if live.
 */
function isLive(model: Model, lease: Pick<IssuedLease, "jobId" | "token">): ModelJob | undefined {
  const job = model.jobs.get(lease.jobId);
  if (job === undefined || job.state !== "running" || job.token !== lease.token) {
    return undefined;
  }
  return job.expiresAt !== null && job.expiresAt > model.now ? job : undefined;
}

function modelHeartbeat(model: Model, lease: Pick<IssuedLease, "jobId" | "token">): number | null {
  const job = isLive(model, lease);
  if (job === undefined) {
    return null;
  }
  const expiresAt = model.now + LEASE_MS;
  job.expiresAt = expiresAt;
  return expiresAt;
}

function modelAck(model: Model, lease: Pick<IssuedLease, "jobId" | "token">): boolean {
  const job = isLive(model, lease);
  if (job === undefined) {
    return false;
  }
  job.state = "succeeded";
  job.expiresAt = null;
  job.finishedAt = model.now;
  return true;
}

function modelFail(model: Model, lease: Pick<IssuedLease, "jobId" | "token">, error: string): FailOutcome {
  const job = isLive(model, lease);
  if (job === undefined) {
    return "stale";
  }
  job.expiresAt = null;
  job.lastError = error;
  if (job.attempts < job.maxAttempts) {
    job.state = "queued";
    job.runAt = model.now + drawDelay(model, job.attempts);
    return "retry";
  }
  job.state = "dead";
  job.finishedAt = model.now;
  return "dead";
}

function modelRetryDead(model: Model, id: number): boolean {
  const job = model.jobs.get(id);
  if (job === undefined || job.state !== "dead") {
    return false;
  }
  job.state = "queued";
  job.attempts = 0;
  job.runAt = model.now;
  job.owner = null;
  job.expiresAt = null;
  job.finishedAt = null;
  return true;
}

/** Full-jitter ceiling for a failed attempt: `min(cap, base * 2^(attempt-1))`. */
function modelCeiling(attempt: number): number {
  return Math.min(BACKOFF.capMs, BACKOFF.baseMs * 2 ** (attempt - 1));
}

/** Draws the retry delay exactly as the queue does: one rng call per retry. */
function drawDelay(model: Model, attempt: number): number {
  return Math.floor(model.rng() * (modelCeiling(attempt) + 1));
}

/** Picks a lease the generator referred to by index. Only called when some lease exists. */
function pickLease(model: Model, index: number): IssuedLease {
  const lease = model.leases[index % model.leases.length];
  if (lease === undefined) {
    throw new Error("no lease has been issued yet");
  }
  return lease;
}

function integer(value: unknown): number {
  if (typeof value !== "number") {
    throw new TypeError(`expected a number, got ${typeof value}`);
  }
  return value;
}

function text(value: unknown): string {
  if (typeof value !== "string") {
    throw new TypeError(`expected text, got ${typeof value}`);
  }
  return value;
}

function nullable<T>(value: unknown, read: (value: unknown) => T): T | null {
  return value === null ? null : read(value);
}

function jobState(value: unknown): JobState {
  const state = JOB_STATES.find((candidate) => candidate === value);
  if (state === undefined) {
    throw new TypeError(`unknown job state ${String(value)}`);
  }
  return state;
}
