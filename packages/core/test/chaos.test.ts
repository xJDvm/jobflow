/**
 * Chaos tests (design §4). Several workers run against two `Queue` instances
 * that share one database file, with clocks skewed by ±leaseMs/2. Workers are
 * killed in the middle of their handlers and replaced, handlers fail at random,
 * and reapers run at random. Time is simulated, so nothing sleeps.
 *
 * Every seed is reproducible: the same seed always produces the same schedule
 * of kills, failures and clock readings. The number of seeds defaults to 20 and
 * can be raised with the `CHAOS_SEEDS` environment variable.
 */
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { DatabaseSync } from "node:sqlite";

import { afterEach, beforeEach, describe, expect, it } from "vitest";

import {
  ManualClock,
  mulberry32,
  openDatabase,
  Queue,
  Worker,
  type Clock,
  type Handler,
  type Job,
  type Rng,
} from "../src/index.js";
import { advanceSimulation, ManualScheduler } from "./support/simulation.js";

const DEFAULT_SEEDS = 20;
const MAX_SEEDS = 10_000;
const START = 1_000_000;
const QUEUE = "chaos";
const LEASE_MS = 1_000;
const JOBS = 40;
const CHAOS_MS = 30_000;
const ENQUEUE_PROBABILITY = 0.4;
const KILL_PROBABILITY = 0.12;
/** Stale tokens probed after each chaos step; all of them are probed at the end. */
const STALE_SAMPLE = 4;
const EXTRA_WORKER_PROBABILITY = 0.05;
const REAP_PROBABILITY = 0.1;
const MAX_LIVE_WORKERS = 5;
const FAILURE_RATE = 0.3;
const HANDLER_MAX_MS = 1_500;
const DRAIN_STEP_MS = 500;
const DRAIN_LIMIT_MS = 600_000;

/** Seed list: `1..n`, with `n` from `CHAOS_SEEDS` or the default. */
function seeds(): number[] {
  const raw = process.env.CHAOS_SEEDS;
  if (raw === undefined || raw === "") {
    return Array.from({ length: DEFAULT_SEEDS }, (_, index) => index + 1);
  }
  const count = Number(raw);
  if (!Number.isSafeInteger(count) || count < 1 || count > MAX_SEEDS) {
    throw new Error(
      `CHAOS_SEEDS must be an integer from 1 to ${MAX_SEEDS}, got ${raw}`,
    );
  }
  return Array.from({ length: count }, (_, index) => index + 1);
}

/** A clock that reads the true simulation time shifted by a fixed offset. */
function skewed(base: Clock, offsetMs: number): Clock {
  return { now: () => base.now() + offsetMs };
}

/** Independent random streams for one seed, so that draws do not interfere. */
function streams(seed: number): { schedule: Rng; handlers: Rng; backoff: Rng } {
  return {
    schedule: mulberry32(seed * 3),
    handlers: mulberry32(seed * 3 + 1),
    backoff: mulberry32(seed * 3 + 2),
  };
}

/** A row of `job_events` with its columns named as in the schema. */
interface EventRow {
  readonly jobId: number;
  readonly type: string;
  readonly worker: string | null;
  readonly token: number | null;
  readonly at: number;
}

function integer(value: unknown): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value)) {
    throw new Error(`expected an integer, got ${String(value)}`);
  }
  return value;
}

function text(value: unknown): string {
  if (typeof value !== "string") {
    throw new Error(`expected text, got ${String(value)}`);
  }
  return value;
}

function readEvents(db: DatabaseSync): EventRow[] {
  return db
    .prepare("SELECT job_id, type, worker, token, at FROM job_events ORDER BY id")
    .all()
    .map((row) => ({
      jobId: integer(row.job_id),
      type: text(row.type),
      worker: row.worker === null ? null : text(row.worker),
      token: row.token === null ? null : integer(row.token),
      at: integer(row.at),
    }));
}

/**
 * Checks that the lease history of one job is a chain of non-overlapping
 * leases: a `claimed` event may only open a lease when none is open, its token
 * is larger than every earlier token, and `acked`, `failed` and `expired` close
 * exactly the open lease.
 */
function assertLeaseHistory(jobId: number, events: readonly EventRow[]): void {
  let open: number | null = null;
  let lastToken = 0;
  for (const event of events) {
    switch (event.type) {
      case "claimed":
        expect(open, `job ${jobId}: lease ${open} still live when claimed`).toBeNull();
        expect(event.token).toBeGreaterThan(lastToken);
        open = event.token;
        lastToken = integer(event.token);
        break;
      case "acked":
      case "failed":
      case "expired":
        expect(event.token, `job ${jobId}: ${event.type} for a lease that is not open`).toBe(open);
        open = null;
        break;
      case "enqueued":
      case "retried":
      case "dead":
        expect(open, `job ${jobId}: ${event.type} while lease ${open} is live`).toBeNull();
        break;
      default:
        throw new Error(`job ${jobId}: unknown event type ${event.type}`);
    }
  }
}

/** A fencing token that the job has already moved past. */
interface StaleToken {
  readonly jobId: number;
  readonly token: number;
}

/**
 * Every claimed token older than the newest token of its job. Tokens strictly
 * increase per job, so the newest claimed token is the current one.
 */
function staleTokens(events: readonly EventRow[]): StaleToken[] {
  const newest = new Map<number, number>();
  for (const event of events) {
    if (event.type === "claimed" && event.token !== null) {
      newest.set(event.jobId, Math.max(newest.get(event.jobId) ?? 0, event.token));
    }
  }
  return events.flatMap((event) => {
    const latest = newest.get(event.jobId) ?? 0;
    return event.type === "claimed" && event.token !== null && event.token < latest
      ? [{ jobId: event.jobId, token: event.token }]
      : [];
  });
}

/**
 * Ack, heartbeat and fail with a stale token must all be rejected, and must
 * not change the job. Each queue instance checks a share of the tokens, so that
 * both skewed clocks are exercised.
 */
function assertStaleTokensRejected(
  queues: readonly [Queue, Queue],
  tokens: readonly StaleToken[],
): void {
  tokens.forEach((stale, index) => {
    const queue = index % 2 === 0 ? queues[0] : queues[1];
    expect(queue.ack(stale), `stale ack accepted for job ${stale.jobId}`).toBe(false);
    expect(queue.heartbeat(stale), `stale heartbeat accepted for job ${stale.jobId}`).toBeNull();
    expect(queue.fail(stale, "stale"), `stale fail accepted for job ${stale.jobId}`).toBe("stale");
  });
}

interface ChaosReport {
  /** Every row of `job_events`, in insertion order. */
  readonly events: EventRow[];
  /** Event log of the whole run, one line per event. Used to check reproducibility. */
  readonly trace: string[];
  readonly kills: number;
  readonly midHandlerKills: number;
  readonly staleChecks: number;
  readonly outcomes: Record<string, number>;
  readonly jobs: Job[];
}

/**
 * Runs one seeded chaos scenario to completion and checks the invariants of
 * design §3.2 and §4. Throws on the first violated assertion.
 */
async function runChaos(
  seed: number,
  name: string,
  directory: string,
  opened: DatabaseSync[],
): Promise<ChaosReport> {
  const rng = streams(seed);
  const base = new ManualClock(START);
  const scheduler = new ManualScheduler(base);
  const path = join(directory, `${name}.db`);

  // Two connections to one file, each with its own skewed clock: the first
  // runs ahead of true time by leaseMs/2, the second behind it by leaseMs/2.
  const primary = openDatabase(path);
  const secondary = openDatabase(path);
  opened.push(primary, secondary);
  const queues: [Queue, Queue] = [
    new Queue(primary, { clock: skewed(base, LEASE_MS / 2), rng: rng.backoff, leaseMs: LEASE_MS }),
    new Queue(secondary, {
      clock: skewed(base, -LEASE_MS / 2),
      rng: rng.backoff,
      leaseMs: LEASE_MS,
    }),
  ];

  // Jobs arrive during the chaos phase so that workers stay busy when they die.
  let enqueued = 0;
  const enqueueOne = (): void => {
    queues[0].enqueue({
      queue: QUEUE,
      payload: { n: enqueued },
      priority: Math.floor(rng.schedule() * 3),
      runAt: base.now() + Math.floor(rng.schedule() * 3_000),
      maxAttempts: 1 + Math.floor(rng.schedule() * 4),
    });
    enqueued += 1;
  };

  const handler = injectedHandler(scheduler, rng.handlers);
  const live: { id: string; worker: Worker }[] = [];
  let spawned = 0;
  const spawn = (): void => {
    const id = `w${spawned++}`;
    const queue = queues[rng.schedule() < 0.5 ? 0 : 1];
    const worker = new Worker(queue, handler, {
      id,
      queue: QUEUE,
      concurrency: 1 + Math.floor(rng.schedule() * 3),
      pollMs: 100 + Math.floor(rng.schedule() * 300),
      heartbeatMs: Math.floor(LEASE_MS / 3),
      scheduler,
    });
    worker.start();
    live.push({ id, worker });
  };
  /**
   * Kills a worker and returns whether it was in the middle of a handler. A
   * worker holding a live lease is preferred, so most kills land mid-handler;
   * an idle worker is killed only when no lease is live.
   */
  const kill = (): boolean => {
    const holders = new Set(
      primary
        .prepare("SELECT lease_owner FROM jobs WHERE state = 'running'")
        .all()
        .map((row) => text(row.lease_owner)),
    );
    const busy = live.filter((entry) => holders.has(entry.id));
    const pool = busy.length > 0 ? busy : live;
    const victim = pool[Math.floor(rng.schedule() * pool.length)];
    if (victim === undefined) {
      return false;
    }
    live.splice(live.indexOf(victim), 1);
    victim.worker.kill();
    return busy.length > 0;
  };

  spawn();
  spawn();

  let kills = 0;
  let midHandlerKills = 0;
  let staleChecks = 0;

  // Chaos phase: random steps, each followed by random faults.
  for (let elapsed = 0; elapsed < CHAOS_MS; ) {
    const step = 50 + Math.floor(rng.schedule() * 450);
    await advanceSimulation(base, scheduler, step);
    elapsed += step;

    if (live.length > 0 && rng.schedule() < KILL_PROBABILITY) {
      kills += 1;
      if (kill()) {
        midHandlerKills += 1;
      }
      spawn();
    } else if (live.length < MAX_LIVE_WORKERS && rng.schedule() < EXTRA_WORKER_PROBABILITY) {
      spawn();
    }
    if (enqueued < JOBS && rng.schedule() < ENQUEUE_PROBABILITY) {
      enqueueOne();
    }
    if (rng.schedule() < REAP_PROBABILITY) {
      queues[rng.schedule() < 0.5 ? 0 : 1].reclaimExpired();
    }
    const stale = staleTokens(readEvents(primary));
    assertStaleTokensRejected(queues, sample(stale, STALE_SAMPLE, rng.schedule));
    staleChecks += Math.min(stale.length, STALE_SAMPLE);
  }

  // Drain phase: no more faults, so every job must reach a terminal state.
  while (enqueued < JOBS) {
    enqueueOne();
  }
  for (let waited = 0; pendingJobs(queues[0]) > 0; waited += DRAIN_STEP_MS) {
    if (waited > DRAIN_LIMIT_MS) {
      const pending = pendingJobs(queues[0]);
      throw new Error(
        `seed ${seed}: ${pending} jobs still pending after ${DRAIN_LIMIT_MS} ms of drain`,
      );
    }
    if (live.length === 0) {
      spawn();
    }
    await advanceSimulation(base, scheduler, DRAIN_STEP_MS);
  }
  const finalStale = staleTokens(readEvents(primary));
  assertStaleTokensRejected(queues, finalStale);
  staleChecks += finalStale.length;

  for (const { worker } of live.splice(0)) {
    worker.kill();
  }

  const events = readEvents(primary);
  const jobs = Array.from({ length: JOBS }, (_, index) => {
    const job = queues[0].get(index + 1);
    if (job === null) {
      throw new Error(`seed ${seed}: job ${index + 1} is missing`);
    }
    return job;
  });
  const outcomes: Record<string, number> = {};
  for (const event of events) {
    outcomes[event.type] = (outcomes[event.type] ?? 0) + 1;
  }
  return {
    events,
    trace: events.map(
      (event) =>
        `${event.jobId} ${event.type} ${event.worker ?? "-"} ${event.token ?? "-"} ${event.at}`,
    ),
    kills,
    midHandlerKills,
    staleChecks,
    outcomes,
    jobs,
  };
}

/** Up to `count` items chosen without replacement, using `next` as the source. */
function sample<T>(items: readonly T[], count: number, next: Rng): T[] {
  const pool = [...items];
  const picked: T[] = [];
  while (picked.length < count && pool.length > 0) {
    const [item] = pool.splice(Math.floor(next() * pool.length), 1);
    if (item !== undefined) {
      picked.push(item);
    }
  }
  return picked;
}

function pendingJobs(queue: Queue): number {
  return Array.from({ length: JOBS }, (_, index) => queue.get(index + 1))
    .filter((job) => job?.state === "queued" || job?.state === "running").length;
}

/**
 * Handler whose outcome and duration come from the seeded stream. A handler
 * that is aborted (lease lost or worker killed) stops at once with the abort
 * reason and never reports success.
 */
function injectedHandler(scheduler: ManualScheduler, rng: Rng): Handler {
  return (_payload, { signal }) =>
    new Promise<void>((resolve, reject) => {
      const fails = rng() < FAILURE_RATE;
      const delay = 1 + Math.floor(rng() * HANDLER_MAX_MS);
      const cancel = scheduler.schedule(() => {
        if (fails) {
          reject(new Error("injected failure"));
        } else {
          resolve();
        }
      }, delay);
      signal.addEventListener(
        "abort",
        () => {
          cancel();
          reject(signal.reason);
        },
        { once: true },
      );
    });
}

/** Asserts every invariant of design §3.2 and §4 on a finished run. */
function assertInvariants(seed: number, report: ChaosReport): void {
  const { events } = report;
  for (const job of report.jobs) {
    const where = `seed ${seed}, job ${job.id}`;
    expect(["succeeded", "dead"], where).toContain(job.state);
    expect(job.attempts, where).toBeLessThanOrEqual(job.maxAttempts);
    expect(job.attempts, `${where}: attempts`).toBe(
      events.filter((event) => event.jobId === job.id && event.type === "claimed").length,
    );
    const last = events.filter((event) => event.jobId === job.id).at(-1);
    expect(last?.type, where).toBe(job.state === "succeeded" ? "acked" : "dead");
    assertLeaseHistory(job.id, events.filter((event) => event.jobId === job.id));
  }
}

describe("clock skew", () => {
  let directory = "";
  const opened: DatabaseSync[] = [];

  beforeEach(() => {
    directory = mkdtempSync(join(tmpdir(), "jobflow-skew-"));
  });

  afterEach(() => {
    for (const db of opened.splice(0)) {
      db.close();
    }
    rmSync(directory, { recursive: true, force: true });
  });

  it("reclaims a lagging worker's lease early and rejects its stale ack", () => {
    const base = new ManualClock(START);
    const primary = openDatabase(join(directory, "skew.db"));
    const secondary = openDatabase(join(directory, "skew.db"));
    opened.push(primary, secondary);
    const ahead = new Queue(primary, {
      clock: skewed(base, LEASE_MS / 2),
      leaseMs: LEASE_MS,
    });
    const behind = new Queue(secondary, {
      clock: skewed(base, -LEASE_MS / 2),
      leaseMs: LEASE_MS,
    });

    const { job } = ahead.enqueue({ queue: QUEUE, payload: "skew", runAt: START - LEASE_MS });
    const slow = behind.claim(QUEUE, "slow");
    expect(slow).toMatchObject({ jobId: job.id, token: 1 });
    if (slow === null) {
      throw new Error("the lagging worker should have claimed the job");
    }

    // The lagging clock still reads the lease as live, but the leading clock
    // has already passed its expiry.
    base.advance(100);
    expect(behind.get(job.id)?.leaseExpiresAt).toBe(START + LEASE_MS / 2);
    expect(ahead.reclaimExpired(QUEUE)).toBe(1);
    expect(behind.heartbeat(slow)).toBeNull();

    const fast = ahead.claim(QUEUE, "fast");
    expect(fast).toMatchObject({ jobId: job.id, token: 2 });

    expect(behind.ack(slow)).toBe(false);
    expect(behind.fail(slow, "too late")).toBe("stale");
    expect(ahead.ack(slow)).toBe(false);
    expect(fast && ahead.ack(fast)).toBe(true);

    expect(ahead.get(job.id)).toMatchObject({ state: "succeeded", attempts: 2 });
    expect(readEvents(primary).map((event) => `${event.type}:${event.token}`)).toEqual([
      "enqueued:null",
      "claimed:1",
      "expired:1",
      "claimed:2",
      "acked:2",
    ]);
  });
});

describe("chaos: killed workers and skewed clocks", () => {
  let directory = "";
  const opened: DatabaseSync[] = [];

  beforeEach(() => {
    directory = mkdtempSync(join(tmpdir(), "jobflow-chaos-"));
  });

  afterEach(() => {
    for (const db of opened.splice(0)) {
      db.close();
    }
    rmSync(directory, { recursive: true, force: true });
  });

  for (const seed of seeds()) {
    it(`settles every job, with no overlapping leases, for seed ${seed}`, async () => {
      const report = await runChaos(seed, `seed-${seed}`, directory, opened);
      assertInvariants(seed, report);

      // The schedule must have exercised the faults it is meant to cover.
      expect(report.midHandlerKills, "kills of workers with a live lease").toBeGreaterThan(0);
      expect(report.staleChecks, "stale tokens checked").toBeGreaterThan(0);
      expect(report.outcomes.expired ?? 0, "expired leases reclaimed").toBeGreaterThan(0);
      expect(report.outcomes.failed ?? 0, "injected failures").toBeGreaterThan(0);
      expect(report.outcomes.acked ?? 0, "successful acks").toBeGreaterThan(0);
    });
  }

  it("is reproducible: the same seed produces the same event log", async () => {
    const first = await runChaos(1, "replay-first", directory, opened);
    const second = await runChaos(1, "replay-second", directory, opened);
    expect(second.trace).toEqual(first.trace);
    expect(second.kills).toBe(first.kills);
  });
});
