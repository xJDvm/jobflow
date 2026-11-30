/*
 * Queue engine. Every public method that writes is a single SQLite
 * transaction (`BEGIN IMMEDIATE` ... `COMMIT`), so a crash between statements
 * cannot leave a half-applied transition (design §3.1).
 */
import type { DatabaseSync } from "node:sqlite";

import { backoffCeiling, backoffDelay, type BackoffPolicy } from "./backoff.js";
import { systemClock, type Clock } from "./clock.js";
import type { Rng } from "./random.js";

const DEFAULT_LEASE_MS = 30_000;
const DEFAULT_MAX_ATTEMPTS = 5;
const DEFAULT_MAX_PAYLOAD_BYTES = 64 * 1024;
const DEFAULT_BACKOFF: BackoffPolicy = { baseMs: 1_000, capMs: 60_000 };

const QUEUE_NAME_PATTERN = /^[a-z0-9_-]{1,64}$/;
/** Longest idempotency key and lease owner, in Unicode code points. */
const MAX_TEXT_CHARACTERS = 128;
/** Largest error message accepted by {@link Queue.fail}, in UTF-8 bytes. */
const MAX_ERROR_BYTES = 64 * 1024;
/** Longest error text stored in `jobs.last_error`, in UTF-8 bytes (design §6). */
const MAX_LAST_ERROR_BYTES = 1024;
const DEFAULT_LIST_LIMIT = 50;
const MAX_LIST_LIMIT = 200;

const INSERT_JOB = `
  INSERT INTO jobs (queue, payload, priority, state, attempts, max_attempts, run_at, idempotency_key, created_at, updated_at)
  VALUES (?, ?, ?, 'queued', 0, ?, ?, ?, ?, ?)
  RETURNING *
`;
const SELECT_JOB_BY_ID = "SELECT * FROM jobs WHERE id = ?";
const SELECT_JOB_BY_KEY =
  "SELECT * FROM jobs WHERE queue = ? AND idempotency_key = ?";
const INSERT_EVENT = `
  INSERT INTO job_events (job_id, type, worker, token, at, detail)
  VALUES (?, 'enqueued', NULL, NULL, ?, NULL)
`;
/**
 * Picks the first claimable job of a queue and leases it in one statement. The
 * subquery applies the claim order; the outer guard keeps the update
 * conditional on the job still being queued.
 */
const CLAIM_JOB = `
  UPDATE jobs
  SET state = 'running',
      attempts = attempts + 1,
      lease_token = COALESCE(lease_token, 0) + 1,
      lease_owner = ?,
      lease_expires_at = ?,
      updated_at = ?
  WHERE id = (
    SELECT id FROM jobs
    WHERE queue = ? AND state = 'queued' AND run_at <= ?
    ORDER BY priority DESC, run_at ASC, id ASC
    LIMIT 1
  )
    AND state = 'queued'
  RETURNING *
`;
const INSERT_CLAIM_EVENT = `
  INSERT INTO job_events (job_id, type, worker, token, at, detail)
  VALUES (?, 'claimed', ?, ?, ?, NULL)
`;
const INSERT_TYPED_EVENT = `
  INSERT INTO job_events (job_id, type, worker, token, at, detail)
  VALUES (?, ?, ?, ?, ?, ?)
`;
/**
 * Guards on the lease: the row must still be running under this fencing token,
 * and the lease must not have expired (design §1). An expired lease is rejected
 * even before the reaper has reclaimed it.
 */
const SELECT_RUNNING_LEASE = `
  SELECT * FROM jobs
  WHERE id = ? AND state = 'running' AND lease_token = ? AND lease_expires_at > ?
`;
/** Extends a lease only while it is still live (not expired, same token). */
const HEARTBEAT_JOB = `
  UPDATE jobs
  SET lease_expires_at = ?, updated_at = ?
  WHERE id = ? AND state = 'running' AND lease_token = ? AND lease_expires_at > ?
  RETURNING lease_expires_at
`;
const SELECT_EXPIRED_LEASES = `
  SELECT id, queue, lease_owner, lease_token, attempts, max_attempts
  FROM jobs
  WHERE state = 'running' AND lease_expires_at <= ?
  ORDER BY id
`;
const SELECT_EXPIRED_LEASES_IN_QUEUE = `
  SELECT id, queue, lease_owner, lease_token, attempts, max_attempts
  FROM jobs
  WHERE state = 'running' AND lease_expires_at <= ? AND queue = ?
  ORDER BY id
`;
/** Returns an expired job to `queued` and clears its lease owner and expiry. */
const REQUEUE_EXPIRED_JOB = `
  UPDATE jobs
  SET state = 'queued', run_at = ?, lease_owner = NULL, lease_expires_at = NULL, updated_at = ?
  WHERE id = ? AND state = 'running'
`;
/**
 * Moves an expired job whose attempts are exhausted to `dead`. An error already
 * recorded by an earlier failed attempt is kept; `'lease expired'` fills it
 * only when there is none.
 */
const EXPIRE_JOB_TO_DEAD = `
  UPDATE jobs
  SET state = 'dead', lease_expires_at = NULL, last_error = COALESCE(last_error, ?),
      finished_at = ?, updated_at = ?
  WHERE id = ? AND state = 'running'
`;
const ACK_JOB = `
  UPDATE jobs
  SET state = 'succeeded', lease_expires_at = NULL, finished_at = ?, updated_at = ?
  WHERE id = ? AND state = 'running' AND lease_token = ? AND lease_expires_at > ?
  RETURNING *
`;
const RETRY_JOB = `
  UPDATE jobs
  SET state = 'queued', run_at = ?, lease_expires_at = NULL, last_error = ?, updated_at = ?
  WHERE id = ? AND state = 'running' AND lease_token = ?
`;
const DEAD_JOB = `
  UPDATE jobs
  SET state = 'dead', lease_expires_at = NULL, last_error = ?, finished_at = ?, updated_at = ?
  WHERE id = ? AND state = 'running' AND lease_token = ?
`;
const SELECT_DEAD_JOBS = `
  SELECT * FROM jobs WHERE state = 'dead'
  ORDER BY finished_at DESC, id DESC
  LIMIT ?
`;
const SELECT_DEAD_JOBS_IN_QUEUE = `
  SELECT * FROM jobs WHERE state = 'dead' AND queue = ?
  ORDER BY finished_at DESC, id DESC
  LIMIT ?
`;
/** Moves a dead job back to `queued`. The fencing token is kept so it keeps increasing. */
const RETRY_DEAD_JOB = `
  UPDATE jobs
  SET state = 'queued', attempts = 0, run_at = ?, lease_owner = NULL,
      lease_expires_at = NULL, finished_at = NULL, updated_at = ?
  WHERE id = ? AND state = 'dead'
  RETURNING id
`;
/**
 * Counts jobs per queue and state in one read, and counts the running jobs
 * whose lease has expired at the bound time. Expiry uses the same `<= now`
 * boundary as reclaim.
 */
const SELECT_STATS = `
  SELECT queue, state, COUNT(*) AS jobs,
         SUM(CASE WHEN state = 'running' AND lease_expires_at <= ? THEN 1 ELSE 0 END) AS stuck,
         (SELECT COUNT(*) FROM job_events WHERE type = 'expired') AS reclaimed
  FROM jobs
  GROUP BY queue, state
  ORDER BY queue, state
`;

/** Configuration of a {@link Queue}. Every field is optional. */
export interface QueueOptions {
  /** Source of time. Defaults to the system clock. */
  clock?: Clock;
  /** Source of randomness for jitter. Defaults to `Math.random`. */
  rng?: Rng;
  /** Lease duration in milliseconds (positive safe integer). Default 30 000. */
  leaseMs?: number;
  /** Retry schedule after failures. Default `{ baseMs: 1000, capMs: 60000 }`. */
  backoff?: BackoffPolicy;
  /** Default attempt limit for jobs that do not set one. Default 5. */
  maxAttempts?: number;
  /** Largest accepted payload, in UTF-8 bytes of its JSON text. Default 64 KiB. */
  maxPayloadBytes?: number;
}

/** Parameters of {@link Queue.enqueue}. */
export interface EnqueueInput {
  /** Queue name matching `^[a-z0-9_-]{1,64}$`. */
  queue: string;
  /** JSON-serializable payload, stored as text and never evaluated. */
  payload: unknown;
  /** Higher values are claimed first. Default 0. */
  priority?: number;
  /** Epoch milliseconds before which the job is not claimable. Default `clock.now()`. */
  runAt?: number;
  /** Attempt limit for this job. Default is the queue's `maxAttempts`. */
  maxAttempts?: number;
  /** At most 128 characters. A second enqueue with the same key in the same queue returns the existing job. */
  idempotencyKey?: string;
}

/** Lifecycle state of a job. `dead` is the dead-letter queue. */
export type JobState = "queued" | "running" | "succeeded" | "dead";

/** A job as stored in the `jobs` table, with camelCase field names. */
export interface Job {
  id: number;
  queue: string;
  payload: unknown;
  state: JobState;
  priority: number;
  attempts: number;
  maxAttempts: number;
  /** Epoch milliseconds before which the job is not claimable. */
  runAt: number;
  leaseOwner: string | null;
  /** Fencing token of the current or last lease; strictly increases per job. */
  leaseToken: number | null;
  leaseExpiresAt: number | null;
  idempotencyKey: string | null;
  lastError: string | null;
  createdAt: number;
  updatedAt: number;
  finishedAt: number | null;
}

/**
 * A job leased to one worker. The `token` is the fencing token of this attempt:
 * later writes that carry an older token must be rejected.
 */
export interface Lease {
  /** Identifier of the leased job. */
  jobId: number;
  /** Fencing token of this lease. Strictly increases across leases of a job. */
  token: number;
  /** Worker that holds the lease. */
  owner: string;
  /** Epoch milliseconds after which the lease may be reclaimed. */
  expiresAt: number;
  /** Attempt number of this lease, counted from 1. */
  attempt: number;
  /** Decoded payload of the job. */
  payload: unknown;
  /** Queue the job belongs to. */
  queue: string;
}

/**
 * Result of {@link Queue.fail}: `retry` if the job was requeued with a backoff
 * delay, `dead` if its attempts are exhausted, `stale` if the lease was lost.
 */
export type FailOutcome = "retry" | "dead" | "stale";

/** Number of jobs in each lifecycle state. Every state is present, zero when empty. */
export type StateCounts = Record<JobState, number>;

/** Job counts of one queue, from {@link QueueStats.byQueue}. */
export interface QueueCounts {
  /** Queue name. */
  queue: string;
  /** Jobs of this queue in each state. */
  counts: StateCounts;
}

/** Snapshot of the queue returned by {@link Queue.stats}. */
export interface QueueStats {
  /** Jobs in each state, summed over all queues. `byState.dead` is the dead-letter count. */
  byState: StateCounts;
  /** Jobs in each state per queue, for every queue that has jobs, sorted by name. */
  byQueue: QueueCounts[];
  /**
   * Running jobs whose lease had expired at the time of the snapshot but were
   * not yet reclaimed. Reading the stats never reclaims them.
   */
  stuck: number;
  /**
   * Total number of expired leases reclaimed so far, from the `expired` events
   * in `job_events`. It only grows. Claims reclaim expired leases too, so this
   * counts reclaims by both {@link Queue.claim} and {@link Queue.reclaimExpired}.
   */
  reclaimed: number;
}

/** Event types recorded in `job_events`. */
type EventType =
  | "enqueued"
  | "claimed"
  | "acked"
  | "failed"
  | "expired"
  | "dead"
  | "retried";

/** Error message stored in `last_error` when an expired lease exhausts the job's attempts. */
const LEASE_EXPIRED_ERROR = "lease expired";

/** Thrown when an input fails validation (names, keys, numbers, payload shape). */
export class InvalidJobError extends Error {
  /**
   * @param message Human-readable description of the rejected field.
   * @param options Standard error options, such as `cause`.
   */
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "InvalidJobError";
  }
}

/** Thrown when a serialized payload exceeds the queue's byte limit. */
export class PayloadTooLargeError extends Error {
  /** Size of the rejected payload in UTF-8 bytes. */
  readonly bytes: number;
  /** The configured limit in UTF-8 bytes. */
  readonly limit: number;

  /**
   * @param bytes Size of the rejected payload in UTF-8 bytes.
   * @param limit The configured limit in UTF-8 bytes.
   */
  constructor(bytes: number, limit: number) {
    super(`payload is ${bytes} bytes, the limit is ${limit} bytes`);
    this.name = "PayloadTooLargeError";
    this.bytes = bytes;
    this.limit = limit;
  }
}

/**
 * Thrown by callers that find their lease gone (for example a worker whose
 * heartbeat returned `null`) and must abandon the job. The queue itself reports
 * lost leases through return values and does not throw this error.
 */
export class LeaseLostError extends Error {
  /** Identifier of the job whose lease was lost. */
  readonly jobId: number;

  /**
   * @param jobId Identifier of the job whose lease was lost.
   * @param options Standard error options, such as `cause`.
   */
  constructor(jobId: number, options?: ErrorOptions) {
    super(`lease on job ${jobId} was lost`, options);
    this.name = "LeaseLostError";
    this.jobId = jobId;
  }
}

interface ResolvedOptions {
  clock: Clock;
  rng: Rng;
  leaseMs: number;
  backoff: BackoffPolicy;
  maxAttempts: number;
  maxPayloadBytes: number;
}

type Row = Readonly<Record<string, unknown>>;

/**
 * Durable job queue on top of an open jobflow database (see
 * {@link openDatabase}). Instances are cheap; several may share one database.
 */
export class Queue {
  readonly #db: DatabaseSync;
  readonly #options: ResolvedOptions;

  /**
   * @param db An open connection with the jobflow schema applied.
   * @param options Queue configuration; omitted fields use the defaults.
   * @throws RangeError if a numeric option is not a positive safe integer, or
   *   the backoff policy is invalid.
   */
  constructor(db: DatabaseSync, options: QueueOptions = {}) {
    const backoff = options.backoff ?? DEFAULT_BACKOFF;
    backoffCeiling(1, backoff);
    this.#db = db;
    this.#options = {
      clock: options.clock ?? systemClock,
      rng: options.rng ?? Math.random,
      leaseMs: positiveInteger(options.leaseMs ?? DEFAULT_LEASE_MS, "leaseMs"),
      backoff,
      maxAttempts: positiveInteger(
        options.maxAttempts ?? DEFAULT_MAX_ATTEMPTS,
        "maxAttempts",
      ),
      maxPayloadBytes: positiveInteger(
        options.maxPayloadBytes ?? DEFAULT_MAX_PAYLOAD_BYTES,
        "maxPayloadBytes",
      ),
    };
  }

  /**
   * Adds a job to a queue. If `idempotencyKey` is set and the queue already
   * holds a job with that key, nothing is inserted and the existing job is
   * returned with `created: false`.
   *
   * @param input The job to add. See {@link EnqueueInput}.
   * @returns The stored job and whether this call created it.
   * @throws InvalidJobError if the queue name, key, priority, runAt, maxAttempts
   *   or payload is invalid.
   * @throws PayloadTooLargeError if the payload exceeds `maxPayloadBytes`.
   */
  enqueue(input: EnqueueInput): { job: Job; created: boolean } {
    const now = this.#options.clock.now();
    const queue = validateQueueName(input.queue);
    const payload = serializePayload(
      input.payload,
      this.#options.maxPayloadBytes,
    );
    const priority = safeInteger(input.priority ?? 0, "priority");
    const runAt = safeInteger(input.runAt ?? now, "runAt");
    const maxAttempts = positiveInteger(
      input.maxAttempts ?? this.#options.maxAttempts,
      "maxAttempts",
    );
    const key =
      input.idempotencyKey === undefined
        ? null
        : validateText(input.idempotencyKey, "idempotencyKey");

    return runImmediate(this.#db, () => {
      if (key !== null) {
        const existing = this.#db.prepare(SELECT_JOB_BY_KEY).get(queue, key);
        if (existing !== undefined) {
          return { job: rowToJob(existing), created: false };
        }
      }
      const row = this.#db
        .prepare(INSERT_JOB)
        .get(queue, payload, priority, maxAttempts, runAt, key, now, now);
      if (row === undefined) {
        throw new Error("INSERT ... RETURNING produced no row");
      }
      const job = rowToJob(row);
      this.#db.prepare(INSERT_EVENT).run(job.id, now);
      return { job, created: true };
    });
  }

  /**
   * Leases the next claimable job of a queue to `owner`. The job is the first
   * `queued` row with `run_at <= now` ordered by priority (higher first), then
   * `run_at`, then id. Claiming sets it to `running`, increments `attempts`,
   * assigns a fresh fencing token and records a `claimed` event.
   *
   * Before selecting, the same transaction reclaims the queue's expired leases
   * (see {@link Queue.reclaimExpired}), so a job whose worker died is claimable
   * in the same call that observes it. The order is reclaim, then select, then
   * lease; the whole sequence is one `BEGIN IMMEDIATE` transaction.
   *
   * @param queue Queue name matching `^[a-z0-9_-]{1,64}$`.
   * @param owner Name of the claiming worker, 1 to 128 characters.
   * @returns The lease, or `null` if no job is claimable in the queue.
   * @throws InvalidJobError if the queue name or owner is invalid, or the lease
   *   expiry is not a safe integer.
   */
  claim(queue: string, owner: string): Lease | null {
    const now = this.#options.clock.now();
    const name = validateQueueName(queue);
    const worker = validateText(owner, "owner");
    const expiresAt = safeInteger(now + this.#options.leaseMs, "lease expiry");

    return runImmediate(this.#db, () => {
      reclaimExpiredLeases(this.#db, now, name);
      const row = this.#db
        .prepare(CLAIM_JOB)
        .get(worker, expiresAt, now, name, now);
      if (row === undefined) {
        return null;
      }
      const job = rowToJob(row);
      if (job.leaseToken === null) {
        throw new Error("claimed job has no lease token");
      }
      this.#db
        .prepare(INSERT_CLAIM_EVENT)
        .run(job.id, worker, job.leaseToken, now);
      return {
        jobId: job.id,
        token: job.leaseToken,
        owner: worker,
        expiresAt,
        attempt: job.attempts,
        payload: job.payload,
        queue: job.queue,
      };
    });
  }

  /**
   * Extends a live lease to `now + leaseMs`. The lease is live while the job is
   * `running` under the given fencing token and its expiry is still in the
   * future. A heartbeat that arrives exactly at the expiry instant is too late.
   * Heartbeats do not add events to `job_events`.
   *
   * @param lease The job id and fencing token of the lease to extend.
   * @returns The new expiry in epoch milliseconds, or `null` if the lease is
   *   no longer live (expired, reclaimed or superseded). Nothing changes then.
   * @throws InvalidJobError if `now + leaseMs` is not a safe integer.
   */
  heartbeat(lease: Pick<Lease, "jobId" | "token">): number | null {
    const now = this.#options.clock.now();
    const expiresAt = safeInteger(now + this.#options.leaseMs, "lease expiry");

    return runImmediate<number | null>(this.#db, () => {
      const row = this.#db
        .prepare(HEARTBEAT_JOB)
        .get(expiresAt, now, lease.jobId, lease.token, now);
      return row === undefined ? null : readInteger(row, "lease_expires_at");
    });
  }

  /**
   * Reads one job.
   * @param id Job identifier.
   * @returns The job, or `null` if no job has this id.
   */
  get(id: number): Job | null {
    const row = this.#db.prepare(SELECT_JOB_BY_ID).get(id);
    return row === undefined ? null : rowToJob(row);
  }

  /**
   * Marks a leased job as succeeded. Only the holder of the current fencing
   * token can do this, and only while the lease is unexpired: a stale or expired
   * lease changes nothing, even if no other worker has reclaimed the job yet.
   *
   * @param lease The job id and fencing token of the lease being acknowledged.
   * @returns `true` if the job was running under that token with a live lease
   *   and is now `succeeded`, `false` otherwise.
   */
  ack(lease: Pick<Lease, "jobId" | "token">): boolean {
    const now = this.#options.clock.now();
    return runImmediate<boolean>(this.#db, () => {
      const row = this.#db
        .prepare(ACK_JOB)
        .get(now, now, lease.jobId, lease.token, now);
      if (row === undefined) {
        return false;
      }
      const job = rowToJob(row);
      recordEvent(
        this.#db,
        job.id,
        "acked",
        job.leaseOwner,
        job.leaseToken,
        now,
        null,
      );
      return true;
    });
  }

  /**
   * Reports a failed attempt. While attempts remain, the job goes back to
   * `queued` with `run_at = now + backoffDelay(attempts)`, drawn from the
   * injected rng. Once `attempts` reaches `maxAttempts`, the job moves to the
   * dead-letter queue. `last_error` keeps the first 1 KiB of the message, cut
   * on a character boundary.
   *
   * @param lease The job id and fencing token of the failing lease.
   * @param error Description of the failure, at most 64 KiB in UTF-8.
   * @returns `'retry'`, `'dead'`, or `'stale'` when the lease was lost or has
   *   expired (nothing changes in that case).
   * @throws InvalidJobError if `error` is not a string or exceeds 64 KiB.
   */
  fail(lease: Pick<Lease, "jobId" | "token">, error: string): FailOutcome {
    const message = validateError(error);
    const lastError = truncateUtf8(stripNul(message), MAX_LAST_ERROR_BYTES);
    const now = this.#options.clock.now();

    return runImmediate<FailOutcome>(this.#db, () => {
      const row = this.#db
        .prepare(SELECT_RUNNING_LEASE)
        .get(lease.jobId, lease.token, now);
      if (row === undefined) {
        return "stale";
      }
      const job = rowToJob(row);
      recordEvent(
        this.#db,
        job.id,
        "failed",
        job.leaseOwner,
        lease.token,
        now,
        lastError,
      );
      if (job.attempts < job.maxAttempts) {
        const delay = backoffDelay(
          job.attempts,
          this.#options.backoff,
          this.#options.rng,
        );
        const runAt = safeInteger(now + delay, "retry time");
        this.#db
          .prepare(RETRY_JOB)
          .run(runAt, lastError, now, job.id, lease.token);
        return "retry";
      }
      this.#db.prepare(DEAD_JOB).run(lastError, now, now, job.id, lease.token);
      recordEvent(
        this.#db,
        job.id,
        "dead",
        job.leaseOwner,
        lease.token,
        now,
        null,
      );
      return "dead";
    });
  }

  /**
   * Takes back the leases that expired without an ack or fail (a crashed or
   * stalled worker). Each running job whose `lease_expires_at <= now` is
   * requeued with `run_at = now` and its lease owner and expiry cleared, or moved
   * to `dead` if `attempts >= max_attempts`. The fencing token is kept, so the
   * next lease gets a higher one and the old holder's writes are rejected. Each
   * reclaimed job records an `expired` event; a job that goes dead also records
   * a `dead` event, as {@link Queue.fail} does.
   *
   * @param queue Restrict the reclaim to one queue. Omit it to reclaim in all queues.
   * @returns The number of jobs reclaimed.
   * @throws InvalidJobError if the queue name is invalid.
   */
  reclaimExpired(queue?: string): number {
    const now = this.#options.clock.now();
    const name = queue === undefined ? undefined : validateQueueName(queue);
    return runImmediate(this.#db, () =>
      reclaimExpiredLeases(this.#db, now, name),
    );
  }

  /**
   * Lists jobs in the dead-letter queue, most recently dead first.
   *
   * @param queue Restrict the listing to one queue. Omit it to list all queues.
   * @param limit Maximum number of jobs, an integer from 1 to 200. Default 50.
   * @returns The matching jobs, possibly fewer than `limit`.
   * @throws InvalidJobError if the queue name or the limit is invalid.
   */
  listDead(queue?: string, limit = DEFAULT_LIST_LIMIT): Job[] {
    const name = queue === undefined ? undefined : validateQueueName(queue);
    const max = boundedInteger(limit, "limit", 1, MAX_LIST_LIMIT);
    return runImmediate(this.#db, () => {
      const rows =
        name === undefined
          ? this.#db.prepare(SELECT_DEAD_JOBS).all(max)
          : this.#db.prepare(SELECT_DEAD_JOBS_IN_QUEUE).all(name, max);
      return rows.map((row) => rowToJob(row));
    });
  }

  /**
   * Returns a dead job to the queue as if it were new: `attempts` becomes 0,
   * `run_at` becomes now and the lease is cleared. The fencing token is kept,
   * so tokens still strictly increase.
   *
   * @param id Identifier of the dead job.
   * @returns `true` if the job was dead and is now queued, `false` otherwise.
   */
  retryDead(id: number): boolean {
    const now = this.#options.clock.now();
    return runImmediate<boolean>(this.#db, () => {
      const row = this.#db.prepare(RETRY_DEAD_JOB).get(now, now, id);
      if (row === undefined) {
        return false;
      }
      recordEvent(this.#db, id, "retried", null, null, now, null);
      return true;
    });
  }

  /**
   * Summarizes the jobs by state, by queue, as stuck and as reclaimed. The
   * snapshot is one read-only SQL statement, so it sees a consistent state of
   * the database. It does not reclaim anything.
   *
   * @param now Epoch milliseconds used to decide which leases have expired.
   *   Default: the clock's current time.
   * @returns The counts. Every state appears in `byState`, even at zero.
   * @throws InvalidJobError if `now` is not a safe integer.
   */
  stats(now?: number): QueueStats {
    const at = safeInteger(now ?? this.#options.clock.now(), "now");
    const rows = this.#db.prepare(SELECT_STATS).all(at);
    const byState = emptyCounts();
    const byQueue: QueueCounts[] = [];
    let stuck = 0;
    for (const row of rows) {
      const queue = readText(row, "queue");
      const state = readState(row);
      const jobs = readInteger(row, "jobs");
      stuck += readInteger(row, "stuck");
      byState[state] += jobs;
      let entry = byQueue[byQueue.length - 1];
      if (entry === undefined || entry.queue !== queue) {
        entry = { queue, counts: emptyCounts() };
        byQueue.push(entry);
      }
      entry.counts[state] += jobs;
    }
    // The subquery is uncorrelated, so every row carries the same count. No
    // rows means no jobs, and events always reference a job, so none either.
    const [first] = rows;
    const reclaimed = first === undefined ? 0 : readInteger(first, "reclaimed");
    return { byState, byQueue, stuck, reclaimed };
  }
}

function emptyCounts(): StateCounts {
  return { queued: 0, running: 0, succeeded: 0, dead: 0 };
}

/**
 * Runs `work` inside `BEGIN IMMEDIATE`, committing on success and rolling back
 * if it throws. `IMMEDIATE` takes the write lock up front, so check-then-insert
 * sequences inside `work` cannot interleave with another connection.
 */
function runImmediate<T>(db: DatabaseSync, work: () => T): T {
  db.exec("BEGIN IMMEDIATE");
  try {
    const result = work();
    db.exec("COMMIT");
    return result;
  } catch (error) {
    if (db.isTransaction) {
      db.exec("ROLLBACK");
    }
    throw error;
  }
}

function validateQueueName(value: unknown): string {
  if (typeof value !== "string" || !QUEUE_NAME_PATTERN.test(value)) {
    throw new InvalidJobError(`queue must match ${QUEUE_NAME_PATTERN.source}`);
  }
  return value;
}

/**
 * Checks a short free-text field (idempotency key, lease owner): a string of
 * 1 to {@link MAX_TEXT_CHARACTERS} code points with no NUL character. SQLite
 * text ends at the first NUL when read back, so `"a\0b"` would otherwise read
 * as `"a"` and collide with it.
 */
function validateText(value: unknown, name: string): string {
  if (typeof value !== "string") {
    throw new InvalidJobError(`${name} must be a string`);
  }
  if (value.includes("\u0000")) {
    throw new InvalidJobError(`${name} must not contain NUL (U+0000) characters`);
  }
  const characters = Array.from(value).length;
  if (characters < 1 || characters > MAX_TEXT_CHARACTERS) {
    throw new InvalidJobError(
      `${name} must have between 1 and ${MAX_TEXT_CHARACTERS} characters, got ${characters}`,
    );
  }
  return value;
}

/**
 * Serializes a payload to JSON and enforces the byte limit.
 * @returns The JSON text, which is what gets stored.
 */
function serializePayload(payload: unknown, maxBytes: number): string {
  let json: string | undefined;
  try {
    json = JSON.stringify(payload);
  } catch (error) {
    throw new InvalidJobError("payload is not JSON-serializable", {
      cause: error,
    });
  }
  if (json === undefined) {
    throw new InvalidJobError("payload is not JSON-serializable");
  }
  const bytes = Buffer.byteLength(json, "utf8");
  if (bytes > maxBytes) {
    throw new PayloadTooLargeError(bytes, maxBytes);
  }
  return json;
}

/**
 * Checks an error message passed to {@link Queue.fail}: a string of at most
 * {@link MAX_ERROR_BYTES} UTF-8 bytes. Longer messages are rejected rather than
 * silently cut, so callers learn that their error was not recorded in full.
 */
function validateError(value: unknown): string {
  if (typeof value !== "string") {
    throw new InvalidJobError("error must be a string");
  }
  const bytes = Buffer.byteLength(value, "utf8");
  if (bytes > MAX_ERROR_BYTES) {
    throw new InvalidJobError(
      `error is ${bytes} bytes, the limit is ${MAX_ERROR_BYTES} bytes`,
    );
  }
  return value;
}

/**
 * Replaces NUL characters with U+FFFD. SQLite text ends at the first NUL when
 * it is read back, so a stored message would otherwise lose everything after
 * it without any error.
 */
function stripNul(text: string): string {
  return text.replaceAll("\u0000", "�");
}

/**
 * Returns the longest prefix of `text` whose UTF-8 encoding fits in `maxBytes`.
 * Cuts only between code points, so no multi-byte character is split and the
 * result is always valid text.
 */
function truncateUtf8(text: string, maxBytes: number): string {
  let bytes = 0;
  let end = 0;
  for (const character of text) {
    bytes += Buffer.byteLength(character, "utf8");
    if (bytes > maxBytes) {
      break;
    }
    end += character.length;
  }
  return text.slice(0, end);
}

function boundedInteger(
  value: unknown,
  name: string,
  min: number,
  max: number,
): number {
  const integer = safeInteger(value, name);
  if (integer < min || integer > max) {
    throw new InvalidJobError(
      `${name} must be between ${min} and ${max}, got ${integer}`,
    );
  }
  return integer;
}

/** Appends one row to `job_events`. Must run inside the caller's transaction. */
function recordEvent(
  db: DatabaseSync,
  jobId: number,
  type: EventType,
  worker: string | null,
  token: number | null,
  at: number,
  detail: string | null,
): void {
  db.prepare(INSERT_TYPED_EVENT).run(jobId, type, worker, token, at, detail);
}

/**
 * Reclaims expired leases of one queue, or of all queues when `queue` is
 * undefined. Must run inside the caller's transaction. Rows are read first and
 * then updated one by one, so each job gets its own `expired` event with the
 * owner and token of the lease that expired.
 * @returns The number of jobs reclaimed.
 */
function reclaimExpiredLeases(
  db: DatabaseSync,
  now: number,
  queue: string | undefined,
): number {
  const rows =
    queue === undefined
      ? db.prepare(SELECT_EXPIRED_LEASES).all(now)
      : db.prepare(SELECT_EXPIRED_LEASES_IN_QUEUE).all(now, queue);
  for (const row of rows) {
    const id = readInteger(row, "id");
    const owner = readNullable(row, "lease_owner", readText);
    const token = readNullable(row, "lease_token", readInteger);
    recordEvent(db, id, "expired", owner, token, now, null);
    if (readInteger(row, "attempts") < readInteger(row, "max_attempts")) {
      db.prepare(REQUEUE_EXPIRED_JOB).run(now, now, id);
    } else {
      db.prepare(EXPIRE_JOB_TO_DEAD).run(LEASE_EXPIRED_ERROR, now, now, id);
      recordEvent(db, id, "dead", owner, token, now, null);
    }
  }
  return rows.length;
}

function safeInteger(value: unknown, name: string): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value)) {
    throw new InvalidJobError(`${name} must be a safe integer`);
  }
  return value;
}

function positiveInteger(value: unknown, name: string): number {
  const integer = safeInteger(value, name);
  if (integer < 1) {
    throw new InvalidJobError(`${name} must be at least 1, got ${integer}`);
  }
  return integer;
}

function rowToJob(row: Row): Job {
  return {
    id: readInteger(row, "id"),
    queue: readText(row, "queue"),
    payload: JSON.parse(readText(row, "payload")) as unknown,
    state: readState(row),
    priority: readInteger(row, "priority"),
    attempts: readInteger(row, "attempts"),
    maxAttempts: readInteger(row, "max_attempts"),
    runAt: readInteger(row, "run_at"),
    leaseOwner: readNullable(row, "lease_owner", readText),
    leaseToken: readNullable(row, "lease_token", readInteger),
    leaseExpiresAt: readNullable(row, "lease_expires_at", readInteger),
    idempotencyKey: readNullable(row, "idempotency_key", readText),
    lastError: readNullable(row, "last_error", readText),
    createdAt: readInteger(row, "created_at"),
    updatedAt: readInteger(row, "updated_at"),
    finishedAt: readNullable(row, "finished_at", readInteger),
  };
}

function readInteger(row: Row, column: string): number {
  const value = row[column];
  if (typeof value !== "number" || !Number.isSafeInteger(value)) {
    throw new Error(`jobs.${column} is not an integer`);
  }
  return value;
}

function readText(row: Row, column: string): string {
  const value = row[column];
  if (typeof value !== "string") {
    throw new Error(`jobs.${column} is not text`);
  }
  return value;
}

function readState(row: Row): JobState {
  const value = readText(row, "state");
  if (
    value !== "queued" &&
    value !== "running" &&
    value !== "succeeded" &&
    value !== "dead"
  ) {
    throw new Error(`jobs.state has unknown value ${value}`);
  }
  return value;
}

function readNullable<T>(
  row: Row,
  column: string,
  read: (row: Row, column: string) => T,
): T | null {
  return row[column] === null ? null : read(row, column);
}
