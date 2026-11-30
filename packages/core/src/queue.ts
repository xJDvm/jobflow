/*
 * Queue engine. Every public method that writes is a single SQLite
 * transaction (`BEGIN IMMEDIATE` ... `COMMIT`), so a crash between statements
 * cannot leave a half-applied transition (design §3.1).
 */
import type { DatabaseSync } from "node:sqlite";

import { backoffCeiling, type BackoffPolicy } from "./backoff.js";
import { systemClock, type Clock } from "./clock.js";
import type { Rng } from "./random.js";

const DEFAULT_LEASE_MS = 30_000;
const DEFAULT_MAX_ATTEMPTS = 5;
const DEFAULT_MAX_PAYLOAD_BYTES = 64 * 1024;
const DEFAULT_BACKOFF: BackoffPolicy = { baseMs: 1_000, capMs: 60_000 };

const QUEUE_NAME_PATTERN = /^[a-z0-9_-]{1,64}$/;
/** Longest idempotency key and lease owner, in Unicode code points. */
const MAX_TEXT_CHARACTERS = 128;

const INSERT_JOB = `
  INSERT INTO jobs (queue, payload, priority, state, attempts, max_attempts, run_at, idempotency_key, created_at, updated_at)
  VALUES (?, ?, ?, 'queued', 0, ?, ?, ?, ?, ?)
  RETURNING *
`;
const SELECT_JOB_BY_ID = "SELECT * FROM jobs WHERE id = ?";
const SELECT_JOB_BY_KEY = "SELECT * FROM jobs WHERE queue = ? AND idempotency_key = ?";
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
      maxAttempts: positiveInteger(options.maxAttempts ?? DEFAULT_MAX_ATTEMPTS, "maxAttempts"),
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
    const payload = serializePayload(input.payload, this.#options.maxPayloadBytes);
    const priority = safeInteger(input.priority ?? 0, "priority");
    const runAt = safeInteger(input.runAt ?? now, "runAt");
    const maxAttempts = positiveInteger(
      input.maxAttempts ?? this.#options.maxAttempts,
      "maxAttempts",
    );
    const key =
      input.idempotencyKey === undefined ? null : validateText(input.idempotencyKey, "idempotencyKey");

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
      const row = this.#db.prepare(CLAIM_JOB).get(worker, expiresAt, now, name, now);
      if (row === undefined) {
        return null;
      }
      const job = rowToJob(row);
      if (job.leaseToken === null) {
        throw new Error("claimed job has no lease token");
      }
      this.#db.prepare(INSERT_CLAIM_EVENT).run(job.id, worker, job.leaseToken, now);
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
   * Reads one job.
   * @param id Job identifier.
   * @returns The job, or `null` if no job has this id.
   */
  get(id: number): Job | null {
    const row = this.#db.prepare(SELECT_JOB_BY_ID).get(id);
    return row === undefined ? null : rowToJob(row);
  }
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
 * 1 to {@link MAX_TEXT_CHARACTERS} code points.
 */
function validateText(value: unknown, name: string): string {
  if (typeof value !== "string") {
    throw new InvalidJobError(`${name} must be a string`);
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
    throw new InvalidJobError("payload is not JSON-serializable", { cause: error });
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
  if (value !== "queued" && value !== "running" && value !== "succeeded" && value !== "dead") {
    throw new Error(`jobs.state has unknown value ${value}`);
  }
  return value;
}

function readNullable<T>(row: Row, column: string, read: (row: Row, column: string) => T): T | null {
  return row[column] === null ? null : read(row, column);
}
