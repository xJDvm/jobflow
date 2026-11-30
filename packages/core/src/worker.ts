/**
 * In-process worker runner. A {@link Worker} claims jobs from a {@link Queue},
 * runs a {@link Handler} for each one, keeps the lease alive with heartbeats and
 * settles it with an ack or a fail. Delivery is at-least-once, so handlers
 * should be idempotent.
 */
import {
  InvalidJobError,
  LeaseLostError,
  type Lease,
  type Queue,
} from "./queue.js";

/** Arguments a {@link Handler} receives besides the payload. */
export interface HandlerContext {
  /** Attempt number of this lease, counted from 1. */
  attempt: number;
  /**
   * Aborted when a heartbeat reports the lease lost, or when the worker is
   * killed. Its outcome is discarded in both cases.
   */
  signal: AbortSignal;
}

/**
 * Work performed for one job. Resolving acknowledges the job; rejecting fails
 * it with the error message.
 *
 * The handler MUST either settle its promise or respect `context.signal`. A
 * handler that never settles and ignores the signal keeps its lease alive
 * through heartbeats indefinitely and holds one concurrency slot. The worker
 * does not impose a timeout; a handler that needs one must enforce it itself.
 */
export type Handler = (
  payload: unknown,
  context: HandlerContext,
) => Promise<void>;

/** Minimal timer abstraction, so that tests can drive time deterministically. */
export interface Scheduler {
  /**
   * Runs `callback` once after `delayMs` milliseconds.
   * @returns A function that cancels the callback if it has not run yet.
   */
  schedule(callback: () => void, delayMs: number): () => void;
}

/** {@link Scheduler} backed by the global `setTimeout`. */
export const systemScheduler: Scheduler = {
  schedule(callback, delayMs) {
    const timer = setTimeout(callback, delayMs);
    return () => clearTimeout(timer);
  },
};

/** Configuration of a {@link Worker}. */
export interface WorkerOptions {
  /** Owner written on every lease. At most 128 characters, no NUL. */
  id: string;
  /** Queue to claim from, matching `^[a-z0-9_-]{1,64}$`. */
  queue: string;
  /** Maximum number of handlers running at once. Default 1. */
  concurrency?: number;
  /** Delay before polling again after a claim found no job, in ms. Default 1000. */
  pollMs?: number;
  /**
   * Interval between heartbeats of each live lease, in ms. Default 10 000,
   * which is a third of the default lease. Keep it well below the queue's lease.
   */
  heartbeatMs?: number;
  /** Timer source. Default {@link systemScheduler}. */
  scheduler?: Scheduler;
}

/** What a worker has done since it was created. */
export interface WorkerCounters {
  /** Jobs acknowledged while their lease was still live. */
  acked: number;
  /** Failures recorded, whether they scheduled a retry or dead-lettered the job. */
  failed: number;
  /** Acks rejected because the lease had expired or been superseded. */
  staleAcks: number;
  /** Fails rejected because the lease had expired or been superseded. */
  staleFails: number;
  /** Handler results discarded because a heartbeat reported the lease lost. */
  leaseLost: number;
  /**
   * Queue calls that threw, for example on a busy database. A job whose settle
   * failed is recovered when its lease expires.
   */
  storageErrors: number;
}

const DEFAULT_CONCURRENCY = 1;
const DEFAULT_POLL_MS = 1_000;
const DEFAULT_HEARTBEAT_MS = 10_000;
const QUEUE_NAME_PATTERN = /^[a-z0-9_-]{1,64}$/;
const MAX_ID_CHARACTERS = 128;

type WorkerState = "idle" | "running" | "stopping" | "killed";

/** Bookkeeping for one job the worker is currently running. */
interface ActiveLease {
  readonly lease: Lease;
  readonly controller: AbortController;
  leaseLost: boolean;
  cancelHeartbeat: (() => void) | null;
}

/**
 * Claims jobs of one queue and runs them with bounded concurrency.
 *
 * Each claimed job gets a periodic heartbeat. A heartbeat that finds the lease
 * gone aborts the handler's signal and discards its result. {@link Worker.stop}
 * finishes the in-flight jobs and claims nothing new. {@link Worker.kill}
 * simulates a crash: no further heartbeats, acks or fails, so the leases expire
 * and are reclaimed.
 *
 * Every handler must either settle or respect its signal. A handler that hangs
 * without observing the signal keeps its lease renewed by heartbeats, occupies
 * a concurrency slot, and makes {@link Worker.stop} wait forever.
 */
export class Worker {
  readonly #queue: Queue;
  readonly #handler: Handler;
  readonly #id: string;
  readonly #queueName: string;
  readonly #concurrency: number;
  readonly #pollMs: number;
  readonly #heartbeatMs: number;
  readonly #scheduler: Scheduler;
  readonly #inFlight = new Map<ActiveLease, Promise<void>>();
  readonly #counters: WorkerCounters = {
    acked: 0,
    failed: 0,
    staleAcks: 0,
    staleFails: 0,
    leaseLost: 0,
    storageErrors: 0,
  };
  #state: WorkerState = "idle";
  #cancelPoll: (() => void) | null = null;

  /**
   * @param queue The queue to claim from.
   * @param handler Work performed for each claimed job.
   * @param options Worker identity and tuning. See {@link WorkerOptions}.
   * @throws InvalidJobError if `id` or `queue` is invalid.
   * @throws RangeError if a numeric option is not a positive safe integer.
   */
  constructor(queue: Queue, handler: Handler, options: WorkerOptions) {
    this.#queue = queue;
    this.#handler = handler;
    this.#id = validateId(options.id);
    this.#queueName = validateQueueName(options.queue);
    this.#concurrency = positiveInteger(
      options.concurrency ?? DEFAULT_CONCURRENCY,
      "concurrency",
    );
    this.#pollMs = positiveInteger(options.pollMs ?? DEFAULT_POLL_MS, "pollMs");
    this.#heartbeatMs = positiveInteger(
      options.heartbeatMs ?? DEFAULT_HEARTBEAT_MS,
      "heartbeatMs",
    );
    this.#scheduler = options.scheduler ?? systemScheduler;
  }

  /** A snapshot of the worker's counters. */
  get counters(): WorkerCounters {
    return { ...this.#counters };
  }

  /**
   * Starts claiming and running jobs. Returns immediately.
   * @throws Error if the worker was already started, stopped or killed.
   */
  start(): void {
    if (this.#state !== "idle") {
      throw new Error(`cannot start a worker in state "${this.#state}"`);
    }
    this.#state = "running";
    this.#pump();
  }

  /**
   * Gracefully stops the worker. No new jobs are claimed; the promise resolves
   * once every in-flight job has been acked or failed (or its lease lost). It
   * waits for every in-flight handler, so a handler that neither settles nor
   * respects its signal blocks it indefinitely. After {@link Worker.kill} it
   * resolves at once without waiting.
   */
  async stop(): Promise<void> {
    if (this.#state === "killed") {
      return;
    }
    if (this.#state === "idle" || this.#state === "running") {
      this.#state = "stopping";
    }
    this.#cancelPollTimer();
    await Promise.all([...this.#inFlight.values()]);
  }

  /**
   * Simulates a crash. Heartbeats stop, the in-flight handlers are aborted, and
   * their results are never acked or failed, so the leases expire on their own
   * and the queue reclaims the jobs. Returns immediately. Handlers that ignore
   * their signal keep running in the background, but the worker forgets them.
   */
  kill(): void {
    this.#state = "killed";
    this.#cancelPollTimer();
    for (const active of this.#inFlight.keys()) {
      active.cancelHeartbeat?.();
      active.cancelHeartbeat = null;
      active.controller.abort(new Error("worker was killed"));
    }
    this.#inFlight.clear();
  }

  /** Claims jobs until the concurrency limit is reached or the queue is empty. */
  #pump(): void {
    if (this.#state !== "running") {
      return;
    }
    this.#cancelPollTimer();
    while (this.#state === "running" && this.#inFlight.size < this.#concurrency) {
      const lease = this.#tryClaim();
      if (lease === null) {
        this.#cancelPoll = this.#scheduler.schedule(() => {
          this.#cancelPoll = null;
          this.#pump();
        }, this.#pollMs);
        return;
      }
      this.#launch(lease);
    }
  }

  #tryClaim(): Lease | null {
    try {
      return this.#queue.claim(this.#queueName, this.#id);
    } catch {
      this.#counters.storageErrors += 1;
      return null;
    }
  }

  #launch(lease: Lease): void {
    const active: ActiveLease = {
      lease,
      controller: new AbortController(),
      leaseLost: false,
      cancelHeartbeat: null,
    };
    const execution = this.#execute(active);
    // The handler may have called kill() synchronously, before the lease was
    // registered. Then the lease must not be tracked and must not be renewed.
    if (this.#state === "killed") {
      return;
    }
    this.#inFlight.set(active, execution);
    this.#scheduleHeartbeat(active);
  }

  async #execute(active: ActiveLease): Promise<void> {
    const failure = await this.#invoke(active);
    active.cancelHeartbeat?.();
    active.cancelHeartbeat = null;
    this.#inFlight.delete(active);
    if (this.#state !== "killed") {
      this.#settle(active, failure);
      this.#pump();
    }
  }

  /**
   * Runs the handler. The async wrapper turns a synchronous throw into a
   * rejection and guarantees that `#execute` yields before it touches the map.
   * @returns `null` if the handler resolved, otherwise the failure message.
   */
  async #invoke(active: ActiveLease): Promise<string | null> {
    try {
      await this.#handler(active.lease.payload, {
        attempt: active.lease.attempt,
        signal: active.controller.signal,
      });
      return null;
    } catch (error) {
      return describeError(error);
    }
  }

  /** Acks or fails a finished job. Rejected settlements are counted, never thrown. */
  #settle(active: ActiveLease, failure: string | null): void {
    if (active.leaseLost) {
      this.#counters.leaseLost += 1;
      return;
    }
    const { lease } = active;
    try {
      if (failure === null) {
        if (this.#queue.ack(lease)) {
          this.#counters.acked += 1;
        } else {
          this.#counters.staleAcks += 1;
        }
      } else if (this.#queue.fail(lease, failure) === "stale") {
        this.#counters.staleFails += 1;
      } else {
        this.#counters.failed += 1;
      }
    } catch {
      this.#counters.storageErrors += 1;
    }
  }

  #scheduleHeartbeat(active: ActiveLease): void {
    active.cancelHeartbeat = this.#scheduler.schedule(() => {
      active.cancelHeartbeat = null;
      this.#heartbeat(active);
    }, this.#heartbeatMs);
  }

  #heartbeat(active: ActiveLease): void {
    if (this.#state === "killed") {
      return;
    }
    let live: boolean;
    try {
      live = this.#queue.heartbeat(active.lease) !== null;
    } catch {
      this.#counters.storageErrors += 1;
      // Retry at the next interval. If the storage stays broken, the lease expires.
      live = true;
    }
    if (!live) {
      active.leaseLost = true;
      active.controller.abort(new LeaseLostError(active.lease.jobId));
      return;
    }
    this.#scheduleHeartbeat(active);
  }

  #cancelPollTimer(): void {
    this.#cancelPoll?.();
    this.#cancelPoll = null;
  }
}

function describeError(error: unknown): string {
  if (typeof error === "string") {
    return error;
  }
  if (error instanceof Error) {
    return error.message || error.name;
  }
  return "handler rejected with a non-error value";
}

function validateId(value: string): string {
  if (value.includes("\u0000")) {
    throw new InvalidJobError("worker id must not contain NUL (U+0000) characters");
  }
  const characters = Array.from(value).length;
  if (characters < 1 || characters > MAX_ID_CHARACTERS) {
    throw new InvalidJobError(
      `worker id must have between 1 and ${MAX_ID_CHARACTERS} characters, got ${characters}`,
    );
  }
  return value;
}

function validateQueueName(value: string): string {
  if (!QUEUE_NAME_PATTERN.test(value)) {
    throw new InvalidJobError(
      "queue name must match ^[a-z0-9_-]{1,64}$",
    );
  }
  return value;
}

function positiveInteger(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new InvalidJobError(`${name} must be a positive safe integer, got ${value}`);
  }
  return value;
}
