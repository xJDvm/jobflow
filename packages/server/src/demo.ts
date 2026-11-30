/**
 * Demo worker pool (design §3.3). A fixed set of simulated workers consumes a
 * bounded stream of demo jobs. Each job takes a seeded random latency and may
 * fail with a seeded probability. A worker can be killed, which abandons its
 * lease, and restarted. A periodic reaper hands expired leases back to the
 * queue, so a killed worker's job reappears on its own.
 *
 * The pool is for local demonstration only. Nothing here is meant for
 * production traffic.
 */
import {
  mulberry32,
  systemScheduler,
  Worker,
  type Clock,
  type Handler,
  type Metrics,
  type Queue,
  type Rng,
  type Scheduler,
} from "@jobflow/core";

import { every } from "./timers.js";

/** Queue the demo producer fills and the demo workers consume. */
export const DEMO_QUEUE = "demo";
/** Largest number of demo workers a pool may run. */
export const MAX_DEMO_WORKERS = 16;
/** Defaults of every option of {@link DemoPoolOptions} that has one. */
export const DEMO_DEFAULTS = {
  workers: 3,
  seed: 1,
  minLatencyMs: 100,
  maxLatencyMs: 1_500,
  failureRate: 0.1,
  maxQueued: 50,
  produceIntervalMs: 250,
  leaseMs: 30_000,
  pollMs: 250,
} as const;

/** Largest accepted seed: the seed is a 32-bit unsigned integer. */
const MAX_SEED = 0xffff_ffff;
const MAX_LATENCY_MS = 60_000;
const MAX_QUEUED_LIMIT = 1_000;
const MAX_INTERVAL_MS = 60_000;
const MAX_LEASE_MS = 3_600_000;
/** Jobs enqueued per producer run at most, so the load arrives in small steps. */
const PRODUCE_BATCH = 5;
/** Golden-ratio constant used to give every worker its own generator state. */
const SEED_STEP = 0x9e3779b9;

/** Configuration of a {@link DemoPool}. Every field is optional. */
export interface DemoPoolOptions {
  /** Queue shared with the API. Its lease must equal {@link DemoPoolOptions.leaseMs}. */
  readonly queue: Queue;
  /** Receives the enqueue-to-ack latency of every job the pool completes. */
  readonly metrics: Metrics;
  /** Source of the current time, which must be the queue's clock. */
  readonly clock: Clock;
  /** Timer source. Default {@link systemScheduler}. */
  readonly scheduler?: Scheduler;
  /** Number of workers, an integer from 1 to 16. Default 3. */
  readonly workers?: number;
  /** Seed of the per-worker generators, a 32-bit unsigned integer. Default 1. */
  readonly seed?: number;
  /** Shortest simulated handler latency in milliseconds. Default 100. */
  readonly minLatencyMs?: number;
  /** Longest simulated handler latency in milliseconds. Default 1500. */
  readonly maxLatencyMs?: number;
  /** Probability that a handler fails, from 0 (inclusive) to 1 (exclusive). Default 0.1. */
  readonly failureRate?: number;
  /** Most queued demo jobs the producer leaves waiting, from 1 to 1000. Default 50. */
  readonly maxQueued?: number;
  /** Interval between producer runs in milliseconds. Default 250. */
  readonly produceIntervalMs?: number;
  /** Lease duration of the queue, from 3 to 3 600 000 ms. Default 30 000. */
  readonly leaseMs?: number;
  /** Poll interval of an idle worker in milliseconds. Default 250. */
  readonly pollMs?: number;
  /**
   * Receives exceptions thrown by the producer or the reaper, such as a busy
   * database. The periodic work keeps running. Without it, they are dropped.
   */
  readonly onError?: (error: unknown) => void;
}

/** Public view of one demo worker, as sent to the dashboard. */
export interface WorkerView {
  /** Slot number, from 1 to the pool size. */
  readonly id: number;
  /** Owner written on the leases this worker takes. */
  readonly owner: string;
  /** `running` while the worker claims jobs, `dead` after a kill or stop. */
  readonly state: "running" | "dead";
}

/**
 * Why {@link DemoPool.kill} or {@link DemoPool.restart} did nothing: `unknown`
 * when there is no such slot, `conflict` when the worker was already in the
 * requested state or the pool is not running.
 */
export type WorkerRejection = "unknown" | "conflict";

/** What a simulated handler does for one job. */
export interface DemoOutcome {
  /** Simulated work time in whole milliseconds. */
  readonly latencyMs: number;
  /** Whether the handler fails after the latency. */
  readonly fails: boolean;
}

/** Payload of a demo job: when it was enqueued and its sequence number. */
interface DemoPayload {
  readonly enqueuedAt: number;
  readonly seq: number;
}

/** Settings after validation, with every default applied. */
interface Settings {
  readonly workers: number;
  readonly seed: number;
  readonly minLatencyMs: number;
  readonly maxLatencyMs: number;
  readonly failureRate: number;
  readonly maxQueued: number;
  readonly produceIntervalMs: number;
  readonly leaseMs: number;
  readonly pollMs: number;
}

/** One worker position in the pool. Its generator outlives restarts. */
interface Slot {
  readonly id: number;
  readonly rng: Rng;
  worker: Worker | null;
}

type PoolState = "idle" | "running" | "stopped";

/**
 * Draws the latency and the failure of one simulated job. Both values are
 * always drawn, so the generator advances the same way whatever the outcome.
 *
 * @param rng Generator of the worker that runs the job.
 * @param settings Latency bounds and failure probability.
 * @returns The outcome, with the latency in `[minLatencyMs, maxLatencyMs]`.
 */
export function drawOutcome(
  rng: Rng,
  settings: Pick<Settings, "minLatencyMs" | "maxLatencyMs" | "failureRate">,
): DemoOutcome {
  const span = settings.maxLatencyMs - settings.minLatencyMs + 1;
  const latencyMs = settings.minLatencyMs + Math.floor(rng() * span);
  const fails = rng() < settings.failureRate;
  return { latencyMs, fails };
}

/**
 * Simulated workers over one queue, with a bounded producer and a reaper.
 *
 * Time comes from the injected clock and scheduler, so tests drive the pool
 * without sleeping. Killing a worker stops its heartbeats and abandons its
 * lease; the reaper returns the job to the queue once the lease has expired.
 */
export class DemoPool {
  readonly #queue: Queue;
  readonly #metrics: Metrics;
  readonly #clock: Clock;
  readonly #scheduler: Scheduler;
  readonly #onError: (error: unknown) => void;
  readonly #settings: Settings;
  readonly #slots: readonly Slot[];
  #state: PoolState = "idle";
  #sequence = 0;
  #stopProducer: (() => void) | null = null;
  #stopReaper: (() => void) | null = null;

  /**
   * @param options Queue, metrics and clock, plus optional tuning. See
   *   {@link DemoPoolOptions} for the defaults.
   * @throws RangeError if an option is out of range or inconsistent, for
   *   example a minimum latency above the maximum.
   */
  constructor(options: DemoPoolOptions) {
    this.#settings = resolveSettings(options);
    this.#queue = options.queue;
    this.#metrics = options.metrics;
    this.#clock = options.clock;
    this.#scheduler = options.scheduler ?? systemScheduler;
    this.#onError = options.onError ?? (() => undefined);
    this.#slots = Array.from({ length: this.#settings.workers }, (_, index) => {
      const id = index + 1;
      return {
        id,
        rng: mulberry32((this.#settings.seed + Math.imul(id, SEED_STEP)) >>> 0),
        worker: null,
      };
    });
  }

  /**
   * Starts every worker, the producer and the reaper. Returns immediately.
   * @throws Error if the pool was already started or stopped.
   */
  start(): void {
    if (this.#state !== "idle") {
      throw new Error(`cannot start a demo pool in state "${this.#state}"`);
    }
    this.#state = "running";
    for (const slot of this.#slots) {
      this.#launch(slot);
    }
    this.#stopProducer = every(
      this.#scheduler,
      this.#settings.produceIntervalMs,
      () => {
        this.#produce();
      },
      this.#onError,
    );
    this.#stopReaper = every(
      this.#scheduler,
      Math.floor(this.#settings.leaseMs / 3),
      () => {
        this.#queue.reclaimExpired();
      },
      this.#onError,
    );
  }

  /**
   * Stops the producer and the reaper, then stops every worker. Each worker
   * finishes its in-flight job first, so the promise resolves after those
   * handlers have settled. A stopped pool cannot be started or restarted.
   */
  async stop(): Promise<void> {
    this.#state = "stopped";
    this.#stopProducer?.();
    this.#stopProducer = null;
    this.#stopReaper?.();
    this.#stopReaper = null;
    const workers: Worker[] = [];
    for (const slot of this.#slots) {
      if (slot.worker !== null) {
        workers.push(slot.worker);
        slot.worker = null;
      }
    }
    await Promise.all(workers.map((worker) => worker.stop()));
  }

  /**
   * Simulates a crash of one worker: its heartbeats stop and its in-flight job
   * is abandoned, so the lease expires and the reaper reclaims the job.
   * @param id Slot number, from 1 to the pool size.
   * @returns The view of the worker after the kill, or a rejection.
   */
  kill(id: number): WorkerView | WorkerRejection {
    const slot = this.#slotOf(id);
    if (slot === undefined) {
      return "unknown";
    }
    if (this.#state !== "running" || slot.worker === null) {
      return "conflict";
    }
    slot.worker.kill();
    slot.worker = null;
    return viewOf(slot);
  }

  /**
   * Starts a new worker in a killed slot. The slot keeps its generator, so the
   * sequence of latencies continues where it stopped.
   * @param id Slot number, from 1 to the pool size.
   * @returns The view of the worker after the restart, or a rejection.
   */
  restart(id: number): WorkerView | WorkerRejection {
    const slot = this.#slotOf(id);
    if (slot === undefined) {
      return "unknown";
    }
    if (this.#state !== "running" || slot.worker !== null) {
      return "conflict";
    }
    this.#launch(slot);
    return viewOf(slot);
  }

  /** The view of every worker slot, in slot order. */
  workers(): WorkerView[] {
    return this.#slots.map((slot) => viewOf(slot));
  }

  #slotOf(id: number): Slot | undefined {
    return this.#slots.find((candidate) => candidate.id === id);
  }

  #launch(slot: Slot): void {
    const worker = new Worker(this.#queue, this.#handlerFor(slot), {
      id: ownerOf(slot.id),
      queue: DEMO_QUEUE,
      concurrency: 1,
      pollMs: this.#settings.pollMs,
      heartbeatMs: Math.floor(this.#settings.leaseMs / 3),
      scheduler: this.#scheduler,
    });
    slot.worker = worker;
    worker.start();
  }

  #handlerFor(slot: Slot): Handler {
    return (payload, { signal }) => {
      if (!isDemoPayload(payload)) {
        return Promise.reject(new Error("unexpected demo payload"));
      }
      const outcome = drawOutcome(slot.rng, this.#settings);
      return new Promise<void>((resolve, reject) => {
        let cancelTimer: () => void = () => undefined;
        const onAbort = (): void => {
          cancelTimer();
          reject(new Error("worker was killed or lost its lease"));
        };
        cancelTimer = this.#scheduler.schedule(() => {
          signal.removeEventListener("abort", onAbort);
          if (outcome.fails) {
            reject(new Error("simulated failure"));
            return;
          }
          const now = this.#clock.now();
          this.#metrics.record(Math.max(0, now - payload.enqueuedAt), now);
          resolve();
        }, outcome.latencyMs);
        signal.addEventListener("abort", onAbort, { once: true });
      });
    };
  }

  /** Adds jobs until the queued demo jobs reach `maxQueued`, at most one batch per run. */
  #produce(): void {
    const now = this.#clock.now();
    const queued =
      this.#queue
        .stats(now)
        .byQueue.find((entry) => entry.queue === DEMO_QUEUE)?.counts.queued ?? 0;
    const room = Math.min(this.#settings.maxQueued - queued, PRODUCE_BATCH);
    for (let i = 0; i < room; i += 1) {
      this.#sequence += 1;
      this.#queue.enqueue({
        queue: DEMO_QUEUE,
        payload: { enqueuedAt: now, seq: this.#sequence },
      });
    }
  }
}

function ownerOf(id: number): string {
  return `demo-${id}`;
}

function viewOf(slot: Slot): WorkerView {
  return {
    id: slot.id,
    owner: ownerOf(slot.id),
    state: slot.worker === null ? "dead" : "running",
  };
}

function isDemoPayload(value: unknown): value is DemoPayload {
  return (
    typeof value === "object" &&
    value !== null &&
    "enqueuedAt" in value &&
    typeof value.enqueuedAt === "number"
  );
}

function resolveSettings(options: DemoPoolOptions): Settings {
  const d = DEMO_DEFAULTS;
  const minLatencyMs = integerOption(
    options.minLatencyMs ?? d.minLatencyMs,
    "minLatencyMs",
    0,
    MAX_LATENCY_MS,
  );
  const maxLatencyMs = integerOption(
    options.maxLatencyMs ?? d.maxLatencyMs,
    "maxLatencyMs",
    0,
    MAX_LATENCY_MS,
  );
  if (minLatencyMs > maxLatencyMs) {
    throw new RangeError("minLatencyMs must not exceed maxLatencyMs");
  }
  const failureRate = options.failureRate ?? d.failureRate;
  if (!(failureRate >= 0 && failureRate < 1)) {
    throw new RangeError("failureRate must be a number from 0 (inclusive) to 1 (exclusive)");
  }
  return {
    workers: integerOption(options.workers ?? d.workers, "workers", 1, MAX_DEMO_WORKERS),
    seed: integerOption(options.seed ?? d.seed, "seed", 0, MAX_SEED),
    minLatencyMs,
    maxLatencyMs,
    failureRate,
    maxQueued: integerOption(options.maxQueued ?? d.maxQueued, "maxQueued", 1, MAX_QUEUED_LIMIT),
    produceIntervalMs: integerOption(
      options.produceIntervalMs ?? d.produceIntervalMs,
      "produceIntervalMs",
      1,
      MAX_INTERVAL_MS,
    ),
    leaseMs: integerOption(options.leaseMs ?? d.leaseMs, "leaseMs", 3, MAX_LEASE_MS),
    pollMs: integerOption(options.pollMs ?? d.pollMs, "pollMs", 1, MAX_INTERVAL_MS),
  };
}

/**
 * Checks that a value is an integer within `[min, max]`.
 * @throws RangeError naming the option; the value is not echoed.
 */
function integerOption(value: number, name: string, min: number, max: number): number {
  if (!Number.isSafeInteger(value) || value < min || value > max) {
    throw new RangeError(`${name} must be an integer from ${min} to ${max}`);
  }
  return value;
}
