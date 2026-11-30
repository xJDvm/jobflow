/**
 * Shapes of the server's `stats` event (see `packages/server/src/sse.ts`).
 * They are mirrored here instead of imported so the browser bundle does not
 * depend on the server package. Only the fields the dashboard shows are listed.
 */

/** Job states reported by the queue, in lifecycle order. */
export const JOB_STATES = ["queued", "running", "succeeded", "dead"] as const;

/** A job state, as written by the queue. */
export type JobState = (typeof JOB_STATES)[number];

/** Job counts by state. */
export type StateCounts = Readonly<Record<JobState, number>>;

/** Queue counts from the `stats` event. */
export interface QueueSnapshot {
  /** Jobs in each state, summed over all queues. */
  readonly byState: StateCounts;
  /** Running jobs whose lease expired but which were not reclaimed yet. */
  readonly stuck: number;
  /** Expired leases reclaimed so far, in total. Only grows. */
  readonly reclaimed: number;
}

/** Latency percentiles in milliseconds; `null` when the window is empty. */
export interface LatencyPercentiles {
  readonly p50: number | null;
  readonly p95: number | null;
  readonly p99: number | null;
}

/** A demo worker as shown in the workers table. */
export interface WorkerView {
  /** Slot number of the worker in the demo pool. */
  readonly id: number;
  /** Lease owner written by this worker. */
  readonly owner: string;
  /** Whether the worker claims jobs or has been killed or stopped. */
  readonly state: "running" | "dead";
}

/** Payload of one `stats` event. */
export interface StatsEvent {
  /** Epoch milliseconds at which the server took the snapshot. */
  readonly at: number;
  /** Queue counts. */
  readonly queue: QueueSnapshot;
  /** Completions per second over the server's metrics window. */
  readonly throughputPerSec: number;
  /** Enqueue-to-ack latency percentiles. */
  readonly latencyMs: LatencyPercentiles;
  /** Demo workers, possibly none. */
  readonly workers: readonly WorkerView[];
}

/** One point of the throughput chart. */
export interface ThroughputSample {
  /** Epoch milliseconds of the event the value came from. */
  readonly at: number;
  /** Completions per second reported by that event. */
  readonly perSec: number;
}

/** Connection state of the event stream. */
export type ConnectionStatus = "connecting" | "live" | "reconnecting";

/** A job in the dead-letter queue, as listed by `GET /api/dead`. */
export interface DeadJob {
  /** Job identifier, a positive integer. */
  readonly id: number;
  /** Queue the job belongs to. */
  readonly queue: string;
  /** Attempts made so far. */
  readonly attempts: number;
  /** Attempts allowed before the job is dead. */
  readonly maxAttempts: number;
  /** Message of the last failure, or `null` when there is none. */
  readonly lastError: string | null;
  /** Epoch milliseconds at which the job became dead, or `null`. */
  readonly finishedAt: number | null;
}
