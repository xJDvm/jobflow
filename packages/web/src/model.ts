/**
 * Pure helpers of the dashboard: validation of incoming `stats` events, the
 * throughput history and chart geometry, reconnection delays and number
 * formatting. Nothing here touches the DOM or React, so it is unit-tested directly.
 */
import {
  JOB_STATES,
  type DeadJob,
  type LatencyPercentiles,
  type QueueSnapshot,
  type StateCounts,
  type StatsEvent,
  type ThroughputSample,
  type WorkerView,
} from "./types";

/** Largest `stats` event accepted, in UTF-16 code units. The server sends a few kilobytes. */
export const MAX_EVENT_LENGTH = 64 * 1024;
/** Most workers accepted in one event; the demo pool allows 16. */
export const MAX_WORKERS = 64;
/** Longest owner string accepted for a worker. */
export const MAX_OWNER_LENGTH = 256;
/**
 * Largest `GET /api/dead` response accepted, in UTF-16 code units. Each job
 * carries its payload (up to 64 KiB), so this is much larger than an event.
 */
export const MAX_DEAD_RESPONSE_LENGTH = 4 * 1024 * 1024;
/** Most dead jobs accepted in one response; the server lists at most 200. */
export const MAX_DEAD_JOBS = 200;
/** Dead jobs requested per listing. */
export const DEAD_PAGE_SIZE = 50;
/** Longest last error accepted; the server keeps at most 1 KiB of it. */
export const MAX_LAST_ERROR_LENGTH = 1024;
/** Longest queue name accepted; the server allows 64 characters. */
export const MAX_QUEUE_NAME_LENGTH = 64;
/** Number of throughput samples kept for the chart, one per event (two minutes). */
export const HISTORY_LENGTH = 120;
/** Delay before the first reconnection attempt, in milliseconds. */
export const RETRY_BASE_MS = 1_000;
/** Longest delay between reconnection attempts, in milliseconds. */
export const RETRY_MAX_MS = 30_000;

/** Exponent cap that keeps `RETRY_BASE_MS * 2 ** n` far below overflow. */
const MAX_RETRY_EXPONENT = 16;

/**
 * Parses the data of a `stats` event. Returns `null` instead of throwing when the
 * text is too long, is not JSON or does not have the expected shape. Unknown
 * fields are ignored.
 *
 * @param data The raw `data` field of the event.
 * @returns The validated event, or `null`.
 */
export function parseStatsEvent(data: string): StatsEvent | null {
  if (data.length > MAX_EVENT_LENGTH) {
    return null;
  }
  let value: unknown;
  try {
    value = JSON.parse(data);
  } catch {
    return null;
  }
  return toStatsEvent(value);
}

/**
 * Appends a sample to the history and keeps only the newest {@link HISTORY_LENGTH}.
 *
 * @param history Samples so far, oldest first. Not modified.
 * @param sample The newest sample.
 * @returns A new array with at most {@link HISTORY_LENGTH} samples.
 */
export function appendSample(
  history: readonly ThroughputSample[],
  sample: ThroughputSample,
): ThroughputSample[] {
  const next = [...history, sample];
  return next.length > HISTORY_LENGTH
    ? next.slice(next.length - HISTORY_LENGTH)
    : next;
}

/** SVG path data of a chart, in the coordinate space of the chart's viewBox. */
export interface ChartGeometry {
  /** Open polyline through the samples; empty with fewer than two samples. */
  readonly line: string;
  /** The polyline closed along the baseline, for filling; empty with fewer than two samples. */
  readonly area: string;
  /** Value drawn at the top edge. At least 1, so an idle chart has a scale. */
  readonly max: number;
}

/**
 * Maps values onto a `width` by `height` box. The first value is drawn at the
 * left edge and the last at the right edge, and the largest value (or 1 if
 * larger values are absent) touches the top edge. Negative values are drawn
 * at the baseline.
 *
 * @param values Samples, oldest first.
 * @param width Width of the box, a positive number.
 * @param height Height of the box, a positive number.
 * @returns The path data and the scale.
 */
export function chartGeometry(
  values: readonly number[],
  width: number,
  height: number,
): ChartGeometry {
  const max = values.reduce((top, value) => Math.max(top, value), 1);
  if (values.length < 2) {
    return { line: "", area: "", max };
  }
  const step = width / (values.length - 1);
  const commands = values.map((value, index) => {
    const clamped = Math.min(Math.max(value, 0), max);
    const x = (index * step).toFixed(1);
    const y = (height - (clamped / max) * height).toFixed(1);
    return `${index === 0 ? "M" : "L"}${x} ${y}`;
  });
  const line = commands.join(" ");
  const right = ((values.length - 1) * step).toFixed(1);
  return {
    line,
    area: `${line} L${right} ${height} L0 ${height} Z`,
    max,
  };
}

/**
 * Delay before reconnection attempt `attempt` (counted from 0): doubles from
 * {@link RETRY_BASE_MS} and stops growing at {@link RETRY_MAX_MS}. Non-finite
 * and negative attempts are treated as 0.
 *
 * @param attempt Number of earlier failed attempts in a row.
 * @returns The delay in milliseconds.
 */
export function retryDelayMs(attempt: number): number {
  const exponent = Number.isFinite(attempt)
    ? Math.min(Math.max(Math.trunc(attempt), 0), MAX_RETRY_EXPONENT)
    : 0;
  return Math.min(RETRY_BASE_MS * 2 ** exponent, RETRY_MAX_MS);
}

/**
 * Formats a latency for display, rounded to whole milliseconds.
 *
 * @param ms Latency in milliseconds, or `null` when there are no samples.
 * @returns For example `"42 ms"`, or `"—"` for `null`.
 */
export function formatLatency(ms: number | null): string {
  return ms === null ? "—" : `${Math.round(ms)} ms`;
}

/**
 * Formats a rate with one decimal place.
 *
 * @param perSec Completions per second.
 * @returns For example `"3.5/s"`.
 */
export function formatRate(perSec: number): string {
  return `${perSec.toFixed(1)}/s`;
}

/**
 * Sums the job counts of all states.
 *
 * @param counts Counts by state.
 * @returns The total number of jobs.
 */
export function totalJobs(counts: StateCounts): number {
  return JOB_STATES.reduce((sum, state) => sum + counts[state], 0);
}

/**
 * Parses the body of a `GET /api/dead` response. Returns `null` instead of
 * throwing when the text is too long, is not JSON, has more than
 * {@link MAX_DEAD_JOBS} jobs or a job does not have the expected shape. Unknown
 * fields, the job payload among them, are ignored.
 *
 * @param text The response body as text.
 * @returns The dead jobs, oldest first as the server lists them, or `null`.
 */
export function parseDeadJobs(text: string): DeadJob[] | null {
  const value = readJson(text);
  if (
    !isRecord(value) ||
    !Array.isArray(value.jobs) ||
    value.jobs.length > MAX_DEAD_JOBS
  ) {
    return null;
  }
  const jobs: DeadJob[] = [];
  for (const entry of value.jobs) {
    const job = toDeadJob(entry);
    if (job === null) {
      return null;
    }
    jobs.push(job);
  }
  return jobs;
}

/**
 * Tells whether the body of a `POST /api/dead/:id/retry` response confirms the
 * retry, that is, it is an object with `retried: true`.
 *
 * @param text The response body as text.
 * @returns `true` only for a confirmation.
 */
export function parseRetryAck(text: string): boolean {
  const value = readJson(text);
  return isRecord(value) && value.retried === true;
}

function toStatsEvent(value: unknown): StatsEvent | null {
  if (!isRecord(value)) {
    return null;
  }
  const { at, queue, throughputPerSec, latencyMs, workers } = value;
  if (!isCount(at) || !isNonNegativeNumber(throughputPerSec)) {
    return null;
  }
  const snapshot = toQueueSnapshot(queue);
  const latency = toLatency(latencyMs);
  const views = toWorkers(workers);
  if (snapshot === null || latency === null || views === null) {
    return null;
  }
  return {
    at,
    queue: snapshot,
    throughputPerSec,
    latencyMs: latency,
    workers: views,
  };
}

function toQueueSnapshot(value: unknown): QueueSnapshot | null {
  if (!isRecord(value)) {
    return null;
  }
  const byState = toStateCounts(value.byState);
  const { stuck, reclaimed } = value;
  if (byState === null || !isCount(stuck) || !isCount(reclaimed)) {
    return null;
  }
  return { byState, stuck, reclaimed };
}

function toStateCounts(value: unknown): StateCounts | null {
  if (!isRecord(value)) {
    return null;
  }
  const { queued, running, succeeded, dead } = value;
  if (!isCount(queued) || !isCount(running) || !isCount(succeeded) || !isCount(dead)) {
    return null;
  }
  return { queued, running, succeeded, dead };
}

function toLatency(value: unknown): LatencyPercentiles | null {
  if (!isRecord(value)) {
    return null;
  }
  const { p50, p95, p99 } = value;
  if (!isNullableNumber(p50) || !isNullableNumber(p95) || !isNullableNumber(p99)) {
    return null;
  }
  return { p50, p95, p99 };
}

function toWorkers(value: unknown): WorkerView[] | null {
  if (!Array.isArray(value) || value.length > MAX_WORKERS) {
    return null;
  }
  const views: WorkerView[] = [];
  for (const entry of value) {
    const view = toWorkerView(entry);
    if (view === null) {
      return null;
    }
    views.push(view);
  }
  return views;
}

function toWorkerView(value: unknown): WorkerView | null {
  if (!isRecord(value)) {
    return null;
  }
  const { id, owner, state } = value;
  if (!isCount(id) || id < 1) {
    return null;
  }
  if (typeof owner !== "string" || owner.length > MAX_OWNER_LENGTH) {
    return null;
  }
  if (state !== "running" && state !== "dead") {
    return null;
  }
  return { id, owner, state };
}

function toDeadJob(value: unknown): DeadJob | null {
  if (!isRecord(value)) {
    return null;
  }
  const { id, queue, attempts, maxAttempts, lastError, finishedAt } = value;
  if (!isCount(id) || id < 1) {
    return null;
  }
  if (
    typeof queue !== "string" ||
    queue.length === 0 ||
    queue.length > MAX_QUEUE_NAME_LENGTH
  ) {
    return null;
  }
  if (!isCount(attempts) || !isCount(maxAttempts)) {
    return null;
  }
  if (
    lastError !== null &&
    (typeof lastError !== "string" || lastError.length > MAX_LAST_ERROR_LENGTH)
  ) {
    return null;
  }
  if (finishedAt !== null && !isCount(finishedAt)) {
    return null;
  }
  return { id, queue, attempts, maxAttempts, lastError, finishedAt };
}

/**
 * Parses JSON text no longer than {@link MAX_DEAD_RESPONSE_LENGTH}. Returns
 * `undefined` when the text cannot be used, which cannot be confused with a
 * parsed value because JSON has no `undefined`.
 */
function readJson(text: string): unknown {
  if (text.length > MAX_DEAD_RESPONSE_LENGTH) {
    return undefined;
  }
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
}

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isNonNegativeNumber(value: unknown): value is number {
  return typeof value === "number" && Number.isFinite(value) && value >= 0;
}

/** A non-negative safe integer, as used for counts, epoch milliseconds and ids. */
function isCount(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function isNullableNumber(value: unknown): value is number | null {
  return value === null || isNonNegativeNumber(value);
}
