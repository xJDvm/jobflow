/**
 * Sliding-window metrics over completed jobs: throughput per second and
 * nearest-rank latency percentiles (design §3.1). Samples live in a fixed-size
 * ring buffer, so memory stays bounded however long the process runs.
 */

/** Samples kept when no capacity is given. */
const DEFAULT_CAPACITY = 10_000;
/** Largest accepted ring buffer capacity, which bounds the memory a caller can ask for. */
const MAX_CAPACITY = 1_000_000;
const MAX_SAFE = Number.MAX_SAFE_INTEGER;

/** Configuration of a {@link Metrics} instance. */
export interface MetricsOptions {
  /** Width of the sliding window in milliseconds, a positive safe integer. */
  windowMs: number;
  /**
   * Maximum number of samples kept, an integer from 1 to 1 000 000. When the
   * buffer is full the oldest sample is overwritten, even if it is still inside
   * the window, so a very busy window can undercount. Default 10 000.
   */
  capacity?: number;
}

/**
 * Completion samples (timestamp and latency) for one sliding window. A sample
 * counts at time `now` when its timestamp lies in the half-open interval
 * `(now - windowMs, now]`. Samples outside it are ignored, and they are dropped
 * from the buffer as new samples overwrite them.
 */
export class Metrics {
  readonly #windowMs: number;
  readonly #times: Float64Array;
  readonly #latencies: Float64Array;
  #next = 0;
  #size = 0;

  /**
   * @param options Window width and optional buffer capacity.
   * @throws RangeError if `windowMs` is not a positive safe integer or
   *   `capacity` is outside its range.
   */
  constructor(options: MetricsOptions) {
    this.#windowMs = integerIn(options.windowMs, "windowMs", 1, MAX_SAFE);
    const capacity = integerIn(
      options.capacity ?? DEFAULT_CAPACITY,
      "capacity",
      1,
      MAX_CAPACITY,
    );
    this.#times = new Float64Array(capacity);
    this.#latencies = new Float64Array(capacity);
  }

  /**
   * Records one completed job.
   * @param latencyMs Time from enqueue to ack, in whole milliseconds, at least 0.
   * @param now Epoch milliseconds at which the job completed.
   * @throws RangeError if either argument is not a safe integer in range.
   */
  record(latencyMs: number, now: number): void {
    const latency = integerIn(latencyMs, "latencyMs", 0, MAX_SAFE);
    const at = integerIn(now, "now", -MAX_SAFE, MAX_SAFE);
    this.#times[this.#next] = at;
    this.#latencies[this.#next] = latency;
    this.#next = (this.#next + 1) % this.#times.length;
    this.#size = Math.min(this.#size + 1, this.#times.length);
  }

  /**
   * Completions per second inside the window ending at `now`.
   * @param now Epoch milliseconds at which the window ends.
   * @returns The number of samples in the window divided by the window length
   *   in seconds. Zero when the window is empty.
   * @throws RangeError if `now` is not a safe integer.
   */
  throughputPerSec(now: number): number {
    const at = integerIn(now, "now", -MAX_SAFE, MAX_SAFE);
    return this.#inWindow(at).length / (this.#windowMs / 1000);
  }

  /**
   * Latency at percentile `p` of the samples inside the window ending at `now`,
   * by the nearest-rank method: the sorted samples are indexed by
   * `max(1, ceil(p * n / 100))`, counting from 1.
   *
   * @param p Percentile from 0 to 100, for example 50, 95 or 99.
   * @param now Epoch milliseconds at which the window ends.
   * @returns The latency in milliseconds, or `null` when the window is empty.
   * @throws RangeError if `p` is not a finite number in [0, 100] or `now` is
   *   not a safe integer.
   */
  percentile(p: number, now: number): number | null {
    if (typeof p !== "number" || !Number.isFinite(p) || p < 0 || p > 100) {
      throw new RangeError(`p must be a number from 0 to 100, got ${String(p)}`);
    }
    const at = integerIn(now, "now", -MAX_SAFE, MAX_SAFE);
    const sorted = Float64Array.from(this.#inWindow(at)).sort();
    if (sorted.length === 0) {
      return null;
    }
    const rank = Math.max(1, Math.ceil((p * sorted.length) / 100));
    return sorted[rank - 1] ?? null;
  }

  /** Latencies of the samples whose timestamp lies in `(at - windowMs, at]`. */
  #inWindow(at: number): number[] {
    const low = at - this.#windowMs;
    const latencies: number[] = [];
    for (let slot = 0; slot < this.#size; slot++) {
      const time = this.#times[slot] ?? NaN;
      if (time > low && time <= at) {
        latencies.push(this.#latencies[slot] ?? 0);
      }
    }
    return latencies;
  }
}

/**
 * Checks that `value` is a safe integer within `[min, max]`.
 * @throws RangeError otherwise, naming the argument.
 */
function integerIn(value: unknown, name: string, min: number, max: number): number {
  if (
    typeof value !== "number" ||
    !Number.isSafeInteger(value) ||
    value < min ||
    value > max
  ) {
    throw new RangeError(
      `${name} must be an integer from ${min} to ${max}, got ${String(value)}`,
    );
  }
  return value;
}
