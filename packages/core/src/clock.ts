/** A source of time. All time in the engine is read through an injected clock. */
export interface Clock {
  /** Current time in epoch milliseconds. */
  now(): number;
}

/** Clock backed by the operating system wall clock. */
export const systemClock: Clock = {
  now: () => Date.now(),
};

/**
 * Clock that only moves when told to. Used by tests and simulations so that
 * leases, backoffs and reclaims can be exercised without sleeping.
 */
export class ManualClock implements Clock {
  #nowMs: number;

  /** @param startMs Initial time in epoch milliseconds (a safe integer). */
  constructor(startMs = 0) {
    assertSafeInteger(startMs, "startMs");
    this.#nowMs = startMs;
  }

  /** Current time in epoch milliseconds. */
  now(): number {
    return this.#nowMs;
  }

  /**
   * Moves time forward.
   * @param ms Non-negative number of milliseconds (a safe integer).
   * @throws RangeError if `ms` is negative or not a safe integer.
   */
  advance(ms: number): void {
    assertSafeInteger(ms, "ms");
    if (ms < 0) {
      throw new RangeError(`advance expects a non-negative ms, got ${ms}`);
    }
    this.#nowMs += ms;
  }

  /**
   * Sets the current time. Moving backwards is allowed so that tests can model
   * clock skew.
   * @param ms Epoch milliseconds (a safe integer).
   * @throws RangeError if `ms` is not a safe integer.
   */
  set(ms: number): void {
    assertSafeInteger(ms, "ms");
    this.#nowMs = ms;
  }
}

function assertSafeInteger(value: number, name: string): void {
  if (!Number.isSafeInteger(value)) {
    throw new RangeError(`${name} must be a safe integer, got ${value}`);
  }
}
