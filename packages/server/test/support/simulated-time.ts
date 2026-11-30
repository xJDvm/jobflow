import type { Clock, Scheduler } from "@jobflow/core";

interface PendingTimer {
  readonly id: number;
  readonly dueAt: number;
  readonly callback: () => void;
}

/**
 * A clock and a scheduler driven by one simulated timeline. Time moves only in
 * {@link SimulatedTime.advance}, which runs every timer that falls due on the
 * way in due order. Tests use it to exercise leases, timers and streams without
 * sleeping.
 */
export class SimulatedTime implements Clock, Scheduler {
  #now: number;
  #nextId = 0;
  readonly #timers = new Map<number, PendingTimer>();

  /** @param startMs Initial epoch time in milliseconds. */
  constructor(startMs = 1_000_000) {
    this.#now = startMs;
  }

  now(): number {
    return this.#now;
  }

  schedule(callback: () => void, delayMs: number): () => void {
    const id = this.#nextId;
    this.#nextId += 1;
    this.#timers.set(id, { id, dueAt: this.#now + delayMs, callback });
    return () => {
      this.#timers.delete(id);
    };
  }

  /**
   * Moves time forward by `ms`, running each timer that becomes due. A timer
   * scheduled by a callback is honoured if it falls due within the advance.
   *
   * After each callback the event loop turns over, so promise continuations
   * (a worker acking a finished job, for example) run before the next timer.
   * The promise resolves once the whole advance and its continuations are done.
   */
  async advance(ms: number): Promise<void> {
    const target = this.#now + ms;
    for (;;) {
      const next = this.#earliestDueBy(target);
      if (next === undefined) {
        break;
      }
      this.#now = next.dueAt;
      this.#timers.delete(next.id);
      next.callback();
      await turnOver();
    }
    this.#now = target;
    await turnOver();
  }

  /** Number of timers that have been scheduled and neither run nor cancelled. */
  pendingCount(): number {
    return this.#timers.size;
  }

  #earliestDueBy(target: number): PendingTimer | undefined {
    let earliest: PendingTimer | undefined;
    for (const timer of this.#timers.values()) {
      if (timer.dueAt <= target && (earliest === undefined || timer.dueAt < earliest.dueAt)) {
        earliest = timer;
      }
    }
    return earliest;
  }
}

/** Yields to the event loop, so that every pending promise continuation runs first. */
function turnOver(): Promise<void> {
  return new Promise<void>((resolve) => {
    setImmediate(resolve);
  });
}
