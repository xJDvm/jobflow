/**
 * Discrete-event helpers shared by the worker and chaos tests. Timers only fire
 * when a simulation advances its {@link ManualClock}, so no test sleeps.
 */
import type { Clock, ManualClock, Scheduler } from "../../src/index.js";

interface Timer {
  readonly id: number;
  readonly at: number;
  readonly callback: () => void;
}

/**
 * Scheduler whose timers fire only when the simulation advances the clock.
 * Timers due at the same instant fire in creation order.
 */
export class ManualScheduler implements Scheduler {
  readonly #clock: Clock;
  #timers: Timer[] = [];
  #nextId = 0;

  /** @param clock The simulation clock that timers are measured against. */
  constructor(clock: Clock) {
    this.#clock = clock;
  }

  schedule(callback: () => void, delayMs: number): () => void {
    const timer: Timer = {
      id: this.#nextId++,
      at: this.#clock.now() + delayMs,
      callback,
    };
    this.#timers.push(timer);
    return () => {
      this.#timers = this.#timers.filter((pending) => pending !== timer);
    };
  }

  /** Removes and returns the earliest timer due at or before `limit`. */
  takeDue(limit: number): Timer | undefined {
    let earliest: Timer | undefined;
    for (const timer of this.#timers) {
      if (
        timer.at <= limit &&
        (earliest === undefined ||
          timer.at < earliest.at ||
          (timer.at === earliest.at && timer.id < earliest.id))
      ) {
        earliest = timer;
      }
    }
    if (earliest !== undefined) {
      const due = earliest;
      this.#timers = this.#timers.filter((pending) => pending !== due);
    }
    return earliest;
  }
}

/** Lets every pending promise continuation run. */
export function settle(): Promise<void> {
  return new Promise((resolve) => setImmediate(resolve));
}

/**
 * Moves the clock forward by `ms`, firing each due timer at its own instant on
 * the way and letting the continuations of each callback run before the next.
 */
export async function advanceSimulation(
  clock: ManualClock,
  scheduler: ManualScheduler,
  ms: number,
): Promise<void> {
  const target = clock.now() + ms;
  for (;;) {
    await settle();
    const timer = scheduler.takeDue(target);
    if (timer === undefined) {
      break;
    }
    clock.set(timer.at);
    timer.callback();
  }
  clock.set(target);
  await settle();
}
