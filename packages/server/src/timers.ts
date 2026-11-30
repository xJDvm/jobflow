/**
 * Recurring timers built on the core {@link Scheduler}, so that the server's
 * periodic work runs on the same injectable time source as the queue.
 */
import type { Scheduler } from "@jobflow/core";

/**
 * Runs `tick` every `intervalMs` until the returned function is called.
 *
 * The next run is scheduled only after the current one has returned, so a tick
 * never overlaps itself. An exception thrown by `tick` is passed to `onError`
 * and the timer keeps running: a failing periodic job must not stop for good.
 *
 * @param scheduler Timer source.
 * @param intervalMs Delay between the end of one run and the start of the next.
 * @param tick Work to perform on every run.
 * @param onError Receives exceptions thrown by `tick`.
 * @returns A function that stops the timer. Calling it inside `tick` is safe.
 */
export function every(
  scheduler: Scheduler,
  intervalMs: number,
  tick: () => void,
  onError: (error: unknown) => void,
): () => void {
  let active = true;
  let cancelPending: () => void = () => undefined;
  const arm = (): void => {
    cancelPending = scheduler.schedule(() => {
      try {
        tick();
      } catch (error) {
        onError(error);
      }
      if (active) {
        arm();
      }
    }, intervalMs);
  };
  arm();
  return () => {
    active = false;
    cancelPending();
  };
}
