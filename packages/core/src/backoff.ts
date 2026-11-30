import type { Rng } from "./random.js";

/** Parameters of an exponential backoff schedule. */
export interface BackoffPolicy {
  /** Delay before the first retry, in milliseconds (positive integer). */
  baseMs: number;
  /** Upper bound for any single delay, in milliseconds (positive integer). */
  capMs: number;
}

/**
 * Returns the ceiling of the jitter window for an attempt:
 * `min(capMs, baseMs * 2^(attempt-1))`.
 *
 * @param attempt The failed attempt number, starting at 1.
 * @param policy The backoff policy.
 * @throws RangeError if `attempt` is not a safe integer >= 1, or the policy is
 *   invalid.
 */
export function backoffCeiling(attempt: number, policy: BackoffPolicy): number {
  assertPositiveInteger(policy.baseMs, "baseMs");
  assertPositiveInteger(policy.capMs, "capMs");
  if (!Number.isSafeInteger(attempt) || attempt < 1) {
    throw new RangeError(`attempt must be an integer >= 1, got ${attempt}`);
  }
  return Math.min(policy.capMs, policy.baseMs * 2 ** (attempt - 1));
}

/**
 * Computes the delay before retrying after a failed attempt, using "full
 * jitter": a uniformly distributed integer in
 * `[0, min(capMs, baseMs * 2^(attempt-1))]`.
 *
 * @param attempt The failed attempt number, starting at 1.
 * @param policy The backoff policy.
 * @param rng Source of randomness in [0, 1); inject a seeded one for determinism.
 * @returns Delay in milliseconds, an integer in the jitter window.
 * @throws RangeError if `attempt` is not a safe integer >= 1, or the policy is
 *   invalid.
 */
export function backoffDelay(attempt: number, policy: BackoffPolicy, rng: Rng): number {
  const ceiling = backoffCeiling(attempt, policy);
  return Math.floor(rng() * (ceiling + 1));
}

function assertPositiveInteger(value: number, name: string): void {
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new RangeError(`${name} must be a positive integer, got ${value}`);
  }
}
