/**
 * A source of pseudo-random numbers in the half-open interval [0, 1).
 */
export type Rng = () => number;

/**
 * Creates a seeded pseudo-random generator (mulberry32). The same seed always
 * yields the same sequence, which makes jitter and simulations reproducible.
 *
 * This generator is NOT cryptographically secure. Use it only for jitter and
 * simulation, never for anything security-related.
 *
 * @param seed Any safe integer; it is reduced to 32 unsigned bits.
 * @throws RangeError if `seed` is not a safe integer.
 */
export function mulberry32(seed: number): Rng {
  if (!Number.isSafeInteger(seed)) {
    throw new RangeError(`seed must be a safe integer, got ${seed}`);
  }
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
