import { describe, expect, it } from "vitest";

import { mulberry32 } from "../src/index.js";

function take(n: number, seed: number): number[] {
  const rng = mulberry32(seed);
  return Array.from({ length: n }, () => rng());
}

describe("mulberry32", () => {
  it("is deterministic for the same seed", () => {
    expect(take(64, 42)).toEqual(take(64, 42));
    expect(take(64, -7)).toEqual(take(64, -7));
  });

  it("produces different sequences for different seeds", () => {
    expect(take(16, 1)).not.toEqual(take(16, 2));
  });

  it("produces values in [0, 1)", () => {
    for (const seed of [0, 1, -1, 0xffffffff, 2 ** 40, Number.MAX_SAFE_INTEGER]) {
      for (const value of take(1_000, seed)) {
        expect(value).toBeGreaterThanOrEqual(0);
        expect(value).toBeLessThan(1);
      }
    }
  });

  it("spreads values across the interval", () => {
    const values = take(10_000, 123);
    const mean = values.reduce((sum, v) => sum + v, 0) / values.length;
    expect(mean).toBeGreaterThan(0.45);
    expect(mean).toBeLessThan(0.55);
  });

  it("rejects seeds that are not safe integers", () => {
    expect(() => mulberry32(0.5)).toThrow(RangeError);
    expect(() => mulberry32(Number.NaN)).toThrow(RangeError);
    expect(() => mulberry32(Number.MAX_SAFE_INTEGER + 1)).toThrow(RangeError);
  });
});
