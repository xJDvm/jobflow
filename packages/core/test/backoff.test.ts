import fc from "fast-check";
import { describe, expect, it } from "vitest";

import { backoffCeiling, backoffDelay, mulberry32 } from "../src/index.js";

const policy = { baseMs: 100, capMs: 5_000 };

const policyArb = fc.record({
  baseMs: fc.integer({ min: 1, max: 1_000_000 }),
  capMs: fc.integer({ min: 1, max: 10_000_000 }),
});

describe("backoffCeiling", () => {
  it("doubles from baseMs and is capped at capMs", () => {
    expect(backoffCeiling(1, policy)).toBe(100);
    expect(backoffCeiling(2, policy)).toBe(200);
    expect(backoffCeiling(3, policy)).toBe(400);
    expect(backoffCeiling(6, policy)).toBe(3_200);
    expect(backoffCeiling(7, policy)).toBe(5_000);
    expect(backoffCeiling(Number.MAX_SAFE_INTEGER, policy)).toBe(5_000);
  });

  it("never exceeds capMs when baseMs is larger than capMs", () => {
    expect(backoffCeiling(1, { baseMs: 900, capMs: 300 })).toBe(300);
  });
});

describe("backoffDelay", () => {
  it("returns 0 when the rng returns 0 and the ceiling when it is just below 1", () => {
    expect(backoffDelay(3, policy, () => 0)).toBe(0);
    expect(backoffDelay(3, policy, () => 0.999_999_999)).toBe(400);
  });

  it("returns integers", () => {
    const rng = mulberry32(9);
    for (let attempt = 1; attempt <= 20; attempt++) {
      const delay = backoffDelay(attempt, policy, rng);
      expect(Number.isInteger(delay)).toBe(true);
    }
  });

  it("stays within [0, ceiling] for any attempt, policy and seed", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 1, max: 10_000 }),
        policyArb,
        fc.integer({ min: 0, max: 0xffffffff }),
        (attempt, p, seed) => {
          const delay = backoffDelay(attempt, p, mulberry32(seed));
          expect(Number.isInteger(delay)).toBe(true);
          expect(delay).toBeGreaterThanOrEqual(0);
          expect(delay).toBeLessThanOrEqual(backoffCeiling(attempt, p));
        },
      ),
    );
  });

  it("has a ceiling that never decreases as the attempt grows", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 1, max: 10_000 }),
        policyArb,
        (attempt, p) => {
          expect(backoffCeiling(attempt, p)).toBeLessThanOrEqual(
            backoffCeiling(attempt + 1, p),
          );
        },
      ),
    );
  });

  it("is deterministic for the same seed", () => {
    const first = Array.from({ length: 10 }, (_, i) => backoffDelay(i + 1, policy, mulberry32(5)));
    const second = Array.from({ length: 10 }, (_, i) => backoffDelay(i + 1, policy, mulberry32(5)));
    expect(first).toEqual(second);
  });

  it.each([0, -1, 1.5, Number.NaN, Number.NEGATIVE_INFINITY, Number.MAX_SAFE_INTEGER + 1])(
    "throws RangeError for attempt %s",
    (attempt) => {
      expect(() => backoffDelay(attempt, policy, () => 0.5)).toThrow(RangeError);
      expect(() => backoffCeiling(attempt, policy)).toThrow(RangeError);
    },
  );

  it.each([
    { baseMs: 0, capMs: 10 },
    { baseMs: -1, capMs: 10 },
    { baseMs: 1.5, capMs: 10 },
    { baseMs: Number.NaN, capMs: 10 },
    { baseMs: 10, capMs: 0 },
    { baseMs: 10, capMs: -5 },
    { baseMs: 10, capMs: 2.5 },
    { baseMs: 10, capMs: Number.POSITIVE_INFINITY },
  ])("throws RangeError for invalid policy %o", (invalid) => {
    expect(() => backoffDelay(1, invalid, () => 0.5)).toThrow(RangeError);
  });
});
