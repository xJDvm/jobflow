import { describe, expect, it } from "vitest";

import { ManualClock, systemClock } from "../src/index.js";

describe("ManualClock", () => {
  it("starts at zero by default and at the given instant", () => {
    expect(new ManualClock().now()).toBe(0);
    expect(new ManualClock(1_700_000_000_000).now()).toBe(1_700_000_000_000);
  });

  it("advances only when told to", () => {
    const clock = new ManualClock(100);
    expect(clock.now()).toBe(100);
    clock.advance(250);
    expect(clock.now()).toBe(350);
    clock.advance(0);
    expect(clock.now()).toBe(350);
  });

  it("can be set, including backwards to model clock skew", () => {
    const clock = new ManualClock(1_000);
    clock.set(5_000);
    expect(clock.now()).toBe(5_000);
    clock.set(-42);
    expect(clock.now()).toBe(-42);
  });

  it("rejects negative or non-integer advances", () => {
    const clock = new ManualClock();
    expect(() => clock.advance(-1)).toThrow(RangeError);
    expect(() => clock.advance(1.5)).toThrow(RangeError);
    expect(() => clock.advance(Number.NaN)).toThrow(RangeError);
    expect(() => clock.advance(Number.MAX_SAFE_INTEGER + 1)).toThrow(RangeError);
    expect(clock.now()).toBe(0);
  });

  it("rejects non-integer times", () => {
    const clock = new ManualClock();
    expect(() => clock.set(Number.POSITIVE_INFINITY)).toThrow(RangeError);
    expect(() => clock.set(0.5)).toThrow(RangeError);
    expect(() => new ManualClock(Number.NaN)).toThrow(RangeError);
  });
});

describe("systemClock", () => {
  it("reads epoch milliseconds from the operating system", () => {
    const before = Date.now();
    const now = systemClock.now();
    const after = Date.now();
    expect(now).toBeGreaterThanOrEqual(before);
    expect(now).toBeLessThanOrEqual(after);
  });
});
