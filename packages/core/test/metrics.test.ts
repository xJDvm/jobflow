/*
 * Unit and property tests of the sliding-window metrics (design §3.1 and §4).
 * Percentiles are checked against a sorted reference, and throughput against a
 * plain count over the window. All time comes from a ManualClock.
 */
import fc from "fast-check";
import { describe, expect, it } from "vitest";

import { ManualClock, Metrics } from "../src/index.js";

const WINDOW_MS = 10_000;
const START = 1_000_000;
const NUM_RUNS = 300;

/**
 * Nearest-rank reference, written with integer arithmetic only: the answer is
 * the smallest sorted value whose cumulative share reaches p percent.
 */
function referencePercentile(sorted: readonly number[], p: number): number {
  for (let index = 0; index < sorted.length; index++) {
    if ((index + 1) * 100 >= p * sorted.length) {
      return sorted[index] ?? NaN;
    }
  }
  return NaN;
}

describe("Metrics.percentile", () => {
  it("matches the nearest-rank reference on a sorted copy of the samples", () => {
    fc.assert(
      fc.property(
        fc.array(fc.nat({ max: 100_000 }), { minLength: 1, maxLength: 200 }),
        fc.integer({ min: 0, max: 100 }),
        (latencies, p) => {
          const metrics = new Metrics({ windowMs: WINDOW_MS });
          for (const latency of latencies) {
            metrics.record(latency, START);
          }
          const sorted = [...latencies].sort((a, b) => a - b);
          expect(metrics.percentile(p, START)).toBe(referencePercentile(sorted, p));
        },
      ),
      { numRuns: NUM_RUNS, seed: 20261130 },
    );
  });

  it("uses the nearest-rank definition on a known example", () => {
    const metrics = new Metrics({ windowMs: WINDOW_MS });
    for (const latency of [15, 20, 35, 40, 50]) {
      metrics.record(latency, START);
    }
    expect(metrics.percentile(30, START)).toBe(20);
    expect(metrics.percentile(40, START)).toBe(20);
    expect(metrics.percentile(50, START)).toBe(35);
    expect(metrics.percentile(95, START)).toBe(50);
    expect(metrics.percentile(99, START)).toBe(50);
    expect(metrics.percentile(100, START)).toBe(50);
  });

  it("returns the minimum for p = 0 and the single sample for one sample", () => {
    const metrics = new Metrics({ windowMs: WINDOW_MS });
    metrics.record(7, START);
    expect(metrics.percentile(0, START)).toBe(7);
    expect(metrics.percentile(50, START)).toBe(7);
    expect(metrics.percentile(99, START)).toBe(7);
  });

  it("returns null when the window holds no samples", () => {
    const metrics = new Metrics({ windowMs: WINDOW_MS });
    expect(metrics.percentile(50, START)).toBeNull();
    metrics.record(3, START);
    expect(metrics.percentile(50, START + WINDOW_MS - 1)).toBe(3);
    expect(metrics.percentile(50, START + WINDOW_MS)).toBeNull();
  });

  it("rejects percentiles outside [0, 100] and non-finite values", () => {
    const metrics = new Metrics({ windowMs: WINDOW_MS });
    for (const p of [-1, 100.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() => metrics.percentile(p, START)).toThrow(RangeError);
    }
  });
});

describe("Metrics window", () => {
  it("discards samples older than the window", () => {
    const clock = new ManualClock(START);
    const metrics = new Metrics({ windowMs: 1_000 });
    metrics.record(100, clock.now());
    clock.advance(999);
    expect(metrics.percentile(50, clock.now())).toBe(100);
    clock.advance(1);
    expect(metrics.percentile(50, clock.now())).toBeNull();
  });

  it("keeps a sample at now - windowMs + 1 and drops one at now - windowMs", () => {
    const metrics = new Metrics({ windowMs: 1_000 });
    metrics.record(1, START);
    metrics.record(2, START + 1);
    expect(metrics.throughputPerSec(START + 1_000)).toBe(1);
  });

  it("ignores samples stamped after the query time", () => {
    const metrics = new Metrics({ windowMs: 1_000 });
    metrics.record(5, START + 500);
    expect(metrics.throughputPerSec(START)).toBe(0);
    expect(metrics.percentile(50, START)).toBeNull();
    expect(metrics.percentile(50, START + 500)).toBe(5);
  });

  it("counts only the window when samples are spread over time", () => {
    fc.assert(
      fc.property(
        fc.array(fc.nat({ max: 5_000 }), { maxLength: 150 }),
        fc.nat({ max: 5_000 }),
        (offsets, queryOffset) => {
          const windowMs = 1_000;
          const metrics = new Metrics({ windowMs });
          for (const offset of offsets) {
            metrics.record(0, START + offset);
          }
          const now = START + queryOffset;
          const expected = offsets.filter(
            (offset) => START + offset > now - windowMs && START + offset <= now,
          ).length;
          expect(metrics.throughputPerSec(now)).toBe(expected / (windowMs / 1000));
        },
      ),
      { numRuns: NUM_RUNS, seed: 20261130 },
    );
  });

  it("overwrites the oldest sample once the capacity is reached", () => {
    const metrics = new Metrics({ windowMs: WINDOW_MS, capacity: 3 });
    for (const latency of [1, 2, 3, 4, 5]) {
      metrics.record(latency, START);
    }
    expect(metrics.throughputPerSec(START)).toBe(3 / (WINDOW_MS / 1000));
    expect(metrics.percentile(0, START)).toBe(3);
    expect(metrics.percentile(100, START)).toBe(5);
  });

  it("computes percentiles of the newest samples once the buffer is full", () => {
    fc.assert(
      fc.property(
        fc.array(fc.nat({ max: 1_000 }), { minLength: 1, maxLength: 60 }),
        fc.integer({ min: 1, max: 20 }),
        fc.integer({ min: 0, max: 100 }),
        (latencies, capacity, p) => {
          const metrics = new Metrics({ windowMs: WINDOW_MS, capacity });
          for (const latency of latencies) {
            metrics.record(latency, START);
          }
          const newest = latencies.slice(-capacity).sort((a, b) => a - b);
          expect(metrics.percentile(p, START)).toBe(referencePercentile(newest, p));
        },
      ),
      { numRuns: NUM_RUNS, seed: 20261130 },
    );
  });
});

describe("Metrics.throughputPerSec", () => {
  it("is zero for an empty window", () => {
    const metrics = new Metrics({ windowMs: WINDOW_MS });
    expect(metrics.throughputPerSec(START)).toBe(0);
  });

  it("divides completions by the window length in seconds", () => {
    const clock = new ManualClock(START);
    const metrics = new Metrics({ windowMs: 2_000 });
    for (let index = 0; index < 6; index++) {
      clock.advance(100);
      metrics.record(10, clock.now());
    }
    expect(metrics.throughputPerSec(clock.now())).toBe(3);
  });

  it("drops to zero as the completions leave the window", () => {
    const clock = new ManualClock(START);
    const metrics = new Metrics({ windowMs: 1_000 });
    for (let index = 0; index < 4; index++) {
      metrics.record(1, clock.now());
    }
    expect(metrics.throughputPerSec(clock.now())).toBe(4);
    clock.advance(500);
    metrics.record(1, clock.now());
    clock.advance(600);
    expect(metrics.throughputPerSec(clock.now())).toBe(1);
    clock.advance(1_000);
    expect(metrics.throughputPerSec(clock.now())).toBe(0);
  });
});

describe("Metrics input validation", () => {
  it("rejects a window or capacity that is not a positive integer in range", () => {
    expect(() => new Metrics({ windowMs: 0 })).toThrow(RangeError);
    expect(() => new Metrics({ windowMs: -1 })).toThrow(RangeError);
    expect(() => new Metrics({ windowMs: 1.5 })).toThrow(RangeError);
    expect(() => new Metrics({ windowMs: Number.NaN })).toThrow(RangeError);
    expect(() => new Metrics({ windowMs: 1_000, capacity: 0 })).toThrow(RangeError);
    expect(() => new Metrics({ windowMs: 1_000, capacity: 1_000_001 })).toThrow(RangeError);
    expect(() => new Metrics({ windowMs: 1_000, capacity: 2.5 })).toThrow(RangeError);
  });

  it("accepts the boundary values of the capacity", () => {
    expect(() => new Metrics({ windowMs: 1, capacity: 1 })).not.toThrow();
    expect(() => new Metrics({ windowMs: 1, capacity: 1_000_000 })).not.toThrow();
  });

  it("rejects latencies that are negative, fractional or not finite", () => {
    const metrics = new Metrics({ windowMs: WINDOW_MS });
    for (const latency of [-1, 0.5, Number.NaN, Number.POSITIVE_INFINITY, 2 ** 53]) {
      expect(() => metrics.record(latency, START)).toThrow(RangeError);
    }
  });

  it("accepts zero latency and rejects a non-integer timestamp", () => {
    const metrics = new Metrics({ windowMs: WINDOW_MS });
    metrics.record(0, START);
    expect(metrics.percentile(50, START)).toBe(0);
    expect(() => metrics.record(1, START + 0.5)).toThrow(RangeError);
    expect(() => metrics.throughputPerSec(Number.NaN)).toThrow(RangeError);
    expect(() => metrics.percentile(50, 2 ** 53)).toThrow(RangeError);
  });
});
