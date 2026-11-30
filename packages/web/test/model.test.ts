import { describe, expect, it } from "vitest";
import fc from "fast-check";

import {
  appendSample,
  chartGeometry,
  formatLatency,
  formatRate,
  HISTORY_LENGTH,
  MAX_EVENT_LENGTH,
  MAX_OWNER_LENGTH,
  MAX_WORKERS,
  parseStatsEvent,
  RETRY_BASE_MS,
  RETRY_MAX_MS,
  retryDelayMs,
  totalJobs,
} from "../src/model";
import type { StatsEvent, WorkerView } from "../src/types";

const VALID_EVENT: StatsEvent = {
  at: 1_700_000_000_000,
  queue: {
    byState: { queued: 4, running: 2, succeeded: 10, dead: 1 },
    stuck: 0,
    reclaimed: 7,
  },
  throughputPerSec: 2.5,
  latencyMs: { p50: 120, p95: 800, p99: null },
  workers: [
    { id: 1, owner: "demo-1", state: "running" },
    { id: 2, owner: "demo-2", state: "dead" },
  ],
};

const countArb = fc.nat({ max: 1_000_000 });
const latencyArb = fc.option(fc.nat({ max: 60_000 }).map((n) => n / 8), {
  nil: null,
});
const workerArb: fc.Arbitrary<WorkerView> = fc.record({
  id: fc.integer({ min: 1, max: MAX_WORKERS }),
  owner: fc.string({ maxLength: 40 }),
  state: fc.constantFrom("running" as const, "dead" as const),
});
const eventArb: fc.Arbitrary<StatsEvent> = fc.record({
  at: fc.nat({ max: Number.MAX_SAFE_INTEGER }),
  queue: fc.record({
    byState: fc.record({
      queued: countArb,
      running: countArb,
      succeeded: countArb,
      dead: countArb,
    }),
    stuck: countArb,
    reclaimed: countArb,
  }),
  throughputPerSec: fc.nat({ max: 8_000 }).map((n) => n / 8),
  latencyMs: fc.record({ p50: latencyArb, p95: latencyArb, p99: latencyArb }),
  workers: fc.array(workerArb, { maxLength: 16 }),
});

describe("parseStatsEvent", () => {
  it("accepts a well-formed event and returns it unchanged", () => {
    expect(parseStatsEvent(JSON.stringify(VALID_EVENT))).toEqual(VALID_EVENT);
  });

  it("ignores fields it does not use", () => {
    const text = JSON.stringify({ ...VALID_EVENT, byQueue: [], extra: 1 });
    expect(parseStatsEvent(text)).toEqual(VALID_EVENT);
  });

  it("round-trips any generated event", () => {
    fc.assert(
      fc.property(eventArb, (event) => {
        expect(parseStatsEvent(JSON.stringify(event))).toEqual(event);
      }),
    );
  });

  it("accepts data exactly at the size limit and rejects one character more", () => {
    const padding = (length: number): string =>
      JSON.stringify({ ...VALID_EVENT, pad: "x".repeat(length) });
    const base = padding(0).length;
    expect(parseStatsEvent(padding(MAX_EVENT_LENGTH - base))).toEqual({
      ...VALID_EVENT,
    });
    expect(parseStatsEvent(padding(MAX_EVENT_LENGTH - base + 1))).toBeNull();
  });

  it.each([
    ["empty text", ""],
    ["invalid JSON", "{"],
    ["JSON null", "null"],
    ["JSON array", "[]"],
    ["JSON string", '"stats"'],
  ])("returns null for %s", (_label, text) => {
    expect(parseStatsEvent(text)).toBeNull();
  });

  it("returns null when a required field is missing", () => {
    const { at, throughputPerSec, latencyMs, workers } = VALID_EVENT;
    expect(
      parseStatsEvent(JSON.stringify({ at, throughputPerSec, latencyMs, workers })),
    ).toBeNull();
  });

  it("rejects an event without a reclaimed count, or with an invalid one", () => {
    const withReclaimed = (reclaimed: unknown): string =>
      JSON.stringify({
        ...VALID_EVENT,
        queue: { ...VALID_EVENT.queue, reclaimed },
      });
    const withoutReclaimed = {
      byState: VALID_EVENT.queue.byState,
      stuck: VALID_EVENT.queue.stuck,
    };
    expect(
      parseStatsEvent(JSON.stringify({ ...VALID_EVENT, queue: withoutReclaimed })),
    ).toBeNull();
    for (const invalid of [-1, 1.5, "7", null, Number.MAX_SAFE_INTEGER + 1, Number.NaN]) {
      expect(parseStatsEvent(withReclaimed(invalid))).toBeNull();
    }
  });

  it("accepts a reclaimed count of 0 and the largest safe integer", () => {
    for (const reclaimed of [0, Number.MAX_SAFE_INTEGER]) {
      const text = JSON.stringify({
        ...VALID_EVENT,
        queue: { ...VALID_EVENT.queue, reclaimed },
      });
      expect(parseStatsEvent(text)?.queue.reclaimed).toBe(reclaimed);
    }
  });

  it("rejects negative and non-numeric throughput", () => {
    for (const throughputPerSec of [-1, -0.1, "2", null]) {
      const text = JSON.stringify({ ...VALID_EVENT, throughputPerSec });
      expect(parseStatsEvent(text)).toBeNull();
    }
  });

  it("accepts a fractional throughput", () => {
    const text = JSON.stringify({ ...VALID_EVENT, throughputPerSec: 0.125 });
    expect(parseStatsEvent(text)?.throughputPerSec).toBe(0.125);
  });

  it("rejects a worker with an unknown state, an id below 1 or a long owner", () => {
    const withWorkers = (workers: unknown): string =>
      JSON.stringify({ ...VALID_EVENT, workers });
    expect(
      parseStatsEvent(
        withWorkers([{ id: 1, owner: "a", state: "paused" }]),
      ),
    ).toBeNull();
    expect(
      parseStatsEvent(withWorkers([{ id: 0, owner: "a", state: "dead" }])),
    ).toBeNull();
    expect(
      parseStatsEvent(
        withWorkers([
          { id: 1, owner: "x".repeat(MAX_OWNER_LENGTH + 1), state: "dead" },
        ]),
      ),
    ).toBeNull();
  });

  it("rejects more workers than the limit", () => {
    const workers = Array.from({ length: MAX_WORKERS + 1 }, (_, index) => ({
      id: index + 1,
      owner: "o",
      state: "running",
    }));
    expect(parseStatsEvent(JSON.stringify({ ...VALID_EVENT, workers }))).toBeNull();
  });

  it("rejects a latency that is neither a number nor null", () => {
    const latencyMs = { p50: "120", p95: 1, p99: 1 };
    expect(parseStatsEvent(JSON.stringify({ ...VALID_EVENT, latencyMs }))).toBeNull();
  });

  it("never throws on arbitrary text", () => {
    fc.assert(
      fc.property(fc.string({ maxLength: 500 }), (text) => {
        const result = parseStatsEvent(text);
        expect(result === null || typeof result === "object").toBe(true);
      }),
    );
  });
});

describe("appendSample", () => {
  const sample = (index: number) => ({ at: index, perSec: index });

  it("keeps the newest samples up to the history length", () => {
    fc.assert(
      fc.property(fc.nat({ max: 3 * HISTORY_LENGTH }), (count) => {
        let history: ReturnType<typeof appendSample> = [];
        for (let index = 0; index < count; index += 1) {
          history = appendSample(history, sample(index));
        }
        expect(history.length).toBe(Math.min(count, HISTORY_LENGTH));
        if (count > 0) {
          expect(history.at(-1)).toEqual(sample(count - 1));
          expect(history[0]).toEqual(sample(Math.max(0, count - HISTORY_LENGTH)));
        }
      }),
    );
  });

  it("does not modify the array it is given", () => {
    const before = [sample(1)];
    appendSample(before, sample(2));
    expect(before).toEqual([sample(1)]);
  });
});

describe("chartGeometry", () => {
  it("draws nothing for fewer than two values", () => {
    expect(chartGeometry([], 100, 10)).toEqual({ line: "", area: "", max: 1 });
    expect(chartGeometry([5], 100, 10)).toEqual({ line: "", area: "", max: 5 });
  });

  it("maps the first value to the left edge and the largest to the top", () => {
    expect(chartGeometry([0, 2], 100, 10)).toEqual({
      line: "M0.0 10.0 L100.0 0.0",
      area: "M0.0 10.0 L100.0 0.0 L100.0 10 L0 10 Z",
      max: 2,
    });
  });

  it("uses a scale of at least 1 for an idle chart", () => {
    expect(chartGeometry([0, 0, 0], 100, 10).max).toBe(1);
  });

  it("keeps every point inside the box", () => {
    fc.assert(
      fc.property(
        fc.array(fc.nat({ max: 10_000 }).map((n) => n / 16), { minLength: 2, maxLength: 130 }),
        (values) => {
          const width = 640;
          const height = 160;
          const { line, max } = chartGeometry(values, width, height);
          const points = [...line.matchAll(/[ML](-?[\d.]+) (-?[\d.]+)/g)];
          expect(points).toHaveLength(values.length);
          for (const [, x, y] of points) {
            expect(Number(x)).toBeGreaterThanOrEqual(0);
            expect(Number(x)).toBeLessThanOrEqual(width);
            expect(Number(y)).toBeGreaterThanOrEqual(0);
            expect(Number(y)).toBeLessThanOrEqual(height);
          }
          expect(max).toBe(Math.max(1, ...values));
        },
      ),
    );
  });

  it("draws a negative value on the baseline instead of below the chart", () => {
    const { line } = chartGeometry([-3, 1], 100, 10);
    expect(line).toBe("M0.0 10.0 L100.0 0.0");
  });
});

describe("retryDelayMs", () => {
  it("doubles from the base delay and stops at the maximum", () => {
    expect(retryDelayMs(0)).toBe(RETRY_BASE_MS);
    expect(retryDelayMs(1)).toBe(2 * RETRY_BASE_MS);
    expect(retryDelayMs(4)).toBe(16 * RETRY_BASE_MS);
    expect(retryDelayMs(5)).toBe(RETRY_MAX_MS);
    expect(retryDelayMs(1_000)).toBe(RETRY_MAX_MS);
  });

  it("treats negative and non-finite attempts as the first attempt", () => {
    for (const attempt of [-1, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(retryDelayMs(attempt)).toBe(RETRY_BASE_MS);
    }
  });

  it("is bounded and never decreases", () => {
    fc.assert(
      fc.property(fc.nat({ max: 1_000 }), (attempt) => {
        const delay = retryDelayMs(attempt);
        expect(delay).toBeGreaterThanOrEqual(RETRY_BASE_MS);
        expect(delay).toBeLessThanOrEqual(RETRY_MAX_MS);
        expect(retryDelayMs(attempt + 1)).toBeGreaterThanOrEqual(delay);
      }),
    );
  });
});

describe("formatting", () => {
  it("formats latency in whole milliseconds, or a dash when empty", () => {
    expect(formatLatency(null)).toBe("—");
    expect(formatLatency(0)).toBe("0 ms");
    expect(formatLatency(41.6)).toBe("42 ms");
  });

  it("formats a rate with one decimal place", () => {
    expect(formatRate(0)).toBe("0.0/s");
    expect(formatRate(3.456)).toBe("3.5/s");
  });

  it("sums the counts of all states", () => {
    expect(totalJobs({ queued: 1, running: 2, succeeded: 3, dead: 4 })).toBe(10);
  });
});
