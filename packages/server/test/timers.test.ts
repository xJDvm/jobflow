import { describe, expect, it } from "vitest";

import { every } from "../src/timers.js";

import { SimulatedTime } from "./support/simulated-time.js";

describe("every", () => {
  it("runs the tick once per interval", async () => {
    const time = new SimulatedTime();
    let runs = 0;
    every(time, 100, () => {
      runs += 1;
    }, () => undefined);
    await time.advance(350);
    expect(runs).toBe(3);
  });

  it("stops when the returned function is called", async () => {
    const time = new SimulatedTime();
    let runs = 0;
    const stop = every(time, 100, () => {
      runs += 1;
    }, () => undefined);
    await time.advance(150);
    stop();
    await time.advance(1_000);
    expect(runs).toBe(1);
    expect(time.pendingCount()).toBe(0);
  });

  it("stops itself when called from inside the tick", async () => {
    const time = new SimulatedTime();
    let runs = 0;
    const stop = every(time, 100, () => {
      runs += 1;
      stop();
    }, () => undefined);
    await time.advance(1_000);
    expect(runs).toBe(1);
    expect(time.pendingCount()).toBe(0);
  });

  it("reports a failing tick and keeps running", async () => {
    const time = new SimulatedTime();
    const failure = new Error("database is busy");
    const reported: unknown[] = [];
    let runs = 0;
    every(time, 100, () => {
      runs += 1;
      if (runs === 1) {
        throw failure;
      }
    }, (error) => {
      reported.push(error);
    });
    await time.advance(350);
    expect(runs).toBe(3);
    expect(reported).toEqual([failure]);
  });
});
