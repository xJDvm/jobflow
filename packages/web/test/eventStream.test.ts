import { describe, expect, it } from "vitest";

import {
  EVENTS_PATH,
  StatsClient,
  type EventSourceLike,
  type Scheduler,
} from "../src/eventStream";
import { RETRY_BASE_MS, RETRY_MAX_MS } from "../src/model";
import type { ConnectionStatus, StatsEvent } from "../src/types";

const CLOSED = 2;
const CONNECTING = 0;

const STATS: StatsEvent = {
  at: 1,
  queue: {
    byState: { queued: 0, running: 0, succeeded: 0, dead: 0 },
    stuck: 0,
    reclaimed: 0,
  },
  throughputPerSec: 1,
  latencyMs: { p50: null, p95: null, p99: null },
  workers: [],
};

type Listener = (event: { readonly data?: unknown }) => void;

/** An `EventSource` stand-in that tests drive by emitting events by hand. */
class FakeSource implements EventSourceLike {
  readyState = CONNECTING;
  closeCount = 0;
  readonly #listeners = new Map<string, Listener[]>();

  addEventListener(type: string, listener: Listener): void {
    this.#listeners.set(type, [...(this.#listeners.get(type) ?? []), listener]);
  }

  close(): void {
    this.closeCount += 1;
    this.readyState = CLOSED;
  }

  emit(type: string, event: { readonly data?: unknown } = {}): void {
    for (const listener of this.#listeners.get(type) ?? []) {
      listener(event);
    }
  }
}

/** A scheduler that records timers and runs them only when the test asks. */
class ManualScheduler {
  readonly pending: { readonly ms: number; readonly run: () => void; cancelled: boolean }[] = [];

  readonly schedule: Scheduler = (callback, ms) => {
    const entry = { ms, run: callback, cancelled: false };
    this.pending.push(entry);
    return () => {
      entry.cancelled = true;
    };
  };

  /** Runs the oldest timer that was not cancelled and returns its delay. */
  fire(): number {
    const next = this.pending.find((entry) => !entry.cancelled);
    if (next === undefined) {
      throw new Error("no timer is pending");
    }
    next.cancelled = true;
    next.run();
    return next.ms;
  }

  get active(): number {
    return this.pending.filter((entry) => !entry.cancelled).length;
  }
}

function setup(): {
  client: StatsClient;
  sources: FakeSource[];
  timers: ManualScheduler;
  statuses: ConnectionStatus[];
  stats: StatsEvent[];
} {
  const sources: FakeSource[] = [];
  const timers = new ManualScheduler();
  const statuses: ConnectionStatus[] = [];
  const stats: StatsEvent[] = [];
  const client = new StatsClient({
    url: EVENTS_PATH,
    createSource: (url) => {
      expect(url).toBe(EVENTS_PATH);
      const source = new FakeSource();
      sources.push(source);
      return source;
    },
    schedule: timers.schedule,
    onStatus: (status) => {
      statuses.push(status);
    },
    onStats: (event) => {
      stats.push(event);
    },
  });
  return { client, sources, timers, statuses, stats };
}

/** Makes the most recent source fail for good, as a refused response does. */
function refuse(source: FakeSource): void {
  source.readyState = CLOSED;
  source.emit("error");
}

describe("StatsClient", () => {
  it("opens one source on start and reports live once it opens", () => {
    const { client, sources, statuses } = setup();
    client.start();
    client.start();
    expect(sources).toHaveLength(1);
    sources[0]?.emit("open");
    expect(statuses).toEqual(["live"]);
  });

  it("passes valid stats events on and drops invalid ones", () => {
    const { client, sources, stats } = setup();
    client.start();
    const source = sources[0];
    source?.emit("stats", { data: JSON.stringify(STATS) });
    source?.emit("stats", { data: "not json" });
    source?.emit("stats", { data: 42 });
    source?.emit("stats", {});
    expect(stats).toEqual([STATS]);
  });

  it("leaves reconnection to the browser while the source is still connecting", () => {
    const { client, sources, timers, statuses } = setup();
    client.start();
    sources[0]?.emit("error");
    expect(statuses).toEqual(["reconnecting"]);
    expect(sources).toHaveLength(1);
    expect(timers.active).toBe(0);
  });

  it("reconnects with backoff after the browser gives up", () => {
    const { client, sources, timers } = setup();
    client.start();
    refuse(sources[0] as FakeSource);
    expect(sources[0]?.closeCount).toBe(1);
    expect(timers.fire()).toBe(RETRY_BASE_MS);
    expect(sources).toHaveLength(2);

    refuse(sources[1] as FakeSource);
    expect(timers.fire()).toBe(2 * RETRY_BASE_MS);
    expect(sources).toHaveLength(3);
  });

  it("resets the backoff once a connection opens", () => {
    const { client, sources, timers } = setup();
    client.start();
    refuse(sources[0] as FakeSource);
    timers.fire();
    refuse(sources[1] as FakeSource);
    timers.fire();
    sources[2]?.emit("open");
    refuse(sources[2] as FakeSource);
    expect(timers.fire()).toBe(RETRY_BASE_MS);
  });

  it("never waits longer than the maximum delay", () => {
    const { client, sources, timers } = setup();
    client.start();
    let source = sources[0] as FakeSource;
    let last = 0;
    for (let failure = 0; failure < 12; failure += 1) {
      refuse(source);
      last = timers.fire();
      source = sources[sources.length - 1] as FakeSource;
    }
    expect(last).toBe(RETRY_MAX_MS);
  });

  it("reports reconnecting while waiting for the next attempt", () => {
    const { client, sources, statuses } = setup();
    client.start();
    refuse(sources[0] as FakeSource);
    expect(statuses.at(-1)).toBe("reconnecting");
  });

  it("closes the source and cancels the pending retry on stop", () => {
    const { client, sources, timers } = setup();
    client.start();
    refuse(sources[0] as FakeSource);
    client.stop();
    expect(timers.active).toBe(0);
    client.stop();
    expect(sources).toHaveLength(1);
  });

  it("closes an open source on stop", () => {
    const { client, sources } = setup();
    client.start();
    client.stop();
    expect(sources[0]?.closeCount).toBe(1);
  });

  it("can be started again after it was stopped", () => {
    const { client, sources } = setup();
    client.start();
    client.stop();
    client.start();
    expect(sources).toHaveLength(2);
  });
});
