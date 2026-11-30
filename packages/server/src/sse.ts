/**
 * Server-Sent Events stream of live metrics (design §3.3). Every connected
 * client receives one `stats` event per second, a `: ping` comment every 15
 * seconds to keep proxies from closing the connection, and `retry: 2000` on
 * connect. At most {@link MAX_SSE_CLIENTS} clients are served at once.
 *
 * The timers run only while at least one client is connected.
 */
import type { ServerResponse } from "node:http";

import {
  systemScheduler,
  type Clock,
  type Metrics,
  type Queue,
  type QueueStats,
  type Scheduler,
} from "@jobflow/core";

import type { WorkerView } from "./demo.js";
import { sendJson } from "./http.js";
import { every } from "./timers.js";

/** Clients served at the same time; the next one receives 503 (design §6). */
export const MAX_SSE_CLIENTS = 32;
/** Reconnection delay the browser is asked to use, in milliseconds. */
export const SSE_RETRY_MS = 2_000;
/** Interval between `stats` events. */
export const STATS_INTERVAL_MS = 1_000;
/** Interval between keepalive comments (design §3.3). */
export const KEEPALIVE_INTERVAL_MS = 15_000;
/**
 * Unsent bytes a client may fall behind by before it is disconnected. A client
 * that does not read keeps its buffer growing; past this point it is dropped.
 */
export const MAX_BUFFERED_BYTES = 256 * 1024;

const KEEPALIVE_FRAME = ": ping\n\n";
const SSE_HEADERS = {
  "content-type": "text/event-stream; charset=utf-8",
  "cache-control": "no-store",
  "x-content-type-options": "nosniff",
};

/** Payload of a `stats` event. */
export interface StatsEvent {
  /** Epoch milliseconds at which the snapshot was taken. */
  readonly at: number;
  /** Job counts by state, by queue and stuck jobs. */
  readonly queue: QueueStats;
  /** Completions per second over the metrics window. */
  readonly throughputPerSec: number;
  /** Enqueue-to-ack latency percentiles over the window; `null` when it is empty. */
  readonly latencyMs: {
    readonly p50: number | null;
    readonly p95: number | null;
    readonly p99: number | null;
  };
  /** Demo workers and their state. Empty when no demo pool runs. */
  readonly workers: readonly WorkerView[];
}

/** Configuration of an {@link EventStream}. */
export interface EventStreamOptions {
  /** Queue whose counts are reported. */
  readonly queue: Queue;
  /** Completion samples the latency and throughput figures are computed from. */
  readonly metrics: Metrics;
  /** Source of the current time, which must be the queue's clock. */
  readonly clock: Clock;
  /** Timer source. Default {@link systemScheduler}. */
  readonly scheduler?: Scheduler;
  /** Supplies the worker views included in each event. Default: none. */
  readonly workers?: () => readonly WorkerView[];
  /**
   * Receives exceptions thrown while building or sending an event. The
   * timers keep running. Without it, they are dropped.
   */
  readonly onError?: (error: unknown) => void;
}

/**
 * Fans live statistics out to the connected SSE clients. Use {@link EventStream.handle}
 * as the route handler for `GET /api/events` and {@link EventStream.close} on shutdown.
 */
export class EventStream {
  readonly #queue: Queue;
  readonly #metrics: Metrics;
  readonly #clock: Clock;
  readonly #scheduler: Scheduler;
  readonly #workers: () => readonly WorkerView[];
  readonly #onError: (error: unknown) => void;
  readonly #clients = new Set<ServerResponse>();
  #closed = false;
  #stopStats: (() => void) | null = null;
  #stopKeepalive: (() => void) | null = null;

  /** @param options Queue, metrics and clock, plus optional collaborators. */
  constructor(options: EventStreamOptions) {
    this.#queue = options.queue;
    this.#metrics = options.metrics;
    this.#clock = options.clock;
    this.#scheduler = options.scheduler ?? systemScheduler;
    this.#workers = options.workers ?? (() => []);
    this.#onError = options.onError ?? (() => undefined);
  }

  /** Number of clients currently connected. */
  get clientCount(): number {
    return this.#clients.size;
  }

  /**
   * Starts an event stream on the response. The first `stats` event is sent at
   * once, so a new client does not wait for the next second.
   *
   * Answers 503 instead when the stream is closed or already serves
   * {@link MAX_SSE_CLIENTS} clients.
   *
   * @param res The response of a `GET /api/events` request, not yet sent.
   */
  handle(res: ServerResponse): void {
    if (this.#closed) {
      refuse(res, "shutting_down", "server is shutting down");
      return;
    }
    if (this.#clients.size >= MAX_SSE_CLIENTS) {
      refuse(res, "too_many_clients", "too many event stream clients");
      return;
    }
    const initial = this.#frameFor(this.#snapshot());
    res.writeHead(200, SSE_HEADERS);
    res.write(`retry: ${SSE_RETRY_MS}\n\n`);
    res.write(initial);
    this.#clients.add(res);
    const forget = (): void => {
      this.#clients.delete(res);
      if (this.#clients.size === 0) {
        this.#stopTimers();
      }
    };
    res.on("close", forget);
    res.on("error", forget);
    if (this.#stopStats === null) {
      this.#startTimers();
    }
  }

  /**
   * Stops the timers and ends every client's response. Clients that connect
   * afterwards receive 503. Safe to call more than once.
   */
  close(): void {
    this.#closed = true;
    this.#stopTimers();
    for (const res of this.#clients) {
      res.end();
    }
    this.#clients.clear();
  }

  #startTimers(): void {
    this.#stopStats = every(
      this.#scheduler,
      STATS_INTERVAL_MS,
      () => {
        this.#broadcast(this.#frameFor(this.#snapshot()));
      },
      this.#onError,
    );
    this.#stopKeepalive = every(
      this.#scheduler,
      KEEPALIVE_INTERVAL_MS,
      () => {
        this.#broadcast(KEEPALIVE_FRAME);
      },
      this.#onError,
    );
  }

  #stopTimers(): void {
    this.#stopStats?.();
    this.#stopStats = null;
    this.#stopKeepalive?.();
    this.#stopKeepalive = null;
  }

  /**
   * Writes the frame to every client that has not ended. A client whose unsent
   * buffer exceeds {@link MAX_BUFFERED_BYTES} is destroyed; its `close` event
   * then removes it from the set.
   */
  #broadcast(frame: string): void {
    for (const res of this.#clients) {
      if (res.writableEnded) {
        continue;
      }
      const flushed = res.write(frame);
      if (!flushed && res.writableLength > MAX_BUFFERED_BYTES) {
        res.destroy();
      }
    }
  }

  #snapshot(): StatsEvent {
    const now = this.#clock.now();
    return {
      at: now,
      queue: this.#queue.stats(now),
      throughputPerSec: this.#metrics.throughputPerSec(now),
      latencyMs: {
        p50: this.#metrics.percentile(50, now),
        p95: this.#metrics.percentile(95, now),
        p99: this.#metrics.percentile(99, now),
      },
      workers: this.#workers(),
    };
  }

  #frameFor(event: StatsEvent): string {
    return `event: stats\ndata: ${JSON.stringify(event)}\n\n`;
  }
}

function refuse(res: ServerResponse, code: string, message: string): void {
  sendJson(res, 503, { error: code, message }, { "retry-after": "5" });
}
