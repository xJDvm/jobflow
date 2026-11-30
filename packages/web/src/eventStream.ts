/**
 * Connection to the `GET /api/events` stream. Wraps an `EventSource` and
 * reconnects with backoff when the browser gives up on it. The browser retries
 * on its own while the connection is still `CONNECTING`; this class handles the
 * case where the response was refused and the source is `CLOSED`.
 *
 * The class is independent of React so that the reconnection logic can be
 * tested with a fake source and a fake timer.
 */
import { parseStatsEvent, retryDelayMs } from "./model";
import type { ConnectionStatus, StatsEvent } from "./types";

/** Path of the metrics stream on the API. */
export const EVENTS_PATH = "/api/events";

/** `EventSource.CLOSED`, spelled out so the class works without a browser global. */
const READY_STATE_CLOSED = 2;

/** The part of `EventSource` that {@link StatsClient} uses. */
export interface EventSourceLike {
  readonly readyState: number;
  addEventListener(
    type: string,
    listener: (event: { readonly data?: unknown }) => void,
  ): void;
  close(): void;
}

/** Schedules `callback` after `ms` milliseconds and returns a function that cancels it. */
export type Scheduler = (callback: () => void, ms: number) => () => void;

/** Configuration of a {@link StatsClient}. */
export interface StatsClientOptions {
  /** URL of the event stream. */
  readonly url: string;
  /** Opens a source for the URL. Default: `new EventSource(url)`. */
  readonly createSource?: (url: string) => EventSourceLike;
  /** Timer used for reconnection delays. Default: `setTimeout`. */
  readonly schedule?: Scheduler;
  /** Receives every change of the connection status. */
  readonly onStatus: (status: ConnectionStatus) => void;
  /** Receives every valid `stats` event. Invalid events are dropped. */
  readonly onStats: (stats: StatsEvent) => void;
}

const defaultSchedule: Scheduler = (callback, ms) => {
  const handle = setTimeout(callback, ms);
  return () => {
    clearTimeout(handle);
  };
};

/**
 * Keeps one event stream open until {@link StatsClient.stop} is called. The
 * first connection attempt is made by {@link StatsClient.start}.
 */
export class StatsClient {
  readonly #options: StatsClientOptions;
  readonly #createSource: (url: string) => EventSourceLike;
  readonly #schedule: Scheduler;
  #source: EventSourceLike | null = null;
  #cancelRetry: (() => void) | null = null;
  #failures = 0;
  #running = false;

  /** @param options The URL, the callbacks and the optional collaborators. */
  constructor(options: StatsClientOptions) {
    this.#options = options;
    this.#createSource =
      options.createSource ?? ((url) => new EventSource(url));
    this.#schedule = options.schedule ?? defaultSchedule;
  }

  /** Opens the stream. Calling it again while running does nothing. */
  start(): void {
    if (this.#running) {
      return;
    }
    this.#running = true;
    this.#connect();
  }

  /** Closes the stream and cancels any pending reconnection. Safe to call twice. */
  stop(): void {
    this.#running = false;
    this.#cancelRetry?.();
    this.#cancelRetry = null;
    this.#source?.close();
    this.#source = null;
  }

  #connect(): void {
    const source = this.#createSource(this.#options.url);
    this.#source = source;
    source.addEventListener("open", () => {
      this.#failures = 0;
      this.#options.onStatus("live");
    });
    source.addEventListener("stats", (event) => {
      if (typeof event.data !== "string") {
        return;
      }
      const stats = parseStatsEvent(event.data);
      if (stats !== null) {
        this.#options.onStats(stats);
      }
    });
    source.addEventListener("error", () => {
      if (source.readyState !== READY_STATE_CLOSED) {
        this.#options.onStatus("reconnecting");
        return;
      }
      source.close();
      this.#source = null;
      this.#scheduleReconnect();
    });
  }

  #scheduleReconnect(): void {
    this.#options.onStatus("reconnecting");
    const delay = retryDelayMs(this.#failures);
    this.#failures += 1;
    this.#cancelRetry = this.#schedule(() => {
      this.#cancelRetry = null;
      if (this.#running) {
        this.#connect();
      }
    }, delay);
  }
}
