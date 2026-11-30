import { useEffect, useState } from "react";

import { EVENTS_PATH, StatsClient } from "./eventStream";
import { appendSample } from "./model";
import type { ConnectionStatus, StatsEvent, ThroughputSample } from "./types";

/** What the dashboard renders: connection state, latest event and throughput history. */
export interface StatsState {
  /** State of the event stream. */
  readonly status: ConnectionStatus;
  /** Latest valid event, or `null` before the first one. */
  readonly stats: StatsEvent | null;
  /** Throughput samples, oldest first. */
  readonly history: readonly ThroughputSample[];
}

const INITIAL_STATE: StatsState = {
  status: "connecting",
  stats: null,
  history: [],
};

/**
 * Subscribes to the metrics stream while the component is mounted. The stream
 * reconnects by itself after a failure and is closed on unmount.
 *
 * @param url Path of the event stream. Default {@link EVENTS_PATH}.
 * @returns The current state. It changes at most once per received event.
 */
export function useStats(url: string = EVENTS_PATH): StatsState {
  const [state, setState] = useState<StatsState>(INITIAL_STATE);

  useEffect(() => {
    const client = new StatsClient({
      url,
      onStatus: (status) => {
        setState((previous) => ({ ...previous, status }));
      },
      onStats: (stats) => {
        setState((previous) => ({
          status: "live",
          stats,
          history: appendSample(previous.history, {
            at: stats.at,
            perSec: stats.throughputPerSec,
          }),
        }));
      },
    });
    client.start();
    return () => {
      client.stop();
    };
  }, [url]);

  return state;
}
