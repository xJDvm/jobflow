import type { ReactElement } from "react";

import { formatLatency } from "./model";
import type { LatencyPercentiles } from "./types";

/** Props of {@link LatencyTiles}. */
export interface LatencyTilesProps {
  /** Percentiles of enqueue-to-ack latency in milliseconds, `null` when empty. */
  readonly latency: LatencyPercentiles;
}

const TILES: readonly { readonly key: keyof LatencyPercentiles; readonly label: string }[] = [
  { key: "p50", label: "p50" },
  { key: "p95", label: "p95" },
  { key: "p99", label: "p99" },
];

/**
 * Three tiles with the p50, p95 and p99 latency of the metrics window.
 *
 * @param props The percentiles to show.
 */
export function LatencyTiles({ latency }: LatencyTilesProps): ReactElement {
  return (
    <section className="panel" aria-labelledby="latency-heading">
      <h2 id="latency-heading">Latency</h2>
      <p className="muted small">Enqueue to ack, last 10 seconds</p>
      <ul className="tiles">
        {TILES.map(({ key, label }) => {
          const value = latency[key];
          return (
            <li className="tile" key={key}>
              <span className="tile-label">{label}</span>
              <span className="tile-value">{formatLatency(value)}</span>
              {value === null && (
                <span className="visually-hidden">no samples in the window</span>
              )}
            </li>
          );
        })}
      </ul>
    </section>
  );
}
