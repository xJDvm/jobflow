import { useId, type ReactElement } from "react";

import { chartGeometry, formatRate } from "./model";
import type { ThroughputSample } from "./types";

/** Width of the chart's coordinate space. The SVG scales to its container. */
const VIEW_WIDTH = 640;
/** Height of the chart's coordinate space. */
const VIEW_HEIGHT = 160;

/** Props of {@link ThroughputChart}. */
export interface ThroughputChartProps {
  /** Samples, oldest first. */
  readonly history: readonly ThroughputSample[];
}

/**
 * Sparkline of completions per second, drawn as SVG without a chart library.
 * The SVG has a text alternative that states the latest and peak values.
 *
 * @param props The throughput samples.
 */
export function ThroughputChart({ history }: ThroughputChartProps): ReactElement {
  const titleId = useId();
  const values = history.map((sample) => sample.perSec);
  const latest = values.at(-1) ?? 0;
  const peak = values.reduce((top, value) => Math.max(top, value), 0);
  const geometry = chartGeometry(values, VIEW_WIDTH, VIEW_HEIGHT);
  const summary =
    values.length === 0
      ? "Throughput: waiting for samples."
      : `Throughput over the last ${values.length} seconds: latest ${formatRate(latest)}, peak ${formatRate(peak)}.`;

  return (
    <section className="panel panel-wide" aria-labelledby={`${titleId}-heading`}>
      <header className="panel-header">
        <h2 id={`${titleId}-heading`}>Throughput</h2>
        <p className="readout">
          <span className="readout-value">{formatRate(latest)}</span>
          <span className="muted"> latest · peak {formatRate(peak)}</span>
        </p>
      </header>
      <svg
        className="chart"
        viewBox={`0 0 ${VIEW_WIDTH} ${VIEW_HEIGHT}`}
        role="img"
        aria-labelledby={titleId}
      >
        <title id={titleId}>{summary}</title>
        <line className="chart-grid" x1={0} x2={VIEW_WIDTH} y1={0} y2={0} />
        <line
          className="chart-axis"
          x1={0}
          x2={VIEW_WIDTH}
          y1={VIEW_HEIGHT}
          y2={VIEW_HEIGHT}
        />
        {geometry.area !== "" && <path className="chart-area" d={geometry.area} />}
        {geometry.line !== "" && <path className="chart-line" d={geometry.line} />}
      </svg>
      <p className="muted small">
        Completions per second, scale 0 to {formatRate(geometry.max)}.
      </p>
    </section>
  );
}
