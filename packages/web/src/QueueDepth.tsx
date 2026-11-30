import type { ReactElement } from "react";

import { totalJobs } from "./model";
import { JOB_STATES, type JobState, type QueueSnapshot } from "./types";

const STATE_LABELS: Readonly<Record<JobState, string>> = {
  queued: "Queued",
  running: "Running",
  succeeded: "Succeeded",
  dead: "Dead-letter",
};

/** Props of {@link QueueDepth}. */
export interface QueueDepthProps {
  /** Queue counts from the latest event. */
  readonly queue: QueueSnapshot;
}

/**
 * Stacked bar of the jobs in each state, with a legend that gives the exact
 * counts. The bar is decorative because the legend carries the same numbers.
 * Stuck jobs (expired leases not yet reclaimed) are reported separately.
 *
 * @param props The queue counts.
 */
export function QueueDepth({ queue }: QueueDepthProps): ReactElement {
  const { byState, stuck } = queue;
  const total = totalJobs(byState);
  return (
    <section className="panel" aria-labelledby="depth-heading">
      <h2 id="depth-heading">Queue depth</h2>
      <p className="readout">
        <span className="readout-value">{total}</span>
        <span className="muted"> jobs in total</span>
      </p>
      <div className="stack" aria-hidden="true">
        {JOB_STATES.map((state) => (
          <span
            key={state}
            className={`stack-segment segment-${state}`}
            style={{ flexGrow: byState[state] }}
          />
        ))}
      </div>
      <ul className="legend">
        {JOB_STATES.map((state) => (
          <li key={state}>
            <span className={`swatch segment-${state}`} aria-hidden="true" />
            <span>{STATE_LABELS[state]}</span>
            <strong>{byState[state]}</strong>
          </li>
        ))}
      </ul>
      <p className={stuck > 0 ? "notice notice-warn" : "muted small"}>
        Stuck (lease expired, not reclaimed): <strong>{stuck}</strong>
      </p>
    </section>
  );
}
