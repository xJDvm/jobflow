import type { ReactElement } from "react";

/** Props of {@link StuckJobs}. */
export interface StuckJobsProps {
  /** Running jobs whose lease expired and that no claim has reclaimed yet. */
  readonly stuck: number;
}

/**
 * Count of stuck jobs with an explanation. The `stats` event carries only the
 * number, not the job identifiers, so the individual jobs are not listed.
 *
 * @param props The stuck count from the latest event.
 */
export function StuckJobs({ stuck }: StuckJobsProps): ReactElement {
  return (
    <section className="panel" aria-labelledby="stuck-heading">
      <h2 id="stuck-heading">Stuck jobs</h2>
      <p className="readout">
        <span className="readout-value">{stuck}</span>
        <span className="muted"> running with an expired lease</span>
      </p>
      <p className={stuck > 0 ? "notice notice-warn" : "muted small"}>
        {stuck > 0
          ? `${stuck} ${stuck === 1 ? "job is" : "jobs are"} past the lease deadline.`
          : "No running job is past its lease deadline."}
      </p>
      <p className="muted small">
        The stats event reports only the count. A claim on a job&apos;s queue
        reclaims its expired lease and returns the job to the queue, or to the
        dead-letter queue when it has no attempts left.
      </p>
    </section>
  );
}
