import type { ReactElement } from "react";

/** Props of {@link StuckJobs}. */
export interface StuckJobsProps {
  /** Running jobs whose lease expired and that no claim has reclaimed yet. */
  readonly stuck: number;
  /** Expired leases reclaimed so far, in total. */
  readonly reclaimed: number;
}

/**
 * Count of stuck jobs and of reclaimed leases, with an explanation. The `stats`
 * event carries only the numbers, not the job identifiers, so the individual
 * jobs are not listed.
 *
 * @param props The stuck count and the reclaimed total from the latest event.
 */
export function StuckJobs({ stuck, reclaimed }: StuckJobsProps): ReactElement {
  return (
    <section className="panel" aria-labelledby="stuck-heading">
      <h2 id="stuck-heading">Stuck jobs</h2>
      <p className="readout">
        <span className="readout-value">{stuck}</span>
        <span className="muted"> running with an expired lease</span>
      </p>
      <p className="readout">
        <span className="readout-value">{reclaimed}</span>
        <span className="muted"> Reclaimed in total</span>
      </p>
      <p className={stuck > 0 ? "notice notice-warn" : "muted small"}>
        {stuck > 0
          ? `${stuck} ${stuck === 1 ? "job is" : "jobs are"} past the lease deadline.`
          : "No running job is past its lease deadline."}
      </p>
      <p className="muted small">
        The stats event reports only the counts. A claim on a job&apos;s queue
        reclaims its expired lease and returns the job to the queue, or to the
        dead-letter queue when it has no attempts left. Reclaimed counts every
        expired lease taken back so far.
      </p>
    </section>
  );
}
