import { useCallback, useEffect, useRef, useState, type ReactElement } from "react";

import { listDead, MAX_MESSAGE_LENGTH, retryDead } from "./api";
import { DEAD_PAGE_SIZE } from "./model";
import type { DeadJob } from "./types";

/** Props of {@link DeadLetter}. */
export interface DeadLetterProps {
  /**
   * Dead jobs according to the latest `stats` event. A change reloads the list,
   * so new dead jobs appear without polling.
   */
  readonly deadCount: number;
  /** Restricts the list to one queue. Default: all queues. */
  readonly queue?: string;
}

type ListView =
  | { readonly kind: "loading" }
  | { readonly kind: "ready"; readonly jobs: readonly DeadJob[] }
  | { readonly kind: "error"; readonly message: string };

/**
 * Table of the dead-letter queue with a Retry button per job. The list loads on
 * mount, when the dead count changes and after each retry. Only the retried job's
 * button is disabled while its request is in flight. Failures are shown in an
 * alert; server messages are cut to {@link MAX_MESSAGE_LENGTH} characters.
 *
 * @param props The dead count and the optional queue filter.
 */
export function DeadLetter({ deadCount, queue }: DeadLetterProps): ReactElement {
  const [view, setView] = useState<ListView>({ kind: "loading" });
  const [pending, setPending] = useState<ReadonlySet<number>>(() => new Set());
  const [notice, setNotice] = useState<string | null>(null);
  const latestRequest = useRef(0);

  const load = useCallback(async (): Promise<void> => {
    latestRequest.current += 1;
    const request = latestRequest.current;
    const outcome = await listDead(queue, DEAD_PAGE_SIZE);
    if (request !== latestRequest.current) {
      return; // A newer listing was started; its result wins.
    }
    setView(
      outcome.ok
        ? { kind: "ready", jobs: outcome.jobs }
        : { kind: "error", message: outcome.message },
    );
  }, [queue]);

  useEffect(() => {
    void load();
  }, [load, deadCount]);

  const retry = async (job: DeadJob): Promise<void> => {
    setPending((previous) => new Set([...previous, job.id]));
    setNotice(null);
    const outcome = await retryDead(job.id);
    setPending((previous) => new Set([...previous].filter((id) => id !== job.id)));
    if (!outcome.ok) {
      setNotice(`Job ${job.id}: ${outcome.message}`);
    }
    await load();
  };

  return (
    <section className="panel panel-wide" aria-labelledby="dead-heading">
      <div className="panel-header">
        <h2 id="dead-heading">Dead-letter queue</h2>
        <span className="muted small">Most recent first, up to {DEAD_PAGE_SIZE}</span>
      </div>
      <DeadJobsBody view={view} pending={pending} onRetry={(job) => void retry(job)} />
      {notice !== null && (
        <p className="notice" role="alert">
          {notice}
        </p>
      )}
    </section>
  );
}

interface DeadJobsBodyProps {
  readonly view: ListView;
  readonly pending: ReadonlySet<number>;
  readonly onRetry: (job: DeadJob) => void;
}

function DeadJobsBody({ view, pending, onRetry }: DeadJobsBodyProps): ReactElement {
  if (view.kind === "loading") {
    return (
      <p className="muted" role="status">
        Loading dead-letter jobs.
      </p>
    );
  }
  if (view.kind === "error") {
    return (
      <p className="notice notice-warn" role="alert">
        {view.message.slice(0, MAX_MESSAGE_LENGTH)}
      </p>
    );
  }
  if (view.jobs.length === 0) {
    return <p className="muted">No jobs in the dead-letter queue.</p>;
  }
  return (
    <div className="table-wrap">
      <table>
        <caption className="visually-hidden">
          Jobs in the dead-letter queue, with the last error and a retry control
        </caption>
        <thead>
          <tr>
            <th scope="col">Job</th>
            <th scope="col">Queue</th>
            <th scope="col">Attempts</th>
            <th scope="col">Last error</th>
            <th scope="col">Dead since</th>
            <th scope="col">
              <span className="visually-hidden">Actions</span>
            </th>
          </tr>
        </thead>
        <tbody>
          {view.jobs.map((job) => {
            const busy = pending.has(job.id);
            return (
              <tr key={job.id}>
                <td>{job.id}</td>
                <td>
                  <code>{job.queue}</code>
                </td>
                <td>
                  {job.attempts} / {job.maxAttempts}
                </td>
                <td className="error-text">
                  {job.lastError === null
                    ? "—"
                    : job.lastError.slice(0, MAX_MESSAGE_LENGTH)}
                </td>
                <td>
                  {job.finishedAt === null
                    ? "—"
                    : new Date(job.finishedAt).toLocaleString()}
                </td>
                <td className="actions">
                  <button
                    type="button"
                    className="button"
                    aria-label={`Retry job ${job.id}`}
                    disabled={busy}
                    onClick={() => {
                      onRetry(job);
                    }}
                  >
                    {busy ? "Retrying" : "Retry"}
                  </button>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
