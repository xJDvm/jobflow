import { useState, type ReactElement } from "react";

import { requestWorkerAction, type WorkerAction } from "./api";
import type { WorkerView } from "./types";

/** Props of {@link WorkersTable}. */
export interface WorkersTableProps {
  /** Demo workers from the latest event. */
  readonly workers: readonly WorkerView[];
}

const ACTIONS: readonly WorkerAction[] = ["kill", "restart"];

const ACTION_LABELS: Readonly<Record<WorkerAction, string>> = {
  kill: "Kill",
  restart: "Restart",
};

/** A worker can be killed while running and restarted only after it died, as the server checks. */
const ACTION_ENABLED: Readonly<Record<WorkerAction, (worker: WorkerView) => boolean>> = {
  kill: (worker) => worker.state === "running",
  restart: (worker) => worker.state === "dead",
};

/**
 * Table of the demo workers with Kill and Restart buttons. A button that does
 * not apply to the worker's state is disabled, and both are disabled while a
 * request for that worker is in flight. A failed request shows its message in
 * an alert below the table.
 *
 * @param props The workers to list.
 */
export function WorkersTable({ workers }: WorkersTableProps): ReactElement {
  const [pending, setPending] = useState<ReadonlySet<number>>(() => new Set());
  const [notice, setNotice] = useState<string | null>(null);

  const run = async (worker: WorkerView, action: WorkerAction): Promise<void> => {
    setPending((previous) => new Set([...previous, worker.id]));
    setNotice(null);
    const outcome = await requestWorkerAction(worker.id, action);
    setPending((previous) => new Set([...previous].filter((id) => id !== worker.id)));
    if (!outcome.ok) {
      setNotice(`Worker ${worker.id}: ${outcome.message}`);
    }
  };

  return (
    <section className="panel panel-wide" aria-labelledby="workers-heading">
      <h2 id="workers-heading">Workers</h2>
      {workers.length === 0 ? (
        <p className="muted">No demo workers are running.</p>
      ) : (
        <div className="table-wrap">
          <table>
            <caption className="visually-hidden">
              Demo workers, their state and controls
            </caption>
            <thead>
              <tr>
                <th scope="col">Worker</th>
                <th scope="col">Lease owner</th>
                <th scope="col">State</th>
                <th scope="col">
                  <span className="visually-hidden">Actions</span>
                </th>
              </tr>
            </thead>
            <tbody>
              {workers.map((worker) => {
                const busy = pending.has(worker.id);
                return (
                  <tr key={worker.id}>
                    <td>{worker.id}</td>
                    <td>
                      <code className="owner">{worker.owner}</code>
                    </td>
                    <td>
                      <span className={`pill pill-${worker.state}`}>
                        {worker.state === "running" ? "Running" : "Dead"}
                      </span>
                    </td>
                    <td className="actions">
                      {ACTIONS.map((action) => (
                        <button
                          key={action}
                          type="button"
                          className="button"
                          aria-label={`${ACTION_LABELS[action]} worker ${worker.id}`}
                          disabled={busy || !ACTION_ENABLED[action](worker)}
                          onClick={() => {
                            void run(worker, action);
                          }}
                        >
                          {ACTION_LABELS[action]}
                        </button>
                      ))}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
      {notice !== null && (
        <p className="notice" role="alert">
          {notice}
        </p>
      )}
    </section>
  );
}
