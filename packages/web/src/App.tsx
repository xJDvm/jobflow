import type { ReactElement } from "react";

import { ConnectionStatus } from "./ConnectionStatus";
import { DeadLetter } from "./DeadLetter";
import { LatencyTiles } from "./LatencyTiles";
import { QueueDepth } from "./QueueDepth";
import { StuckJobs } from "./StuckJobs";
import { ThroughputChart } from "./ThroughputChart";
import { WorkersTable } from "./WorkersTable";
import { useStats } from "./useStats";

/**
 * The dashboard page. It shows the connection state, then the queue depth,
 * latency, throughput, workers, stuck jobs and the dead-letter queue from the
 * live `stats` events.
 */
export function App(): ReactElement {
  const { status, stats, history } = useStats();

  return (
    <div className="app">
      <header className="app-header">
        <h1>jobflow</h1>
        <ConnectionStatus status={status} />
      </header>
      <main className="dashboard">
        {stats === null ? (
          <p className="panel panel-wide muted" role="status">
            Waiting for the first update from the server.
          </p>
        ) : (
          <>
            <QueueDepth queue={stats.queue} />
            <LatencyTiles latency={stats.latencyMs} />
            <ThroughputChart history={history} />
            <WorkersTable workers={stats.workers} />
            <StuckJobs stuck={stats.queue.stuck} reclaimed={stats.queue.reclaimed} />
            <DeadLetter deadCount={stats.queue.byState.dead} />
          </>
        )}
      </main>
      <footer className="app-footer">
        {stats !== null && (
          <p className="muted small">
            Updated {new Date(stats.at).toLocaleTimeString()}. The API has no
            authentication; keep it on 127.0.0.1.
          </p>
        )}
      </footer>
    </div>
  );
}
