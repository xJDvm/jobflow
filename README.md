# jobflow

A durable job queue on SQLite with leases, fencing tokens, backoff with jitter, a dead-letter queue and a live dashboard.

[![CI](https://github.com/xJDvm/jobflow/actions/workflows/ci.yml/badge.svg)](https://github.com/xJDvm/jobflow/actions/workflows/ci.yml)

## What it is

jobflow is a job queue that stores everything in one SQLite file. Producers enqueue jobs, workers lease them, and every state change is one transaction. The HTTP server exposes a JSON API and a Server-Sent Events (SSE) stream, which feeds a React dashboard with workers, throughput, latency percentiles, queue depth, stuck jobs and the dead-letter queue. The dashboard can kill a demo worker so you can watch its lease expire and the job get reclaimed.

Features:

- Leases with heartbeats and expiry-based reclaim.
- Fencing tokens: a worker whose lease was taken over cannot ack or fail the job.
- Retries with exponential backoff and full jitter, up to a per-job attempt limit.
- Dead-letter queue (DLQ) with manual retry.
- Priorities (higher first, FIFO within a priority).
- Idempotency keys: enqueueing the same key twice in a queue yields one job.

## Why it is hard

Real queues offer at-least-once delivery, not exactly-once. A worker can finish the work and die before it acknowledges, a network can drop the ack, and a clock can drift. The hard part is deciding what happens in those cases:

- A job must not be lost once `enqueue` returns, however many workers crash.
- A job must not be held by two workers at once, even when a paused worker wakes up with a stale lease.
- Retries must spread out, so a failing dependency is not hit by synchronized retries.
- Failures must be reproducible, so the tests replay them with fixed seeds.

## Architecture

```mermaid
flowchart LR
  P[Producers] -- POST /api/jobs --> S[server<br/>node:http + SSE]
  S -- enqueue --> C
  subgraph C[core: Queue engine]
    direction TB
    Q[(SQLite<br/>jobs, job_events)]
    RC[reclaim<br/>expired leases]
  end
  W[Worker runner<br/>core] -- claim / heartbeat / ack / fail --> Q
  RC -- running + lease expired --> Q
  DW[Demo workers<br/>server] -- via Worker --> W
  S -- stats every 1 s --> D[web<br/>React dashboard]
  D -- kill / restart / retry DLQ --> S
```

- **core** (`@jobflow/core`): the queue engine and worker runner. No HTTP, no React. Each public write is one `BEGIN IMMEDIATE` transaction.
- **reclaim**: runs at the start of every `claim` for that queue, and when `reclaimExpired()` is called. An expired lease is returned to `queued`, or moved to `dead` when its attempts are used up.
- **server** (`@jobflow/server`): `node:http` JSON API, an SSE stream of metrics, and a demo pool of simulated workers.
- **web** (`@jobflow/web`): React and Vite dashboard. It reads the SSE stream and calls the API.

The full design, including the schema and invariants, is in [`docs/DESIGN.md`](docs/DESIGN.md).

## Quick start

Requires Node.js 22.13 or later (for the built-in `node:sqlite` module).

```bash
npm ci && npm run dev
```

Then open http://127.0.0.1:5173/. The dev server (Vite) proxies `/api` to the API on http://127.0.0.1:8787.

`npm run dev` builds `@jobflow/core` and `@jobflow/server` before it starts, so a separate `npm run build` is not needed for development. The database is created at `./data/jobflow.db`, relative to the directory you run from, and is gitignored.

The checks that CI runs (typecheck, lint, unit and property tests, build):

```bash
npm run typecheck && npm run lint && npm test && npm run build
```

## Usage

Start the API without the dashboard:

```bash
npm run build
DEMO_WORKERS=0 node packages/server/dist/main.js
```

Enqueue a job, claim it, and ack it with the returned token:

```bash
curl -s -X POST http://127.0.0.1:8787/api/jobs \
  -H 'content-type: application/json' \
  -d '{"queue":"emails","payload":{"to":"user-42"},"idempotencyKey":"welcome-user-42"}'

curl -s -X POST http://127.0.0.1:8787/api/jobs/claim \
  -H 'content-type: application/json' \
  -d '{"queue":"emails","owner":"worker-a"}'
# -> {"lease":{"jobId":1,"token":1,"owner":"worker-a","expiresAt":...,"attempt":1,...}}

curl -s -X POST http://127.0.0.1:8787/api/jobs/1/ack \
  -H 'content-type: application/json' \
  -d '{"token":1}'
# -> {"acked":true}
```

Repeating the first request returns `200` with the same job and `"created": false`. A stale token on heartbeat, ack or fail returns `409 lease_lost`.

In TypeScript, the core is used directly:

```ts
import { Queue, Worker, openDatabase } from "@jobflow/core";

const db = openDatabase("./data/jobflow.db");
const queue = new Queue(db, { leaseMs: 30_000, maxAttempts: 5 });

queue.enqueue({ queue: "emails", payload: { to: "user-42" }, idempotencyKey: "welcome-user-42" });

const worker = new Worker(
  queue,
  async (payload, { signal }) => {
    // Idempotent work. Stop early if the lease is lost (signal aborted).
    await sendEmail(payload, signal);
  },
  { id: "worker-a", queue: "emails", concurrency: 2, heartbeatMs: 10_000 },
);
worker.start();
// later: await worker.stop();
```

## HTTP API

| Method | Path | Purpose | Success |
| --- | --- | --- | --- |
| `POST` | `/api/jobs` | Enqueue a job | `201` new, `200` existing key |
| `GET` | `/api/jobs/:id` | Read one job | `200 {job}` or `404` |
| `POST` | `/api/jobs/claim` | Lease the next job of a queue | `200 {lease}` or `{lease: null}` |
| `POST` | `/api/jobs/:id/heartbeat` | Extend a live lease | `200 {expiresAt}`, `409 lease_lost` |
| `POST` | `/api/jobs/:id/ack` | Mark the leased job succeeded | `200 {acked: true}`, `409 lease_lost` |
| `POST` | `/api/jobs/:id/fail` | Report a failed attempt | `200 {outcome}` (`retry` or `dead`), `409 lease_lost` |
| `GET` | `/api/stats` | Counts by state and queue, stuck, reclaimed | `200` |
| `GET` | `/api/dead?queue=&limit=` | List the DLQ (limit 1 to 200) | `200 {jobs}` |
| `POST` | `/api/dead/:id/retry` | Move a dead job back to `queued` | `200 {retried: true}`, `409`, `404` |
| `GET` | `/api/events` | SSE stream of metrics, one `stats` event per second | `text/event-stream` |
| `POST` | `/api/workers/:id/kill` | Demo: crash a demo worker | `200 {worker}`, `404`, `409` |
| `POST` | `/api/workers/:id/restart` | Demo: restart a demo worker | `200 {worker}`, `404`, `409` |

Request bodies are limited to 64 KiB. Unknown fields are rejected with `400`. Payloads are limited to 64 KiB of JSON text.

## Environment variables

Read by the server (`packages/server/src/config.ts`). Invalid values stop the process with an error that names the variable.

| Variable | Default | Allowed values |
| --- | --- | --- |
| `HOST` | `127.0.0.1` | Host name or IP address, up to 255 characters |
| `PORT` | `8787` | 1 to 65535 |
| `JOBFLOW_LEASE_MS` | `30000` | Integer from 1000 to 300000 (milliseconds) |
| `DEMO_WORKERS` | `3` | Integer from 0 to 16; `0` disables the demo pool |
| `DEMO_SEED` | `1` | Integer from 0 to 4294967295 |
| `DEMO_MAX_QUEUED` | `50` | Integer from 1 to 1000 |

`npm run dev` sets `DEMO_WORKERS` to 3 when it is unset.

## Guarantees and invariants

The properties below are the ones the tests check (see [`docs/DESIGN.md`](docs/DESIGN.md) §3.2 for the full list).

1. **No loss.** Every enqueued job is in exactly one state. Once workers stop failing and time passes all leases and backoffs, each job ends `succeeded` or `dead`.
2. **Lease exclusivity.** A job has at most one live lease. A stale token cannot change the row: `ack`, `fail` and `heartbeat` return a lost value.
3. **Attempts bound.** `attempts <= max_attempts`. A `dead` job has used its attempts, or was dead-lettered explicitly.
4. **Backoff bounds.** The delay before retry `n` is between 0 and `min(cap, base * 2^(n-1))`, with full jitter.
5. **Ordering.** Among claimable jobs of a queue, a claim returns the highest priority, then the oldest `run_at`, then the lowest id.
6. **Idempotency.** N enqueues with the same key in one queue create exactly one row.
7. **Monotonic tokens.** `lease_token` strictly increases for each job, including across retries and DLQ retries.

Every mutating `Queue` method runs in one SQLite transaction, so a crash between statements cannot leave a half-applied transition.

## Testing

- **Unit tests (Vitest):** backoff, clock, random, schema migrations, each `Queue` method (stale tokens, max attempts, DLQ retry, idempotency, payload limits, priorities), metrics percentiles against a sorted reference, the worker runner, config parsing, HTTP routes and limits, and the web model.
- **Property tests (fast-check):** model-based tests. Random sequences of `enqueue`, `claim`, `heartbeat`, `ack`, `fail`, clock advances, reclaims and kills run against the real `Queue` on an in-memory database and a simple reference model. The invariants above are checked after every step. Failing runs print a seed so they can be replayed.
- **Chaos tests:** several `Worker`s on a manual clock with a seeded RNG. Workers are killed mid-handler and replaced, and handlers fail at random. The test asserts that every job settles, that no two leases overlap in the event log, and that a replay with the same seed produces the same event log.
- **Clock skew:** two `Queue` instances on one database file, with clocks offset by ±leaseMs/2. A worker with a lagging clock can lose its lease early, and its stale ack is rejected by the fencing token.
- **End-to-end (Playwright, Chromium):** starts the API and the dashboard, checks that workers and throughput appear, kills a worker, and checks that its job is reclaimed.

```bash
npm test          # unit, property and chaos tests
npm run e2e       # needs `npm run build` first
```

CI (`.github/workflows/ci.yml`) runs typecheck, lint, tests, an audit at high severity, and build on Node 22 and 24. The end-to-end test runs on Node 22.

## Screenshots

![Live dashboard: queue depth by state, latency percentiles, throughput chart](docs/dashboard.png)

*The dashboard during a demo run: queue depth by state, p50/p95/p99 latency over the last 10 seconds, and completions per second.*

![Workers table after a kill: one demo worker marked Dead with Restart enabled, and one reclaimed job](docs/reclaim.png)

*After a demo worker is killed, its row shows as Dead and the reclaimed-jobs counter increases.*

## Design decisions and trade-offs

- **SQLite with `node:sqlite`.** One file, no server to run, and transactions with `BEGIN IMMEDIATE` give the atomic transitions. `node:sqlite` is built into Node, so there are no native dependencies and no install scripts. The trade-off: it is experimental in some Node 22 and 24 releases, and it prints an `ExperimentalWarning`.
- **Node 22.13 or later.** Required for `node:sqlite`.
- **No HTTP framework.** The API uses `node:http` directly, with hand-written type guards. The routes are small and easy to read, at the cost of more boilerplate than a framework.
- **Core and server have no runtime dependencies.** The queue engine and the server use only Node built-ins. The dashboard uses React and Vite, and its charts are hand-written SVG.
- **Fencing tokens over trusting clocks.** Expiry uses the clock, which can drift. The token decides who may write, so a worker with a lagging clock can lose a lease early, but it cannot overwrite the new holder's result.
- **At-least-once delivery.** A handler may run twice for the same job, for example when its ack is lost after the work is done. Handlers must be idempotent. The worker does not try to hide this.
- **Injected clock and seeded RNG.** Time and jitter come from injected sources, so tests run without sleeping and failures replay with the same seed. The RNG is not suitable for anything security-related.

## Limitations

- **No authentication.** The API has no auth. The default bind address is `127.0.0.1`. Do not set `HOST=0.0.0.0` unless a reverse proxy with authentication sits in front of it. The kill, restart and DLQ-retry endpoints are for local demos.
- **Single node.** One SQLite file, one server process. There is no replication and no multi-host coordination.
- **At-least-once, not exactly-once.** Handlers must be idempotent.
- **No periodic reaper yet.** Expired leases are reclaimed when a `claim` runs on that queue, or when `reclaimExpired()` is called. If no worker claims from a queue, its expired leases stay `running` until something reclaims them. `stats` reports them as stuck.
- **No handler timeout.** A handler that hangs keeps its lease alive through heartbeats and holds one concurrency slot. `stop()` waits for it too. A handler that needs a timeout must enforce it itself.
- **`reclaimed` count is not indexed.** `stats()` counts `expired` rows in `job_events`, and that table has no index on `type`. The count gets slower as the event log grows.
- **Out-of-process workers are not available.** Workers run in the same process as the queue. The HTTP claim, heartbeat and ack endpoints exist, but there is no authenticated worker protocol for remote processes.
- **No benchmarks.** The repository does not include throughput or latency measurements beyond what the dashboard shows during a demo run.
- **Experimental SQLite warning.** Node 22 and 24 print an `ExperimentalWarning` for `node:sqlite`.

## License

MIT. See [LICENSE](LICENSE).
