# jobflow — design

A durable job queue on SQLite with leases, heartbeats, retries with exponential
backoff and jitter, a dead-letter queue, priorities and idempotency keys. A live
dashboard (Server-Sent Events) shows workers, throughput, latency percentiles
and stuck jobs, and lets you kill a worker to watch its lease get reclaimed.

## 1. Problem and why it is interesting

"Run this later, exactly once" is the most common distributed-systems promise
and the one most often broken. Real queues only offer **at-least-once**
delivery: a worker can die after doing the work but before acknowledging it, a
network can drop the ack, a clock can drift. The interesting part is not the
happy path but proving what happens when things fail:

- A job is never lost: once `enqueue` returns, the job eventually reaches
  `succeeded` or the dead-letter queue, no matter how many workers crash.
- A job is never held by two workers at the same time (lease exclusivity), and a
  worker whose lease expired cannot ack or fail the job (fencing tokens).
- Retries back off exponentially with jitter so a failing dependency is not
  hammered by synchronized retries.
- Enqueueing twice with the same idempotency key yields one job.

These properties are demonstrated with property-based tests and chaos tests
(workers killed mid-job, skewed clocks), not just asserted in the README.

## 2. Scope

### Night 1 (MVP)
- SQLite schema and migrations; `Queue` API: `enqueue`, `claim`, `heartbeat`,
  `ack`, `fail`, `reclaimExpired`, `stats`, DLQ listing and `retryDead`.
- Leases with heartbeat and expiry-based reclaim, fencing token per attempt.
- Exponential backoff with full jitter; max attempts; dead-letter queue.
- Priorities (higher first, FIFO within a priority) and idempotency keys.
- In-process `Worker` runner and a demo pool of simulated workers (random
  latency and failure rate) that can be killed and restarted.
- HTTP server (`node:http`): JSON API + SSE stream of metrics; bound to
  `127.0.0.1` by default.
- React/Vite dashboard: workers table with kill button, throughput chart,
  p50/p95 latency, queue depth by state, stuck jobs, DLQ with retry.
- Unit tests, fast-check property tests, chaos tests, one Playwright e2e,
  README screenshots, CI on Node 22 and 24.

### Later nights
- Out-of-process workers over HTTP (claim/heartbeat/ack endpoints with auth).
- Scheduled and cron jobs (`runAt` is already in the schema).
- Rate limits per queue, concurrency groups.
- Job dependencies (DAG), batch enqueue.
- Linearizability-style history checker over recorded chaos runs.
- Docker compose, benchmark of claims per second vs. worker count.

## 3. Architecture

```
packages/
  core/       queue engine (no HTTP, no React)   -> @jobflow/core
  server/     HTTP API + SSE + demo worker pool  -> @jobflow/server
  web/        React/Vite dashboard               -> @jobflow/web
e2e/          Playwright test
```

npm workspaces monorepo. TypeScript `strict` everywhere, ES modules, Node >= 22.

```mermaid
flowchart LR
  P[producers] -- enqueue --> Q[(SQLite jobs)]
  W1[worker] -- claim / heartbeat / ack / fail --> Q
  W2[worker] -- claim / heartbeat / ack / fail --> Q
  R[reclaimExpired] -- expired leases --> Q
  Q -- stats --> M[metrics] -- SSE --> D[dashboard]
  D -- kill worker / retry DLQ --> S[server API]
```

### 3.1 `@jobflow/core`

`clock.ts`
```ts
export interface Clock { now(): number }            // epoch ms
export const systemClock: Clock;
export class ManualClock implements Clock { now(): number; advance(ms: number): void; set(ms: number): void }
```
All time comes from an injected `Clock`; tests never sleep.

`random.ts`
```ts
export type Rng = () => number;                      // [0, 1)
export function mulberry32(seed: number): Rng;       // simulation/jitter only, never security
```

`backoff.ts`
```ts
export interface BackoffPolicy { baseMs: number; capMs: number }
export function backoffDelay(attempt: number, policy: BackoffPolicy, rng: Rng): number;
// "full jitter": uniform in [0, min(cap, base * 2^(attempt-1))]
```

`schema.ts` — `openDatabase(path: string): DatabaseSync` (via `node:sqlite`),
sets `journal_mode=WAL`, `busy_timeout=5000`, `foreign_keys=ON`, runs
idempotent migrations tracked in `schema_version`.

```sql
CREATE TABLE jobs (
  id              INTEGER PRIMARY KEY,
  queue           TEXT    NOT NULL,
  payload         TEXT    NOT NULL,           -- JSON, size-limited
  priority        INTEGER NOT NULL DEFAULT 0,
  state           TEXT    NOT NULL CHECK (state IN ('queued','running','succeeded','dead')),
  attempts        INTEGER NOT NULL DEFAULT 0,
  max_attempts    INTEGER NOT NULL,
  run_at          INTEGER NOT NULL,           -- ms; not claimable before this
  lease_owner     TEXT,
  lease_token     INTEGER,                    -- fencing token, increments per claim
  lease_expires_at INTEGER,
  idempotency_key TEXT,
  last_error      TEXT,
  created_at      INTEGER NOT NULL,
  updated_at      INTEGER NOT NULL,
  finished_at     INTEGER
);
CREATE UNIQUE INDEX jobs_idem ON jobs(queue, idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX jobs_claim ON jobs(queue, state, priority DESC, run_at, id);
CREATE INDEX jobs_lease ON jobs(state, lease_expires_at);
CREATE TABLE job_events (                     -- append-only history for metrics and checkers
  id INTEGER PRIMARY KEY, job_id INTEGER NOT NULL REFERENCES jobs(id),
  type TEXT NOT NULL, worker TEXT, token INTEGER, at INTEGER NOT NULL, detail TEXT
);
```
The DLQ is `state = 'dead'` (one table keeps every transition atomic).

`queue.ts`
```ts
export interface QueueOptions {
  clock?: Clock; rng?: Rng;
  leaseMs?: number;              // default 30_000
  backoff?: BackoffPolicy;       // default { baseMs: 1_000, capMs: 60_000 }
  maxAttempts?: number;          // default 5
  maxPayloadBytes?: number;      // default 64 KiB
}
export interface EnqueueInput { queue: string; payload: unknown; priority?: number; runAt?: number; maxAttempts?: number; idempotencyKey?: string }
export interface Lease { jobId: number; token: number; owner: string; expiresAt: number; attempt: number; payload: unknown; queue: string }
export type JobState = 'queued' | 'running' | 'succeeded' | 'dead';
export interface Job { id: number; queue: string; state: JobState; priority: number; attempts: number; maxAttempts: number; runAt: number; lastError: string | null; /* ... */ }

export class Queue {
  constructor(db: DatabaseSync, opts?: QueueOptions);
  enqueue(input: EnqueueInput): { job: Job; created: boolean };
  claim(queue: string, owner: string): Lease | null;
  heartbeat(lease: Pick<Lease,'jobId'|'token'>): number | null;  // new expiresAt, null if lease lost
  ack(lease: Pick<Lease,'jobId'|'token'>): boolean;              // false if stale token
  fail(lease: Pick<Lease,'jobId'|'token'>, error: string): 'retry' | 'dead' | 'stale';
  reclaimExpired(queue?: string): number;                        // jobs returned to queued (or dead)
  get(id: number): Job | null;
  listDead(queue?: string, limit?: number): Job[];
  retryDead(id: number): boolean;
  stats(): QueueStats;
}
export class LeaseLostError extends Error {}
export class PayloadTooLargeError extends Error {}
```

Every mutating method is one SQLite transaction (`BEGIN IMMEDIATE` … `COMMIT`),
so a crash between statements cannot leave a half-applied transition.

**Claim:** in one transaction, select the first row with `queue = ? AND state =
'queued' AND run_at <= now` ordered by `priority DESC, run_at, id`, then
`UPDATE … SET state='running', attempts=attempts+1, lease_token=lease_token+1
(or 1), lease_owner=?, lease_expires_at=now+leaseMs WHERE id=? AND
state='queued'`. The new token is the fencing token.

**Heartbeat / ack / fail:** guarded by `WHERE id=? AND state='running' AND
lease_token=?`. If zero rows change, the caller lost its lease (`null`,
`false`, `'stale'`). `fail` moves to `queued` with `run_at = now +
backoffDelay(attempts)` or to `dead` when `attempts >= max_attempts`.

**Reclaim:** `state='running' AND lease_expires_at <= now` rows go back to
`queued` (or `dead` if out of attempts) with an `expired` event. Reclaim runs at
the start of every `claim` (same transaction, for the claimed queue) and through
the public `reclaimExpired([queue])`. Reaper periódico (un temporizador que
reclama sin que nadie llame): pendiente (siguiente noche).

**Idempotency:** `enqueue` with a key that already exists in that queue returns
the existing job and `created: false` (inside the same transaction; the unique
partial index is the final guard).

`worker.ts`
```ts
export type Handler = (payload: unknown, ctx: { attempt: number; signal: AbortSignal }) => Promise<void>;
export interface WorkerOptions { id: string; queue: string; concurrency?: number; pollMs?: number; heartbeatMs?: number; scheduler?: Scheduler }
export class Worker {
  constructor(queue: Queue, handler: Handler, options: WorkerOptions);
  start(): void;
  stop(): Promise<void>;     // graceful: finish in-flight, stop claiming
  kill(): void;              // crash simulation: stop heartbeats, abandon leases, no ack
}
```
Heartbeats every `heartbeatMs`, which defaults to **10 000 ms fixed** (not
`leaseMs / 3`). The worker does not know the queue's `leaseMs`, so `heartbeatMs`
must be chosen well below the queue's lease (30 000 ms by default). If a
heartbeat returns `null` the handler's `AbortSignal` fires and the result is
discarded.

**Contrato del handler:** el handler debe terminar o respetar `signal`. `signal`
se aborta si un heartbeat detecta lease perdido o si se llama a `kill()`; en ambos
casos el resultado se descarta. Un handler colgado retiene su lease (los
heartbeats siguen mientras el handler no termina) y su plaza de concurrencia, y
el job no se reclama. `stop()` espera a los trabajos en vuelo, así que un handler
colgado también bloquea `stop()`. No hay timeout de handler en esta versión:
pendiente.

`metrics.ts` — `Metrics` keeps a ring buffer of completions (timestamp,
latency) and computes throughput per second over a sliding window and
p50/p95/p99 with nearest-rank on the window. `stats()` adds counts per state,
per-worker in-flight and the list of stuck jobs (running with lease expired).

### 3.2 Invariants (tested)
1. **No loss:** every enqueued job is in exactly one state; after workers stop
   failing and the clock advances past all leases and backoffs, every job ends
   in `succeeded` or `dead`.
2. **Lease exclusivity:** at any time at most one live lease per job; a stale
   token cannot change a row (`ack`/`fail`/`heartbeat` return the lost value).
3. **Attempts bound:** `attempts <= max_attempts`; `dead` implies
   `attempts == max_attempts` (or explicitly exhausted).
4. **Backoff bounds:** `0 <= backoffDelay(n) <= min(cap, base * 2^(n-1))`.
5. **Ordering:** among claimable jobs of a queue, claim returns highest
   priority, then oldest `run_at`, then lowest id.
6. **Idempotency:** N enqueues with the same key create exactly one row.
7. **Monotonic tokens:** `lease_token` strictly increases per job.

### 3.3 `@jobflow/server`
- `node:http` only (no Express). Routes:
  - `POST /api/jobs` enqueue (body ≤ 64 KiB, JSON validated by hand-written
    guards), `GET /api/jobs/:id`, `GET /api/dead`, `POST /api/dead/:id/retry`.
  - `GET /api/workers`, `POST /api/workers/:id/kill`, `POST /api/workers/:id/restart`.
  - `POST /api/demo/load` start/stop a demo producer (bounded rate).
  - `GET /api/events` SSE: one `stats` event per second, `retry: 2000`,
    heartbeat comment every 15 s, max 32 concurrent SSE clients, client
    removal on `close`.
- Defaults: `HOST=127.0.0.1`, `PORT=8787`, DB file under `./data/` (gitignored),
  request timeout 10 s, `server.maxConnections` limit.
- Demo pool: N workers with seeded random latency and failure probability; the
  kill button calls `worker.kill()` so the lease expires and `reclaimExpired` returns
  the job to the queue, which the dashboard shows as a "reclaimed" event.

### 3.4 `@jobflow/web`
React 18 + Vite. A single `EventSource` hook feeds state. Components:
`WorkersTable` (state, in-flight job, kill/restart), `ThroughputChart` (SVG
sparkline, no chart library), `LatencyTiles` (p50/p95/p99), `QueueDepth`
(stacked bar by state), `StuckJobs`, `DeadLetter` (retry). Dev proxy `/api` to
the server; Vite host `127.0.0.1`. `npm run dev` runs a small
`scripts/dev.mjs` that spawns the server and Vite and forwards signals (no
`concurrently` dependency).

## 4. Testing

- **Unit (vitest):** backoff, clock, rng, schema migrations, each `Queue`
  method including stale tokens, max attempts, DLQ retry, idempotency, payload
  limits, priority order; metrics percentiles against a sorted reference.
- **Property (fast-check):** random command sequences (`enqueue`, `claim`,
  `heartbeat`, `ack`, `fail`, `advanceClock`, `reclaim`, `kill`) run against
  the real `Queue` on an in-memory DB and a simple reference model; check all
  invariants of §3.2 after every step (model-based testing with
  `fc.commands`). Backoff bounds as a separate property.
- **Chaos:** several `Worker`s on a `ManualClock` with seeded RNG; randomly
  `kill()` workers mid-handler, restart new ones, inject handler failures.
  Assert: all jobs end `succeeded`/`dead`, no job's handler completion is
  accepted twice for the same token, the event log never shows two overlapping
  live leases. **Clock skew:** two `Queue` instances on the same DB file with
  clocks offset by ±(leaseMs/2); show that a worker with a lagging clock may
  have its lease reclaimed early, but its stale ack is rejected by the fencing
  token (safety holds, liveness degrades — documented).
- **Integration:** HTTP API with a real server on an ephemeral port: limits
  (413 on large body, 400 on invalid JSON), SSE delivers a `stats` event.
- **E2E (Playwright, chromium):** start server + Vite, open dashboard, see
  workers and throughput > 0, kill a worker, see its job reclaimed and the
  worker shown as dead; optional `SCREENSHOTS=1` saves `docs/*.png`.

## 5. Commit plan

1. `docs: add design document`
2. `chore: scaffold npm workspaces with strict TypeScript, ESLint and Vitest`
3. `feat(core): add injectable clock, seeded rng and backoff with full jitter`
4. `feat(core): add SQLite schema and migrations`
5. `feat(core): enqueue with priorities, payload limits and idempotency keys`
6. `feat(core): claim jobs with leases and fencing tokens`
7. `feat(core): ack, fail with backoff and dead-letter queue`
8. `feat(core): heartbeat and reclaim of expired leases`
9. `test(core): model-based property tests of queue invariants`
10. `feat(core): worker runner with heartbeats, stop and kill`
11. `test(core): chaos tests with killed workers and skewed clocks`
12. `feat(core): sliding-window metrics and queue stats`
13. `feat(server): HTTP API with input limits`
14. `feat(server): demo worker pool and SSE metrics stream`
15. `feat(web): live dashboard with workers, throughput and latency`
16. `feat(web): stuck jobs and dead-letter views with retry`
17. `test(e2e): kill a worker and watch its lease be reclaimed`
18. `ci: typecheck, lint, test and e2e on Node 22 and 24`
19. `docs: README with architecture, guarantees and screenshots`

## 6. Security and dependencies

**Risks and mitigations**
- Untrusted HTTP input: body size cap (64 KiB) enforced while streaming,
  JSON parse in try/catch, type guards on every field, queue names
  `^[a-z0-9_-]{1,64}$`, idempotency keys ≤ 128 chars, priority clamped to a
  safe integer range.
- SQL injection: only prepared statements with bound parameters.
- Resource exhaustion: max SSE clients, connection limit, request timeouts,
  demo load rate capped, `last_error` truncated to 1 KiB.
- Binding: `127.0.0.1` by default; no auth in the MVP, so the kill/retry
  endpoints are documented as local-demo only.
- Payloads are stored as JSON text and never evaluated; the dashboard renders
  text through React (no `dangerouslySetInnerHTML`).
- RNG: `mulberry32` only for jitter and simulation, never for anything
  security-related.
- No secrets, emails or local paths in the repo; `data/` is gitignored.

**Dependencies** (exact versions pinned, `package-lock.json` committed,
`npm ci`; runtime of core and server: **zero** third-party packages)
- `node:sqlite` (built into Node ≥ 22.13) instead of `better-sqlite3`: no
  native build, no postinstall. Emits an ExperimentalWarning on some 22.x
  versions; accepted and documented.
- Dev: `typescript`, `eslint` + `typescript-eslint`, `vitest`, `fast-check`,
  `@playwright/test`, `@types/node`.
- Web: `react`, `react-dom`, `vite`, `@vitejs/plugin-react`, `@types/react`,
  `@types/react-dom`. Charts are hand-written SVG.
- `engines.node: ">=22.13"`; CI matrix Node 22 and 24.
