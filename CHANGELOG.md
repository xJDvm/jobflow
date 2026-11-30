# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-11-30

### Added

- Core: injectable clock, seeded RNG (`mulberry32`) and exponential backoff with full jitter.
- Core: SQLite schema and migrations on `node:sqlite`.
- Core: enqueue with priorities, payload size limits and idempotency keys.
- Core: claim with leases and fencing tokens.
- Core: ack, fail with backoff, and a dead-letter queue with manual retry.
- Core: heartbeat and reclaim of expired leases.
- Core: worker runner with heartbeats, graceful `stop()` and crash-simulating `kill()`.
- Core: sliding-window metrics (throughput, p50/p95/p99 latency) and queue statistics.
- Core: expose the reclaimed-lease total and a configurable lease length (`JOBFLOW_LEASE_MS`).
- Server: HTTP API on `node:http` with input limits, and the `GET /api/events` SSE metrics stream.
- Server: demo worker pool with seeded latency and failures, which can be killed and restarted.
- Web: live dashboard with workers, throughput, latency, queue depth, stuck jobs and the dead-letter view with retry.
- Continuous integration: typecheck, lint, tests, audit and build on Node 22 and 24, and end-to-end tests on Node 22.

### Fixed

- Reject NUL characters in idempotency keys and lease owners.
- Stop heartbeats for leases taken while a worker is killed.
- Document the handler contract and clear in-flight jobs on kill.
- Harden URL parsing, slow SSE clients and server shutdown.

### Tests

- Model-based property tests of the queue invariants (fast-check).
- Chaos tests with killed workers and skewed clocks, with fixed seeds.
- End-to-end test: kill a worker and watch its lease be reclaimed.

### Docs

- Design document, handler contract and reclaim behaviour.
- Dashboard and reclaim screenshots.
