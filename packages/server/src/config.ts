/**
 * Configuration read from environment variables: the listening address and the
 * demo pool. Invalid values are rejected instead of silently replaced by defaults.
 */
import { DEMO_DEFAULTS, MAX_DEMO_WORKERS } from "./demo.js";

/** Address the server binds to unless `HOST` says otherwise (design §3.3). */
export const DEFAULT_HOST = "127.0.0.1";
/** Port the server listens on unless `PORT` says otherwise. */
export const DEFAULT_PORT = 8787;
/** Largest demo queue length accepted in `DEMO_MAX_QUEUED`. */
const MAX_DEMO_QUEUED = 1_000;
/** Largest demo seed accepted in `DEMO_SEED`: a 32-bit unsigned integer. */
const MAX_DEMO_SEED = 0xffff_ffff;
/** Lease duration used unless `JOBFLOW_LEASE_MS` says otherwise, in milliseconds. */
export const DEFAULT_LEASE_MS = 30_000;
/** Shortest lease accepted in `JOBFLOW_LEASE_MS`, in milliseconds. */
export const MIN_LEASE_MS = 1_000;
/** Longest lease accepted in `JOBFLOW_LEASE_MS`, in milliseconds. */
export const MAX_LEASE_MS = 300_000;

const PORT_PATTERN = /^[0-9]{1,5}$/;
const HOST_PATTERN = /^[A-Za-z0-9.:_[\]-]{1,255}$/;
const INTEGER_PATTERN = /^[0-9]{1,10}$/;

/** Where the HTTP server listens. */
export interface ListenConfig {
  /** Interface address or host name to bind to. */
  readonly host: string;
  /** TCP port, an integer from 1 to 65535. */
  readonly port: number;
}

/** Settings of the demo worker pool, from `DEMO_WORKERS`, `DEMO_SEED` and `DEMO_MAX_QUEUED`. */
export interface DemoConfig {
  /** Number of demo workers; 0 turns the demo off. */
  readonly workers: number;
  /** Seed of the demo generators. */
  readonly seed: number;
  /** Most demo jobs left waiting in the queue. */
  readonly maxQueued: number;
}

/**
 * Reads `JOBFLOW_LEASE_MS`, the lease duration of the queue: an integer from
 * 1000 to 300000 milliseconds, default 30000. An unset or empty variable uses
 * the default.
 *
 * @param env Environment variables, usually `process.env`.
 * @returns The lease duration in milliseconds.
 * @throws RangeError if the variable is not a decimal integer in that range.
 *   The message names the variable and never echoes the value.
 */
export function readLeaseMs(env: Readonly<Record<string, string | undefined>>): number {
  return parseBoundedInteger(
    env.JOBFLOW_LEASE_MS,
    "JOBFLOW_LEASE_MS",
    MIN_LEASE_MS,
    MAX_LEASE_MS,
    DEFAULT_LEASE_MS,
  );
}

/**
 * Reads `DEMO_WORKERS` (0 to 16, default 3, 0 disables the demo), `DEMO_SEED`
 * (0 to 2^32-1, default 1) and `DEMO_MAX_QUEUED` (1 to 1000, default 50). Unset
 * or empty variables use the defaults.
 *
 * @param env Environment variables, usually `process.env`.
 * @returns The validated demo configuration.
 * @throws RangeError if a variable is not a decimal integer in its range. The
 *   message names the variable and never echoes the value.
 */
export function readDemoConfig(
  env: Readonly<Record<string, string | undefined>>,
): DemoConfig {
  return {
    workers: parseBoundedInteger(
      env.DEMO_WORKERS,
      "DEMO_WORKERS",
      0,
      MAX_DEMO_WORKERS,
      DEMO_DEFAULTS.workers,
    ),
    seed: parseBoundedInteger(env.DEMO_SEED, "DEMO_SEED", 0, MAX_DEMO_SEED, DEMO_DEFAULTS.seed),
    maxQueued: parseBoundedInteger(
      env.DEMO_MAX_QUEUED,
      "DEMO_MAX_QUEUED",
      1,
      MAX_DEMO_QUEUED,
      DEMO_DEFAULTS.maxQueued,
    ),
  };
}

/**
 * Reads `HOST` and `PORT`. Unset or empty variables use the defaults.
 *
 * @param env Environment variables, usually `process.env`.
 * @returns The validated listening configuration.
 * @throws RangeError if `PORT` is not an integer from 1 to 65535 or `HOST` is
 *   not a plausible host name or address. The message never echoes the value.
 */
export function readListenConfig(
  env: Readonly<Record<string, string | undefined>>,
): ListenConfig {
  return { host: parseHost(env.HOST), port: parsePort(env.PORT) };
}

/**
 * Parses a port number written in decimal.
 *
 * @param raw The raw value, or `undefined` for the default.
 * @returns A port from 1 to 65535.
 * @throws RangeError if the value is not a decimal integer in that range.
 */
export function parsePort(raw: string | undefined): number {
  if (raw === undefined || raw === "") {
    return DEFAULT_PORT;
  }
  const port = PORT_PATTERN.test(raw) ? Number(raw) : Number.NaN;
  if (!(port >= 1 && port <= 65535)) {
    throw new RangeError("PORT must be an integer from 1 to 65535");
  }
  return port;
}

function parseHost(raw: string | undefined): string {
  if (raw === undefined || raw === "") {
    return DEFAULT_HOST;
  }
  if (!HOST_PATTERN.test(raw)) {
    throw new RangeError(
      "HOST must be a host name or IP address of at most 255 characters",
    );
  }
  return raw;
}

function parseBoundedInteger(
  raw: string | undefined,
  name: string,
  min: number,
  max: number,
  fallback: number,
): number {
  if (raw === undefined || raw === "") {
    return fallback;
  }
  const value = INTEGER_PATTERN.test(raw) ? Number(raw) : Number.NaN;
  if (!(value >= min && value <= max)) {
    throw new RangeError(`${name} must be an integer from ${min} to ${max}`);
  }
  return value;
}
