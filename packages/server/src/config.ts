/**
 * Listening configuration, read from environment variables. Invalid values are
 * rejected instead of silently replaced by defaults.
 */

/** Address the server binds to unless `HOST` says otherwise (design §3.3). */
export const DEFAULT_HOST = "127.0.0.1";
/** Port the server listens on unless `PORT` says otherwise. */
export const DEFAULT_PORT = 8787;

const PORT_PATTERN = /^[0-9]{1,5}$/;
const HOST_PATTERN = /^[A-Za-z0-9.:_[\]-]{1,255}$/;

/** Where the HTTP server listens. */
export interface ListenConfig {
  /** Interface address or host name to bind to. */
  readonly host: string;
  /** TCP port, an integer from 1 to 65535. */
  readonly port: number;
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
