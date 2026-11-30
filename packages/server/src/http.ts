/**
 * Transport layer of the API: a `node:http` server with timeouts and a
 * connection limit, JSON body reading with a size cap, and JSON responses.
 * Routing and domain logic live in `routes.ts`.
 */
import {
  createServer,
  type IncomingMessage,
  type OutgoingHttpHeaders,
  type Server,
  type ServerResponse,
} from "node:http";

/** Largest accepted request body, in bytes (design §6). */
export const MAX_BODY_BYTES = 64 * 1024;
/** Time allowed for a whole request, from its first byte to its end (design §3.3). */
export const REQUEST_TIMEOUT_MS = 10_000;
/** Time allowed for the request headers to arrive. */
export const HEADERS_TIMEOUT_MS = 5_000;
/** Idle time after which a keep-alive connection is closed. */
export const KEEP_ALIVE_TIMEOUT_MS = 5_000;
/** Maximum number of simultaneous TCP connections the server accepts. */
export const MAX_CONNECTIONS = 128;

/** Something that answers one HTTP request; errors it throws become responses. */
export type RequestHandler = (
  req: IncomingMessage,
  res: ServerResponse,
) => Promise<void>;

/**
 * An error that maps directly to an HTTP response. Anything thrown that is not
 * an `HttpError` is answered with a generic 500.
 */
export class HttpError extends Error {
  /** HTTP status code of the response. */
  readonly status: number;
  /** Stable machine-readable error code, for example `invalid_json`. */
  readonly code: string;
  /** Extra response headers, such as `allow` or `connection`. */
  readonly headers: OutgoingHttpHeaders;

  /**
   * @param status HTTP status code of the response.
   * @param code Stable machine-readable error code.
   * @param message Human-readable description. It never contains request data.
   * @param headers Extra response headers.
   */
  constructor(
    status: number,
    code: string,
    message: string,
    headers: OutgoingHttpHeaders = {},
  ) {
    super(message);
    this.name = "HttpError";
    this.status = status;
    this.code = code;
    this.headers = headers;
  }
}

/** Options of {@link createHttpServer}. */
export interface HttpServerOptions {
  /**
   * Receives every error that is not an {@link HttpError}, before the generic
   * 500 response is sent. The response itself never includes the error.
   */
  onError?: (error: unknown) => void;
}

/**
 * Creates an HTTP server with the design's limits: request and header timeouts,
 * a keep-alive timeout and a cap on simultaneous connections. The caller decides
 * where to listen.
 *
 * @param handler Answers each request. Thrown errors become responses, see
 *   {@link HttpError}.
 * @param options Optional error hook.
 * @returns A server that is not listening yet.
 */
export function createHttpServer(
  handler: RequestHandler,
  options: HttpServerOptions = {},
): Server {
  const server = createServer(
    {
      requestTimeout: REQUEST_TIMEOUT_MS,
      headersTimeout: HEADERS_TIMEOUT_MS,
      keepAliveTimeout: KEEP_ALIVE_TIMEOUT_MS,
    },
    (req, res) => {
      handler(req, res).catch((error: unknown) => {
        sendFailure(res, error, options.onError);
      });
    },
  );
  server.maxConnections = MAX_CONNECTIONS;
  return server;
}

/**
 * Writes a JSON response with the security headers the API always sends.
 * `JSON.stringify` escapes every string, and `nosniff` stops browsers from
 * reinterpreting the body as HTML.
 *
 * @param res The response to write. Must not have been sent yet.
 * @param status HTTP status code.
 * @param body Value to serialize. Must not be `undefined`.
 * @param headers Extra headers that override the defaults.
 */
export function sendJson(
  res: ServerResponse,
  status: number,
  body: object,
  headers: OutgoingHttpHeaders = {},
): void {
  const text = JSON.stringify(body);
  res.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "content-length": Buffer.byteLength(text),
    "cache-control": "no-store",
    "x-content-type-options": "nosniff",
    ...headers,
  });
  res.end(text);
}

/**
 * Reads and parses a JSON request body. The request must declare
 * `application/json`, and its body must not exceed `limit` bytes. A declared
 * `Content-Length` over the limit is rejected before any byte is read; a
 * streamed body is cut off as soon as it crosses the limit.
 *
 * @param req The incoming request.
 * @param limit Largest accepted body in bytes. Default {@link MAX_BODY_BYTES}.
 * @returns The parsed value, which the caller must validate.
 * @throws HttpError 415 for another media type, 413 for a body over the limit,
 *   400 for a body that is empty, unreadable or not JSON.
 */
export async function readJsonBody(
  req: IncomingMessage,
  limit: number = MAX_BODY_BYTES,
): Promise<unknown> {
  requireJsonContentType(req.headers["content-type"]);
  const declared = req.headers["content-length"];
  if (declared !== undefined && Number(declared) > limit) {
    throw payloadTooLarge(limit);
  }
  const text = await readText(req, limit);
  try {
    const value: unknown = JSON.parse(text);
    return value;
  } catch {
    throw new HttpError(400, "invalid_json", "request body is not valid JSON");
  }
}

function requireJsonContentType(header: string | undefined): void {
  const mediaType = header?.split(";", 1)[0]?.trim().toLowerCase();
  if (mediaType !== "application/json") {
    throw new HttpError(
      415,
      "unsupported_media_type",
      "content-type must be application/json",
    );
  }
}

function readText(req: IncomingMessage, limit: number): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    let overflowed = false;
    req.on("data", (chunk: Buffer) => {
      if (overflowed) {
        return;
      }
      size += chunk.length;
      if (size > limit) {
        overflowed = true;
        reject(payloadTooLarge(limit));
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => {
      if (!overflowed) {
        resolve(Buffer.concat(chunks).toString("utf8"));
      }
    });
    req.on("error", () => {
      reject(new HttpError(400, "bad_request", "request body could not be read"));
    });
  });
}

function payloadTooLarge(limit: number): HttpError {
  return new HttpError(
    413,
    "payload_too_large",
    `request body exceeds ${limit} bytes`,
    // The rest of the body is still in flight; closing avoids reading it.
    { connection: "close" },
  );
}

function sendFailure(
  res: ServerResponse,
  error: unknown,
  onError: ((error: unknown) => void) | undefined,
): void {
  if (res.headersSent) {
    res.destroy();
    return;
  }
  if (error instanceof HttpError) {
    sendJson(
      res,
      error.status,
      { error: error.code, message: error.message },
      error.headers,
    );
    return;
  }
  onError?.(error);
  sendJson(res, 500, {
    error: "internal_error",
    message: "internal server error",
  });
}
