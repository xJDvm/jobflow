/**
 * Routes of the JSON API (design §3.3). The JSON bodies are checked by hand
 * with type guards before they reach the queue; the queue then validates
 * domain rules such as queue names and ranges.
 *
 * Endpoints:
 * - `POST /api/jobs` body `{ queue, payload, priority?, runAt?, maxAttempts?,
 *   idempotencyKey? }` -> 201 new job, 200 existing job for the key.
 * - `GET /api/jobs/:id` -> 200 `{ job }` or 404.
 * - `POST /api/jobs/claim` body `{ queue, owner }` -> 200 `{ lease }` or
 *   `{ lease: null }` when nothing is claimable.
 * - `POST /api/jobs/:id/heartbeat` body `{ token }` -> 200 `{ expiresAt }`.
 * - `POST /api/jobs/:id/ack` body `{ token }` -> 200 `{ acked: true }`.
 * - `POST /api/jobs/:id/fail` body `{ token, error }` -> 200 `{ outcome }`,
 *   where outcome is `retry` or `dead`.
 * - Heartbeat, ack and fail answer 409 `lease_lost` when the token is stale.
 * - `GET /api/stats` -> 200 queue statistics.
 * - `GET /api/dead?queue=&limit=` -> 200 `{ jobs }`.
 * - `POST /api/dead/:id/retry` -> 200 `{ retried: true }`, 404 or 409 otherwise.
 *
 * Optional services add these routes (see {@link RouterServices}):
 * - `GET /api/events` -> `text/event-stream` of metrics, see `sse.ts`.
 * - `POST /api/workers/:id/kill` -> 200 `{ worker }`, 404 unknown worker,
 *   409 when the worker is already dead or the demo is stopped.
 * - `POST /api/workers/:id/restart` -> 200 `{ worker }`, 404 or 409 as above.
 */
import type { IncomingMessage, ServerResponse } from "node:http";

import {
  InvalidJobError,
  PayloadTooLargeError,
  type EnqueueInput,
  type Queue,
} from "@jobflow/core";

import type { DemoPool, WorkerRejection, WorkerView } from "./demo.js";
import { HttpError, readJsonBody, sendJson, type RequestHandler } from "./http.js";
import type { EventStream } from "./sse.js";

/** Largest decimal job id accepted in a path, well inside the safe integer range. */
const ID_PATTERN = /^[1-9][0-9]{0,15}$/;
/** Largest decimal worker slot accepted in a path; the pool enforces its own size. */
const WORKER_ID_PATTERN = /^[1-9][0-9]{0,2}$/;
/** `limit` query parameter: at most four digits; the queue enforces the 1..200 range. */
const LIMIT_PATTERN = /^[0-9]{1,4}$/;

interface Reply {
  readonly status: number;
  readonly body: object;
}

interface RouteContext {
  readonly req: IncomingMessage;
  readonly url: URL;
  readonly params: readonly string[];
  readonly queue: Queue;
}

/** A route that answers with a JSON reply. */
interface Route {
  readonly method: "GET" | "POST";
  readonly pattern: RegExp;
  readonly handle: (context: RouteContext) => Promise<Reply>;
}

/** A route that takes over the response, such as an event stream. */
interface StreamRoute {
  readonly method: "GET";
  readonly pattern: RegExp;
  readonly stream: (res: ServerResponse) => void;
}

type Entry = Route | StreamRoute;

/** Optional services that add routes to the API. A missing service has no routes. */
export interface RouterServices {
  /** Served at `GET /api/events`. */
  readonly events?: EventStream;
  /** Served at `POST /api/workers/:id/kill` and `.../restart`. */
  readonly demo?: DemoPool;
}

const CORE_ROUTES: readonly Entry[] = [
  { method: "POST", pattern: /^\/api\/jobs$/, handle: enqueueJob },
  { method: "POST", pattern: /^\/api\/jobs\/claim$/, handle: claimJob },
  { method: "GET", pattern: /^\/api\/jobs\/([^/]+)$/, handle: getJob },
  {
    method: "POST",
    pattern: /^\/api\/jobs\/([^/]+)\/heartbeat$/,
    handle: heartbeatJob,
  },
  { method: "POST", pattern: /^\/api\/jobs\/([^/]+)\/ack$/, handle: ackJob },
  { method: "POST", pattern: /^\/api\/jobs\/([^/]+)\/fail$/, handle: failJob },
  { method: "GET", pattern: /^\/api\/stats$/, handle: statsQueue },
  { method: "GET", pattern: /^\/api\/dead$/, handle: listDead },
  {
    method: "POST",
    pattern: /^\/api\/dead\/([^/]+)\/retry$/,
    handle: retryDead,
  },
];

/**
 * Creates the request handler for the API. Domain errors from the queue are
 * translated to 400 or 413; every other error propagates to the server, which
 * answers 500 without details.
 *
 * @param queue The queue that serves the requests.
 * @param services Optional services whose routes are added to the API.
 * @returns A handler for {@link createHttpServer}.
 */
export function createRouter(
  queue: Queue,
  services: RouterServices = {},
): RequestHandler {
  const routes = buildRoutes(services);
  return async (req, res) => {
    const url = parseTarget(req.url);
    const candidates = routes.flatMap((route) => {
      const match = route.pattern.exec(url.pathname);
      return match === null ? [] : [{ route, params: match.slice(1) }];
    });
    if (candidates.length === 0) {
      throw new HttpError(404, "not_found", "no such route");
    }
    const found = candidates.find((c) => c.route.method === req.method);
    if (found === undefined) {
      const allow = [...new Set(candidates.map((c) => c.route.method))].join(", ");
      throw new HttpError(405, "method_not_allowed", "method not allowed", {
        allow,
      });
    }
    const { route } = found;
    if ("stream" in route) {
      route.stream(res);
      return;
    }
    try {
      const reply = await route.handle({
        req,
        url,
        params: found.params,
        queue,
      });
      sendJson(res, reply.status, reply.body);
    } catch (error) {
      throw toHttpError(error);
    }
  };
}

/**
 * Parses the request-target of a request. A target the URL parser rejects, such
 * as one with an unclosed IPv6 bracket, is a client error rather than a fault.
 */
function parseTarget(target: string | undefined): URL {
  try {
    return new URL(target ?? "/", "http://localhost");
  } catch {
    throw new HttpError(400, "bad_request", "request target is malformed");
  }
}

function buildRoutes(services: RouterServices): readonly Entry[] {
  const routes: Entry[] = [...CORE_ROUTES];
  const { demo, events } = services;
  if (demo !== undefined) {
    routes.push(
      {
        method: "POST",
        pattern: /^\/api\/workers\/([^/]+)\/kill$/,
        handle: (context) => killWorker(demo, context),
      },
      {
        method: "POST",
        pattern: /^\/api\/workers\/([^/]+)\/restart$/,
        handle: (context) => restartWorker(demo, context),
      },
    );
  }
  if (events !== undefined) {
    routes.push({
      method: "GET",
      pattern: /^\/api\/events$/,
      stream: (res) => {
        events.handle(res);
      },
    });
  }
  return routes;
}

async function killWorker(demo: DemoPool, context: RouteContext): Promise<Reply> {
  return workerReply(demo.kill(workerIdParam(context)));
}

async function restartWorker(demo: DemoPool, context: RouteContext): Promise<Reply> {
  return workerReply(demo.restart(workerIdParam(context)));
}

function workerReply(result: WorkerView | WorkerRejection): Reply {
  if (result === "unknown") {
    throw new HttpError(404, "unknown_worker", "no demo worker has this id");
  }
  if (result === "conflict") {
    throw new HttpError(
      409,
      "worker_state_conflict",
      "the worker is already in the requested state, or the demo is stopped",
    );
  }
  return { status: 200, body: { worker: result } };
}

function toHttpError(error: unknown): unknown {
  if (error instanceof InvalidJobError) {
    return new HttpError(400, "invalid_job", error.message);
  }
  if (error instanceof PayloadTooLargeError) {
    return new HttpError(413, "payload_too_large", error.message);
  }
  return error;
}

async function enqueueJob(context: RouteContext): Promise<Reply> {
  const input = parseEnqueueInput(await readJsonBody(context.req));
  const { job, created } = context.queue.enqueue(input);
  return { status: created ? 201 : 200, body: { job, created } };
}

async function claimJob(context: RouteContext): Promise<Reply> {
  const body = expectObject(await readJsonBody(context.req), [
    "queue",
    "owner",
  ]);
  const lease = context.queue.claim(
    requireString(body, "queue"),
    requireString(body, "owner"),
  );
  return { status: 200, body: { lease } };
}

async function getJob(context: RouteContext): Promise<Reply> {
  const job = context.queue.get(idParam(context));
  if (job === null) {
    throw notFound();
  }
  return { status: 200, body: { job } };
}

async function heartbeatJob(context: RouteContext): Promise<Reply> {
  const jobId = idParam(context);
  const token = parseToken(await readJsonBody(context.req));
  const expiresAt = context.queue.heartbeat({ jobId, token });
  if (expiresAt === null) {
    throw leaseLost(jobId);
  }
  return { status: 200, body: { expiresAt } };
}

async function ackJob(context: RouteContext): Promise<Reply> {
  const jobId = idParam(context);
  const token = parseToken(await readJsonBody(context.req));
  if (!context.queue.ack({ jobId, token })) {
    throw leaseLost(jobId);
  }
  return { status: 200, body: { acked: true } };
}

async function failJob(context: RouteContext): Promise<Reply> {
  const jobId = idParam(context);
  const body = expectObject(await readJsonBody(context.req), ["token", "error"]);
  const token = requireToken(body);
  const outcome = context.queue.fail(
    { jobId, token },
    requireString(body, "error"),
  );
  if (outcome === "stale") {
    throw leaseLost(jobId);
  }
  return { status: 200, body: { outcome } };
}

async function statsQueue(context: RouteContext): Promise<Reply> {
  return { status: 200, body: context.queue.stats() };
}

async function listDead(context: RouteContext): Promise<Reply> {
  const { searchParams } = context.url;
  const queueName = searchParams.get("queue") ?? undefined;
  const rawLimit = searchParams.get("limit");
  let limit: number | undefined;
  if (rawLimit !== null) {
    if (!LIMIT_PATTERN.test(rawLimit)) {
      throw badRequest("invalid_limit", "limit must be a decimal integer");
    }
    limit = Number(rawLimit);
  }
  const jobs = context.queue.listDead(queueName, limit);
  return { status: 200, body: { jobs } };
}

async function retryDead(context: RouteContext): Promise<Reply> {
  const id = idParam(context);
  if (context.queue.retryDead(id)) {
    return { status: 200, body: { retried: true } };
  }
  if (context.queue.get(id) === null) {
    throw notFound();
  }
  throw new HttpError(409, "not_dead", `job ${id} is not in the dead-letter queue`);
}

function parseEnqueueInput(value: unknown): EnqueueInput {
  const body = expectObject(value, [
    "queue",
    "payload",
    "priority",
    "runAt",
    "maxAttempts",
    "idempotencyKey",
  ]);
  if (!("payload" in body)) {
    throw badRequest("invalid_body", "payload is required");
  }
  return {
    queue: requireString(body, "queue"),
    payload: body.payload,
    priority: optionalInteger(body, "priority"),
    runAt: optionalInteger(body, "runAt"),
    maxAttempts: optionalInteger(body, "maxAttempts"),
    idempotencyKey: optionalString(body, "idempotencyKey"),
  };
}

function parseToken(value: unknown): number {
  return requireToken(expectObject(value, ["token"]));
}

type Fields = Readonly<Record<string, unknown>>;

function isRecord(value: unknown): value is Fields {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isSafeInteger(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value);
}

/**
 * Checks that the value is a JSON object whose keys are all in `allowed`.
 * Unknown keys are rejected so that misspelled fields do not go unnoticed.
 */
function expectObject(value: unknown, allowed: readonly string[]): Fields {
  if (!isRecord(value)) {
    throw badRequest("invalid_body", "request body must be a JSON object");
  }
  for (const key of Object.keys(value)) {
    if (!allowed.includes(key)) {
      throw badRequest("invalid_body", "request body has an unknown field");
    }
  }
  return value;
}

function requireString(fields: Fields, key: string): string {
  const value = fields[key];
  if (typeof value !== "string") {
    throw badRequest("invalid_body", `${key} must be a string`);
  }
  return value;
}

function optionalString(fields: Fields, key: string): string | undefined {
  return fields[key] === undefined ? undefined : requireString(fields, key);
}

function optionalInteger(fields: Fields, key: string): number | undefined {
  const value = fields[key];
  if (value === undefined) {
    return undefined;
  }
  if (!isSafeInteger(value)) {
    throw badRequest("invalid_body", `${key} must be a safe integer`);
  }
  return value;
}

/** Fencing tokens start at 1, so anything below that is not a token. */
function requireToken(fields: Fields): number {
  const token = fields.token;
  if (!isSafeInteger(token) || token < 1) {
    throw badRequest("invalid_body", "token must be a positive integer");
  }
  return token;
}

function workerIdParam(context: RouteContext): number {
  const raw = context.params[0] ?? "";
  if (!WORKER_ID_PATTERN.test(raw)) {
    throw badRequest("invalid_id", "worker id must be a positive integer");
  }
  return Number(raw);
}

function idParam(context: RouteContext): number {
  const raw = context.params[0] ?? "";
  if (!ID_PATTERN.test(raw)) {
    throw badRequest("invalid_id", "job id must be a positive integer");
  }
  const id = Number(raw);
  if (!Number.isSafeInteger(id)) {
    throw badRequest("invalid_id", "job id must be a positive integer");
  }
  return id;
}

function badRequest(code: string, message: string): HttpError {
  return new HttpError(400, code, message);
}

function notFound(): HttpError {
  return new HttpError(404, "not_found", "job not found");
}

function leaseLost(jobId: number): HttpError {
  return new HttpError(409, "lease_lost", `lease on job ${jobId} was lost`);
}
