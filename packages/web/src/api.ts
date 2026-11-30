/**
 * Calls of the API used by the dashboard: the worker control endpoints
 * (`POST /api/workers/:id/kill` and `.../restart`) and the dead-letter queue
 * (`GET /api/dead` and `POST /api/dead/:id/retry`). Failures are turned into a
 * short message for the page and never thrown, so the components can show them
 * next to the controls. Only programming errors (invalid arguments) throw.
 */
import { MAX_DEAD_JOBS, parseDeadJobs, parseRetryAck } from "./model";
import type { DeadJob } from "./types";

/** Action a control button sends to a worker. */
export type WorkerAction = "kill" | "restart";

/** Result of a request that returns no data. */
export type ActionOutcome =
  | { readonly ok: true }
  | { readonly ok: false; readonly message: string };

/** Result of a dead-letter listing. */
export type DeadListOutcome =
  | { readonly ok: true; readonly jobs: readonly DeadJob[] }
  | { readonly ok: false; readonly message: string };

/** Longest server message shown to the user, in characters. */
export const MAX_MESSAGE_LENGTH = 200;

const UNREACHABLE_MESSAGE = "The server is unreachable.";
const UNEXPECTED_MESSAGE = "The server sent an unexpected response.";

/** The part of `fetch` that the calls in this module use. */
export type FetchLike = (
  input: string,
  init: { readonly method: "GET" | "POST" },
) => Promise<Pick<Response, "ok" | "status" | "json" | "text">>;

type FetchResponse = Awaited<ReturnType<FetchLike>>;

const defaultFetch: FetchLike = (input, init) => fetch(input, init);

/**
 * Sends a control action for one demo worker.
 *
 * @param id Slot number of the worker, a positive integer.
 * @param action `kill` or `restart`.
 * @param fetchImpl The fetch function. Default: the global `fetch`.
 * @returns `{ ok: true }` on 200, otherwise a message that does not expose
 *   internal details. Network failures are reported as unreachable.
 */
export async function requestWorkerAction(
  id: number,
  action: WorkerAction,
  fetchImpl: FetchLike = defaultFetch,
): Promise<ActionOutcome> {
  const response = await send(`/api/workers/${id}/${action}`, "POST", fetchImpl);
  if (response === null) {
    return { ok: false, message: UNREACHABLE_MESSAGE };
  }
  if (response.ok) {
    return { ok: true };
  }
  return { ok: false, message: await failureMessage(response) };
}

/**
 * Lists the jobs of the dead-letter queue, most recently dead first.
 *
 * @param queue Restricts the listing to one queue. `undefined` lists all queues.
 * @param limit Most jobs to return, an integer from 1 to {@link MAX_DEAD_JOBS}.
 * @param fetchImpl The fetch function. Default: the global `fetch`.
 * @returns The jobs, or a message when the request fails or the response does
 *   not match the expected shape.
 * @throws RangeError if `limit` is outside its range.
 */
export async function listDead(
  queue: string | undefined,
  limit: number,
  fetchImpl: FetchLike = defaultFetch,
): Promise<DeadListOutcome> {
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_DEAD_JOBS) {
    throw new RangeError(`limit must be an integer from 1 to ${MAX_DEAD_JOBS}`);
  }
  const query = new URLSearchParams();
  if (queue !== undefined) {
    query.set("queue", queue);
  }
  query.set("limit", String(limit));
  const response = await send(`/api/dead?${query.toString()}`, "GET", fetchImpl);
  if (response === null) {
    return { ok: false, message: UNREACHABLE_MESSAGE };
  }
  if (!response.ok) {
    return { ok: false, message: await failureMessage(response) };
  }
  const text = await readText(response);
  const jobs = text === null ? null : parseDeadJobs(text);
  return jobs === null
    ? { ok: false, message: UNEXPECTED_MESSAGE }
    : { ok: true, jobs };
}

/**
 * Returns a dead job to its queue. The server answers 409 when the job is not
 * dead any more, which the message reports.
 *
 * @param id Identifier of the dead job, a positive integer.
 * @param fetchImpl The fetch function. Default: the global `fetch`.
 * @returns `{ ok: true }` when the server confirms the retry, otherwise a message.
 * @throws RangeError if `id` is not a positive safe integer.
 */
export async function retryDead(
  id: number,
  fetchImpl: FetchLike = defaultFetch,
): Promise<ActionOutcome> {
  if (!Number.isSafeInteger(id) || id < 1) {
    throw new RangeError("id must be a positive integer");
  }
  const response = await send(`/api/dead/${id}/retry`, "POST", fetchImpl);
  if (response === null) {
    return { ok: false, message: UNREACHABLE_MESSAGE };
  }
  if (!response.ok) {
    return { ok: false, message: await failureMessage(response) };
  }
  const text = await readText(response);
  return text !== null && parseRetryAck(text)
    ? { ok: true }
    : { ok: false, message: UNEXPECTED_MESSAGE };
}

/** Sends a request; `null` when the network request itself fails. */
async function send(
  path: string,
  method: "GET" | "POST",
  fetchImpl: FetchLike,
): Promise<FetchResponse | null> {
  try {
    return await fetchImpl(path, { method });
  } catch {
    return null;
  }
}

/** The message of a failed response, or a message with its status. */
async function failureMessage(response: FetchResponse): Promise<string> {
  const message = await readServerMessage(response);
  return message ?? `The request failed with status ${response.status}.`;
}

/** The body as text, or `null` when it cannot be read. */
async function readText(response: Pick<FetchResponse, "text">): Promise<string | null> {
  try {
    return await response.text();
  } catch {
    return null;
  }
}

async function readServerMessage(
  response: Pick<Response, "json">,
): Promise<string | null> {
  try {
    const body: unknown = await response.json();
    if (
      typeof body === "object" &&
      body !== null &&
      "message" in body &&
      typeof body.message === "string" &&
      body.message.length > 0
    ) {
      return body.message.slice(0, MAX_MESSAGE_LENGTH);
    }
  } catch {
    return null;
  }
  return null;
}
