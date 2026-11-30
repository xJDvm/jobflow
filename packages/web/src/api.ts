/**
 * Calls the worker control endpoints of the API (`POST /api/workers/:id/kill`
 * and `.../restart`). Failures are turned into a short message for the page and
 * never thrown, so the table can show them next to the controls.
 */

/** Action a control button sends to a worker. */
export type WorkerAction = "kill" | "restart";

/** Result of a worker action. */
export type ActionOutcome =
  | { readonly ok: true }
  | { readonly ok: false; readonly message: string };

/** Longest server message shown to the user, in characters. */
export const MAX_MESSAGE_LENGTH = 200;

/** The part of `fetch` that {@link requestWorkerAction} uses. */
export type FetchLike = (
  input: string,
  init: { readonly method: "POST" },
) => Promise<Pick<Response, "ok" | "status" | "json">>;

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
  fetchImpl: FetchLike = (input, init) => fetch(input, init),
): Promise<ActionOutcome> {
  let response: Awaited<ReturnType<FetchLike>>;
  try {
    response = await fetchImpl(`/api/workers/${id}/${action}`, {
      method: "POST",
    });
  } catch {
    return { ok: false, message: "The server is unreachable." };
  }
  if (response.ok) {
    return { ok: true };
  }
  const message = await readServerMessage(response);
  return {
    ok: false,
    message: message ?? `The request failed with status ${response.status}.`,
  };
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
