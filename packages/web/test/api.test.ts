import { describe, expect, it } from "vitest";

import {
  MAX_MESSAGE_LENGTH,
  requestWorkerAction,
  type FetchLike,
} from "../src/api";

/** Builds a fetch stand-in that answers with the given status and body. */
function answer(
  status: number,
  body: () => Promise<unknown>,
): { fetch: FetchLike; calls: { input: string; method: string }[] } {
  const calls: { input: string; method: string }[] = [];
  const fetch: FetchLike = async (input, init) => {
    calls.push({ input, method: init.method });
    return { ok: status >= 200 && status < 300, status, json: body };
  };
  return { fetch, calls };
}

describe("requestWorkerAction", () => {
  it("posts to the kill endpoint of the worker and reports success", async () => {
    const { fetch, calls } = answer(200, async () => ({ worker: {} }));
    const outcome = await requestWorkerAction(2, "kill", fetch);
    expect(outcome).toEqual({ ok: true });
    expect(calls).toEqual([{ input: "/api/workers/2/kill", method: "POST" }]);
  });

  it("posts to the restart endpoint", async () => {
    const { fetch, calls } = answer(200, async () => ({}));
    await requestWorkerAction(1, "restart", fetch);
    expect(calls).toEqual([{ input: "/api/workers/1/restart", method: "POST" }]);
  });

  it("shows the message the server sends with an error", async () => {
    const { fetch } = answer(409, async () => ({
      error: "worker_state_conflict",
      message: "the worker is already in the requested state",
    }));
    expect(await requestWorkerAction(1, "kill", fetch)).toEqual({
      ok: false,
      message: "the worker is already in the requested state",
    });
  });

  it("falls back to the status when the error body is not JSON", async () => {
    const { fetch } = answer(500, async () => {
      throw new SyntaxError("Unexpected token <");
    });
    expect(await requestWorkerAction(1, "kill", fetch)).toEqual({
      ok: false,
      message: "The request failed with status 500.",
    });
  });

  it("falls back to the status when the message is missing or empty", async () => {
    for (const body of [{}, { message: "" }, { message: 7 }, null, []]) {
      const { fetch } = answer(404, async () => body);
      expect(await requestWorkerAction(9, "restart", fetch)).toEqual({
        ok: false,
        message: "The request failed with status 404.",
      });
    }
  });

  it("truncates a long server message", async () => {
    const { fetch } = answer(409, async () => ({
      message: "x".repeat(MAX_MESSAGE_LENGTH * 3),
    }));
    const outcome = await requestWorkerAction(1, "kill", fetch);
    expect(outcome).toEqual({
      ok: false,
      message: "x".repeat(MAX_MESSAGE_LENGTH),
    });
  });

  it("reports an unreachable server instead of throwing", async () => {
    const fetch: FetchLike = async () => {
      throw new TypeError("fetch failed");
    };
    expect(await requestWorkerAction(1, "kill", fetch)).toEqual({
      ok: false,
      message: "The server is unreachable.",
    });
  });
});
