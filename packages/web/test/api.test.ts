import { describe, expect, it } from "vitest";

import {
  listDead,
  MAX_MESSAGE_LENGTH,
  requestWorkerAction,
  retryDead,
  type FetchLike,
} from "../src/api";
import { MAX_DEAD_RESPONSE_LENGTH } from "../src/model";

interface Recorded {
  fetch: FetchLike;
  calls: { input: string; method: string }[];
}

/** Builds a fetch stand-in that answers with the given status and readers of the body. */
function reply(
  status: number,
  read: { json: () => Promise<unknown>; text: () => Promise<string> },
): Recorded {
  const calls: { input: string; method: string }[] = [];
  const fetch: FetchLike = async (input, init) => {
    calls.push({ input, method: init.method });
    return { ok: status >= 200 && status < 300, status, ...read };
  };
  return { fetch, calls };
}

/** Builds a fetch stand-in that answers with the given status and body. */
function answer(status: number, body: () => Promise<unknown>): Recorded {
  return reply(status, {
    json: body,
    text: async () => JSON.stringify(await body()),
  });
}

/** Builds a fetch stand-in that answers with the given status and raw body text. */
function answerText(status: number, text: string): Recorded {
  return reply(status, {
    json: async () => JSON.parse(text) as unknown,
    text: async () => text,
  });
}

const DEAD_JOB = {
  id: 7,
  queue: "emails",
  payload: { to: "someone" },
  state: "dead",
  attempts: 5,
  maxAttempts: 5,
  lastError: "smtp timeout",
  finishedAt: 1_700_000_000_000,
};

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

describe("listDead", () => {
  it("gets the listing of one queue with its limit and returns the jobs", async () => {
    const { fetch, calls } = answer(200, async () => ({ jobs: [DEAD_JOB] }));
    const outcome = await listDead("emails", 50, fetch);
    expect(calls).toEqual([
      { input: "/api/dead?queue=emails&limit=50", method: "GET" },
    ]);
    expect(outcome).toEqual({
      ok: true,
      jobs: [
        {
          id: 7,
          queue: "emails",
          attempts: 5,
          maxAttempts: 5,
          lastError: "smtp timeout",
          finishedAt: 1_700_000_000_000,
        },
      ],
    });
  });

  it("omits the queue filter when no queue is given", async () => {
    const { fetch, calls } = answer(200, async () => ({ jobs: [] }));
    expect(await listDead(undefined, 10, fetch)).toEqual({ ok: true, jobs: [] });
    expect(calls).toEqual([{ input: "/api/dead?limit=10", method: "GET" }]);
  });

  it("encodes the queue name in the query", async () => {
    const { fetch, calls } = answer(200, async () => ({ jobs: [] }));
    await listDead("a&limit=1", 5, fetch);
    expect(calls[0]?.input).toBe("/api/dead?queue=a%26limit%3D1&limit=5");
  });

  it("accepts the limits of the range", async () => {
    for (const limit of [1, 200]) {
      const { fetch } = answer(200, async () => ({ jobs: [] }));
      expect(await listDead(undefined, limit, fetch)).toEqual({
        ok: true,
        jobs: [],
      });
    }
  });

  it("rejects limits outside the range without calling the server", async () => {
    for (const limit of [0, -1, 201, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      const { fetch, calls } = answer(200, async () => ({ jobs: [] }));
      await expect(listDead(undefined, limit, fetch)).rejects.toThrow(RangeError);
      expect(calls).toHaveLength(0);
    }
  });

  it("shows the server message of a failed listing", async () => {
    const { fetch } = answer(400, async () => ({
      error: "invalid_queue",
      message: "queue name is not valid",
    }));
    expect(await listDead("Bad Name", 5, fetch)).toEqual({
      ok: false,
      message: "queue name is not valid",
    });
  });

  it("reports an unreachable server", async () => {
    const fetch: FetchLike = async () => {
      throw new TypeError("fetch failed");
    };
    expect(await listDead(undefined, 5, fetch)).toEqual({
      ok: false,
      message: "The server is unreachable.",
    });
  });

  it("reports a body that cannot be read as an unexpected response", async () => {
    const { fetch } = reply(200, {
      json: async () => ({}),
      text: async () => {
        throw new TypeError("body stream already read");
      },
    });
    expect(await listDead(undefined, 5, fetch)).toEqual({
      ok: false,
      message: "The server sent an unexpected response.",
    });
  });

  it("reports a body that is not JSON or has the wrong shape", async () => {
    for (const text of ["<html>", '{"jobs":"none"}', '{"items":[]}', "null"]) {
      const { fetch } = answerText(200, text);
      expect(await listDead(undefined, 5, fetch)).toEqual({
        ok: false,
        message: "The server sent an unexpected response.",
      });
    }
  });

  it("refuses a body longer than the size limit", async () => {
    const padding = "x".repeat(MAX_DEAD_RESPONSE_LENGTH);
    const { fetch } = answerText(200, `{"jobs":[],"pad":"${padding}"}`);
    expect(await listDead(undefined, 5, fetch)).toEqual({
      ok: false,
      message: "The server sent an unexpected response.",
    });
  });

  it("falls back to the status when the error body is not JSON", async () => {
    const { fetch } = answer(502, async () => {
      throw new SyntaxError("Unexpected token <");
    });
    expect(await listDead(undefined, 5, fetch)).toEqual({
      ok: false,
      message: "The request failed with status 502.",
    });
  });
});

describe("retryDead", () => {
  it("posts to the retry endpoint and reports a confirmed retry", async () => {
    const { fetch, calls } = answerText(200, '{"retried":true}');
    expect(await retryDead(7, fetch)).toEqual({ ok: true });
    expect(calls).toEqual([{ input: "/api/dead/7/retry", method: "POST" }]);
  });

  it("shows the conflict message when the job is no longer dead", async () => {
    const { fetch } = answer(409, async () => ({
      error: "not_dead",
      message: "job 7 is not in the dead-letter queue",
    }));
    expect(await retryDead(7, fetch)).toEqual({
      ok: false,
      message: "job 7 is not in the dead-letter queue",
    });
  });

  it("falls back to the status for a missing job", async () => {
    const { fetch } = answer(404, async () => ({ error: "not_found" }));
    expect(await retryDead(9, fetch)).toEqual({
      ok: false,
      message: "The request failed with status 404.",
    });
  });

  it("treats a success without a confirmation as an unexpected response", async () => {
    for (const text of ['{"retried":false}', '{"retried":"true"}', "ok", ""]) {
      const { fetch } = answerText(200, text);
      expect(await retryDead(7, fetch)).toEqual({
        ok: false,
        message: "The server sent an unexpected response.",
      });
    }
  });

  it("reports an unreachable server", async () => {
    const fetch: FetchLike = async () => {
      throw new TypeError("fetch failed");
    };
    expect(await retryDead(7, fetch)).toEqual({
      ok: false,
      message: "The server is unreachable.",
    });
  });

  it("rejects ids that are not positive safe integers without calling the server", async () => {
    for (const id of [0, -3, 1.5, Number.NaN, Number.MAX_SAFE_INTEGER + 1]) {
      const { fetch, calls } = answerText(200, '{"retried":true}');
      await expect(retryDead(id, fetch)).rejects.toThrow(RangeError);
      expect(calls).toHaveLength(0);
    }
  });
});
