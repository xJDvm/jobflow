import { request, type Server } from "node:http";

import { afterEach, describe, expect, it } from "vitest";
import fc from "fast-check";

import { openDatabase, Queue } from "@jobflow/core";

import { createHttpServer } from "../src/http.js";
import { createRouter } from "../src/routes.js";
import {
  addressOf,
  call,
  closeHarnesses,
  get,
  post,
  startHarness,
  type Harness,
} from "./support/harness.js";

afterEach(closeHarnesses);

/**
 * Sends a `GET` whose request-target is written verbatim, so that the client
 * does not normalise it first. Resolves with the status and the raw body.
 */
function rawGet(port: number, target: string): Promise<{ status: number; text: string }> {
  return new Promise((resolve, reject) => {
    const req = request({ host: "127.0.0.1", port, path: target, method: "GET" }, (res) => {
      const chunks: Buffer[] = [];
      res.on("data", (chunk: Buffer) => {
        chunks.push(chunk);
      });
      res.on("end", () => {
        resolve({ status: res.statusCode ?? 0, text: Buffer.concat(chunks).toString("utf8") });
      });
      res.on("error", reject);
    });
    req.on("error", reject);
    req.end();
  });
}

/** Narrows a parsed response body to an object for property access. */
function fields(body: unknown): Record<string, unknown> {
  if (typeof body !== "object" || body === null) {
    throw new Error("expected a JSON object body");
  }
  return body as Record<string, unknown>;
}

/** Returns the `job` object of an enqueue or get reply. */
function jobOf(body: unknown): Record<string, unknown> {
  return fields(fields(body).job);
}

/** Returns the `jobs` array of a dead-letter listing. */
function listOf(body: unknown): unknown[] {
  const jobs = fields(body).jobs;
  if (!Array.isArray(jobs)) {
    throw new Error("expected a jobs array");
  }
  return jobs;
}

/** Returns the numeric id of the job in a reply body. */
function idOf(body: unknown): number {
  const id = jobOf(body).id;
  if (typeof id !== "number") {
    throw new Error("expected a numeric job id");
  }
  return id;
}

async function enqueueOne(h: Harness, payload: unknown = { n: 1 }): Promise<number> {
  return idOf((await post(h, "/api/jobs", { queue: "emails", payload })).body);
}

describe("POST /api/jobs", () => {
  it("creates a job and answers 201", async () => {
    const h = await startHarness();
    const reply = await post(h, "/api/jobs", {
      queue: "emails",
      payload: { to: "a" },
      priority: 3,
      maxAttempts: 2,
    });
    expect(reply.status).toBe(201);
    expect(fields(reply.body).created).toBe(true);
    expect(jobOf(reply.body)).toMatchObject({
      queue: "emails",
      payload: { to: "a" },
      state: "queued",
      priority: 3,
      maxAttempts: 2,
    });
  });

  it("returns the existing job with 200 for a repeated idempotency key", async () => {
    const h = await startHarness();
    const first = await post(h, "/api/jobs", {
      queue: "emails",
      payload: 1,
      idempotencyKey: "order-7",
    });
    const second = await post(h, "/api/jobs", {
      queue: "emails",
      payload: 2,
      idempotencyKey: "order-7",
    });
    expect(second.status).toBe(200);
    expect(fields(second.body).created).toBe(false);
    expect(idOf(second.body)).toBe(idOf(first.body));
  });

  it("rejects an invalid queue name with 400 invalid_job", async () => {
    const h = await startHarness();
    const reply = await post(h, "/api/jobs", { queue: "Bad Name", payload: 1 });
    expect(reply.status).toBe(400);
    expect(fields(reply.body).error).toBe("invalid_job");
  });

  it("answers 413 when the payload exceeds the queue's byte limit", async () => {
    const h = await startHarness({ maxPayloadBytes: 16 });
    const reply = await post(h, "/api/jobs", {
      queue: "emails",
      payload: "x".repeat(100),
    });
    expect(reply.status).toBe(413);
    expect(fields(reply.body).error).toBe("payload_too_large");
  });

  it("rejects a body without payload, a non-object body and unknown fields", async () => {
    const h = await startHarness();
    const cases: unknown[] = [
      { queue: "emails" },
      [{ queue: "emails", payload: 1 }],
      "text",
      { queue: "emails", payload: 1, extra: true },
      { queue: 5, payload: 1 },
      { queue: "emails", payload: 1, priority: 1.5 },
      { queue: "emails", payload: 1, runAt: "soon" },
      { queue: "emails", payload: 1, idempotencyKey: 9 },
    ];
    for (const body of cases) {
      const reply = await post(h, "/api/jobs", body);
      expect(reply.status, JSON.stringify(body)).toBe(400);
    }
  });

  it("rejects malformed JSON with 400 invalid_json", async () => {
    const h = await startHarness();
    const reply = await call(h, "POST", "/api/jobs", { raw: '{"queue":' });
    expect(reply.status).toBe(400);
    expect(fields(reply.body).error).toBe("invalid_json");
  });

  it("rejects an empty body with 400", async () => {
    const h = await startHarness();
    const reply = await call(h, "POST", "/api/jobs", { raw: "" });
    expect(reply.status).toBe(400);
  });
});

describe("GET /api/jobs/:id", () => {
  it("returns the job with 200", async () => {
    const h = await startHarness();
    const id = await enqueueOne(h, "hello");
    const reply = await get(h, `/api/jobs/${id}`);
    expect(reply.status).toBe(200);
    expect(jobOf(reply.body)).toMatchObject({ id, payload: "hello" });
  });

  it("answers 404 for an unknown job", async () => {
    const h = await startHarness();
    const reply = await get(h, "/api/jobs/42");
    expect(reply.status).toBe(404);
    expect(fields(reply.body).error).toBe("not_found");
  });

  it.each(["abc", "0", "-1", "1.5", "007", "9007199254740993", "99999999999999999999"])(
    "answers 400 for the invalid id %s",
    async (raw) => {
      const h = await startHarness();
      const reply = await get(h, `/api/jobs/${raw}`);
      expect(reply.status).toBe(400);
      expect(fields(reply.body).error).toBe("invalid_id");
    },
  );
});

describe("POST /api/jobs/claim", () => {
  it("leases the next job and returns it with its fencing token", async () => {
    const h = await startHarness();
    const id = await enqueueOne(h, { work: true });
    const reply = await post(h, "/api/jobs/claim", { queue: "emails", owner: "w1" });
    expect(reply.status).toBe(200);
    expect(fields(fields(reply.body).lease)).toMatchObject({
      jobId: id,
      token: 1,
      owner: "w1",
      attempt: 1,
      payload: { work: true },
      expiresAt: 1_000_000 + 30_000,
    });
  });

  it("answers with a null lease when nothing is claimable", async () => {
    const h = await startHarness();
    const reply = await post(h, "/api/jobs/claim", { queue: "emails", owner: "w1" });
    expect(reply.status).toBe(200);
    expect(fields(reply.body).lease).toBeNull();
  });

  it("rejects missing fields and invalid queue names", async () => {
    const h = await startHarness();
    expect((await post(h, "/api/jobs/claim", { queue: "emails" })).status).toBe(400);
    expect((await post(h, "/api/jobs/claim", { owner: "w1" })).status).toBe(400);
    const invalid = await post(h, "/api/jobs/claim", { queue: "NO", owner: "w1" });
    expect(invalid.status).toBe(400);
    expect(fields(invalid.body).error).toBe("invalid_job");
  });
});

describe("heartbeat, ack and fail", () => {
  it("heartbeat extends the lease and answers 409 for a stale token", async () => {
    const h = await startHarness();
    const id = await enqueueOne(h);
    await post(h, "/api/jobs/claim", { queue: "emails", owner: "w1" });
    h.clock.advance(5_000);

    const ok = await post(h, `/api/jobs/${id}/heartbeat`, { token: 1 });
    expect(ok.status).toBe(200);
    expect(fields(ok.body).expiresAt).toBe(1_005_000 + 30_000);

    const stale = await post(h, `/api/jobs/${id}/heartbeat`, { token: 9 });
    expect(stale.status).toBe(409);
    expect(fields(stale.body).error).toBe("lease_lost");
  });

  it("ack completes the job once and answers 409 afterwards", async () => {
    const h = await startHarness();
    const id = await enqueueOne(h);
    await post(h, "/api/jobs/claim", { queue: "emails", owner: "w1" });

    const ok = await post(h, `/api/jobs/${id}/ack`, { token: 1 });
    expect(ok.status).toBe(200);
    expect(fields(ok.body).acked).toBe(true);
    expect(jobOf((await get(h, `/api/jobs/${id}`)).body)).toMatchObject({
      state: "succeeded",
    });

    const again = await post(h, `/api/jobs/${id}/ack`, { token: 1 });
    expect(again.status).toBe(409);
  });

  it("fail requeues with a retry outcome, then reports dead when attempts run out", async () => {
    const h = await startHarness();
    const id = idOf(
      (await post(h, "/api/jobs", { queue: "emails", payload: 2, maxAttempts: 2 })).body,
    );
    await post(h, "/api/jobs/claim", { queue: "emails", owner: "w1" });

    const retry = await post(h, `/api/jobs/${id}/fail`, { token: 1, error: "boom" });
    expect(retry.status).toBe(200);
    expect(fields(retry.body).outcome).toBe("retry");

    h.clock.advance(60_000);
    await post(h, "/api/jobs/claim", { queue: "emails", owner: "w1" });
    const dead = await post(h, `/api/jobs/${id}/fail`, { token: 2, error: "boom" });
    expect(fields(dead.body).outcome).toBe("dead");
  });

  it("fail answers 409 for a stale token", async () => {
    const h = await startHarness();
    const id = await enqueueOne(h);
    const reply = await post(h, `/api/jobs/${id}/fail`, { token: 1, error: "boom" });
    expect(reply.status).toBe(409);
  });

  it("rejects tokens that are not positive integers and errors that are not strings", async () => {
    const h = await startHarness();
    const id = await enqueueOne(h);
    const bodies: unknown[] = [{}, { token: 0 }, { token: "1" }, { token: 1.5 }];
    for (const body of bodies) {
      expect((await post(h, `/api/jobs/${id}/ack`, body)).status, JSON.stringify(body)).toBe(400);
    }
    expect((await post(h, `/api/jobs/${id}/fail`, { token: 1 })).status).toBe(400);
    expect((await post(h, `/api/jobs/${id}/fail`, { token: 1, error: 3 })).status).toBe(400);
  });

  it("rejects an invalid id in the path", async () => {
    const h = await startHarness();
    const reply = await post(h, "/api/jobs/zero/ack", { token: 1 });
    expect(reply.status).toBe(400);
  });
});

describe("GET /api/stats", () => {
  it("summarizes jobs by state", async () => {
    const h = await startHarness();
    await enqueueOne(h);
    await enqueueOne(h);
    const reply = await get(h, "/api/stats");
    expect(reply.status).toBe(200);
    expect(fields(reply.body).byState).toEqual({
      queued: 2,
      running: 0,
      succeeded: 0,
      dead: 0,
    });
    expect(fields(reply.body).stuck).toBe(0);
    expect(fields(reply.body).reclaimed).toBe(0);
  });
});

describe("dead-letter queue", () => {
  /** Enqueues one job with a single attempt and fails it, leaving it dead. */
  async function killOne(h: Harness): Promise<number> {
    const id = idOf(
      (await post(h, "/api/jobs", { queue: "emails", payload: 0, maxAttempts: 1 })).body,
    );
    await post(h, "/api/jobs/claim", { queue: "emails", owner: "w1" });
    await post(h, `/api/jobs/${id}/fail`, { token: 1, error: "boom" });
    return id;
  }

  it("lists dead jobs, filtered by queue and limited", async () => {
    const h = await startHarness();
    expect(listOf((await get(h, "/api/dead")).body)).toEqual([]);
    const id = await killOne(h);
    const all = await get(h, "/api/dead");
    expect(listOf(all.body)).toHaveLength(1);
    expect(listOf(all.body)[0]).toMatchObject({ id });
    expect(listOf((await get(h, "/api/dead?queue=other")).body)).toEqual([]);
    expect(listOf((await get(h, "/api/dead?queue=emails&limit=1")).body)).toHaveLength(1);
  });

  it("rejects a malformed or out-of-range limit and an invalid queue", async () => {
    const h = await startHarness();
    expect((await get(h, "/api/dead?limit=abc")).status).toBe(400);
    expect((await get(h, "/api/dead?limit=-1")).status).toBe(400);
    expect((await get(h, "/api/dead?limit=0")).status).toBe(400);
    expect((await get(h, "/api/dead?limit=201")).status).toBe(400);
    expect((await get(h, "/api/dead?queue=BAD")).status).toBe(400);
  });

  it("retries a dead job and answers 404 or 409 when that is not possible", async () => {
    const h = await startHarness();
    const id = await killOne(h);
    const retried = await post(h, `/api/dead/${id}/retry`, {});
    expect(retried.status).toBe(200);
    expect(fields(retried.body).retried).toBe(true);
    expect(jobOf((await get(h, `/api/jobs/${id}`)).body)).toMatchObject({
      state: "queued",
    });

    expect((await post(h, `/api/dead/${id}/retry`, {})).status).toBe(409);
    expect((await post(h, "/api/dead/999/retry", {})).status).toBe(404);
  });
});

describe("routing", () => {
  it("answers 404 for unknown paths and 405 with Allow for wrong methods", async () => {
    const h = await startHarness();
    const missing = await get(h, "/api/nothing");
    expect(missing.status).toBe(404);
    expect(fields(missing.body).error).toBe("not_found");

    const wrong = await call(h, "GET", "/api/jobs");
    expect(wrong.status).toBe(405);
    expect(wrong.headers.get("allow")).toBe("POST");
  });

  it("serves JSON with the right content type and no-store caching", async () => {
    const h = await startHarness();
    const reply = await get(h, "/api/stats");
    expect(reply.headers.get("content-type")).toBe("application/json; charset=utf-8");
    expect(reply.headers.get("cache-control")).toBe("no-store");
    expect(reply.headers.get("x-content-type-options")).toBe("nosniff");
  });

  it("never answers 500 to arbitrary JSON bodies or path segments", async () => {
    const h = await startHarness();
    await fc.assert(
      fc.asyncProperty(fc.jsonValue(), async (value) => {
        const reply = await post(h, "/api/jobs", value);
        expect(reply.status).not.toBe(500);
      }),
      { numRuns: 60 },
    );
    await fc.assert(
      fc.asyncProperty(fc.string(), async (segment) => {
        const reply = await get(h, `/api/jobs/${encodeURIComponent(segment)}`);
        expect(reply.status).not.toBe(500);
      }),
      { numRuns: 60 },
    );
  });
});

describe("malformed request targets", () => {
  it.each(["//[", "http://[", "//[x/api/stats"])(
    "answers 400 bad_request to %j without reporting an error",
    async (target) => {
      const db = openDatabase(":memory:");
      const seen: unknown[] = [];
      const server: Server = createHttpServer(createRouter(new Queue(db)), {
        onError: (error) => {
          seen.push(error);
        },
      });
      await new Promise<void>((resolve) => {
        server.listen(0, "127.0.0.1", resolve);
      });
      try {
        const reply = await rawGet(addressOf(server).port, target);
        expect(reply.status).toBe(400);
        expect(JSON.parse(reply.text)).toEqual({
          error: "bad_request",
          message: "request target is malformed",
        });
        expect(seen).toHaveLength(0);
      } finally {
        server.closeAllConnections();
        await new Promise<void>((resolve) => {
          server.close(() => {
            resolve();
          });
        });
        db.close();
      }
    },
  );

  it("still answers well-formed raw targets", async () => {
    const h = await startHarness();
    const reply = await rawGet(addressOf(h.server).port, "/api/stats");
    expect(reply.status).toBe(200);
    expect(JSON.parse(reply.text)).toHaveProperty("byState");
  });
});
