import { afterEach, describe, expect, it } from "vitest";

import { closeServices, startService } from "./support/service.js";

afterEach(closeServices);

/** Sends a bodiless request and returns the status, the `allow` header and the parsed body. */
async function send(
  baseUrl: string,
  method: string,
  path: string,
): Promise<{ status: number; allow: string | null; body: Record<string, unknown> }> {
  const response = await fetch(new URL(path, baseUrl), { method });
  const text = await response.text();
  return {
    status: response.status,
    allow: response.headers.get("allow"),
    body: text === "" ? {} : (JSON.parse(text) as Record<string, unknown>),
  };
}

describe("POST /api/workers/:id/kill and restart", () => {
  it("kills and restarts a demo worker", async () => {
    const service = await startService();
    const killed = await send(service.baseUrl, "POST", "/api/workers/1/kill");
    expect(killed.status).toBe(200);
    expect(killed.body).toEqual({ worker: { id: 1, owner: "demo-1", state: "dead" } });

    const restarted = await send(service.baseUrl, "POST", "/api/workers/1/restart");
    expect(restarted.status).toBe(200);
    expect(restarted.body).toEqual({ worker: { id: 1, owner: "demo-1", state: "running" } });
  });

  it("answers 409 when the worker is already in the requested state", async () => {
    const service = await startService();
    expect((await send(service.baseUrl, "POST", "/api/workers/2/restart")).status).toBe(409);
    await send(service.baseUrl, "POST", "/api/workers/2/kill");
    const again = await send(service.baseUrl, "POST", "/api/workers/2/kill");
    expect(again.status).toBe(409);
    expect(again.body).toMatchObject({ error: "worker_state_conflict" });
  });

  it("answers 404 for a worker the demo does not run", async () => {
    const service = await startService({ pool: { workers: 2 } });
    const reply = await send(service.baseUrl, "POST", "/api/workers/3/kill");
    expect(reply.status).toBe(404);
    expect(reply.body).toMatchObject({ error: "unknown_worker" });
  });

  it.each(["0", "01", "abc", "1000", "1.5", "-1"])("rejects the worker id %j with 400", async (id) => {
    const service = await startService();
    const reply = await send(service.baseUrl, "POST", `/api/workers/${id}/kill`);
    expect(reply.status).toBe(400);
    expect(reply.body).toMatchObject({ error: "invalid_id" });
  });

  it("answers 405 with an allow header for GET", async () => {
    const service = await startService();
    const reply = await send(service.baseUrl, "GET", "/api/workers/1/kill");
    expect(reply.status).toBe(405);
    expect(reply.allow).toBe("POST");
  });

  it("has no routes when the demo is off", async () => {
    const service = await startService({ demo: false });
    expect((await send(service.baseUrl, "POST", "/api/workers/1/kill")).status).toBe(404);
  });
});

describe("GET /api/events routing", () => {
  it("answers 405 with an allow header for POST", async () => {
    const service = await startService();
    const reply = await send(service.baseUrl, "POST", "/api/events");
    expect(reply.status).toBe(405);
    expect(reply.allow).toBe("GET");
  });
});
