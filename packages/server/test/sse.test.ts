import { afterEach, describe, expect, it } from "vitest";

import { KEEPALIVE_INTERVAL_MS, MAX_SSE_CLIENTS, SSE_RETRY_MS } from "../src/sse.js";

import { closeServices, startService } from "./support/service.js";
import { statsEvents, StreamReader, waitUntil } from "./support/stream.js";

afterEach(closeServices);

/** Opens `GET /api/events` and returns the response with a reader on its body. */
async function openEvents(baseUrl: string): Promise<{ response: Response; reader: StreamReader }> {
  const response = await fetch(`${baseUrl}/api/events`);
  if (response.body === null) {
    throw new Error("event stream has no body");
  }
  return { response, reader: new StreamReader(response.body) };
}

describe("GET /api/events", () => {
  it("answers with an event stream and sends a stats event at once", async () => {
    const service = await startService();
    const { response, reader } = await openEvents(service.baseUrl);
    expect(response.status).toBe(200);
    expect(response.headers.get("content-type")).toBe("text/event-stream; charset=utf-8");
    expect(response.headers.get("cache-control")).toBe("no-store");
    expect(response.headers.get("x-content-type-options")).toBe("nosniff");

    const text = await reader.until((received) => received.includes("event: stats\n"));
    const [event] = statsEvents(text);
    expect(event?.at).toBe(service.time.now());
    expect(event?.workers).toEqual([
      { id: 1, owner: "demo-1", state: "running" },
      { id: 2, owner: "demo-2", state: "running" },
    ]);
    expect(event?.queue.byState).toHaveProperty("queued");
    await reader.cancel();
  });

  it("starts with retry: 2000", async () => {
    const service = await startService({ demo: false });
    const { reader } = await openEvents(service.baseUrl);
    const text = await reader.until((received) => received.includes("event: stats\n"));
    expect(SSE_RETRY_MS).toBe(2_000);
    expect(text.startsWith("retry: 2000\n\n")).toBe(true);
    await reader.cancel();
  });

  it("sends one stats event per simulated second", async () => {
    const service = await startService({ demo: false });
    const { reader } = await openEvents(service.baseUrl);
    const first = service.time.now();
    await reader.until((received) => statsEvents(received).length >= 1);
    await service.time.advance(1_000);
    await reader.until((received) => statsEvents(received).length >= 2);
    await service.time.advance(1_000);
    await reader.until((received) => statsEvents(received).length >= 3);
    const events = statsEvents(reader.text);
    expect(events.slice(0, 3).map((event) => event.at)).toEqual([
      first,
      first + 1_000,
      first + 2_000,
    ]);
    await reader.cancel();
  });

  it("sends a keepalive comment every 15 seconds", async () => {
    const service = await startService({ demo: false });
    const { reader } = await openEvents(service.baseUrl);
    const connectedAt = service.time.now();
    await reader.until((received) => received.includes("event: stats\n"));

    await service.time.advance(KEEPALIVE_INTERVAL_MS - 1_000);
    await reader.until((received) =>
      statsEvents(received).some((event) => event.at === connectedAt + KEEPALIVE_INTERVAL_MS - 1_000),
    );
    expect(reader.text).not.toContain(": ping");

    await service.time.advance(1_000);
    await reader.until((received) => received.includes(": ping\n\n"));
    await reader.cancel();
  });

  it("reports throughput and latency from the completed demo jobs", async () => {
    const service = await startService();
    await service.time.advance(3_000);
    const { reader } = await openEvents(service.baseUrl);
    const text = await reader.until((received) => received.includes("event: stats\n"));
    const [event] = statsEvents(text);
    expect(event?.throughputPerSec).toBeGreaterThan(0);
    expect(event?.latencyMs.p50).not.toBeNull();
    await reader.cancel();
  });

  it("serves at most 32 clients and answers the 33rd with 503", async () => {
    const service = await startService({ demo: false });
    expect(MAX_SSE_CLIENTS).toBe(32);
    const streams: { response: Response; reader: StreamReader }[] = [];
    for (let i = 0; i < MAX_SSE_CLIENTS; i += 1) {
      const opened = await openEvents(service.baseUrl);
      expect(opened.response.status).toBe(200);
      streams.push(opened);
    }
    expect(service.events.clientCount).toBe(MAX_SSE_CLIENTS);

    const refused = await fetch(`${service.baseUrl}/api/events`);
    expect(refused.status).toBe(503);
    expect(refused.headers.get("content-type")).toBe("application/json; charset=utf-8");
    expect(await refused.json()).toMatchObject({ error: "too_many_clients" });

    for (const { reader } of streams) {
      await reader.cancel();
    }
    await waitUntil(() => service.events.clientCount === 0);
    const again = await openEvents(service.baseUrl);
    expect(again.response.status).toBe(200);
    await again.reader.cancel();
  });

  it("runs its timers only while a client is connected", async () => {
    const service = await startService({ demo: false });
    expect(service.time.pendingCount()).toBe(0);
    const { reader } = await openEvents(service.baseUrl);
    expect(service.time.pendingCount()).toBeGreaterThan(0);
    await reader.cancel();
    await waitUntil(() => service.events.clientCount === 0);
    expect(service.time.pendingCount()).toBe(0);
  });

  it("ends every stream, cancels the timers and refuses new clients on close", async () => {
    const service = await startService({ demo: false });
    const { reader } = await openEvents(service.baseUrl);
    await reader.until((received) => received.includes("event: stats\n"));

    service.events.close();
    await reader.untilEnd();
    expect(service.time.pendingCount()).toBe(0);
    expect(service.events.clientCount).toBe(0);

    const refused = await fetch(`${service.baseUrl}/api/events`);
    expect(refused.status).toBe(503);
    expect(await refused.json()).toMatchObject({ error: "shutting_down" });
  });
});
