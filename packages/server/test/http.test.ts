import { request, type IncomingMessage, type Server, type ServerResponse } from "node:http";

import { afterEach, describe, expect, it } from "vitest";
import fc from "fast-check";

import { openDatabase, Queue } from "@jobflow/core";

import { readListenConfig } from "../src/config.js";
import {
  createHttpServer,
  HEADERS_TIMEOUT_MS,
  KEEP_ALIVE_TIMEOUT_MS,
  MAX_BODY_BYTES,
  MAX_CONNECTIONS,
  REQUEST_TIMEOUT_MS,
  readJsonBody,
  sendJson,
  type RequestHandler,
} from "../src/http.js";
import { createRouter } from "../src/routes.js";
import { addressOf, call, closeHarnesses, startHarness } from "./support/harness.js";

const servers: Server[] = [];

afterEach(async () => {
  await closeHarnesses();
  for (const server of servers.splice(0)) {
    server.closeAllConnections();
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  }
});

/** Starts a server around a handler and returns its base URL. */
async function listen(handler: RequestHandler, host = "127.0.0.1"): Promise<{ server: Server; url: string }> {
  const server = createHttpServer(handler);
  servers.push(server);
  await new Promise<void>((resolve) => {
    server.listen(0, host, resolve);
  });
  return { server, url: `http://${host}:${addressOf(server).port}` };
}

/** Echoes the parsed body back, after checking it with {@link readJsonBody}. */
const echo: RequestHandler = async (req, res) => {
  sendJson(res, 200, { value: await readJsonBody(req) });
};

/**
 * POSTs chunks with chunked transfer encoding, so that no `Content-Length`
 * header reveals the size up front. Resolves with the response; a connection
 * reset after the response has arrived is not an error.
 */
function postChunked(url: string, chunks: Buffer[]): Promise<{ status: number; text: string }> {
  return new Promise((resolve, reject) => {
    const target = new URL(url);
    let answered = false;
    const req = request(
      {
        host: target.hostname,
        port: target.port,
        method: "POST",
        path: "/",
        headers: { "content-type": "application/json", "transfer-encoding": "chunked" },
      },
      (res: IncomingMessage) => {
        answered = true;
        const parts: Buffer[] = [];
        res.on("data", (part: Buffer) => parts.push(part));
        res.on("end", () => {
          resolve({ status: res.statusCode ?? 0, text: Buffer.concat(parts).toString("utf8") });
        });
      },
    );
    req.on("error", (error) => {
      if (!answered) {
        reject(error);
      }
    });
    for (const chunk of chunks) {
      req.write(chunk);
    }
    req.end();
  });
}

describe("request body limit", () => {
  it("accepts a body of exactly the limit", async () => {
    const { url } = await listen(echo);
    const padding = "a".repeat(MAX_BODY_BYTES - '{"t":""}'.length);
    const body = `{"t":"${padding}"}`;
    expect(Buffer.byteLength(body)).toBe(MAX_BODY_BYTES);
    const response = await fetch(url, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body,
    });
    expect(response.status).toBe(200);
  });

  it("answers 413 for a body one byte over the limit, judged by Content-Length", async () => {
    const { url } = await listen(echo);
    const body = `{"t":"${"a".repeat(MAX_BODY_BYTES)}"}`;
    const response = await fetch(url, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body,
    });
    expect(response.status).toBe(413);
    expect(response.headers.get("connection")).toBe("close");
    expect(await response.json()).toMatchObject({ error: "payload_too_large" });
  });

  it("answers 413 for a streamed body that grows past the limit", async () => {
    const { url } = await listen(echo);
    const chunk = Buffer.alloc(16 * 1024, 0x61);
    const result = await postChunked(url, Array.from({ length: 6 }, () => chunk));
    expect(result.status).toBe(413);
    expect(JSON.parse(result.text)).toMatchObject({ error: "payload_too_large" });
  });

  it("answers 413 with the same status for a large body sent to the real API", async () => {
    const h = await startHarness();
    const reply = await call(h, "POST", "/api/jobs", {
      raw: `{"queue":"emails","payload":"${"x".repeat(MAX_BODY_BYTES)}"}`,
    });
    expect(reply.status).toBe(413);
  });
});

describe("JSON parsing and content type", () => {
  it("answers 400 for invalid JSON and for an empty body", async () => {
    const { url } = await listen(echo);
    for (const body of ["{", "not json", ""]) {
      const response = await fetch(url, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body,
      });
      expect(response.status, body).toBe(400);
      expect(await response.json()).toMatchObject({ error: "invalid_json" });
    }
  });

  it("answers 415 unless the content type is application/json", async () => {
    const { url } = await listen(echo);
    for (const contentType of ["text/plain", "application/x-www-form-urlencoded", undefined]) {
      const response = await fetch(url, {
        method: "POST",
        headers: contentType === undefined ? {} : { "content-type": contentType },
        body: "{}",
      });
      expect(response.status, String(contentType)).toBe(415);
    }
  });

  it("accepts a media type with parameters and any letter case", async () => {
    const { url } = await listen(echo);
    const response = await fetch(url, {
      method: "POST",
      headers: { "content-type": "Application/JSON; charset=utf-8" },
      body: '{"a":1}',
    });
    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({ value: { a: 1 } });
  });

  it("round-trips any string through sendJson without changing it", async () => {
    const { url } = await listen(async (_req, res) => {
      sendJson(res, 200, { text: "<script> \u0000\"</script>" });
    });
    await fc.assert(
      fc.asyncProperty(fc.string({ maxLength: 40 }), async (text) => {
        const { url: other } = await listen(async (_req, res) => {
          sendJson(res, 200, { text });
        });
        const response = await fetch(other);
        expect(response.headers.get("content-type")).toBe("application/json; charset=utf-8");
        expect(await response.json()).toEqual({ text });
      }),
      { numRuns: 30 },
    );
    expect(url).toMatch(/^http:/);
  });
});

describe("unexpected failures", () => {
  it("answers 500 with a fixed body and reports the error to the hook", async () => {
    const db = openDatabase(":memory:");
    const queue = new Queue(db);
    const seen: unknown[] = [];
    const server = createHttpServer(createRouter(queue), {
      onError: (error) => {
        seen.push(error);
      },
    });
    servers.push(server);
    await new Promise<void>((resolve) => {
      server.listen(0, "127.0.0.1", resolve);
    });
    db.close();

    const response = await fetch(`http://127.0.0.1:${addressOf(server).port}/api/stats`);
    const text = await response.text();
    expect(response.status).toBe(500);
    expect(JSON.parse(text)).toEqual({ error: "internal_error", message: "internal server error" });
    expect(text).not.toMatch(/at |Error|\.ts|\.js/);
    expect(seen).toHaveLength(1);
  });
});

describe("server configuration", () => {
  it("sets request, header and keep-alive timeouts and the connection limit", async () => {
    const { server } = await listen(echo);
    expect(server.requestTimeout).toBe(REQUEST_TIMEOUT_MS);
    expect(server.headersTimeout).toBe(HEADERS_TIMEOUT_MS);
    expect(server.keepAliveTimeout).toBe(KEEP_ALIVE_TIMEOUT_MS);
    expect(server.maxConnections).toBe(MAX_CONNECTIONS);
    expect(REQUEST_TIMEOUT_MS).toBeGreaterThan(HEADERS_TIMEOUT_MS);
  });

  it("binds to 127.0.0.1 by default", async () => {
    const host = readListenConfig({}).host;
    const { server } = await listen(echo, host);
    expect(addressOf(server).address).toBe("127.0.0.1");
  });

  it("closes cleanly: the port stops accepting connections after close", async () => {
    const server = createHttpServer(echo);
    await new Promise<void>((resolve) => {
      server.listen(0, "127.0.0.1", resolve);
    });
    const { port } = addressOf(server);
    await new Promise<void>((resolve, reject) => {
      server.close((error) => (error === undefined ? resolve() : reject(error)));
    });
    await expect(fetch(`http://127.0.0.1:${port}/`)).rejects.toThrow();
  });
});

describe("response helpers", () => {
  it("lets the caller override a default header", async () => {
    const { url } = await listen(async (_req, res: ServerResponse) => {
      sendJson(res, 201, { ok: true }, { "cache-control": "max-age=60" });
    });
    const response = await fetch(url);
    expect(response.status).toBe(201);
    expect(response.headers.get("cache-control")).toBe("max-age=60");
  });

  it("reads a body that is exactly the limit given to readJsonBody", async () => {
    const limit = 32;
    const { url } = await listen(async (req, res) => {
      sendJson(res, 200, { value: await readJsonBody(req, limit) });
    });
    const body = JSON.stringify({ s: "x".repeat(limit - 8) });
    expect(Buffer.byteLength(body)).toBe(limit);
    const ok = await fetch(url, { method: "POST", headers: { "content-type": "application/json" }, body });
    expect(ok.status).toBe(200);
    const tooLong = await fetch(url, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ s: "x".repeat(limit) }),
    });
    expect(tooLong.status).toBe(413);
  });
});
