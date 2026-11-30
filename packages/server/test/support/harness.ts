import { mkdtempSync, rmSync } from "node:fs";
import type { Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";

import {
  ManualClock,
  openDatabase,
  Queue,
  type QueueOptions,
} from "@jobflow/core";

import { createHttpServer } from "../../src/http.js";
import { createRouter } from "../../src/routes.js";

/** A running API server with its queue, clock and temporary database. */
export interface Harness {
  readonly baseUrl: string;
  readonly queue: Queue;
  readonly clock: ManualClock;
  readonly server: Server;
}

/** Outcome of an HTTP call: status, headers and the parsed JSON body. */
export interface Reply {
  readonly status: number;
  readonly headers: Headers;
  readonly body: unknown;
}

type Cleanup = () => Promise<void>;
const cleanups: Cleanup[] = [];

/**
 * Starts the API on `127.0.0.1` at an ephemeral port, backed by a database in a
 * fresh temporary directory. The server and the directory are released by
 * {@link closeHarnesses}.
 *
 * @param queueOptions Overrides for the queue; the clock defaults to a
 *   {@link ManualClock} at a fixed instant.
 */
export async function startHarness(
  queueOptions: QueueOptions = {},
): Promise<Harness> {
  const dir = mkdtempSync(join(tmpdir(), "jobflow-server-"));
  const db = openDatabase(join(dir, "jobflow.db"));
  const clock = new ManualClock(1_000_000);
  const queue = new Queue(db, { clock, ...queueOptions });
  const server = createHttpServer(createRouter(queue));
  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", resolve);
  });
  const baseUrl = `http://127.0.0.1:${addressOf(server).port}`;
  cleanups.push(async () => {
    server.closeAllConnections();
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
    db.close();
    rmSync(dir, { recursive: true, force: true });
  });
  return { baseUrl, queue, clock, server };
}

/** Stops every server started by {@link startHarness} and deletes its database. */
export async function closeHarnesses(): Promise<void> {
  for (const cleanup of cleanups.splice(0)) {
    await cleanup();
  }
}

/** Returns the TCP address of a listening server, failing if it is not one. */
export function addressOf(server: Server): AddressInfo {
  const address = server.address();
  if (address === null || typeof address === "string") {
    throw new Error("server is not listening on a TCP port");
  }
  return address;
}

/**
 * Sends one request and parses the JSON body. `raw` is sent verbatim, which lets
 * tests send malformed JSON; `contentType` defaults to `application/json`.
 */
export async function call(
  harness: Harness,
  method: string,
  path: string,
  options: { raw?: string; contentType?: string } = {},
): Promise<Reply> {
  const headers: Record<string, string> = {};
  if (options.raw !== undefined) {
    headers["content-type"] = options.contentType ?? "application/json";
  }
  const response = await fetch(new URL(path, harness.baseUrl), {
    method,
    headers,
    body: options.raw,
  });
  const text = await response.text();
  return {
    status: response.status,
    headers: response.headers,
    body: text === "" ? undefined : (JSON.parse(text) as unknown),
  };
}

/** Sends a value as a JSON `POST` body. */
export function post(harness: Harness, path: string, value: unknown): Promise<Reply> {
  return call(harness, "POST", path, { raw: JSON.stringify(value) });
}

/** Sends a `GET` request. */
export function get(harness: Harness, path: string): Promise<Reply> {
  return call(harness, "GET", path);
}
