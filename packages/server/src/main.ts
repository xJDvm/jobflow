/**
 * Process entry point: opens the job database, serves the API and shuts down
 * cleanly on SIGINT or SIGTERM.
 *
 * Environment: `HOST` (default 127.0.0.1), `PORT` (default 8787). The database
 * lives at `./data/jobflow.db`, relative to the working directory.
 */
import { mkdirSync } from "node:fs";
import { dirname } from "node:path";

import { openDatabase, Queue } from "@jobflow/core";

import { readListenConfig, type ListenConfig } from "./config.js";
import { createHttpServer } from "./http.js";
import { createRouter } from "./routes.js";

const DB_PATH = "./data/jobflow.db";

function loadConfig(): ListenConfig {
  try {
    return readListenConfig(process.env);
  } catch (error) {
    console.error(error instanceof Error ? error.message : "invalid configuration");
    process.exit(1);
  }
}

function start(): void {
  const config = loadConfig();
  mkdirSync(dirname(DB_PATH), { recursive: true });
  const db = openDatabase(DB_PATH);
  const queue = new Queue(db);
  const server = createHttpServer(createRouter(queue), {
    onError: (error) => {
      console.error(
        "request failed:",
        error instanceof Error ? error.name : "unknown error",
      );
    },
  });

  const shutdown = (): void => {
    server.close(() => {
      db.close();
    });
    server.closeIdleConnections();
  };
  process.once("SIGINT", shutdown);
  process.once("SIGTERM", shutdown);

  server.listen(config.port, config.host, () => {
    console.log(`jobflow API listening on http://${config.host}:${config.port}`);
  });
}

start();
