import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import fc from "fast-check";
import { afterEach, describe, expect, it } from "vitest";

import { migrate, openDatabase, SCHEMA_VERSION } from "../src/index.js";

const opened: DatabaseSync[] = [];
const tempDirs: string[] = [];

function open(file = ":memory:"): DatabaseSync {
  const db = openDatabase(file);
  opened.push(db);
  return db;
}

function makeTempFile(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "jobflow-schema-"));
  tempDirs.push(dir);
  return path.join(dir, "jobs.db");
}

afterEach(() => {
  for (const db of opened.splice(0)) {
    db.close();
  }
  for (const dir of tempDirs.splice(0)) {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

const INSERT_JOB =
  "INSERT INTO jobs (queue, payload, state, max_attempts, run_at, idempotency_key, created_at, updated_at) VALUES (?, '{}', ?, 5, 0, ?, 0, 0)";

function insertJob(db: DatabaseSync, queue: string, state = "queued", key: string | null = null): void {
  db.prepare(INSERT_JOB).run(queue, state, key);
}

function columnNames(db: DatabaseSync, sql: string): string[] {
  return db.prepare(sql).all().map((row) => String(row.name));
}

function tableNames(db: DatabaseSync): string[] {
  return columnNames(db, "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name");
}

function indexNames(db: DatabaseSync, table: string): string[] {
  return columnNames(db, `PRAGMA index_list(${table})`);
}

describe("openDatabase", () => {
  it("creates the tables of the design", () => {
    const db = open();
    expect(tableNames(db)).toEqual(["job_events", "jobs", "schema_version"]);
  });

  it("creates the jobs columns in the design order", () => {
    const db = open();
    expect(columnNames(db, "PRAGMA table_info(jobs)")).toEqual([
      "id",
      "queue",
      "payload",
      "priority",
      "state",
      "attempts",
      "max_attempts",
      "run_at",
      "lease_owner",
      "lease_token",
      "lease_expires_at",
      "idempotency_key",
      "last_error",
      "created_at",
      "updated_at",
      "finished_at",
    ]);
  });

  it("creates the job_events columns in the design order", () => {
    const db = open();
    expect(columnNames(db, "PRAGMA table_info(job_events)")).toEqual([
      "id",
      "job_id",
      "type",
      "worker",
      "token",
      "at",
      "detail",
    ]);
  });

  it("creates the three indexes of the design with their columns", () => {
    const db = open();
    expect(indexNames(db, "jobs").sort()).toEqual(["jobs_claim", "jobs_idem", "jobs_lease"]);

    const idem = db.prepare("PRAGMA index_list(jobs)").all().find((row) => row.name === "jobs_idem");
    expect(idem?.unique).toBe(1);
    expect(idem?.partial).toBe(1);
    expect(columnNames(db, "PRAGMA index_info(jobs_idem)")).toEqual(["queue", "idempotency_key"]);

    expect(columnNames(db, "PRAGMA index_info(jobs_lease)")).toEqual(["state", "lease_expires_at"]);

    const claim = db
      .prepare("PRAGMA index_xinfo(jobs_claim)")
      .all()
      .filter((row) => row.key === 1)
      .map((row) => ({ name: String(row.name), desc: Number(row.desc) }));
    expect(claim).toEqual([
      { name: "queue", desc: 0 },
      { name: "state", desc: 0 },
      { name: "priority", desc: 1 },
      { name: "run_at", desc: 0 },
      { name: "id", desc: 0 },
    ]);
  });

  it("records the expected schema version exactly once", () => {
    const db = open();
    expect(SCHEMA_VERSION).toBe(1);
    const versions = db.prepare("SELECT version FROM schema_version").all().map((row) => row.version);
    expect(versions).toEqual([SCHEMA_VERSION]);
  });

  it("applies pragmas: busy timeout, foreign keys and in-memory journal", () => {
    const db = open();
    expect(db.prepare("PRAGMA busy_timeout").get()?.timeout).toBe(5000);
    expect(db.prepare("PRAGMA foreign_keys").get()?.foreign_keys).toBe(1);
    expect(db.prepare("PRAGMA journal_mode").get()?.journal_mode).toBe("memory");
  });

  it("opens independent in-memory databases", () => {
    const first = open();
    const second = open();
    insertJob(first, "emails");
    const count = (db: DatabaseSync) => db.prepare("SELECT COUNT(*) AS n FROM jobs").get()?.n;
    expect(count(first)).toBe(1);
    expect(count(second)).toBe(0);
  });
});

describe("migrate", () => {
  it("runs twice on the same database without failing", () => {
    const db = open();
    expect(() => migrate(db)).not.toThrow();
    expect(() => migrate(db)).not.toThrow();
    expect(tableNames(db)).toEqual(["job_events", "jobs", "schema_version"]);
    const versions = db.prepare("SELECT version FROM schema_version").all().map((row) => row.version);
    expect(versions).toEqual([SCHEMA_VERSION]);
  });

  it("keeps existing rows when the schema is migrated again", () => {
    const db = open();
    insertJob(db, "emails");
    migrate(db);
    expect(db.prepare("SELECT COUNT(*) AS n FROM jobs").get()?.n).toBe(1);
  });

  it("rejects a database written by a newer schema version", () => {
    const db = open();
    db.exec(`INSERT INTO schema_version (version) VALUES (${SCHEMA_VERSION + 1})`);
    expect(() => migrate(db)).toThrow(/newer than supported version/);
  });

  it("rolls back a failed migration and leaves the connection usable", () => {
    const db = new DatabaseSync(":memory:");
    opened.push(db);
    db.exec("CREATE TABLE job_events (id INTEGER PRIMARY KEY)");

    expect(() => migrate(db)).toThrow(/already exists/);
    expect(tableNames(db)).toEqual(["job_events"]);
    expect(db.isTransaction).toBe(false);
    expect(() => db.exec("CREATE TABLE probe (x INTEGER)")).not.toThrow();
  });
});

describe("jobs table constraints", () => {
  it.each(["queued", "running", "succeeded", "dead"])("accepts state %s", (state) => {
    const db = open();
    expect(() => insertJob(db, "emails", state)).not.toThrow();
  });

  it.each(["", "QUEUED", "done", "queued ", "null"])("rejects invalid state %j", (state) => {
    const db = open();
    expect(() => insertJob(db, "emails", state)).toThrow(/CHECK constraint failed/);
  });

  it("rejects a second job with the same key in the same queue", () => {
    const db = open();
    insertJob(db, "emails", "queued", "order-1");
    expect(() => insertJob(db, "emails", "queued", "order-1")).toThrow(/UNIQUE constraint failed/);
  });

  it("rejects a duplicate key even after the first job has finished", () => {
    const db = open();
    insertJob(db, "emails", "succeeded", "order-1");
    expect(() => insertJob(db, "emails", "queued", "order-1")).toThrow(/UNIQUE constraint failed/);
  });

  it("allows the same key in different queues", () => {
    const db = open();
    insertJob(db, "emails", "queued", "order-1");
    expect(() => insertJob(db, "invoices", "queued", "order-1")).not.toThrow();
  });

  it("allows many jobs without a key in the same queue", () => {
    const db = open();
    insertJob(db, "emails");
    insertJob(db, "emails");
    insertJob(db, "emails", "dead");
    expect(db.prepare("SELECT COUNT(*) AS n FROM jobs WHERE queue = 'emails'").get()?.n).toBe(3);
  });

  it("rejects duplicate keys for any key string", () => {
    fc.assert(
      fc.property(fc.string({ maxLength: 128 }), (key) => {
        const db = openDatabase(":memory:");
        try {
          insertJob(db, "q", "queued", key);
          expect(() => insertJob(db, "q", "queued", key)).toThrow(/UNIQUE constraint failed/);
        } finally {
          db.close();
        }
      }),
      { numRuns: 50 },
    );
  });

  it("rejects job events that reference a missing job", () => {
    const db = open();
    expect(() =>
      db.exec("INSERT INTO job_events (job_id, type, at) VALUES (999, 'enqueued', 0)"),
    ).toThrow(/FOREIGN KEY constraint failed/);
  });
});

describe("file databases", () => {
  it("uses WAL journal mode and keeps data visible to a second connection", () => {
    const file = makeTempFile();
    const first = open(file);
    expect(first.prepare("PRAGMA journal_mode").get()?.journal_mode).toBe("wal");

    insertJob(first, "emails", "queued", "shared");

    const second = open(file);
    expect(second.prepare("PRAGMA journal_mode").get()?.journal_mode).toBe("wal");
    expect(second.prepare("SELECT COUNT(*) AS n FROM jobs").get()?.n).toBe(1);
    expect(second.prepare("SELECT version FROM schema_version").all()).toHaveLength(1);
    expect(() => insertJob(second, "emails", "queued", "shared")).toThrow(/UNIQUE constraint failed/);
  });

  it("creates the database file on disk", () => {
    const file = makeTempFile();
    open(file);
    expect(fs.existsSync(file)).toBe(true);
  });
});
