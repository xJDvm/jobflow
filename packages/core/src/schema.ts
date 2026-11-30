/*
 * SQLite storage for the queue, built on the `node:sqlite` module.
 *
 * `node:sqlite` is used instead of a native driver so that the core has no
 * compiled dependency (design §6). On some Node 22.x releases the first import
 * of this module prints an `ExperimentalWarning`, because the built-in SQLite
 * binding was still marked experimental when those releases shipped. The
 * warning is expected and is intentionally not silenced here (no
 * `--disable-warning` flag, no `process.removeAllListeners`): it keeps the
 * experimental status of the dependency visible to whoever runs the code.
 */
import { DatabaseSync } from "node:sqlite";

/** Schema version produced by the last migration in {@link MIGRATIONS}. */
export const SCHEMA_VERSION = 1;

/**
 * Ordered migrations. Entry `i` upgrades the schema from version `i` to
 * version `i + 1`, so `MIGRATIONS.length` always equals {@link SCHEMA_VERSION}.
 * Existing entries must never be edited once released; add a new entry instead.
 */
const MIGRATIONS: readonly string[] = [
  `
  CREATE TABLE jobs (
    id              INTEGER PRIMARY KEY,
    queue           TEXT    NOT NULL,
    payload         TEXT    NOT NULL,
    priority        INTEGER NOT NULL DEFAULT 0,
    state           TEXT    NOT NULL CHECK (state IN ('queued','running','succeeded','dead')),
    attempts        INTEGER NOT NULL DEFAULT 0,
    max_attempts    INTEGER NOT NULL,
    run_at          INTEGER NOT NULL,
    lease_owner     TEXT,
    lease_token     INTEGER,
    lease_expires_at INTEGER,
    idempotency_key TEXT,
    last_error      TEXT,
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL,
    finished_at     INTEGER
  );
  CREATE UNIQUE INDEX jobs_idem ON jobs(queue, idempotency_key) WHERE idempotency_key IS NOT NULL;
  CREATE INDEX jobs_claim ON jobs(queue, state, priority DESC, run_at, id);
  CREATE INDEX jobs_lease ON jobs(state, lease_expires_at);
  CREATE TABLE job_events (
    id INTEGER PRIMARY KEY,
    job_id INTEGER NOT NULL REFERENCES jobs(id),
    type TEXT NOT NULL,
    worker TEXT,
    token INTEGER,
    at INTEGER NOT NULL,
    detail TEXT
  );
  `,
];

/**
 * Opens (or creates) a jobflow database and brings its schema up to date.
 *
 * Every connection sets `busy_timeout = 5000` and `foreign_keys = ON`. File
 * databases additionally use `journal_mode = WAL`; `:memory:` databases ignore
 * it. The pragmas are applied before migrations so that concurrent openers wait
 * for each other instead of failing.
 *
 * @param path Filesystem path of the database, or `":memory:"`.
 * @returns An open connection with the schema at {@link SCHEMA_VERSION}.
 * @throws Error if the database was written by a newer schema version, or if a
 *   migration fails (the migration is rolled back and the connection closed).
 */
export function openDatabase(path: string): DatabaseSync {
  const db = new DatabaseSync(path);
  try {
    db.exec("PRAGMA busy_timeout = 5000");
    db.exec("PRAGMA foreign_keys = ON");
    if (path !== ":memory:") {
      db.exec("PRAGMA journal_mode = WAL");
    }
    migrate(db);
    return db;
  } catch (error) {
    db.close();
    throw error;
  }
}

/**
 * Applies every migration newer than the version recorded in `schema_version`.
 *
 * The version is read inside the write transaction (`BEGIN IMMEDIATE`), so two
 * connections migrating the same file cannot apply a migration twice. Calling
 * this on an up-to-date database is a no-op.
 *
 * @param db An open connection.
 * @throws Error if the recorded version is newer than {@link SCHEMA_VERSION}, or
 *   if a migration statement fails. Failed migrations leave no partial changes.
 */
export function migrate(db: DatabaseSync): void {
  db.exec("BEGIN IMMEDIATE");
  try {
    db.exec(
      "CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL PRIMARY KEY)",
    );
    const current = readSchemaVersion(db);
    if (current > SCHEMA_VERSION) {
      throw new Error(
        `database schema version ${current} is newer than supported version ${SCHEMA_VERSION}`,
      );
    }
    const record = db.prepare("INSERT INTO schema_version (version) VALUES (?)");
    for (const [index, sql] of MIGRATIONS.entries()) {
      const version = index + 1;
      if (version <= current) {
        continue;
      }
      db.exec(sql);
      record.run(version);
    }
    db.exec("COMMIT");
  } catch (error) {
    if (db.isTransaction) {
      db.exec("ROLLBACK");
    }
    throw error;
  }
}

function readSchemaVersion(db: DatabaseSync): number {
  const row = db
    .prepare("SELECT COALESCE(MAX(version), 0) AS version FROM schema_version")
    .get();
  const version = row?.version;
  if (typeof version !== "number") {
    throw new Error("schema_version could not be read");
  }
  return version;
}
