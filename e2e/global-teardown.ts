/**
 * Removes the temporary data directory that `playwright.config.ts` created for
 * the API database. Only a directory with the prefix the config uses is removed,
 * so a path set by hand in the environment is never deleted.
 */
import { rmSync } from "node:fs";
import { basename } from "node:path";

const DATA_DIR_PREFIX = "jobflow-e2e-";

/** Deletes the temporary data directory of this run, if it has the expected name. */
export default function globalTeardown(): void {
  const dir = process.env.JOBFLOW_E2E_DIR;
  if (dir !== undefined && basename(dir).startsWith(DATA_DIR_PREFIX)) {
    rmSync(dir, { recursive: true, force: true });
  }
}
