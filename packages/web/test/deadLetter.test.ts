import { describe, expect, it } from "vitest";
import fc from "fast-check";

import {
  MAX_DEAD_JOBS,
  MAX_DEAD_RESPONSE_LENGTH,
  MAX_LAST_ERROR_LENGTH,
  MAX_QUEUE_NAME_LENGTH,
  parseDeadJobs,
  parseRetryAck,
} from "../src/model";
import type { DeadJob } from "../src/types";

const VALID_JOB: DeadJob = {
  id: 3,
  queue: "emails",
  attempts: 5,
  maxAttempts: 5,
  lastError: "smtp timeout",
  finishedAt: 1_700_000_000_000,
};

/** Wire form of a job: the server sends the whole job, payload included. */
function wire(job: object): object {
  return { ...job, payload: { big: "value" }, state: "dead", leaseOwner: null };
}

const idArb = fc.integer({ min: 1, max: Number.MAX_SAFE_INTEGER });
const queueArb = fc.stringMatching(/^[a-z0-9_-]{1,64}$/);
const errorArb = fc.option(fc.stringMatching(/^[ -~]{0,1024}$/), { nil: null });
const finishedArb = fc.option(fc.integer({ min: 0, max: Number.MAX_SAFE_INTEGER }), {
  nil: null,
});
const jobArb: fc.Arbitrary<DeadJob> = fc.record({
  id: idArb,
  queue: queueArb,
  attempts: fc.nat({ max: 1000 }),
  maxAttempts: fc.nat({ max: 1000 }),
  lastError: errorArb,
  finishedAt: finishedArb,
});

describe("parseDeadJobs", () => {
  it("returns the jobs of a valid body and drops the payload and unknown fields", () => {
    const body = JSON.stringify({ jobs: [wire(VALID_JOB)], extra: true });
    expect(parseDeadJobs(body)).toEqual([VALID_JOB]);
  });

  it("accepts an empty list", () => {
    expect(parseDeadJobs('{"jobs":[]}')).toEqual([]);
  });

  it("round-trips any list of valid jobs", () => {
    fc.assert(
      fc.property(fc.array(jobArb, { maxLength: 20 }), (jobs) => {
        const text = JSON.stringify({ jobs: jobs.map((job) => wire(job)) });
        expect(parseDeadJobs(text)).toEqual(jobs);
      }),
    );
  });

  it("accepts the limits of each field", () => {
    const edge: DeadJob = {
      id: 1,
      queue: "q".repeat(MAX_QUEUE_NAME_LENGTH),
      attempts: 0,
      maxAttempts: 0,
      lastError: "e".repeat(MAX_LAST_ERROR_LENGTH),
      finishedAt: null,
    };
    expect(parseDeadJobs(JSON.stringify({ jobs: [edge] }))).toEqual([edge]);
  });

  it("accepts the maximum number of jobs and rejects one more", () => {
    const full = Array.from({ length: MAX_DEAD_JOBS }, () => VALID_JOB);
    expect(parseDeadJobs(JSON.stringify({ jobs: full }))).toHaveLength(MAX_DEAD_JOBS);
    const over = [...full, VALID_JOB];
    expect(parseDeadJobs(JSON.stringify({ jobs: over }))).toBeNull();
  });

  it("rejects bodies that are not an object with a jobs array", () => {
    const bodies = [
      "",
      "not json",
      "null",
      "[]",
      "42",
      '"jobs"',
      "{}",
      '{"jobs":null}',
      '{"jobs":{}}',
      '{"jobs":"abc"}',
      '{"items":[]}',
    ];
    for (const body of bodies) {
      expect(parseDeadJobs(body), body).toBeNull();
    }
  });

  it("rejects a body longer than the size limit even when it is valid JSON", () => {
    const pad = "x".repeat(MAX_DEAD_RESPONSE_LENGTH);
    expect(parseDeadJobs(`{"jobs":[],"pad":"${pad}"}`)).toBeNull();
  });

  it("rejects a job that breaks any field rule", () => {
    const broken: Record<string, unknown>[] = [
      { id: 0 },
      { id: -1 },
      { id: 1.5 },
      { id: "3" },
      { id: null },
      { id: Number.MAX_SAFE_INTEGER + 1 },
      { queue: "" },
      { queue: 7 },
      { queue: "q".repeat(MAX_QUEUE_NAME_LENGTH + 1) },
      { attempts: -1 },
      { attempts: "5" },
      { attempts: 1.2 },
      { maxAttempts: null },
      { maxAttempts: Number.MAX_SAFE_INTEGER + 1 },
      { lastError: 5 },
      { lastError: "e".repeat(MAX_LAST_ERROR_LENGTH + 1) },
      { finishedAt: -1 },
      { finishedAt: "later" },
    ];
    for (const change of broken) {
      const job = { ...VALID_JOB, ...change };
      expect(parseDeadJobs(JSON.stringify({ jobs: [job] })), JSON.stringify(change)).toBeNull();
    }
  });

  it("rejects a job with a missing field", () => {
    for (const key of Object.keys(VALID_JOB)) {
      const partial = Object.fromEntries(
        Object.entries(VALID_JOB).filter(([name]) => name !== key),
      );
      expect(parseDeadJobs(JSON.stringify({ jobs: [partial] })), key).toBeNull();
    }
  });

  it("rejects the whole list when one entry is not a job", () => {
    const text = JSON.stringify({ jobs: [VALID_JOB, "job", null] });
    expect(parseDeadJobs(text)).toBeNull();
  });

  it("never throws on arbitrary text and returns null or validated jobs", () => {
    fc.assert(
      fc.property(fc.string({ maxLength: 500 }), (text) => {
        const result = parseDeadJobs(text);
        expect(result === null || Array.isArray(result)).toBe(true);
      }),
    );
  });

  it("never throws on arbitrary JSON bodies", () => {
    fc.assert(
      fc.property(fc.jsonValue(), (value) => {
        const result = parseDeadJobs(JSON.stringify({ jobs: value }));
        expect(result === null || result.length <= MAX_DEAD_JOBS).toBe(true);
      }),
    );
  });
});

describe("parseRetryAck", () => {
  it("accepts only an object whose retried field is true", () => {
    expect(parseRetryAck('{"retried":true}')).toBe(true);
    expect(parseRetryAck('{"retried":true,"job":{}}')).toBe(true);
  });

  it("rejects anything else", () => {
    const bodies = [
      "",
      "true",
      "[]",
      "null",
      '{"retried":false}',
      '{"retried":"true"}',
      '{"retried":1}',
      '{"ok":true}',
      "not json",
    ];
    for (const body of bodies) {
      expect(parseRetryAck(body), body).toBe(false);
    }
  });

  it("refuses a body longer than the size limit", () => {
    const pad = "x".repeat(MAX_DEAD_RESPONSE_LENGTH);
    expect(parseRetryAck(`{"retried":true,"pad":"${pad}"}`)).toBe(false);
  });

  it("is true only for JSON objects with retried set to true", () => {
    fc.assert(
      fc.property(fc.jsonValue(), (value) => {
        const expected =
          typeof value === "object" &&
          value !== null &&
          !Array.isArray(value) &&
          (value as Record<string, unknown>).retried === true;
        expect(parseRetryAck(JSON.stringify(value))).toBe(expected);
      }),
    );
  });
});
