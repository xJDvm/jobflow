import { describe, expect, it } from "vitest";
import fc from "fast-check";

import {
  DEFAULT_HOST,
  DEFAULT_PORT,
  parsePort,
  readDemoConfig,
  readListenConfig,
} from "../src/config.js";

describe("readListenConfig", () => {
  it("uses 127.0.0.1 and port 8787 when the variables are unset or empty", () => {
    expect(readListenConfig({})).toEqual({ host: "127.0.0.1", port: 8787 });
    expect(readListenConfig({ HOST: "", PORT: "" })).toEqual({
      host: DEFAULT_HOST,
      port: DEFAULT_PORT,
    });
  });

  it("reads HOST and PORT", () => {
    expect(readListenConfig({ HOST: "0.0.0.0", PORT: "9000" })).toEqual({
      host: "0.0.0.0",
      port: 9000,
    });
    expect(readListenConfig({ HOST: "::1" }).host).toBe("::1");
    expect(readListenConfig({ HOST: "localhost" }).host).toBe("localhost");
  });

  it.each(["not a host", "a/b", "host\n", "x".repeat(256)])(
    "rejects the implausible host %j",
    (host) => {
      expect(() => readListenConfig({ HOST: host })).toThrow(RangeError);
    },
  );
});

describe("parsePort", () => {
  it.each([1, 80, 8787, 65535])("accepts %i", (port) => {
    expect(parsePort(String(port))).toBe(port);
  });

  it.each(["0", "65536", "-1", "1.5", "1e3", "abc", " 80", "80 ", "0x50", "99999", "123456"])(
    "rejects %j with a message that does not echo the value",
    (raw) => {
      let message = "";
      try {
        parsePort(raw);
      } catch (error) {
        message = error instanceof Error ? error.message : "";
      }
      expect(message).toBe("PORT must be an integer from 1 to 65535");
    },
  );

  it("treats undefined and empty as the default", () => {
    expect(parsePort(undefined)).toBe(DEFAULT_PORT);
    expect(parsePort("")).toBe(DEFAULT_PORT);
  });

  it("accepts every port from 1 to 65535 and rejects every other integer", () => {
    fc.assert(
      fc.property(fc.integer({ min: 1, max: 65535 }), (port) => {
        expect(parsePort(String(port))).toBe(port);
      }),
    );
    fc.assert(
      fc.property(
        fc.oneof(
          fc.integer({ min: -1_000_000, max: 0 }),
          fc.integer({ min: 65536, max: 99_999 }),
        ),
        (value) => {
          expect(() => parsePort(String(value))).toThrow(RangeError);
        },
      ),
    );
  });
});

describe("readDemoConfig", () => {
  it("uses 3 workers, seed 1 and a queue limit of 50 when unset", () => {
    expect(readDemoConfig({})).toEqual({ workers: 3, seed: 1, maxQueued: 50 });
    expect(readDemoConfig({ DEMO_WORKERS: "", DEMO_SEED: "", DEMO_MAX_QUEUED: "" })).toEqual({
      workers: 3,
      seed: 1,
      maxQueued: 50,
    });
  });

  it("reads the three variables", () => {
    expect(
      readDemoConfig({ DEMO_WORKERS: "0", DEMO_SEED: "4294967295", DEMO_MAX_QUEUED: "1000" }),
    ).toEqual({ workers: 0, seed: 4294967295, maxQueued: 1000 });
    expect(readDemoConfig({ DEMO_WORKERS: "16" }).workers).toBe(16);
  });

  it.each([
    ["DEMO_WORKERS", "17"],
    ["DEMO_WORKERS", "-1"],
    ["DEMO_WORKERS", "2.5"],
    ["DEMO_SEED", "4294967296"],
    ["DEMO_SEED", "-3"],
    ["DEMO_MAX_QUEUED", "0"],
    ["DEMO_MAX_QUEUED", "1001"],
    ["DEMO_MAX_QUEUED", "ten"],
  ])("rejects %s=%s with a message that names the variable", (name, raw) => {
    let message = "";
    try {
      readDemoConfig({ [name]: raw });
    } catch (error) {
      message = error instanceof Error ? error.message : "";
    }
    expect(message).toMatch(new RegExp(`^${name} must be an integer from \\d+ to \\d+$`));
  });

  it("accepts every worker count from 0 to 16 and rejects the rest", () => {
    fc.assert(
      fc.property(fc.integer({ min: 0, max: 16 }), (workers) => {
        expect(readDemoConfig({ DEMO_WORKERS: String(workers) }).workers).toBe(workers);
      }),
    );
    fc.assert(
      fc.property(fc.integer({ min: 17, max: 1_000_000 }), (workers) => {
        expect(() => readDemoConfig({ DEMO_WORKERS: String(workers) })).toThrow(RangeError);
      }),
    );
  });
});
