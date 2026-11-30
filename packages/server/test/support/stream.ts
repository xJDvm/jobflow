import type { StatsEvent } from "../../src/sse.js";

/** Reads a server-sent event response incrementally, with a real-time timeout per read. */
export class StreamReader {
  readonly #reader: ReadableStreamDefaultReader<Uint8Array>;
  readonly #decoder = new TextDecoder();
  #buffer = "";

  /** @param body The body of a `text/event-stream` response. */
  constructor(body: ReadableStream<Uint8Array>) {
    this.#reader = body.getReader();
  }

  /** Everything received so far, decoded as UTF-8. */
  get text(): string {
    return this.#buffer;
  }

  /**
   * Reads until `done` holds for the text received so far.
   * @throws Error if the stream ends first or no data arrives within two seconds.
   */
  async until(done: (text: string) => boolean): Promise<string> {
    while (!done(this.#buffer)) {
      const chunk = await withTimeout(this.#reader.read(), 2_000);
      if (chunk.done) {
        throw new Error("stream ended before the expected event");
      }
      this.#buffer += this.#decoder.decode(chunk.value, { stream: true });
    }
    return this.#buffer;
  }

  /** Reads until the server ends the stream. */
  async untilEnd(): Promise<void> {
    for (;;) {
      const chunk = await withTimeout(this.#reader.read(), 2_000);
      if (chunk.done) {
        return;
      }
      this.#buffer += this.#decoder.decode(chunk.value, { stream: true });
    }
  }

  /** Stops reading and drops the connection. */
  async cancel(): Promise<void> {
    await this.#reader.cancel();
  }
}

/** The `stats` events found in a text, parsed in order. */
export function statsEvents(text: string): StatsEvent[] {
  const events: StatsEvent[] = [];
  for (const match of text.matchAll(/^event: stats\ndata: (.*)\n\n/gm)) {
    events.push(JSON.parse(match[1] ?? "") as StatsEvent);
  }
  return events;
}

/** Resolves with the promise's value, or rejects after `ms` milliseconds of real time. */
async function withTimeout<T>(promise: Promise<T>, ms: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      reject(new Error("timed out waiting for the stream"));
    }, ms);
  });
  try {
    return await Promise.race([promise, timeout]);
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Waits until `done` holds, yielding to the event loop between checks. This
 * waits for I/O to settle; it does not measure simulated time.
 * @throws Error after 1 000 checks.
 */
export async function waitUntil(done: () => boolean): Promise<void> {
  for (let attempt = 0; attempt < 1_000; attempt += 1) {
    if (done()) {
      return;
    }
    await new Promise<void>((resolve) => {
      setImmediate(resolve);
    });
  }
  throw new Error("condition was not reached");
}
