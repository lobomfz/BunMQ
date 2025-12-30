import { Database } from "bun:sqlite";
import type { EventEmitter } from "events";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { BunMQ } from "../src/bunmq";

export function createTestDbPath(): string {
  const dir = mkdtempSync(join(tmpdir(), "bunmq-test-"));
  return join(dir, "test.db");
}

export function createTestBunMQ() {
  const dbPath = createTestDbPath();
  const db = new Database(dbPath);
  const bunmq = new BunMQ({ db });
  return { bunmq, dbPath, db };
}

/**
 * Wait for a single event to be emitted.
 * Returns the first argument passed to the event handler.
 */
export function waitForEvent<T = unknown>(
  emitter: EventEmitter,
  eventName: string,
  timeoutMs = 1000,
): Promise<T> {
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      reject(new Error(`Timeout waiting for event "${eventName}" after ${timeoutMs}ms`));
    }, timeoutMs);

    emitter.once(eventName, (arg: T) => {
      clearTimeout(timeout);
      resolve(arg);
    });
  });
}

/**
 * Wait for N occurrences of an event.
 * Returns an array of the first argument from each event.
 */
export function waitForEvents<T = unknown>(
  emitter: EventEmitter,
  eventName: string,
  count: number,
  timeoutMs = 1000,
): Promise<T[]> {
  return new Promise((resolve, reject) => {
    const results: T[] = [];

    const timeout = setTimeout(() => {
      reject(
        new Error(
          `Timeout waiting for ${count} "${eventName}" events after ${timeoutMs}ms (got ${results.length})`,
        ),
      );
    }, timeoutMs);

    const handler = (arg: T) => {
      results.push(arg);
      if (results.length >= count) {
        clearTimeout(timeout);
        emitter.off(eventName, handler);
        resolve(results);
      }
    };

    emitter.on(eventName, handler);
  });
}
