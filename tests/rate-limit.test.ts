import { Database } from "bun:sqlite";
import { beforeEach, describe, expect, test } from "bun:test";
import { BunMQ } from "../src/bunmq";
import { createTestDbPath, waitForEvents } from "./helpers";

describe("Rate Limiting", () => {
  let bunmq: BunMQ;

  beforeEach(() => {
    const db = new Database(createTestDbPath());
    bunmq = new BunMQ({ db });
  });


  test("rate limiter restricts jobs per window", async () => {
    const queue = new bunmq.Queue<{ value: number }>("test");
    const worker = new bunmq.Worker<{ value: number }>("test", async () => "done", {
      pollInterval: 5,
      limiter: { max: 2, duration: 50 },
    });

    const startTime = Date.now();

    // Add 4 jobs
    queue.add("job1", { value: 1 });
    queue.add("job2", { value: 2 });
    queue.add("job3", { value: 3 });
    queue.add("job4", { value: 4 });

    // Wait for all 4 to complete
    await waitForEvents(worker, "completed", 4, 500);

    const elapsed = Date.now() - startTime;

    // With max 2 per 50ms, 4 jobs should take at least 50ms
    // (first 2 in window 1, next 2 in window 2)
    expect(elapsed).toBeGreaterThanOrEqual(50);

    await worker.stop();
  });

  test("worker without limiter processes all jobs immediately", async () => {
    const queue = new bunmq.Queue<{ value: number }>("test");
    const worker = new bunmq.Worker<{ value: number }>("test", async () => "done", {
      pollInterval: 10,
    });

    const startTime = Date.now();

    queue.add("job1", { value: 1 });
    queue.add("job2", { value: 2 });
    queue.add("job3", { value: 3 });
    queue.add("job4", { value: 4 });

    await waitForEvents(worker, "completed", 4, 1000);

    const elapsed = Date.now() - startTime;

    // Without rate limiting, should be fast
    expect(elapsed).toBeLessThan(200);

    await worker.stop();
  });
});
