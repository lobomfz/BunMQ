import { Database } from "bun:sqlite";
import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { BunMQ } from "../src/bunmq";
import type { Queue } from "../src/queue";
import type { Worker } from "../src/worker";
import { createTestDbPath, waitForEvent } from "./helpers";

interface TestJob {
  value: number;
}

describe("Graceful Shutdown", () => {
  let bunmq: BunMQ;
  let queue: Queue<TestJob>;
  let worker: Worker<TestJob> | null = null;

  beforeEach(() => {
    const db = new Database(createTestDbPath());
    bunmq = new BunMQ({ db });
    queue = new bunmq.Queue<TestJob>("test-queue");
  });

  afterEach(async () => {
    if (worker) {
      await worker.stop({ graceful: false });
      worker = null;
    }
  });

  test("stop() waits for in-flight job to complete by default", async () => {
    let jobCompleted = false;

    queue.add("slow-job", { value: 1 });

    worker = new bunmq.Worker<TestJob>(
      "test-queue",
      async () => {
        await Bun.sleep(30);
        jobCompleted = true;
      },
      { autostart: false },
    );

    const activePromise = waitForEvent(worker, "active");
    worker.start();
    await activePromise;

    expect(!!worker.processing).toBe(true);

    await worker.stop();

    expect(jobCompleted).toBe(true);
    expect(!!worker.processing).toBe(false);

    const job = queue.getJobs()[0]!;
    expect(job.status).toBe("completed");
  });

  test("stop({ graceful: false }) returns immediately", async () => {
    let jobCompleted = false;

    queue.add("slow-job", { value: 1 });

    worker = new bunmq.Worker<TestJob>(
      "test-queue",
      async () => {
        await Bun.sleep(200);
        jobCompleted = true;
      },
      { autostart: false },
    );

    const activePromise = waitForEvent(worker, "active");
    worker.start();
    await activePromise;

    const stopStart = Date.now();
    await worker.stop({ graceful: false });
    const stopDuration = Date.now() - stopStart;

    expect(stopDuration).toBeLessThan(50);
    expect(jobCompleted).toBe(false);
  });

  test("stop() with timeout respects timeout limit", async () => {
    queue.add("very-slow-job", { value: 1 });

    worker = new bunmq.Worker<TestJob>(
      "test-queue",
      async () => {
        await Bun.sleep(500);
      },
      { autostart: false },
    );

    const activePromise = waitForEvent(worker, "active");
    worker.start();
    await activePromise;

    const stopStart = Date.now();
    await worker.stop({ timeout: 30 });
    const stopDuration = Date.now() - stopStart;

    expect(stopDuration).toBeGreaterThanOrEqual(25);
    expect(stopDuration).toBeLessThan(100);
  });

  test("emits drain event when gracefully stopped", async () => {
    let drainEmitted = false;

    queue.add("job", { value: 1 });

    worker = new bunmq.Worker<TestJob>(
      "test-queue",
      async () => {
        await Bun.sleep(20);
      },
      { autostart: false },
    );

    worker.on("drain", () => {
      drainEmitted = true;
    });

    const activePromise = waitForEvent(worker, "active");
    worker.start();
    await activePromise;
    await worker.stop();

    expect(drainEmitted).toBe(true);
  });

  test("processing state is correct", async () => {
    queue.add("job", { value: 1 });

    worker = new bunmq.Worker<TestJob>(
      "test-queue",
      async () => {
        await Bun.sleep(20);
      },
      { autostart: false },
    );

    expect(!!worker.processing).toBe(false);

    const activePromise = waitForEvent(worker, "active");
    worker.start();
    await activePromise;
    expect(!!worker.processing).toBe(true);

    await worker.stop();
    expect(!!worker.processing).toBe(false);
  });
});
