import { Database } from "bun:sqlite";
import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { BunMQ } from "../src/bunmq";
import type { Queue } from "../src/queue";
import type { Worker } from "../src/worker";
import { Signal } from "../src/signal";
import { createTestDbPath, waitForEvent, waitForEvents } from "./helpers";

interface TestJobData {
  value: number;
}

describe("In-process signaling", () => {
  let bunmq: BunMQ;
  let queue: Queue<TestJobData>;
  let worker: Worker<TestJobData> | null = null;

  beforeEach(() => {
    const db = new Database(createTestDbPath());
    bunmq = new BunMQ({ db });
    queue = new bunmq.Queue<TestJobData>("test-queue");
  });

  afterEach(async () => {
    if (worker) {
      await worker.stop();
      worker = null;
    }
    Signal.clear();
  });

  test("job added while worker idle is processed immediately", async () => {
    const startTime = Date.now();
    let processTime: number | null = null;

    worker = new bunmq.Worker<TestJobData>(
      "test-queue",
      async () => {
        processTime = Date.now();
      },
      { pollInterval: 5000 },
    );

    await Bun.sleep(10);

    const completedPromise = waitForEvent(worker, "completed", 500);
    queue.add("test-job", { value: 42 });
    await completedPromise;

    expect(processTime).not.toBeNull();
    expect(processTime! - startTime).toBeLessThan(100);
  });

  test("multiple rapid adds wake worker efficiently", async () => {
    const processedValues: number[] = [];

    worker = new bunmq.Worker<TestJobData>(
      "test-queue",
      async (job) => {
        processedValues.push(job.data.value);
        await Bun.sleep(10);
      },
      { pollInterval: 5000 },
    );

    await Bun.sleep(10);

    const completedPromise = waitForEvents(worker, "completed", 3, 500);
    queue.add("job1", { value: 1 });
    queue.add("job2", { value: 2 });
    queue.add("job3", { value: 3 });
    await completedPromise;

    expect(processedValues).toEqual([1, 2, 3]);
  });

  test("signaling works with multiple workers", async () => {
    const worker1Jobs: number[] = [];
    const worker2Jobs: number[] = [];
    let completedCount = 0;

    const worker1 = new bunmq.Worker<TestJobData>(
      "test-queue",
      async (job) => {
        worker1Jobs.push(job.data.value);
        await Bun.sleep(20);
      },
      { pollInterval: 5000 },
    );

    const worker2 = new bunmq.Worker<TestJobData>(
      "test-queue",
      async (job) => {
        worker2Jobs.push(job.data.value);
        await Bun.sleep(20);
      },
      { pollInterval: 5000 },
    );

    // Track completed events from both workers
    const completedPromise = new Promise<void>((resolve) => {
      const handler = () => {
        completedCount++;
        if (completedCount >= 2) resolve();
      };
      worker1.on("completed", handler);
      worker2.on("completed", handler);
    });

    await Bun.sleep(10);

    queue.add("job1", { value: 1 });
    queue.add("job2", { value: 2 });

    await completedPromise;

    const totalProcessed = worker1Jobs.length + worker2Jobs.length;
    expect(totalProcessed).toBe(2);

    await worker1.stop();
    await worker2.stop();
  });

  test("polling fallback works for pre-existing jobs", async () => {
    queue.add("pre-existing", { value: 99 });

    worker = new bunmq.Worker<TestJobData>("test-queue", async () => {}, {
      pollInterval: 50,
    });

    await waitForEvent(worker, "completed", 500);

    const counts = queue.getJobCounts();
    expect(counts.completed).toBe(1);
  });

  test("worker processes jobs immediately even with long poll interval", async () => {
    worker = new bunmq.Worker<TestJobData>("test-queue", async () => {}, {
      pollInterval: 10000,
    });

    await Bun.sleep(10);

    const completedPromise = waitForEvent(worker, "completed", 500);
    const start = performance.now();
    queue.add("fast-job", { value: 1 });
    await completedPromise;
    const elapsed = performance.now() - start;

    expect(elapsed).toBeLessThan(100);
  });

  test("wakeRequested flag works when job added during processing", async () => {
    const processedValues: number[] = [];

    worker = new bunmq.Worker<TestJobData>(
      "test-queue",
      async (job) => {
        processedValues.push(job.data.value);
        if (job.data.value === 1) {
          queue.add("job2", { value: 2 });
          await Bun.sleep(20);
        }
      },
      { pollInterval: 5000 },
    );

    await Bun.sleep(10);

    const completedPromise = waitForEvents(worker, "completed", 2, 200);
    queue.add("job1", { value: 1 });
    await completedPromise;

    expect(processedValues).toEqual([1, 2]);
  });
});
