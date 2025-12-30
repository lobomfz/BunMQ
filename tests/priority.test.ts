import { Database } from "bun:sqlite";
import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { BunMQ } from "../src/bunmq";
import type { Queue } from "../src/queue";
import type { Worker } from "../src/worker";
import { createTestDbPath, waitForEvents } from "./helpers";

interface TestJob {
  value: number;
}

describe("Priority", () => {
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
      await worker.stop();
      worker = null;
    }
  });

  test("jobs with higher priority are processed first", async () => {
    const processedOrder: number[] = [];

    queue.add("low", { value: 1 }, { priority: 0 });
    queue.add("high", { value: 2 }, { priority: 10 });
    queue.add("medium", { value: 3 }, { priority: 5 });

    worker = new bunmq.Worker<TestJob>(
      "test-queue",
      async (job) => {
        processedOrder.push(job.data.value);
      },
    );

    await waitForEvents(worker, "completed", 3);

    expect(processedOrder).toEqual([2, 3, 1]);
  });

  test("same priority maintains FIFO order", async () => {
    const processedOrder: number[] = [];

    queue.add("first", { value: 1 }, { priority: 5 });
    queue.add("second", { value: 2 }, { priority: 5 });
    queue.add("third", { value: 3 }, { priority: 5 });

    worker = new bunmq.Worker<TestJob>(
      "test-queue",
      async (job) => {
        processedOrder.push(job.data.value);
      },
    );

    await waitForEvents(worker, "completed", 3);

    expect(processedOrder).toEqual([1, 2, 3]);
  });

  test("default priority is 0", async () => {
    const job = queue.add("default", { value: 1 });
    expect(job.priority).toBe(0);
  });

  test("job priority is stored and retrievable", async () => {
    const job = queue.add("priority-job", { value: 1 }, { priority: 42 });
    expect(job.priority).toBe(42);

    const fetched = queue.getJob(job.id);
    expect(fetched!.priority).toBe(42);
  });
});
