import { Database } from "bun:sqlite";
import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { BunMQ } from "../src/bunmq";
import type { Queue } from "../src/queue";
import type { JobBase } from "../src/types";
import type { Worker } from "../src/worker";
import { createTestDbPath, waitForEvent, waitForEvents } from "./helpers";

interface TestJobData {
  value: number;
}

describe("Worker", () => {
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
  });

  test("processes waiting jobs", async () => {
    let processedJob: JobBase<TestJobData> | null = null;

    queue.add("test-job", { value: 42 });

    worker = new bunmq.Worker<TestJobData>(
      "test-queue",
      async (job) => {
        processedJob = job;
      },
    );

    await waitForEvent(worker, "completed");

    expect(processedJob).not.toBeNull();
    expect(processedJob!.data.value).toBe(42);
  });

  test("marks job as completed on success", async () => {
    const job = queue.add("test-job", { value: 1 });

    worker = new bunmq.Worker<TestJobData>(
      "test-queue",
      async () => {
        return { success: true };
      },
    );

    await waitForEvent(worker, "completed");

    const completedJob = queue.getJob(job.id);
    expect(completedJob!.status).toBe("completed");
  });

  test("emits completed event", async () => {
    let resultReceived: unknown = null;

    queue.add("test-job", { value: 1 });

    worker = new bunmq.Worker<TestJobData>(
      "test-queue",
      async () => {
        return { done: true };
      },
    );

    worker.on("completed", (_job, result) => {
      resultReceived = result;
    });

    await waitForEvent(worker, "completed");

    expect(resultReceived).toEqual({ done: true });
  });

  test("emits active event when job starts processing", async () => {
    queue.add("test-job", { value: 1 });

    worker = new bunmq.Worker<TestJobData>("test-queue", async () => {}, {
      autostart: false,
    });

    const activePromise = waitForEvent(worker, "active");

    worker.start();

    await activePromise;
  });

  test("stop() stops processing", async () => {
    let processCount = 0;

    worker = new bunmq.Worker<TestJobData>(
      "test-queue",
      async () => {
        processCount++;
      },
      { pollInterval: 10, autostart: false },
    );

    worker.start();
    await worker.stop();
    expect(worker.running).toBe(false);

    queue.add("test-job", { value: 1 });
    // Small delay to prove worker doesn't process after stop
    await Bun.sleep(30);

    expect(processCount).toBe(0);
  });

  test("processes multiple jobs in order", async () => {
    const processedValues: number[] = [];

    queue.add("job1", { value: 1 });
    queue.add("job2", { value: 2 });
    queue.add("job3", { value: 3 });

    worker = new bunmq.Worker<TestJobData>(
      "test-queue",
      async (job) => {
        processedValues.push(job.data.value);
      },
    );

    await waitForEvents(worker, "completed", 3);

    expect(processedValues).toEqual([1, 2, 3]);
  });

  test("stores return value on completed job", async () => {
    const job = queue.add("test-job", { value: 5 });

    worker = new bunmq.Worker<TestJobData>(
      "test-queue",
      async (j) => {
        return { doubled: j.data.value * 2 };
      },
    );

    await waitForEvent(worker, "completed");

    const completedJob = queue.getJob(job.id);
    expect(completedJob!.returnValue).toEqual({ doubled: 10 });
  });
});
