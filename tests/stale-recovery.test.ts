import { Database } from "bun:sqlite";
import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { BunMQ } from "../src/bunmq";
import type { Queue } from "../src/queue";
import type { Worker } from "../src/worker";
import { createTestDbPath, waitForEvent } from "./helpers";

interface TestJob {
  value: number;
}

describe("Stale Job Recovery", () => {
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

  test("stalled event is emitted when job is recovered", async () => {
    let recoveredJobId = "";

    const job = queue.add(
      "stalling-job",
      { value: 1 },
      { timeout: 20, attempts: 3, backoff: { type: "exponential", delay: 10 } },
    );

    // First worker claims the job but hangs
    worker = new bunmq.Worker<TestJob>(
      "test-queue",
      async () => {
        await Bun.sleep(10000); // hang forever
      },
      {
        staleJobCheckInterval: 999999, // disable stale check on first worker
        defaultJobTimeout: 20,
        autostart: false,
      },
    );

    const activePromise = waitForEvent(worker, "active");
    worker.start();
    await activePromise;
    await worker.stop({ graceful: false });

    // Verify job is stuck in active
    const jobAfterStop = queue.getJob(job.id);
    expect(jobAfterStop!.status).toBe("active");
    expect(jobAfterStop!.processedAt).not.toBeNull();

    // Wait for job to become stale (timeout is 20ms)
    await Bun.sleep(30);

    // Second worker with fast stale checking
    const recoveryWorker = new bunmq.Worker<TestJob>("test-queue", async () => {}, {
      staleJobCheckInterval: 5,
      defaultJobTimeout: 20,
      autostart: false,
    });

    recoveryWorker.on("stalled", (j) => {
      recoveredJobId = j.id;
    });

    recoveryWorker.start();
    worker = recoveryWorker;

    await waitForEvent(recoveryWorker, "stalled");
    expect(recoveredJobId).toBe(job.id);

    await waitForEvent(recoveryWorker, "completed");

    const finalJob = queue.getJob(job.id);
    expect(finalJob!.status).toBe("completed");
    expect(finalJob!.stallCount).toBe(1);
  });

  test("job timeout is stored and retrievable", async () => {
    const job = queue.add("timeout-job", { value: 1 }, { timeout: 5000 });
    expect(job.timeout).toBe(5000);

    const fetched = queue.getJob(job.id);
    expect(fetched!.timeout).toBe(5000);
  });

  test("job without timeout uses null", async () => {
    const job = queue.add("no-timeout-job", { value: 1 });
    expect(job.timeout).toBeNull();
  });

  test("stallCount starts at 0", async () => {
    const job = queue.add("job", { value: 1 });
    expect(job.stallCount).toBe(0);
  });

  test("queue default timeout is applied to jobs", async () => {
    const queueWithTimeout = new bunmq.Queue<TestJob>("timeout-queue", {
      options: { timeout: 10000 },
    });

    const job = queueWithTimeout.add("job", { value: 1 });
    expect(job.timeout).toBe(10000);
  });

  test("job-level timeout overrides queue default", async () => {
    const queueWithTimeout = new bunmq.Queue<TestJob>("timeout-queue", {
      options: { timeout: 10000 },
    });

    const job = queueWithTimeout.add("job", { value: 1 }, { timeout: 5000 });
    expect(job.timeout).toBe(5000);
  });
});
