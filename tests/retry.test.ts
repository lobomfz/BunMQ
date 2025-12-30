import { Database } from "bun:sqlite";
import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { BunMQ } from "../src/bunmq";
import type { Queue } from "../src/queue";
import type { Worker } from "../src/worker";
import type { JobBase, RetryInfo } from "../src/types";
import { calculateBackoff } from "../src/utils";
import { createTestDbPath, waitForEvent } from "./helpers";

interface TestJobData {
  value: number;
}

describe("Retry Mechanism", () => {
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

  describe("calculateBackoff", () => {
    test("exponential backoff increases delay", () => {
      const options = { type: "exponential" as const, delay: 1000 };

      expect(calculateBackoff(1, options)).toBe(1000);
      expect(calculateBackoff(2, options)).toBe(2000);
      expect(calculateBackoff(3, options)).toBe(4000);
      expect(calculateBackoff(4, options)).toBe(8000);
    });

    test("fixed backoff uses same delay", () => {
      const options = { type: "fixed" as const, delay: 1000 };

      expect(calculateBackoff(1, options)).toBe(1000);
      expect(calculateBackoff(2, options)).toBe(1000);
      expect(calculateBackoff(3, options)).toBe(1000);
    });
  });

  test("retries job on failure when attempts remain", async () => {
    let attemptCount = 0;

    const job = queue.add(
      "failing-job",
      { value: 1 },
      { attempts: 3, backoff: { type: "fixed", delay: 20 } },
    );

    worker = new bunmq.Worker<TestJobData>(
      "test-queue",
      async () => {
        attemptCount++;
        if (attemptCount < 3) {
          throw new Error("Intentional failure");
        }
      },
      { pollInterval: 10 },
    );

    await waitForEvent(worker, "completed");

    const completedJob = queue.getJob(job.id);
    expect(completedJob!.status).toBe("completed");
    expect(attemptCount).toBe(3);
  });

  test("marks job as failed after max attempts", async () => {
    const job = queue.add(
      "always-failing-job",
      { value: 1 },
      { attempts: 2, backoff: { type: "fixed", delay: 15 } },
    );

    worker = new bunmq.Worker<TestJobData>(
      "test-queue",
      async () => {
        throw new Error("Always fails");
      },
      { pollInterval: 10, autostart: false },
    );

    worker.start();

    await waitForEvent(worker, "failed");

    const failedJob = queue.getJob(job.id);
    expect(failedJob!.status).toBe("failed");
    expect(failedJob!.failedReason).toBe("Always fails");
    expect(failedJob!.attempts).toBe(2);
  });

  test("job becomes available after backoff delay", async () => {
    const attemptTimes: number[] = [];

    queue.add(
      "delayed-retry-job",
      { value: 1 },
      { attempts: 2, backoff: { type: "fixed", delay: 30 } },
    );

    worker = new bunmq.Worker<TestJobData>(
      "test-queue",
      async () => {
        attemptTimes.push(Date.now());
        if (attemptTimes.length < 2) {
          throw new Error("Retry needed");
        }
      },
      { pollInterval: 10 },
    );

    await waitForEvent(worker, "completed");

    expect(attemptTimes.length).toBe(2);
    const timeBetweenAttempts = attemptTimes[1]! - attemptTimes[0]!;
    expect(timeBetweenAttempts).toBeGreaterThanOrEqual(25);
  });

  test("stores error message on failed job", async () => {
    const job = queue.add("error-job", { value: 1 }, { attempts: 1 });

    worker = new bunmq.Worker<TestJobData>(
      "test-queue",
      async () => {
        throw new Error("Custom error message");
      },
      {},
    );

    await waitForEvent(worker, "failed");

    const failedJob = queue.getJob(job.id);
    expect(failedJob!.status).toBe("failed");
    expect(failedJob!.failedReason).toBe("Custom error message");
  });

  test("exponential backoff works in practice", async () => {
    const attemptTimes: number[] = [];

    queue.add(
      "exp-backoff-job",
      { value: 1 },
      { attempts: 3, backoff: { type: "exponential", delay: 20 } },
    );

    worker = new bunmq.Worker<TestJobData>(
      "test-queue",
      async () => {
        attemptTimes.push(Date.now());
        if (attemptTimes.length < 3) {
          throw new Error("Retry needed");
        }
      },
      { pollInterval: 5 },
    );

    await waitForEvent(worker, "completed");

    expect(attemptTimes.length).toBe(3);

    const firstDelay = attemptTimes[1]! - attemptTimes[0]!;
    const secondDelay = attemptTimes[2]! - attemptTimes[1]!;

    // 20ms first delay, 40ms second delay (exponential)
    expect(firstDelay).toBeGreaterThanOrEqual(15);
    expect(secondDelay).toBeGreaterThanOrEqual(35);
    expect(secondDelay).toBeGreaterThan(firstDelay * 1.5);
  });

  test("emits retrying event when job fails but has attempts remaining", async () => {
    let retryInfo: RetryInfo | null = null;
    let capturedError: Error | null = null;
    let capturedJob: JobBase<TestJobData> | null = null;

    queue.add(
      "retrying-job",
      { value: 1 },
      { attempts: 3, backoff: { type: "fixed", delay: 500 } },
    );

    worker = new bunmq.Worker<TestJobData>(
      "test-queue",
      async () => {
        throw new Error("Intentional failure for retry");
      },
      { pollInterval: 20, autostart: false },
    );

    worker.on("retrying", (job, error, info) => {
      if (!capturedJob) {
        capturedJob = job as JobBase<TestJobData>;
        capturedError = error;
        retryInfo = info;
      }
    });

    worker.start();

    await waitForEvent(worker, "retrying");
    await worker.stop({ graceful: false });

    expect(capturedError!.message).toBe("Intentional failure for retry");
    expect(retryInfo!.attempt).toBe(1);
    expect(retryInfo!.maxAttempts).toBe(3);
    expect(retryInfo!.delay).toBe(500);
    expect(retryInfo!.nextRetryAt).toBeInstanceOf(Date);
    expect(capturedJob!.status).toBe("waiting");
  });

  test("retrying event includes correct retry info for multiple retries", async () => {
    const retryInfos: RetryInfo[] = [];

    queue.add(
      "multi-retry-job",
      { value: 1 },
      { attempts: 3, backoff: { type: "exponential", delay: 20 } },
    );

    worker = new bunmq.Worker<TestJobData>(
      "test-queue",
      async () => {
        throw new Error("Always fails");
      },
      { pollInterval: 5, autostart: false },
    );

    worker.on("retrying", (_job, _error, info) => {
      retryInfos.push(info);
    });

    worker.start();

    await waitForEvent(worker, "failed");

    expect(retryInfos.length).toBe(2);
    expect(retryInfos[0]!.attempt).toBe(1);
    expect(retryInfos[0]!.delay).toBe(20);
    expect(retryInfos[1]!.attempt).toBe(2);
    expect(retryInfos[1]!.delay).toBe(40);
  });
});
