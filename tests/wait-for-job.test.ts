import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { createTestBunMQ } from "./helpers";
import type { BunMQ } from "../src/bunmq";

describe("job.waitUntilFinished()", () => {
  let bunmq: BunMQ;
  let stopFunctions: (() => Promise<void>)[] = [];

  beforeEach(() => {
    const result = createTestBunMQ();
    bunmq = result.bunmq;
    stopFunctions = [];
  });

  afterEach(async () => {
    for (const stop of stopFunctions) {
      await stop();
    }
  });

  test("resolves when job completes successfully", async () => {
    const queue = new bunmq.Queue<{ value: number }>("test");
    const worker = new bunmq.Worker<{ value: number }>("test", async (job) => {
      return job.data.value * 2;
    });
    stopFunctions.push(() => worker.stop());

    const job = queue.add("multiply", { value: 5 });
    const result = await job.waitUntilFinished();

    expect(result).toBe(10);
  });

  test("rejects when job fails permanently", async () => {
    const queue = new bunmq.Queue("test");
    const worker = new bunmq.Worker("test", async () => {
      throw new Error("FAILED");
    });
    stopFunctions.push(() => worker.stop());

    const job = queue.add("fail", {}, { attempts: 1 });

    await expect(job.waitUntilFinished()).rejects.toThrow("FAILED");
  });

  test("respects timeout option", async () => {
    const queue = new bunmq.Queue("test");
    // Sem worker - job nunca sera processado

    const job = queue.add("timeout", {});

    await expect(job.waitUntilFinished({ timeout: 100 })).rejects.toThrow("TIMEOUT");
  });

  test("rejects with JOB_NOT_FOUND if job is deleted during wait", async () => {
    const queue = new bunmq.Queue("test");
    const job = queue.add("deleted", {});

    // Deleta o job imediatamente
    queue.clear();

    await expect(job.waitUntilFinished({ timeout: 200 })).rejects.toThrow("JOB_NOT_FOUND");
  });

  test("resolves via initial check if job already completed", async () => {
    const queue = new bunmq.Queue<{ value: number }>("test");
    const worker = new bunmq.Worker<{ value: number }>("test", async (job) => {
      return job.data.value * 3;
    });
    stopFunctions.push(() => worker.stop());

    const job = queue.add("already-done", { value: 7 });

    // Espera o job completar via evento do worker
    await new Promise<void>((resolve) => {
      worker.once("completed", () => resolve());
    });

    // Agora chama waitUntilFinished - deve resolver imediatamente via polling
    const result = await job.waitUntilFinished();

    expect(result).toBe(21);
  });

  test("works with multiple jobs waiting concurrently", async () => {
    const queue = new bunmq.Queue<{ value: number }>("test");
    const worker = new bunmq.Worker<{ value: number }>("test", async (job) => {
      return job.data.value * 2;
    });
    stopFunctions.push(() => worker.stop());

    const job1 = queue.add("job1", { value: 1 });
    const job2 = queue.add("job2", { value: 2 });
    const job3 = queue.add("job3", { value: 3 });

    const [result1, result2, result3] = await Promise.all([
      job1.waitUntilFinished(),
      job2.waitUntilFinished(),
      job3.waitUntilFinished(),
    ]);

    expect(result1).toBe(2);
    expect(result2).toBe(4);
    expect(result3).toBe(6);
  });

  test("uses custom pollingInterval", async () => {
    const queue = new bunmq.Queue<{ value: number }>("test");
    const worker = new bunmq.Worker<{ value: number }>("test", async (job) => {
      return job.data.value;
    });
    stopFunctions.push(() => worker.stop());

    const job = queue.add("poll", { value: 42 });
    const result = await job.waitUntilFinished({ pollingInterval: 50 });

    expect(result).toBe(42);
  });
});
