import { Database } from "bun:sqlite";
import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { BunMQ } from "../src/bunmq";
import type { Queue } from "../src/queue";
import type { Worker } from "../src/worker";
import type { JobBase } from "../src/types";
import { createTestDbPath, waitForEvent, waitForEvents } from "./helpers";

interface TestJobData {
  value: number;
}

describe("Job Scheduler", () => {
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

  describe("schedule", () => {
    test("creates scheduler with cron pattern", async () => {
      queue.schedule("daily-job", {
        cron: "0 0 9 * * *",
        data: { value: 1 },
      });

      const scheduler = queue.getJobScheduler("daily-job");
      expect(scheduler).not.toBeNull();
      expect(scheduler!.pattern).toBe("0 0 9 * * *");
      expect(scheduler!.jobName).toBe("daily-job");
      expect(scheduler!.jobData).toEqual({ value: 1 });
    });

    test("creates scheduler with interval", async () => {
      queue.schedule("interval-job", { every: 60000 });

      const scheduler = queue.getJobScheduler("interval-job");
      expect(scheduler).not.toBeNull();
      expect(scheduler!.every).toBe(60000);
      expect(scheduler!.pattern).toBeNull();
      expect(scheduler!.jobName).toBe("interval-job");
    });

    test("updates existing scheduler", async () => {
      queue.schedule("my-scheduler", { every: 1000, data: { value: 1 } });

      queue.schedule("my-scheduler", { every: 2000, data: { value: 2 } });

      const schedulers = queue.getJobSchedulers();
      expect(schedulers.length).toBe(1);
      expect(schedulers[0]!.every).toBe(2000);
      expect(schedulers[0]!.jobName).toBe("my-scheduler");
      expect(schedulers[0]!.jobData).toEqual({ value: 2 });
    });

    test("immediately option creates first job", async () => {
      const job = queue.schedule("immediate-scheduler", {
        every: 10000,
        immediately: true,
        data: { value: 42 },
      });

      expect(job).not.toBeNull();
      expect(job!.name).toBe("immediate-scheduler");
      expect(job!.data).toEqual({ value: 42 });

      const jobs = queue.getJobs("waiting");
      expect(jobs.length).toBe(1);
    });

    test("respects startDate option", async () => {
      const startDelay = 100;
      const futureStart = Date.now() + startDelay;

      queue.schedule("future-start", {
        every: 20,
        startDate: futureStart,
      });

      const scheduler = queue.getJobScheduler("future-start");
      expect(scheduler).not.toBeNull();

      // nextRunAt deve ser >= startDate
      expect(scheduler!.nextRunAt!.getTime()).toBeGreaterThanOrEqual(futureStart);
    });

    test("throws on invalid pattern", () => {
      expect(() => queue.schedule("bad", { cron: "invalid cron" })).toThrow();
    });

    test("throws when both cron and every specified", () => {
      expect(() => queue.schedule("bad", { cron: "* * * * *", every: 1000 })).toThrow();
    });

    test("throws when neither cron nor every specified", () => {
      expect(() => queue.schedule("bad", {})).toThrow();
    });

    test("throws on invalid every value", () => {
      expect(() => queue.schedule("bad", { every: -1000 })).toThrow();
    });

    test("throws on invalid limit value", () => {
      expect(() => queue.schedule("bad", { every: 1000, limit: 0 })).toThrow();
    });
  });

  describe("removeJobScheduler", () => {
    test("removes scheduler", async () => {
      queue.schedule("to-remove", { every: 1000 });

      const removed = queue.removeJobScheduler("to-remove");
      expect(removed).toBe(true);

      const scheduler = queue.getJobScheduler("to-remove");
      expect(scheduler).toBeNull();
    });

    test("returns false for non-existent scheduler", async () => {
      const removed = queue.removeJobScheduler("does-not-exist");
      expect(removed).toBe(false);
    });
  });

  describe("getJobSchedulers", () => {
    test("returns all schedulers for queue", async () => {
      queue.schedule("s1", { every: 1000 });
      queue.schedule("s2", { every: 2000 });

      const schedulers = queue.getJobSchedulers();
      expect(schedulers.length).toBe(2);
    });

    test("returns empty array when no schedulers", async () => {
      const schedulers = queue.getJobSchedulers();
      expect(schedulers).toEqual([]);
    });
  });

  describe("scheduled job execution", () => {
    test("creates jobs at specified interval", async () => {
      queue.schedule("fast-interval", {
        every: 30,
        immediately: true,
        data: { value: 1 },
      });

      const processedJobs: JobBase<TestJobData>[] = [];

      worker = new bunmq.Worker<TestJobData>(
        "test-queue",
        async (job) => {
          processedJobs.push(job);
          return "done";
        },
        { pollInterval: 10, schedulerCheckInterval: 15 },
      );

      await waitForEvents(worker, "completed", 3, 500);

      expect(processedJobs.length).toBeGreaterThanOrEqual(3);

      for (const job of processedJobs) {
        expect(job.schedulerId).toBe("fast-interval");
      }
    });

    test("respects limit option", async () => {
      queue.schedule("limited", {
        every: 20,
        limit: 2,
        immediately: true,
        data: { value: 1 },
      });

      const processedJobs: JobBase<TestJobData>[] = [];

      worker = new bunmq.Worker<TestJobData>(
        "test-queue",
        async (job) => {
          processedJobs.push(job);
          return "done";
        },
        { pollInterval: 10, schedulerCheckInterval: 10 },
      );

      // Wait for exactly 2 completed events (the limit)
      await waitForEvents(worker, "completed", 2, 500);
      // Small extra wait to confirm no more jobs are created
      await Bun.sleep(50);
      await worker.stop();

      expect(processedJobs.length).toBe(2);
    });

    test("respects endDate option", async () => {
      const endDate = Date.now() + 80;

      queue.schedule("ending-soon", {
        every: 20,
        endDate,
        immediately: true,
        data: { value: 1 },
      });

      const processedJobs: JobBase<TestJobData>[] = [];

      worker = new bunmq.Worker<TestJobData>(
        "test-queue",
        async (job) => {
          processedJobs.push(job);
          return "done";
        },
        { pollInterval: 10, schedulerCheckInterval: 10 },
      );

      // Wait for at least one job to process
      await waitForEvents(worker, "completed", 1, 200);
      // Wait past endDate + buffer
      await Bun.sleep(100);
      await worker.stop();

      expect(processedJobs.length).toBeLessThanOrEqual(5);
      expect(processedJobs.length).toBeGreaterThanOrEqual(1);
    });

    test("does not create overlapping jobs", async () => {
      queue.schedule("slow-job", {
        every: 20,
        immediately: true,
        data: { value: 1 },
      });

      const processingJobs: string[] = [];
      const completedJobs: string[] = [];

      worker = new bunmq.Worker<TestJobData>(
        "test-queue",
        async (job) => {
          processingJobs.push(job.id);
          await Bun.sleep(50);
          completedJobs.push(job.id);
          return "done";
        },
        { pollInterval: 10, schedulerCheckInterval: 10 },
      );

      await waitForEvents(worker, "completed", 2, 500);
      await worker.stop();

      expect(processingJobs.length).toBe(completedJobs.length);
    });
  });

  describe("job options inheritance", () => {
    test("scheduled jobs inherit job options", async () => {
      queue.schedule("with-opts", {
        every: 50,
        immediately: true,
        data: { value: 1 },
        opts: {
          attempts: 5,
          priority: 10,
          backoff: { type: "fixed", delay: 500 },
        },
      });

      worker = new bunmq.Worker<TestJobData>("test-queue", async () => "done", {
        pollInterval: 10,
        schedulerCheckInterval: 15,
      });

      const job = await waitForEvent<JobBase<TestJobData>>(worker, "active", 200);

      expect(job.maxAttempts).toBe(5);
      expect(job.priority).toBe(10);
    });
  });

  describe("timezone support", () => {
    test("accepts timezone option", async () => {
      queue.schedule("tz-scheduler", {
        cron: "0 9 * * *",
        tz: "America/New_York",
      });

      const scheduler = queue.getJobScheduler("tz-scheduler");
      expect(scheduler!.timezone).toBe("America/New_York");
    });
  });

  describe("scheduler state tracking", () => {
    test("updates runCount after job creation", async () => {
      queue.schedule("counting", {
        every: 30,
        immediately: true,
        data: { value: 1 },
      });

      worker = new bunmq.Worker<TestJobData>("test-queue", async () => "done", {
        pollInterval: 10,
        schedulerCheckInterval: 15,
      });

      await waitForEvents(worker, "completed", 2, 500);

      const scheduler = queue.getJobScheduler("counting");
      expect(scheduler!.runCount).toBeGreaterThanOrEqual(2);
    });

    test("tracks lastRunAt", async () => {
      const before = Date.now();

      queue.schedule("tracking", {
        every: 50,
        immediately: true,
        data: { value: 1 },
      });

      worker = new bunmq.Worker<TestJobData>("test-queue", async () => "done", {
        pollInterval: 10,
        schedulerCheckInterval: 15,
      });

      await waitForEvent(worker, "completed", 200);

      const scheduler = queue.getJobScheduler("tracking");
      expect(scheduler!.lastRunAt).not.toBeNull();
      expect(scheduler!.lastRunAt!.getTime()).toBeGreaterThanOrEqual(before);
    });

    test("tracks currentJobId", async () => {
      queue.schedule("current-tracking", {
        every: 50,
        immediately: true,
        data: { value: 1 },
      });

      worker = new bunmq.Worker<TestJobData>(
        "test-queue",
        async () => {
          await Bun.sleep(30);
          return "done";
        },
        { pollInterval: 10, schedulerCheckInterval: 15 },
      );

      await waitForEvent(worker, "active", 200);

      const scheduler = queue.getJobScheduler("current-tracking");
      expect(scheduler!.currentJobId).not.toBeNull();
    });
  });

  describe("clear", () => {
    test("removes schedulers along with jobs", async () => {
      queue.schedule("to-clear", { every: 1000 });
      queue.add("regular-job", { value: 1 });

      queue.clear();

      const schedulers = queue.getJobSchedulers();
      const jobs = queue.getJobs();

      expect(schedulers.length).toBe(0);
      expect(jobs.length).toBe(0);
    });
  });
});
