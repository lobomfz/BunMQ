import { Database } from "bun:sqlite";
import { beforeEach, describe, expect, test } from "bun:test";
import { BunMQ } from "../src/bunmq";
import { createTestDbPath } from "./helpers";
import type { Queue } from "../src/queue";

interface TestJobData {
  email: string;
  subject: string;
}

describe("Queue", () => {
  let bunmq: BunMQ;
  let queue: Queue<TestJobData>;

  beforeEach(() => {
    const db = new Database(createTestDbPath());
    bunmq = new BunMQ({ db });
    queue = new bunmq.Queue<TestJobData>("test-queue");
  });

  test("add() creates job with waiting status", async () => {
    const job = queue.add("send-email", {
      email: "test@example.com",
      subject: "Hello",
    });

    expect(job.id).toBeDefined();
    expect(job.name).toBe("send-email");
    expect(job.status).toBe("waiting");
    expect(job.attempts).toBe(0);
  });

  test("add() serializes job data correctly", async () => {
    const data = { email: "test@example.com", subject: "Hello World" };
    const job = queue.add("send-email", data);

    expect(job.data).toEqual(data);
    expect(job.data.email).toBe("test@example.com");
    expect(job.data.subject).toBe("Hello World");
  });

  test("add() applies default job options", async () => {
    const queueWithDefaults = new bunmq.Queue<TestJobData>("test-queue-defaults", {
      options: {
        attempts: 5,
        backoff: { type: "fixed", delay: 2000 },
      },
    });

    const job = queueWithDefaults.add("send-email", {
      email: "test@example.com",
      subject: "Hello",
    });

    expect(job.maxAttempts).toBe(5);
  });

  test("add() allows per-job option override", async () => {
    const queueWithDefaults = new bunmq.Queue<TestJobData>("test-queue-override", {
      options: { attempts: 3 },
    });

    const job = queueWithDefaults.add(
      "send-email",
      { email: "test@example.com", subject: "Hello" },
      { attempts: 10 },
    );

    expect(job.maxAttempts).toBe(10);
  });

  test("getJob() returns job by id", async () => {
    const createdJob = queue.add("send-email", {
      email: "test@example.com",
      subject: "Hello",
    });

    const foundJob = queue.getJob(createdJob.id);

    expect(foundJob).not.toBeNull();
    expect(foundJob!.id).toBe(createdJob.id);
    expect(foundJob!.name).toBe("send-email");
  });

  test("getJob() returns null for non-existent job", async () => {
    const job = queue.getJob("non-existent-id");
    expect(job).toBeNull();
  });

  test("getJobs() returns jobs by status", async () => {
    queue.add("job1", { email: "a@example.com", subject: "A" });
    queue.add("job2", { email: "b@example.com", subject: "B" });

    const waitingJobs = queue.getJobs("waiting");

    expect(waitingJobs.length).toBe(2);
    expect(waitingJobs[0]!.name).toBe("job1");
    expect(waitingJobs[1]!.name).toBe("job2");
  });

  test("getJobs() returns all jobs when no status provided", async () => {
    queue.add("job1", { email: "a@example.com", subject: "A" });
    queue.add("job2", { email: "b@example.com", subject: "B" });

    const allJobs = queue.getJobs();

    expect(allJobs.length).toBe(2);
  });

  test("getJobCounts() returns correct counts", async () => {
    queue.add("job1", { email: "a@example.com", subject: "A" });
    queue.add("job2", { email: "b@example.com", subject: "B" });

    const counts = queue.getJobCounts();

    expect(counts.waiting).toBe(2);
    expect(counts.active).toBe(0);
    expect(counts.completed).toBe(0);
    expect(counts.failed).toBe(0);
  });

  test("clear() removes all jobs", async () => {
    queue.add("job1", { email: "a@example.com", subject: "A" });
    queue.add("job2", { email: "b@example.com", subject: "B" });

    queue.clear();

    const jobs = queue.getJobs();
    expect(jobs.length).toBe(0);
  });

  test("jobs have correct timestamps", async () => {
    const before = Date.now();
    const job = queue.add("send-email", {
      email: "test@example.com",
      subject: "Hello",
    });
    const after = Date.now();

    expect(job.createdAt.getTime()).toBeGreaterThanOrEqual(before);
    expect(job.createdAt.getTime()).toBeLessThanOrEqual(after);
    expect(job.processedAt).toBeNull();
    expect(job.completedAt).toBeNull();
  });
});
