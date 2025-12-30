import { Database } from "bun:sqlite";
import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { BunMQ } from "../src/bunmq";
import type { Queue } from "../src/queue";
import type { Worker } from "../src/worker";
import type { JobBase } from "../src/types";
import { createTestDbPath, waitForEvent, waitForEvents } from "./helpers";

interface EmailJob {
  to: string;
  subject: string;
  body: string;
}

describe("Integration", () => {
  let bunmq: BunMQ;
  let queue: Queue<EmailJob>;
  let worker: Worker<EmailJob> | null = null;

  beforeEach(() => {
    const db = new Database(createTestDbPath());
    bunmq = new BunMQ({ db });
    queue = new bunmq.Queue<EmailJob>("emails");
  });

  afterEach(async () => {
    if (worker) {
      await worker.stop();
      worker = null;
    }
  });

  test("full job lifecycle: add -> process -> complete", async () => {
    const events: string[] = [];

    let processedData: EmailJob | null = null;

    const job = queue.add("send-welcome", {
      to: "user@example.com",
      subject: "Welcome!",
      body: "Thanks for signing up",
    });

    expect(job.status).toBe("waiting");

    worker = new bunmq.Worker<EmailJob>(
      "emails",
      async (j) => {
        processedData = j.data;
        return { sent: true, timestamp: Date.now() };
      },
      { autostart: false },
    );

    worker.on("active", () => events.push("active"));
    worker.on("completed", () => events.push("completed"));

    worker.start();

    await waitForEvent(worker, "completed");

    const completedJob = queue.getJob(job.id);

    expect(completedJob!.status).toBe("completed");
    expect(completedJob!.completedAt).not.toBeNull();
    expect(completedJob!.returnValue).toHaveProperty("sent", true);

    expect(processedData!).toEqual({
      to: "user@example.com",
      subject: "Welcome!",
      body: "Thanks for signing up",
    });

    expect(events).toContain("active");
    expect(events).toContain("completed");
  });

  test("retry flow: add -> fail -> retry -> complete", async () => {
    let attempts = 0;

    const job = queue.add(
      "flaky-email",
      { to: "test@example.com", subject: "Test", body: "Body" },
      { attempts: 3, backoff: { type: "fixed", delay: 50 } },
    );

    worker = new bunmq.Worker<EmailJob>(
      "emails",
      async () => {
        attempts++;

        if (attempts < 2) {
          throw new Error("Network error");
        }

        return { sent: true };
      },
      { pollInterval: 20 },
    );

    await waitForEvent(worker, "completed");

    const completedJob = queue.getJob(job.id);

    expect(completedJob!.status).toBe("completed");
    expect(attempts).toBe(2);
    expect(completedJob!.attempts).toBe(2);
  });

  test("multiple jobs processed in FIFO order", async () => {
    const processedOrder: string[] = [];

    queue.add("email-1", {
      to: "a@example.com",
      subject: "First",
      body: "1",
    });

    queue.add("email-2", {
      to: "b@example.com",
      subject: "Second",
      body: "2",
    });

    queue.add("email-3", {
      to: "c@example.com",
      subject: "Third",
      body: "3",
    });

    worker = new bunmq.Worker<EmailJob>(
      "emails",
      async (job) => {
        processedOrder.push(job.name);
      },
    );

    await waitForEvents(worker, "completed", 3);

    expect(processedOrder).toEqual(["email-1", "email-2", "email-3"]);

    const counts = queue.getJobCounts();
    expect(counts.completed).toBe(3);
    expect(counts.waiting).toBe(0);
  });

  test("typed job data preserved through lifecycle", async () => {
    let receivedJob: JobBase<EmailJob> | null = null;

    const originalData: EmailJob = {
      to: "typed@example.com",
      subject: "Type Safety",
      body: "TypeScript is great",
    };

    queue.add("typed-job", originalData);

    worker = new bunmq.Worker<EmailJob>(
      "emails",
      async (job) => {
        receivedJob = job;
        expect(job.data.to).toBe("typed@example.com");
        expect(job.data.subject).toBe("Type Safety");
        expect(job.data.body).toBe("TypeScript is great");
      },
    );

    await waitForEvent(worker, "completed");

    expect(receivedJob).not.toBeNull();
    expect(receivedJob!.data).toEqual(originalData);
  });

  test("concurrent queue and worker with same db", async () => {
    const queue2 = new bunmq.Queue<EmailJob>("emails");

    const processedIds: string[] = [];

    const job1 = queue.add("from-queue-1", {
      to: "q1@example.com",
      subject: "Q1",
      body: "From queue 1",
    });

    const job2 = queue2.add("from-queue-2", {
      to: "q2@example.com",
      subject: "Q2",
      body: "From queue 2",
    });

    worker = new bunmq.Worker<EmailJob>(
      "emails",
      async (job) => {
        processedIds.push(job.id);
      },
    );

    await waitForEvents(worker, "completed", 2);

    expect(processedIds).toContain(job1.id);
    expect(processedIds).toContain(job2.id);

    const fromQueue1 = queue.getJob(job2.id);
    const fromQueue2 = queue2.getJob(job1.id);

    expect(fromQueue1!.status).toBe("completed");
    expect(fromQueue2!.status).toBe("completed");
  });

  test("queue isolation - different queues don't interfere", async () => {
    const otherQueue = new bunmq.Queue<{ value: number }>("other-queue");

    otherQueue.add("other-job", { value: 999 });
    queue.add("email-job", {
      to: "test@example.com",
      subject: "Test",
      body: "Body",
    });

    const emailProcessed: string[] = [];

    worker = new bunmq.Worker<EmailJob>(
      "emails",
      async (job) => {
        emailProcessed.push(job.name);
      },
    );

    await waitForEvent(worker, "completed");

    expect(emailProcessed).toEqual(["email-job"]);

    const otherJobs = otherQueue.getJobs("waiting");

    expect(otherJobs.length).toBe(1);

    otherQueue.clear();
  });
});
