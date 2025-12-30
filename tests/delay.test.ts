import { Database } from "bun:sqlite";
import { beforeEach, describe, expect, test } from "bun:test";
import { BunMQ } from "../src/bunmq";
import { createTestDbPath, waitForEvent } from "./helpers";

describe("Delayed Jobs", () => {
  let bunmq: BunMQ;

  beforeEach(() => {
    const db = new Database(createTestDbPath());
    bunmq = new BunMQ({ db });
  });


  test("job with delay is not processed immediately", async () => {
    const queue = new bunmq.Queue<{ value: number }>("test");
    const worker = new bunmq.Worker<{ value: number }>("test", async () => "done", {
      pollInterval: 10,
    });

    const job = queue.add("delayed", { value: 1 }, { delay: 500 });

    // Wait a bit - job should NOT be processed
    await Bun.sleep(30);

    const found = queue.getJob(job.id);
    expect(found?.status).toBe("waiting");

    await worker.stop();
  });

  test("job with delay is processed after delay expires", async () => {
    const queue = new bunmq.Queue<{ value: number }>("test");
    const worker = new bunmq.Worker<{ value: number }>("test", async () => "done", {
      pollInterval: 5,
    });

    queue.add("delayed", { value: 1 }, { delay: 20 });

    const completed = await waitForEvent(worker, "completed", 200);
    expect(completed).toBeDefined();

    await worker.stop();
  });
});
