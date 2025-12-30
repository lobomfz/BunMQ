# BunMQ

SQLite-backed job queue for Bun.

## Install

```bash
bun add @lobomfz/bunmq
```

## Usage

```ts
import { Database } from "bun:sqlite";
import { BunMQ } from "@lobomfz/bunmq";

const db = new Database("./jobs.db");
const { Queue, Worker } = new BunMQ({ db });

// Add a job with retry
const queue = new Queue("emails");
queue.add("send-welcome", { to: "user@example.com" }, {
  attempts: 3,
  backoff: { type: "exponential", delay: 1000 },
});

// Process jobs
new Worker("emails", async (job) => {
  await sendEmail(job.data.to);
});
```
