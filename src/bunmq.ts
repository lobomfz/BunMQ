import { Queue } from "./queue";
import { ensureSchema } from "./schema";
import { Worker } from "./worker";
import type { BunMQOptions, JobProcessor, QueueOptions, WorkerOptions } from "./types";

export class BunMQ {
  Queue: new <T = unknown>(name: string, opts?: QueueOptions) => Queue<T>;
  Worker: new <T = unknown>(
    name: string,
    processor: JobProcessor<T>,
    opts?: WorkerOptions,
  ) => Worker<T>;

  constructor(options: BunMQOptions) {
    ensureSchema(options.db);

    this.Queue = class<T = unknown> extends Queue<T> {
      constructor(name: string, opts?: QueueOptions) {
        super(options.db, name, opts);
      }
    };

    this.Worker = class<T = unknown> extends Worker<T> {
      constructor(name: string, processor: JobProcessor<T>, opts?: WorkerOptions) {
        super(options.db, name, processor, opts);
      }
    };
  }
}
