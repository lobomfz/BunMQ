import type { Database } from "bun:sqlite";
import { Signal } from "./signal";
import type { JobBase, JobRow, WaitOptions } from "./types";

const DEFAULT_POLLING_INTERVAL = 100;

function safeJsonParse<T>(json: string, fallback: T) {
  try {
    return JSON.parse(json) as T;
  } catch {
    return fallback;
  }
}

export function jobFromRow<T>(row: JobRow): JobBase<T> {
  const data = JSON.parse(row.data) as T;

  return {
    id: row.id,
    name: row.name,
    data,
    priority: row.priority,
    attempts: row.attempts,
    maxAttempts: row.max_attempts,
    status: row.status,
    createdAt: new Date(row.created_at),
    processedAt: row.processed_at ? new Date(row.processed_at) : null,
    completedAt: row.completed_at ? new Date(row.completed_at) : null,
    timeout: row.job_timeout,
    stallCount: row.stall_count,
    failedReason: row.failed_reason,
    returnValue: row.return_value ? safeJsonParse(row.return_value, null) : null,
    schedulerId: row.scheduler_id,
  };
}

// oxlint-disable-next-line no-unsafe-declaration-merging
export interface Job<T = unknown> extends JobBase<T> {}

export class Job<T = unknown, R = unknown> {
  constructor(
    base: JobBase<T>,
    private db: Database,
    private queueName: string,
  ) {
    Object.assign(this, base);
  }

  waitUntilFinished(options?: WaitOptions): Promise<R> {
    const { pollingInterval = DEFAULT_POLLING_INTERVAL, timeout = 0 } = options ?? {};

    return new Promise((resolve, reject) => {
      switch (this.status) {
        case "completed":
          return resolve(this.returnValue as R);
        case "failed":
          return reject(new Error(this.failedReason ?? "JOB_FAILED"));
      }

      const startTime = Date.now();
      let pollTimer: Timer | null = null;

      const cleanup = () => {
        if (pollTimer) clearInterval(pollTimer);
        unsubscribe();
      };

      const unsubscribe = Signal.onJobComplete(this.id, (result, error) => {
        cleanup();
        if (error) {
          reject(error);
          return;
        }
        resolve(result as R);
      });

      pollTimer = setInterval(() => {
        if (timeout > 0 && Date.now() - startTime > timeout) {
          cleanup();
          reject(new Error("TIMEOUT"));
          return;
        }

        const row = this.db
          .query<JobRow, [string, string]>("SELECT * FROM jobs WHERE id = ? AND queue_name = ?")
          .get(this.id, this.queueName);

        if (!row) {
          cleanup();
          reject(new Error("JOB_NOT_FOUND"));
          return;
        }

        switch (row.status) {
          case "completed":
            cleanup();
            resolve(row.return_value ? JSON.parse(row.return_value) : null);
            return;
          case "failed":
            cleanup();
            reject(new Error(row.failed_reason ?? "JOB_FAILED"));
        }
      }, pollingInterval);
    });
  }
}
