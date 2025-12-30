import type { Database } from "bun:sqlite";
import { EventEmitter } from "events";
import { jobFromRow } from "./job";
import { Scheduler } from "./scheduler";
import { Signal } from "./signal";
import { calculateBackoff } from "./utils";
import type {
  JobProcessor,
  JobRow,
  JobSchedulerRow,
  RetryInfo,
  StopOptions,
  WorkerOptions,
} from "./types";

type ResolvedWorkerOptions = Required<Omit<WorkerOptions, "limiter">> & {
  limiter?: { max: number; duration: number };
};

const DEFAULT_POLL_INTERVAL = 100;
const DEFAULT_STALE_JOB_CHECK_INTERVAL = 30000;
const DEFAULT_JOB_TIMEOUT = 30000;
const DEFAULT_SCHEDULER_CHECK_INTERVAL = 1000;
const DEFAULT_MAX_STALLED_COUNT = 1;

export class Worker<T = unknown> extends EventEmitter {
  private options: ResolvedWorkerOptions;
  private unsubscribe: (() => void) | null = null;
  private wakeCount = 0;
  private timers = new Map<string, Timer>();

  running = false;
  processing: Promise<void> | null = null;

  constructor(
    private db: Database,
    readonly name: string,
    private processor: JobProcessor<T>,
    options?: WorkerOptions,
  ) {
    super();

    this.options = {
      pollInterval: options?.pollInterval ?? DEFAULT_POLL_INTERVAL,
      staleJobCheckInterval: options?.staleJobCheckInterval ?? DEFAULT_STALE_JOB_CHECK_INTERVAL,
      defaultJobTimeout: options?.defaultJobTimeout ?? DEFAULT_JOB_TIMEOUT,
      stalledAttemptsCounted: options?.stalledAttemptsCounted ?? true,
      maxStalledCount: options?.maxStalledCount ?? DEFAULT_MAX_STALLED_COUNT,
      schedulerCheckInterval: options?.schedulerCheckInterval ?? DEFAULT_SCHEDULER_CHECK_INTERVAL,
      autostart: options?.autostart !== false,
      limiter: options?.limiter,
    };

    if (this.options.autostart) {
      this.start();
    }
  }

  start(): void {
    if (this.running) return;

    this.running = true;

    this.unsubscribe = Signal.subscribe(this.name, () => this.wake());

    this.checkAndCreateScheduledJobs();
    this.poll();
    this.setTimer(
      "stale",
      () => this.checkAndRecoverStaleJobs(),
      this.options.staleJobCheckInterval,
    );
    this.setTimer(
      "scheduler",
      () => this.checkAndCreateScheduledJobs(),
      this.options.schedulerCheckInterval,
    );
  }

  async stop(options?: StopOptions): Promise<void> {
    const { graceful = true, timeout = 30000 } = options ?? {};

    this.running = false;

    if (this.unsubscribe) {
      this.unsubscribe();
      this.unsubscribe = null;
    }

    this.clearAllTimers();

    if (!graceful || !this.processing) {
      return;
    }

    if (timeout === 0) return;

    const timeoutPromise = new Promise<void>((resolve) => setTimeout(resolve, timeout));
    await Promise.race([this.processing, timeoutPromise]);
  }

  private wake(): void {
    if (!this.running) return;

    if (this.processing) {
      this.wakeCount++;
      return;
    }

    this.clearTimer("poll");
    this.poll();
  }

  private poll(): void {
    if (!this.running) return;

    let hadJob = false;

    this.processing = this.processNextJob()
      .then((result) => {
        hadJob = result;
      })
      .catch((err) => {
        this.emit("error", err);
      })
      .finally(() => {
        this.processing = null;

        if (!this.running) {
          this.emit("drain");
          return;
        }

        if (hadJob || this.wakeCount > 0) {
          if (this.wakeCount > 0) this.wakeCount--;
          this.poll();
        } else {
          this.setTimer("poll", () => this.poll(), this.options.pollInterval, false);
        }
      });
  }

  private async processNextJob(): Promise<boolean> {
    const jobRow = this.claimNextJob();
    if (!jobRow) return false;

    let job;
    try {
      job = jobFromRow<T>(jobRow);
    } catch {
      this.db.run(
        `UPDATE jobs SET status = 'failed', completed_at = ?, failed_reason = ? WHERE id = ?`,
        [Date.now(), "Corrupted job data", jobRow.id],
      );
      return true;
    }

    this.emit("active", job);

    try {
      const result = await this.processor(job);
      const completedRow = this.markCompleted(jobRow.id, result);

      if (completedRow) {
        this.emit("completed", jobFromRow<T>(completedRow), result);
        Signal.emitJobComplete(jobRow.id, result);
      }
    } catch (err) {
      const error = err instanceof Error ? err : new Error(String(err));
      this.handleFailure(jobRow, error);
    }

    return true;
  }

  private claimNextJob(): JobRow | null {
    const now = Date.now();

    const claimTransaction = this.db.transaction(() => {
      if (this.options.limiter && !this.tryConsumeRateLimit(now)) {
        return null;
      }

      const job = this.db
        .query<JobRow, [number, string, number]>(
          `UPDATE jobs SET status = 'active', attempts = attempts + 1, processed_at = ?
           WHERE id = (
             SELECT id FROM jobs
             WHERE queue_name = ?
             AND status = 'waiting'
             AND (available_at IS NULL OR available_at <= ?)
             ORDER BY priority DESC, created_at ASC
             LIMIT 1
           )
           RETURNING *`,
        )
        .get(now, this.name, now);

      if (!job) {
        if (this.options.limiter) this.rollbackRateLimit();
        return null;
      }

      return job;
    });

    return claimTransaction();
  }

  private tryConsumeRateLimit(now: number): boolean {
    if (!this.options.limiter) return true;

    const { max, duration } = this.options.limiter;

    const row = this.db
      .query<{ window_start: number; job_count: number }, [string]>(
        "SELECT window_start, job_count FROM rate_limit_windows WHERE queue_name = ?",
      )
      .get(this.name);

    if (!row || now - row.window_start >= duration) {
      this.db.run(
        "INSERT OR REPLACE INTO rate_limit_windows (queue_name, window_start, job_count) VALUES (?, ?, 1)",
        [this.name, now],
      );
      return true;
    }

    if (row.job_count >= max) return false;

    const result = this.db.run(
      `UPDATE rate_limit_windows SET job_count = job_count + 1 WHERE queue_name = ? AND job_count < ?`,
      [this.name, max],
    );

    return result.changes > 0;
  }

  private rollbackRateLimit(): void {
    if (!this.options.limiter) return;

    this.db.run(
      `UPDATE rate_limit_windows SET job_count = CASE WHEN job_count > 0 THEN job_count - 1 ELSE 0 END WHERE queue_name = ?`,
      [this.name],
    );
  }

  private markCompleted(jobId: string, result: unknown): JobRow | null {
    return this.db
      .query<JobRow, [number, string, string]>(
        `UPDATE jobs SET status = 'completed', completed_at = ?, return_value = ? WHERE id = ? RETURNING *`,
      )
      .get(Date.now(), JSON.stringify(result), jobId);
  }

  private handleFailure(jobRow: JobRow, error: Error): void {
    const now = Date.now();

    if (jobRow.attempts >= jobRow.max_attempts) {
      this.failJob(jobRow.id, error.message, error.stack ?? null);
      return;
    }

    const backoffDelay = calculateBackoff(jobRow.attempts, {
      type: jobRow.backoff_type as "exponential" | "fixed",
      delay: jobRow.backoff_delay,
    });
    const nextRetryAt = now + backoffDelay;

    const row = this.db
      .query<JobRow, [number, string, string | null, string]>(
        `UPDATE jobs SET status = 'waiting', available_at = ?, failed_reason = ?, stacktrace = ?
         WHERE id = ? RETURNING *`,
      )
      .get(nextRetryAt, error.message, error.stack ?? null, jobRow.id);

    if (row) {
      const retryInfo: RetryInfo = {
        attempt: jobRow.attempts,
        maxAttempts: jobRow.max_attempts,
        nextRetryAt: new Date(nextRetryAt),
        delay: backoffDelay,
      };
      this.emit("retrying", jobFromRow<T>(row), error, retryInfo);
    }
  }

  private failJob(
    jobId: string,
    reason: string,
    stacktrace: string | null,
    stallCount?: number,
  ): void {
    const now = Date.now();
    const params = [now, reason, stacktrace];

    let query = `UPDATE jobs SET status = 'failed', completed_at = ?, failed_reason = ?, stacktrace = ?`;

    if (stallCount !== undefined) {
      query += `, stall_count = ?`;
      params.push(stallCount);
    }

    query += ` WHERE id = ? RETURNING *`;

    params.push(jobId);

    const row = this.db.query(query).get(...params) as JobRow | null;

    if (row) {
      const error = new Error(reason);
      this.emit("failed", jobFromRow<T>(row), error);
      Signal.emitJobComplete(jobId, null, error);
    }
  }

  private checkAndRecoverStaleJobs(): void {
    const now = Date.now();

    const staleJobs = this.db
      .query<JobRow, [string, number, number, number]>(
        `SELECT * FROM jobs
         WHERE queue_name = ?
         AND status = 'active'
         AND processed_at IS NOT NULL
         AND (
           (job_timeout IS NOT NULL AND ? - processed_at > job_timeout)
           OR (job_timeout IS NULL AND ? - processed_at > ?)
         )`,
      )
      .all(this.name, now, now, this.options.defaultJobTimeout);

    for (const job of staleJobs) {
      if (this.recoverStaleJob(job, now)) {
        this.emit("stalled", jobFromRow<T>(job));
      }
    }
  }

  private recoverStaleJob(jobRow: JobRow, now: number): boolean {
    const newStallCount = jobRow.stall_count + 1;

    if (newStallCount > this.options.maxStalledCount) {
      this.failJob(
        jobRow.id,
        `Job stalled ${newStallCount} times (max: ${this.options.maxStalledCount})`,
        null,
        newStallCount,
      );
      return false;
    }

    const newAttempts = this.options.stalledAttemptsCounted ? jobRow.attempts : jobRow.attempts - 1;

    if (this.options.stalledAttemptsCounted && newAttempts >= jobRow.max_attempts) {
      this.failJob(jobRow.id, "Job stalled and exceeded max attempts", null, newStallCount);
      return false;
    }

    const backoffDelay = calculateBackoff(newAttempts, {
      type: jobRow.backoff_type as "exponential" | "fixed",
      delay: jobRow.backoff_delay,
    });

    this.db.run(
      `UPDATE jobs SET status = 'waiting', stall_count = ?, attempts = ?, available_at = ?, failed_reason = ?
       WHERE id = ?`,
      [newStallCount, newAttempts, now + backoffDelay, "Recovered from stalled state", jobRow.id],
    );

    return true;
  }

  private checkAndCreateScheduledJobs(): void {
    const now = Date.now();
    let created = 0;

    while (true) {
      const claimed = this.db
        .query<JobSchedulerRow, [number, string, number]>(
          `UPDATE job_schedulers
           SET next_run_at = NULL, updated_at = ?
           WHERE id = (
             SELECT s.id FROM job_schedulers s
             WHERE s.queue_name = ?
             AND s.next_run_at IS NOT NULL
             AND s.next_run_at <= ?
             AND (
               s.current_job_id IS NULL
               OR NOT EXISTS (
                 SELECT 1 FROM jobs j
                 WHERE j.id = s.current_job_id
                 AND j.status IN ('waiting', 'active')
               )
             )
             LIMIT 1
           )
           RETURNING *`,
        )
        .get(now, this.name, now);

      if (!claimed) break;

      const jobId = Scheduler.createJob(this.db, claimed, this.name, now, {
        attempts: 1,
        backoffType: "exponential",
        backoffDelay: 1000,
        timeout: null,
      });

      if (jobId) created++;
    }

    if (created > 0) {
      this.wake();
    }
  }

  private setTimer(name: string, callback: () => void, interval: number, repeat = true): void {
    this.clearTimer(name);

    this.timers.set(
      name,
      setTimeout(() => {
        if (!this.running) return;

        callback();

        if (repeat) {
          this.setTimer(name, callback, interval);
        }
      }, interval),
    );
  }

  private clearTimer(name: string): void {
    const timer = this.timers.get(name);

    if (timer) {
      clearTimeout(timer);

      this.timers.delete(name);
    }
  }

  private clearAllTimers(): void {
    for (const timer of this.timers.values()) {
      clearTimeout(timer);
    }

    this.timers.clear();
  }
}
