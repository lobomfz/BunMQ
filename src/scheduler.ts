import type { Database } from "bun:sqlite";
import { Cron } from "croner";
import type {
  JobOptions,
  JobScheduler,
  JobSchedulerRow,
  RepeatOptions,
  SchedulerJobDefaults,
} from "./types";

function toTimestamp(value: Date | number | null | undefined): number | null {
  if (value == null) return null;
  return value instanceof Date ? value.getTime() : value;
}

export const Scheduler = {
  validate(options: RepeatOptions): void {
    if (options.pattern && options.every) {
      throw new Error("Cannot specify both 'pattern' and 'every'");
    }

    if (!options.pattern && !options.every) {
      throw new Error("Must specify either 'pattern' or 'every'");
    }

    if (options.pattern) {
      try {
        new Cron(options.pattern, { timezone: options.tz ?? undefined });
      } catch {
        throw new Error(`Invalid cron pattern: ${options.pattern}`);
      }
    }

    if (options.every != null && options.every <= 0) {
      throw new Error("'every' must be a positive number");
    }

    if (options.limit != null && options.limit <= 0) {
      throw new Error("'limit' must be a positive number");
    }
  },

  calculateNextRunAt(options: RepeatOptions, fromDate: Date = new Date()): number | null {
    const now = fromDate.getTime();
    const endMs = toTimestamp(options.endDate);

    if (endMs != null && now >= endMs) {
      return null;
    }

    let nextMs: number;

    if (options.pattern) {
      const cron = new Cron(options.pattern, { timezone: options.tz ?? undefined });
      const nextDate = cron.nextRun(fromDate);
      if (!nextDate) return null;
      nextMs = nextDate.getTime();
    } else if (options.every) {
      nextMs = now + options.every;
    } else {
      throw new Error("Either 'pattern' or 'every' must be specified");
    }

    const startMs = toTimestamp(options.startDate);
    if (startMs != null && nextMs < startMs) {
      nextMs = startMs;
    }

    if (endMs != null && nextMs > endMs) {
      return null;
    }

    return nextMs;
  },

  fromRow<T>(row: JobSchedulerRow): JobScheduler<T> {
    return {
      id: row.id,
      pattern: row.pattern,
      every: row.every,
      timezone: row.timezone,
      startDate: row.start_date ? new Date(row.start_date) : null,
      endDate: row.end_date ? new Date(row.end_date) : null,
      limit: row.run_limit,
      immediately: row.immediately === 1,
      jobName: row.job_name,
      jobData: JSON.parse(row.job_data) as T,
      jobOpts: JSON.parse(row.job_opts) as JobOptions,
      runCount: row.run_count,
      nextRunAt: row.next_run_at ? new Date(row.next_run_at) : null,
      lastRunAt: row.last_run_at ? new Date(row.last_run_at) : null,
      currentJobId: row.current_job_id,
      createdAt: new Date(row.created_at),
      updatedAt: new Date(row.updated_at),
    };
  },

  clearNextRun(db: Database, schedulerId: string, now: number): void {
    db.run("UPDATE job_schedulers SET next_run_at = NULL, updated_at = ? WHERE id = ?", [
      now,
      schedulerId,
    ]);
  },

  createJob(
    db: Database,
    scheduler: JobSchedulerRow,
    queueName: string,
    now: number,
    defaults: SchedulerJobDefaults,
  ): string | null {
    const limitReached = scheduler.run_limit != null && scheduler.run_count >= scheduler.run_limit;
    const expired = scheduler.end_date != null && now > scheduler.end_date;

    if (limitReached || expired) {
      this.clearNextRun(db, scheduler.id, now);
      return null;
    }

    const jobOpts: JobOptions = JSON.parse(scheduler.job_opts);
    const jobId = crypto.randomUUID();

    db.run(
      `INSERT INTO jobs (
        id, queue_name, name, data, status, priority, created_at,
        max_attempts, backoff_type, backoff_delay, job_timeout, scheduler_id
      ) VALUES (?, ?, ?, ?, 'waiting', ?, ?, ?, ?, ?, ?, ?)`,
      [
        jobId,
        queueName,
        scheduler.job_name,
        scheduler.job_data,
        jobOpts.priority ?? 0,
        now,
        jobOpts.attempts ?? defaults.attempts,
        jobOpts.backoff?.type ?? defaults.backoffType,
        jobOpts.backoff?.delay ?? defaults.backoffDelay,
        jobOpts.timeout ?? defaults.timeout,
        scheduler.id,
      ],
    );

    const nextRunAt = this.calculateNextRunAt(
      {
        pattern: scheduler.pattern,
        every: scheduler.every,
        tz: scheduler.timezone,
        startDate: scheduler.start_date,
        endDate: scheduler.end_date,
      },
      new Date(now),
    );

    db.run(
      `UPDATE job_schedulers SET
        run_count = run_count + 1,
        last_run_at = ?,
        current_job_id = ?,
        next_run_at = ?,
        updated_at = ?
      WHERE id = ?`,
      [now, jobId, nextRunAt, now, scheduler.id],
    );

    return jobId;
  },
};
