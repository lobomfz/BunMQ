import type { Database } from "bun:sqlite";
import { Job, jobFromRow } from "./job";
import { Scheduler } from "./scheduler";
import { Signal } from "./signal";
import type {
  JobBase,
  JobOptions,
  JobRow,
  JobScheduler,
  JobSchedulerRow,
  JobSchedulerTemplate,
  JobStatusType,
  QueueOptions,
  RepeatOptions,
  ScheduleOptions,
} from "./types";

const DEFAULT_ATTEMPTS = 1;
const DEFAULT_BACKOFF_TYPE = "exponential";
const DEFAULT_BACKOFF_DELAY = 1000;

type ResolvedQueueOptions = {
  attempts: number;
  backoff: { type: "exponential" | "fixed"; delay: number };
  timeout: number | null;
};

export class Queue<T = unknown> {
  private options: ResolvedQueueOptions;

  constructor(
    private db: Database,
    readonly name: string,
    options?: QueueOptions,
  ) {
    this.options = {
      attempts: options?.options?.attempts ?? DEFAULT_ATTEMPTS,
      backoff: {
        type: options?.options?.backoff?.type ?? DEFAULT_BACKOFF_TYPE,
        delay: options?.options?.backoff?.delay ?? DEFAULT_BACKOFF_DELAY,
      },
      timeout: options?.options?.timeout ?? null,
    };
  }

  add<R = unknown>(name: string, data: T, options?: JobOptions) {
    const id = crypto.randomUUID();
    const now = Date.now();
    const maxAttempts = options?.attempts ?? this.options.attempts;
    const backoffType = options?.backoff?.type ?? this.options.backoff.type;
    const backoffDelay = options?.backoff?.delay ?? this.options.backoff.delay;
    const priority = options?.priority ?? 0;
    const timeout = options?.timeout ?? this.options.timeout;
    const processAt = options?.delay ? now + options.delay : null;

    this.db.run(
      `
      INSERT INTO jobs (
        id, queue_name, name, data, status, priority, created_at,
        max_attempts, backoff_type, backoff_delay, job_timeout, available_at
      ) VALUES (?, ?, ?, ?, 'waiting', ?, ?, ?, ?, ?, ?, ?)
    `,
      [
        id,
        this.name,
        name,
        JSON.stringify(data),
        priority,
        now,
        maxAttempts,
        backoffType,
        backoffDelay,
        timeout,
        processAt,
      ],
    );

    Signal.emit(this.name);

    const jobData = this.getJob(id)!;

    return new Job<T, R>(jobData, this.db, this.name);
  }

  getJob(id: string): JobBase<T> | null {
    const row = this.db
      .query<JobRow, [string, string]>("SELECT * FROM jobs WHERE id = ? AND queue_name = ?")
      .get(id, this.name);

    if (!row) return null;

    return jobFromRow<T>(row);
  }

  getJobs(status?: JobStatusType): JobBase<T>[] {
    let query = "SELECT * FROM jobs WHERE queue_name = ?";

    const params: string[] = [this.name];

    if (status) {
      query += " AND status = ?";
      params.push(status);
    }

    query += " ORDER BY created_at";

    const rows = this.db.query<JobRow, string[]>(query).all(...params);

    return rows.map((row) => jobFromRow<T>(row));
  }

  getJobCounts(): Record<JobStatusType, number> {
    const result = this.db
      .query<{ status: JobStatusType; count: number }, [string]>(
        "SELECT status, COUNT(*) as count FROM jobs WHERE queue_name = ? GROUP BY status",
      )
      .all(this.name);

    const counts = {
      waiting: 0,
      active: 0,
      completed: 0,
      failed: 0,
    };

    for (const row of result) {
      counts[row.status] = row.count;
    }

    return counts;
  }

  clear(): void {
    this.db.run("DELETE FROM jobs WHERE queue_name = ?", [this.name]);
    this.db.run("DELETE FROM job_schedulers WHERE queue_name = ?", [this.name]);
  }

  schedule<D = T>(id: string, options: ScheduleOptions<D>): Job<D> | null {
    const repeat: RepeatOptions = {
      pattern: options.cron ?? null,
      every: options.every ?? null,
      tz: options.tz ?? null,
      startDate: options.startDate ?? null,
      endDate: options.endDate ?? null,
      limit: options.limit ?? null,
      immediately: options.immediately ?? null,
    };

    const template: JobSchedulerTemplate<D> = {
      name: id,
      data: options.data,
      opts: options.opts,
    };

    return this.upsertJobSchedulerInternal(id, repeat, template);
  }

  private upsertJobSchedulerInternal<D = T>(
    schedulerId: string,
    repeat: RepeatOptions,
    template?: JobSchedulerTemplate<D>,
  ): Job<D> | null {
    Scheduler.validate(repeat);

    const now = Date.now();
    const jobName = template?.name ?? "scheduled-job";
    const jobData = template?.data ?? ({} as D);
    const jobOpts = template?.opts ?? {};
    const nextRunAt = repeat.immediately ? now : Scheduler.calculateNextRunAt(repeat, new Date(now));

    const startDate =
      repeat.startDate instanceof Date ? repeat.startDate.getTime() : (repeat.startDate ?? null);
    const endDate =
      repeat.endDate instanceof Date ? repeat.endDate.getTime() : (repeat.endDate ?? null);

    this.db.run(
      `INSERT INTO job_schedulers (
        id, queue_name, pattern, every, timezone, start_date, end_date,
        run_limit, immediately, job_name, job_data, job_opts,
        run_count, next_run_at, last_run_at, current_job_id,
        created_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, NULL, NULL, ?, ?)
      ON CONFLICT(id) DO UPDATE SET
        pattern = excluded.pattern,
        every = excluded.every,
        timezone = excluded.timezone,
        start_date = excluded.start_date,
        end_date = excluded.end_date,
        run_limit = excluded.run_limit,
        immediately = excluded.immediately,
        job_name = excluded.job_name,
        job_data = excluded.job_data,
        job_opts = excluded.job_opts,
        next_run_at = excluded.next_run_at,
        updated_at = excluded.updated_at`,
      [
        schedulerId,
        this.name,
        repeat.pattern ?? null,
        repeat.every ?? null,
        repeat.tz ?? null,
        startDate,
        endDate,
        repeat.limit ?? null,
        repeat.immediately ? 1 : 0,
        jobName,
        JSON.stringify(jobData),
        JSON.stringify(jobOpts),
        nextRunAt,
        now,
        now,
      ],
    );

    if (repeat.immediately) {
      const jobId = this.createScheduledJobInternal(schedulerId, now);

      if (jobId) {
        Signal.emit(this.name);
        return this.getJob(jobId) as Job<D> | null;
      }
    }

    return null;
  }

  removeJobScheduler(schedulerId: string): boolean {
    const result = this.db.run("DELETE FROM job_schedulers WHERE id = ? AND queue_name = ?", [
      schedulerId,
      this.name,
    ]);

    return result.changes > 0;
  }

  getJobScheduler(schedulerId: string): JobScheduler<T> | null {
    const row = this.db
      .query<JobSchedulerRow, [string, string]>(
        "SELECT * FROM job_schedulers WHERE id = ? AND queue_name = ?",
      )
      .get(schedulerId, this.name);

    if (!row) return null;

    return Scheduler.fromRow<T>(row);
  }

  getJobSchedulers(): JobScheduler<T>[] {
    const rows = this.db
      .query<JobSchedulerRow, [string]>(
        "SELECT * FROM job_schedulers WHERE queue_name = ? ORDER BY created_at",
      )
      .all(this.name);

    return rows.map((row) => Scheduler.fromRow<T>(row)) as any;
  }

  createScheduledJobInternal(schedulerId: string, now: number): string | null {
    const scheduler = this.db
      .query<JobSchedulerRow, [string, string]>(
        "SELECT * FROM job_schedulers WHERE id = ? AND queue_name = ?",
      )
      .get(schedulerId, this.name);

    if (!scheduler) return null;

    return Scheduler.createJob(this.db, scheduler, this.name, now, {
      attempts: this.options.attempts,
      backoffType: this.options.backoff.type,
      backoffDelay: this.options.backoff.delay,
      timeout: this.options.timeout,
    });
  }
}
