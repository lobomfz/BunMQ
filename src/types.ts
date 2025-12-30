import type { Database } from "bun:sqlite";

export type JobStatusType = "waiting" | "active" | "completed" | "failed";

export interface BackoffOptions {
  type: "exponential" | "fixed";
  delay: number;
}

export interface JobOptions {
  attempts?: number;
  backoff?: BackoffOptions;
  priority?: number;
  timeout?: number;
  delay?: number;
}

export interface QueueOptions {
  options?: {
    attempts?: number;
    backoff?: BackoffOptions;
    timeout?: number;
  };
}

export interface WorkerOptions {
  pollInterval?: number;
  autostart?: boolean;
  staleJobCheckInterval?: number;
  defaultJobTimeout?: number;
  stalledAttemptsCounted?: boolean;
  maxStalledCount?: number;
  schedulerCheckInterval?: number;
  limiter?: {
    max: number;
    duration: number;
  };
}

export interface StopOptions {
  graceful?: boolean;
  timeout?: number;
}

export interface WaitOptions {
  pollingInterval?: number;
  timeout?: number;
}

export interface RetryInfo {
  readonly attempt: number;
  readonly maxAttempts: number;
  readonly nextRetryAt: Date;
  readonly delay: number;
}

export interface JobRow {
  id: string;
  queue_name: string;
  name: string;
  data: string;
  status: JobStatusType;
  priority: number;
  created_at: number;
  processed_at: number | null;
  completed_at: number | null;
  attempts: number;
  max_attempts: number;
  backoff_type: string;
  backoff_delay: number;
  available_at: number | null;
  job_timeout: number | null;
  stall_count: number;
  failed_reason: string | null;
  stacktrace: string | null;
  return_value: string | null;
  scheduler_id: string | null;
}

export interface JobBase<T = unknown> {
  readonly id: string;
  readonly name: string;
  readonly data: T;
  readonly priority: number;
  readonly attempts: number;
  readonly maxAttempts: number;
  readonly status: JobStatusType;
  readonly createdAt: Date;
  readonly processedAt: Date | null;
  readonly completedAt: Date | null;
  readonly timeout: number | null;
  readonly stallCount: number;
  readonly failedReason: string | null;
  readonly returnValue: unknown;
  readonly schedulerId: string | null;
}

export type JobProcessor<T = unknown, R = unknown> = (job: JobBase<T>) => Promise<R> | R;

export interface WorkerEvents<T = unknown> {
  completed: (job: JobBase<T>, result: unknown) => void;
  failed: (job: JobBase<T>, error: Error) => void;
  error: (error: Error) => void;
  active: (job: JobBase<T>) => void;
  retrying: (job: JobBase<T>, error: Error, retryInfo: RetryInfo) => void;
  stalled: (job: JobBase<T>) => void;
  drain: () => void;
}

export interface RepeatOptions {
  pattern?: string | null;
  every?: number | null;
  tz?: string | null;
  startDate?: Date | number | null;
  endDate?: Date | number | null;
  limit?: number | null;
  immediately?: boolean | null;
}

export interface JobSchedulerTemplate<T = unknown> {
  name: string;
  data?: T;
  opts?: JobOptions;
}

export interface JobScheduler<T = unknown> {
  readonly id: string;
  readonly pattern: string | null;
  readonly every: number | null;
  readonly timezone: string | null;
  readonly startDate: Date | null;
  readonly endDate: Date | null;
  readonly limit: number | null;
  readonly immediately: boolean;
  readonly jobName: string;
  readonly jobData: T;
  readonly jobOpts: JobOptions;
  readonly runCount: number;
  readonly nextRunAt: Date | null;
  readonly lastRunAt: Date | null;
  readonly currentJobId: string | null;
  readonly createdAt: Date;
  readonly updatedAt: Date;
}

export interface JobSchedulerRow {
  id: string;
  queue_name: string;
  pattern: string | null;
  every: number | null;
  timezone: string | null;
  start_date: number | null;
  end_date: number | null;
  run_limit: number | null;
  immediately: number;
  job_name: string;
  job_data: string;
  job_opts: string;
  run_count: number;
  next_run_at: number | null;
  last_run_at: number | null;
  current_job_id: string | null;
  created_at: number;
  updated_at: number;
}

export interface BunMQOptions {
  db: Database;
}

export interface ScheduleOptions<T = unknown> {
  cron?: string;
  every?: number;
  tz?: string;
  data?: T;
  opts?: JobOptions;
  startDate?: Date | number;
  endDate?: Date | number;
  limit?: number;
  immediately?: boolean;
}

export interface SchedulerJobDefaults {
  attempts: number;
  backoffType: string;
  backoffDelay: number;
  timeout: number | null;
}
