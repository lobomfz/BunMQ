import type { Database } from "bun:sqlite";

const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    queue_name TEXT NOT NULL,
    name TEXT NOT NULL,
    data TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'waiting',
    priority INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    processed_at INTEGER,
    completed_at INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 1,
    backoff_type TEXT DEFAULT 'exponential',
    backoff_delay INTEGER DEFAULT 1000,
    available_at INTEGER,
    job_timeout INTEGER,
    stall_count INTEGER NOT NULL DEFAULT 0,
    failed_reason TEXT,
    stacktrace TEXT,
    return_value TEXT,
    scheduler_id TEXT
);

CREATE INDEX IF NOT EXISTS idx_jobs_queue_status
    ON jobs(queue_name, status);

CREATE INDEX IF NOT EXISTS idx_jobs_queue_waiting
    ON jobs(queue_name, status, priority DESC, created_at)
    WHERE status = 'waiting';

CREATE INDEX IF NOT EXISTS idx_jobs_available
    ON jobs(queue_name, available_at)
    WHERE status = 'waiting' AND available_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_jobs_active_stale
    ON jobs(queue_name, status, processed_at)
    WHERE status = 'active';

CREATE INDEX IF NOT EXISTS idx_jobs_scheduler
    ON jobs(scheduler_id)
    WHERE scheduler_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_jobs_queue_name
    ON jobs(queue_name);

CREATE TABLE IF NOT EXISTS job_schedulers (
    id TEXT PRIMARY KEY,
    queue_name TEXT NOT NULL,
    pattern TEXT,
    every INTEGER,
    timezone TEXT,
    start_date INTEGER,
    end_date INTEGER,
    run_limit INTEGER,
    immediately INTEGER NOT NULL DEFAULT 0,
    job_name TEXT NOT NULL,
    job_data TEXT NOT NULL DEFAULT '{}',
    job_opts TEXT NOT NULL DEFAULT '{}',
    run_count INTEGER NOT NULL DEFAULT 0,
    next_run_at INTEGER,
    last_run_at INTEGER,
    current_job_id TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_schedulers_queue
    ON job_schedulers(queue_name);

CREATE INDEX IF NOT EXISTS idx_schedulers_next_run
    ON job_schedulers(queue_name, next_run_at)
    WHERE next_run_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS rate_limit_windows (
    queue_name TEXT PRIMARY KEY,
    window_start INTEGER NOT NULL,
    job_count INTEGER NOT NULL DEFAULT 0
);
`;

export function ensureSchema(db: Database): void {
  db.run(SCHEMA_SQL);
}
