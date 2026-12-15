ALTER TABLE jobs ADD COLUMN next_run_at TIMESTAMPTZ;

CREATE INDEX idx_jobs_retry_due ON jobs (next_run_at) WHERE status = 'RETRY_WAIT';