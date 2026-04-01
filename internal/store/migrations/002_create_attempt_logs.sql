CREATE TABLE IF NOT EXISTS attempt_logs (
    id          BIGSERIAL   PRIMARY KEY,
    job_id      TEXT        NOT NULL REFERENCES jobs(id),
    attempt     INT         NOT NULL,
    worker_id   TEXT        NOT NULL DEFAULT '',
    started_at  TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL,
    error       TEXT        NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_attempt_logs_job_id ON attempt_logs(job_id);
