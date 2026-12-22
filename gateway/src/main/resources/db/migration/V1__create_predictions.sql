CREATE TABLE predictions (
    id               UUID PRIMARY KEY,
    idempotency_key  TEXT UNIQUE,
    status           TEXT NOT NULL CHECK (status IN ('QUEUED', 'RUNNING', 'DONE', 'FAILED')),
    features         JSONB NOT NULL,
    result           JSONB,
    error            TEXT,
    attempts         INT NOT NULL DEFAULT 0,
    worker_id        TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at     TIMESTAMPTZ
);

-- The sweeper looks for jobs stuck in QUEUED (e.g. the Redis push was lost).
CREATE INDEX predictions_queued_idx ON predictions (updated_at) WHERE status = 'QUEUED';
