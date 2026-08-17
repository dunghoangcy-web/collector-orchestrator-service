ALTER TABLE collector.source
    ADD COLUMN consecutive_job_failures INT NOT NULL DEFAULT 0 CHECK (consecutive_job_failures >= 0),
    ADD COLUMN failure_threshold INT NOT NULL DEFAULT 5 CHECK (failure_threshold BETWEEN 1 AND 100);

CREATE TABLE collector.source_status_history (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_id UUID NOT NULL REFERENCES collector.source(id) ON DELETE CASCADE,
    from_status TEXT CHECK (from_status IS NULL OR from_status IN ('DRAFT','ACTIVE','PAUSED','ERROR','DISABLED')),
    to_status TEXT NOT NULL CHECK (to_status IN ('DRAFT','ACTIVE','PAUSED','ERROR','DISABLED')),
    reason TEXT NOT NULL CHECK (reason IN ('MANUAL','FAILURE_THRESHOLD','SYSTEM')),
    actor TEXT,
    note TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_collector_source_status_history_source
    ON collector.source_status_history(source_id, created_at DESC);
