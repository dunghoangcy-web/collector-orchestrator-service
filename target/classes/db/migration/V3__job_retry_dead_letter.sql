ALTER TABLE collector.crawl_job ALTER COLUMN max_attempts SET DEFAULT 3;

CREATE TABLE collector.job_dead_letter (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id            UUID NOT NULL UNIQUE REFERENCES collector.crawl_job(job_id) ON DELETE RESTRICT,
    source_id         UUID NOT NULL REFERENCES collector.source(id) ON DELETE RESTRICT,
    route             TEXT NOT NULL CHECK (route IN
        ('CRAWLER_NEWS','FACEBOOK_ADAPTER','FB_BROWSER_AGENT','GRAPH_API','SPECIALIZED')),
    reason_code       TEXT NOT NULL CHECK (reason_code IN
        ('NON_RETRYABLE_ERROR','RETRY_BUDGET_EXHAUSTED','CONTRACT_REJECTED',
         'MISSING_ERROR_CONTRACT','DISPATCH_UNRESOLVABLE')),
    error_code        TEXT,
    error_message     TEXT,
    attempts          INT NOT NULL CHECK (attempts >= 1),
    last_execution_id UUID REFERENCES collector.job_attempt(execution_id) ON DELETE RESTRICT,
    correlation_id    TEXT NOT NULL,
    last_summary_json JSONB,
    status            TEXT NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN','REDRIVEN','DISMISSED')),
    redriven_job_id   UUID REFERENCES collector.crawl_job(job_id) ON DELETE RESTRICT,
    resolved_by TEXT, resolved_note TEXT, resolved_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(), updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT job_dead_letter_resolution_shape CHECK (
        (status='OPEN' AND redriven_job_id IS NULL AND resolved_at IS NULL) OR
        (status='REDRIVEN' AND redriven_job_id IS NOT NULL AND resolved_at IS NOT NULL) OR
        (status='DISMISSED' AND redriven_job_id IS NULL AND resolved_at IS NOT NULL)),
    CONSTRAINT job_dead_letter_no_self_redrive CHECK (redriven_job_id IS NULL OR redriven_job_id <> job_id)
);
CREATE INDEX idx_collector_dlq_status_created ON collector.job_dead_letter(status, created_at DESC);
CREATE INDEX idx_collector_dlq_source ON collector.job_dead_letter(source_id, created_at DESC);

-- Bảng bằng chứng cho sự kiện Kafka không gán được vào attempt/job nào (hiện đang chỉ log.error rồi mất).
CREATE TABLE collector.rejected_event (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    topic TEXT NOT NULL, event_type TEXT, event_id UUID,
    reason_code TEXT NOT NULL CHECK (reason_code IN
        ('UNPARSEABLE_PAYLOAD','UNKNOWN_EXECUTION','STALE_ATTEMPT','NON_TERMINAL_STATUS')),
    correlation_id TEXT, error_message TEXT, payload TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_collector_rejected_event_created ON collector.rejected_event(created_at DESC);

-- Bao vệ chống defer vô hạn (phát hiện A1): nguồn không dispatchable hoặc route chưa cài
-- đặt hiện re-queue mãi mãi không tốn attempt và không bao giờ tới DLQ.
ALTER TABLE collector.crawl_job ADD COLUMN defer_count INT NOT NULL DEFAULT 0 CHECK (defer_count >= 0);
