CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE SCHEMA IF NOT EXISTS collector;

CREATE TABLE collector.source (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL,
    source_type TEXT NOT NULL CHECK (source_type IN ('NEWSPAPER','NEWS_SITE','SOCIAL_MEDIA','OTHER')),
    base_url TEXT NOT NULL,
    allowed_domains TEXT[] NOT NULL CHECK (array_length(allowed_domains, 1) >= 1),
    status TEXT NOT NULL DEFAULT 'DRAFT' CHECK (status IN ('DRAFT','ACTIVE','PAUSED','ERROR','DISABLED')),
    crawl_method TEXT NOT NULL DEFAULT 'SITE_PROFILE_RULE' CHECK (crawl_method IN ('SITE_PROFILE_RULE','HEURISTIC_ONLY')),
    respect_robots_txt BOOLEAN NOT NULL DEFAULT true,
    allow_heuristic_fallback BOOLEAN NOT NULL DEFAULT false,
    objective TEXT,
    default_priority INT NOT NULL DEFAULT 5 CHECK (default_priority BETWEEN 1 AND 10),
    default_max_items INT NOT NULL DEFAULT 20 CHECK (default_max_items BETWEEN 1 AND 2000),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_collector_source_status ON collector.source(status);

CREATE TABLE collector.crawl_job (
    job_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_id UUID NOT NULL REFERENCES collector.source(id) ON DELETE RESTRICT,
    job_type TEXT NOT NULL DEFAULT 'MANUAL'
        CHECK (job_type IN ('MANUAL','SCHEDULED','RETRY','BACKFILL','PROFILE_VALIDATION','KEYWORD_DISCOVERY')),
    route TEXT NOT NULL DEFAULT 'CRAWLER_NEWS'
        CHECK (route IN ('CRAWLER_NEWS','FACEBOOK_ADAPTER','FB_BROWSER_AGENT','GRAPH_API','SPECIALIZED')),
    mode TEXT NOT NULL DEFAULT 'INCREMENTAL'
        CHECK (mode IN ('INCREMENTAL','BACKFILL','DETAIL','PROFILE_VALIDATION')),
    status TEXT NOT NULL DEFAULT 'QUEUED'
        CHECK (status IN ('QUEUED','DISPATCHED','RUNNING','COMPLETED','PARTIAL_SUCCESS','FAILED','CANCELLED','DEAD_LETTERED')),
    priority INT NOT NULL DEFAULT 5 CHECK (priority BETWEEN 1 AND 10),
    max_items INT CHECK (max_items IS NULL OR max_items BETWEEN 1 AND 2000),
    window_start TIMESTAMPTZ,
    window_end TIMESTAMPTZ,
    deadline_seconds INT NOT NULL DEFAULT 900 CHECK (deadline_seconds > 0),
    correlation_id TEXT NOT NULL,
    requested_by TEXT,
    attempt_count INT NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_attempts INT NOT NULL DEFAULT 1 CHECK (max_attempts >= 1),
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    items_discovered INT NOT NULL DEFAULT 0,
    items_crawled INT NOT NULL DEFAULT 0,
    items_published INT NOT NULL DEFAULT 0,
    items_duplicate INT NOT NULL DEFAULT 0,
    items_failed INT NOT NULL DEFAULT 0,
    last_error_code TEXT,
    last_error_message TEXT,
    queued_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_collector_job_dispatch ON collector.crawl_job(status, available_at, priority, created_at);
CREATE INDEX idx_collector_job_source_status ON collector.crawl_job(source_id, status);

CREATE TABLE collector.job_attempt (
    execution_id UUID PRIMARY KEY,
    job_id UUID NOT NULL REFERENCES collector.crawl_job(job_id) ON DELETE RESTRICT,
    attempt_no INT NOT NULL CHECK (attempt_no >= 1),
    command_id UUID NOT NULL UNIQUE,
    route TEXT NOT NULL,
    site_profile_id UUID,
    site_profile_version INT,
    correlation_id TEXT NOT NULL,
    request_json JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'DISPATCHED'
        CHECK (status IN ('DISPATCHED','RUNNING','SUCCEEDED','PARTIAL','FAILED','CANCELLED','TIMED_OUT')),
    summary_json JSONB,
    next_cursor TEXT,
    error_code TEXT,
    error_message TEXT,
    retryable BOOLEAN,
    retry_after_seconds INT,
    observed_collector_version TEXT,
    deadline_at TIMESTAMPTZ NOT NULL,
    dispatched_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(job_id, attempt_no)
);
CREATE INDEX idx_collector_attempt_job ON collector.job_attempt(job_id);
CREATE INDEX idx_collector_attempt_status_deadline ON collector.job_attempt(status, deadline_at);

CREATE TABLE collector.source_cursor (
    source_id UUID NOT NULL REFERENCES collector.source(id) ON DELETE CASCADE,
    target_id TEXT NOT NULL DEFAULT '-',
    cursor_value TEXT,
    profile_version INT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, target_id)
);

-- Byte-for-byte mirror of crawler.outbox_event (crawler-service/migrations/0001_crawler_schema.sql)
-- so the claim/publish/mark-failed SQL and backoff formula can be reused as-is.
CREATE TABLE collector.outbox_event (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload_json JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','PUBLISHING','PUBLISHED','FAILED')),
    attempts INT NOT NULL DEFAULT 0,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    claimed_at TIMESTAMPTZ,
    published_at TIMESTAMPTZ,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(topic, event_type, aggregate_id)
);
CREATE INDEX idx_collector_outbox_pending ON collector.outbox_event(status, available_at, created_at);

CREATE TABLE collector.consumed_event (
    event_id UUID PRIMARY KEY,
    topic TEXT NOT NULL,
    consumed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE collector.api_operation (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    operation_type TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    correlation_id TEXT NOT NULL,
    request_fingerprint CHAR(64) NOT NULL,
    status TEXT NOT NULL DEFAULT 'SUCCEEDED' CHECK (status IN ('QUEUED','SUCCEEDED','FAILED')),
    response_json JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(operation_type, idempotency_key)
);
