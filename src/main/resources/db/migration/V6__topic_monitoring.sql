CREATE TABLE collector.monitoring_topic (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    code TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    description TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'DRAFT' CHECK (status IN ('DRAFT','ACTIVE','PAUSED','DISABLED')),
    language TEXT NOT NULL DEFAULT 'vi',
    keyword_groups JSONB NOT NULL,
    exclude_keywords JSONB NOT NULL DEFAULT '[]'::jsonb,
    relevance_threshold NUMERIC(4,3) NOT NULL DEFAULT 0.650 CHECK (relevance_threshold BETWEEN 0 AND 1),
    version INT NOT NULL DEFAULT 1,
    started_at TIMESTAMPTZ,
    deleted_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (jsonb_typeof(keyword_groups)='array' AND jsonb_array_length(keyword_groups)>0),
    CHECK (jsonb_typeof(exclude_keywords)='array')
);

CREATE TABLE collector.topic_source_binding (
    topic_id UUID NOT NULL REFERENCES collector.monitoring_topic(id) ON DELETE CASCADE,
    source_id UUID NOT NULL REFERENCES collector.source(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY(topic_id,source_id)
);
CREATE INDEX idx_topic_binding_source ON collector.topic_source_binding(source_id,topic_id);

CREATE TABLE collector.source_schedule (
    source_id UUID PRIMARY KEY REFERENCES collector.source(id) ON DELETE CASCADE,
    schedule_type TEXT NOT NULL CHECK (schedule_type IN ('INTERVAL','CRON')),
    interval_minutes INT CHECK (interval_minutes BETWEEN 1 AND 43200),
    cron_expression TEXT,
    timezone TEXT NOT NULL DEFAULT 'Asia/Ho_Chi_Minh',
    enabled BOOLEAN NOT NULL DEFAULT true,
    next_run_at TIMESTAMPTZ NOT NULL,
    last_run_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK ((schedule_type='INTERVAL' AND interval_minutes IS NOT NULL AND cron_expression IS NULL)
        OR (schedule_type='CRON' AND cron_expression IS NOT NULL AND interval_minutes IS NULL))
);
CREATE INDEX idx_source_schedule_due ON collector.source_schedule(enabled,next_run_at);

CREATE TABLE collector.source_schedule_run (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_id UUID NOT NULL REFERENCES collector.source(id) ON DELETE CASCADE,
    scheduled_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('JOB_CREATED','SKIPPED_OVERLAP','SKIPPED_INACTIVE','FAILED')),
    job_id UUID REFERENCES collector.crawl_job(job_id) ON DELETE SET NULL,
    message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(source_id,scheduled_at)
);

ALTER TABLE collector.crawl_job ADD COLUMN scheduled_at TIMESTAMPTZ;
CREATE UNIQUE INDEX uq_scheduled_job_slot ON collector.crawl_job(source_id,scheduled_at)
    WHERE job_type='SCHEDULED' AND scheduled_at IS NOT NULL;
