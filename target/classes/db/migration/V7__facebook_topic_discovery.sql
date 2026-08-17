CREATE TABLE collector.topic_platform_monitor (
    topic_id UUID PRIMARY KEY REFERENCES collector.monitoring_topic(id) ON DELETE CASCADE,
    platform TEXT NOT NULL DEFAULT 'FACEBOOK' CHECK (platform='FACEBOOK'),
    enabled BOOLEAN NOT NULL DEFAULT false,
    interval_minutes INT NOT NULL DEFAULT 60 CHECK (interval_minutes BETWEEN 15 AND 10080),
    max_posts INT NOT NULL DEFAULT 50 CHECK (max_posts BETWEEN 1 AND 500),
    next_run_at TIMESTAMPTZ,
    last_run_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE collector.topic_platform_run (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    topic_id UUID NOT NULL REFERENCES collector.monitoring_topic(id) ON DELETE CASCADE,
    platform TEXT NOT NULL DEFAULT 'FACEBOOK',
    scheduled_at TIMESTAMPTZ NOT NULL,
    job_id UUID NOT NULL,
    execution_id UUID NOT NULL,
    source_id UUID,
    status TEXT NOT NULL CHECK (status IN ('RUNNING','SUCCEEDED','PARTIAL','FAILED','SKIPPED')),
    result_json JSONB,
    error_message TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    UNIQUE(topic_id,platform,scheduled_at)
);
CREATE INDEX idx_topic_platform_due ON collector.topic_platform_monitor(enabled,next_run_at);
