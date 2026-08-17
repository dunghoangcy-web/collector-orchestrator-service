CREATE TABLE collector.access_account (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    provider TEXT NOT NULL CHECK (provider IN ('FACEBOOK','HTTP_API')),
    external_identity_masked TEXT,
    display_name TEXT NOT NULL,
    owner_name TEXT,
    enabled BOOLEAN NOT NULL DEFAULT true,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE collector.access_credential (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id UUID NOT NULL REFERENCES collector.access_account(id) ON DELETE RESTRICT,
    credential_type TEXT NOT NULL CHECK (credential_type IN ('API_KEY','BEARER_TOKEN','OAUTH2','CLIENT_CERTIFICATE')),
    secret_ref TEXT NOT NULL,
    secret_version INT NOT NULL CHECK (secret_version >= 1),
    fingerprint TEXT NOT NULL,
    expires_at TIMESTAMPTZ,
    revoked_at TIMESTAMPTZ,
    rotated_from_id UUID REFERENCES collector.access_credential(id) ON DELETE RESTRICT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(account_id, credential_type, secret_version)
);

CREATE TABLE collector.access_profile (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id UUID NOT NULL REFERENCES collector.access_account(id) ON DELETE RESTRICT,
    name TEXT NOT NULL,
    provider TEXT NOT NULL CHECK (provider IN ('FACEBOOK','HTTP_API')),
    auth_type TEXT NOT NULL CHECK (auth_type IN ('PUBLIC','API_KEY','BROWSER_SESSION','OAUTH2')),
    credential_id UUID REFERENCES collector.access_credential(id) ON DELETE RESTRICT,
    lifecycle_status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (lifecycle_status IN ('ACTIVE','DISABLED')),
    health_status TEXT NOT NULL DEFAULT 'HEALTHY' CHECK (health_status IN ('HEALTHY','DEGRADED','UNHEALTHY')),
    cooldown_until TIMESTAMPTZ,
    max_concurrency INT NOT NULL DEFAULT 1 CHECK (max_concurrency >= 1 AND max_concurrency <= 1000),
    quota_policy JSONB NOT NULL DEFAULT '{}'::jsonb,
    access_config JSONB NOT NULL DEFAULT '{}'::jsonb,
    last_allocated_at TIMESTAMPTZ,
    version BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT access_profile_auth_shape CHECK (
        (auth_type IN ('API_KEY','OAUTH2') AND credential_id IS NOT NULL) OR
        (auth_type IN ('PUBLIC','BROWSER_SESSION') AND credential_id IS NULL)
    )
);
CREATE INDEX idx_access_profile_allocation
    ON collector.access_profile(provider, auth_type, lifecycle_status, health_status, cooldown_until, last_allocated_at);

CREATE TABLE collector.source_access_binding (
    source_id UUID NOT NULL REFERENCES collector.source(id) ON DELETE CASCADE,
    profile_id UUID NOT NULL REFERENCES collector.access_profile(id) ON DELETE CASCADE,
    priority INT NOT NULL DEFAULT 100 CHECK (priority >= 0),
    enabled BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, profile_id)
);
CREATE INDEX idx_source_access_binding_source ON collector.source_access_binding(source_id, enabled, priority);

CREATE TABLE collector.access_session (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    profile_id UUID NOT NULL REFERENCES collector.access_profile(id) ON DELETE RESTRICT,
    session_version INT NOT NULL CHECK (session_version >= 1),
    artifact_type TEXT NOT NULL CHECK (artifact_type IN ('PLAYWRIGHT_STORAGE_STATE','BROWSER_PROFILE','COOKIE_JAR','OAUTH_TOKEN_SET')),
    artifact_version INT NOT NULL CHECK (artifact_version >= 1),
    content_type TEXT NOT NULL,
    secret_ref TEXT NOT NULL,
    auth_status TEXT NOT NULL CHECK (auth_status IN ('AUTHENTICATED','AUTH_REQUIRED','MFA_REQUIRED','CHECKPOINT','EXPIRED')),
    health_status TEXT NOT NULL DEFAULT 'HEALTHY' CHECK (health_status IN ('HEALTHY','DEGRADED','UNHEALTHY')),
    validated_at TIMESTAMPTZ,
    expires_at TIMESTAMPTZ,
    is_current BOOLEAN NOT NULL DEFAULT true,
    replaced_by_id UUID REFERENCES collector.access_session(id) ON DELETE RESTRICT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(profile_id, session_version)
);
CREATE UNIQUE INDEX uq_access_session_current ON collector.access_session(profile_id) WHERE is_current;

CREATE TABLE collector.access_lease (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    profile_id UUID NOT NULL REFERENCES collector.access_profile(id) ON DELETE RESTRICT,
    session_id UUID REFERENCES collector.access_session(id) ON DELETE RESTRICT,
    credential_id UUID REFERENCES collector.access_credential(id) ON DELETE RESTRICT,
    source_id UUID NOT NULL REFERENCES collector.source(id) ON DELETE RESTRICT,
    job_id UUID NOT NULL REFERENCES collector.crawl_job(job_id) ON DELETE RESTRICT,
    execution_id UUID NOT NULL UNIQUE,
    holder TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','ACTIVE','RELEASED','EXPIRED','REVOKED')),
    issued_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    activated_at TIMESTAMPTZ,
    expires_at TIMESTAMPTZ NOT NULL,
    last_heartbeat_at TIMESTAMPTZ,
    released_at TIMESTAMPTZ,
    release_reason TEXT,
    version BIGINT NOT NULL DEFAULT 0,
    CONSTRAINT access_lease_material_shape CHECK (
        (session_id IS NOT NULL AND credential_id IS NULL) OR
        (session_id IS NULL AND credential_id IS NOT NULL) OR
        (session_id IS NULL AND credential_id IS NULL)
    )
);
CREATE INDEX idx_access_lease_profile_active ON collector.access_lease(profile_id, status, expires_at);
CREATE INDEX idx_access_lease_session_active ON collector.access_lease(session_id, status, expires_at) WHERE session_id IS NOT NULL;
CREATE INDEX idx_access_lease_expiry ON collector.access_lease(status, expires_at);

CREATE TABLE collector.authentication_task (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    profile_id UUID NOT NULL REFERENCES collector.access_profile(id) ON DELETE RESTRICT,
    reason TEXT NOT NULL CHECK (reason IN ('INITIAL_LOGIN','SESSION_EXPIRED','MFA_REQUIRED','CHECKPOINT','MANUAL_REAUTH','IDENTITY_MISMATCH')),
    status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','CLAIMED','WAITING_FOR_LOGIN','VALIDATING','COMPLETED','FAILED','CANCELLED')),
    claimed_by TEXT,
    claim_expires_at TIMESTAMPTZ,
    upload_token_hash CHAR(64),
    upload_token_expires_at TIMESTAMPTZ,
    upload_token_used_at TIMESTAMPTZ,
    created_by TEXT,
    correlation_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    failure_code TEXT
);
CREATE INDEX idx_authentication_task_queue ON collector.authentication_task(status, created_at);
CREATE UNIQUE INDEX uq_authentication_task_open_profile
    ON collector.authentication_task(profile_id)
    WHERE status IN ('PENDING','CLAIMED','WAITING_FOR_LOGIN','VALIDATING');

CREATE TABLE collector.access_health_event (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    profile_id UUID NOT NULL REFERENCES collector.access_profile(id) ON DELETE RESTRICT,
    session_id UUID REFERENCES collector.access_session(id) ON DELETE RESTRICT,
    lease_id UUID REFERENCES collector.access_lease(id) ON DELETE SET NULL,
    event_type TEXT NOT NULL,
    health_status TEXT CHECK (health_status IS NULL OR health_status IN ('HEALTHY','DEGRADED','UNHEALTHY')),
    auth_status TEXT CHECK (auth_status IS NULL OR auth_status IN ('AUTHENTICATED','AUTH_REQUIRED','MFA_REQUIRED','CHECKPOINT','EXPIRED')),
    cooldown_until TIMESTAMPTZ,
    details JSONB NOT NULL DEFAULT '{}'::jsonb,
    correlation_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_access_health_profile ON collector.access_health_event(profile_id, created_at DESC);

CREATE TABLE collector.source_access_audit (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type TEXT NOT NULL,
    aggregate_id UUID NOT NULL,
    actor TEXT,
    action TEXT NOT NULL,
    result TEXT NOT NULL,
    before_json JSONB,
    after_json JSONB,
    correlation_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_source_access_audit_aggregate
    ON collector.source_access_audit(aggregate_type, aggregate_id, created_at DESC);

ALTER TABLE collector.job_attempt ADD COLUMN access_lease_id UUID REFERENCES collector.access_lease(id) ON DELETE RESTRICT;
ALTER TABLE collector.job_attempt ADD COLUMN last_heartbeat_at TIMESTAMPTZ;

CREATE OR REPLACE FUNCTION collector.release_access_lease_for_terminal_attempt()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status IN ('SUCCEEDED','PARTIAL','FAILED','CANCELLED','TIMED_OUT')
       AND OLD.status IS DISTINCT FROM NEW.status THEN
        UPDATE collector.access_lease
        SET status='RELEASED', released_at=now(), release_reason='ATTEMPT_' || NEW.status,
            version=version+1
        WHERE execution_id=NEW.execution_id AND status IN ('PENDING','ACTIVE');
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER trg_release_access_lease_terminal_attempt
AFTER UPDATE OF status ON collector.job_attempt
FOR EACH ROW EXECUTE FUNCTION collector.release_access_lease_for_terminal_attempt();
