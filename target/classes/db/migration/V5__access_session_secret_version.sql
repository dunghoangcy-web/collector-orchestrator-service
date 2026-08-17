ALTER TABLE collector.access_session
    ADD COLUMN secret_version INT NOT NULL DEFAULT 1
    CHECK (secret_version >= 1);

COMMENT ON COLUMN collector.access_session.secret_version IS
    'Physical version of the artifact at secret_ref; independent from the logical session_version.';
