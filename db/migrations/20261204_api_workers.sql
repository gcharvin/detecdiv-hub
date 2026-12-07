CREATE TABLE IF NOT EXISTS api_workers (
    target_id UUID PRIMARY KEY REFERENCES execution_targets(id) ON DELETE CASCADE,
    enrollment_hash TEXT UNIQUE,
    enrollment_expires_at TIMESTAMPTZ,
    token_hash TEXT UNIQUE,
    last_seen_at TIMESTAMPTZ,
    job_id UUID REFERENCES jobs(id) ON DELETE SET NULL,
    lease_id UUID,
    lease_expires_at TIMESTAMPTZ,
    finished_lease_id UUID
);
