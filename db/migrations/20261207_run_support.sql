ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS submitted_by_user_id UUID REFERENCES users(id) ON DELETE SET NULL;

CREATE INDEX IF NOT EXISTS idx_jobs_submitted_by_user_id ON jobs(submitted_by_user_id);

CREATE TABLE IF NOT EXISTS run_bug_reports (
    id UUID PRIMARY KEY,
    job_id UUID REFERENCES jobs(id) ON DELETE SET NULL,
    reporter_id UUID REFERENCES users(id) ON DELETE SET NULL,
    reporter_key TEXT NOT NULL,
    reviewed_by_user_id UUID REFERENCES users(id) ON DELETE SET NULL,
    description TEXT NOT NULL,
    evidence JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'in_progress', 'resolved')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (job_id, reporter_id)
);

CREATE INDEX IF NOT EXISTS idx_run_bug_reports_reporter_created
    ON run_bug_reports (reporter_id, created_at DESC);
