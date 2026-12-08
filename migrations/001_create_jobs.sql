CREATE TABLE IF NOT EXISTS jobs (
  id UUID PRIMARY KEY,
  name TEXT NOT NULL,
  payload JSONB NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('queued', 'processing', 'completed', 'failed')),
  attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  max_attempts INTEGER NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
  created_at TIMESTAMPTZ NOT NULL,
  started_at TIMESTAMPTZ,
  completed_at TIMESTAMPTZ,
  failed_at TIMESTAMPTZ,
  available_at TIMESTAMPTZ NOT NULL,
  locked_by TEXT,
  locked_until TIMESTAMPTZ,
  last_error TEXT
);

CREATE INDEX IF NOT EXISTS jobs_queue_claim_idx
  ON jobs (available_at, created_at)
  WHERE status = 'queued';

CREATE INDEX IF NOT EXISTS jobs_expired_lease_idx
  ON jobs (locked_until)
  WHERE status = 'processing';

CREATE INDEX IF NOT EXISTS jobs_status_created_idx
  ON jobs (status, created_at DESC);
