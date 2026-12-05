-- M4: attempt leases and deadlines, retry scheduling, timed-out attempts, demo effect ledger.

ALTER TABLE task_runs
    ADD COLUMN lease_expires_at TIMESTAMPTZ,
    ADD COLUMN attempt_deadline TIMESTAMPTZ;

-- Rows left RUNNING by M2/M3 (no lease) get a short grace lease so the reaper recovers them if
-- their executor is gone. A worker that is still alive and upgraded keeps its attempt by renewing.
UPDATE task_runs
SET lease_expires_at = now() + interval '1 minute',
    attempt_deadline = now() + interval '1 hour'
WHERE state = 'RUNNING';

-- Backfilled above, so this constraint can be validated for every row.
ALTER TABLE task_runs ADD CONSTRAINT ck_task_runs_running_has_lease
    CHECK (state <> 'RUNNING' OR (lease_expires_at IS NOT NULL AND attempt_deadline IS NOT NULL));

-- Reaper scans: RUNNING attempts whose lease lapsed or deadline passed.
CREATE INDEX ix_task_runs_running_lease ON task_runs (lease_expires_at) WHERE state = 'RUNNING';
CREATE INDEX ix_task_runs_running_deadline ON task_runs (attempt_deadline) WHERE state = 'RUNNING';
-- Claims also take RETRY_WAIT tasks whose backoff has elapsed (available_at <= now()).
CREATE INDEX ix_task_runs_retry_type ON task_runs (run_id, task_type, available_at) WHERE state = 'RETRY_WAIT';

ALTER TABLE task_attempts DROP CONSTRAINT task_attempts_outcome_check;
ALTER TABLE task_attempts ADD CONSTRAINT task_attempts_outcome_check
    CHECK (outcome IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'LOST', 'TIMED_OUT'));

-- Simulated external side effects (demo payment / stock reservation). The primary key is the
-- idempotency key, so an effect happens at most once per key no matter how often it is requested.
CREATE TABLE demo_effects (
    effect_key         TEXT        PRIMARY KEY CHECK (length(effect_key) BETWEEN 1 AND 200),
    effect_type        TEXT        NOT NULL CHECK (length(effect_type) BETWEEN 1 AND 100),
    request_hash       TEXT        NOT NULL,
    result             JSONB       NOT NULL,
    request_count      INTEGER     NOT NULL DEFAULT 1 CHECK (request_count >= 1),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_requested_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
