-- M3: remote workers, per-attempt history, task ownership.

CREATE TABLE workers (
    id               UUID        PRIMARY KEY,
    name             TEXT        NOT NULL CHECK (length(name) BETWEEN 1 AND 100),
    capabilities     TEXT[]      NOT NULL CHECK (cardinality(capabilities) BETWEEN 1 AND 100),
    max_concurrency  INTEGER     NOT NULL CHECK (max_concurrency BETWEEN 1 AND 256),
    registered_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    heartbeat_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE task_runs ADD COLUMN owner_worker_id UUID REFERENCES workers (id);

-- Every RUNNING task has an owning worker. NOT VALID: rows written by M2's in-process scheduler
-- (no owner) are not re-checked; every new or updated row is.
ALTER TABLE task_runs ADD CONSTRAINT ck_task_runs_running_has_owner
    CHECK (state <> 'RUNNING' OR owner_worker_id IS NOT NULL) NOT VALID;

CREATE TABLE task_attempts (
    id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    task_run_id       BIGINT      NOT NULL REFERENCES task_runs (id) ON DELETE CASCADE,
    attempt_no        INTEGER     NOT NULL CHECK (attempt_no >= 1),
    worker_id         UUID        NOT NULL REFERENCES workers (id),
    fencing_token     BIGINT      NOT NULL CHECK (fencing_token >= 1),
    claim_request_id  UUID,
    outcome           TEXT        NOT NULL CHECK (outcome IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'LOST')),
    error             TEXT,
    claimed_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at       TIMESTAMPTZ,
    CONSTRAINT uq_task_attempts_task_attempt UNIQUE (task_run_id, attempt_no),
    CONSTRAINT uq_task_attempts_claim_request UNIQUE (claim_request_id),
    CONSTRAINT ck_task_attempts_finished CHECK ((outcome = 'RUNNING') = (finished_at IS NULL))
);

CREATE INDEX ix_task_attempts_worker ON task_attempts (worker_id, claimed_at DESC);
-- Claim eligibility now also filters by task type.
CREATE INDEX ix_task_runs_ready_type ON task_runs (run_id, task_type, available_at) WHERE state = 'READY';
