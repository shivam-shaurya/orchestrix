-- Orchestrix M2 schema: definitions, runs, task runs, dependencies, events.
-- Worker, attempt-history and demo-effect tables arrive with M3/M4 in later migrations.
--
-- Concurrency invariant (enforced by application code, see RunStore):
--   every INSERT/UPDATE of task_runs, task_dependencies and workflow_events for a run happens in a
--   transaction that holds the row lock on that run's workflow_runs row (SELECT ... FOR UPDATE).
--   Lock order is always: workflow_runs row, then task rows of the same run.

CREATE TABLE workflow_definitions (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name        TEXT        NOT NULL CHECK (name ~ '^[A-Za-z0-9][A-Za-z0-9_-]{0,99}$'),
    version     INTEGER     NOT NULL CHECK (version >= 1),
    definition  JSONB       NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_workflow_definitions_name_version UNIQUE (name, version)
);

-- Definitions are immutable once stored: runs are pinned to an exact version.
CREATE FUNCTION orchestrix_reject_definition_update() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'workflow_definitions rows are immutable';
END
$$;

CREATE TRIGGER trg_workflow_definitions_immutable
    BEFORE UPDATE ON workflow_definitions
    FOR EACH ROW EXECUTE FUNCTION orchestrix_reject_definition_update();

CREATE TABLE workflow_runs (
    id               UUID        PRIMARY KEY,
    definition_id    BIGINT      NOT NULL REFERENCES workflow_definitions (id),
    input            JSONB       NOT NULL,
    status           TEXT        NOT NULL CHECK (status IN ('RUNNING', 'FAILING', 'SUCCEEDED', 'FAILED')),
    idempotency_key  TEXT        CHECK (length(idempotency_key) BETWEEN 1 AND 200),
    request_hash     TEXT,
    event_seq        BIGINT      NOT NULL DEFAULT 0 CHECK (event_seq >= 0),
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at      TIMESTAMPTZ,
    CONSTRAINT uq_workflow_runs_idempotency_key UNIQUE (idempotency_key),
    CONSTRAINT ck_workflow_runs_key_has_hash CHECK ((idempotency_key IS NULL) = (request_hash IS NULL)),
    CONSTRAINT ck_workflow_runs_finished CHECK ((status IN ('SUCCEEDED', 'FAILED')) = (finished_at IS NOT NULL))
);

-- Claim scan: oldest active run first.
CREATE INDEX ix_workflow_runs_active ON workflow_runs (created_at, id) WHERE status = 'RUNNING';
-- Run listing.
CREATE INDEX ix_workflow_runs_created ON workflow_runs (created_at DESC);

CREATE TABLE task_runs (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id           UUID        NOT NULL REFERENCES workflow_runs (id) ON DELETE CASCADE,
    task_key         TEXT        NOT NULL,
    task_type        TEXT        NOT NULL,
    topo_index       INTEGER     NOT NULL CHECK (topo_index >= 0),
    state            TEXT        NOT NULL CHECK (state IN ('PENDING', 'READY', 'RUNNING', 'RETRY_WAIT', 'SUCCEEDED', 'FAILED', 'SKIPPED')),
    attempt_count    INTEGER     NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    fencing_version  BIGINT      NOT NULL DEFAULT 0 CHECK (fencing_version >= 0),
    available_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    output           JSONB,
    error            TEXT,
    started_at       TIMESTAMPTZ,
    finished_at      TIMESTAMPTZ,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_task_runs_run_key UNIQUE (run_id, task_key),
    CONSTRAINT uq_task_runs_run_topo UNIQUE (run_id, topo_index),
    CONSTRAINT uq_task_runs_run_id UNIQUE (run_id, id),
    CONSTRAINT ck_task_runs_success_has_output CHECK (state <> 'SUCCEEDED' OR output IS NOT NULL),
    CONSTRAINT ck_task_runs_running_was_claimed CHECK (state <> 'RUNNING' OR attempt_count >= 1)
);

-- Claim eligibility (EXISTS READY and available) per run.
CREATE INDEX ix_task_runs_ready ON task_runs (run_id, available_at) WHERE state = 'READY';
-- Startup recovery of orphaned attempts.
CREATE INDEX ix_task_runs_running ON task_runs (run_id) WHERE state = 'RUNNING';

CREATE TABLE task_dependencies (
    run_id          UUID   NOT NULL,
    parent_task_id  BIGINT NOT NULL,
    child_task_id   BIGINT NOT NULL,
    PRIMARY KEY (parent_task_id, child_task_id),
    CONSTRAINT ck_task_dependencies_no_self CHECK (parent_task_id <> child_task_id),
    -- Composite keys force both ends of an edge into the same run.
    CONSTRAINT fk_task_dependencies_parent FOREIGN KEY (run_id, parent_task_id) REFERENCES task_runs (run_id, id) ON DELETE CASCADE,
    CONSTRAINT fk_task_dependencies_child FOREIGN KEY (run_id, child_task_id) REFERENCES task_runs (run_id, id) ON DELETE CASCADE
);

CREATE INDEX ix_task_dependencies_child ON task_dependencies (child_task_id);

CREATE TABLE workflow_events (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id      UUID        NOT NULL REFERENCES workflow_runs (id) ON DELETE CASCADE,
    seq         BIGINT      NOT NULL CHECK (seq >= 1),
    type        TEXT        NOT NULL,
    task_key    TEXT,
    detail      TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- Per-run ordering contract: seq is allocated under the run lock, contiguous from 1.
    CONSTRAINT uq_workflow_events_run_seq UNIQUE (run_id, seq)
);
