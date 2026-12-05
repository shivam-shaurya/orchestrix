-- M5: restricted demo controls (sessions with quotas, worker fault commands), failed-task view.

-- Workers opt in to demo fault commands at registration. A pending command is delivered (and
-- cleared) by the worker's next heartbeat.
ALTER TABLE workers
    ADD COLUMN accepts_demo_faults BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN pending_command     TEXT CHECK (pending_command ~ '^(CRASH|PARTITION:[0-9]{1,6})$');

-- Demo sessions: quotas, not isolation. Every demo action names a live session.
CREATE TABLE demo_sessions (
    id               UUID        PRIMARY KEY,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at       TIMESTAMPTZ NOT NULL,
    runs_started     INTEGER     NOT NULL DEFAULT 0 CHECK (runs_started >= 0),
    faults_injected  INTEGER     NOT NULL DEFAULT 0 CHECK (faults_injected >= 0)
);
CREATE INDEX ix_demo_sessions_expires ON demo_sessions (expires_at);

ALTER TABLE workflow_runs ADD COLUMN demo_session_id UUID REFERENCES demo_sessions (id) ON DELETE SET NULL;

-- Operator-facing failed-task view (dead-letter equivalent), newest first.
CREATE INDEX ix_task_runs_failed ON task_runs (finished_at DESC) WHERE state = 'FAILED';
-- Global cap on active runs for demo workloads.
CREATE INDEX ix_workflow_runs_in_flight ON workflow_runs (status) WHERE status IN ('RUNNING', 'FAILING');
