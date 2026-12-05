# ADR-0006: M2 durable transitions via run-locked aggregate rehydration; restart recovery under a single-instance lock

- Status: Accepted; items 6 and 7 superseded by ADR-0007 (M3)
- Date: 2026-12-05
- Milestone: M2

## Context

M2 makes run state durable and schedules tasks from PostgreSQL. Handlers still run inside the orchestrator: remote workers arrive in M3 and leases in M4. The transition rules (readiness counters, fail-fast, terminal states) already exist and are tested in `engine-core`'s `WorkflowRun`. Re-implementing them in SQL would create two sources of truth.

## Decision

1. **One lock per run, always taken first.** Every transaction that changes a run starts by locking its `workflow_runs` row: `FOR UPDATE` for completion and recovery, `FOR UPDATE SKIP LOCKED` when claiming. Only then does it read or write that run's `task_runs` and `workflow_events` rows. The lock order is therefore run, then tasks, so these transactions cannot deadlock with each other.
2. **Aggregate rehydration.** Under the lock, the store loads the run and all its task rows and rebuilds the aggregate with `WorkflowRun.restore`. Remaining-parent counters are *derived* from parent states, so no counter column can drift. It applies exactly one engine transition, then writes back only the changed task rows, the new events (sequence continuing from `workflow_runs.event_seq`) and the run status, all in the same transaction.
3. **Write guard.** Each task update is `... WHERE id = ? AND state = <state read under lock>` and must affect exactly one row. Otherwise the transaction aborts, which catches any violation of the locking protocol.
4. **Fencing from the start.** Each claim increments `attempt_count` and `fencing_version`, and the claim returns that version as its token. `complete` applies only when the token matches and the task is RUNNING. A duplicate report of an applied outcome returns DUPLICATE; anything else returns STALE, and neither changes state.
5. **Idempotent submission.** The run is inserted with `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING`. The request hash is SHA-256 of canonical JSON (sorted keys) of `{workflow, version as sent, input}`. Same key and hash returns the original run; a different hash returns 409.
6. **Restart recovery (M2 only).** At scheduler start, every RUNNING task is treated as orphaned: RUNNING → RETRY_WAIT → READY (`TASK_ATTEMPT_LOST`), or FAILED if its run is already FAILING. That is only safe if no other live process could own those attempts, so the scheduler first takes a PostgreSQL **session advisory lock**. A second orchestrator on the same database fails to start.
7. **Graceful stop.** The scheduler stops claiming, waits `shutdown-grace` for handlers (whose results are still recorded), then interrupts the rest. An interrupted attempt is not reported, so it stays RUNNING and is recovered on the next start.

## Alternatives considered

- *Pure SQL transitions* (e.g. `UPDATE ... SET remaining = remaining - 1 RETURNING`): fewer rows read per transition, but the rules would be duplicated outside the tested domain model. Reconsider if profiling in M6 shows the per-transition load (O(tasks in run), at most 200) matters.
- *Locking task rows only*: allows more parallelism within a run, but fail-fast and fan-in decisions span several tasks. That would need careful multi-row lock ordering. Per-run serialisation is simpler and is the documented trade-off.
- *Leases now*: they belong to M4 together with heartbeats and the reaper. M2's single-instance lock is the minimal correct stand-in.

## Consequences / limitations

- Transitions of one run are serialised, while different runs proceed in parallel. Claiming loads the whole run each time, so claiming the n tasks of a wide run costs O(n²) row reads (n ≤ 200).
- Claim order is oldest run first: a large old run can occupy all slots. No fairness policy exists yet.
- If a completion cannot be written (the database is down after 3 tries), the task stays RUNNING until the orchestrator restarts. There is no lease expiry until M4.
- The advisory lock is lost silently if its dedicated connection drops. A second instance could then start and "recover" live attempts; fencing would still reject the first instance's stale reports, but the handler may execute twice. This is accepted for M2 and removed by M4 leases.
- Execution is **at-least-once**: a task interrupted after its side effect but before its report is executed again after restart (demonstrated by `RestartRecoveryIT`).
