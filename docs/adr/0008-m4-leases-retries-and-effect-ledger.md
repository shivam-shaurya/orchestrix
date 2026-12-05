# ADR-0008: Attempt leases, a lease reaper, retry policies and an idempotent effect ledger

- Status: Accepted
- Date: 2026-12-05
- Milestone: M4
- Amends: ADR-0007 (a worker crash is now recovered; an abandoned attempt is reaped instead of staying RUNNING). ADR-0006 items 1–5 remain in force: every change described here takes the run row lock first and goes through `WorkflowRun`.

## Context

After M3 a worker that died, hung or was partitioned kept its tasks RUNNING forever. M4 requires recovery from real worker crashes, rejection of stale completions, retries with backoff and timeouts, and no duplicated demo side effect in the tested runs. Recovery means a task can run twice, so the side effects in the demo need an idempotency mechanism that the engine's fencing alone cannot provide: fencing protects *engine state*, not an external system that the first attempt already called.

## Decision

1. **Lease plus deadline per attempt.** A claim sets `task_runs.lease_expires_at = now() + min(lease, timeout)` and `attempt_deadline = now() + timeout`. The lease defaults to 15 s (`orchestrix.lease.duration`); the timeout is the task's `timeoutMs` (default 60 s, allowed 100 ms to 1 h). All times come from PostgreSQL's `now()`; workers use only relative durations, so no cross-host clock synchronisation is assumed.
2. **Per-attempt renewal.** `POST /internal/v1/tasks/{id}/heartbeat {workerId, fencingToken}` locks the run row, then extends the lease to `min(now() + lease, attempt_deadline)` only if the task is RUNNING, the token and owner match and the deadline has not passed. Workers renew every third of the lease. A refusal (409) makes the worker interrupt the handler and discard its result. Worker-level heartbeats stay advisory (ADR-0007).
3. **Lease reaper.** `LeaseReaper` runs `RunStore.reapExpired` every second. It finds candidate runs through partial indexes, locks each with `FOR UPDATE SKIP LOCKED`, re-reads the task rows under the lock, and calls `WorkflowRun.markAttemptLost` for each attempt whose lease lapsed (attempt outcome LOST) or whose deadline passed (TIMED_OUT). Several orchestrator instances may run it. The first pass is delayed by one lease duration after startup, so that live workers can renew leases that lapsed while the orchestrator was down.
4. **Expired-but-unreaped attempts.** A lease that has lapsed but has not been reaped can still be renewed, and its report is still accepted. Nobody else can hold the task until the reaper has acted under the same run lock, so this is safe, and it avoids discarding finished work because of a short pause. Once the *deadline* has passed, a report is refused and the attempt is timed out in the same transaction.
5. **Retry policy in the engine.** `TaskDefinition.retry {maxAttempts, initialBackoffMs, maxBackoffMs}` defaults to (3, 500 ms, 10 s). After the n-th failed attempt the delay is drawn uniformly from `[b/2, b]`, where `b = min(max, initial·2^(n-1))` ("equal jitter"). `WorkflowRun` counts attempts and moves a task to RETRY_WAIT while attempts remain and the run is RUNNING; otherwise the task FAILs and fail-fast applies. The store persists the delay as `available_at`, and a claim takes RETRY_WAIT tasks whose `available_at` has passed (RETRY_WAIT → READY → RUNNING in one transaction), so no separate promoter job exists.
6. **Failure classification.** `TaskResult.Failure` carries `retryable`. `TaskResult.failure()` is permanent; `retryableFailure()` is transient. In the worker, a thrown exception is transient and a null result is permanent. Lost and timed-out attempts are treated as transient. The wire field `FailTaskRequest.retryable` is optional, and absent means permanent (compatible with M3 workers).
7. **Effect ledger (simulation).** `demo_effects(effect_key PK, effect_type, request_hash, result, request_count)` behind `POST /internal/v1/demo-effects`. `INSERT … ON CONFLICT DO NOTHING` decides the single performer. A repeat with the same key and the same canonical request hash replays the stored result and increments `request_count`; a different hash gets 409. The worker's `payment_demo` and `reserve_stock_demo` handlers call it with `TaskContext.idempotencyKey()` (`runId:taskId`, stable across attempts). It stands in for an external API that supports idempotency keys; it moves no money and calls nothing outside the database.
8. **Fault injection for tests.** Worker processes read `ORCHESTRIX_WORKER_FAULTS` (`crash-after:<type>` halts the JVM with exit code 137 after the handler's effect; `stall-before-report:<type>:<ms>` suspends renewals and delays the report). The option is off by default, logged loudly when set, and never reachable through the API.

## Alternatives considered

- *Reap on worker-heartbeat staleness instead of per-attempt leases:* this couples every attempt to one process-level signal and cannot express per-task timeouts. Rejected.
- *Renewal as a single guarded UPDATE without the run lock:* this is cheaper, but a renewal could commit between the reaper's read and its write, so the worker would be told "renewed" for an attempt that was being reaped. Fencing would still reject its report, so it is safe, but confusing. Rejected in favour of the uniform lock-run-first rule (verified by a race test).
- *Separate scheduler job promoting RETRY_WAIT → READY:* this adds a moving part and a window where due tasks are not claimable. Rejected; the claim query does it.
- *Full jitter* (`[0, b]`): it spreads retries better but can retry almost immediately. Equal jitter keeps a floor. Either is defensible.
- *Rejecting every report after lease expiry:* it would discard completed work after a short GC pause or network hiccup without improving safety. Rejected (decision 4).

## Consequences

- Execution is **at-least-once**. A worker that is presumed dead may still be running. Its report is fenced out, but anything it does *outside* the engine is not, unless that operation is idempotent by key, as the two demo effect handlers are. Other handlers can run twice.
- Recovery latency after a worker dies is at most lease + reaper interval (about 16 s with defaults; about 2.3 s in tests with a 2 s lease and 250 ms interval). After an orchestrator restart it is up to one extra lease duration (decision 3).
- Each in-flight attempt costs a renewal request every lease/3, and each renewal takes the run lock. Large runs with many parallel tasks contend on that lock. This has not been measured.
- A handler that ignores interruption keeps its thread and its concurrency slot after its timeout or a refused renewal. Its result is still discarded.
- Rolling back to M3 binaries on a V3 database works for claims and reports, but nothing reaps leases. Do not run M3 and M4 orchestrators together.
