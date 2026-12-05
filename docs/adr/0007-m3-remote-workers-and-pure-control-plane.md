# ADR-0007: Remote pull-based workers; the orchestrator becomes a pure control plane

- Status: Accepted; amended by ADR-0008 (M4): worker crashes are recovered through attempt leases and a lease reaper, so abandoned attempts no longer stay RUNNING
- Date: 2026-12-05
- Milestone: M3
- Supersedes: ADR-0006 items 6 (startup recovery under an advisory lock) and 7 (in-process graceful stop). ADR-0006 items 1–5 (run-locked rehydration, write guard, fencing, idempotent submission) remain in force.
- Amends: ADR-0002 (`contracts`, `worker` and `integration-tests` modules now exist) and ADR-0005 (Testcontainers is still unused; multi-process tests launch real JVMs against embedded PostgreSQL, and Docker Compose is the deployment path).

## Context

M3 moves handler execution into independent worker processes that talk to the orchestrator over the network. M2's startup recovery ("every RUNNING task belongs to a dead in-process executor") becomes wrong once attempts belong to remote workers that survive an orchestrator restart. Recovering them would duplicate live work.

## Decision

1. **Pure control plane.** The orchestrator no longer executes handlers. `DurableScheduler`, `SchedulerLock` and `RunStore.recoverOrphanedAttempts` are removed. Definitions are validated against a configured catalogue of task types (`orchestrix.task-types`) instead of in-process handler beans.
2. **Pull protocol over REST/JSON** (`contracts` module, `WorkerProtocol`): register, heartbeat, claim, complete and fail under `/internal/v1`, authenticated by a shared token in `X-Orchestrix-Worker-Token` (compared in constant time). A worker claims one task per request, and only while it has a free slot.
3. **Ownership.** A claim sets `task_runs.owner_worker_id` and inserts a `task_attempts` row (worker, attempt number, fencing token, claim request id, outcome). A report is applied only if the task is RUNNING, the token matches **and** the reporter is the owner. Refused reports are recorded as `REPORT_REJECTED` run events. DUPLICATE is returned only to the worker that made the applied report.
4. **Capability routing.** Workers advertise task types; claims only consider READY tasks of those types (`task_type = ANY(?)`, with a supporting partial index).
5. **Idempotent claims.** Each claim carries a worker-generated `claimRequestId` (unique in `task_attempts`). If a committed claim's response is lost, the worker retries with the same id and gets the same assignment while it is still current. Workers retry such claims indefinitely while the orchestrator is unreachable.
6. **Worker failure handling.** Reports are retried with backoff for up to 10 minutes. They are idempotent. Graceful stop lets handlers finish within a grace period; an interrupted attempt is not reported.
7. **Worker implementation.** A plain JVM process (`java.net.http`, Jackson 3, JDK logging), with no Spring. It is packaged with Gradle's `application` plugin and run as a non-root container.
8. **Deployment.** One multi-stage `Dockerfile` (targets `orchestrator` and `worker`; Temurin 21 images pinned by digest) and `docker-compose.yml` with PostgreSQL 18, the orchestrator and three workers. Only the API is published, on 127.0.0.1. Containers are read-only with resource limits; secrets come from `.env` (template `.env.example`).

## Alternatives considered

- *Keep the in-process scheduler next to remote workers*: two execution paths, and startup recovery that would steal from live workers. Rejected.
- *Push dispatch (orchestrator calls workers)*: the orchestrator would need worker addresses, capacity tracking and retries toward workers. Pull gives natural backpressure.
- *Long-poll claims*: lower idle latency, but holds a request thread per idle worker. Short polls with exponential backoff (50 ms → 1 s) are adequate at this scale; revisit with M6 measurements.
- *Spring Boot for the worker*: unnecessary weight for an HTTP client loop.

## Consequences / limitations

- **A crashed or partitioned worker strands its RUNNING tasks** until leases and the reaper exist (M4). This is a regression from M2's in-process recovery, but in M3 an orchestrator crash no longer loses work (verified).
- If a worker gives up a claim retry (only during its own shutdown) or a report retry (after 10 minutes), the task stays RUNNING until M4.
- The shared token is service-to-service authentication for a private network only. There is no per-worker identity, mTLS or token rotation.
- Execution remains at-least-once only in principle: M3 has no re-claim path, so no task is re-executed. Duplicates become possible again with M4 lease expiry.
