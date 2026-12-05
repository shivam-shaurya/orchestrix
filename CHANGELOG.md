# Changelog

All notable changes are recorded here. Dates are when the change was made. "Unreleased" means not tagged or published.

## [Unreleased]

### Added (M6, 2026-12-05)
- Scheduler metrics, published after commit only:
  - `orchestrix.events{type}`, `orchestrix.scheduling.delay`, `orchestrix.attempt.duration{outcome}`, `orchestrix.run.duration{status}`;
  - gauges for queue depth, oldest claimable age, retry backoff, active leases, active runs and healthy workers (sampled every 5 s);
  - Prometheus export at `/actuator/prometheus`; `/actuator/metrics` exposed. Neither is proxied by the console.
- Benchmark task types `bench_noop`, `bench_sleep` and `bench_cpu` (bounded, deterministic per seed).
- `benchmarks/` module: a harness that starts real processes and runs these scenarios:
  - scaling over 1, 2 and 4 workers for no-op, sleep and CPU handlers;
  - the order-fulfillment business workflow;
  - wide vs narrow fan-out contention;
  - an open-loop ramp;
  - worker SIGKILL at two lease lengths;
  - orchestrator SIGKILL;
  - a JFR profile;
  - a sequential in-process baseline.
  It records the environment, per-trial JSON and CSV, process logs, CPU and RSS, lock waits, `pg_stat_statements`, invariant checks and host-suspension detection.
- Regression tests:
  - `RandomizedScheduleIT`: 60 seeded random DAG schedules against an outcome oracle, plus a concurrent variant;
  - `DatabaseOutageIT`: PostgreSQL stopped and restarted under load; checks the 503 mapping and that no work is lost;
  - `MetricsIT`;
  - `BenchmarkHandlersTest`.
- `scripts/demo.sh`: a one-command Compose demo (`up`, `stop`, `reset`). It generates `.env` with random secrets if missing.
- CI job `benchmark-smoke`, configured but not yet run.
- `docs/BENCHMARKS.md` with methodology, results and anomalies; ADR-0010.

### Changed (M6)
- `RunStore` records metrics for claims, attempt closes, events and run completion. Claimed tasks expose how long they waited since `available_at`.
- `WorkerFailureIT` worker-kill test: freezes the victim with SIGSTOP before counting held attempts and asserts `LOST == held`. It was racy and failed once on JDK 21.

### Fixed (M6)
- The Docker image build failed once the `benchmarks` project was added to `settings.gradle.kts`: the directory was not in the build context. `benchmarks/build.gradle.kts` is now copied into the context.

### Added (M5, 2026-12-05)
- Web console in `ui/`, built with React 19, TypeScript, Vite and React Flow 13:
  - overview with a guided demo, database stats, workers and workload starters;
  - workflow DAG previews;
  - runs list;
  - run detail with a live DAG, attempts, owner and fencing token, lease, deadline and retry countdowns from server time, an SSE event timeline, the effect ledger and rerun;
  - failed tasks.
  - Synthetic data is labelled throughout.
- `GET /api/v1/runs/{id}/stream` (SSE from the durable event table; `id` = seq; `Last-Event-ID` resume; `end` event; connection cap).
- Additions to `GET /api/v1/runs/{id}`: `attemptHistory`, owner, fencing token, lease, deadline, `availableAt`, `effects[]`, `serverTime`.
- New routes:
  - `GET /runs/{id}/tasks`;
  - `POST /runs/{id}/rerun`;
  - `GET /api/v1/failed-tasks`;
  - `GET /api/v1/stats`;
  - `GET /openapi.yaml`.
- Demo controls under `/api/v1/demo`:
  - sessions with TTL and run and fault quotas;
  - predefined workloads with server-generated synthetic input;
  - crash and partition commands, delivered on the heartbeat to workers that opted in (`ORCHESTRIX_WORKER_ACCEPT_DEMO_FAULTS`).
  - Disabled unless `ORCHESTRIX_DEMO_CONTROLS_ENABLED=true`.
- Predefined workflows `recovery-demo` v1 and `ci-pipeline` v1, with their task types.
- Schema V4: worker opt-in and pending command, `demo_sessions`, `workflow_runs.demo_session_id`, and indexes.
- 401, 429 and 503 error mappings.
- Deployment:
  - `ui` Docker target (nginx-unprivileged, same-origin proxy, CSP, rate limit, SSE without buffering);
  - Compose `ui` service on `127.0.0.1:3000`;
  - CI jobs `ui` (typecheck, vitest, build) and `images`.
- Tests:
  - `DemoControlsIT` (6), `RunStreamIT` (3), `OpenApiContractIT` (1), an `ApiIT` case;
  - `GuidedDemoIT` (2, multi-process);
  - vitest: `dag`, `events`, `time` (9).

### Changed (M5)
- Worker heartbeat interval 2 s (was 5 s). Heartbeats can return 200 with a command.
- Compose workers opt into demo faults; the orchestrator enables demo controls in Compose only.
- `DemoEffectHandlers` outputs include `effectRequestCount`.

### Added (M4, 2026-12-05)
- Attempt leases and deadlines (schema V3), per-attempt lease renewal (`POST /internal/v1/tasks/{id}/heartbeat`) and a `LeaseReaper` that marks lapsed attempts `LOST` and overdue ones `TIMED_OUT` (`SKIP LOCKED`, startup grace of one lease duration).
- Retry policies per task (`retry {maxAttempts, initialBackoffMs, maxBackoffMs}`, default 3 / 500 ms / 10 s) with capped exponential backoff and equal jitter; per-task `timeoutMs` (default 60 s); validation codes `INVALID_TIMEOUT`, `INVALID_RETRY_POLICY`.
- Transient vs permanent failures: `TaskResult.retryableFailure`, optional `retryable` on fail reports; events `TASK_ATTEMPT_FAILED`, `TASK_RETRY_SCHEDULED`.
- Demo effect ledger (`demo_effects`, `POST /internal/v1/demo-effects`); the worker's `payment_demo` and `reserve_stock_demo` handlers use it with the task idempotency key.
- Worker lease renewal, cancellation on refused renewal or timeout, and test-only fault injection (`ORCHESTRIX_WORKER_FAULTS`: `crash-after`, `stall-before-report`).
- Tests: `RetryPolicyTest`, 7 `WorkflowRunTest` cases, `LeaseAndRetryIT` (12), `WorkerLeaseIT` (3), a `WorkerProtocolIT` case, `WorkerFailureIT` (3 multi-process: crash after effect, stalled worker's stale report, SIGKILL mid-workload).
- Settings `ORCHESTRIX_LEASE_DURATION`, `ORCHESTRIX_REAPER_INTERVAL`.

### Changed (M4)
- Reports are refused after the attempt deadline. Duplicate detection uses the attempt's recorded outcome.
- `WorkflowRun.restore` takes per-task attempt counts; `markAttemptLost` and `markFailed(…, retryable)` apply the retry policy and return whether a retry was scheduled.
- `TaskAssignment` carries `leaseDurationMs` and `timeoutMs`.
- Existing RUNNING rows get a grace lease during migration, so attempts stranded by M2/M3 are recovered.

### Added (M3, 2026-12-05)
- `worker` module: an independent worker process (`orchestrix-worker`) that registers, heartbeats, claims within its capacity, runs registered handlers and reports with fencing tokens. Claims and reports are retried across orchestrator outages.
- `contracts` module: worker protocol DTOs. Internal routes under `/internal/v1`, authenticated with `X-Orchestrix-Worker-Token`.
- Schema V2: `workers`, `task_attempts` (attempt history), `task_runs.owner_worker_id`.
- Capability-based routing, owner checks on reports, idempotent claims (`claimRequestId`), `REPORT_REJECTED` events.
- `GET /api/v1/workers` (advisory health).
- `Dockerfile` (orchestrator and worker targets, pinned Temurin 21 images, non-root) and `docker-compose.yml` (PostgreSQL 18, orchestrator, three workers); `.env.example`.
- `integration-tests` module: multi-process tests with three worker JVMs and an orchestrator SIGKILL.

### Changed (M3)
- The orchestrator no longer executes handlers. Definitions are validated against `orchestrix.task-types`.
- Embedded PostgreSQL test binaries for linux-arm64 and darwin-arm64 added.

### Removed (M3)
- In-process `DurableScheduler`, `SchedulerLock` and startup recovery of RUNNING tasks (unsafe with remote workers; see ADR-0007). Worker-crash recovery returns with leases in M4.

### Added (M2, 2026-12-05)
- `orchestrator` module (Spring Boot 4.2): REST API for immutable versioned workflow definitions and runs (`docs/API.md`).
- PostgreSQL schema (Flyway V1): definitions, runs, task runs, dependencies, events, with integrity constraints and claim and recovery indexes.
- Idempotent run submission (`Idempotency-Key`, canonical request hash; 200 on replay, 409 on mismatch).
- Durable in-process scheduler: `FOR UPDATE SKIP LOCKED` claims, fenced completions, fail-fast persisted, bounded concurrency with backoff.
- Restart recovery of orphaned attempts, guarded by a single-instance advisory lock.
- engine-core: `WorkflowRun.restore`, `markAttemptLost`, `markRetryReady`; `TASK_ATTEMPT_LOST` event.
- 23 new tests, including 18 integration tests against real PostgreSQL 18 (embedded binaries; no Docker).
- `./gradlew :orchestrator:devPostgres` local database.

### Changed (M2)
- `TaskContext` and `TaskResult.Success` accept JSON `null` values in maps.

### Added (M1, 2026-12-05)
- `engine-core`: DAG validation (`DagValidator`) with cycle detection, a deterministic topological order and aggregated validation errors.
- Task and run state machines with explicit transition tables.
- `WorkflowRun` in-memory aggregate: readiness counters, fan-in and fan-out, rejection of duplicate completions, fail-fast, an ordered event history.
- `LocalExecutor`: bounded-concurrency in-process execution of registered handlers.
- Synthetic order-fulfillment demo (`./gradlew :engine-core:runLocalDemo`).
- 33 unit tests: DAG validation (including a randomised property check), the state machines, the run aggregate and the executor.

### Added (M0, 2026-12-05)
- Gradle Wrapper 9.9.3 build compiling with `--release 21`; version catalog; GitHub Actions CI workflow on JDK 21 (not yet run).
- README, ADR-0001 to ADR-0004, API and benchmark documentation placeholders.
